#include "../examples/sql_rsm.h"
#include <miniraft/durable.h>
#include <miniraft/persist.h>
#include <filesystem>
#include <chrono>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}
namespace {
class TMemorySnapshotDataSource final : public TSnapshotDataSource {
public:
    explicit TMemorySnapshotDataSource(std::shared_ptr<const std::string> bytes)
        : Bytes(std::move(bytes)) { }
    uint64_t Size() const override { return Bytes->size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes->size() || destination.empty()) return 0;
        const auto count = std::min<size_t>({destination.size(), Bytes->size() - size_t(offset), 97});
        memcpy(destination.data(), Bytes->data() + size_t(offset), count);
        return count;
    }
private:
    std::shared_ptr<const std::string> Bytes;
};
class TSqlSnapshotDataSourceAdapter final : public TSnapshotDataSource {
public:
    explicit TSqlSnapshotDataSourceAdapter(std::shared_ptr<const ISnapshotSource> source)
        : Source(std::move(source)) { }
    uint64_t Size() const override { return Source->Size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        return Source->Read(offset, destination);
    }
private:
    std::shared_ptr<const ISnapshotSource> Source;
};

TMessageHolder<TReadSql> Query(const std::string& text) {
    auto message = NewHoldedMessage<TReadSql>(sizeof(TReadSql) + text.size());
    message->QuerySize = text.size();
    memcpy(message->Query, text.data(), text.size());
    return message;
}
std::string ReadText(TSql& sql, const std::string& query) {
    auto reply = sql.Read(Query(query), sql.LastAppliedIndex).Cast<TCommandResponse>();
    return std::string(reply->Data, reply->Len - sizeof(TCommandResponse));
}
std::string Apply(TSql& sql, const std::string& query, uint64_t index) {
    auto command = Query(query);
    command->Flags = TCommandRequest::EWrite;
    auto reply = sql.Write(sql.Prepare(command), index).Cast<TCommandResponse>();
    std::string text(reply->Data, reply->Len - sizeof(TCommandResponse));
    // A rejection carries its reason and a distinct code; success carries neither.
    assert_int_equal(reply->ErrorCode, text.empty()
        ? TCommandResponse::Success : TCommandResponse::ApplicationRejected);
    assert_int_equal(reply->Index, index);
    return text;
}
void Seed(TSql& sql) { Apply(sql, "CREATE TABLE t (value TEXT); INSERT INTO t VALUES ('original');", 1); }
template<class F> void Reject(F action) {
    bool rejected = false;
    try { action(); } catch (const TMessageError&) { rejected = true; }
    assert_true(rejected);
}
template<class F> bool IsRejected(F action) {
    try { action(); } catch (const TMessageError&) { return true; }
    return false;
}
void test_sql_prepare_rejects_short_query(void**) {
    TSql sql(":memory:", 1);
    auto command = NewHoldedMessage<TWriteSql>();
    command->QuerySize = UINT32_MAX;
    Reject([&] { sql.Prepare(command); });
}
void test_sql_read_rejects_short_query(void**) {
    TSql sql(":memory:", 1);
    auto command = NewHoldedMessage<TReadSql>();
    command->QuerySize = UINT32_MAX;
    Reject([&] { sql.Read(command, 0); });
}
// A statement under four bytes makes an entry smaller than TSqlLogEntry.
void test_sql_short_statements_apply(void**) {
    TSql sql(":memory:", 1);
    uint64_t index = 0;
    for (const std::string statement : {"", ";", "  ", "END"}) {
        Apply(sql, statement, ++index);
        assert_int_equal(sql.LastAppliedIndex, index);
    }
}
void test_sql_apply_rejects_before_progress(void**) {
    TSql sql(":memory:", 1);
    auto entry = NewHoldedMessage<TSqlLogEntry>();
    entry->QuerySize = UINT32_MAX;
    Reject([&] { sql.Write(entry, 1); });
    assert_int_equal(sql.LastAppliedIndex, 0);
}
void test_valid_sql_payload_roundtrip(void**) {
    TSql sql(":memory:", 1);
    const std::string query = "CREATE TABLE test (value TEXT); INSERT INTO test VALUES ('ok');";
    auto command = NewHoldedMessage<TWriteSql>(sizeof(TWriteSql) + query.size());
    command->QuerySize = query.size();
    memcpy(command->Query, query.data(), query.size());
    sql.Write(sql.Prepare(command), 1);
    assert_int_equal(sql.LastAppliedIndex, 1);
    const std::string select = "SELECT value FROM test";
    auto read = NewHoldedMessage<TReadSql>(sizeof(TReadSql) + select.size());
    read->QuerySize = select.size();
    memcpy(read->Query, select.data(), select.size());
    auto result = sql.Read(read, 1).Cast<TCommandResponse>();
    std::string text(result->Data, result->Len - sizeof(TCommandResponse));
    assert_true(text.find("ok") != std::string::npos);
}
void test_sql_validation_runs_before_request_admission(void**) {
    auto state = std::make_shared<TState>();
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto sql = std::make_shared<TSql>(":memory:", 1);
    TRequestProcessor processor(raft, sql, {});
    for (bool write : {false, true}) {
        raft->Become(write ? EState::FOLLOWER : EState::LEADER);
        auto command = NewHoldedMessage<TWriteSql>();
        command->Flags = write ? TCommandRequest::EWrite : TCommandRequest::EConsistent;
        command->QuerySize = UINT32_MAX;
        Reject([&] { processor.OnCommandRequest(command, {}); });
        assert_int_equal(state->LastLogIndex, 0);
    }
}
void test_sql_read_cannot_insert_update_or_delete(void**) {
    for (const std::string query : {"INSERT INTO t VALUES ('bad')", "UPDATE t SET value='bad'", "DELETE FROM t"}) {
        TSql sql(":memory:", 1);
        Seed(sql);
        Reject([&] { sql.Read(Query(query), 1); });
        assert_true(ReadText(sql, "SELECT value FROM t").find("original") != std::string::npos);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("1") != std::string::npos);
        assert_int_equal(sql.LastAppliedIndex, 1);
    }
}
void test_sql_read_rejects_multi_statement_mutation_before_execution(void**) {
    TSql sql(":memory:", 1);
    Seed(sql);
    Reject([&] { sql.Read(Query("SELECT value FROM t; UPDATE t SET value='bad';"), 1); });
    assert_true(ReadText(sql, "SELECT value FROM t").find("original") != std::string::npos);
}
void test_sql_read_cannot_change_schema(void**) {
    for (const std::string query : {"DROP TABLE t", "CREATE TABLE rogue (x)", "ALTER TABLE t ADD COLUMN x"}) {
        TSql sql(":memory:", 1);
        Seed(sql);
        Reject([&] { sql.Read(Query(query), 1); });
        assert_true(ReadText(sql, "SELECT value FROM t").find("original") != std::string::npos);
    }
}
void test_sql_read_rejects_connection_control_and_unsafe_functions(void**) {
    for (const std::string query : {"PRAGMA query_only=OFF", "BEGIN", "COMMIT", "SAVEPOINT x",
         "ATTACH ':memory:' AS other", "VACUUM", "SELECT load_extension('nonexistent')",
         "SELECT readfile('nonexistent')"}) {
        TSql sql(":memory:", 1);
        Reject([&] { sql.Read(Query(query), 0); });
        assert_int_equal(sql.LastAppliedIndex, 0);
    }
}
void test_sql_read_supports_comments_ctes_and_safe_functions(void**) {
    TSql sql(":memory:", 1);
    Seed(sql);
    assert_true(ReadText(sql, "-- leading comment\n SELECT upper(value), 'a;b' FROM t; -- tail").find("ORIGINAL") != std::string::npos);
    assert_true(ReadText(sql, "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<3) SELECT sum(x) FROM n").find("6") != std::string::npos);
}
void test_sql_read_rejects_nul_empty_and_second_select(void**) {
    TSql sql(":memory:", 1);
    const std::string embedded("SELECT 1\0;SELECT 2", 18);
    for (const auto& query : {std::string{}, std::string("-- only comment"), std::string("SELECT 1; SELECT 2"), embedded})
        Reject([&] { sql.Read(Query(query), 0); });
}
void test_sql_read_policy_is_restored_after_rejection(void**) {
    TSql sql(":memory:", 1);
    Seed(sql);
    Reject([&] { sql.Read(Query("DELETE FROM t"), 1); });
    Apply(sql, "INSERT INTO t VALUES ('second')", 2);
    assert_int_equal(sql.LastAppliedIndex, 2);
    assert_true(ReadText(sql, "SELECT count(*) FROM t").find("2") != std::string::npos);
}
void test_sql_replica_local_defaults_roll_back_replicated_write(void**) {
    TSql first(":memory:", 1), second(":memory:", 2);
    constexpr auto schema =
        "CREATE TABLE audit (v TEXT);"
        "CREATE TABLE t (v TEXT DEFAULT CURRENT_TIMESTAMP);"
        "CREATE TABLE d (v TEXT DEFAULT (datetime('now')));"
        "CREATE TABLE r (v BLOB DEFAULT (randomblob(16)));"
        "CREATE TABLE c (v TEXT DEFAULT (last_insert_rowid()));"
        "CREATE TABLE s (v TEXT DEFAULT (upper('fixed')));";
    assert_true(Apply(first, schema, 1).empty());
    assert_true(Apply(second, schema, 1).empty());
    uint64_t index = 1;
    for (const char* table : {"t", "d", "r", "c"}) {
        ++index;
        const auto write = std::string("INSERT INTO audit VALUES ('prefix'); INSERT INTO ") +
            table + " DEFAULT VALUES;";
        const auto firstError = Apply(first, write, index);
        const auto secondError = Apply(second, write, index);
        assert_true(firstError.find("Replica-local SQL functions") != std::string::npos);
        assert_true(firstError == secondError);
        assert_int_equal(first.LastAppliedIndex, index);
        assert_int_equal(second.LastAppliedIndex, index);
        for (auto* replica : {&first, &second}) {
            assert_true(ReadText(*replica, "SELECT count(*) FROM audit") == "count(*)\n0\n");
            assert_true(ReadText(*replica, std::string("SELECT count(*) FROM ") + table) == "count(*)\n0\n");
        }
    }
    ++index;
    for (auto* replica : {&first, &second}) {
        assert_true(Apply(*replica,
            "INSERT INTO t VALUES ('2025-10-01 00:00:00'); INSERT INTO s DEFAULT VALUES;", index).empty());
        assert_true(ReadText(*replica, "SELECT v FROM t") == "v\n2025-10-01 00:00:00\n");
        assert_true(ReadText(*replica, "SELECT v FROM s") == "v\nFIXED\n");
    }

    TSql restored(":memory:", 3);
    restored.LoadSnapshot(first.SaveSnapshot(), index);
    const auto error = Apply(restored, "INSERT INTO t DEFAULT VALUES;", index + 1);
    assert_true(error.find("Replica-local SQL functions") != std::string::npos);
    assert_true(ReadText(restored, "SELECT v FROM t") == "v\n2025-10-01 00:00:00\n");
}
struct TDatabase {
    std::filesystem::path Directory;
    std::string Path;
    TDatabase() {
        static unsigned counter = 0;
        Directory = std::filesystem::temp_directory_path() /
            ("miniraft-sql-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
             "-" + std::to_string(counter++));
        assert_true(std::filesystem::create_directory(Directory));
        Path = (Directory / "db").string();
    }
    ~TDatabase() { std::error_code ignored; std::filesystem::remove_all(Directory, ignored); }
    void External(const std::string& query) {
        sqlite3* db = nullptr;
        assert_int_equal(sqlite3_open((Path + ".1").c_str(), &db), SQLITE_OK);
        int rc = sqlite3_exec(db, query.c_str(), nullptr, nullptr, nullptr);
        sqlite3_close(db);
        assert_int_equal(rc, SQLITE_OK);
    }
};
void test_sql_snapshot_roundtrip_and_rejection_are_atomic(void**) {
    TDatabase sourceFile, targetFile;
    std::string image;
    {
        TSql source(sourceFile.Path, 1);
        Seed(source);
        assert_true(Apply(source, "INSERT INTO t VALUES ('second')", 2).empty());
        image = source.SaveSnapshot();
        assert_true(source.SnapshotSizeUpperBound().value() >= image.size());
        assert_true(image.substr(0, 16) == std::string("SQLite format 3\0", 16));
        source.ValidateSnapshot(image, 2);
        Reject([&] { source.ValidateSnapshot(image, 3); });
        auto corrupt = image; corrupt[0] ^= 1;
        Reject([&] { source.ValidateSnapshot(corrupt, 2); });
    }
    {
        TSql target(targetFile.Path, 1);
        Seed(target);
        auto corrupt = image; corrupt[0] ^= 1;
        Reject([&] { target.LoadSnapshot(corrupt, 2); });
        Reject([&] { target.LoadSnapshot(image, 3); });
        assert_int_equal(target.LastAppliedIndex, 1);
        assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\n");

        target.LoadSnapshot(image, 2);
        assert_int_equal(target.LastAppliedIndex, 2);
        assert_true(ReadText(target, "SELECT value FROM t ORDER BY rowid") == "value\noriginal\nsecond\n");
    }
    {
        TSql restored(targetFile.Path, 1);
        assert_int_equal(restored.LastAppliedIndex, 2);
        assert_true(ReadText(restored, "SELECT count(*) FROM t") == "count(*)\n2\n");
    }
}
void test_sql_snapshot_source_is_stable_and_matches_requested_index(void**) {
    TSql sql(":memory:", 1);
    Seed(sql);
    bool wrongIndexRejected = false;
    try { (void)sql.OpenSnapshotSource(2); }
    catch (const TMessageError&) { wrongIndexRejected = true; }
    assert_true(wrongIndexRejected);
    auto source = sql.OpenSnapshotSource(1);
    assert_non_null(source.get());
    const auto capturedSize = source->Size();
    assert_true(capturedSize > 100);

    Apply(sql, "INSERT INTO t VALUES ('later')", 2);
    std::string streamed(size_t(capturedSize), '\0');
    for (size_t offset = 0; offset < streamed.size();) {
        const auto count = std::min<size_t>(37, streamed.size() - offset);
        const auto copied = source->Read(offset,
            std::span<char>(streamed.data() + offset, count));
        assert_true(copied > 0 && copied <= count);
        offset += copied;
    }
    sql.ValidateSnapshot(streamed, 1);
    assert_true(IsRejected([&] { sql.ValidateSnapshot(streamed, 2); }));

    const auto current = sql.SaveSnapshot();
    assert_true(current != streamed);
}
void test_sql_staged_snapshot_install_reuses_validated_image(void**) {
    TSql source(":memory:", 1), target(":memory:", 2);
    Seed(source);
    Seed(target);
    Apply(source, "INSERT INTO t VALUES ('snapshot')", 2);
    std::unique_ptr<IStagedSnapshotInstallation> installation;
    {
        const auto image = source.SaveSnapshot();
        installation = target.PrepareSnapshotInstallation(image, 2);
    }
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\n");

    installation->Install();
    assert_int_equal(target.LastAppliedIndex, 2);
    assert_true(ReadText(target, "SELECT value FROM t ORDER BY rowid") ==
        "value\noriginal\nsnapshot\n");
}
void test_sql_streaming_install_uses_range_backed_snapshot_payload(void**) {
    TSql source(":memory:", 1), target(":memory:", 2);
    Seed(source);
    Seed(target);
    Apply(source, "INSERT INTO t VALUES ('snapshot')", 2);

    TSnapshot encodedSnapshot;
    encodedSnapshot.Index = 2;
    encodedSnapshot.Term = 1;
    encodedSnapshot.Voters = {1};
    encodedSnapshot.Data = source.SaveSnapshot();
    const auto encoded = EncodeSnapshot(encodedSnapshot);
    auto immutableImage = std::make_shared<const std::string>(encoded);
    auto imageSource = std::make_shared<TMemorySnapshotDataSource>(immutableImage);
    auto decoded = DecodeSnapshotBacked(encoded, imageSource);
    auto mismatchedImage = std::make_shared<std::string>(encoded);
    (*mismatchedImage)[mismatchedImage->size() - 5] ^= 1;
    auto mismatchedSource = std::make_shared<TMemorySnapshotDataSource>(mismatchedImage);
    bool mismatchRejected = false;
    try {
        (void)DecodeSnapshotBacked(encoded, mismatchedSource);
    } catch (const std::invalid_argument&) {
        mismatchRejected = true;
    }
    assert_true(mismatchRejected);
    assert_true(decoded.Data.empty());
    assert_int_equal(decoded.DataSize(), encodedSnapshot.Data.size());
    assert_true(decoded.MaterializeData() == encodedSnapshot.Data);
    assert_true(EncodeSnapshot(decoded) == encoded);
    assert_true(decoded == DecodeSnapshot(encoded));

    auto installation = PrepareApplicationSnapshotInstallation(target, decoded);
    assert_non_null(installation.get());
    InstallApplicationSnapshot(target, decoded, std::move(installation));
    assert_int_equal(target.LastAppliedIndex, 2);
    assert_true(ReadText(target, "SELECT value FROM t ORDER BY rowid") ==
        "value\noriginal\nsnapshot\n");
}
void test_sql_streaming_snapshot_capture_and_install_exceed_complete_image_limit(void**) {
    TDatabase files;
    {
        TSql initial(files.Path, 1);
        Apply(initial, "CREATE TABLE large_payload (data BLOB);", 1);
    }
    const auto payloadBytes = TSnapshot::MaxBytes + 1024;
    files.External("INSERT INTO large_payload VALUES (zeroblob(" + std::to_string(payloadBytes) + "));");
    TSql source(files.Path, 1), target(":memory:", 2);

    const auto bound = source.SnapshotSizeUpperBound();
    assert_true(bound.has_value());
    assert_true(*bound > TSnapshot::MaxBytes);
    auto image = source.OpenSnapshotSource(1);
    assert_non_null(image.get());
    assert_true(image->Size() > TSnapshot::MaxBytes);
    assert_true(image->Size() <= TSnapshot::MaxStreamedBytes);
    Reject([&] { (void)source.SaveSnapshot(); });

    TSqlSnapshotDataSourceAdapter snapshotSource(image);
    auto installation = target.PrepareSnapshotInstallation(snapshotSource, 1);
    assert_int_equal(target.LastAppliedIndex, 0);
    installation->Install();
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(ReadText(target, "SELECT length(data) FROM large_payload").find(
        std::to_string(payloadBytes)) != std::string::npos);
}
void test_sql_snapshot_truncation_rejects_before_replacement(void**) {
    TDatabase sourceFile, targetFile;
    TSql source(sourceFile.Path, 1);
    Seed(source);
    assert_true(Apply(source, "INSERT INTO t VALUES ('snapshot')", 2).empty());
    const auto image = source.SaveSnapshot();

    TSql target(targetFile.Path, 1);
    Seed(target);
    const std::vector<std::string> truncated{
        std::string(image.data(), 99),
        std::string(image.data(), 100),
        std::string(image.data(), image.size() / 2),
        std::string(image.data(), image.size() - 1),
    };
    assert_true(IsRejected([&] { target.ValidateSnapshot(truncated[0], 2); }));
    assert_true(IsRejected([&] { target.LoadSnapshot(truncated[0], 2); }));
    assert_true(IsRejected([&] { target.ValidateSnapshot(truncated[1], 2); }));
    assert_true(IsRejected([&] { target.LoadSnapshot(truncated[1], 2); }));
    assert_true(IsRejected([&] { target.ValidateSnapshot(truncated[2], 2); }));
    assert_true(IsRejected([&] { target.LoadSnapshot(truncated[2], 2); }));
    assert_true(IsRejected([&] { target.ValidateSnapshot(truncated[3], 2); }));
    assert_true(IsRejected([&] { target.LoadSnapshot(truncated[3], 2); }));

    const auto readBigEndian = [&](size_t offset) {
        return (uint32_t(static_cast<unsigned char>(image[offset])) << 24) |
            (uint32_t(static_cast<unsigned char>(image[offset + 1])) << 16) |
            (uint32_t(static_cast<unsigned char>(image[offset + 2])) << 8) |
            uint32_t(static_cast<unsigned char>(image[offset + 3]));
    };
    const auto writeBigEndian = [](std::string& bytes, size_t offset, uint32_t value) {
        for (size_t i = 0; i != 4; ++i)
            bytes[offset + i] = char(value >> ((3 - i) * 8));
    };
    auto inconsistentPageCount = image;
    const auto pageSize = (uint32_t(static_cast<unsigned char>(image[16])) << 8) |
        static_cast<unsigned char>(image[17]);
    const auto actualPageSize = pageSize == 1 ? 65536 : pageSize;
    const auto pageCount = uint32_t(image.size() / actualPageSize);
    writeBigEndian(inconsistentPageCount, 28, pageCount + 1);
    writeBigEndian(inconsistentPageCount, 92, readBigEndian(24));
    assert_true(IsRejected([&] { target.ValidateSnapshot(inconsistentPageCount, 2); }));
    assert_true(IsRejected([&] { target.LoadSnapshot(inconsistentPageCount, 2); }));

    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\n");
}
void test_sql_snapshot_installation_busy_failure_preserves_database(void**) {
    TDatabase sourceFile, targetFile;
    TSql source(sourceFile.Path, 1); Seed(source);
    assert_true(Apply(source, "INSERT INTO t VALUES ('snapshot')", 2).empty());
    const auto image = source.SaveSnapshot();
    TSql target(targetFile.Path, 1); Seed(target);

    sqlite3* other = nullptr;
    assert_int_equal(sqlite3_open((targetFile.Path + ".1").c_str(), &other), SQLITE_OK);
    assert_int_equal(sqlite3_exec(other, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr), SQLITE_OK);
    Reject([&] { target.LoadSnapshot(image, 2); });
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\n");
    assert_int_equal(sqlite3_exec(other, "ROLLBACK", nullptr, nullptr, nullptr), SQLITE_OK);
    assert_int_equal(sqlite3_close(other), SQLITE_OK);

    target.LoadSnapshot(image, 2);
    assert_int_equal(target.LastAppliedIndex, 2);
    assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\nsnapshot\n");
}
void test_sql_snapshot_includes_committed_wal_pages(void**) {
    TDatabase file;
    TSql source(file.Path, 1);
    Seed(source);

    sqlite3* wal = nullptr;
    assert_int_equal(sqlite3_open((file.Path + ".1").c_str(), &wal), SQLITE_OK);
    assert_int_equal(sqlite3_exec(wal, "PRAGMA journal_mode=WAL", nullptr, nullptr, nullptr), SQLITE_OK);
    assert_int_equal(sqlite3_close(wal), SQLITE_OK);
    assert_true(Apply(source, "INSERT INTO t VALUES ('committed in WAL')", 2).empty());

    const auto image = source.SaveSnapshot();
    assert_int_equal(static_cast<unsigned char>(image[18]), 1);
    assert_int_equal(static_cast<unsigned char>(image[19]), 1);
    TSql restored(":memory:", 2);
    restored.LoadSnapshot(image, 2);
    assert_true(ReadText(restored, "SELECT value FROM t ORDER BY rowid") ==
        "value\noriginal\ncommitted in WAL\n");
}
void test_sql_snapshot_page_size_mismatch_rejects_before_replacement(void**) {
    TDatabase sourceFile, targetFile;
    sourceFile.External("PRAGMA page_size=8192; VACUUM");
    TSql source(sourceFile.Path, 1);
    Seed(source);
    const auto image = source.SaveSnapshot();
    TSql target(targetFile.Path, 1);
    Seed(target);

    Reject([&] { target.ValidateSnapshot(image, 1); });
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(ReadText(target, "SELECT value FROM t") == "value\noriginal\n");
}
void test_sql_startup_restores_application_left_behind_raft_snapshot(void**) {
    TDatabase sourceFile, targetFile;
    TSql source(sourceFile.Path, 1); Seed(source);
    assert_true(Apply(source, "INSERT INTO t VALUES ('committed')", 2).empty());
    TSnapshot snapshot{2, 1, {1}, source.SaveSnapshot()};
    { TSql stale(targetFile.Path, 1); Seed(stale); }
    const auto raftPath = (targetFile.Directory / "raft").string();
    { TDurableState state(raftPath, 1); state.InstallSnapshot(snapshot); }

    {
        auto state = std::make_shared<TDurableState>(raftPath, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(targetFile.Path, 1);
        assert_int_equal(sql->LastAppliedIndex, 1);
        TRequestProcessor processor(raft, sql, {});
        assert_int_equal(sql->LastAppliedIndex, 2);
        assert_true(ReadText(*sql, "SELECT value FROM t ORDER BY rowid") == "value\noriginal\ncommitted\n");
    }
    {
        auto state = std::make_shared<TDurableState>(raftPath, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(targetFile.Path, 1);
        TRequestProcessor processor(raft, sql, {});
        assert_int_equal(sql->LastAppliedIndex, 2);
        assert_true(ReadText(*sql, "SELECT count(*) FROM t") == "count(*)\n2\n");
    }
}
void test_sql_write_cannot_escape_managed_transaction(void**) {
    for (const std::string control : {"COMMIT", "END", "ROLLBACK", "BEGIN", "SAVEPOINT x", "RELEASE x",
         "PRAGMA user_version=7", "ATTACH ':memory:' AS other"}) {
        TSql sql(":memory:", 1);
        Seed(sql);
        auto error = Apply(sql, "INSERT INTO t VALUES ('partial'); " + control + "; INSERT INTO missing VALUES (1);", 2);
        assert_false(error.empty());
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
        assert_int_equal(sql.LastAppliedIndex, 2);
    }
}
void test_sql_write_cannot_modify_progress_metadata(void**) {
    for (const std::string mutation : {"DELETE FROM raft_metadata_", "UPDATE RAFT_METADATA_ SET value='999'",
         "DROP TABLE raft_metadata_", "ALTER TABLE raft_metadata_ RENAME TO stolen",
         "CREATE INDEX tamper ON raft_metadata_ (value)",
         "CREATE TRIGGER tamper AFTER UPDATE ON raft_metadata_ BEGIN SELECT 1; END",
         "CREATE TRIGGER steal AFTER INSERT ON t BEGIN UPDATE raft_metadata_ SET value='999'; END; INSERT INTO t VALUES ('bad')"}) {
        TSql sql(":memory:", 1);
        Seed(sql);
        auto error = Apply(sql, "INSERT INTO t VALUES ('partial'); " + mutation, 2);
        assert_false(error.empty());
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
        assert_true(ReadText(sql, "SELECT value FROM raft_metadata_ WHERE key='LastAppliedIndex'").find("\n2\n") != std::string::npos);
        assert_int_equal(sql.LastAppliedIndex, 2);
    }
}
void test_sql_failed_write_progress_survives_restart(void**) {
    TDatabase file;
    {
        TSql sql(file.Path, 1);
        Seed(sql);
        assert_false(Apply(sql, "INSERT INTO t VALUES ('partial'); INSERT INTO missing VALUES (1)", 2).empty());
        assert_int_equal(sql.LastAppliedIndex, 2);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
    }
    {
        TSql sql(file.Path, 1);
        assert_int_equal(sql.LastAppliedIndex, 2);
        Apply(sql, "INSERT INTO t VALUES ('must not replay')", 2);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
        assert_true(Apply(sql, "INSERT INTO t VALUES ('next')", 3).empty());
    }
    TSql sql(file.Path, 1);
    assert_int_equal(sql.LastAppliedIndex, 3);
    assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n2\n") != std::string::npos);
}
void test_sql_write_handles_trailing_comment_without_losing_progress(void**) {
    TDatabase file;
    {
        TSql sql(file.Path, 1);
        Seed(sql);
        assert_true(Apply(sql, "INSERT INTO t VALUES ('next'); -- trailing comment", 2).empty());
        assert_int_equal(sql.LastAppliedIndex, 2);
    }
    TSql sql(file.Path, 1);
    assert_int_equal(sql.LastAppliedIndex, 2);
    assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n2\n") != std::string::npos);
}
// Failing here would stop every replica, and again on each replay.
void test_sql_oversized_value_is_consumed_without_partial_data(void**) {
    TSql sql(":memory:", 1);
    Seed(sql);
    const std::string piece = "'" + std::string(1100, 'a') + "'";
    const auto error = Apply(sql, "INSERT INTO t VALUES ('partial'); INSERT INTO t SELECT "
        "replace(replace(" + piece + ",'a'," + piece + "),'a'," + piece + ")", 2);
    assert_false(error.empty());
    assert_int_equal(sql.LastAppliedIndex, 2);
    assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
    assert_true(Apply(sql, "INSERT INTO t VALUES ('next')", 3).empty());
}
// An endless statement would stall the Raft thread of every replica.
void test_sql_endless_write_is_stopped_without_partial_data(void**) {
    const std::string endless = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c) ";
    TSql sql(":memory:", 1);
    Seed(sql);
    uint64_t index = 1;
    for (const std::string select : {"SELECT n FROM c", "SELECT count(*) FROM c"}) {
        const auto error = Apply(sql, "INSERT INTO t VALUES ('partial'); INSERT INTO t " + endless + select, ++index);
        assert_false(error.empty());
        assert_int_equal(sql.LastAppliedIndex, index);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
    }
    // The budget is per write, and ordinary bulk writes stay well within it.
    for (int i = 0; i < 2; ++i)
        assert_true(Apply(sql, "INSERT INTO t WITH RECURSIVE c(n) AS "
            "(SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<100000) SELECT n FROM c", ++index).empty());
    assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n200001\n") != std::string::npos);
}
void test_sql_automatic_rollback_is_consumed_without_partial_data(void**) {
    TSql sql(":memory:", 1);
    assert_true(Apply(sql, "CREATE TABLE u (x INTEGER UNIQUE); INSERT INTO u VALUES (1)", 1).empty());
    assert_false(Apply(sql, "INSERT INTO u VALUES (2); INSERT OR ROLLBACK INTO u VALUES (1)", 2).empty());
    assert_int_equal(sql.LastAppliedIndex, 2);
    assert_true(ReadText(sql, "SELECT count(*) FROM u").find("\n1\n") != std::string::npos);
    assert_true(Apply(sql, "INSERT INTO u VALUES (3)", 3).empty());
}
void test_sql_metadata_failure_rolls_back_data_and_does_not_advance(void**) {
    TDatabase file;
    { TSql sql(file.Path, 1); Seed(sql); }
    file.External("CREATE TRIGGER fail_marker BEFORE UPDATE ON raft_metadata_ BEGIN SELECT RAISE(ABORT,'marker blocked'); END");
    {
        TSql sql(file.Path, 1);
        bool failed = false;
        try { Apply(sql, "INSERT INTO t VALUES ('partial')", 2); }
        catch (const std::runtime_error&) { failed = true; }
        assert_true(failed);
        assert_int_equal(sql.LastAppliedIndex, 1);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
    }
    file.External("DROP TRIGGER fail_marker");
    TSql sql(file.Path, 1);
    assert_int_equal(sql.LastAppliedIndex, 1);
    assert_true(Apply(sql, "INSERT INTO t VALUES ('retry')", 2).empty());
}
void test_sql_progress_restores_full_uint64_range(void**) {
    TDatabase file;
    { TSql sql(file.Path, 1); assert_true(Apply(sql, "CREATE TABLE t (x)", UINT64_MAX).empty()); }
    TSql sql(file.Path, 1);
    assert_true(sql.LastAppliedIndex == UINT64_MAX);
}
void test_sql_invalid_progress_fails_closed(void**) {
    for (const std::string value : {"NULL", "'-1'", "'42junk'", "'18446744073709551616'", "''", "CAST(X'3432006a756e6b' AS TEXT)"}) {
        TDatabase file;
        { TSql sql(file.Path, 1); Seed(sql); }
        file.External("UPDATE raft_metadata_ SET value=" + value);
        bool failed = false;
        try { TSql sql(file.Path, 1); }
        catch (const std::exception&) { failed = true; }
        assert_true(failed);
    }
}

void test_sql_busy_write_does_not_consume_entry(void**) {
    for (const std::string lock : {"BEGIN IMMEDIATE", "BEGIN; SELECT * FROM t"}) {
        TDatabase file;
        TSql sql(file.Path, 1);
        Seed(sql);
        sqlite3* other = nullptr;
        assert_int_equal(sqlite3_open((file.Path + ".1").c_str(), &other), SQLITE_OK);
        assert_int_equal(sqlite3_exec(other, lock.c_str(), nullptr, nullptr, nullptr), SQLITE_OK);
        bool failed = false;
        try { Apply(sql, "INSERT INTO t VALUES ('busy')", 2); }
        catch (const std::runtime_error&) { failed = true; }
        sqlite3_exec(other, "ROLLBACK", nullptr, nullptr, nullptr);
        sqlite3_close(other);
        assert_true(failed);
        assert_int_equal(sql.LastAppliedIndex, 1);
        assert_true(ReadText(sql, "SELECT count(*) FROM t").find("\n1\n") != std::string::npos);
        assert_true(Apply(sql, "INSERT INTO t VALUES ('retry')", 2).empty());
        assert_int_equal(sql.LastAppliedIndex, 2);
    }
}
void test_sql_write_rejects_embedded_nul_before_admission(void**) {
    TSql sql(":memory:", 1);
    const std::string text = std::string("CREATE TABLE t (x);") + '\0' + "COMMIT";
    auto command = Query(text);
    command->Flags = TCommandRequest::EWrite;
    Reject([&] { sql.Validate(command); });
    Reject([&] { sql.Prepare(command); });
    auto entry = NewHoldedMessage<TSqlLogEntry>(sizeof(TSqlLogEntry) + text.size());
    entry->QuerySize = text.size();
    memcpy(entry->Query, text.data(), text.size());
    Reject([&] { sql.Write(entry, 1); });
    assert_int_equal(sql.LastAppliedIndex, 0);
}

const std::string ExpensiveRead = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000) SELECT sum(x) FROM n";
void test_sql_read_stops_at_work_budget(void**) {
    TSql sql(":memory:", 1, {.MaxVmSteps = 1000});
    Reject([&] { sql.Read(Query(ExpensiveRead), 0); });
    assert_true(ReadText(sql, "SELECT 7 AS v") == "v\n7\n");
    assert_int_equal(sql.LastAppliedIndex, 0);
    TSql defaults(":memory:", 1);
    Reject([&] { defaults.Read(Query(ExpensiveRead), 0); });
}
void test_sql_read_output_budget_counts_headers_separators_and_null(void**) {
    for (const auto& query : {std::string("SELECT 'abc' AS v"), std::string("SELECT NULL AS v"),
         std::string("SELECT 1 AS a, 2 AS b"), std::string("SELECT 1 AS v WHERE 0")}) {
        TSql reference(":memory:", 1);
        const auto expected = ReadText(reference, query);
        TSql exact(":memory:", 1, {.MaxResultBytes = expected.size()});
        assert_true(ReadText(exact, query) == expected);
        TSql shortByOne(":memory:", 1, {.MaxResultBytes = expected.size() - 1});
        Reject([&] { shortByOne.Read(Query(query), 0); });
    }
}
void test_sql_read_bounds_accumulated_rows_and_cleans_up(void**) {
    TSql sql(":memory:", 1, {.MaxResultBytes = 64});
    Reject([&] { sql.Read(Query("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<10000) SELECT x FROM n"), 0); });
    assert_true(ReadText(sql, "SELECT 8 AS v") == "v\n8\n");
    assert_true(Apply(sql, "CREATE TABLE t (x); INSERT INTO t VALUES (9)", 1).empty());
    assert_true(ReadText(sql, "SELECT x FROM t") == "x\n9\n");
}
void test_sql_read_budget_failures_recover_through_request_processor(void**) {
    struct TSink : INode {
        std::vector<std::pair<uint32_t, uint32_t>> Replies;
        void Send(TMessageHolder<TMessage> message) override {
            auto reply = message.Cast<TCommandResponse>();
            Replies.emplace_back(reply->Cookie, reply->ErrorCode);
        }
        void Drain() override {}
    };
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    raft->ProcessTimeout(ITimeSource::Time{});
    auto sql = std::make_shared<TSql>(":memory:", 1, TSqlReadLimits{.MaxVmSteps = 1000, .MaxResultBytes = 64});
    TRequestProcessor processor(raft, sql, {});
    auto client = std::make_shared<TSink>();
    uint32_t cookie = 1;
    for (uint32_t flags : {0u, uint32_t(TCommandRequest::EConsistent)}) {
        for (const auto& query : {ExpensiveRead, std::string("SELECT 'abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz' AS v"), std::string("SELECT 1 AS v")}) {
            auto command = Query(query);
            command->Flags = flags;
            command->Cookie = cookie++;
            processor.OnCommandRequest(command, client);
            processor.ProcessCommitted();
            processor.ProcessWaiting();
        }
    }
    assert_int_equal(client->Replies.size(), 6);
    for (size_t i = 0; i < client->Replies.size(); ++i) {
        assert_int_equal(client->Replies[i].first, i + 1);
        assert_int_equal(client->Replies[i].second, i % 3 == 2 ? 0 : 2);
    }
    assert_int_equal(raft->CurrentStateName(), EState::LEADER);
}
void test_sql_read_preserves_nul_bytes_and_counts_their_length(void**) {
    TSql sql(":memory:", 1, {.MaxResultBytes = 6});
    assert_true(ReadText(sql, "SELECT CAST(X'610062' AS TEXT) AS v") == std::string("v\na\0b\n", 6));
    Reject([&] { sql.Read(Query("SELECT CAST(X'61006263' AS TEXT) AS v"), 0); });
}
void test_sql_read_rejects_invalid_limits(void**) {
    for (const auto limits : {TSqlReadLimits{.MaxVmSteps = 0},
         TSqlReadLimits{.MaxResultBytes = TMessageLimits{}.MaxFrameBytes}}) {
        bool rejected = false;
        try { TSql sql(":memory:", 1, limits); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert_true(rejected);
    }
}

void test_sql_read_value_limit_is_restored_before_writes(void**) {
    TSql sql(":memory:", 1);
    const std::string value(9 * 1024 * 1024, 'x');
    assert_true(Apply(sql, "CREATE TABLE big (v TEXT); INSERT INTO big VALUES ('" + value + "')", 1).empty());
    Reject([&] { sql.Read(Query("SELECT hex(v) FROM big"), 1); });
    // Writes retain their previous SQLite length limit, even after a failed read.
    assert_true(Apply(sql, "UPDATE big SET v=v||v", 2).empty());
    assert_true(Apply(sql, "UPDATE big SET v=substr(v,1,1)", 3).empty());
    assert_true(ReadText(sql, "SELECT v FROM big") == "v\nx\n");
    assert_int_equal(sql.LastAppliedIndex, 3);
}

void test_sql_and_raft_restart_do_not_reapply_committed_insert(void**) {
    TDatabase file;
    const auto logPath = file.Path + "-raft";
    {
        auto state = std::make_shared<TDiskState>(logPath, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(file.Path, 1);
        TRequestProcessor processor(raft, sql, {});
        auto now = ITimeSource::Time{};
        raft->ProcessTimeout(now);
        for (const auto query : {"CREATE TABLE t (value TEXT)", "INSERT INTO t VALUES ('once')"}) {
            auto command = Query(query);
            command->Flags = TCommandRequest::EWrite;
            processor.OnCommandRequest(command, {});
            now += std::chrono::milliseconds(500);
            raft->ProcessTimeout(now);
            processor.ProcessCommitted();
        }
        assert_int_equal(sql->LastAppliedIndex, 3);
        assert_true(ReadText(*sql, "SELECT count(*) AS n FROM t") == "n\n1\n");
    }
    {
        auto state = std::make_shared<TDiskState>(logPath, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(file.Path, 1);
        assert_int_equal(sql->LastAppliedIndex, 3);
        TRequestProcessor processor(raft, sql, {});
        processor.ProcessCommitted(); // server timer can fire before any leader is known
        const auto beforeElection = sql->LastAppliedIndex;
        raft->ProcessTimeout(ITimeSource::Time{});
        processor.ProcessCommitted();
        processor.ProcessCommitted();
        assert_true(ReadText(*sql, "SELECT count(*) AS n FROM t") == "n\n1\n");
        assert_int_equal(beforeElection, 3);
        assert_int_equal(sql->LastAppliedIndex, 4); // new-term stub advanced framework progress
        const auto snapshot = raft->CompactShared();
        assert_int_equal(snapshot->Index, 4);
        assert_true(snapshot->Data.empty());
        assert_true(bool(snapshot->DataSource));
        sql->ValidateSnapshot(snapshot->MaterializeData(), 4);
        Reject([&] { sql->ValidateSnapshot(snapshot->MaterializeData(), 3); });
        assert_true(ReadText(*sql, "SELECT value FROM raft_metadata_ WHERE key='LastAppliedIndex'") ==
            "value\n3\n");
    }
    {
        auto state = std::make_shared<TDiskState>(logPath, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(file.Path, 1);
        assert_int_equal(sql->LastAppliedIndex, 3);
        TRequestProcessor processor(raft, sql, {});
        assert_int_equal(sql->LastAppliedIndex, 4);
        assert_true(ReadText(*sql, "SELECT count(*) AS n FROM t") == "n\n1\n");
    }
}

void test_sql_compaction_at_raft_only_boundaries(void**) {
    {
        auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
        auto sql = std::make_shared<TSql>(":memory:", 1);
        TRequestProcessor processor(raft, sql, {});
        raft->ProcessTimeout({});
        processor.ProcessCommitted();
        assert_int_equal(sql->LastAppliedIndex, 1);
        const auto snapshot = raft->CompactShared();
        assert_int_equal(snapshot->Index, 1);
        sql->ValidateSnapshot(snapshot->MaterializeData(), 1);
        assert_true(ReadText(*sql, "SELECT count(*) FROM raft_metadata_") == "count(*)\n0\n");
    }
    {
        TDatabase file;
        auto state = std::make_shared<TDiskState>(file.Path + "-raft", 1);
        auto sql = std::make_shared<TSql>(file.Path, 1);
        const std::vector<uint32_t> oldVoters{1, 2}, newVoters{1};
        state->BindVoters(oldVoters);
        auto command = Query("CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('kept')");
        command->Flags = TCommandRequest::EWrite;
        auto entry = sql->Prepare(command);
        entry->Term = 1;
        state->Append(entry);
        state->Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 1, 0, 0, oldVoters, newVoters}));
        state->Append(EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 1, 2, 1, oldVoters, newVoters}));
        state->CommitIndex = 3;
        state->Commit();
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        TRequestProcessor processor(raft, sql, {});
        processor.ProcessCommitted();
        const auto snapshot = raft->CompactShared();
        assert_int_equal(snapshot->Index, 3);
        assert_true(snapshot->StableConfiguration);
        assert_true(snapshot->Voters == newVoters);
        TSql restored(":memory:", 1);
        restored.LoadSnapshot(snapshot->MaterializeData(), 3);
        assert_true(ReadText(restored, "SELECT v FROM t") == "v\nkept\n");
    }
}

void test_sql_generation_snapshot_recovers_with_raft_manifest(void**) {
#ifdef __linux__
    for (const bool durable : {false, true}) {
        TDatabase file;
        const auto raftPath = file.Path + "-raft";
        std::optional<TApplicationSnapshotGenerationReference> orphanedGeneration;
        auto makeState = [&](const TApplicationSnapshotGenerationResolver& resolver) -> std::shared_ptr<IState> {
            if (durable)
                return std::make_shared<TDurableState>(raftPath, 1, TDurableState::THook{}, resolver);
            return std::make_shared<TDiskState>(raftPath, 1,
                TDiskState::TCommitHook{}, true, resolver);
        };
        {
            auto sql = std::make_shared<TSql>(file.Path, 1);
            TApplicationSnapshotGenerationResolver resolver =
                [sql](const TApplicationSnapshotGenerationReference& reference) {
                    return sql->ResolveSnapshotGeneration(reference);
                };
            auto state = makeState(resolver);
            state->BindVoters({1});
            auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
            TRequestProcessor processor(raft, sql, {});
            raft->ProcessTimeout({});
            processor.ProcessCommitted();
            assert_int_equal(sql->LastAppliedIndex, 1);

            const auto snapshot = raft->CompactShared();
            assert_int_equal(snapshot->Index, 1);
            assert_true(snapshot->Data.empty());
            assert_non_null(snapshot->DataSource.get());
            const auto reference = state->GetApplicationSnapshotGenerationReference();
            assert_true(reference.has_value());
            assert_int_equal(reference->SnapshotIndex, 1);
            assert_true(reference->DataBytes > 100);

            // Simulate a crash after the app image is durable but before a
            // Raft manifest can select it.
            auto orphan = sql->PrepareSnapshotGeneration(*snapshot);
            orphanedGeneration = orphan->Reference();
            orphan->Publish();
            assert_false(*orphanedGeneration == *reference);

            // Do not reclaim any generation if the manifest-selected image
            // cannot be validated during startup reconciliation.
            auto invalidSelectedReference = *reference;
            invalidSelectedReference.DataSha256[0] ^= 1;
            bool invalidSelectedWasRejected = false;
            try { sql->ReconcileSnapshotGenerations(invalidSelectedReference); }
            catch (const std::exception&) { invalidSelectedWasRejected = true; }
            assert_true(invalidSelectedWasRejected);
            auto preservedOrphan = sql->ResolveSnapshotGeneration(*orphanedGeneration);
            assert_int_equal(preservedOrphan->Size(), orphanedGeneration->DataBytes);

            // A fresh Raft store has no selected generation, so startup must
            // reclaim published images left behind by an earlier attempt.
            TDatabase freshFile;
            const auto freshRaftPath = freshFile.Path + "-raft";
            auto freshSql = std::make_shared<TSql>(freshFile.Path, 1);
            TApplicationSnapshotGenerationResolver freshResolver =
                [freshSql](const TApplicationSnapshotGenerationReference& reference) {
                    return freshSql->ResolveSnapshotGeneration(reference);
                };
            auto freshState = durable
                ? std::static_pointer_cast<IState>(std::make_shared<TDurableState>(
                    freshRaftPath, 1, TDurableState::THook{}, freshResolver))
                : std::static_pointer_cast<IState>(std::make_shared<TDiskState>(
                    freshRaftPath, 1, TDiskState::TCommitHook{}, true, freshResolver));
            assert_false(freshState->GetApplicationSnapshotGenerationReference().has_value());
            auto unselected = freshSql->PrepareSnapshotGeneration(*snapshot);
            const auto unselectedReference = unselected->Reference();
            unselected->Publish();
            freshSql->ReconcileSnapshotGenerations(
                freshState->GetApplicationSnapshotGenerationReference());
            bool unselectedWasReclaimed = false;
            try { (void)freshSql->ResolveSnapshotGeneration(unselectedReference); }
            catch (const std::exception&) { unselectedWasReclaimed = true; }
            assert_true(unselectedWasReclaimed);
        }

        // Simulate the application database lagging behind a committed Raft
        // snapshot. Recovery must resolve the immutable app generation before
        // the request processor starts serving the node.
        assert_true(std::filesystem::remove(file.Path + ".1"));
        {
            auto sql = std::make_shared<TSql>(file.Path, 1);
            TApplicationSnapshotGenerationResolver resolver =
                [sql](const TApplicationSnapshotGenerationReference& reference) {
                    return sql->ResolveSnapshotGeneration(reference);
                };
            auto state = makeState(resolver);
            sql->ReconcileSnapshotGenerations(state->GetApplicationSnapshotGenerationReference());
            bool orphanWasReclaimed = false;
            try { (void)sql->ResolveSnapshotGeneration(*orphanedGeneration); }
            catch (const std::exception&) { orphanWasReclaimed = true; }
            assert_true(orphanWasReclaimed);
            auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
            TRequestProcessor processor(raft, sql, {});
            assert_int_equal(sql->LastAppliedIndex, 1);
            assert_true(ReadText(*sql, "SELECT value FROM raft_metadata_ WHERE key='LastAppliedIndex'") ==
                "value\n1\n");
        }
    }
#endif
}

}
int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_sql_prepare_rejects_short_query),
        cmocka_unit_test(test_sql_read_rejects_short_query),
        cmocka_unit_test(test_sql_short_statements_apply),
        cmocka_unit_test(test_sql_apply_rejects_before_progress),
        cmocka_unit_test(test_valid_sql_payload_roundtrip),
        cmocka_unit_test(test_sql_validation_runs_before_request_admission),
        cmocka_unit_test(test_sql_read_cannot_insert_update_or_delete),
        cmocka_unit_test(test_sql_read_rejects_multi_statement_mutation_before_execution),
        cmocka_unit_test(test_sql_read_cannot_change_schema),
        cmocka_unit_test(test_sql_read_rejects_connection_control_and_unsafe_functions),
        cmocka_unit_test(test_sql_read_supports_comments_ctes_and_safe_functions),
        cmocka_unit_test(test_sql_read_rejects_nul_empty_and_second_select),
        cmocka_unit_test(test_sql_read_policy_is_restored_after_rejection),
        cmocka_unit_test(test_sql_replica_local_defaults_roll_back_replicated_write),
        cmocka_unit_test(test_sql_write_cannot_escape_managed_transaction),
        cmocka_unit_test(test_sql_write_cannot_modify_progress_metadata),
        cmocka_unit_test(test_sql_failed_write_progress_survives_restart),
        cmocka_unit_test(test_sql_write_handles_trailing_comment_without_losing_progress),
        cmocka_unit_test(test_sql_oversized_value_is_consumed_without_partial_data),
        cmocka_unit_test(test_sql_endless_write_is_stopped_without_partial_data),
        cmocka_unit_test(test_sql_automatic_rollback_is_consumed_without_partial_data),
        cmocka_unit_test(test_sql_metadata_failure_rolls_back_data_and_does_not_advance),
        cmocka_unit_test(test_sql_snapshot_roundtrip_and_rejection_are_atomic),
        cmocka_unit_test(test_sql_snapshot_source_is_stable_and_matches_requested_index),
        cmocka_unit_test(test_sql_staged_snapshot_install_reuses_validated_image),
        cmocka_unit_test(test_sql_streaming_install_uses_range_backed_snapshot_payload),
        cmocka_unit_test(test_sql_streaming_snapshot_capture_and_install_exceed_complete_image_limit),
        cmocka_unit_test(test_sql_snapshot_truncation_rejects_before_replacement),
        cmocka_unit_test(test_sql_snapshot_installation_busy_failure_preserves_database),
        cmocka_unit_test(test_sql_snapshot_includes_committed_wal_pages),
        cmocka_unit_test(test_sql_snapshot_page_size_mismatch_rejects_before_replacement),
        cmocka_unit_test(test_sql_startup_restores_application_left_behind_raft_snapshot),
        cmocka_unit_test(test_sql_progress_restores_full_uint64_range),
        cmocka_unit_test(test_sql_invalid_progress_fails_closed),
        cmocka_unit_test(test_sql_busy_write_does_not_consume_entry),
        cmocka_unit_test(test_sql_write_rejects_embedded_nul_before_admission),
        cmocka_unit_test(test_sql_read_stops_at_work_budget),
        cmocka_unit_test(test_sql_read_output_budget_counts_headers_separators_and_null),
        cmocka_unit_test(test_sql_read_bounds_accumulated_rows_and_cleans_up),
        cmocka_unit_test(test_sql_read_budget_failures_recover_through_request_processor),
        cmocka_unit_test(test_sql_read_preserves_nul_bytes_and_counts_their_length),
        cmocka_unit_test(test_sql_read_rejects_invalid_limits),
        cmocka_unit_test(test_sql_read_value_limit_is_restored_before_writes),
        cmocka_unit_test(test_sql_and_raft_restart_do_not_reapply_committed_insert),
        cmocka_unit_test(test_sql_compaction_at_raft_only_boundaries),
        cmocka_unit_test(test_sql_generation_snapshot_recovers_with_raft_manifest),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
