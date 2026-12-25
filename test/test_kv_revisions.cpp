#include "../examples/kv.h"
#include "../examples/kv_messages.h"
#include "../examples/kv_ops.h"

#include <miniraft/snapshot.h>
#include <miniraft/snapshot_codec.h>

#include <cstring>
#include <gtest/gtest.h>

using namespace NKvOps;

namespace {

TMessageHolder<TLogEntry> Entry(TKv& kv, const TMessageHolder<TCommandRequest>& command) {
    kv.Validate(command);
    return kv.Prepare(command);
}

TMessageHolder<TCommandRequest> Set(const std::string& key, const std::string& value) {
    auto command = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + key.size() + value.size());
    command->Flags = TCommandRequest::EWrite;
    command->KeySize = key.size();
    command->ValSize = value.size();
    memcpy(command->TKvEntry::Data, key.data(), key.size());
    memcpy(command->TKvEntry::Data + key.size(), value.data(), value.size());
    return command;
}

void Apply(TKv& kv, const std::string& key, const std::string& value, uint64_t index) {
    kv.Write(Entry(kv, Set(key, value)), index);
}

// Applies a transaction through the log entry path, as replicas do.
TTxnResult Txn(TKv& kv, const TTxn& txn, uint64_t index, uint32_t* error = nullptr, std::string* reason = nullptr) {
    auto reply = kv.Write(Entry(kv, MakeTxnRequest(txn)), index).Cast<TCommandResponse>();
    EXPECT_EQ(reply->Index, index);
    const std::string data(reply->Data, reply->Len - sizeof(TCommandResponse));
    if (error) *error = reply->ErrorCode;
    if (reply->ErrorCode != TCommandResponse::Success) {
        if (reason) *reason = data;
        return {};
    }
    return DecodeTxnResult(data);
}

TRangeResult Range(TKv& kv, TRangeOp range) {
    auto request = MakeRangeRequest(range);
    kv.Validate(request);
    auto reply = kv.Read(request, kv.LastAppliedIndex).Cast<TCommandResponse>();
    return DecodeRangeResult(std::string_view(reply->Data, reply->Len - sizeof(TCommandResponse)));
}

std::optional<TKeyValue> Get(TKv& kv, const std::string& key) {
    auto result = Range(kv, {.Key = key});
    if (result.Kvs.empty()) return std::nullopt;
    return result.Kvs.front();
}

TKeyValue Kv(std::string key, std::string value, uint64_t create, uint64_t mod, uint64_t version) {
    return {.Key = std::move(key), .Value = std::move(value), .CreateRevision = create, .ModRevision = mod,
            .Version = version};
}

TCompare CompareMod(const std::string& key, uint64_t revision) {
    return {.Target = ECompareTarget::Mod, .Result = ECompareResult::Equal, .Key = key, .Number = revision};
}

std::vector<std::string> Keys(const TRangeResult& result) {
    std::vector<std::string> keys;
    for (const auto& kv : result.Kvs) keys.push_back(kv.Key);
    return keys;
}

} // namespace

TEST(KvRevisions, legacy_writes_set_create_and_mod_revisions_and_version) {
    TKv kv;
    Apply(kv, "a", "1", 3);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "1", 3, 3, 1));
    Apply(kv, "a", "2", 5);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "2", 3, 5, 2));
    Apply(kv, "a", "", 6);  // An empty legacy value deletes.
    EXPECT_FALSE(Get(kv, "a"));
    Apply(kv, "a", "3", 9);  // Created again: a new create revision and version 1.
    EXPECT_EQ(Get(kv, "a"), Kv("a", "3", 9, 9, 1));
}

TEST(KvRevisions, compare_and_swap_on_mod_revision) {
    TKv kv;
    Apply(kv, "leader", "n1", 2);
    TTxn swap{.Compares = {CompareMod("leader", 2)},
              .Success = {TPutOp{.Key = "leader", .Value = "n2"}},
              .Failure = {TRangeOp{.Key = "leader"}}};
    auto first = Txn(kv, swap, 3);
    ASSERT_TRUE(first.Succeeded);
    EXPECT_EQ(Get(kv, "leader"), Kv("leader", "n2", 2, 3, 2));
    // The same compare now fails, and the failure branch reads the current value.
    auto second = Txn(kv, swap, 4);
    ASSERT_FALSE(second.Succeeded);
    ASSERT_EQ(second.Results.size(), 1u);
    EXPECT_EQ(std::get<TRangeResult>(second.Results[0]).Kvs, std::vector{Kv("leader", "n2", 2, 3, 2)});
    EXPECT_EQ(kv.LastAppliedIndex, 4u);
}

TEST(KvRevisions, create_if_absent_compares_create_revision_zero) {
    TKv kv;
    TTxn create{.Compares = {{.Target = ECompareTarget::Create, .Key = "lock", .Number = 0}},
                .Success = {TPutOp{.Key = "lock", .Value = "me"}}};
    EXPECT_TRUE(Txn(kv, create, 1).Succeeded);
    EXPECT_FALSE(Txn(kv, create, 2).Succeeded);
    EXPECT_EQ(Get(kv, "lock"), Kv("lock", "me", 1, 1, 1));
}

TEST(KvRevisions, compares_follow_etcd_for_missing_keys_and_ranges) {
    TKv kv;
    Apply(kv, "p/a", "1", 1);
    Apply(kv, "p/b", "2", 2);
    const auto holds = [&](TCompare compare) {
        return Txn(kv, {.Compares = {std::move(compare)}}, kv.LastAppliedIndex + 1).Succeeded;
    };
    // A missing key: a value compare is false, version and revisions are 0.
    EXPECT_FALSE(holds({.Target = ECompareTarget::Value, .Result = ECompareResult::NotEqual, .Key = "x", .Value = "v"}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Version, .Key = "x", .Number = 0}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Lease, .Key = "x", .Number = 0}));
    // Over a range, every key must satisfy it.
    EXPECT_TRUE(holds({.Target = ECompareTarget::Mod, .Result = ECompareResult::Less, .Key = "p/", .RangeEnd = "p0",
                       .Number = 3}));
    EXPECT_FALSE(holds({.Target = ECompareTarget::Mod, .Result = ECompareResult::Greater, .Key = "p/",
                        .RangeEnd = "p0", .Number = 1}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Value, .Result = ECompareResult::Greater, .Key = "p/b", .Value = "1"}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Version, .Result = ECompareResult::Equal, .Key = "p/a", .Number = 1}));
}

TEST(KvRevisions, txn_puts_and_deletes_share_one_revision_and_see_their_own_writes) {
    TKv kv;
    Apply(kv, "a", "old", 1);
    Apply(kv, "b", "gone", 2);
    auto result = Txn(kv, {.Success = {
        TPutOp{.Key = "a", .Value = "new", .PrevKv = true},
        TPutOp{.Key = "c", .Value = ""},  // Extended puts may store an empty value.
        TDeleteOp{.Key = "b", .PrevKv = true},
        TRangeOp{.Key = "a", .RangeEnd = std::string("\0", 1)},
    }}, 7);
    ASSERT_TRUE(result.Succeeded);
    ASSERT_EQ(result.Results.size(), 4u);
    EXPECT_EQ(std::get<TPutResult>(result.Results[0]).PrevKv, Kv("a", "old", 1, 1, 1));
    EXPECT_FALSE(std::get<TPutResult>(result.Results[1]).PrevKv);
    EXPECT_EQ(std::get<TDeleteResult>(result.Results[2]).Deleted, 1u);
    EXPECT_EQ(std::get<TDeleteResult>(result.Results[2]).PrevKvs, std::vector{Kv("b", "gone", 2, 2, 1)});
    EXPECT_EQ(std::get<TRangeResult>(result.Results[3]).Kvs,
              (std::vector{Kv("a", "new", 1, 7, 2), Kv("c", "", 7, 7, 1)}));
    EXPECT_EQ(Range(kv, {.Key = "a", .RangeEnd = "z"}).Kvs,
              (std::vector{Kv("a", "new", 1, 7, 2), Kv("c", "", 7, 7, 1)}));
}

TEST(KvRevisions, ranges_follow_etcd_range_end_limit_and_count) {
    TKv kv;
    uint64_t index = 0;
    for (std::string key : {"a", "b/1", "b/2", "b/3", "c"}) Apply(kv, key, "v" + key, ++index);
    EXPECT_EQ(Keys(Range(kv, {.Key = "b/", .RangeEnd = "b0"})), (std::vector<std::string>{"b/1", "b/2", "b/3"}));
    EXPECT_EQ(Keys(Range(kv, {.Key = "b/2", .RangeEnd = std::string("\0", 1)})),
              (std::vector<std::string>{"b/2", "b/3", "c"}));
    EXPECT_EQ(Range(kv, {.Key = std::string("\0", 1), .RangeEnd = std::string("\0", 1)}).Count, 5u);
    EXPECT_TRUE(Range(kv, {.Key = "c", .RangeEnd = "a"}).Kvs.empty());
    EXPECT_TRUE(Range(kv, {.Key = "zz", .RangeEnd = "a"}).Kvs.empty());
    auto limited = Range(kv, {.Key = "b/", .RangeEnd = "b0", .Limit = 2});
    EXPECT_EQ(Keys(limited), (std::vector<std::string>{"b/1", "b/2"}));
    EXPECT_TRUE(limited.More);
    EXPECT_EQ(limited.Count, 3u);
    auto counted = Range(kv, {.Key = "b/", .RangeEnd = "b0", .CountOnly = true});
    EXPECT_TRUE(counted.Kvs.empty());
    EXPECT_EQ(counted.Count, 3u);
    auto keysOnly = Range(kv, {.Key = "a", .KeysOnly = true});
    ASSERT_EQ(keysOnly.Kvs.size(), 1u);
    EXPECT_EQ(keysOnly.Kvs[0], Kv("a", "", 1, 1, 1));
}

TEST(KvRevisions, ranges_at_other_revisions_are_refused) {
    TKv kv;
    Apply(kv, "a", "1", 4);
    EXPECT_EQ(Range(kv, {.Key = "a", .Revision = 4}).Kvs.size(), 1u);
    EXPECT_THROW(Range(kv, {.Key = "a", .Revision = 3}), TMessageError);
    EXPECT_THROW(Range(kv, {.Key = "a", .Revision = 5}), TMessageError);
}

TEST(KvRevisions, a_rejected_txn_changes_nothing_and_consumes_its_index) {
    TKv kv;
    Apply(kv, "a", "1", 1);
    const auto before = kv.SaveSnapshot();
    uint32_t error = 0;
    std::string reason;
    // The first put would apply, but the second needs a key that is missing.
    Txn(kv, {.Success = {TPutOp{.Key = "a", .Value = "2"}, TPutOp{.Key = "missing", .IgnoreValue = true}}}, 2,
        &error, &reason);
    EXPECT_EQ(error, TCommandResponse::ApplicationRejected);
    EXPECT_EQ(reason, "etcdserver: key not found");
    EXPECT_EQ(kv.LastAppliedIndex, 2u);
    TKv expected;
    expected.LoadSnapshot(before, 1);
    EXPECT_EQ(Get(kv, "a"), Get(expected, "a"));
    EXPECT_EQ(Range(kv, {.Key = std::string("\0", 1), .RangeEnd = std::string("\0", 1)}).Count, 1u);
}

TEST(KvRevisions, ignore_value_keeps_the_value_and_bumps_the_version) {
    TKv kv;
    Apply(kv, "a", "keep", 1);
    ASSERT_TRUE(Txn(kv, {.Success = {TPutOp{.Key = "a", .IgnoreValue = true}}}, 2).Succeeded);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "keep", 1, 2, 2));
}

TEST(KvRevisions, invalid_txns_are_refused_before_they_reach_the_log) {
    TKv kv;
    const auto refused = [&](TTxn txn) {
        EXPECT_THROW(MakeTxnRequest(txn), TMessageError);
        // A request built without the client-side check is refused by Validate too.
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + EncodeTxnPayload(txn).size());
        request->Flags = TCommandRequest::EWrite;
        const auto payload = EncodeTxnPayload(txn);
        memcpy(request->Data, payload.data(), payload.size());
        EXPECT_THROW(kv.Validate(request), TMessageError);
    };
    refused({.Success = {TPutOp{.Key = "a", .Value = "1"}, TPutOp{.Key = "a", .Value = "2"}}});
    refused({.Success = {TPutOp{.Key = "p/a", .Value = "1"}, TDeleteOp{.Key = "p/", .RangeEnd = "p0"}}});
    refused({.Success = {TPutOp{.Key = "", .Value = "1"}}});
    refused({.Success = {TPutOp{.Key = "a", .Value = std::string(MaxValueBytes + 1, 'x')}}});
    refused({.Success = {TPutOp{.Key = "a", .Value = "1", .Lease = uint64_t(-1)}}});
    TTxn many;
    for (size_t i = 0; i <= MaxTxnOps; ++i) many.Success.push_back(TPutOp{.Key = "k" + std::to_string(i)});
    refused(many);
    // The same key in different branches is fine.
    EXPECT_NO_THROW(MakeTxnRequest({.Success = {TPutOp{.Key = "a"}}, .Failure = {TPutOp{.Key = "a"}}}));
}

TEST(KvRevisions, encodings_round_trip_and_reject_truncation) {
    TTxn txn{.Compares = {{.Target = ECompareTarget::Value, .Result = ECompareResult::Less, .Key = "k",
                           .RangeEnd = "l", .Value = std::string("v\0", 2)},
                          CompareMod("m", 9)},
             .Success = {TPutOp{.Key = "k", .Value = "v", .PrevKv = true},
                         TDeleteOp{.Key = "d", .RangeEnd = "e", .PrevKv = true}},
             .Failure = {TRangeOp{.Key = "r", .RangeEnd = "s", .Limit = 3, .KeysOnly = true}}};
    const auto payload = EncodeTxnPayload(txn);
    ASSERT_TRUE(IsExtendedWrite(payload));
    ASSERT_FALSE(IsExtendedRead(payload));
    const auto decoded = DecodeTxnPayload(payload);
    EXPECT_EQ(EncodeTxnPayload(decoded), payload);
    for (size_t size = 0; size < payload.size(); ++size)
        EXPECT_ANY_THROW(DecodeTxnPayload(payload.substr(0, size))) << size;
    EXPECT_THROW(DecodeTxnPayload(payload + "x"), TMessageError);

    TTxnResult result{.Succeeded = true, .Results = {
        TRangeResult{.Kvs = {Kv("a", "1", 1, 2, 3)}, .More = true, .Count = 4},
        TPutResult{.PrevKv = Kv("b", "", 5, 6, 7)},
        TDeleteResult{.Deleted = 2, .PrevKvs = {Kv("c", "x", 1, 1, 1)}}}};
    const auto data = EncodeTxnResult(result);
    EXPECT_EQ(EncodeTxnResult(DecodeTxnResult(data)), data);
    for (size_t size = 0; size < data.size(); ++size) EXPECT_ANY_THROW(DecodeTxnResult(data.substr(0, size)));
}

TEST(KvRevisions, snapshots_keep_revisions_in_every_capture_and_install_path) {
    TStreamingKv kv;
    Apply(kv, "a", "1", 1);
    Apply(kv, "a", "2", 2);
    ASSERT_TRUE(Txn(kv, {.Success = {TPutOp{.Key = "b", .Value = ""}}}, 3).Succeeded);
    const auto bytes = kv.SaveSnapshot();
    ASSERT_EQ(bytes.substr(0, 8), "MRKV0002");
    ASSERT_EQ(kv.SnapshotSizeUpperBound().value(), bytes.size());

    struct TSink : ISnapshotSink {
        std::string Data;
        void Write(std::span<const char> bytes) override { Data.append(bytes.data(), bytes.size()); }
    } streamed;
    kv.WriteSnapshot(3, streamed);
    EXPECT_EQ(streamed.Data, bytes);

    kv.EnableRetainedSnapshotSources();
    auto frozen = kv.OpenSnapshotSource(3);
    ASSERT_TRUE(frozen);
    std::string read(frozen->Size(), '\0');
    for (size_t offset = 0; offset < read.size();) {
        const auto count = frozen->Read(offset, std::span<char>(read.data() + offset, std::min<size_t>(7, read.size() - offset)));
        ASSERT_GT(count, 0u);
        offset += count;
    }
    EXPECT_EQ(read, bytes);

    const auto check = [](TKv& restored) {
        EXPECT_EQ(Get(restored, "a"), Kv("a", "2", 1, 2, 2));
        EXPECT_EQ(Get(restored, "b"), Kv("b", "", 3, 3, 1));
        EXPECT_EQ(restored.LastAppliedIndex, 3u);
    };
    TKv loaded;
    loaded.LoadSnapshot(bytes, 3);
    check(loaded);
    TStreamingKv installed;
    struct TSource : TSnapshotDataSource {
        std::string Bytes;
        uint64_t Size() const override { return Bytes.size(); }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            const auto count = std::min<size_t>(destination.size(), Bytes.size() - offset);
            memcpy(destination.data(), Bytes.data() + offset, count);
            return count;
        }
    } source;
    source.Bytes = bytes;
    installed.PrepareSnapshotInstallation(source, 3)->Install();
    check(installed);
    // A revision past the image's index is invalid.
    TKv early;
    EXPECT_ANY_THROW(early.LoadSnapshot(bytes, 2));
}

TEST(KvRevisions, legacy_snapshots_load_with_the_image_index_as_revisions) {
    std::string legacy = "MRKV0001";
    NSnapshotCodec::Put(legacy, 1, 8);
    NSnapshotCodec::Put(legacy, 1, 4);
    NSnapshotCodec::Put(legacy, 3, 4);
    NSnapshotCodec::Append(legacy, "k");
    NSnapshotCodec::Append(legacy, "old");
    TKv kv;
    kv.LoadSnapshot(legacy, 12);
    EXPECT_EQ(Get(kv, "k"), Kv("k", "old", 12, 12, 1));
    Apply(kv, "k", "new", 13);
    EXPECT_EQ(Get(kv, "k"), Kv("k", "new", 12, 13, 2));
}
