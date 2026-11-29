#include "../examples/idempotent_kv_rsm.h"
#include "../examples/kv_messages.h"

#include <stdexcept>
#include <string>
#include <cstring>
#include <cmocka.h>
#include <cstdlib>
#include <new>
#include <filesystem>
#ifdef __linux__
#include <unistd.h>
#endif

// Lets a test fail one chosen allocation. Negative leaves allocation alone.
namespace {
thread_local long AllocationsUntilFailure = -1;
}
void* operator new(std::size_t size) {
    if (AllocationsUntilFailure >= 0 && AllocationsUntilFailure-- == 0) throw std::bad_alloc();
    if (void* memory = std::malloc(size ? size : 1)) return memory;
    throw std::bad_alloc();
}
void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }

namespace {
template<class F> void Reject(F&& f) {
    bool rejected = false;
    try { f(); } catch (const std::exception&) { rejected = true; }
    assert_true(rejected);
}

TMessageHolder<TIdempotentCommandRequest> Put(uint64_t epoch, uint64_t session,
        uint64_t sequence, std::string_view key, std::string_view value) {
    auto request = NewHoldedMessage<TIdempotentCommandRequest>(
        sizeof(TIdempotentCommandRequest) + sizeof(TKvEntry) + key.size() + value.size());
    request->Epoch = epoch;
    request->SessionIdLow = session;
    request->Sequence = sequence;
    const auto keySize = static_cast<uint16_t>(key.size());
    const auto valueSize = static_cast<uint16_t>(value.size());
    std::memcpy(request->Data, &keySize, sizeof(keySize));
    std::memcpy(request->Data + sizeof(keySize), &valueSize, sizeof(valueSize));
    if (!key.empty()) std::memcpy(request->Data + sizeof(TKvEntry), key.data(), key.size());
    if (!value.empty()) std::memcpy(request->Data + sizeof(TKvEntry) + key.size(),
        value.data(), value.size());
    return request;
}

TIdempotentOperationIdentity Identity(const TMessageHolder<TIdempotentCommandRequest>& request) {
    return {.Epoch = request->Epoch,
        .SessionIdHigh = request->SessionIdHigh,
        .SessionIdLow = request->SessionIdLow,
        .Sequence = request->Sequence,
        .PayloadDigest = ComputeIdempotentPayloadDigest(std::string_view(
            request->Data, request->Len - sizeof(TIdempotentCommandRequest)))};
}

TMessageHolder<TLogEntry> EncodeWrite(TIdempotentKvRsm& rsm,
        TMessageHolder<TIdempotentCommandRequest> request) {
    auto applicationEntry = rsm.PrepareIdempotent(request);
    applicationEntry->Term = 1;
    return EncodeIdempotentLogEntry(Identity(request), std::move(applicationEntry));
}

std::string Read(TIdempotentKvRsm& rsm, std::string_view key, uint64_t index) {
    auto request = NewHoldedMessage<TReadKv>(sizeof(TReadKv) + key.size());
    request->KeySize = static_cast<uint16_t>(key.size());
    if (!key.empty()) std::memcpy(request->Data, key.data(), key.size());
    auto response = rsm.Read(request, index).Cast<TCommandResponse>();
    return {response->Data, response->Len - sizeof(TCommandResponse)};
}

struct TStringSnapshotDataSource final : TSnapshotDataSource {
    std::string Bytes;
    size_t MaxReadBytes;
    mutable uint64_t BytesRead = 0;
    explicit TStringSnapshotDataSource(std::string bytes, size_t maxReadBytes = 5)
        : Bytes(std::move(bytes)), MaxReadBytes(maxReadBytes) { }
    uint64_t Size() const override { return Bytes.size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes.size() || destination.empty()) return 0;
        const auto count = std::min({destination.size(), MaxReadBytes,
            Bytes.size() - size_t(offset)});
        std::memcpy(destination.data(), Bytes.data() + offset, count);
        BytesRead += count;
        return count;
    }
};

struct TEndpoint final : INode {
    std::vector<TMessageHolder<TMessage>> Messages;
    void Send(TMessageHolder<TMessage> message) override { Messages.push_back(std::move(message)); }
    void Drain() override { }
};
}

void test_idempotent_kv_application_snapshot_and_session_controls(void**) {
    TIdempotencySnapshotLimits limits;
    limits.MaxActiveSessions = 2;
    limits.MaxClosedSessions = 1;
    TIdempotentKvRsm source(limits);
    auto first = Put(1, 7, 1, "key", "one");
    source.ValidateIdempotent(first);
    assert_int_equal(source.CachedResponseDataUpperBound(first), 3);
    auto firstResult = source.ApplyIdempotentLogRecord(EncodeWrite(source, first), 1);
    assert_int_equal(firstResult.ErrorCode, TCommandResponse::Success);
    assert_int_equal(firstResult.Index, 1);
    assert_true(firstResult.Data == "one");
    assert_true(Read(source, "key", 1) == "one");

    const auto snapshot = source.SaveSnapshot();
    TIdempotentKvRsm restored(limits);
    restored.LoadSnapshot(snapshot, 1);
    auto retry = restored.ApplyIdempotentLogRecord(EncodeWrite(restored, first), 2);
    assert_int_equal(retry.ErrorCode, TCommandResponse::Success);
    assert_int_equal(retry.Index, 1);
    assert_true(retry.Data == "one");
    assert_int_equal(restored.LastAppliedIndex, 2);
    assert_true(Read(restored, "key", 2) == "one");

    auto second = Put(1, 7, 2, "key", "two");
    auto secondResult = restored.ApplyIdempotentLogRecord(EncodeWrite(restored, second), 3);
    assert_int_equal(secondResult.ErrorCode, TCommandResponse::Success);
    assert_int_equal(secondResult.Index, 3);
    assert_true(Read(restored, "key", 3) == "two");

    TIdempotencyControlOperation close{
        .Kind = EIdempotencyControlKind::CloseSession,
        .Epoch = 1,
        .SessionIdLow = 7,
    };
    restored.ValidateIdempotencyControl(close);
    auto closeEntry = restored.PrepareIdempotencyControl(close);
    closeEntry->Term = 1;
    auto decodedClose = DecodeIdempotencyControlLogEntry(
        EncodeIdempotencyControlLogEntry(close, std::move(closeEntry)));
    restored.ApplyIdempotencyControl(close, std::move(decodedClose.ApplicationEntry), 4);
    restored.ValidateIdempotent(Put(1, 7, 3, "key", "three"));

    // Closed-session and active-session capacity are independent. A full
    // tombstone table must not block a different session from starting.
    auto otherSession = Put(1, 8, 1, "other", "active");
    restored.ValidateIdempotent(otherSession);
    auto otherResult = restored.ApplyIdempotentLogRecord(
        EncodeWrite(restored, otherSession), 5);
    assert_int_equal(otherResult.ErrorCode, TCommandResponse::Success);

    const auto closedSnapshot = restored.SaveSnapshot();
    TIdempotentKvRsm recovered(limits);
    recovered.LoadSnapshot(closedSnapshot, 5);
    {
        TIdempotentKvRsm replay(limits);
        replay.LoadSnapshot(closedSnapshot, 5);
        assert_int_equal(replay.ApplyIdempotentLogRecord(
            EncodeWrite(replay, Put(1, 7, 3, "key", "three")), 6).ErrorCode,
            TCommandResponse::SessionClosed);
        assert_true(Read(replay, "key", 6) == "two");
    }

    auto before = recovered.SaveSnapshot();
    auto invalid = recovered.CaptureIdempotencySnapshot();
    invalid.ApplicationData = "not a KV snapshot";
    const auto invalidBytes = EncodeIdempotencySnapshot(invalid);
    Reject([&] { recovered.LoadSnapshot(invalidBytes, 5); });
    assert_true(recovered.SaveSnapshot() == before);
    assert_true(Read(recovered, "key", 5) == "two");

    TIdempotencyControlOperation advance{
        .Kind = EIdempotencyControlKind::AdvanceEpoch,
        .Epoch = 1,
        .NewEpoch = 2,
    };
    recovered.ValidateIdempotencyControl(advance);
    auto advanceEntry = recovered.PrepareIdempotencyControl(advance);
    advanceEntry->Term = 1;
    auto decodedAdvance = DecodeIdempotencyControlLogEntry(
        EncodeIdempotencyControlLogEntry(advance, std::move(advanceEntry)));
    recovered.ApplyIdempotencyControl(advance, std::move(decodedAdvance.ApplicationEntry), 6);
    auto newEpochWrite = Put(2, 8, 1, "next", "epoch");
    auto epochResult = recovered.ApplyIdempotentLogRecord(
        EncodeWrite(recovered, newEpochWrite), 7);
    assert_int_equal(epochResult.ErrorCode, TCommandResponse::Success);
    assert_true(Read(recovered, "next", 7) == "epoch");
    auto lowerSessionId = Put(2, 3, 1, "sorted", "record");
    auto lowerResult = recovered.ApplyIdempotentLogRecord(
        EncodeWrite(recovered, lowerSessionId), 8);
    assert_int_equal(lowerResult.ErrorCode, TCommandResponse::Success);
    assert_true(!recovered.SaveSnapshot().empty());
}

void test_idempotent_snapshot_source_install_avoids_wrapper_materialization(void**) {
    TIdempotentKvRsm source;
    auto first = Put(1, 7, 1, "key", "one");
    source.ApplyIdempotentLogRecord(EncodeWrite(source, first), 1);
    auto second = Put(1, 7, 2, "key", "two");
    source.ApplyIdempotentLogRecord(EncodeWrite(source, second), 2);
    const auto encoded = source.SaveSnapshot();

    TIdempotentKvRsm target;
    auto stale = Put(1, 8, 1, "stale", "old");
    target.ApplyIdempotentLogRecord(EncodeWrite(target, stale), 1);
    TSnapshot snapshot;
    snapshot.Index = 2;
    auto sourceBytes = std::make_shared<TStringSnapshotDataSource>(encoded);
    snapshot.DataSource = sourceBytes;

    auto installation = PrepareApplicationSnapshotInstallation(target, snapshot);
    assert_true(bool(installation));
    assert_int_equal(sourceBytes->BytesRead, encoded.size());
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(Read(target, "stale", 1) == "old");
    assert_true(Read(target, "key", 1).empty());

    auto corruptBytes = encoded;
    corruptBytes.back() ^= 1;
    TSnapshot corruptSnapshot;
    corruptSnapshot.Index = 2;
    corruptSnapshot.DataSource = std::make_shared<TStringSnapshotDataSource>(std::move(corruptBytes));
    Reject([&] { PrepareApplicationSnapshotInstallation(target, corruptSnapshot); });
    assert_int_equal(target.LastAppliedIndex, 1);
    assert_true(Read(target, "stale", 1) == "old");

    InstallApplicationSnapshot(target, snapshot, std::move(installation));
    assert_int_equal(target.LastAppliedIndex, 2);
    assert_true(Read(target, "key", 2) == "two");
    assert_true(Read(target, "stale", 2).empty());
    const auto retry = target.ApplyIdempotentLogRecord(EncodeWrite(target, second), 3);
    assert_int_equal(retry.ErrorCode, TCommandResponse::Success);
    assert_int_equal(retry.Index, 2);
    assert_true(retry.Data == "two");
    assert_int_equal(target.LastAppliedIndex, 3);
    assert_true(Read(target, "key", 3) == "two");
}

void test_disk_staged_idempotent_install_uses_source_decoder(void**) {
#ifdef __linux__
    char directoryTemplate[] = "/tmp/miniraft-idempotent-install-XXXXXX";
    auto* createdDirectory = mkdtemp(directoryTemplate);
    assert_non_null(createdDirectory);
    struct TDirectoryCleanup {
        std::filesystem::path Path;
        ~TDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } cleanup{createdDirectory};

    auto operation = Put(1, 7, 1, "installed", "value");
    TIdempotentKvRsm source;
    source.ApplyIdempotentLogRecord(EncodeWrite(source, operation), 1);
    const auto image = EncodeSnapshot(TSnapshot{1, 1, {1, 3}, source.SaveSnapshot()});
    assert_true(image.size() <= TInstallSnapshotRequest::MaxChunkBytes);

    auto heapBudget = std::make_shared<TSnapshotInstallBudget>(1);
    auto stagingBudget = std::make_shared<TSnapshotInstallBudget>(image.size());
    TRaft::TLogLimits limits;
    limits.SnapshotInstallBudget = heapBudget;
    limits.SnapshotStagingBudget = stagingBudget;
    limits.SnapshotStagingDirectory = createdDirectory;
    limits.SnapshotStagingNamespace = "idempotent-test";
    auto peer = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, peer}};
    auto application = std::make_shared<TIdempotentKvRsm>();
    auto state = std::make_shared<TState>();
    {
        auto raft = std::make_shared<TRaft>(state, 3, peers, std::vector<uint32_t>{}, limits);
        TRequestProcessor processor(raft, application, peers);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + image.size());
        request->Src = 1;
        request->Dst = 3;
        request->Term = 1;
        request->Seqno = 1;
        request->SnapshotIndex = 1;
        request->SnapshotTerm = 1;
        request->TotalBytes = image.size();
        request->LeaderId = 1;
        request->Done = 1;
        std::memcpy(request->Data, image.data(), image.size());
        raft->Process(ITimeSource::Time{}, request);

        assert_int_equal(peer->Messages.size(), 1);
        const auto response = peer->Messages.back().Cast<TInstallSnapshotResponse>();
        assert_true(response->Success);
        assert_true(response->Installed);
        assert_int_equal(application->LastAppliedIndex, 1);
        assert_true(Read(*application, "installed", 1) == "value");
        const auto installedSnapshot = state->GetSnapshot();
        assert_non_null(installedSnapshot.get());
        assert_true(bool(installedSnapshot->DataSource));
        assert_true(installedSnapshot->Data.empty());
        assert_int_equal(heapBudget->UsedBytes(), 0);
        assert_int_equal(stagingBudget->UsedBytes(), image.size());
    }
    state.reset();
    assert_int_equal(heapBudget->UsedBytes(), 0);
    assert_int_equal(stagingBudget->UsedBytes(), 0);
#endif
}

void test_idempotent_kv_rejects_aggregate_response_cache_overflow(void**) {
    TIdempotencySnapshotLimits limits;
    limits.MaxActiveSessions = 2;
    limits.MaxCachedResponseBytes = 3;
    TIdempotentKvRsm rsm(limits);
    auto first = Put(1, 1, 1, "one", "abc");
    rsm.ValidateIdempotent(first);
    auto applied = rsm.ApplyIdempotentLogRecord(EncodeWrite(rsm, first), 1);
    assert_int_equal(applied.ErrorCode, TCommandResponse::Success);
    const auto before = rsm.SaveSnapshot();

    auto overLimit = Put(1, 2, 1, "two", "d");
    assert_int_equal(rsm.ApplyIdempotentLogRecord(EncodeWrite(rsm, overLimit), 2).ErrorCode,
        TCommandResponse::Overloaded);
    auto sessions = rsm.CaptureIdempotencySnapshot().Sessions;
    assert_int_equal(sessions.size(), 1);
    assert_true(Read(rsm, "one", 1) == "abc");
}

// A request which cannot apply is answered, not refused by closing its
// connection, and a replica behind the client must not refuse a valid one.
void test_idempotent_kv_answers_requests_which_cannot_apply(void**) {
    TIdempotentKvRsm behind;
    behind.ValidateIdempotent(Put(1, 7, 2, "key", "two"));

    auto state = std::make_shared<TState>();
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    TRequestProcessor processor(raft, std::make_shared<TIdempotentKvRsm>(), {});
    auto now = std::chrono::steady_clock::now();
    for (int i = 0; i < 3; ++i) {
        now += std::chrono::seconds(30);
        raft->ProcessTimeout(now);
    }
    processor.CheckStateChange();
    processor.ProcessCommitted();

    auto client = std::make_shared<TEndpoint>();
    const auto send = [&](uint64_t epoch, uint64_t sequence) {
        processor.OnIdempotentCommandRequest(Put(epoch, 7, sequence, "key", "value"), client);
        processor.ProcessCommitted();
        processor.ProcessWaiting();
        const auto response = client->Messages.back().Cast<TIdempotentCommandResponse>();
        assert_true(response->Index > 0);
        return response->ErrorCode;
    };
    assert_int_equal(send(1, 2), TCommandResponse::SequenceGap);
    assert_int_equal(send(1, 1), TCommandResponse::Success);
    assert_int_equal(send(1, 2), TCommandResponse::Success);
    assert_int_equal(send(1, 1), TCommandResponse::AlreadyCompleted);
    processor.ProposeIdempotencyControl(
        {.Kind = EIdempotencyControlKind::AdvanceEpoch, .Epoch = 1, .NewEpoch = 2});
    processor.ProcessCommitted();
    assert_int_equal(send(1, 3), TCommandResponse::StaleEpoch);
    assert_int_equal(client->Messages.size(), 5);
}

// Raft's own entries advance applied progress without touching the KV data.
void test_idempotent_kv_compacts_after_raft_only_entries(void**) {
    auto state = std::make_shared<TState>();
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto application = std::make_shared<TIdempotentKvRsm>();
    TRequestProcessor processor(raft, application, {});
    auto now = std::chrono::steady_clock::now();
    for (int i = 0; i < 3; ++i) {
        now += std::chrono::seconds(30);
        raft->ProcessTimeout(now);
    }
    processor.CheckStateChange();
    const auto compact = [&] {
        processor.ProcessCommitted();
        const auto snapshot = raft->CompactShared();
        assert_int_equal(snapshot->Index, application->LastAppliedIndex);
        TIdempotentKvRsm restored;
        restored.LoadSnapshot(snapshot->MaterializeData(), snapshot->Index);
        assert_true(restored.CaptureIdempotencySnapshot() == application->CaptureIdempotencySnapshot());
        return snapshot->Index;
    };
    const auto noop = compact(); // Only the leader's no-op has applied.

    auto client = std::make_shared<TEndpoint>();
    processor.OnIdempotentCommandRequest(Put(1, 7, 1, "key", "one"), client);
    assert_true(compact() > noop);
    processor.ProposeIdempotencyControl(
        {.Kind = EIdempotencyControlKind::AdvanceEpoch, .Epoch = 1, .NewEpoch = 2});
    processor.ProposeIdempotencyControl(
        {.Kind = EIdempotencyControlKind::AdvanceEpoch, .Epoch = 1, .NewEpoch = 2});
    compact(); // The last entry was skipped.
    assert_true(Read(*application, "key", application->LastAppliedIndex) == "one");
}

// A write which runs out of memory must publish neither the data nor the
// session record, wherever the allocation fails.
void test_idempotent_kv_write_is_atomic_when_allocation_fails(void**) {
    TIdempotentKvRsm rsm;
    uint64_t index = 0;
    size_t failures = 0;
    // New sessions and keys grow the containers; later writes replace and erase.
    const auto write = [&](uint64_t session, uint64_t sequence, const std::string& key,
            const std::string& value, bool idempotent) {
        auto request = Put(1, session, sequence, key, value);
        auto entry = EncodeWrite(rsm, request);
        auto plain = rsm.PrepareIdempotent(request);
        ++index;
        for (long allowed = 0;; ++allowed) {
            const auto before = rsm.CaptureIdempotencySnapshot();
            bool failed = false;
            uint32_t error = TCommandResponse::Success;
            AllocationsUntilFailure = allowed;
            try {
                if (idempotent) error = rsm.ApplyIdempotentLogRecord(entry, index).ErrorCode;
                else rsm.Write(plain, index);
            } catch (const std::bad_alloc&) { failed = true; }
            AllocationsUntilFailure = -1;
            if (!failed) {
                assert_int_equal(error, TCommandResponse::Success);
                break;
            }
            ++failures;
            assert_true(rsm.CaptureIdempotencySnapshot() == before);
        }
        assert_int_equal(rsm.LastAppliedIndex, index);
    };
    const std::string longText(64, 'x'); // Beyond the small string buffer.
    for (uint64_t session = 40; session > 0; --session)
        write(session, 1, longText + std::to_string(session), longText, true);
    write(7, 2, longText + "7", longText + "again", true);
    write(8, 2, longText + "8", "", true);
    write(41, 1, longText + "plain", longText, false);
    assert_true(failures > 100);
    assert_true(Read(rsm, longText + "7", index) == longText + "again");
    assert_true(Read(rsm, longText + "8", index).empty());
    assert_true(Read(rsm, longText + "plain", index) == longText);
    const auto sessions = rsm.CaptureIdempotencySnapshot().Sessions;
    assert_int_equal(sessions.size(), 40);
    for (size_t i = 0; i < sessions.size(); ++i) assert_int_equal(sessions[i].SessionIdLow, i + 1);
}

void test_idempotent_snapshot_capture_uses_staging_budget(void**) {
#ifdef __linux__
    char directoryTemplate[] = "/tmp/miniraft-idempotent-capture-XXXXXX";
    auto* createdDirectory = mkdtemp(directoryTemplate);
    assert_non_null(createdDirectory);
    struct TDirectoryCleanup {
        std::filesystem::path Path;
        ~TDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } cleanup{createdDirectory};

    auto state = std::make_shared<TState>();
    state->CurrentTerm = 1;
    auto entry = NewHoldedMessage<TLogEntry>();
    entry->Term = 1;
    state->Append(entry);
    state->CommitIndex = 1;

    auto application = std::make_shared<TIdempotentKvRsm>();
    auto initial = application->CaptureIdempotencySnapshot();
    initial.LastAppliedIndex = 1;
    application->RestoreIdempotencySnapshot(std::move(initial), 1);
    const auto expectedImage = application->SaveSnapshot();

    auto heapBudget = std::make_shared<TSnapshotInstallBudget>(1);
    auto stagingBudget = std::make_shared<TSnapshotInstallBudget>(1024);
    TRaft::TLogLimits limits;
    limits.SnapshotInstallBudget = heapBudget;
    limits.SnapshotStagingBudget = stagingBudget;
    limits.SnapshotStagingDirectory = createdDirectory;
    limits.SnapshotStagingNamespace = "idempotent-test";
    std::shared_ptr<const TSnapshot> snapshot;
    {
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{},
            std::vector<uint32_t>{}, limits);
        TRequestProcessor processor(raft, application, {});
        snapshot = raft->CompactShared();
        assert_true(snapshot->Data.empty());
        assert_true(bool(snapshot->DataSource));
        assert_true(snapshot->MaterializeData() == expectedImage);
        assert_true(DecodeIdempotencySnapshot(snapshot->MaterializeData()) ==
            application->CaptureIdempotencySnapshot());
        assert_int_equal(heapBudget->UsedBytes(), 0);
        assert_int_equal(stagingBudget->UsedBytes(), expectedImage.size());
    }
    state.reset();
    assert_int_equal(stagingBudget->UsedBytes(), expectedImage.size());
    snapshot.reset();
    assert_int_equal(stagingBudget->UsedBytes(), 0);

    auto rejectedState = std::make_shared<TState>();
    rejectedState->CurrentTerm = 1;
    auto rejectedEntry = NewHoldedMessage<TLogEntry>();
    rejectedEntry->Term = 1;
    rejectedState->Append(rejectedEntry);
    rejectedState->CommitIndex = 1;
    auto rejectedHeapBudget = std::make_shared<TSnapshotInstallBudget>(1);
    auto rejectedStagingBudget = std::make_shared<TSnapshotInstallBudget>(expectedImage.size() - 1);
    limits.SnapshotInstallBudget = rejectedHeapBudget;
    limits.SnapshotStagingBudget = rejectedStagingBudget;
    {
        auto raft = std::make_shared<TRaft>(rejectedState, 1, TNodeDict{},
            std::vector<uint32_t>{}, limits);
        TRequestProcessor processor(raft, application, {});
        Reject([&] { raft->Compact(); });
    }
    assert_int_equal(rejectedState->SnapshotIndex, 0);
    assert_int_equal(rejectedHeapBudget->UsedBytes(), 0);
    assert_int_equal(rejectedStagingBudget->UsedBytes(), 0);
#endif
}

int main() {
    const struct CMUnitTest tests[] = {
        cmocka_unit_test(test_idempotent_kv_application_snapshot_and_session_controls),
        cmocka_unit_test(test_idempotent_snapshot_source_install_avoids_wrapper_materialization),
        cmocka_unit_test(test_disk_staged_idempotent_install_uses_source_decoder),
        cmocka_unit_test(test_idempotent_kv_rejects_aggregate_response_cache_overflow),
        cmocka_unit_test(test_idempotent_kv_answers_requests_which_cannot_apply),
        cmocka_unit_test(test_idempotent_kv_compacts_after_raft_only_entries),
        cmocka_unit_test(test_idempotent_kv_write_is_atomic_when_allocation_fails),
        cmocka_unit_test(test_idempotent_snapshot_capture_uses_staging_budget),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
