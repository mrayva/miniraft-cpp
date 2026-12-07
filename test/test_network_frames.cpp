#include <miniraft/net/server.h>
#include <algorithm>
#include <unordered_map>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

namespace {
struct TMinimalRsm : IRsm {
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t) override { return {}; }
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry>, uint64_t) override { return {}; }
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override { return {}; }
    bool SupportsApplicationSnapshotInstall() const override { return true; }
};

// Immediate deterministic I/O: no sockets, sleeps, pollers or wall clock.
struct TStream {
    std::vector<char> Bytes;
    size_t Position = 0;
    size_t Chunk = SIZE_MAX;
    size_t MaxRequested = 0;
    unsigned Reads = 0;
    std::vector<char> Output;
    NNet::TValueTask<ssize_t> ReadSome(void* out, size_t length) {
        ++Reads;
        MaxRequested = std::max(MaxRequested, length);
        const auto count = std::min({length, Chunk, Bytes.size() - Position});
        if (count) memcpy(out, Bytes.data() + Position, count);
        Position += count;
        co_return count;
    }
    NNet::TValueTask<ssize_t> WriteSome(const void* data, size_t length) {
        const auto count = std::min(length, Chunk);
        auto bytes = static_cast<const char*>(data);
        Output.insert(Output.end(), bytes, bytes + count);
        co_return count;
    }
    void Add(uint32_t type, uint32_t length) {
        const char* a = reinterpret_cast<const char*>(&type);
        const char* b = reinterpret_cast<const char*>(&length);
        Bytes.insert(Bytes.end(), a, a + sizeof(type));
        Bytes.insert(Bytes.end(), b, b + sizeof(length));
    }
    template<class T> void Add(TMessageHolder<T> message) {
        auto data = reinterpret_cast<const char*>(message.Mes);
        Bytes.insert(Bytes.end(), data, data + message->Len);
    }
};
TMessageHolder<TMessage> Read(TStream& stream) {
    auto task = TMessageReader(stream).Read();
    assert_true(task.done());
    return task.await_resume();
}
bool Rejected(TStream& stream) {
    try { Read(stream); } catch (const std::runtime_error&) { return true; }
    return false;
}

void test_fragmented_header_and_body_are_read_exactly(void**) {
    TStream stream;
    stream.Chunk = 1;
    auto original = NewHoldedMessage(TRequestVoteRequest{.LastLogIndex = 7, .LastLogTerm = 2, .CandidateId = 1});
    stream.Add(original);
    bool complete = false;
    try {
        auto received = Read(stream).Cast<TRequestVoteRequest>();
        assert_int_equal(received->LastLogIndex, 7);
        assert_int_equal(received->LastLogTerm, 2);
        assert_int_equal(stream.Position, original->Len);
        complete = true;
    } catch (const std::runtime_error&) {}
    assert_true(complete);
}
void test_short_fixed_frame_is_rejected(void**) {
    TStream stream;
    stream.Add(uint32_t(EMessageType::REQUEST_VOTE_REQUEST), sizeof(TMessage));
    assert_true(Rejected(stream));
}
void test_unknown_types_and_short_snapshot_headers_are_rejected(void**) {
    for (auto type : {0u, 6u, 7u, 10u, UINT32_MAX}) {
        TStream stream;
        stream.Add(type, sizeof(TMessage));
        assert_true(Rejected(stream));
    }
}
void test_append_entries_rejects_non_log_child(void**) {
    TStream stream;
    stream.Add(NewHoldedMessage(TAppendEntriesRequest{.Nentries = 1}));
    stream.Add(NewHoldedMessage<TCommandRequest>());
    assert_true(Rejected(stream));
}
void test_append_entries_rejects_nested_append(void**) {
    TStream stream;
    stream.Add(NewHoldedMessage(TAppendEntriesRequest{.Nentries = 1}));
    stream.Add(NewHoldedMessage<TAppendEntriesRequest>());
    assert_true(Rejected(stream));
}
void test_oversized_frame_is_rejected_before_body_read(void**) {
    TStream stream;
    stream.Add(uint32_t(EMessageType::COMMAND_REQUEST), 16 * 1024 * 1024 + 1);
    assert_true(Rejected(stream));
    assert_true(stream.MaxRequested <= sizeof(TMessage));
}
void test_all_truncated_headers_are_rejected(void**) {
    for (size_t size = 0; size < sizeof(TMessage); ++size) {
        TStream stream;
        stream.Add(uint32_t(EMessageType::COMMAND_REQUEST), sizeof(TCommandRequest));
        stream.Bytes.resize(size);
        stream.Chunk = 1;
        assert_true(Rejected(stream));
    }
}
void test_invalid_lengths_are_rejected_before_body_read(void**) {
    for (auto length : {0u, 1u, 7u, 8u, 15u, UINT32_MAX}) {
        TStream stream;
        stream.Add(uint32_t(EMessageType::COMMAND_REQUEST), length);
        assert_true(Rejected(stream));
        assert_int_equal(stream.Reads, 1);
    }
    TStream stream;
    stream.Add(uint32_t(EMessageType::REQUEST_VOTE_REQUEST), sizeof(TRequestVoteRequest) + 1);
    assert_true(Rejected(stream));
    assert_int_equal(stream.Reads, 1);
}
void test_all_truncated_bodies_are_rejected(void**) {
    auto message = NewHoldedMessage<TRequestVoteRequest>();
    for (size_t size = sizeof(TMessage); size < message->Len; ++size) {
        TStream stream;
        stream.Add(message);
        stream.Bytes.resize(size);
        stream.Chunk = 3;
        assert_true(Rejected(stream));
    }
}
void test_count_and_minimum_batch_budget_are_checked_before_children(void**) {
    for (auto count : {4097u, UINT32_MAX}) {
        TStream stream;
        stream.Add(NewHoldedMessage(TAppendEntriesRequest{.Nentries = count}));
        assert_true(Rejected(stream));
        assert_int_equal(stream.Reads, 2);
    }
    TStream stream;
    stream.Add(NewHoldedMessage(TAppendEntriesRequest{.Nentries = 1}));
    TMessageLimits limits;
    limits.MaxBatchBytes = sizeof(TAppendEntriesRequest) + sizeof(TLogEntry) - 1;
    auto task = TMessageReader(stream, limits).Read();
    bool rejected = false;
    try { task.await_resume(); } catch (const TMessageError&) { rejected = true; }
    assert_true(rejected);
    assert_int_equal(stream.Reads, 2);
}
void test_aggregate_budget_is_shared_between_entries(void**) {
    for (bool enough : {false, true}) {
        TStream stream;
        stream.Add(NewHoldedMessage(TAppendEntriesRequest{.Nentries = 2}));
        stream.Add(NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1));
        stream.Add(NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1));
        TMessageLimits limits;
        limits.MaxBatchBytes = stream.Bytes.size() - (enough ? 0 : 1);
        auto task = TMessageReader(stream, limits).Read();
        bool rejected = false;
        try {
            auto message = task.await_resume();
            assert_int_equal(message.PayloadSize, 2);
        } catch (const TMessageError&) { rejected = true; }
        assert_int_equal(rejected, !enough);
        if (!enough) assert_int_equal(stream.Position,
            sizeof(TAppendEntriesRequest) + sizeof(TLogEntry) + 1 + sizeof(TMessage));
    }
}
void test_inbound_frame_budget_is_held_until_all_message_copies_are_released(void**) {
    auto original = NewHoldedMessage(TRequestVoteRequest{
        .LastLogIndex = 7, .LastLogTerm = 2, .CandidateId = 1});
    auto budget = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{original->Len});

    TStream first;
    first.Add(original);
    auto firstTask = TMessageReader(first, {}, budget).Read();
    auto received = firstTask.await_resume();
    auto retainedCopy = received.Cast<TRequestVoteRequest>();
    received = {};

    TStream blocked;
    blocked.Add(original);
    auto blockedTask = TMessageReader(blocked, {}, budget).Read();
    bool rejected = false;
    try { (void)blockedTask.await_resume(); }
    catch (const TMessageError&) { rejected = true; }
    assert_true(rejected);

    retainedCopy = {};
    TStream recovered;
    recovered.Add(original);
    auto recoveredTask = TMessageReader(recovered, {}, budget).Read();
    auto recoveredMessage = recoveredTask.await_resume();
    assert_int_equal(recoveredMessage.Cast<TRequestVoteRequest>()->CandidateId, 1);
}
void test_inbound_budget_is_aggregated_across_servers(void**) {
    auto processBudget = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{1024, SIZE_MAX, std::chrono::milliseconds::zero()});
    const TInboundMessageBudgetLimits localLimits{
        1024, 1, std::chrono::milliseconds::zero()};
    auto firstServerBudget = std::make_shared<TInboundMessageBudget>(localLimits, processBudget);
    auto secondServerBudget = std::make_shared<TInboundMessageBudget>(localLimits, processBudget);

    // Connection admission remains local to each server.
    auto firstConnection = firstServerBudget->TryReserveConnection();
    auto secondConnection = secondServerBudget->TryReserveConnection();
    assert_true(bool(firstConnection));
    assert_true(bool(secondConnection));
    firstConnection.reset();
    secondConnection.reset();

    auto retainedFrame = firstServerBudget->TryReserve(700);
    assert_true(bool(retainedFrame));
    firstServerBudget.reset();
    assert_false(bool(secondServerBudget->TryReserve(400)));

    retainedFrame.reset();
    auto recoveredFrame = secondServerBudget->TryReserve(400);
    assert_true(bool(recoveredFrame));
}
void test_process_memory_budget_is_shared_across_transport_and_snapshot(void**) {
    TProcessMemoryBudgetLimits limits;
    limits.MaxBytes = 1024;
    limits.MaxOutboundQueueBytes = 768;
    limits.MaxInboundNetworkBytes = 768;
    limits.MaxSnapshotHeapBytes = 768;
    limits.ReservedOutboundQueueBytes = 128;
    limits.ReservedInboundNetworkBytes = 128;
    limits.ReservedSnapshotHeapBytes = 128;
    limits.MaxOutboundQueueMessages = 4;
    auto processBudget = std::make_shared<TProcessMemoryBudget>(limits);

    TOutboundQueueBudget outbound({4, 900}, {}, processBudget);
    auto inbound = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{900, SIZE_MAX, std::chrono::milliseconds::zero()},
        std::shared_ptr<TInboundMessageBudget>{}, processBudget);
    auto snapshots = std::make_shared<TSnapshotInstallBudget>(900, processBudget);

    // The other two categories' 128-byte reserves remain available.
    assert_false(outbound.TryReplace(0, 0, 1, 769));
    assert_true(outbound.TryReplace(0, 0, 1, 768));
    auto inboundLease = inbound->TryReserve(128);
    assert_true(bool(inboundLease));
    auto snapshotLease = snapshots->TryReserveLease(128);
    assert_true(bool(snapshotLease));
    assert_int_equal(processBudget->UsedTotalBytes(), 1024);
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::OutboundQueue), 768);
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::InboundNetwork), 128);
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::SnapshotHeap), 128);

    // A rejected replacement leaves all three accounting domains unchanged.
    assert_false(outbound.TryReplace(1, 768, 1, 769));
    assert_int_equal(processBudget->UsedTotalBytes(), 1024);
    snapshotLease.reset();
    inboundLease.reset();
    outbound.Release(1, 768);
    assert_int_equal(processBudget->UsedTotalBytes(), 0);
}
void test_server_rejects_process_root_different_from_raft_before_initializing(void**) {
    auto raftRoot = std::make_shared<TProcessMemoryBudget>();
    TRaft::TLogLimits limits;
    limits.ProcessMemoryBudget = raftRoot;
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1,
        TNodeDict{}, std::vector<uint32_t>{}, limits);
    auto rsm = std::make_shared<TMinimalRsm>();
    NNet::TPoll poller;

    bool rejected = false;
    try {
        TRaftServer<NNet::TSocket> server(poller, NNet::TSocket{}, raft, rsm,
            TNodeDict{}, std::make_shared<TTimeSource>());
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert_true(rejected);
    assert_false(raft->CheckCompactionMembershipReadiness().LocalApplicationSnapshotInstallSupported);
}
void test_snapshot_resize_local_rejection_does_not_leak_process_charge(void**) {
    TProcessMemoryBudgetLimits limits;
    limits.MaxBytes = 4096;
    limits.MaxOutboundQueueBytes = 2048;
    limits.MaxInboundNetworkBytes = 2048;
    limits.MaxSnapshotHeapBytes = 2048;
    limits.ReservedOutboundQueueBytes = 0;
    limits.ReservedInboundNetworkBytes = 0;
    limits.ReservedSnapshotHeapBytes = 0;
    auto processBudget = std::make_shared<TProcessMemoryBudget>(limits);
    auto snapshots = std::make_shared<TSnapshotInstallBudget>(128, processBudget);
    auto lease = snapshots->TryReserveLease(64);
    assert_true(bool(lease));

    assert_false(snapshots->TryResize(lease, 129));
    assert_int_equal(snapshots->UsedBytes(), 64);
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::SnapshotHeap), 64);
    assert_int_equal(processBudget->UsedTotalBytes(), 64);

    lease.reset();
    assert_int_equal(processBudget->UsedTotalBytes(), 0);
}
void test_snapshot_budget_binding_imports_existing_usage_atomically(void**) {
    TProcessMemoryBudgetLimits limits;
    limits.MaxBytes = 1024;
    limits.MaxOutboundQueueBytes = 768;
    limits.MaxInboundNetworkBytes = 768;
    limits.MaxSnapshotHeapBytes = 768;
    limits.ReservedOutboundQueueBytes = 128;
    limits.ReservedInboundNetworkBytes = 128;
    limits.ReservedSnapshotHeapBytes = 128;
    auto processBudget = std::make_shared<TProcessMemoryBudget>(limits);

    auto snapshots = std::make_shared<TSnapshotInstallBudget>(900);
    auto existing = snapshots->TryReserveLease(128);
    assert_true(bool(existing));
    assert_true(snapshots->BindProcessMemoryBudget(processBudget));
    assert_true(snapshots->ProcessMemoryBudget() == processBudget);
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::SnapshotHeap), 128);
    assert_false(snapshots->BindProcessMemoryBudget(
        std::make_shared<TProcessMemoryBudget>(limits)));

    existing.reset();
    assert_int_equal(snapshots->UsedBytes(), 0);
    assert_int_equal(processBudget->UsedTotalBytes(), 0);

    auto tooLarge = std::make_shared<TSnapshotInstallBudget>(900);
    auto oversizedLease = tooLarge->TryReserveLease(769);
    assert_true(bool(oversizedLease));
    assert_false(tooLarge->BindProcessMemoryBudget(processBudget));
    assert_false(bool(tooLarge->ProcessMemoryBudget()));
    assert_int_equal(tooLarge->UsedBytes(), 769);
    assert_int_equal(processBudget->UsedTotalBytes(), 0);
    oversizedLease.reset();
}
void test_legacy_transport_roots_import_usage_when_bound_to_process_budget(void**) {
    TProcessMemoryBudgetLimits limits;
    limits.MaxBytes = 1024;
    limits.MaxOutboundQueueBytes = 768;
    limits.MaxInboundNetworkBytes = 768;
    limits.MaxSnapshotHeapBytes = 768;
    limits.ReservedOutboundQueueBytes = 128;
    limits.ReservedInboundNetworkBytes = 128;
    limits.ReservedSnapshotHeapBytes = 128;
    limits.MaxOutboundQueueMessages = 4;
    auto processBudget = std::make_shared<TProcessMemoryBudget>(limits);

    auto outboundRoot = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{8, 900});
    assert_true(outboundRoot->TryReplace(0, 0, 2, 100));
    assert_true(outboundRoot->BindProcessMemoryBudget(processBudget));
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::OutboundQueue), 100);
    outboundRoot->Release(2, 100);
    assert_int_equal(processBudget->UsedTotalBytes(), 0);

    auto inboundRoot = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{900, SIZE_MAX, std::chrono::milliseconds::zero()});
    auto existingFrame = inboundRoot->TryReserve(128);
    assert_true(bool(existingFrame));
    assert_true(inboundRoot->BindProcessMemoryBudget(processBudget));
    assert_int_equal(processBudget->UsedBytes(EProcessMemoryCategory::InboundNetwork), 128);
    existingFrame.reset();
    assert_int_equal(processBudget->UsedTotalBytes(), 0);

    auto oversizedRoot = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{8, 900});
    assert_true(oversizedRoot->TryReplace(0, 0, 1, 769));
    assert_false(oversizedRoot->BindProcessMemoryBudget(processBudget));
    assert_false(bool(oversizedRoot->ProcessMemoryBudget()));
    assert_int_equal(processBudget->UsedTotalBytes(), 0);
}
void test_inbound_connection_budget_releases_admission_on_disconnect(void**) {
    auto budget = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{.MaxBytes = 1024, .MaxConnections = 1});
    auto active = budget->TryReserveConnection();
    assert_true(bool(active));
    assert_false(bool(budget->TryReserveConnection()));

    active.reset();
    auto replacement = budget->TryReserveConnection();
    assert_true(bool(replacement));

    auto frame = budget->TryReserve(1024);
    assert_true(bool(frame));
    assert_false(bool(budget->TryReserve(1)));
    replacement.reset();
    assert_true(bool(budget->TryReserveConnection()));
}
void test_idle_inbound_connection_expiry_uses_activity_deadline(void**) {
    const auto start = ITimeSource::Time{};
    std::unordered_map<uint32_t, ITimeSource::Time> activity{
        {1, start}, {2, start}, {3, start + std::chrono::seconds(2)}};
    std::vector<uint32_t> closed;
    NNet::TDetail::ExpireIdleConnections(activity, start + std::chrono::seconds(1),
        std::chrono::seconds(1), [&](uint32_t id) {
            closed.push_back(id);
            return id != 2;
        });
    std::sort(closed.begin(), closed.end());
    assert_true(closed == std::vector<uint32_t>({1, 2}));
    assert_int_equal(activity.size(), 2);
    assert_true(activity.contains(2));
    assert_true(activity.contains(3));
}
void test_eviction_picks_the_longest_idle_eligible_connection(void**) {
    using namespace std::chrono_literals;
    const auto start = ITimeSource::Time{} + 100s;
    std::unordered_map<uint32_t, ITimeSource::Time> activity{
        {1, start - 5s}, {2, start - 9s}, {3, start - 7s}, {4, start - 500ms}, {5, start + 1s}};
    auto pick = [&](auto eligible) {
        auto it = NNet::TDetail::LeastRecentlyActive(activity, start, 1s, eligible);
        return it == activity.end() ? 0u : it->first;
    };
    assert_int_equal(pick([](uint32_t) { return true; }), 2);
    // An authenticated peer (here 2) is skipped; the next oldest goes.
    assert_int_equal(pick([](uint32_t id) { return id != 2; }), 3);
    // Active within the minimum idle time, or ahead of the clock: never chosen.
    assert_int_equal(pick([](uint32_t id) { return id >= 4; }), 0);
    assert_int_equal(NNet::TDetail::LeastRecentlyActive(activity, start, 10s,
        [](uint32_t) { return true; }) == activity.end(), 1);
}
void test_connection_headroom_admits_one_replacement_per_eviction(void**) {
    auto budget = std::make_shared<TInboundMessageBudget>(
        TInboundMessageBudgetLimits{.MaxBytes = 1024, .MaxConnections = 2});
    auto a = budget->TryReserveConnection(), b = budget->TryReserveConnection();
    assert_true(a && b);
    assert_false(bool(budget->TryReserveConnection()));
    // One connection is being evicted: one newcomer may take its place now.
    auto replacement = budget->TryReserveConnection(1);
    assert_true(bool(replacement));
    assert_false(bool(budget->TryReserveConnection(1)));
    // Once the evicted one unwinds, the table is back at its limit.
    a.reset();
    assert_false(bool(budget->TryReserveConnection()));
    bool rejected = false;
    try {
        TInboundMessageBudget invalid(TInboundMessageBudgetLimits{.EvictionMinimumIdle = std::chrono::milliseconds(-1)});
    } catch (const std::invalid_argument&) { rejected = true; }
    assert_true(rejected);
}
void test_inbound_frame_budget_covers_append_entries_payload_arrays(void**) {
    auto append = NewHoldedMessage(TAppendEntriesRequest{.Nentries = 1});
    const auto payloadArrayBytes = sizeof(TMessageHolder<TMessage>);
    auto budget = std::make_shared<TInboundMessageBudget>(TInboundMessageBudgetLimits{
        uint64_t(append->Len) + payloadArrayBytes - 1});
    TStream stream;
    stream.Add(append);
    stream.Add(NewHoldedMessage<TLogEntry>());

    auto task = TMessageReader(stream, {}, budget).Read();
    bool rejected = false;
    try { (void)task.await_resume(); }
    catch (const TMessageError&) { rejected = true; }
    assert_true(rejected);
    assert_int_equal(stream.Position, append->Len);

    auto small = NewHoldedMessage<TRequestVoteRequest>();
    TStream recovered;
    recovered.Add(small);
    auto recoveredTask = TMessageReader(recovered, {}, budget).Read();
    assert_true(recoveredTask.await_resume());
}
// Delivers its bytes, then waits forever: a peer that stops sending mid-frame.
struct TStalledStream {
    std::vector<char> Bytes;
    size_t Position = 0;
    NNet::TValueTask<ssize_t> ReadSome(void* out, size_t length) {
        if (Position == Bytes.size()) co_await std::suspend_always{};
        const auto count = std::min(length, Bytes.size() - Position);
        memcpy(out, Bytes.data() + Position, count);
        Position += count;
        co_return count;
    }
    void AddHeader(uint32_t type, uint32_t length) {
        TMessage header{type, length};
        auto bytes = reinterpret_cast<const char*>(&header);
        Bytes.insert(Bytes.end(), bytes, bytes + sizeof(header));
    }
};
// Whether `bytes` more fit in the budget (released again at once).
bool Fits(const std::shared_ptr<TInboundMessageBudget>& budget, uint64_t bytes, bool untrusted = false) {
    return bool(budget->TryReserve(bytes, untrusted));
}
void test_header_only_frames_hold_the_initial_buffer_not_the_claimed_length(void**) {
    const uint64_t maxBytes = 4 << 20;
    const uint64_t initial = TMessageReader<TStalledStream>::InitialFrameBytes;
    auto budget = std::make_shared<TInboundMessageBudget>(TInboundMessageBudgetLimits{.MaxBytes = maxBytes});
    // Each claims 1 MiB: reserving claimed lengths would stop at the fourth.
    std::vector<TStalledStream> streams(16);
    std::vector<NNet::TValueTask<TMessageHolder<TMessage>>> reads;
    std::vector<std::unique_ptr<TMessageReader<TStalledStream>>> readers;
    for (auto& stream : streams) {
        stream.AddHeader(uint32_t(EMessageType::COMMAND_REQUEST), 1 << 20);
        readers.push_back(std::make_unique<TMessageReader<TStalledStream>>(stream, TMessageLimits{}, budget));
        reads.push_back(readers.back()->Read());
        assert_false(reads.back().done());
    }
    const auto held = streams.size() * initial;
    assert_true(Fits(budget, maxBytes - held));
    assert_false(Fits(budget, maxBytes - held + 1));
    // A peer's message still gets through.
    TStream peer;
    peer.Add(NewHoldedMessage<TRequestVoteRequest>());
    assert_true(TMessageReader(peer, {}, budget).Read().await_resume());
    // Dropping the stalled reads (a closed connection) releases what they held.
    reads.clear();
    assert_true(Fits(budget, maxBytes));
}
void test_a_large_frame_grows_into_exactly_its_length(void**) {
    const uint32_t length = 3 * 1024 * 1024 + 123;
    auto original = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + length - sizeof(TCommandRequest));
    for (uint32_t i = sizeof(TCommandRequest); i < length; ++i)
        reinterpret_cast<unsigned char*>(original.Mes)[i] = uint8_t(i * 7);
    // The budget is exactly the frame: growth must not reserve more in total.
    auto budget = std::make_shared<TInboundMessageBudget>(TInboundMessageBudgetLimits{.MaxBytes = length});
    TStream stream;
    stream.Chunk = 10000;
    stream.Add(original);
    {
        auto task = TMessageReader(stream, {}, budget).Read();
        assert_true(task.done());
        auto received = task.await_resume();
        assert_int_equal(received->Len, length);
        assert_memory_equal(received.Mes, original.Mes, length);
        assert_false(Fits(budget, 1));
    }
    assert_true(Fits(budget, length));
}
void test_untrusted_frames_are_held_to_their_share(void**) {
    auto budget = std::make_shared<TInboundMessageBudget>(TInboundMessageBudgetLimits{
        .MaxBytes = 4 << 20, .MaxUntrustedBytes = 1 << 20});
    const uint64_t initial = TMessageReader<TStalledStream>::InitialFrameBytes;
    std::vector<TStalledStream> streams(1 + (1 << 20) / initial);
    std::vector<std::unique_ptr<TMessageReader<TStalledStream>>> readers;
    std::vector<NNet::TValueTask<TMessageHolder<TMessage>>> reads;
    std::vector<size_t> askedAt;
    for (auto& stream : streams) {
        stream.AddHeader(uint32_t(EMessageType::COMMAND_REQUEST), 1 << 20);
        auto* position = &stream.Position;
        readers.push_back(std::make_unique<TMessageReader<TStalledStream>>(stream, TMessageLimits{}, budget,
            [&askedAt, position] { askedAt.push_back(*position); return true; }));
        reads.push_back(readers.back()->Read());
    }
    // Asked after the header and before any body byte.
    assert_true(std::all_of(askedAt.begin(), askedAt.end(), [](size_t at) { return at == sizeof(TMessage); }));
    // The share holds 16 stalled frames; the 17th is refused.
    for (size_t i = 0; i + 1 < reads.size(); ++i) assert_false(reads[i].done());
    bool refused = false;
    try { (void)reads.back().await_resume(); } catch (const TMessageError&) { refused = true; }
    assert_true(refused);
    assert_false(Fits(budget, 1, true));
    // Peers keep the rest.
    assert_true(Fits(budget, 3 << 20));
    TStream peer;
    peer.Add(NewHoldedMessage<TRequestVoteRequest>());
    assert_true(TMessageReader(peer, {}, budget, [] { return false; }).Read().await_resume());
    reads.clear();
    assert_true(Fits(budget, 1 << 20, true));
}
void test_failed_reader_cannot_resume_at_another_frame(void**) {
    TStream stream;
    stream.Add(10, sizeof(TMessage));
    stream.Add(NewHoldedMessage<TCommandRequest>());
    TMessageReader reader(stream);
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto task = reader.Read();
        bool rejected = false;
        try { task.await_resume(); } catch (const TMessageError&) { rejected = true; }
        assert_true(rejected);
        assert_int_equal(stream.Position, sizeof(TMessage));
    }
}
void test_writer_validates_entire_batch_before_first_byte(void**) {
    for (int invalid = 0; invalid < 7; ++invalid) {
        auto root = NewHoldedMessage(TAppendEntriesRequest{.Nentries = 1});
        root.InitPayload(1);
        root.Payload[0] = NewHoldedMessage<TLogEntry>();
        TMessageLimits limits;
        if (invalid == 0) root->Nentries = 2;
        if (invalid == 1) root.Payload[0] = NewHoldedMessage<TCommandRequest>();
        if (invalid == 2) root.Payload[0] = NewHoldedMessage<TAppendEntriesRequest>();
        if (invalid == 3) limits.MaxBatchBytes = sizeof(TAppendEntriesRequest) + sizeof(TLogEntry) - 1;
        if (invalid == 4) root.Payload.reset();
        if (invalid == 5) root.Payload[0] = {};
        if (invalid == 6) root.Payload[0].InitPayload(1);
        TStream stream;
        auto task = TMessageWriter(stream, limits).Write(root);
        bool rejected = false;
        try { task.await_resume(); } catch (const TMessageError&) { rejected = true; }
        assert_true(rejected);
        assert_true(stream.Output.empty());
    }
}
void test_fragmented_roundtrip_keeps_consecutive_frame_boundaries(void**) {
    auto root = NewHoldedMessage(TAppendEntriesRequest{.Nentries = 2});
    root.InitPayload(2);
    root.Payload[0] = NewHoldedMessage<TLogEntry>();
    root.Payload[1] = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 3);
    memcpy(root.Payload[1].Cast<TLogEntry>()->Data, "abc", 3);
    TStream stream;
    stream.Chunk = 1;
    auto batch = TMessageWriter(stream).Write(root);
    batch.await_resume();
    auto command = TMessageWriter(stream).Write(NewHoldedMessage<TCommandRequest>());
    command.await_resume();
    stream.Bytes = stream.Output;
    auto received = Read(stream);
    assert_int_equal(received.PayloadSize, 2);
    auto entry = received.Payload[1].Cast<TLogEntry>();
    assert_memory_equal(entry->Data, "abc", 3);
    auto next = Read(stream).Cast<TCommandRequest>();
    assert_int_equal(next->Len, sizeof(TCommandRequest));
    assert_int_equal(stream.Position, stream.Bytes.size());
}
void test_fragmented_snapshot_request_and_response_roundtrip(void**) {
    for (uint32_t length : {uint32_t(sizeof(TInstallSnapshotRequest)),
         uint32_t(sizeof(TInstallSnapshotRequest) + TInstallSnapshotRequest::MaxChunkBytes + 1)}) {
        TStream invalid; invalid.Add(uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST), length);
        assert_true(Rejected(invalid)); assert_int_equal(invalid.Position, sizeof(TMessage));
    }
    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + 1024);
    request->Src = 1; request->Dst = 2; request->Term = 3; request->Seqno = 7;
    request->SnapshotIndex = 100; request->SnapshotTerm = 2;
    request->TotalBytes = 1024; request->Offset = 0; request->Done = 1; request->LeaderId = 1;
    memset(request->Data, 's', 1024);
    auto response = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 3, .Seqno = 7},
        TInstallSnapshotResponse{.SnapshotIndex = 100, .NextOffset = 1024, .Success = 1, .Installed = 1});
    TStream stream; stream.Chunk = 3;
    auto send = TMessageWriter(stream).Write(request); send.await_resume();
    auto reply = TMessageWriter(stream).Write(response); reply.await_resume();
    stream.Bytes = stream.Output;
    auto received = Read(stream); assert_true(received.IsEx());
    auto snapshot = received.Cast<TInstallSnapshotRequest>();
    assert_int_equal(snapshot->SnapshotIndex, 100); assert_memory_equal(snapshot->Data, request->Data, 1024);
    auto ack = Read(stream).Cast<TInstallSnapshotResponse>(); assert_true(ack->Installed);
    assert_int_equal(ack->NextOffset, 1024); assert_int_equal(stream.Position, stream.Bytes.size());
}
void test_configuration_barrier_rpc_roundtrip(void**) {
    auto request = NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 2, .Term = 3, .Seqno = 9},
        TConfigurationBarrierRequest{.LeaderId = 1,
            .Padding = TAppendEntriesResponse::SupportsApplicationSnapshotInstall,
            .ConfigurationIndex = 12, .ConfigurationTerm = 2});
    auto response = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 3, .Seqno = 9},
        TConfigurationBarrierResponse{.ConfigurationIndex = 12, .ConfigurationTerm = 2, .Accepted = 1});
    const auto features = TAppendEntriesResponse::SupportsConfigurationBarrier |
        TAppendEntriesResponse::SupportsSnapshotLineage |
        TAppendEntriesResponse::SupportsSnapshotHistory32 |
        TAppendEntriesResponse::SupportsSnapshotHistory256 |
        TAppendEntriesResponse::SupportsSnapshotHistory1024 |
        TAppendEntriesResponse::SupportsInstallSnapshot |
        TAppendEntriesResponse::SupportsApplicationSnapshotInstall;
    auto appendResponse = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 3, .Seqno = 10},
        TAppendEntriesResponse{.MatchIndex = 12, .Success = 1, .Padding = features});
    TStream stream; stream.Chunk = 1;
    TMessageWriter(stream).Write(request).await_resume();
    TMessageWriter(stream).Write(response).await_resume();
    TMessageWriter(stream).Write(appendResponse).await_resume();
    stream.Bytes = stream.Output;
    auto receivedRequest = Read(stream);
    assert_true(receivedRequest.IsEx());
    auto barrier = receivedRequest.Cast<TConfigurationBarrierRequest>();
    assert_int_equal(barrier->LeaderId, 1);
    assert_int_equal(barrier->Padding, TAppendEntriesResponse::SupportsApplicationSnapshotInstall);
    assert_int_equal(barrier->ConfigurationIndex, 12);
    auto receivedResponse = Read(stream);
    assert_true(receivedResponse.IsEx());
    auto ack = receivedResponse.Cast<TConfigurationBarrierResponse>();
    assert_true(ack->Accepted);
    assert_int_equal(ack->ConfigurationTerm, 2);
    auto receivedAppendResponse = Read(stream).Cast<TAppendEntriesResponse>();
    assert_int_equal(receivedAppendResponse->Padding, features);
    assert_int_equal(stream.Position, stream.Bytes.size());
}
}

int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_fragmented_header_and_body_are_read_exactly),
        cmocka_unit_test(test_short_fixed_frame_is_rejected),
        cmocka_unit_test(test_unknown_types_and_short_snapshot_headers_are_rejected),
        cmocka_unit_test(test_append_entries_rejects_non_log_child),
        cmocka_unit_test(test_append_entries_rejects_nested_append),
        cmocka_unit_test(test_oversized_frame_is_rejected_before_body_read),
        cmocka_unit_test(test_all_truncated_headers_are_rejected),
        cmocka_unit_test(test_invalid_lengths_are_rejected_before_body_read),
        cmocka_unit_test(test_all_truncated_bodies_are_rejected),
        cmocka_unit_test(test_count_and_minimum_batch_budget_are_checked_before_children),
        cmocka_unit_test(test_aggregate_budget_is_shared_between_entries),
        cmocka_unit_test(test_inbound_frame_budget_is_held_until_all_message_copies_are_released),
        cmocka_unit_test(test_inbound_budget_is_aggregated_across_servers),
        cmocka_unit_test(test_process_memory_budget_is_shared_across_transport_and_snapshot),
        cmocka_unit_test(test_server_rejects_process_root_different_from_raft_before_initializing),
        cmocka_unit_test(test_snapshot_resize_local_rejection_does_not_leak_process_charge),
        cmocka_unit_test(test_snapshot_budget_binding_imports_existing_usage_atomically),
        cmocka_unit_test(test_legacy_transport_roots_import_usage_when_bound_to_process_budget),
        cmocka_unit_test(test_failed_reader_cannot_resume_at_another_frame),
        cmocka_unit_test(test_inbound_connection_budget_releases_admission_on_disconnect),
        cmocka_unit_test(test_idle_inbound_connection_expiry_uses_activity_deadline),
        cmocka_unit_test(test_writer_validates_entire_batch_before_first_byte),
        cmocka_unit_test(test_fragmented_roundtrip_keeps_consecutive_frame_boundaries),
        cmocka_unit_test(test_fragmented_snapshot_request_and_response_roundtrip),
        cmocka_unit_test(test_configuration_barrier_rpc_roundtrip),
        cmocka_unit_test(test_header_only_frames_hold_the_initial_buffer_not_the_claimed_length),
        cmocka_unit_test(test_a_large_frame_grows_into_exactly_its_length),
        cmocka_unit_test(test_untrusted_frames_are_held_to_their_share),
        cmocka_unit_test(test_eviction_picks_the_longest_idle_eligible_connection),
        cmocka_unit_test(test_connection_headroom_admits_one_replacement_per_eviction),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
