#include <miniraft/net/server.h>
#include <cerrno>
#include <cstring>
#include <csignal>
#include <optional>
#include <tuple>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#ifdef __linux__
#include <sys/socket.h>
#include <unistd.h>
#include "../coroio/tests/server.crt"
#include "../coroio/tests/server.key"
#endif
#include <gtest/gtest.h>

namespace {
unsigned UnhandledCoroutineExceptionCount = 0;
std::exception_ptr LastUnhandledCoroutineException;

void CaptureUnhandledCoroutineException(std::exception_ptr error) noexcept {
    ++UnhandledCoroutineExceptionCount;
    LastUnhandledCoroutineException = std::move(error);
}

NNet::TVoidTask ThrowFromDetachedCoroutine() {
    throw std::runtime_error("detached coroutine failure");
    co_return;
}

NNet::TVoidSuspendedTask ThrowFromSuspendedCoroutine() {
    throw std::runtime_error("suspended coroutine failure");
    co_return;
}

struct TPoller : NNet::TPollerBase {
    std::vector<std::coroutine_handle<>> Ready;
    void Tick() { ProcessTimers(); }
    void QueueReadyWrite(int fd, std::coroutine_handle<> handle) {
        ReadyEvents_.emplace_back(NNet::TEvent{fd, NNet::TEvent::WRITE, handle});
    }
    void WakePollerReady() { WakeupReadyHandles(); }
    void ResumeReady() {
        auto ready = std::move(Ready);
        Ready.clear();
        for (auto handle : ready) handle.resume();
    }
    void TickOne() {
        ASSERT_FALSE(Timers_.empty());
        auto timer = Timers_.top(); Timers_.pop();
        LastFiredTimer_ = timer.Id;
        if (timer.Handle) timer.Handle.resume();
    }
};
struct TManualTimeSource : ITimeSource {
    Time Current{};
    Time Now() override { return Current; }
};
struct TAsyncSocketState {
    TPoller* Poller = nullptr;
    bool Shutdown = false;
    std::vector<std::coroutine_handle<>> Pending;
};
struct TAsyncSocket {
    struct TAwaiter {
        std::shared_ptr<TAsyncSocketState> State;
        bool await_ready() const { return false; }
        void await_suspend(std::coroutine_handle<> h) { State->Pending.push_back(h); }
        ssize_t await_resume() {
            if (State->Shutdown) throw std::runtime_error("socket shut down");
            return 1;
        }
    };
    std::shared_ptr<TAsyncSocketState> State;
    TAsyncSocket() = default;
    explicit TAsyncSocket(std::shared_ptr<TAsyncSocketState> state) : State(std::move(state)) {}
    TPoller* Poller() { return State ? State->Poller : nullptr; }
    NNet::TValueTask<void> Connect() { co_return; }
    void Shutdown() noexcept {
        State->Shutdown = true;
        for (auto handle : State->Pending) State->Poller->Ready.push_back(handle);
        State->Pending.clear();
    }
    NNet::TValueTask<ssize_t> ReadSome(void*, size_t) {
        co_await TAwaiter{State};
        co_return 1;
    }
    NNet::TValueTask<ssize_t> WriteSome(const void*, size_t) {
        co_await TAwaiter{State};
        co_return 1;
    }
};
// Model the dependency's connect awaiter: a pending timer retains the coroutine
// handle, and destroying the awaiter does not unregister that timer. The timer
// is already due, so the schedule needs neither sockets nor wall-clock waits.
struct TSocket {
    TPoller* Owner = nullptr;
    bool FailWrite = false;
    auto Connect() {
        struct TAwaiter {
            TPoller* Owner;
            bool await_ready() { return false; }
            void await_suspend(std::coroutine_handle<> h) {
                Owner->AddTimer({}, h);
            }
            void await_resume() {}
        };
        return TAwaiter{Owner};
    }
    TPoller* Poller() { return Owner; }
    void Shutdown() noexcept {}
    NNet::TValueTask<ssize_t> WriteSome(const void*, size_t length) {
        if (FailWrite) throw std::runtime_error("injected write failure");
        co_return length;
    }
};
struct TDeadlineSocket {
    struct TConnectAwaiter {
        TPoller* Owner;
        NNet::TTime Deadline;
        unsigned TimerId = 0;
        static constexpr int Fd = 77;
        bool await_ready() const { return false; }
        void await_suspend(std::coroutine_handle<> handle) {
            Owner->AddWrite(Fd, handle);
            TimerId = Owner->AddTimer(Deadline, handle);
            Owner->QueueReadyWrite(Fd, handle);
        }
        void await_resume() {
            if (Owner->RemoveTimer(TimerId, Deadline)) {
                Owner->RemoveEvent(Fd);
                throw std::system_error(std::make_error_code(std::errc::timed_out));
            }
        }
    };
    TPoller* Owner = nullptr;
    TConnectAwaiter Connect(NNet::TTime deadline) { return {Owner, deadline}; }
    TPoller* Poller() { return Owner; }
    void Shutdown() noexcept { }
    NNet::TValueTask<ssize_t> WriteSome(const void*, size_t size) { co_return ssize_t(size); }
};
struct TTlsHandshakeDeadlineState {
    NNet::TTime ReadDeadline{};
    size_t TimedReadCalls = 0;
    size_t TimedWriteCalls = 0;
    bool StallWrites = false;
};
struct TTlsHandshakeDeadlineSocket {
    using TPoller = ::TPoller;

    struct TReadAwaiter {
        TPoller* Owner;
        std::shared_ptr<TTlsHandshakeDeadlineState> State;
        NNet::TTime Deadline;
        unsigned TimerId = 0;

        bool await_ready() const { return false; }
        void await_suspend(std::coroutine_handle<> handle) {
            TimerId = Owner->AddTimer(Deadline, handle);
        }
        ssize_t await_resume() {
            if (Owner->RemoveTimer(TimerId, Deadline)) {
                throw std::system_error(std::make_error_code(std::errc::timed_out));
            }
            return -1;
        }
    };

    TPoller* Owner;
    std::shared_ptr<TTlsHandshakeDeadlineState> State;

    NNet::TValueTask<TTlsHandshakeDeadlineSocket> Accept();
    std::suspend_never Connect(NNet::TTime) { return {}; }
    TReadAwaiter ReadSome(void*, size_t, NNet::TTime deadline) {
        State->ReadDeadline = deadline;
        ++State->TimedReadCalls;
        return {Owner, State, deadline};
    }
    NNet::TValueTask<ssize_t> WriteSome(const void*, size_t size, NNet::TTime deadline) {
        if (State->StallWrites) {
            ++State->TimedWriteCalls;
            co_await TReadAwaiter{Owner, State, deadline};
        }
        co_return ssize_t(size);
    }
};
NNet::TValueTask<TTlsHandshakeDeadlineSocket> TTlsHandshakeDeadlineSocket::Accept() {
    co_return TTlsHandshakeDeadlineSocket{Owner, State};
}
struct TTlsHandshakeDeadlineResult {
    bool Completed = false;
    bool TimedOut = false;
};
NNet::TVoidTask ConnectTlsWithDeadline(NNet::TSslSocket<TTlsHandshakeDeadlineSocket>& socket,
        NNet::TTime deadline, TTlsHandshakeDeadlineResult& result) {
    try {
        co_await socket.Connect(deadline);
    } catch (const std::system_error& ex) {
        result.TimedOut = ex.code() == std::make_error_code(std::errc::timed_out);
    }
    result.Completed = true;
}
using TTestTlsSocket = NNet::TSslSocket<TTlsHandshakeDeadlineSocket>;
NNet::TVoidTask AcceptFakeTlsSocket(TTestTlsSocket& listener,
        std::optional<TTestTlsSocket>& accepted) {
    accepted.emplace(co_await listener.Accept());
}
struct TTlsReadResult {
    bool Completed = false;
    bool TimedOut = false;
};
NNet::TVoidTask ReadFromTlsSocket(TTestTlsSocket& socket, TTlsReadResult& result) {
    char byte;
    try {
        co_await socket.ReadSome(&byte, 1);
    } catch (const std::system_error& ex) {
        result.TimedOut = ex.code() == std::make_error_code(std::errc::timed_out);
    }
    result.Completed = true;
}
struct TSocketDeadlineResult {
    bool Completed = false;
    bool TimedOut = false;
};
NNet::TVoidTask ExerciseSocketIODeadline(NNet::TSocket& socket, bool write,
        TSocketDeadlineResult& result) {
    char byte = 'x';
    try {
        if (write) {
            co_await socket.WriteSome(&byte, 1, NNet::TTime{});
        } else {
            co_await socket.ReadSome(&byte, 1, NNet::TTime{});
        }
    } catch (const std::system_error& ex) {
        result.TimedOut = ex.code() == std::make_error_code(std::errc::timed_out);
    }
    result.Completed = true;
}
struct TCapabilitySocketState {
    TPoller* Owner = nullptr;
    size_t ProbeWrites = 0;
    uint64_t ProbeFeatures = 0;
    size_t SessionForwardWrites = 0;
    size_t CommandWrites = 0;
    size_t Shutdowns = 0;
};
struct TCapabilitySocket {
    struct TConnectAwaiter {
        TPoller* Owner;
        bool await_ready() const { return false; }
        void await_suspend(std::coroutine_handle<> handle) { Owner->AddTimer({}, handle); }
        void await_resume() { }
    };
    std::shared_ptr<TCapabilitySocketState> State;
    TCapabilitySocket() = default;
    explicit TCapabilitySocket(std::shared_ptr<TCapabilitySocketState> state) : State(std::move(state)) { }
    TConnectAwaiter Connect() { return {State->Owner}; }
    TPoller* Poller() { return State->Owner; }
    NNet::TValueTask<ssize_t> WriteSome(const void* data, size_t size) {
        const auto type = static_cast<const TMessage*>(data)->Type;
        if (type == uint32_t(EMessageType::PEER_CAPABILITIES_REQUEST)) {
            ++State->ProbeWrites;
            State->ProbeFeatures = static_cast<const TPeerCapabilitiesRequest*>(data)->Features;
        }
        if (type == uint32_t(EMessageType::SESSION_FORWARDED_COMMAND_REQUEST))
            ++State->SessionForwardWrites;
        if (type == uint32_t(EMessageType::COMMAND_REQUEST)) ++State->CommandWrites;
        co_return ssize_t(size);
    }
    NNet::TValueTask<ssize_t> ReadSome(void*, size_t) { co_return 0; }
    void Shutdown() noexcept { ++State->Shutdowns; }
};
TEST(NodeLifecycle, disconnect_during_pending_connect_does_not_destroy_timer_target) {
    TPoller poller;
    TNode<TSocket> node([&](const auto&) { return TSocket{&poller}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    node.Drain(); ASSERT_FALSE(node.IsConnected());
    node.Disconnect(); // Must preserve the active reconnect until it completes.
    poller.Tick();
    ASSERT_TRUE(node.IsConnected());
    node.Disconnect(); ASSERT_FALSE(node.IsConnected());
}
TEST(NodeLifecycle, peer_capability_probe_and_legacy_fallback) {
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());

    // Snapshot formats are unknown before the connection and during its probe.
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsConnected());
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    ASSERT_EQ(state->ProbeWrites, 1);
    ASSERT_TRUE(state->ProbeFeatures & TPeerCapabilitiesRequest::SnapshotTransferManifest);
    ASSERT_TRUE(state->ProbeFeatures & TPeerCapabilitiesRequest::SnapshotTransferResume);
    ASSERT_TRUE(state->ProbeFeatures & TPeerCapabilitiesRequest::SnapshotTransferDurableResume);
    ASSERT_TRUE(state->ProbeFeatures & TPeerCapabilitiesRequest::SnapshotTransferWindow);
    ASSERT_TRUE(state->ProbeFeatures & TPeerCapabilitiesRequest::SnapshotTransferLarge);
    auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
    response->Features = TPeerCapabilitiesRequest::ExtendedForwarding |
        TPeerCapabilitiesRequest::SessionizedForwarding;
    response->ConnectionId = node.GetConnectionGeneration() - 1;
    ASSERT_FALSE(node.CompleteCapabilityNegotiation(response, node.GetConnectionGeneration()));
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    response->ConnectionId = node.GetConnectionGeneration();
    response->Features = uint64_t(1) << 7; // not a known feature
    ASSERT_FALSE(node.CompleteCapabilityNegotiation(response, node.GetConnectionGeneration()));
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    response->Features = TPeerCapabilitiesRequest::ExtendedForwarding |
        TPeerCapabilitiesRequest::SessionizedForwarding |
        TPeerCapabilitiesRequest::SnapshotTransferManifest |
        TPeerCapabilitiesRequest::SnapshotTransferResume |
        TPeerCapabilitiesRequest::SnapshotTransferDurableResume |
        TPeerCapabilitiesRequest::SnapshotTransferWindow |
        TPeerCapabilitiesRequest::SnapshotTransferLarge;
    response->ConnectionId = node.GetConnectionGeneration();
    ASSERT_TRUE(node.CompleteCapabilityNegotiation(response, node.GetConnectionGeneration()));
    ASSERT_TRUE(node.SupportsSnapshotTransferLarge());
    ASSERT_TRUE(node.SupportsExtendedForwarding());
    ASSERT_TRUE(node.SupportsSessionizedForwarding());
    ASSERT_TRUE(node.SupportsSnapshotTransferManifest());
    ASSERT_TRUE(node.SupportsSnapshotTransferResume());
    ASSERT_TRUE(node.SupportsDurableSnapshotTransferResume());
    ASSERT_TRUE(node.SupportsSnapshotTransferWindow());
    ASSERT_FALSE(node.SnapshotTransferCapabilitiesPending());

    auto generation = node.GetConnectionGeneration();
    node.Disconnect(generation);
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    ASSERT_FALSE(node.SupportsExtendedForwarding());
    ASSERT_FALSE(node.SupportsSessionizedForwarding());
    ASSERT_FALSE(node.SupportsSnapshotTransferManifest());
    ASSERT_FALSE(node.SupportsSnapshotTransferResume());
    ASSERT_FALSE(node.SupportsDurableSnapshotTransferResume());
    ASSERT_FALSE(node.SupportsSnapshotTransferWindow());
    ASSERT_FALSE(node.SupportsSnapshotTransferLarge());
    node.Drain(); poller.Tick();
    generation = node.GetConnectionGeneration();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    ASSERT_EQ(state->ProbeWrites, 2);

    // A missing response causes one legacy reconnect. A later reconnect probes
    // again so peer upgrades and downgrades are observed.
    node.FailCapabilityNegotiation(generation);
    node.Disconnect(generation);
    node.Drain(); poller.Tick();
    generation = node.GetConnectionGeneration();
    ASSERT_TRUE(node.IsConnected());
    ASSERT_FALSE(node.IsCapabilityNegotiating());
    ASSERT_FALSE(node.SupportsExtendedForwarding());
    ASSERT_FALSE(node.SupportsSessionizedForwarding());
    // This peer answered a probe before, so the fallback is reprobed shortly
    // and the leader waits for it rather than send legacy chunks.
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    ASSERT_EQ(state->ProbeWrites, 2);

    node.Disconnect(generation);
    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    ASSERT_EQ(state->ProbeWrites, 3);
    node.Disconnect();
}
// A negotiation that fails, usually because the peer was down, paused or
// partitioned, makes the next connection skip its probe. That legacy
// connection must not keep sessionized forwarding off for its whole life: once
// it has run for the negotiation timeout it is shut down, and the reconnect
// probes again (found by the KV fault harness as long runs of Unsupported
// answers to idempotent writes forwarded by followers).
TEST(NodeLifecycle, legacy_fallback_connection_is_reprobed_after_the_timeout) {
    using namespace std::chrono_literals;
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    node.Drain(); poller.Tick();
    auto generation = node.GetConnectionGeneration();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    ASSERT_EQ(state->ProbeWrites, 1);
    node.FailCapabilityNegotiation(generation);
    node.Disconnect(generation);
    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsConnected());
    ASSERT_FALSE(node.IsCapabilityNegotiating());
    ASSERT_FALSE(node.SupportsSessionizedForwarding());
    ASSERT_EQ(state->ProbeWrites, 1);

    const auto now = std::chrono::steady_clock::now();
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now, 60s));
    ASSERT_EQ(state->Shutdowns, 0);
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 120s, 60s));
    ASSERT_EQ(state->Shutdowns, 1);
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 240s, 60s)); // Once per connection.
    ASSERT_EQ(state->Shutdowns, 1);

    // The shut down connection's reader fails; the reconnect probes again.
    node.Disconnect(node.GetConnectionGeneration());
    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    ASSERT_EQ(state->ProbeWrites, 2);
    node.Disconnect();
}
// A peer that answered a probe and then failed one with its connection was
// most likely down or partitioned (or, behind a proxy, unreachable). Its
// legacy-fallback connection is reprobed after the short known-peer interval.
// A probe that times out on a live connection (an old peer ignoring it)
// restores the full interval.
TEST(NodeLifecycle, known_peer_legacy_fallback_is_short) {
    using namespace std::chrono_literals;
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    auto reconnect = [&] {
        node.Disconnect(node.GetConnectionGeneration());
        node.Drain(); poller.Tick();
    };
    node.Drain(); poller.Tick();
    auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
    response->Features = TPeerCapabilitiesRequest::SnapshotTransferManifest;
    response->ConnectionId = node.GetConnectionGeneration();
    ASSERT_TRUE(node.CompleteCapabilityNegotiation(response, node.GetConnectionGeneration()));

    reconnect();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    node.FailCapabilityNegotiation(node.GetConnectionGeneration()); // Its connection broke.
    reconnect();
    ASSERT_FALSE(node.IsCapabilityNegotiating()); // Legacy fallback.
    // The leader waits for the reprobe instead of sending legacy chunks.
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(node.KnownProbingPeer(now + 59s));
    ASSERT_FALSE(node.KnownProbingPeer(now + 61s)); // Failing for too long.
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 400ms, 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, 0);
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 600ms, 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, 1);

    // The reprobe times out on a live connection. The peer may be old, or
    // stopped; it answered before, so it stays known and is reprobed soon
    // (known_peer_whose_probe_times_out_is_forgotten_after_the_memory).
    reconnect();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    now = std::chrono::steady_clock::now();
    ASSERT_TRUE(node.ExpireCapabilityNegotiation(now + 6s, 5s, 500ms));
    reconnect();
    ASSERT_FALSE(node.IsCapabilityNegotiating()); // Legacy fallback.
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    now = std::chrono::steady_clock::now();
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 400ms, 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, 1);
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(now + 600ms, 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, 2);
    node.Disconnect();
}
// A peer that answered a probe, then lets one time out on a live connection
// (stopped, busy after a freeze, or replaced by an old binary), stays known
// for KnownPeerProbeMemory after its probes started failing: its legacy
// fallback is reprobed after the short fallback. Past the memory it is
// treated as old, gets legacy snapshot chunks and the full timeout.
TEST(NodeLifecycle, known_peer_whose_probe_times_out_is_forgotten_after_the_memory) {
    using namespace std::chrono_literals;
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    auto clock = std::make_shared<TManualTimeSource>();
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), clock);
    auto reconnect = [&] {
        node.Disconnect(node.GetConnectionGeneration());
        node.Drain(); poller.Tick();
    };
    node.Drain(); poller.Tick();
    auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
    response->Features = TPeerCapabilitiesRequest::SnapshotTransferManifest;
    response->ConnectionId = node.GetConnectionGeneration();
    ASSERT_TRUE(node.CompleteCapabilityNegotiation(response, node.GetConnectionGeneration()));

    // A reprobe times out while its connection stays up.
    reconnect();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    const auto failing = clock->Now() + 5s;
    clock->Current = failing;
    ASSERT_TRUE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_TRUE(node.IsConnected());
    ASSERT_TRUE(node.KnownProbingPeer(clock->Now()));

    // Known: the fallback waits for a reprobe, which comes after 500 ms.
    reconnect();
    ASSERT_FALSE(node.IsCapabilityNegotiating());
    ASSERT_TRUE(node.SnapshotTransferCapabilitiesPending());
    const auto shutdowns = state->Shutdowns;
    clock->Current += 400ms;
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, shutdowns);
    clock->Current += 200ms;
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, shutdowns + 1);

    // The probes keep failing past the memory: the peer is treated as old.
    reconnect();
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    clock->Current = failing + TNode<TCapabilitySocket>::KnownPeerProbeMemory + 1s;
    ASSERT_TRUE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_FALSE(node.KnownProbingPeer(clock->Now()));
    reconnect();
    ASSERT_FALSE(node.IsCapabilityNegotiating());
    ASSERT_FALSE(node.SnapshotTransferCapabilitiesPending()); // Legacy chunks.
    clock->Current += 1s;
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, shutdowns + 1);
    clock->Current += 5s;
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(clock->Now(), 5s, 500ms));
    ASSERT_EQ(state->Shutdowns, shutdowns + 2);
    node.Disconnect();
}

TEST(NodeLifecycle, capability_negotiation_timeout_unblocks_queue_and_accepts_late_response) {
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    auto clock = std::make_shared<TManualTimeSource>();
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), clock);

    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsConnected());
    ASSERT_TRUE(node.IsCapabilityNegotiating());
    const auto generation = node.GetConnectionGeneration();

    auto request = NewHoldedMessage<TCommandRequest>();
    request->Flags = TCommandRequest::EWrite;
    ASSERT_TRUE(node.TrySend(request));
    node.Drain();
    ASSERT_EQ(state->CommandWrites, 0);

    constexpr auto timeout = std::chrono::seconds(5);
    ASSERT_FALSE(node.ExpireCapabilityNegotiation(clock->Now(), timeout));
    clock->Current += timeout;
    ASSERT_TRUE(node.ExpireCapabilityNegotiation(clock->Now(), timeout));
    ASSERT_FALSE(node.IsCapabilityNegotiating());
    ASSERT_FALSE(node.SupportsExtendedForwarding());

    node.Drain();
    ASSERT_EQ(state->CommandWrites, 1);

    // A response that arrives after fallback is still bound to this connection
    // generation and may safely enable capabilities for future requests.
    auto lateResponse = NewHoldedMessage<TPeerCapabilitiesResponse>();
    lateResponse->ConnectionId = generation;
    lateResponse->Version = TPeerCapabilitiesRequest::CurrentVersion;
    lateResponse->Features = TPeerCapabilitiesRequest::ExtendedForwarding |
        TPeerCapabilitiesRequest::SessionizedForwarding;
    ASSERT_TRUE(node.CompleteCapabilityNegotiation(lateResponse, generation));
    ASSERT_TRUE(node.SupportsExtendedForwarding());
    ASSERT_TRUE(node.SupportsSessionizedForwarding());
    node.Disconnect();
}
TEST(NodeLifecycle, queued_sessionized_request_is_dropped_on_legacy_fallback) {
    TPoller poller;
    auto state = std::make_shared<TCapabilitySocketState>();
    state->Owner = &poller;
    TNode<TCapabilitySocket> node([&](const auto&) { return TCapabilitySocket{state}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    node.Drain(); poller.Tick();
    ASSERT_TRUE(node.IsCapabilityNegotiating());

    auto request = NewHoldedMessage<TSessionForwardedCommandRequest>();
    request->SessionId = 1;
    request->ForwardCookie = 1;
    request->Flags = TCommandRequest::EWrite | TCommandRequest::EForwarded;
    ASSERT_TRUE(node.TrySend(request));
    node.Drain(); // Queue remains held while the peer capability is unknown.
    ASSERT_EQ(state->SessionForwardWrites, 0);

    const auto generation = node.GetConnectionGeneration();
    node.FailCapabilityNegotiation(generation);
    node.Disconnect(generation);
    node.Drain(); poller.Tick(); // Legacy retry must not replay the v2 request.
    node.Drain();
    ASSERT_TRUE(node.IsConnected());
    ASSERT_EQ(state->SessionForwardWrites, 0);
    node.Disconnect();
}
TEST(NodeLifecycle, old_reader_failure_cannot_disconnect_writer_reconnect) {
    TPoller poller;
    TNode<TSocket> node([&](const auto&) { return TSocket{&poller}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    node.Drain(); poller.Tick(); ASSERT_TRUE(node.IsConnected());
    const auto old = node.GetConnectionGeneration();
    node.Sock().FailWrite = true;
    node.Send(NewHoldedMessage<TCommandRequest>()); node.Drain();
    ASSERT_FALSE(node.IsConnected()); ASSERT_TRUE(node.GetConnectionGeneration() != old);
    node.Disconnect(old); // Old reader unwinds while the new connect is pending.
    poller.Tick(); ASSERT_TRUE(node.IsConnected());
    node.Disconnect(old); // It is stale even after the replacement connected.
    ASSERT_TRUE(node.IsConnected());
    node.Send(NewHoldedMessage<TCommandRequest>()); node.Drain();
    node.Disconnect(node.GetConnectionGeneration()); ASSERT_FALSE(node.IsConnected());
}
TEST(NodeLifecycle, connect_timeout_cancels_a_ready_event_before_retry) {
    TPoller poller;
    TNode<TDeadlineSocket> node([&](const auto&) { return TDeadlineSocket{&poller}; }, "peer",
        NNet::TAddress("127.0.0.1", 1), std::make_shared<TTimeSource>());
    node.Drain();
    poller.TickOne(); // Timeout wins after readiness has already been queued.
    ASSERT_FALSE(node.IsConnected());
    poller.WakePollerReady(); // The ready queue must no longer contain the timed-out handle.
    ASSERT_FALSE(node.IsConnected());
    node.Retire();
    poller.TickOne(); // Let the retry sleep observe retirement and unwind.
    node.Drain();
    ASSERT_TRUE(node.RetirementComplete());
}
TEST(NodeLifecycle, peer_response_readers_start_once_for_replication_targets) {
    std::unordered_map<uint32_t, std::string> peers{{1, "old voter"}, {2, "staged learner"}};
    std::unordered_set<uint32_t> started;
    std::unordered_set<uint32_t> calls;
    unsigned startCount = 0;
    const auto reconcile = [&] {
        NNet::TDetail::ReconcilePeerResponseReaders(peers, started,
            [&](uint32_t id, const std::string&) { calls.insert(id); ++startCount; });
    };

    reconcile();
    ASSERT_TRUE(started == std::unordered_set<uint32_t>({1, 2}));
    ASSERT_TRUE(calls == started); // The staged learner can return catch-up ACKs.
    ASSERT_EQ(startCount, 2);

    peers.emplace(3, "newly staged learner");
    reconcile();
    ASSERT_TRUE(started == std::unordered_set<uint32_t>({1, 2, 3}));
    ASSERT_TRUE(calls == started);
    ASSERT_EQ(startCount, 3);

    reconcile(); // Repeated processing must not launch a duplicate reader.
    ASSERT_EQ(startCount, 3);
}
TEST(NodeLifecycle, peer_response_reader_start_failure_can_retry) {
    std::unordered_map<uint32_t, std::string> peers{{1, "peer"}};
    std::unordered_set<uint32_t> started;
    unsigned startCount = 0;
    bool failStart = true;
    const auto reconcile = [&] {
        NNet::TDetail::ReconcilePeerResponseReaders(peers, started,
            [&](uint32_t, const std::string&) {
                ++startCount;
                if (failStart) throw std::runtime_error("reader launch failed");
            });
    };

    ASSERT_FALSE(NNet::TDetail::TryPeerResponseReaderReconciliation(reconcile));
    ASSERT_TRUE(started.empty());
    ASSERT_EQ(startCount, 1);

    failStart = false;
    ASSERT_TRUE(NNet::TDetail::TryPeerResponseReaderReconciliation(reconcile));
    ASSERT_TRUE(started == std::unordered_set<uint32_t>({1}));
    ASSERT_EQ(startCount, 2);
    reconcile();
    ASSERT_EQ(startCount, 2);
}
TEST(NodeLifecycle, unhandled_coroutine_exception_is_reported) {
    const auto previousHandler = NNet::SetUnhandledCoroutineExceptionHandler(
        &CaptureUnhandledCoroutineException);
    UnhandledCoroutineExceptionCount = 0;
    LastUnhandledCoroutineException = {};

    ThrowFromDetachedCoroutine();
    auto suspended = ThrowFromSuspendedCoroutine();
    const bool suspendedTaskCompleted = suspended.done();
    if (suspended) suspended.destroy();

    const auto reportedCount = UnhandledCoroutineExceptionCount;
    const auto reportedException = LastUnhandledCoroutineException;
    NNet::SetUnhandledCoroutineExceptionHandler(previousHandler);

    ASSERT_TRUE(suspendedTaskCompleted);
    ASSERT_EQ(reportedCount, 2);
    bool reportedExpectedError = false;
    try {
        std::rethrow_exception(reportedException);
    } catch (const std::runtime_error& ex) {
        reportedExpectedError = std::string(ex.what()) == "suspended coroutine failure";
    }
    ASSERT_TRUE(reportedExpectedError);
}
NNet::TVoidTask WaitForRetiredResponseReader(
        std::shared_ptr<TNode<TAsyncSocket>> node, bool& stopped) {
    char byte = 0;
    try {
        co_await node->Sock().ReadSome(&byte, 1);
    } catch (const std::exception&) {
    }
    node->MarkResponseReaderStopped();
    stopped = true;
}
TEST(NodeLifecycle, retirement_wakes_reader_and_writer_before_socket_cleanup) {
    TPoller poller;
    auto state = std::make_shared<TAsyncSocketState>(); state->Poller = &poller;
    auto node = std::make_shared<TNode<TAsyncSocket>>(
        "peer", TAsyncSocket{state}, std::make_shared<TTimeSource>());
    node->MarkResponseReaderStarted();
    bool readerStopped = false;
    WaitForRetiredResponseReader(node, readerStopped);
    node->Send(NewHoldedMessage<TCommandRequest>());
    node->Drain(); // The writer is also blocked on this connection.

    node->Retire();
    ASSERT_FALSE(readerStopped);
    ASSERT_FALSE(node->RetirementComplete());
    poller.ResumeReady();

    ASSERT_TRUE(readerStopped);
    node->Drain(); // Reap both completed coroutines, then close the socket.
    ASSERT_TRUE(node->RetirementComplete());
}
#ifdef __linux__
NNet::TVoidTask WaitForSocketShutdown(
        std::shared_ptr<TNode<NNet::TSocket>> node, bool& stopped) {
    char byte = 0;
    try {
        const auto bytes = co_await node->Sock().ReadSome(&byte, 1);
        stopped = bytes == 0;
    } catch (const std::exception&) {
        stopped = true;
    }
    node->MarkResponseReaderStopped();
}
TEST(NodeLifecycle, socket_shutdown_wakes_a_real_pending_read) {
    int sockets[2]{};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    NNet::TPoll poller;
    NNet::TSocket socket(NNet::TAddress{}, sockets[0], poller);
    auto node = std::make_shared<TNode<NNet::TSocket>>(
        "peer", std::move(socket), std::make_shared<TTimeSource>());
    node->MarkResponseReaderStarted();
    bool stopped = false;
    WaitForSocketShutdown(node, stopped);
    ASSERT_FALSE(stopped);

    node->Retire();
    poller.Poll();
    poller.WakeupReadyHandles();
    ASSERT_TRUE(stopped);
    node->Drain();
    ASSERT_TRUE(node->RetirementComplete());
    ::close(sockets[1]);

    TNode<NNet::TSslSocket<NNet::TSocket>> tlsNode(
        "tls-peer", NNet::TSslSocket<NNet::TSocket>{}, std::make_shared<TTimeSource>());
    ASSERT_FALSE(tlsNode.SupportsRetirement());
}
// The response reader of an outbound node fails and calls Disconnect while the
// drain coroutine is suspended in a write on the same descriptor. Both events
// are ready in one poller batch and the reader's is delivered first, so the
// batch still holds the write event of a coroutine Disconnect has destroyed.
// Destroying the socket must cancel it (TPollerBase::RemoveEvent clears the
// queued handle); resuming it would run a destroyed frame.
NNet::TVoidTask DisconnectWhenReadEnds(
        std::shared_ptr<TNode<NNet::TSocket>> node, uint64_t generation, bool& disconnected) {
    char byte = 0;
    try {
        co_await node->Sock().ReadSome(&byte, 1);
    } catch (const std::exception&) {
    }
    node->Disconnect(generation);
    disconnected = true;
}
TEST(NodeLifecycle, disconnect_while_the_drain_write_is_ready_in_the_same_batch) {
    int sockets[2]{};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    NNet::TPoll poller;
    NNet::TSocket socket(NNet::TAddress{}, sockets[0], poller);
    auto node = std::make_shared<TNode<NNet::TSocket>>(
        "peer", std::move(socket), std::make_shared<TTimeSource>());
    bool disconnected = false;
    DisconnectWhenReadEnds(node, node->GetConnectionGeneration(), disconnected);
    // More than the socket buffers hold, so the write suspends until the peer reads.
    const size_t size = 8 * 1024 * 1024;
    node->Send(NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + size));
    node->Drain();
    ASSERT_FALSE(disconnected);

    // The peer goes away: the read ends and the write becomes ready in one batch.
    ::close(sockets[1]);
    poller.Poll();
    poller.WakeupReadyHandles();
    ASSERT_TRUE(disconnected);
    ASSERT_FALSE(node->IsConnected());
    poller.Poll();
    poller.WakeupReadyHandles();
    node->Drain();
}
// Reads every frame the peer end has received; children of AppendEntries are
// skipped. Returns (type, Nentries or 0, Term) per top-level frame.
std::vector<std::tuple<uint32_t, uint32_t, uint64_t>> ReceivedFrames(int fd) {
    std::vector<char> bytes;
    char buffer[65536];
    while (true) {
        const auto got = ::recv(fd, buffer, sizeof(buffer), MSG_DONTWAIT);
        if (got <= 0) break;
        bytes.insert(bytes.end(), buffer, buffer + got);
    }
    std::vector<std::tuple<uint32_t, uint32_t, uint64_t>> frames;
    size_t at = 0;
    while (at + sizeof(TMessage) <= bytes.size()) {
        TMessage header;
        memcpy(&header, bytes.data() + at, sizeof(header));
        EXPECT_TRUE(header.Len >= sizeof(TMessage) && at + header.Len <= bytes.size());
        uint32_t entries = 0;
        uint64_t term = 0;
        if (header.Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
            TAppendEntriesRequest request;
            memcpy(&request, bytes.data() + at, sizeof(request));
            entries = request.Nentries;
            term = request.Term;
        }
        const auto type = header.Type;
        at += header.Len;
        for (uint32_t i = 0; i < entries; ++i) {
            TMessage child;
            memcpy(&child, bytes.data() + at, sizeof(child));
            EXPECT_EQ(child.Type, uint32_t(EMessageType::LOG_ENTRY));
            at += child.Len;
        }
        frames.emplace_back(type, entries, term);
    }
    EXPECT_EQ(at, bytes.size());
    return frames;
}
TMessageHolder<TMessage> AppendBatch(uint64_t term, uint32_t entries) {
    auto request = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = term},
        TAppendEntriesRequest{.Nentries = entries});
    if (entries) {
        request.InitPayload(entries);
        for (uint32_t i = 0; i < entries; ++i) request.Payload[i] = NewHoldedMessage<TLogEntry>();
    }
    return request;
}
// Pipelined replication queues several batches for one peer. Coalescing them
// like retries would drop the earlier ones and leave the follower a gap; only
// empty AppendEntries (heartbeats, probes) may replace one another.
TEST(NodeLifecycle, queued_append_batches_all_reach_the_socket) {
    int sockets[2]{};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    NNet::TPoll poller;
    TNode<NNet::TSocket> node("peer", NNet::TSocket(NNet::TAddress{}, sockets[0], poller),
        std::make_shared<TTimeSource>());
    ASSERT_TRUE(node.TrySend(AppendBatch(1, 2)));
    ASSERT_TRUE(node.TrySend(AppendBatch(2, 0)));
    ASSERT_TRUE(node.TrySend(AppendBatch(3, 1)));
    ASSERT_TRUE(node.TrySend(AppendBatch(4, 0))); // Replaces the heartbeat of term 2.
    node.Drain();
    for (int i = 0; i < 4; ++i) { poller.Poll(); poller.WakeupReadyHandles(); node.Drain(); }
    const auto frames = ReceivedFrames(sockets[1]);
    const auto append = uint32_t(EMessageType::APPEND_ENTRIES_REQUEST);
    ASSERT_EQ(frames.size(), 3);
    ASSERT_TRUE(frames[0] == std::make_tuple(append, 2u, uint64_t(1)));
    ASSERT_TRUE(frames[1] == std::make_tuple(append, 1u, uint64_t(3)));
    ASSERT_TRUE(frames[2] == std::make_tuple(append, 0u, uint64_t(4)));
    ::close(sockets[1]);
}
struct TConnectFailureResult {
    bool Completed = false;
    bool Succeeded = false;
    int Error = 0;
};
NNet::TVoidTask ConnectToRejectedPeer(NNet::TPoll& poller, const NNet::TAddress& address,
        TConnectFailureResult& result) {
    NNet::TSocket socket(address, poller);
    try {
        co_await socket.Connect(NNet::TClock::now() + std::chrono::seconds(5));
        result.Succeeded = true;
    } catch (const std::system_error& ex) {
        result.Error = ex.code().value();
    }
    result.Completed = true;
}
TEST(NodeLifecycle, connect_readiness_reports_socket_error) {
    int reserved = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_TRUE(reserved >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    ASSERT_EQ(::bind(reserved, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);
    socklen_t addressSize = sizeof(address);
    ASSERT_EQ(::getsockname(reserved, reinterpret_cast<sockaddr*>(&address), &addressSize), 0);

    NNet::TPoll poller;
    TConnectFailureResult result;
    const NNet::TAddress peer(reinterpret_cast<sockaddr*>(&address), addressSize);
    ConnectToRejectedPeer(poller, peer, result);
    for (size_t step = 0; step < 100 && !result.Completed; ++step) {
        poller.Poll();
        poller.WakeupReadyHandles();
    }
    ASSERT_TRUE(result.Completed);
    ASSERT_FALSE(result.Succeeded);
    ASSERT_EQ(result.Error, std::make_error_code(std::errc::connection_refused).value());
    ::close(reserved);
}
// A write that fails on a reset connection, before the poller has woken the
// response reader blocked on the same socket, must not replace the socket
// under that reader: closing a descriptor does not resume its waiters, so the
// reader would never run again and the peer's replies would go unread.
TEST(NodeLifecycle, write_failure_does_not_strand_the_response_reader) {
    const auto previousPipe = ::signal(SIGPIPE, SIG_IGN);
    int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_TRUE(listener >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);
    ASSERT_EQ(::listen(listener, 4), 0);
    socklen_t addressSize = sizeof(address);
    ASSERT_EQ(::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &addressSize), 0);

    NNet::TPoll poller;
    const auto pump = [&] {
        poller.Poll();
        poller.WakeupReadyHandles();
    };
    const NNet::TAddress peer(reinterpret_cast<sockaddr*>(&address), addressSize);
    auto node = std::make_shared<TNode<NNet::TSocket>>(
        [&poller](const NNet::TAddress& target) { return NNet::TSocket(target, poller); },
        "peer", peer, std::make_shared<TTimeSource>());
    node->Drain();  // Connects and sends a capability probe.
    for (size_t step = 0; step < 100 && !node->IsConnected(); ++step) pump();
    ASSERT_TRUE(node->IsConnected());
    const int accepted = ::accept(listener, nullptr, nullptr);
    ASSERT_TRUE(accepted >= 0);
    auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
    response->Version = TPeerCapabilitiesRequest::CurrentVersion;
    response->ConnectionId = node->GetConnectionGeneration();
    ASSERT_TRUE(node->CompleteCapabilityNegotiation(response, node->GetConnectionGeneration()));

    node->MarkResponseReaderStarted();
    bool readerStopped = false;
    WaitForSocketShutdown(node, readerStopped);
    ASSERT_FALSE(readerStopped);

    // Reset the connection, then fail a write before the poller runs.
    linger reset{1, 0};
    ASSERT_EQ(::setsockopt(accepted, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)), 0);
    ::close(accepted);
    node->Send(NewHoldedMessage<TCommandRequest>());
    node->Drain();

    for (size_t step = 0; step < 100 && !readerStopped; ++step) pump();
    ASSERT_TRUE(readerStopped);
    node->Retire();
    for (size_t step = 0; step < 10 && !node->RetirementComplete(); ++step) {
        pump();
        node->Drain();
    }
    ::close(listener);
    ::signal(SIGPIPE, previousPipe);
}
TEST(NodeLifecycle, tls_handshake_obeys_connect_deadline) {
    TPoller poller;
    auto clientContext = NNet::TSslContext::Client();
    auto state = std::make_shared<TTlsHandshakeDeadlineState>();
    NNet::TSslSocket<TTlsHandshakeDeadlineSocket> socket(
        TTlsHandshakeDeadlineSocket{&poller, state}, clientContext);
    const auto deadline = NNet::TTime{};
    TTlsHandshakeDeadlineResult result;

    auto connection = ConnectTlsWithDeadline(socket, deadline, result);
    ASSERT_FALSE(result.Completed);
    ASSERT_EQ(state->TimedReadCalls, 1);
    ASSERT_TRUE(state->ReadDeadline == deadline);

    poller.TickOne();
    ASSERT_TRUE(result.Completed);
    ASSERT_TRUE(result.TimedOut);
}
TEST(NodeLifecycle, tls_handshake_write_obeys_connect_deadline) {
    TPoller poller;
    auto clientContext = NNet::TSslContext::Client();
    auto state = std::make_shared<TTlsHandshakeDeadlineState>();
    state->StallWrites = true;
    NNet::TSslSocket<TTlsHandshakeDeadlineSocket> socket(
        TTlsHandshakeDeadlineSocket{&poller, state}, clientContext);
    TTlsHandshakeDeadlineResult result;

    auto connection = ConnectTlsWithDeadline(socket, NNet::TTime{}, result);
    ASSERT_FALSE(result.Completed);
    ASSERT_EQ(state->TimedWriteCalls, 1);
    ASSERT_EQ(state->TimedReadCalls, 0);

    poller.TickOne();
    ASSERT_TRUE(result.Completed);
    ASSERT_TRUE(result.TimedOut);
}
TEST(NodeLifecycle, tls_move_assignment_releases_replaced_ssl_session) {
    size_t contextFreeCalls = 0;
    {
        auto clientContext = NNet::TSslContext::Client();
        const int freeIndex = SSL_CTX_get_ex_new_index(0, nullptr, nullptr, nullptr,
            [](void*, void* value, CRYPTO_EX_DATA*, int, long, void*) {
                if (value) ++*static_cast<size_t*>(value);
            });
        ASSERT_TRUE(freeIndex >= 0);
        ASSERT_EQ(SSL_CTX_set_ex_data(clientContext.Ctx, freeIndex, &contextFreeCalls), 1);

        TPoller poller;
        auto oldState = std::make_shared<TTlsHandshakeDeadlineState>();
        auto newState = std::make_shared<TTlsHandshakeDeadlineState>();
        NNet::TSslSocket<TTlsHandshakeDeadlineSocket> socket(
            TTlsHandshakeDeadlineSocket{&poller, oldState}, clientContext);
        NNet::TSslSocket<TTlsHandshakeDeadlineSocket> replacement(
            TTlsHandshakeDeadlineSocket{&poller, newState}, clientContext);
        socket = std::move(replacement);
    }
    ASSERT_TRUE(contextFreeCalls == 1);
}
TEST(NodeLifecycle, failed_background_tls_handshake_wakes_all_readers) {
    TPoller poller;
    auto serverContext = NNet::TSslContext::ServerFromMem(testMemCert, testMemKey);
    auto state = std::make_shared<TTlsHandshakeDeadlineState>();
    TTestTlsSocket listener(TTlsHandshakeDeadlineSocket{&poller, state}, serverContext);
    std::optional<TTestTlsSocket> accepted;
    auto accept = AcceptFakeTlsSocket(listener, accepted);
    ASSERT_TRUE(accepted.has_value());

    TTlsReadResult firstResult;
    TTlsReadResult secondResult;
    auto first = ReadFromTlsSocket(*accepted, firstResult);
    auto second = ReadFromTlsSocket(*accepted, secondResult);
    ASSERT_FALSE(firstResult.Completed);
    ASSERT_FALSE(secondResult.Completed);
    ASSERT_EQ(state->TimedReadCalls, 1);

    poller.TickOne();
    ASSERT_TRUE(firstResult.Completed);
    ASSERT_TRUE(firstResult.TimedOut);
    ASSERT_TRUE(secondResult.Completed);
    ASSERT_TRUE(secondResult.TimedOut);

    TTlsReadResult lateResult;
    auto late = ReadFromTlsSocket(*accepted, lateResult);
    ASSERT_TRUE(lateResult.Completed);
    ASSERT_TRUE(lateResult.TimedOut);
}
TEST(NodeLifecycle, socket_read_and_write_deadlines_cancel_waits) {
    for (const bool write : {false, true}) {
        int sockets[2]{};
        ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
        TPoller poller;
        NNet::TSocket socket(NNet::TAddress{}, sockets[0], poller);

        if (write) {
            char fill[4096]{};
            ssize_t sent;
            do {
                sent = ::send(sockets[0], fill, sizeof(fill), MSG_DONTWAIT);
            } while (sent > 0 || (sent < 0 && errno == EINTR));
            ASSERT_TRUE(sent < 0);
            ASSERT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
        }

        TSocketDeadlineResult result;
        auto operation = ExerciseSocketIODeadline(socket, write, result);
        ASSERT_FALSE(result.Completed);
        poller.TickOne();
        ASSERT_TRUE(result.Completed);
        ASSERT_TRUE(result.TimedOut);
        ::close(sockets[1]);
    }
}

using TRetirableTlsSocket = NNet::TRetirableSslSocket<NNet::TSocket>;
struct TTlsAcceptState {
    std::unique_ptr<TRetirableTlsSocket> Connection;
    bool HandshakeComplete = false;
};
NNet::TVoidTask AcceptTlsPeer(TRetirableTlsSocket& listener, NNet::TSslContext& context, TTlsAcceptState& state) {
    auto socket = co_await listener.Accept();
    state.Connection = std::make_unique<TRetirableTlsSocket>(std::move(socket));
    co_await state.Connection->AcceptHandshake();
    state.HandshakeComplete = true;
}
struct TTlsRecordPeerState {
    std::unique_ptr<NNet::TSslSocket<NNet::TSocket>> Connection;
    int NativeFd = -1;
    bool HandshakeComplete = false;
};
NNet::TVoidTask AcceptTlsRecordPeer(NNet::TSocket& listener, NNet::TSslContext& context,
        TTlsRecordPeerState& state) {
    auto socket = co_await listener.Accept();
    state.NativeFd = socket.Fd();
    state.Connection = std::make_unique<NNet::TSslSocket<NNet::TSocket>>(
        std::move(socket), context);
    co_await state.Connection->AcceptHandshake();
    state.HandshakeComplete = true;
}
NNet::TVoidTask ConnectTlsRecordPeer(NNet::TSslSocket<NNet::TSocket>& socket, bool& connected) {
    try {
        co_await socket.Connect();
        connected = true;
    } catch (const std::exception&) {
    }
}
struct TTlsRecordReadResult {
    bool Completed = false;
    bool Threw = false;
    ssize_t Bytes = -1;
};
NNet::TVoidTask ReadTlsRecord(NNet::TSslSocket<NNet::TSocket>& socket,
        TTlsRecordReadResult& result) {
    char byte;
    try {
        result.Bytes = co_await socket.ReadSome(&byte, 1);
    } catch (const std::exception&) {
        result.Threw = true;
    }
    result.Completed = true;
}
template<typename TSocket>
NNet::TVoidTask ReadTlsUntilShutdown(std::shared_ptr<TNode<TSocket>> node, bool& stopped) {
    char byte = 0;
    try {
        co_await node->Sock().ReadSome(&byte, 1);
    } catch (const std::exception&) {
    }
    node->MarkResponseReaderStopped();
    stopped = true;
}
TEST(NodeLifecycle, tls_shutdown_wakes_retired_peer_reader) {
    using TTlsSocket = NNet::TSslSocket<NNet::TSocket>;
    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket rawListener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    rawListener.Bind(); rawListener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(rawListener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress peerAddress(reinterpret_cast<sockaddr*>(&bound), boundSize);

    auto clientContext = NNet::TSslContext::Client();
    auto serverContext = NNet::TSslContext::ServerFromMem(testMemCert, testMemKey);
    TTlsRecordPeerState accepted;
    AcceptTlsRecordPeer(rawListener, serverContext, accepted);
    auto node = std::make_shared<TNode<TTlsSocket>>(
        [&](const NNet::TAddress& address) {
            return TTlsSocket(NNet::TSocket(address, loop.Poller()), clientContext);
        }, "tls-peer", peerAddress, std::make_shared<TTimeSource>());
    node->Drain();
    for (size_t step = 0; step < 10000 && (!node->IsConnected() || !accepted.HandshakeComplete); ++step)
        loop.Step();
    ASSERT_TRUE(node->IsConnected());
    ASSERT_TRUE(accepted.HandshakeComplete);
    ASSERT_TRUE(node->Sock().Fd() >= 0);
    ASSERT_TRUE(node->SupportsRetirement());

    node->MarkResponseReaderStarted();
    bool readerStopped = false;
    ReadTlsUntilShutdown(node, readerStopped);
    ASSERT_FALSE(readerStopped);
    node->Retire();
    for (size_t step = 0; step < 100 && !readerStopped; ++step) loop.Step();
    ASSERT_TRUE(readerStopped);
    node->Drain();
    ASSERT_TRUE(node->RetirementComplete());
}
TEST(NodeLifecycle, tls_read_throws_on_malformed_record) {
    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind(); listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress peerAddress(reinterpret_cast<sockaddr*>(&bound), boundSize);

    auto clientContext = NNet::TSslContext::Client();
    auto serverContext = NNet::TSslContext::ServerFromMem(testMemCert, testMemKey);
    TTlsRecordPeerState peer;
    AcceptTlsRecordPeer(listener, serverContext, peer);
    NNet::TSslSocket<NNet::TSocket> client(
        NNet::TSocket(peerAddress, loop.Poller()), clientContext);
    bool connected = false;
    ConnectTlsRecordPeer(client, connected);
    for (size_t step = 0; step < 10000 && (!connected || !peer.HandshakeComplete); ++step)
        loop.Step();
    ASSERT_TRUE(connected);
    ASSERT_TRUE(peer.HandshakeComplete);

    TTlsRecordReadResult result;
    ReadTlsRecord(client, result);
    ASSERT_FALSE(result.Completed);
    const unsigned char malformedRecord[] = {0xff, 0x03, 0x03, 0x00, 0x00};
    ASSERT_EQ(::send(peer.NativeFd, malformedRecord, sizeof(malformedRecord), MSG_NOSIGNAL),
        sizeof(malformedRecord));
    for (size_t step = 0; step < 100 && !result.Completed; ++step)
        loop.Step();
    ASSERT_TRUE(result.Completed);
    ASSERT_TRUE(result.Threw);
}
#endif
}
