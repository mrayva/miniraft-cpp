#include <chrono>
#include <cstring>
#include <csignal>
#include <atomic>
#include <condition_variable>
#include <coroutine>
#include <cstdint>
#include <iostream>
#include <memory>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <vector>
#include <filesystem>
#include <fstream>

#include <miniraft/configuration.h>
#include <miniraft/durable.h>
#include <miniraft/messages.h>
#include <miniraft/raft.h>
#include <miniraft/net/server.h>
#include <miniraft/net/idempotent_client_transport.h>
#include <miniraft/net/peer_identity.h>
#include <miniraft/timesource.h>
#include <coroio/all.hpp>
#ifdef __linux__
#include <sys/resource.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include "../coroio/tests/server.crt"
#include "../coroio/tests/server.key"
#include "../coroio/tests/mutual-auth.crt"
#include "../coroio/tests/mutual-auth.key"
#endif

#include <gtest/gtest.h>

namespace {

TMessageHolder<TLogEntry> MakeEntry(const char* text) {
    auto mes = NewHoldedMessage<TLogEntry>(
        static_cast<uint32_t>(TLogEntry::MessageType),
        sizeof(TLogEntry) + strlen(text) + 1
    );
    strcpy(mes.Mes->Data, text);
    return mes;
}

// The address a listener bound to port 0 actually got, so tests never
// collide with a fixed port held by another process.
NNet::TAddress BoundAddress(NNet::TSocket& listener) {
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    if (::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize) != 0)
        throw std::system_error(errno, std::generic_category(), "getsockname");
    return NNet::TAddress(reinterpret_cast<sockaddr*>(&bound), boundSize);
}

template<typename TSocket>
NNet::TVoidTask StopServerAndMark(TRaftServer<TSocket>& server, bool& stopped) {
    co_await server.Stop();
    stopped = true;
}

NNet::TVoidTask ConnectSocketAndMark(NNet::TSocket& socket, bool& connected) {
    try {
        co_await socket.Connect();
        connected = true;
    } catch (const std::exception&) {
    }
}

} // namespace

TEST(ReadWrite, host_endpoint_parser_validates_all_fields) {
    const THost uneven{"localhost:80:12345"};
    ASSERT_STREQ(uneven.Address.c_str(), "localhost");
    ASSERT_EQ(uneven.Port, 80);
    ASSERT_EQ(uneven.Id, 12345);

    const THost maximum{"[2001:db8::1]:65535:4294967295"};
    ASSERT_STREQ(maximum.Address.c_str(), "2001:db8::1");
    ASSERT_EQ(maximum.Port, 65535);
    ASSERT_TRUE(maximum.Id == UINT32_MAX);

    for (const auto* endpoint : {"", "localhost", ":80:1", "localhost::1",
            "localhost:0:1", "localhost:65536:1", "localhost:80:0",
            "localhost:80:4294967296", "localhost:80:1:extra", "[]:80:1",
            "[::1]80:1", "[::1]:80:1:extra", "[localhost]:80:1",
            "[not-an-ipv6-literal]:80:1", "[2001:db8::gg]:80:1",
            "[fe80::1%eth0]:80:1", "bad host:80:1"}) {
        bool rejected = false;
        try { (void)THost{endpoint}; }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
    }
}

TEST(ReadWrite, serialized_raft_worker_bounds_queue_and_recovers_after_saturation) {
    using namespace std::chrono_literals;
    std::recursive_mutex accessMutex;

    bool rejectedZeroCapacity = false;
    try {
        TSerializedRaftWorker worker(accessMutex, 0);
    } catch (const std::invalid_argument&) {
        rejectedZeroCapacity = true;
    }

    TSerializedRaftWorker worker(accessMutex, 1);
    std::mutex gateMutex;
    std::condition_variable gateCondition;
    bool callbackEntered = false;
    bool releaseCallback = false;
    std::vector<int> completionOrder;
    auto first = worker.Submit([&] {
        {
            std::unique_lock lock(gateMutex);
            callbackEntered = true;
            gateCondition.notify_all();
            gateCondition.wait(lock, [&] { return releaseCallback; });
        }
        completionOrder.push_back(1);
        return 1;
    });

    bool sawCallbackEnter = false;
    {
        std::unique_lock lock(gateMutex);
        sawCallbackEnter = gateCondition.wait_for(lock, 3s, [&] { return callbackEntered; });
    }
    const auto pendingWhileRunning = worker.Pending();
    std::future<int> second;
    bool queuedSecond = false;
    bool rejectedThird = false;
    size_t pendingWhileRunningAndQueued = 0;
    if (sawCallbackEnter) {
        second = worker.Submit([&] {
            completionOrder.push_back(2);
            return 2;
        });
        queuedSecond = true;
        pendingWhileRunningAndQueued = worker.Pending();
        try {
            (void)worker.Submit([&] {
                completionOrder.push_back(3);
                return 3;
            });
        } catch (const TRaftWorkerQueueFull&) {
            rejectedThird = true;
        }
    }

    {
        std::lock_guard lock(gateMutex);
        releaseCallback = true;
    }
    gateCondition.notify_all();

    const bool firstReady = first.wait_for(3s) == std::future_status::ready;
    const bool secondReady = queuedSecond && second.wait_for(3s) == std::future_status::ready;
    worker.Stop();
    const auto pendingAfterStop = worker.Pending();
    bool rejectedAfterStop = false;
    try {
        (void)worker.Submit([] { return 4; });
    } catch (const std::logic_error&) {
        rejectedAfterStop = true;
    }

    ASSERT_TRUE(rejectedZeroCapacity);
    ASSERT_TRUE(sawCallbackEnter);
    ASSERT_TRUE(pendingWhileRunning == 1);
    ASSERT_TRUE(queuedSecond);
    ASSERT_TRUE(pendingWhileRunningAndQueued == 2);
    ASSERT_TRUE(rejectedThird);
    ASSERT_TRUE(firstReady);
    ASSERT_TRUE(secondReady);
    ASSERT_TRUE(pendingAfterStop == 0);
    ASSERT_TRUE(rejectedAfterStop);
    ASSERT_EQ(first.get(), 1);
    ASSERT_EQ(second.get(), 2);
    ASSERT_EQ(completionOrder.size(), 2);
    ASSERT_EQ(completionOrder[0], 1);
    ASSERT_EQ(completionOrder[1], 2);
}

#ifdef __linux__
// A finished job's captures are released on the thread that releases the job,
// never on the worker: a captured connection node closes its socket and
// updates the poller in its destructor, and the poller is not thread-safe
// (found by the KV fault harness as SIGSEGV in TPollerBase::WakeupReadyHandles;
// ThreadSanitizer showed ~TNode running on the worker).
TEST(ReadWrite, serialized_raft_worker_releases_finished_jobs_on_the_caller_thread) {
    struct TProbe {
        explicit TProbe(std::atomic<std::thread::id>* out) : Out(out) { }
        ~TProbe() { Out->store(std::this_thread::get_id()); }
        std::atomic<std::thread::id>* Out;
    };
    std::recursive_mutex access;
    TSerializedRaftWorker worker(access);
    std::atomic<std::thread::id> released{};
    auto probe = std::make_shared<TProbe>(&released);
    auto future = worker.Submit([probe] {});
    probe.reset(); // The job now holds the only reference.
    future.get();
    worker.WaitUntilIdle();
    ASSERT_TRUE(released.load() == std::thread::id{});
    worker.ReleaseFinishedJobs();
    ASSERT_TRUE(released.load() == std::this_thread::get_id());

    // Submit releases earlier finished jobs on the submitting thread too.
    std::atomic<std::thread::id> second{};
    probe = std::make_shared<TProbe>(&second);
    future = worker.Submit([probe] {});
    probe.reset();
    future.get();
    worker.WaitUntilIdle();
    ASSERT_TRUE(second.load() == std::thread::id{});
    worker.Submit([] {}).get();
    ASSERT_TRUE(second.load() == std::this_thread::get_id());
}

// A connection node whose last reference is dropped on the Raft worker, for
// example by request-processor state such as a pending forwarded reply, is
// destroyed on the poller thread (found by the ThreadSanitizer job of the KV
// fault harness: ~TNode ran on the worker via ~TForwardedCommandReplyNode).
TEST(ReadWrite, node_graveyard_destroys_on_the_poller_thread) {
    struct TProbe {
        explicit TProbe(std::atomic<std::thread::id>* out) : Out(out) { }
        ~TProbe() { Out->store(std::this_thread::get_id()); }
        std::atomic<std::thread::id>* Out;
    };
    auto graveyard = std::make_shared<TNodeGraveyard>();
    std::atomic<std::thread::id> destroyed{};
    auto probe = std::shared_ptr<TProbe>(new TProbe(&destroyed),
        [graveyard](TProbe* object) { graveyard->Retire(object); });
    std::thread other([probe = std::move(probe)]() mutable { probe.reset(); });
    other.join();
    ASSERT_TRUE(destroyed.load() == std::thread::id{});
    ASSERT_EQ(graveyard->PendingCount(), 1);
    graveyard->Release();
    ASSERT_TRUE(destroyed.load() == std::this_thread::get_id());
    ASSERT_EQ(graveyard->PendingCount(), 0);

    // On the poller thread the deleter destroys at once.
    std::atomic<std::thread::id> direct{};
    probe = std::shared_ptr<TProbe>(new TProbe(&direct),
        [graveyard](TProbe* object) { graveyard->Retire(object); });
    probe.reset();
    ASSERT_TRUE(direct.load() == std::this_thread::get_id());
}

TEST(ReadWrite, idempotent_client_times_out_and_retries_same_operation) {
    using namespace std::chrono_literals;
    struct TStore : IIdempotentClientStateStore {
        std::optional<TIdempotentClientSessionState> Saved;
        std::optional<TIdempotentClientSessionState> Load() override { return Saved; }
        void Save(const TIdempotentClientSessionState& state) override { Saved = state; }
    };
    NNet::TLoop<NNet::TDefaultPoller> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto store = std::make_shared<TStore>();
    TIdempotentClientSession session(store);
    session.StartSession(1, 2, 3);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t length = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &length), 0);
    NNet::TAddress address{"127.0.0.1", ntohs(bound.sin_port)};
    TMessageHolder<TIdempotentCommandRequest> first, retried;
    auto server = [](NNet::TSocket& listener, auto& first, auto& retried) -> NNet::TFuture<void> {
        auto stalled = co_await listener.Accept();
        auto request = co_await TMessageReader(stalled).Read();
        first = request.template Cast<TIdempotentCommandRequest>();
        // Keep the first connection open without a reply while accepting a retry.
        auto active = co_await listener.Accept();
        request = co_await TMessageReader(active).Read();
        retried = request.template Cast<TIdempotentCommandRequest>();
        auto reply = NewHoldedMessage<TIdempotentCommandResponse>();
        reply->Epoch = retried->Epoch;
        reply->SessionIdHigh = retried->SessionIdHigh;
        reply->SessionIdLow = retried->SessionIdLow;
        reply->Sequence = retried->Sequence;
        reply->Cookie = retried->Cookie;
        reply->Index = 42;
        co_await TMessageWriter(active).Write(reply);
    }(listener, first, retried);
    const auto drive = [&](const auto& task) {
        const auto until = NNet::TClock::now() + 3s;
        while (!task.done() && NNet::TClock::now() < until) loop.Step();
        ASSERT_TRUE(task.done());
    };
    std::unique_ptr<NNet::TSocket> active;
    bool connected = false;
    NNet::TIdempotentClient shortClient(loop.Poller(), address, active, connected, session,
        NNet::TIdempotentClientRetryOptions{.MaxAttempts = 1, .ExchangeTimeout = 50ms});
    auto stalled = shortClient.Write("pending payload");
    drive(stalled);
    bool timedOut = false;
    try { (void)stalled.await_resume(); }
    catch (const std::exception& e) { timedOut = std::string_view(e.what()).find("exchange timed out") != std::string_view::npos; }
    ASSERT_TRUE(timedOut);
    ASSERT_FALSE(connected);
    ASSERT_TRUE(store->Saved && store->Saved->HasPending);

    NNet::TIdempotentClient retryClient(loop.Poller(), address, active, connected, session);
    auto retry = retryClient.RetryPending();
    drive(retry);
    ASSERT_EQ(retry.await_resume()->Index, 42);
    drive(server);
    server.await_resume();
    ASSERT_TRUE(first && retried);
    ASSERT_EQ(first->Len, retried->Len);
    ASSERT_EQ(0, std::memcmp(first.Mes, retried.Mes, first->Len));
    ASSERT_FALSE(store->Saved->HasPending);
}

TEST(ReadWrite, server_poller_progresses_while_worker_callback_is_blocked) {
    using namespace std::chrono_literals;
    struct TGate {
        std::mutex Mutex;
        std::condition_variable Condition;
        bool Entered = false;
        bool Released = false;
    };
    struct TBlockingRsm final : TDummyRsm {
        std::shared_ptr<TGate> Gate;
        void Validate(TMessageHolder<TCommandRequest>) const override {
            std::unique_lock lock(Gate->Mutex);
            Gate->Entered = true;
            Gate->Condition.notify_all();
            Gate->Condition.wait(lock, [&] { return Gate->Released; });
        }
    };

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);

    auto gate = std::make_shared<TGate>();
    auto rsm = std::make_shared<TBlockingRsm>();
    rsm->Gate = gate;
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(
        loop.Poller(), std::move(listener), raft, rsm, TNodeDict{}, timeSource);
    server.Serve();

    NNet::TSocket client(address, loop.Poller());
    auto sendRequest = [](NNet::TSocket& socket) -> NNet::TVoidTask {
        co_await socket.Connect();
        co_await TMessageWriter(socket).Write(NewHoldedMessage<TCommandRequest>());
    }(client);
    (void)sendRequest;

    const auto gateEntered = [&] {
        std::lock_guard lock(gate->Mutex);
        return gate->Entered;
    };
    const auto deadline = NNet::TClock::now() + 3s;
    while (!gateEntered() && NNet::TClock::now() < deadline) loop.Step();

    bool timerFired = false;
    if (gateEntered()) {
        // Keep the coroutine lambda closure alive until its suspended task
        // completes; the coroutine frame retains a pointer to that closure.
        auto timerTask = [&]() -> NNet::TVoidTask {
            co_await loop.Poller().Sleep(10ms);
            timerFired = true;
        };
        auto timer = timerTask();
        (void)timer;
        const auto timerDeadline = NNet::TClock::now() + 1s;
        while (!timerFired && NNet::TClock::now() < timerDeadline) loop.Step();
    }
    const bool callbackStillBlocked = [&] {
        std::lock_guard lock(gate->Mutex);
        return gate->Entered && !gate->Released;
    }();
    {
        std::lock_guard lock(gate->Mutex);
        gate->Released = true;
    }
    gate->Condition.notify_all();

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(timerFired);
    ASSERT_TRUE(callbackStillBlocked);
}

// One failed tick must not end the timer task: without later ticks this node
// would never elect itself, send heartbeats or expire requests.
TEST(ReadWrite, server_tick_task_survives_a_failed_tick) {
    using namespace std::chrono_literals;
    struct TFailingState final : TState {
        std::atomic<int> Commits = 0;
        void Commit() override {
            if (Commits++ == 0) throw std::runtime_error("injected tick failure");
        }
    };

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    auto state = std::make_shared<TFailingState>();
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
        std::make_shared<TDummyRsm>(), TNodeDict{}, std::make_shared<TTimeSource>());
    server.Serve();

    // The election commits its term; the first attempt throws and is retried.
    const auto deadline = NNet::TClock::now() + 3s;
    while (state->Commits < 2 && NNet::TClock::now() < deadline) loop.Step();
    const int commits = state->Commits;

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(commits >= 2);
}

#ifdef __linux__
// A peer's response reader reads a replacement connection as soon as it is up
// when the failed connection was long-lived: its capability probe reply is
// processed within milliseconds, not after the reader's one-second backoff.
// A connection that fails within a second still costs the full second, so a
// peer that accepts and closes cannot make the reader spin.
TEST(ReadWrite, reader_reads_a_replacement_connection_at_once) {
    using namespace std::chrono_literals;
    const auto previousPipe = ::signal(SIGPIPE, SIG_IGN);
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();

    // Peer 2 is played by hand: a non-blocking listener that answers each
    // capability probe and ignores every other frame.
    const int peerListener = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    ASSERT_TRUE(peerListener >= 0);
    sockaddr_in peerAddress{};
    peerAddress.sin_family = AF_INET;
    peerAddress.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::bind(peerListener, reinterpret_cast<sockaddr*>(&peerAddress), sizeof(peerAddress)), 0);
    ASSERT_EQ(::listen(peerListener, 8), 0);
    socklen_t peerAddressSize = sizeof(peerAddress);
    ASSERT_EQ(::getsockname(peerListener, reinterpret_cast<sockaddr*>(&peerAddress), &peerAddressSize), 0);

    auto timeSource = std::make_shared<TTimeSource>();
    auto peer = std::make_shared<TNode<NNet::TSocket>>(
        [&loop](const NNet::TAddress& address) { return NNet::TSocket(address, loop.Poller()); },
        "2", NNet::TAddress(reinterpret_cast<sockaddr*>(&peerAddress), peerAddressSize), timeSource);
    TNodeDict nodes{{2, peer}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, nodes);
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
        std::make_shared<TDummyRsm>(), nodes, timeSource);
    server.Serve();

    int connection = -1;
    std::string received;
    std::chrono::steady_clock::time_point answeredAt{};
    const auto step = [&] {
        loop.Step();
        if (connection < 0) {
            connection = ::accept4(peerListener, nullptr, nullptr, SOCK_NONBLOCK);
            received.clear();
        }
        if (connection < 0) return;
        char buffer[4096];
        ssize_t bytes;
        while ((bytes = ::read(connection, buffer, sizeof(buffer))) > 0) received.append(buffer, size_t(bytes));
        while (received.size() >= sizeof(TMessage)) {
            TMessage header;
            memcpy(&header, received.data(), sizeof(header));
            if (received.size() < header.Len) break;
            if (header.Type == uint32_t(EMessageType::PEER_CAPABILITIES_REQUEST)) {
                TPeerCapabilitiesRequest request;
                memcpy(&request, received.data(), sizeof(request));
                auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
                response->Features = request.Features & (TPeerCapabilitiesRequest::ExtendedForwarding |
                    TPeerCapabilitiesRequest::SessionizedForwarding |
                    TPeerCapabilitiesRequest::SnapshotTransferManifest);
                response->ConnectionId = request.ConnectionId;
                ASSERT_EQ(::write(connection, response.Mes, response->Len), ssize_t(response->Len));
                answeredAt = std::chrono::steady_clock::now();
            }
            received.erase(0, header.Len);
        }
    };
    const auto negotiated = [&](uint64_t after) {
        return peer->IsConnected() && !peer->IsCapabilityNegotiating() &&
            peer->GetConnectionGeneration() > after && peer->SupportsSnapshotTransferManifest();
    };
    // Runs until a connection newer than `after` has negotiated; returns how
    // long after the fake peer's answer that took.
    const auto negotiateAfter = [&](uint64_t after) {
        answeredAt = {};
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!negotiated(after) && std::chrono::steady_clock::now() < deadline) step();
        EXPECT_TRUE(negotiated(after));
        EXPECT_TRUE(answeredAt != std::chrono::steady_clock::time_point{});
        return std::chrono::steady_clock::now() - answeredAt;
    };
    const auto resetConnection = [&] {
        linger reset{1, 0};
        ASSERT_EQ(::setsockopt(connection, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)), 0);
        ::close(connection);
        connection = -1;
    };

    negotiateAfter(0);
    // A long-lived connection fails: the replacement's reply is read at once.
    const auto longLived = peer->GetConnectionGeneration();
    const auto hold = std::chrono::steady_clock::now() + 1200ms;
    while (std::chrono::steady_clock::now() < hold) step();
    resetConnection();
    const auto afterLongLived = negotiateAfter(longLived);

    // The replacement fails at once: the reader waits out its second.
    const auto shortLived = peer->GetConnectionGeneration();
    resetConnection();
    const auto afterShortLived = negotiateAfter(shortLived);

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = std::chrono::steady_clock::now() + 3s;
    while (!stopped && std::chrono::steady_clock::now() < stopDeadline) step();
    if (connection >= 0) ::close(connection);
    ::close(peerListener);
    ::signal(SIGPIPE, previousPipe);
    // Checked once the server has stopped, so a failure cannot leave it
    // running into the next test.
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(afterLongLived < 100ms);
    ASSERT_TRUE(afterShortLived >= 800ms);
}
#endif

#ifdef __linux__
// accept() can fail transiently, for example when descriptors run out. The
// listener must keep accepting once the condition clears.
TEST(ReadWrite, server_keeps_accepting_after_accept_failure) {
    using namespace std::chrono_literals;
    struct TCountingRsm final : TDummyRsm {
        std::atomic<int> Requests = 0;
        void Validate(TMessageHolder<TCommandRequest>) const override {
            ++const_cast<TCountingRsm*>(this)->Requests;
        }
    };

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);
    auto rsm = std::make_shared<TCountingRsm>();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
        rsm, TNodeDict{}, std::make_shared<TTimeSource>());
    server.Serve();

    NNet::TSocket client(address, loop.Poller());
    auto sendRequest = [](NNet::TSocket& socket) -> NNet::TVoidTask {
        co_await socket.Connect();
        co_await TMessageWriter(socket).Write(NewHoldedMessage<TCommandRequest>());
    };

    rlimit limit{};
    ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &limit), 0);
    const int lowestFree = ::dup(0);
    ASSERT_TRUE(lowestFree >= 0);
    ::close(lowestFree);
    // A sanitizer build prints a harmless "CHECK failed ... pipe(fds)" line
    // while descriptors are exhausted: UBSan's vptr check probes memory with
    // a pipe when the accept loop catches the error. The test still passes.
    rlimit exhausted = limit;
    exhausted.rlim_cur = lowestFree;
    ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &exhausted), 0);
    sendRequest(client);
    const auto failureWindow = NNet::TClock::now() + 250ms;
    while (NNet::TClock::now() < failureWindow) loop.Step();
    const int requestsWhileExhausted = rsm->Requests;
    ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0);

    const auto deadline = NNet::TClock::now() + 3s;
    while (!rsm->Requests && NNet::TClock::now() < deadline) loop.Step();
    const int requests = rsm->Requests;

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_EQ(requestsWhileExhausted, 0);
    ASSERT_EQ(requests, 1);
}
#endif

#ifdef __linux__
// A server grants the durable-resume and large-image capabilities only when
// its Raft supports them; the other snapshot transfer features are always
// granted when asked for.
TEST(ReadWrite, server_grants_snapshot_capabilities_only_when_supported) {
    using namespace std::chrono_literals;
    struct TLargeModeRsm final : TDummyRsm, IStreamingSnapshotRsm, IStreamingSnapshotInstallRsm {
        std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t) const override { return {}; }
        std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
                const TSnapshotDataSource&, uint64_t) override { return {}; }
    };
    char directoryTemplate[] = "/tmp/miniraft-capabilities-XXXXXX";
    auto* createdDirectory = mkdtemp(directoryTemplate);
    ASSERT_TRUE(createdDirectory);
    struct TDirectoryCleanup {
        std::filesystem::path Path;
        ~TDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } cleanup{createdDirectory};
    const std::filesystem::path directory = createdDirectory;
    std::filesystem::create_directories(directory / "staging");

    constexpr auto requested = TPeerCapabilitiesRequest::ExtendedForwarding |
        TPeerCapabilitiesRequest::SessionizedForwarding |
        TPeerCapabilitiesRequest::SnapshotTransferManifest |
        TPeerCapabilitiesRequest::SnapshotTransferResume |
        TPeerCapabilitiesRequest::SnapshotTransferDurableResume |
        TPeerCapabilitiesRequest::SnapshotTransferWindow |
        TPeerCapabilitiesRequest::SnapshotTransferLarge;
    auto granted = [&](std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm) {
        NNet::TLoop<NNet::TPoll> loop;
        loop.Poller().SetMaxDuration(1ms);
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        listener.Bind();
        listener.Listen();
        const auto address = BoundAddress(listener);
        TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
            rsm, TNodeDict{}, std::make_shared<TTimeSource>());
        server.Serve();

        NNet::TSocket client(address, loop.Poller());
        std::optional<uint64_t> features;
        auto probe = [](NNet::TSocket& socket, std::optional<uint64_t>& features) -> NNet::TVoidTask {
            co_await socket.Connect();
            auto request = NewHoldedMessage<TPeerCapabilitiesRequest>();
            request->Features = requested;
            request->ConnectionId = 1;
            co_await TMessageWriter(socket).Write(std::move(request));
            auto reply = co_await TMessageReader(socket).Read();
            auto response = reply.Maybe<TPeerCapabilitiesResponse>();
            if (response && response.Cast()->ConnectionId == 1 &&
                    response.Cast()->Version == TPeerCapabilitiesRequest::CurrentVersion)
                features = response.Cast()->Features;
        };
        probe(client, features);
        const auto deadline = NNet::TClock::now() + 3s;
        while (!features && NNet::TClock::now() < deadline) loop.Step();

        bool stopped = false;
        StopServerAndMark(server, stopped);
        const auto stopDeadline = NNet::TClock::now() + 3s;
        while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
        EXPECT_TRUE(stopped);
        EXPECT_TRUE(features.has_value());
        return *features;
    };
    constexpr auto alwaysGranted = requested & ~(TPeerCapabilitiesRequest::SnapshotTransferDurableResume |
        TPeerCapabilitiesRequest::SnapshotTransferLarge);

    // In memory, without staging: neither.
    ASSERT_EQ(granted(std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{}),
        std::make_shared<TDummyRsm>()), alwaysGranted);

    // Durable, with staging, in large-image mode: both.
    TRaft::TLogLimits limits;
    limits.SnapshotStagingDirectory = (directory / "staging").string();
    limits.SnapshotStagingNamespace = "test-capabilities";
    limits.SnapshotStagingBudget = std::make_shared<TSnapshotInstallBudget>();
    limits.MaxLargeSnapshotImageBytes = uint64_t(64) << 30;
    auto state = std::make_shared<TDurableState>((directory / "raft").string(), 1);
    ASSERT_EQ(granted(std::make_shared<TRaft>(state, 1, TNodeDict{}, std::vector<uint32_t>{}, limits),
        std::make_shared<TLargeModeRsm>()), requested);

    // Durable with staging but not in large-image mode: durable resume only.
    limits.MaxLargeSnapshotImageBytes = 0;
    auto plainState = std::make_shared<TDurableState>((directory / "raft2").string(), 1);
    ASSERT_EQ(granted(std::make_shared<TRaft>(plainState, 1, TNodeDict{}, std::vector<uint32_t>{}, limits),
        std::make_shared<TLargeModeRsm>()), alwaysGranted | TPeerCapabilitiesRequest::SnapshotTransferDurableResume);
}
#endif

#ifdef __linux__
// The poller must learn that worker jobs finished without waiting on a timer.
// Polling in 1 ms steps would need at least 500 ms here.
TEST(ReadWrite, worker_completion_does_not_wait_on_a_timer) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
        std::make_shared<TDummyRsm>(), TNodeDict{}, std::make_shared<TTimeSource>());

    constexpr int tasks = 500;
    int completed = 0;
    auto body = [&]() -> NNet::TVoidTask {
        for (int i = 0; i < tasks; ++i) {
            co_await server.RunSerializedRaftTask([](TRaft&) {});
            ++completed;
        }
    };
    const auto start = NNet::TClock::now();
    auto task = body();
    (void)task;
    while (completed < tasks && NNet::TClock::now() < start + 5s) loop.Step();
    const auto elapsed = NNet::TClock::now() - start;
    ASSERT_EQ(completed, tasks);
    ASSERT_TRUE(elapsed < 400ms);
}
#endif

// A caller may drop a task before its job finishes. The job still runs and the
// destroyed coroutine must not be resumed.
TEST(ReadWrite, dropped_serialized_raft_task_is_not_resumed) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
        std::make_shared<TDummyRsm>(), TNodeDict{}, std::make_shared<TTimeSource>());

    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<int> jobs = 0;
    {
        auto dropped = server.RunSerializedRaftTask([&jobs, released](TRaft&) {
            released.wait();
            ++jobs;
        });
    }
    // A later task queued behind the dropped one still completes.
    bool laterCompleted = false;
    auto body = [&]() -> NNet::TVoidTask {
        co_await server.RunSerializedRaftTask([&jobs](TRaft&) { ++jobs; });
        laterCompleted = true;
    };
    auto later = body();
    (void)later;
    release.set_value();
    const auto deadline = NNet::TClock::now() + 3s;
    while (!laterCompleted && NNet::TClock::now() < deadline) loop.Step();
    ASSERT_TRUE(laterCompleted);
    ASSERT_EQ(jobs.load(), 2);
}

#ifdef __linux__
namespace {

// A single-voter durable server which counts log publications and lets a test
// hold the Raft worker while requests queue behind it.
struct TGroupCommitServer {
    static constexpr uint32_t RejectedCookie = 1000000;
    struct TDirectory {
        std::filesystem::path Path = std::filesystem::temp_directory_path() /
            ("miniraft-group-commit-" + std::to_string(getpid()));
        TDirectory() { std::filesystem::create_directory(Path); }
        ~TDirectory() { std::error_code ignored; std::filesystem::remove_all(Path, ignored); }
    };
    struct TRsm final : TDummyRsm {
        TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override {
            return NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 4);
        }
        // Each failure leaves the entry unapplied, like an SQL write that
        // found the database busy.
        inline static std::atomic<int> WriteFailures = 0;
        TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry>, uint64_t) override {
            if (WriteFailures > 0) {
                --WriteFailures;
                throw std::runtime_error("injected busy database");
            }
            return {};
        }
        void Validate(TMessageHolder<TCommandRequest> command) const override {
            if (command->Cookie == RejectedCookie) throw std::runtime_error("Rejected request");
        }
    };

    TDirectory Directory;
    NNet::TLoop<NNet::TPoll> Loop;
    std::atomic<int> Publications = 0;
    std::shared_ptr<TDurableState> State;
    std::shared_ptr<TRaft> Raft;
    std::unique_ptr<TRaftServer<NNet::TSocket>> Server;
    std::optional<NNet::TAddress> Address;
    std::promise<void> Release;
    NNet::TValueTask<void> Held;

    // Without group commit a single voter commits each write while handling
    // its request, inside the connection's job.
    explicit TGroupCommitServer(bool groupCommit = true) {
        using namespace std::chrono_literals;
        Loop.Poller().SetMaxDuration(1ms);
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, Loop.Poller());
        listener.Bind();
        listener.Listen();
        sockaddr_in bound{};
        socklen_t boundSize = sizeof(bound);
        EXPECT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
        Address.emplace(reinterpret_cast<sockaddr*>(&bound), boundSize);
        State = std::make_shared<TDurableState>((Directory.Path / "raft").string(), 1,
            [this](TDurableState::EStage stage) {
                if (stage == TDurableState::EStage::Renamed) ++Publications;
            });
        TRaft::TLogLimits limits;
        limits.GroupCommit = groupCommit;
        Raft = std::make_shared<TRaft>(State, 1, TNodeDict{}, std::vector<uint32_t>{}, limits);
        Server = std::make_unique<TRaftServer<NNet::TSocket>>(Loop.Poller(), std::move(listener),
            Raft, std::make_shared<TRsm>(), TNodeDict{}, std::make_shared<TTimeSource>());
        Server->Serve();
        RunFor(300ms); // Elect the single voter.
    }

    void RunFor(std::chrono::milliseconds duration) {
        const auto until = NNet::TClock::now() + duration;
        while (NNet::TClock::now() < until) Loop.Step();
    }

    template<typename TPredicate>
    bool RunUntil(TPredicate done) {
        const auto deadline = NNet::TClock::now() + std::chrono::seconds(5);
        while (!done() && NNet::TClock::now() < deadline) Loop.Step();
        return done();
    }

    void HoldWorker() {
        Held = Server->RunSerializedRaftTask(
            [released = Release.get_future().share()](TRaft&) { released.wait(); });
    }

    bool Stop() {
        bool stopped = false;
        StopServerAndMark(*Server, stopped);
        return RunUntil([&] { return stopped; });
    }
};

TMessageHolder<TCommandRequest> WriteRequest(uint32_t cookie) {
    auto request = NewHoldedMessage<TCommandRequest>();
    request->Flags = TCommandRequest::EWrite;
    request->Cookie = cookie;
    return request;
}

// Sends every request before reading the first reply.
NNet::TVoidTask PipelineWrites(NNet::TSocket& socket, std::vector<uint32_t> cookies,
        std::vector<uint32_t>& replies, bool& closed) {
    try {
        co_await socket.Connect();
        for (const auto cookie : cookies)
            co_await TMessageWriter(socket).Write(WriteRequest(cookie));
        for (size_t i = 0; i < cookies.size(); ++i) {
            auto reply = co_await TMessageReader(socket).Read();
            auto response = reply.Cast<TCommandResponse>();
            if (response->ErrorCode == TCommandResponse::Success) replies.push_back(response->Cookie);
        }
    } catch (const std::exception&) {
        closed = true;
    }
}

std::vector<uint32_t> Cookies(uint32_t count) {
    std::vector<uint32_t> cookies(count);
    for (uint32_t i = 0; i < count; ++i) cookies[i] = i + 1;
    return cookies;
}

} // namespace

namespace {
// Keeps the streams it is asked to open, and the ones whose connection closed.
struct TStreamingServerRsm final : TDummyRsm, IStreamingRsm {
    std::vector<std::shared_ptr<TPushStream>> Streams, Closed;
    void OnStreamRequest(TMessageHolder<TCommandRequest>, const std::shared_ptr<TPushStream>& stream, bool opened) override {
        if (opened) Streams.push_back(stream);
        stream->Push("opened");
    }
    void OnStreamClosed(const std::shared_ptr<TPushStream>& stream) override { Closed.push_back(stream); }
};

NNet::TVoidTask ReadStream(NNet::TSocket& socket, uint32_t cookie, std::vector<std::string>& frames,
        uint32_t& lastError, bool& done) {
    try {
        co_await socket.Connect();
        auto request = NewHoldedMessage<TCommandRequest>();
        request->Flags = TCommandRequest::EStream;
        request->Cookie = cookie;
        co_await TMessageWriter(socket).Write(std::move(request));
        while (true) {
            auto frame = (co_await TMessageReader(socket).Read()).Cast<TCommandResponse>();
            if (frame->Cookie != cookie) break;
            if (frame->ErrorCode != TCommandResponse::Success) { lastError = frame->ErrorCode; break; }
            frames.emplace_back(frame->Data, frame->Len - sizeof(TCommandResponse));
        }
    } catch (const std::exception&) { }
    done = true;
}
} // namespace

// A stream over a real connection: the server pushes frames from the Raft
// worker until it ends the stream, and a client that disconnects closes its
// streams on the server.
TEST(ReadWrite, server_pushes_stream_frames_and_closes_streams_with_their_connection) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);
    auto rsm = std::make_shared<TStreamingServerRsm>();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft, rsm, TNodeDict{},
        std::make_shared<TTimeSource>());
    server.Serve();
    const auto runUntil = [&](auto done) {
        const auto deadline = NNet::TClock::now() + 5s;
        while (!done() && NNet::TClock::now() < deadline) loop.Step();
        return done();
    };

    std::vector<std::string> frames;
    uint32_t lastError = 0;
    bool done = false;
    NNet::TSocket client(address, loop.Poller());
    ReadStream(client, 41, frames, lastError, done);
    ASSERT_TRUE(runUntil([&] { return frames.size() == 1; }));
    bool pushed = false;
    auto push = [&]() -> NNet::TVoidTask {
        co_await server.RunSerializedRaftTask([&](TRaft&) {
            for (int i = 0; i < 100; ++i) rsm->Streams.at(0)->Push("event " + std::to_string(i), i);
            rsm->Streams.at(0)->End(TCommandResponse::StreamEnded, "bye");
        });
        pushed = true;
    };
    push();
    ASSERT_TRUE(runUntil([&] { return done; }));
    ASSERT_TRUE(pushed);
    ASSERT_EQ(frames.size(), 101u);
    ASSERT_EQ(frames[0], "opened");
    ASSERT_EQ(frames[100], "event 99");
    ASSERT_EQ(lastError, TCommandResponse::StreamEnded);

    // A stream on a second connection, which then goes away.
    std::vector<std::string> otherFrames;
    bool otherDone = false;
    auto other = std::make_unique<NNet::TSocket>(address, loop.Poller());
    ReadStream(*other, 7, otherFrames, lastError, otherDone);
    ASSERT_TRUE(runUntil([&] { return otherFrames.size() == 1; }));
    ASSERT_EQ(server.WithSerializedRaft([&](TRaft&) { return rsm->Streams.size(); }), 2u);
    // Shut down rather than destroyed, so the reading coroutine ends.
    ::shutdown(other->Fd(), SHUT_RDWR);
    ASSERT_TRUE(runUntil([&] { return otherDone; }));
    other.reset();
    ASSERT_TRUE(runUntil([&] { return server.WithSerializedRaft([&](TRaft&) { return rsm->Closed.size(); }) == 1; }));
    ASSERT_EQ(rsm->Closed.at(0), rsm->Streams.at(1));
    ASSERT_FALSE(rsm->Streams.at(1)->IsOpen());

    bool stopped = false;
    StopServerAndMark(server, stopped);
    ASSERT_TRUE(runUntil([&] { return stopped; }));
}

// Writes queued behind one another must share a log publication, and each still
// gets its reply only after it is committed.
TEST(ReadWrite, server_groups_concurrent_writes_into_one_publication) {
    using namespace std::chrono_literals;
    TGroupCommitServer fixture;
    constexpr int writers = 8;
    std::vector<std::unique_ptr<NNet::TSocket>> sockets;
    std::vector<uint32_t> replies;
    bool closed = false;

    // Every write is queued before any of them runs.
    fixture.HoldWorker();
    const int before = fixture.Publications;
    for (int i = 0; i < writers; ++i) {
        sockets.push_back(std::make_unique<NNet::TSocket>(*fixture.Address, fixture.Loop.Poller()));
        PipelineWrites(*sockets.back(), {static_cast<uint32_t>(i + 1)}, replies, closed);
    }
    fixture.RunFor(200ms);
    fixture.Release.set_value();
    fixture.RunUntil([&] { return replies.size() == writers; });
    const int used = fixture.Publications - before;

    ASSERT_TRUE(fixture.Stop());
    ASSERT_EQ(replies.size(), writers);
    ASSERT_TRUE(used >= 1 && used <= 2);
}

// One connection's writes share publications too, including more of them than a
// connection may have queued at once, and replies keep the request order.
TEST(ReadWrite, server_groups_pipelined_writes_from_one_connection) {
    using namespace std::chrono_literals;
    TGroupCommitServer fixture;
    constexpr uint32_t writes = 200;
    NNet::TSocket socket(*fixture.Address, fixture.Loop.Poller());
    std::vector<uint32_t> replies;
    bool closed = false;

    fixture.HoldWorker();
    const int before = fixture.Publications;
    PipelineWrites(socket, Cookies(writes), replies, closed);
    fixture.RunFor(200ms);
    fixture.Release.set_value();
    fixture.RunUntil([&] { return replies.size() == writes || closed; });
    const int used = fixture.Publications - before;

    ASSERT_TRUE(fixture.Stop());
    ASSERT_FALSE(closed);
    ASSERT_TRUE(replies == Cookies(writes));
    ASSERT_TRUE(used >= 1 && used <= 20);
}

// An application write that throws is left unapplied and retried on later
// ticks. The failure is not the connection's: it stays open and every write
// on it is answered.
TEST(ReadWrite, server_retries_a_failed_application_write) {
    // With group commit the write is applied after a flush; without it, while
    // its connection's request is handled.
    for (const bool groupCommit : {true, false}) {
        TGroupCommitServer fixture(groupCommit);
        NNet::TSocket socket(*fixture.Address, fixture.Loop.Poller());
        std::vector<uint32_t> replies;
        bool closed = false;

        TGroupCommitServer::TRsm::WriteFailures = 3;
        PipelineWrites(socket, {1, 2}, replies, closed);
        fixture.RunUntil([&] { return replies.size() == 2 || closed; });
        const int remaining = TGroupCommitServer::TRsm::WriteFailures;
        TGroupCommitServer::TRsm::WriteFailures = 0;

        ASSERT_TRUE(fixture.Stop());
        ASSERT_FALSE(closed);
        ASSERT_TRUE(replies == (std::vector<uint32_t>{1, 2}));
        ASSERT_EQ(remaining, 0);
    }
}

// Requests already queued behind one which fails must not run.
TEST(ReadWrite, server_stops_a_connection_at_its_first_failed_request) {
    using namespace std::chrono_literals;
    TGroupCommitServer fixture;
    NNet::TSocket socket(*fixture.Address, fixture.Loop.Poller());
    std::vector<uint32_t> replies;
    bool closed = false;

    const auto before = fixture.State->LastLogIndex;
    fixture.HoldWorker();
    PipelineWrites(socket, {1, TGroupCommitServer::RejectedCookie, 3, 4}, replies, closed);
    fixture.RunFor(200ms);
    fixture.Release.set_value();
    const bool sawClose = fixture.RunUntil([&] { return closed; });

    // Other connections are unaffected.
    NNet::TSocket other(*fixture.Address, fixture.Loop.Poller());
    std::vector<uint32_t> otherReplies;
    bool otherClosed = false;
    PipelineWrites(other, {7}, otherReplies, otherClosed);
    fixture.RunUntil([&] { return !otherReplies.empty() || otherClosed; });

    ASSERT_TRUE(fixture.Stop());
    ASSERT_TRUE(sawClose);
    ASSERT_TRUE(otherReplies == std::vector<uint32_t>{7});
    ASSERT_EQ(fixture.State->LastLogIndex, before + 2);
}

// Stopping with a full connection window must still drain every task.
TEST(ReadWrite, server_stops_with_pipelined_requests_queued) {
    using namespace std::chrono_literals;
    TGroupCommitServer fixture;
    NNet::TSocket socket(*fixture.Address, fixture.Loop.Poller());
    std::vector<uint32_t> replies;
    bool closed = false;

    fixture.HoldWorker();
    PipelineWrites(socket, Cookies(200), replies, closed);
    fixture.RunFor(200ms);
    bool stopped = false;
    StopServerAndMark(*fixture.Server, stopped);
    fixture.RunFor(50ms);
    const bool waitedForWorker = !stopped;
    fixture.Release.set_value();

    ASSERT_TRUE(fixture.RunUntil([&] { return stopped; }));
    ASSERT_TRUE(waitedForWorker);
}
#endif

TEST(ReadWrite, serialized_raft_task_keeps_poller_timers_running) {
    using namespace std::chrono_literals;
    struct TGate {
        std::mutex Mutex;
        std::condition_variable Condition;
        bool Entered = false;
        bool Released = false;
        bool ReceivedRaft = false;
    };

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    auto gate = std::make_shared<TGate>();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRaftServer<NNet::TSocket> server(
        loop.Poller(), std::move(listener), raft, std::make_shared<TDummyRsm>(), TNodeDict{}, timeSource);
    server.Serve();

    bool taskCompleted = false;
    auto taskBody = [&]() -> NNet::TVoidTask {
        co_await server.RunSerializedRaftTask([&](TRaft& serializedRaft) {
            std::unique_lock lock(gate->Mutex);
            gate->ReceivedRaft = &serializedRaft == raft.get();
            gate->Entered = true;
            gate->Condition.notify_all();
            gate->Condition.wait(lock, [&] { return gate->Released; });
        });
        taskCompleted = true;
    };
    auto task = taskBody();
    (void)task;

    const auto gateEntered = [&] {
        std::lock_guard lock(gate->Mutex);
        return gate->Entered;
    };
    const auto deadline = NNet::TClock::now() + 3s;
    while (!gateEntered() && NNet::TClock::now() < deadline) loop.Step();

    bool timerFired = false;
    if (gateEntered()) {
        auto timerBody = [&]() -> NNet::TVoidTask {
            co_await loop.Poller().Sleep(10ms);
            timerFired = true;
        };
        auto timer = timerBody();
        (void)timer;
        const auto timerDeadline = NNet::TClock::now() + 1s;
        while (!timerFired && NNet::TClock::now() < timerDeadline) loop.Step();
    }
    const bool callbackStillBlocked = [&] {
        std::lock_guard lock(gate->Mutex);
        return gate->Entered && !gate->Released;
    }();
    {
        std::lock_guard lock(gate->Mutex);
        gate->Released = true;
    }
    gate->Condition.notify_all();

    const auto taskDeadline = NNet::TClock::now() + 3s;
    while (!taskCompleted && NNet::TClock::now() < taskDeadline) loop.Step();
    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(taskCompleted);
    ASSERT_TRUE(gate->ReceivedRaft);
    ASSERT_TRUE(timerFired);
    ASSERT_TRUE(callbackStillBlocked);
}

TEST(ReadWrite, server_binds_peer_rpc_source_to_authenticated_identity) {
    using namespace std::chrono_literals;
    using TTlsSocket = NNet::TRetirableSslSocket<NNet::TSocket>;
    struct TRecordingPeer final : INode {
        std::atomic<uint32_t> PreVoteResponses{0};

        void Send(TMessageHolder<TMessage> message) override {
            if (message && message->Type == uint32_t(EMessageType::PRE_VOTE_RESPONSE))
                PreVoteResponses.fetch_add(1, std::memory_order_relaxed);
        }

        void Drain() override { }
    };

    const auto tempDir = std::filesystem::temp_directory_path() /
        ("miniraft-peer-mtls-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(tempDir));
    struct TDirectoryCleanup {
        std::filesystem::path Path;
        ~TDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } cleanup{tempDir};
    const auto certPath = tempDir / "identity.pem";
    const auto keyPath = tempDir / "identity.key";
    {
        std::ofstream cert(certPath, std::ios::binary);
        std::ofstream key(keyPath, std::ios::binary);
        ASSERT_TRUE(cert.good() && key.good());
        cert << testMutualAuthCert;
        key << testMutualAuthKey;
        ASSERT_TRUE(cert.good() && key.good());
    }
    const auto certFile = certPath.string();
    const auto keyFile = keyPath.string();
    auto clientContext = std::make_shared<NNet::TSslContext>(
        NNet::TSslContext::MutualTlsClient(certFile.c_str(), certFile.c_str(), keyFile.c_str()));
    auto serverContext = std::make_shared<NNet::TSslContext>(
        NNet::TSslContext::MutualTlsServer(certFile.c_str(), keyFile.c_str(), certFile.c_str()));

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    auto peerTwo = std::make_shared<TRecordingPeer>();
    auto peerThree = std::make_shared<TRecordingPeer>();
    TNodeDict peers{{2, peerTwo}, {3, peerThree}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);

    NNet::TSocket rawListener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    rawListener.Bind();
    rawListener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(rawListener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);

    std::atomic<uint32_t> identityResolutions{0};
    auto resolver = [&](const TTlsSocket& socket) -> std::optional<uint32_t> {
        identityResolutions.fetch_add(1, std::memory_order_relaxed);
        auto certificate = socket.GetPeerCertificate();
        if (!certificate) return std::nullopt;
        // Only node 2's certificate names a node here.
        const auto id = NPeerIdentity::ResolveNodeIdFromCertificate(
            certificate.get(), NPeerIdentity::TPolicy{NPeerIdentity::ESource::CommonName, {}});
        if (id != 2u) return std::nullopt;
        return uint32_t{2};
    };
    TRaftServer<TTlsSocket> server(loop.Poller(), TTlsSocket(std::move(rawListener), *serverContext), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource,
        TRequestProcessor::TAdmissionLimits{}, TOutboundQueueLimits{},
        TInboundMessageBudgetLimits{}, resolver);
    server.Serve();

    const auto makePreVote = [](uint32_t claimedSource) {
        auto request = NewHoldedMessage(
            TMessageEx{.Src = claimedSource, .Dst = 1, .Term = 0, .Seqno = 1},
            TPreVoteRequest{});
        request->ProspectiveTerm = 1;
        request->LastLogIndex = 0;
        request->LastLogTerm = 0;
        request->CandidateId = claimedSource;
        request->Padding = 0;
        return request;
    };
    const auto sendRequest = [](TTlsSocket& socket,
            TMessageHolder<TMessage> request) -> NNet::TFuture<void> {
        co_await socket.Connect(NNet::TClock::now() + 3s);
        co_await TMessageWriter(socket).Write(std::move(request));
    };
    const auto drive = [&](const auto& task, std::chrono::milliseconds timeout = 3s) {
        const auto deadline = NNet::TClock::now() + timeout;
        while (!task.done() && NNet::TClock::now() < deadline) loop.Step();
        ASSERT_TRUE(task.done());
    };

    // The connection is authenticated as peer 2, so a valid RPC claiming peer
    // 3 must be rejected before Raft routes it to peer 3's response endpoint.
    TTlsSocket spoofed(NNet::TSocket(address, loop.Poller()), *clientContext);
    auto spoofedSend = sendRequest(spoofed, makePreVote(3));
    drive(spoofedSend);
    spoofedSend.await_resume();
    const auto spoofedDeadline = NNet::TClock::now() + 2s;
    while (identityResolutions.load(std::memory_order_relaxed) < 1 &&
            NNet::TClock::now() < spoofedDeadline)
        loop.Step();
    ASSERT_TRUE(identityResolutions.load(std::memory_order_relaxed) == 1);
    const auto spoofedResponseDeadline = NNet::TClock::now() + 2s;
    while (peerThree->PreVoteResponses.load(std::memory_order_relaxed) == 0 &&
            NNet::TClock::now() < spoofedResponseDeadline)
        loop.Step();
    const bool spoofedRequestWasRejected =
        peerThree->PreVoteResponses.load(std::memory_order_relaxed) == 0;
    spoofed.Close();
    ASSERT_TRUE(spoofedRequestWasRejected);

    // The certificate maps to node 2, so a matching claimed source reaches Raft.
    TTlsSocket authenticated(NNet::TSocket(address, loop.Poller()), *clientContext);
    auto authenticatedSend = sendRequest(authenticated, makePreVote(2));
    drive(authenticatedSend);
    authenticatedSend.await_resume();
    const auto responseDeadline = NNet::TClock::now() + 2s;
    while (!peerTwo->PreVoteResponses.load(std::memory_order_relaxed) &&
            NNet::TClock::now() < responseDeadline)
        loop.Step();
    const auto matchingRequestReachedRaft =
        peerTwo->PreVoteResponses.load(std::memory_order_relaxed) == 1;
    const auto resolverSawBothConnections =
        identityResolutions.load(std::memory_order_relaxed) == 2;

    authenticated.Close();

    // A trusted but misrouted server certificate must not satisfy the
    // configured peer-3 endpoint. The server at this address presents peer 2's
    // certificate; the outbound TNode must reject it before sending its
    // capability probe or marking the connection usable.
    NNet::TSocket outboundListener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    outboundListener.Bind();
    outboundListener.Listen();
    std::atomic<uint32_t> outboundIdentityResolutions{0};
    const auto makeOutboundPeer = [&](const std::string& name) {
        return std::make_shared<TNode<TTlsSocket>>(
            [&](const NNet::TAddress& peerAddress) {
                return TTlsSocket(NNet::TSocket(peerAddress, loop.Poller()), *clientContext);
            },
            name, address, timeSource);
    };
    auto mismatchedEndpoint = makeOutboundPeer("expected-peer-3");
    auto dynamicEndpoint = makeOutboundPeer("expected-peer-5");
    TNodeDict outboundPeers{{3, mismatchedEndpoint}};
    auto outboundRaft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, outboundPeers);
    auto outboundResolver = [&](const TTlsSocket& socket) -> std::optional<uint32_t> {
        outboundIdentityResolutions.fetch_add(1, std::memory_order_relaxed);
        auto certificate = socket.GetPeerCertificate();
        if (!certificate) return std::nullopt;
        // Only node 2's certificate names a node here.
        const auto id = NPeerIdentity::ResolveNodeIdFromCertificate(
            certificate.get(), NPeerIdentity::TPolicy{NPeerIdentity::ESource::CommonName, {}});
        if (id != 2u) return std::nullopt;
        return uint32_t{2};
    };
    TRaftServer<TTlsSocket> outboundServer(loop.Poller(),
        TTlsSocket(std::move(outboundListener), *serverContext), outboundRaft,
        std::make_shared<TDummyRsm>(), outboundPeers, timeSource,
        TRequestProcessor::TAdmissionLimits{}, TOutboundQueueLimits{},
        TInboundMessageBudgetLimits{}, outboundResolver);
    outboundServer.Serve();
    // Runtime peer registration must receive the same target-ID check as peers
    // present when the server was constructed.
    outboundServer.RegisterPeerTarget(5, dynamicEndpoint);
    const auto outboundIdentityDeadline = NNet::TClock::now() + 3s;
    while (outboundIdentityResolutions.load(std::memory_order_relaxed) < 2 &&
            NNet::TClock::now() < outboundIdentityDeadline)
        loop.Step();
    const bool wrongEndpointIdentitiesRejected =
        outboundIdentityResolutions.load(std::memory_order_relaxed) >= 2 &&
        !mismatchedEndpoint->IsConnected() &&
        !mismatchedEndpoint->IsCapabilityNegotiating() &&
        !dynamicEndpoint->IsConnected() &&
        !dynamicEndpoint->IsCapabilityNegotiating();

    // A connected replacement endpoint must be checked before replacing the
    // registered target or retiring its response reader. This candidate is
    // trusted by the same CA but presents peer 2's identity instead of peer 5.
    auto mismatchedReplacement = makeOutboundPeer("replacement-peer-5");
    mismatchedReplacement->Drain();
    const auto replacementConnectDeadline = NNet::TClock::now() + 3s;
    while (!mismatchedReplacement->IsConnected() &&
            NNet::TClock::now() < replacementConnectDeadline)
        loop.Step();
    bool mismatchReplacementRejected = false;
    auto resolutionsBeforeReplacement = outboundIdentityResolutions.load(std::memory_order_relaxed);
    if (mismatchedReplacement->IsConnected()) {
        resolutionsBeforeReplacement = outboundIdentityResolutions.load(std::memory_order_relaxed);
        try {
            outboundServer.ReplacePeerTarget(5, mismatchedReplacement);
        } catch (const std::invalid_argument&) {
            mismatchReplacementRejected = true;
        }
    }
    const bool wrongReplacementIdentityRejected = mismatchedReplacement->IsConnected() &&
        mismatchReplacementRejected && !dynamicEndpoint->IsRetired() &&
        outboundIdentityResolutions.load(std::memory_order_relaxed) ==
            resolutionsBeforeReplacement + 1;
    mismatchedReplacement->Retire();
    mismatchedReplacement->Drain();
    const auto replacementRetireDeadline = NNet::TClock::now() + 3s;
    while (!mismatchedReplacement->RetirementComplete() &&
            NNet::TClock::now() < replacementRetireDeadline) {
        loop.Step();
        mismatchedReplacement->Drain();
    }
    const bool replacementRetired = mismatchedReplacement->RetirementComplete();

    bool outboundStopped = false;
    StopServerAndMark(outboundServer, outboundStopped);
    const auto outboundStopDeadline = NNet::TClock::now() + 3s;
    while (!outboundStopped && NNet::TClock::now() < outboundStopDeadline) loop.Step();
    ASSERT_TRUE(outboundStopped);
    ASSERT_TRUE(wrongReplacementIdentityRejected);
    ASSERT_TRUE(replacementRetired);

    // A TLS client without a certificate must be disconnected before any Raft
    // response is produced. TLS 1.3 may let the client finish its side of the
    // handshake before the server processes the missing-certificate alert, so
    // observe the server's close instead of assuming Connect itself fails.
    auto unauthenticatedContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::Client());
    TTlsSocket unauthenticated(NNet::TSocket(address, loop.Poller()), *unauthenticatedContext);
    bool missingCertificateRejected = false;
    const auto unauthenticatedExchange = [&](TTlsSocket& socket, bool& rejected) -> NNet::TFuture<void> {
        try {
            co_await socket.Connect(NNet::TClock::now() + 3s);
            co_await TMessageWriter(socket).Write(makePreVote(2));
            char response = 0;
            const auto read = co_await socket.ReadSome(&response, sizeof(response));
            rejected = read == 0;
        } catch (const std::exception&) {
            rejected = true;
        }
    };
    auto unauthenticatedExchangeTask = unauthenticatedExchange(
        unauthenticated, missingCertificateRejected);
    drive(unauthenticatedExchangeTask);
    unauthenticatedExchangeTask.await_resume();

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(matchingRequestReachedRaft);
    ASSERT_TRUE(resolverSawBothConnections);
    ASSERT_TRUE(wrongEndpointIdentitiesRejected);
    ASSERT_TRUE(missingCertificateRejected);
    ASSERT_TRUE(identityResolutions.load(std::memory_order_relaxed) == 2);
}

// Forwarding is a peer protocol: with a resolver, only a connection that
// authenticated as a configured peer may use it.
TEST(ReadWrite, server_accepts_forwarded_requests_only_from_configured_peers) {
    using namespace std::chrono_literals;
    using TTlsSocket = NNet::TRetirableSslSocket<NNet::TSocket>;

    const auto tempDir = std::filesystem::temp_directory_path() /
        ("miniraft-forwarded-mtls-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(tempDir));
    struct TDirectoryCleanup {
        std::filesystem::path Path;
        ~TDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } cleanup{tempDir};
    const auto certFile = (tempDir / "identity.pem").string();
    const auto keyFile = (tempDir / "identity.key").string();
    {
        std::ofstream cert(certFile, std::ios::binary);
        std::ofstream key(keyFile, std::ios::binary);
        ASSERT_TRUE(cert.good() && key.good());
        cert << testMutualAuthCert;
        key << testMutualAuthKey;
        ASSERT_TRUE(cert.good() && key.good());
    }
    auto clientContext = std::make_shared<NNet::TSslContext>(
        NNet::TSslContext::MutualTlsClient(certFile.c_str(), certFile.c_str(), keyFile.c_str()));
    auto serverContext = std::make_shared<NNet::TSslContext>(
        NNet::TSslContext::MutualTlsServer(certFile.c_str(), keyFile.c_str(), certFile.c_str()));

    // The test certificate's Common Name is "2". `configuredPeer` is the one
    // peer the server knows; `resolvesTo` is what its resolver makes of the
    // connection. Returns whether the server answered a forwarded read.
    const auto forwardedAnswered = [&](uint32_t configuredPeer, std::optional<uint32_t> resolvesTo) {
        NNet::TLoop<NNet::TPoll> loop;
        loop.Poller().SetMaxDuration(1ms);
        auto timeSource = std::make_shared<TTimeSource>();
        NNet::TSocket rawListener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        rawListener.Bind();
        rawListener.Listen();
        sockaddr_in bound{};
        socklen_t boundSize = sizeof(bound);
        EXPECT_EQ(::getsockname(rawListener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
        const NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);

        // A real node, so that the server counts it as a configured peer. It
        // points at a port nobody listens on and never connects.
        auto peer = std::make_shared<TNode<TTlsSocket>>(
            [&](const NNet::TAddress& peerAddress) {
                return TTlsSocket(NNet::TSocket(peerAddress, loop.Poller()), *clientContext);
            },
            "configured-peer", NNet::TAddress{"127.0.0.1", 1}, timeSource);
        TNodeDict peers{{configuredPeer, peer}};
        auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
        auto resolver = [resolvesTo](const TTlsSocket&) { return resolvesTo; };
        TRaftServer<TTlsSocket> server(loop.Poller(), TTlsSocket(std::move(rawListener), *serverContext),
            raft, std::make_shared<TDummyRsm>(), peers, timeSource,
            TRequestProcessor::TAdmissionLimits{}, TOutboundQueueLimits{},
            TInboundMessageBudgetLimits{}, resolver);
        server.Serve();

        TTlsSocket client(NNet::TSocket(address, loop.Poller()), *clientContext);
        bool answered = false;
        auto exchange = [&]() -> NNet::TFuture<void> {
            try {
                co_await client.Connect(NNet::TClock::now() + 3s);
                auto request = NewHoldedMessage<TForwardedCommandRequest>(
                    sizeof(TForwardedCommandRequest) + sizeof(int64_t));  // The dummy RSM reads an int64.
                request->ForwardCookie = (uint64_t{1} << 32) + 1;
                request->Flags = TCommandRequest::EForwarded | TCommandRequest::EStale;
                request->ClientCookie = 1;
                co_await TMessageWriter(client).Write(std::move(request));
                auto reply = co_await TMessageReader(client).Read();
                answered = reply && reply->Type == uint32_t(EMessageType::FORWARDED_COMMAND_RESPONSE);
            } catch (const std::exception&) {
                answered = false;
            }
        };
        auto task = exchange();
        const auto deadline = NNet::TClock::now() + 3s;
        while (!task.done() && NNet::TClock::now() < deadline) loop.Step();
        const bool finished = task.done();
        client.Close();
        bool stopped = false;
        StopServerAndMark(server, stopped);
        const auto stopDeadline = NNet::TClock::now() + 3s;
        while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
        EXPECT_TRUE(stopped);
        return finished && answered;
    };

    // Authenticated as peer 2, and 2 is configured: the server answers.
    ASSERT_TRUE(forwardedAnswered(2, 2u));
    // Authenticated as peer 2, but only peer 3 is configured.
    ASSERT_FALSE(forwardedAnswered(3, 2u));
    // The resolver does not recognize the connection at all.
    ASSERT_FALSE(forwardedAnswered(2, std::nullopt));
}
#endif

TEST(ReadWrite, required_peer_authentication_needs_a_resolver) {
    NNet::TLoop<NNet::TPoll> loop;
    auto timeSource = std::make_shared<TTimeSource>();
    const auto make = [&](EPeerAuthMode mode, bool withResolver) {
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        listener.Bind();
        listener.Listen();
        auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
        TRaftServer<NNet::TSocket>::TPeerIdentityResolver resolver;
        if (withResolver) resolver = [](const NNet::TSocket&) { return std::optional<uint32_t>{2}; };
        TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(listener), raft,
            std::make_shared<TDummyRsm>(), TNodeDict{}, timeSource, {}, {}, {}, resolver, {}, {}, {}, mode);
    };
    const auto refused = [&](EPeerAuthMode mode, bool withResolver) {
        try { make(mode, withResolver); } catch (const std::invalid_argument&) { return true; }
        return false;
    };
    ASSERT_TRUE(refused(EPeerAuthMode::Required, false));
    ASSERT_FALSE(refused(EPeerAuthMode::Required, true));
    // Disabled is the legacy behavior, with or without a resolver.
    ASSERT_FALSE(refused(EPeerAuthMode::Disabled, false));
    ASSERT_FALSE(refused(EPeerAuthMode::Disabled, true));
}

// The client listener serves client requests only. Each kind of message is sent
// to the main listener (where a resolver names the sender as configured peer 2)
// and to the client listener; the reply type, or 0 when the server closed the
// connection, shows what each one does.
#ifdef __linux__
TEST(ReadWrite, client_listener_refuses_peer_messages) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    const auto listen = [&] {
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        listener.Bind();
        listener.Listen();
        sockaddr_in bound{};
        socklen_t boundSize = sizeof(bound);
        EXPECT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
        return std::make_pair(std::move(listener), NNet::TAddress(reinterpret_cast<sockaddr*>(&bound), boundSize));
    };
    auto [mainListener, mainAddress] = listen();
    auto [clientListener, clientAddress] = listen();
    // A real node as peer 2, so the server counts it as a configured peer.
    auto peer = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& peerAddress) { return NNet::TSocket(peerAddress, loop.Poller()); },
        "configured-peer", NNet::TAddress{"127.0.0.1", 1}, timeSource);
    TNodeDict peers{{2, peer}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(mainListener), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource, TRequestProcessor::TAdmissionLimits{},
        TOutboundQueueLimits{}, TInboundMessageBudgetLimits{},
        [](const NNet::TSocket&) { return std::optional<uint32_t>{2}; });
    server.SetClientListener(std::move(clientListener));
    server.Serve();

    const auto replyType = [&](const NNet::TAddress& address, auto makeMessage) {
        NNet::TSocket client(address, loop.Poller());
        uint32_t type = 0;
        auto exchange = [&]() -> NNet::TFuture<void> {
            try {
                co_await client.Connect(NNet::TClock::now() + 3s);
                co_await TMessageWriter(client).Write(makeMessage());
                auto reply = co_await TMessageReader(client).Read();
                type = reply ? reply->Type : 0;
            } catch (const std::exception&) {
                type = 0;
            }
        };
        auto task = exchange();
        const auto deadline = NNet::TClock::now() + 3s;
        while (!task.done() && NNet::TClock::now() < deadline) loop.Step();
        const bool finished = task.done();
        client.Close();
        return finished ? type : 0u;
    };
    const auto command = [] {
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        request->Flags = TCommandRequest::EStale;
        request->Cookie = 1;
        return request;
    };
    const auto forwarded = [] {
        auto request = NewHoldedMessage<TForwardedCommandRequest>(
            sizeof(TForwardedCommandRequest) + sizeof(int64_t));
        request->ForwardCookie = (uint64_t{1} << 32) + 1;
        request->Flags = TCommandRequest::EForwarded | TCommandRequest::EStale;
        request->ClientCookie = 1;
        return request;
    };
    const auto probe = [] {
        auto request = NewHoldedMessage<TPeerCapabilitiesRequest>();
        request->ConnectionId = 1;
        return request;
    };
    const auto preVote = [] {
        auto request = NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = 0, .Seqno = 1}, TPreVoteRequest{});
        request->ProspectiveTerm = 1;
        request->LastLogIndex = 0;
        request->LastLogTerm = 0;
        request->CandidateId = 2;
        request->Padding = 0;
        return request;
    };
    const auto response = [](EMessageType type) { return uint32_t(type); };

    // Client requests are answered on both listeners.
    ASSERT_EQ(replyType(mainAddress, command), response(EMessageType::COMMAND_RESPONSE));
    ASSERT_EQ(replyType(clientAddress, command), response(EMessageType::COMMAND_RESPONSE));
    // Peer messages are answered on the main listener and close the client one.
    ASSERT_EQ(replyType(mainAddress, forwarded), response(EMessageType::FORWARDED_COMMAND_RESPONSE));
    ASSERT_EQ(replyType(clientAddress, forwarded), 0);
    ASSERT_EQ(replyType(mainAddress, probe), response(EMessageType::PEER_CAPABILITIES_RESPONSE));
    ASSERT_EQ(replyType(clientAddress, probe), 0);
    // A Raft message is answered to the peer's own endpoint, never on the inbound
    // connection, so only the closed client connection can be seen here.
    ASSERT_EQ(replyType(clientAddress, preVote), 0);

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
}
#endif

#ifdef __linux__
namespace {

std::pair<NNet::TSocket, NNet::TAddress> ListenOnLoopback(NNet::TLoop<NNet::TPoll>& loop) {
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    EXPECT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    return {std::move(listener), NNet::TAddress(reinterpret_cast<sockaddr*>(&bound), boundSize)};
}

template<typename TCondition>
bool StepUntil(NNet::TLoop<NNet::TPoll>& loop, TCondition condition,
        std::chrono::milliseconds limit = std::chrono::milliseconds(3000)) {
    const auto deadline = NNet::TClock::now() + limit;
    while (!condition() && NNet::TClock::now() < deadline) loop.Step();
    return condition();
}

void StopServer(NNet::TLoop<NNet::TPoll>& loop, TRaftServer<NNet::TSocket>& server) {
    bool stopped = false;
    StopServerAndMark(server, stopped);
    ASSERT_TRUE(StepUntil(loop, [&] { return stopped; }));
}

} // namespace

// A forwarded request is answered only by the connection it was forwarded on.
// The same response types arriving on an inbound connection, even one that
// authenticates as the leader, are ignored: no other connection can answer a
// client's forwarded request.
TEST(ReadWrite, server_ignores_forwarded_responses_on_inbound_connections) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    auto [mainListener, mainAddress] = ListenOnLoopback(loop);
    auto [leaderListener, leaderAddress] = ListenOnLoopback(loop);
    auto leader = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& peerAddress) { return NNet::TSocket(peerAddress, loop.Poller()); },
        "leader", leaderAddress, timeSource);
    TNodeDict peers{{2, leader}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    // Node 1 follows leader 2 in term 1, so it forwards writes there.
    raft->Process(timeSource->Now(), NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 1}, TAppendEntriesRequest{.LeaderId = 2}));
    ASSERT_EQ(raft->GetLeaderId(), 2u);
    // Every inbound connection authenticates as peer 2, the leader.
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(mainListener), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource, TRequestProcessor::TAdmissionLimits{},
        TOutboundQueueLimits{}, TInboundMessageBudgetLimits{},
        [](const NNet::TSocket&) { return std::optional<uint32_t>{2}; });
    server.Serve();

    // The fake leader answers the capability probe as an old peer (plain
    // forwarding), records the forwarded write, and answers it when told.
    std::optional<uint32_t> forwardedCookie;
    bool answer = false;
    auto fakeLeader = [&]() -> NNet::TVoidSuspendedTask {
        auto connection = co_await leaderListener.Accept();
        while (true) {
            auto message = co_await TMessageReader(connection).Read();
            if (auto probe = message.template Maybe<TPeerCapabilitiesRequest>()) {
                auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
                response->Version = 0;
                response->ConnectionId = probe.Cast()->ConnectionId;
                co_await TMessageWriter(connection).Write(std::move(response));
            } else if (auto command = message.template Maybe<TCommandRequest>()) {
                if (!(command.Cast()->Flags & TCommandRequest::EForwarded)) continue;
                forwardedCookie = command.Cast()->Cookie;
                while (!answer) co_await loop.Poller().Sleep(1ms);
                co_await TMessageWriter(connection).Write(NewHoldedMessage(
                    TCommandResponse{.Index = 7, .Cookie = *forwardedCookie}));
            }
        }
    };
    auto leaderTask = fakeLeader();

    NNet::TSocket client(mainAddress, loop.Poller());
    TMessageHolder<TCommandResponse> reply;
    auto writeAndWait = [&]() -> NNet::TVoidSuspendedTask {
        co_await client.Connect(NNet::TClock::now() + 3s);
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        request->Flags = TCommandRequest::EWrite;
        request->Cookie = 77;
        co_await TMessageWriter(client).Write(std::move(request));
        reply = (co_await TMessageReader(client).Read()).template Cast<TCommandResponse>();
    };
    auto clientTask = writeAndWait();
    ASSERT_TRUE(StepUntil(loop, [&] { return forwardedCookie.has_value(); }));

    // Every response type that could carry the answer, sent on an inbound
    // connection with the forwarded request's cookie.
    auto forge = [&](TMessageHolder<TMessage> message) {
        NNet::TSocket forger(mainAddress, loop.Poller());
        bool sent = false;
        auto send = [&]() -> NNet::TVoidSuspendedTask {
            co_await forger.Connect(NNet::TClock::now() + 3s);
            co_await TMessageWriter(forger).Write(std::move(message));
            sent = true;
        };
        auto task = send();
        EXPECT_TRUE(StepUntil(loop, [&] { return sent; }));
        // Long enough for the server to read and dispatch it.
        StepUntil(loop, [] { return false; }, 200ms);
        task.destroy();
        forger.Close();
    };
    forge(NewHoldedMessage(TCommandResponse{.Index = 99, .Cookie = *forwardedCookie}));
    auto session = NewHoldedMessage<TSessionForwardedCommandResponse>();
    session->SessionId = 1;
    session->ForwardCookie = *forwardedCookie;
    session->Index = 99;
    forge(session);
    auto extended = NewHoldedMessage<TForwardedCommandResponse>();
    extended->ForwardCookie = (uint64_t{1} << 32) + *forwardedCookie;
    extended->Index = 99;
    forge(extended);
    ASSERT_FALSE(reply);

    // The leader's own answer on the forwarding connection reaches the client.
    answer = true;
    ASSERT_TRUE(StepUntil(loop, [&] { return bool(reply); }));
    ASSERT_EQ(reply->Cookie, 77u);
    ASSERT_EQ(reply->Index, 7u);
    ASSERT_EQ(reply->ErrorCode, TCommandResponse::Success);

    clientTask.destroy();
    leaderTask.destroy();
    client.Close();
    StopServer(loop, server);
}

// A capability probe must come from an authenticated peer and be well formed;
// either failure closes the connection. Client requests are still answered.
TEST(ReadWrite, server_refuses_unauthenticated_or_malformed_capability_probes) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    auto [mainListener, mainAddress] = ListenOnLoopback(loop);
    auto peer = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& peerAddress) { return NNet::TSocket(peerAddress, loop.Poller()); },
        "configured-peer", NNet::TAddress{"127.0.0.1", 1}, timeSource);
    TNodeDict peers{{2, peer}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    // The next connection authenticates as peer 2 only when set.
    bool authenticate = false;
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(mainListener), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource, TRequestProcessor::TAdmissionLimits{},
        TOutboundQueueLimits{}, TInboundMessageBudgetLimits{},
        [&](const NNet::TSocket&) { return authenticate ? std::optional<uint32_t>{2} : std::nullopt; });
    server.Serve();

    const auto replyType = [&](TMessageHolder<TMessage> message) {
        NNet::TSocket client(mainAddress, loop.Poller());
        uint32_t type = 0;
        bool finished = false;
        auto exchange = [&]() -> NNet::TVoidSuspendedTask {
            try {
                co_await client.Connect(NNet::TClock::now() + 3s);
                co_await TMessageWriter(client).Write(std::move(message));
                auto reply = co_await TMessageReader(client).Read();
                type = reply ? reply->Type : 0;
            } catch (const std::exception&) {
                type = 0;
            }
            finished = true;
        };
        auto task = exchange();
        const bool done = StepUntil(loop, [&] { return finished; });
        task.destroy();
        client.Close();
        return done ? type : 0u;
    };
    const auto probe = [](uint64_t connectionId, uint32_t minVersion, uint32_t maxVersion) {
        auto request = NewHoldedMessage<TPeerCapabilitiesRequest>();
        request->ConnectionId = connectionId;
        request->MinVersion = minVersion;
        request->MaxVersion = maxVersion;
        return request;
    };
    const auto command = [] {
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        request->Flags = TCommandRequest::EStale;
        request->Cookie = 1;
        return request;
    };
    constexpr auto Version = TPeerCapabilitiesRequest::CurrentVersion;
    constexpr auto Capabilities = uint32_t(EMessageType::PEER_CAPABILITIES_RESPONSE);

    // Unauthenticated: the probe closes the connection; a client request is answered.
    ASSERT_EQ(replyType(probe(1, Version, Version)), 0u);
    ASSERT_EQ(replyType(command()), uint32_t(EMessageType::COMMAND_RESPONSE));
    // Authenticated: a well-formed probe is answered, a malformed one closes.
    authenticate = true;
    ASSERT_EQ(replyType(probe(1, Version, Version)), Capabilities);
    ASSERT_EQ(replyType(probe(0, Version, Version)), 0u);
    ASSERT_EQ(replyType(probe(1, 0, Version)), 0u);
    ASSERT_EQ(replyType(probe(1, Version + 1, Version)), 0u);

    StopServer(loop, server);
}

// An invalid capability response (here, for another connection) ends the
// outbound connection. The server reconnects without a probe, in legacy
// fallback, so the peer gets no forwarding features until a later probe.
TEST(ReadWrite, invalid_capability_response_reconnects_in_legacy_fallback) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    auto [mainListener, mainAddress] = ListenOnLoopback(loop);
    auto [peerListener, peerAddress] = ListenOnLoopback(loop);
    auto peer = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& address) { return NNet::TSocket(address, loop.Poller()); },
        "peer", peerAddress, timeSource);
    TNodeDict peers{{2, peer}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(mainListener), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource);
    server.Serve();

    // Each probe is answered for another connection; the fake peer records
    // the probes and each connection the server closes.
    std::vector<uint64_t> probes;
    int closed = 0;
    std::vector<NNet::TVoidSuspendedTask> connections;
    auto serve = [&](NNet::TSocket socket) -> NNet::TVoidSuspendedTask {
        try {
            while (true) {
                auto message = co_await TMessageReader(socket).Read();
                if (auto probe = message.template Maybe<TPeerCapabilitiesRequest>()) {
                    probes.push_back(probe.Cast()->ConnectionId);
                    auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
                    response->ConnectionId = probe.Cast()->ConnectionId + 100;
                    co_await TMessageWriter(socket).Write(std::move(response));
                }
            }
        } catch (const std::exception&) {
            ++closed;
        }
    };
    auto accept = [&]() -> NNet::TVoidSuspendedTask {
        while (true) connections.push_back(serve(co_await peerListener.Accept()));
    };
    auto acceptTask = accept();

    ASSERT_TRUE(StepUntil(loop, [&] { return closed >= 1 && connections.size() >= 2; }));
    // The new connection carries no probe, and the peer has no features.
    StepUntil(loop, [] { return false; }, 300ms);
    ASSERT_EQ(probes.size(), 1u);
    ASSERT_TRUE(peer->IsConnected());
    ASSERT_FALSE(peer->IsCapabilityNegotiating());
    ASSERT_FALSE(peer->SupportsExtendedForwarding());
    ASSERT_FALSE(peer->SupportsSessionizedForwarding());

    acceptTask.destroy();
    for (auto& connection : connections) connection.destroy();
    StopServer(loop, server);
}
#endif

// With peers-only on the main listener, a connection the resolver cannot name is
// closed on its first message, even a plain client request; the client listener
// keeps answering clients.
#ifdef __linux__
TEST(ReadWrite, peers_only_main_listener_closes_unresolved_connections) {
    using namespace std::chrono_literals;
    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(1ms);
    auto timeSource = std::make_shared<TTimeSource>();
    const auto listen = [&] {
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        listener.Bind();
        listener.Listen();
        sockaddr_in bound{};
        socklen_t boundSize = sizeof(bound);
        EXPECT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
        return std::make_pair(std::move(listener), NNet::TAddress(reinterpret_cast<sockaddr*>(&bound), boundSize));
    };
    auto [mainListener, mainAddress] = listen();
    auto [clientListener, clientAddress] = listen();
    auto peer = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& peerAddress) { return NNet::TSocket(peerAddress, loop.Poller()); },
        "configured-peer", NNet::TAddress{"127.0.0.1", 1}, timeSource);
    TNodeDict peers{{2, peer}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    // Set before each connection's first message: whether the resolver names it.
    bool resolvesAsPeer = false;
    TRaftServer<NNet::TSocket> server(loop.Poller(), std::move(mainListener), raft,
        std::make_shared<TDummyRsm>(), peers, timeSource, TRequestProcessor::TAdmissionLimits{},
        TOutboundQueueLimits{}, TInboundMessageBudgetLimits{},
        [&resolvesAsPeer](const NNet::TSocket&) {
            return resolvesAsPeer ? std::optional<uint32_t>{2} : std::nullopt;
        });
    server.SetClientListener(std::move(clientListener));
    server.SetPeersOnlyOnMainListener();
    server.Serve();

    const auto commandAnswered = [&](const NNet::TAddress& address, bool asPeer) {
        resolvesAsPeer = asPeer;
        NNet::TSocket client(address, loop.Poller());
        uint32_t type = 0;
        auto exchange = [&]() -> NNet::TFuture<void> {
            try {
                co_await client.Connect(NNet::TClock::now() + 3s);
                auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
                request->Flags = TCommandRequest::EStale;
                request->Cookie = 1;
                co_await TMessageWriter(client).Write(std::move(request));
                auto reply = co_await TMessageReader(client).Read();
                type = reply ? reply->Type : 0;
            } catch (const std::exception&) {
                type = 0;
            }
        };
        auto task = exchange();
        const auto deadline = NNet::TClock::now() + 3s;
        while (!task.done() && NNet::TClock::now() < deadline) loop.Step();
        const bool finished = task.done();
        client.Close();
        return finished && type == uint32_t(EMessageType::COMMAND_RESPONSE);
    };
    ASSERT_TRUE(commandAnswered(mainAddress, true));    // A named peer is served.
    ASSERT_FALSE(commandAnswered(mainAddress, false));  // Anyone else is closed on.
    // The client listener never asks the resolver and still serves clients.
    ASSERT_TRUE(commandAnswered(clientAddress, false));

    bool stopped = false;
    StopServerAndMark(server, stopped);
    const auto stopDeadline = NNet::TClock::now() + 3s;
    while (!stopped && NNet::TClock::now() < stopDeadline) loop.Step();
    ASSERT_TRUE(stopped);
}
#endif

#ifdef __linux__
TEST(ReadWrite, client_listener_and_peers_only_setup) {
    NNet::TLoop<NNet::TPoll> loop;
    auto timeSource = std::make_shared<TTimeSource>();
    const auto listen = [&] {
        NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        listener.Bind();
        listener.Listen();
        return listener;
    };
    const auto makeServer = [&](bool withResolver) {
        auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
        TRaftServer<NNet::TSocket>::TPeerIdentityResolver resolver;
        if (withResolver) resolver = [](const NNet::TSocket&) { return std::optional<uint32_t>{2}; };
        return std::make_unique<TRaftServer<NNet::TSocket>>(loop.Poller(), listen(), raft,
            std::make_shared<TDummyRsm>(), TNodeDict{}, timeSource, TRequestProcessor::TAdmissionLimits{},
            TOutboundQueueLimits{}, TInboundMessageBudgetLimits{}, resolver);
    };
    // Peers-only has nothing to tell peers from clients without a resolver.
    auto without = makeServer(false);
    bool refused = false;
    try { without->SetPeersOnlyOnMainListener(); } catch (const std::invalid_argument&) { refused = true; }
    ASSERT_TRUE(refused);
    auto with = makeServer(true);
    with->SetClientListener(listen());
    with->SetPeersOnlyOnMainListener();
}
#endif

// Replies for one client can all come due in a single tick, before the poller
// has drained any of them. An accepted connection must hold a full admission
// window, and a client beyond its bound must lose its connection rather than
// have Send() throw through the request processor.
TEST(ReadWrite, client_connection_reply_burst_does_not_throw) {
    NNet::TLoop<NNet::TPoll> loop;
    auto& poller = loop.Poller();
    auto timeSource = std::make_shared<TTimeSource>();
    TNode<NNet::TSocket> client("client",
        NNet::TSocket(NNet::TAddress{"127.0.0.1", 65534}, poller), timeSource);

    const auto admitted = TRequestProcessor::TAdmissionLimits{}.MaxPendingRequests;
    for (size_t i = 0; i < admitted; ++i)
        client.Send(NewHoldedMessage<TCommandResponse>());
    ASSERT_FALSE(client.IsRetired());

    for (size_t i = 0; i < TNode<NNet::TSocket>::MaxQueuedReplyMessages; ++i)
        client.Send(NewHoldedMessage<TCommandResponse>());
    ASSERT_FALSE(client.TrySend(NewHoldedMessage<TCommandResponse>()));
    client.Drain(); // Retirement happens on the poller thread.
    ASSERT_TRUE(client.IsRetired());
}

TEST(ReadWrite, node_send_queue_bounds_data_and_coalesces_raft_retries) {
    NNet::TLoop<NNet::TPoll> loop;
    auto& poller = loop.Poller();
    auto timeSource = std::make_shared<TTimeSource>();
    auto makeNode = [&] {
        return TNode<NNet::TSocket>(
            [&](const NNet::TAddress& address) { return NNet::TSocket(address, poller); },
            "queue-test", NNet::TAddress{"127.0.0.1", 65534}, timeSource);
    };

    auto countBounded = makeNode();
    for (size_t i = 0; i < TNode<NNet::TSocket>::MaxQueuedDataMessages; ++i)
        ASSERT_TRUE(countBounded.TrySend(NewHoldedMessage<TCommandResponse>()));
    ASSERT_FALSE(countBounded.TrySend(NewHoldedMessage<TCommandResponse>()));
    bool sendRejected = false;
    try { countBounded.Send(NewHoldedMessage<TCommandResponse>()); }
    catch (const TNodeQueueFull&) { sendRejected = true; }
    ASSERT_TRUE(sendRejected);

    auto byteBounded = makeNode();
    constexpr size_t halfBudget = TNode<NNet::TSocket>::MaxQueuedDataBytes / 2;
    const auto largeReply = [&] {
        return NewHoldedMessage<TCommandResponse>(halfBudget);
    };
    ASSERT_TRUE(byteBounded.TrySend(largeReply()));
    ASSERT_TRUE(byteBounded.TrySend(largeReply()));
    ASSERT_FALSE(byteBounded.TrySend(largeReply()));

    auto coalesced = makeNode();
    for (uint64_t i = 1; i <= 1000; ++i) {
        auto request = NewHoldedMessage<TAppendEntriesRequest>();
        request->Term = i;
        ASSERT_TRUE(coalesced.TrySend(std::move(request)));
    }
    ASSERT_TRUE(coalesced.TrySend(NewHoldedMessage<TConfigurationBarrierRequest>()));
    ASSERT_TRUE(coalesced.TrySend(NewHoldedMessage<TRequestVoteRequest>()));

    auto retired = makeNode();
    retired.Retire();
    ASSERT_FALSE(retired.TrySend(NewHoldedMessage<TCommandResponse>()));
    retired.Send(NewHoldedMessage<TCommandResponse>()); // Preserve retired Send's no-op behavior.

    auto aggregateBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{1, 1024});
    auto aggregateFirst = makeNode();
    auto aggregateSecond = makeNode();
    ASSERT_TRUE(aggregateFirst.AttachQueueBudget(aggregateBudget));
    ASSERT_TRUE(aggregateSecond.AttachQueueBudget(aggregateBudget));
    ASSERT_TRUE(aggregateFirst.TrySend(NewHoldedMessage<TAppendEntriesRequest>()));
    ASSERT_FALSE(aggregateSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    // Replacing a coalesced retry keeps the shared reservation at one message.
    ASSERT_TRUE(aggregateFirst.TrySend(NewHoldedMessage<TAppendEntriesRequest>()));
    ASSERT_FALSE(aggregateSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    aggregateFirst.Retire();
    ASSERT_TRUE(aggregateSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    aggregateSecond.Retire();

    // Independent server-local limits also reserve from one process budget.
    auto processBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{4, 1024});
    auto firstServerBudget = std::make_shared<TOutboundQueueBudget>(
        TOutboundQueueLimits{4, 1024}, processBudget);
    auto secondServerBudget = std::make_shared<TOutboundQueueBudget>(
        TOutboundQueueLimits{4, 1024}, processBudget);
    auto processFirst = makeNode();
    auto processSecond = makeNode();
    ASSERT_TRUE(processFirst.AttachQueueBudget(firstServerBudget));
    ASSERT_TRUE(processSecond.AttachQueueBudget(secondServerBudget));
    ASSERT_TRUE(processFirst.TrySend(NewHoldedMessage<TCommandResponse>(700)));
    // A node retains its reservation even if the server-local owner goes away.
    firstServerBudget.reset();
    ASSERT_FALSE(processSecond.TrySend(NewHoldedMessage<TCommandResponse>(700)));
    processFirst.Retire();
    ASSERT_TRUE(processSecond.TrySend(NewHoldedMessage<TCommandResponse>(700)));
    processSecond.Retire();

    auto measuredReply = NewHoldedMessage<TCommandResponse>();
    auto byteBudget = std::make_shared<TOutboundQueueBudget>(
        TOutboundQueueLimits{2, measuredReply->Len});
    auto byteFirst = makeNode();
    auto byteSecond = makeNode();
    ASSERT_TRUE(byteFirst.AttachQueueBudget(byteBudget));
    ASSERT_TRUE(byteSecond.AttachQueueBudget(byteBudget));
    ASSERT_TRUE(byteFirst.TrySend(std::move(measuredReply)));
    ASSERT_FALSE(byteSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    byteFirst.Retire();
    ASSERT_TRUE(byteSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    byteSecond.Retire();

    auto allocationBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{
        1, sizeof(TCommandResponse)});
    auto allocationBounded = makeNode();
    ASSERT_TRUE(allocationBounded.AttachQueueBudget(allocationBudget));
    auto overallocated = NewHoldedMessage<TCommandResponse>(1024);
    overallocated->Len = sizeof(TCommandResponse);
    ASSERT_FALSE(allocationBounded.TrySend(std::move(overallocated)));

    auto batch = NewHoldedMessage<TAppendEntriesRequest>();
    batch->Nentries = 1;
    batch.InitPayload(4);
    batch.PayloadSize = 1;
    batch.Payload[0] = NewHoldedMessage<TLogEntry>();
    const auto wireBytes = uint64_t(batch->Len) + batch.Payload[0]->Len;
    const auto holderBytes = uint64_t(batch.PayloadCapacity) * sizeof(TMessageHolder<TMessage>);
    auto holderBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{
        1, wireBytes + holderBytes - 1});
    auto holderBounded = makeNode();
    ASSERT_TRUE(holderBounded.AttachQueueBudget(holderBudget));
    ASSERT_FALSE(holderBounded.TrySend(std::move(batch)));

    struct TImmediatePoller {
        NNet::TValueTask<void> Sleep(std::chrono::milliseconds) { co_return; }
    };
    struct TImmediateSocket {
        using TPoller = TImmediatePoller;
        TPoller* Poller() { return nullptr; }
        NNet::TValueTask<void> Connect() { co_return; }
        NNet::TValueTask<std::ptrdiff_t> WriteSome(const void*, size_t size) {
            co_return static_cast<std::ptrdiff_t>(size);
        }
    };
    struct TWriteGate {
        std::mutex Mutex;
        std::condition_variable Condition;
        bool Entered = false;
        bool Released = false;
        std::atomic<bool> BlockFirstWrite{false};
    };
    struct TBlockingSocket {
        using TPoller = TImmediatePoller;
        std::shared_ptr<TWriteGate> Gate;
        TPoller* Poller() { return nullptr; }
        NNet::TValueTask<void> Connect() { co_return; }
        NNet::TValueTask<std::ptrdiff_t> WriteSome(const void*, size_t size) {
            if (!Gate->BlockFirstWrite.exchange(true)) {
                std::unique_lock lock(Gate->Mutex);
                Gate->Entered = true;
                Gate->Condition.notify_all();
                Gate->Condition.wait(lock, [&] { return Gate->Released; });
            }
            co_return static_cast<std::ptrdiff_t>(size);
        }
    };
    auto drainBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{1, 1024});
    TNode<TImmediateSocket> drainFirst("drain-first", TImmediateSocket{}, timeSource);
    TNode<TImmediateSocket> drainSecond("drain-second", TImmediateSocket{}, timeSource);
    ASSERT_TRUE(drainFirst.AttachQueueBudget(drainBudget));
    ASSERT_TRUE(drainSecond.AttachQueueBudget(drainBudget));
    ASSERT_TRUE(drainFirst.TrySend(NewHoldedMessage<TCommandResponse>()));
    ASSERT_FALSE(drainSecond.TrySend(NewHoldedMessage<TCommandResponse>()));
    drainFirst.Drain(); // Successful completion returns its aggregate reservation.
    ASSERT_TRUE(drainSecond.TrySend(NewHoldedMessage<TCommandResponse>()));

    // A worker may produce Raft replies while the poller owns the node's
    // writer. Concurrent retries of the same traffic classes must coalesce
    // without corrupting the queue or its shared reservation.
    auto concurrentBudget = std::make_shared<TOutboundQueueBudget>(TOutboundQueueLimits{4, 1024});
    auto writeGate = std::make_shared<TWriteGate>();
    TNode<TBlockingSocket> concurrent("concurrent", TBlockingSocket{writeGate}, timeSource);
    TNode<TImmediateSocket> concurrentContender("concurrent-contender", TImmediateSocket{}, timeSource);
    ASSERT_TRUE(concurrent.AttachQueueBudget(concurrentBudget));
    ASSERT_TRUE(concurrentContender.AttachQueueBudget(concurrentBudget));
    ASSERT_TRUE(concurrent.TrySend(NewHoldedMessage<TAppendEntriesRequest>()));
    std::thread drainThread([&] { concurrent.Drain(); });
    std::unique_lock writerLock(writeGate->Mutex);
    const bool writerSuspended = writeGate->Condition.wait_for(
        writerLock, std::chrono::seconds(5), [&] { return writeGate->Entered; });
    writerLock.unlock();
    if (!writerSuspended) {
        {
            std::lock_guard lock(writeGate->Mutex);
            writeGate->Released = true;
        }
        writeGate->Condition.notify_all();
        drainThread.join();
        ASSERT_TRUE(writerSuspended);
        return;
    }

    std::atomic<bool> startProducers{false};
    std::atomic<size_t> accepted{0};
    std::mutex producerMutex;
    std::condition_variable producerCondition;
    size_t producersDone = 0;
    std::vector<std::thread> producers;
    for (size_t threadIndex = 0; threadIndex < 4; ++threadIndex) {
        producers.emplace_back([&, threadIndex] {
            while (!startProducers.load(std::memory_order_acquire)) std::this_thread::yield();
            for (size_t i = 0; i < 1000; ++i) {
                const auto trafficClass = (i + threadIndex) % 3;
                bool sent = false;
                if (trafficClass == 0)
                    sent = concurrent.TrySend(NewHoldedMessage<TAppendEntriesRequest>());
                else if (trafficClass == 1)
                    sent = concurrent.TrySend(NewHoldedMessage<TRequestVoteRequest>());
                else
                    sent = concurrent.TrySend(NewHoldedMessage<TConfigurationBarrierRequest>());
                if (sent) accepted.fetch_add(1, std::memory_order_relaxed);
            }
            {
                std::lock_guard lock(producerMutex);
                ++producersDone;
            }
            producerCondition.notify_one();
        });
    }
    startProducers.store(true, std::memory_order_release);
    std::unique_lock producerLock(producerMutex);
    const bool producersCompletedWhileWriterBlocked = producerCondition.wait_for(
        producerLock, std::chrono::seconds(5), [&] { return producersDone == producers.size(); });
    producerLock.unlock();
    const bool contenderWasRejectedWhileWriterBlocked =
        !concurrentContender.TrySend(NewHoldedMessage<TCommandResponse>());
    {
        std::lock_guard lock(writeGate->Mutex);
        writeGate->Released = true;
    }
    writeGate->Condition.notify_all();
    for (auto& producer : producers) producer.join();
    drainThread.join();
    ASSERT_TRUE(producersCompletedWhileWriterBlocked);
    ASSERT_TRUE(accepted.load(std::memory_order_relaxed) == 4000);
    // The in-flight request and one retry per class consume all four
    // aggregate slots until the writer completes both batches.
    ASSERT_TRUE(contenderWasRejectedWhileWriterBlocked);
    ASSERT_TRUE(concurrentContender.TrySend(NewHoldedMessage<TCommandResponse>()));
}

TEST(ReadWrite, message_send_recv) {
    auto mes = MakeEntry("MESSAGE");

    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket socket(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    socket.Bind();
    socket.Listen();

    NNet::TSocket client(BoundAddress(socket), loop.Poller());

    NNet::TVoidSuspendedTask h1 = [](NNet::TSocket& client, TMessageHolder<TLogEntry> mes) -> NNet::TVoidSuspendedTask
    {
        co_await client.Connect();
        co_await client.WriteSome(mes.RawData.get(), mes->Len);
        co_return;
    }(client, mes);

    TMessageHolder<TMessage> received;
    NNet::TVoidSuspendedTask h2 = [](NNet::TSocket& server, TMessageHolder<TMessage>& received) -> NNet::TVoidSuspendedTask
    {
        auto client = std::move(co_await server.Accept());
        uint32_t type, len;
        co_await client.ReadSome(&type, sizeof(type));
        co_await client.ReadSome(&len, sizeof(len));
        received = NewHoldedMessage<TMessage>(type, len);
        co_await client.ReadSome(received->Value, len - sizeof(TMessage));
        co_return;
    }(socket, received);

    while (!(h1.done() && h2.done())) {
        loop.Step();
    }

    auto maybeCasted = received.Maybe<TLogEntry>();
    ASSERT_TRUE(maybeCasted);
    auto casted = maybeCasted.Cast();
    ASSERT_STREQ(mes->Data, casted->Data);

    h1.destroy(); h2.destroy();
}

TEST(ReadWrite, read_write) {
    auto mes = MakeEntry("MESSAGE");

    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket socket(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    socket.Bind();
    socket.Listen();

    NNet::TSocket client(BoundAddress(socket), loop.Poller());

    NNet::TVoidSuspendedTask h1 = [](NNet::TSocket& client, TMessageHolder<TLogEntry> mes) -> NNet::TVoidSuspendedTask
    {
        co_await client.Connect();
        co_await TMessageWriter(client).Write(std::move(mes));
        co_return;
    }(client, mes);

    TMessageHolder<TMessage> received;
    NNet::TVoidSuspendedTask h2 = [](NNet::TSocket& server, TMessageHolder<TMessage>& received) -> NNet::TVoidSuspendedTask
    {
        auto client = std::move(co_await server.Accept());
        received = co_await TMessageReader(client).Read();
        co_return;
    }(socket, received);

    while (!(h1.done() && h2.done())) {
        loop.Step();
    }

    auto maybeCasted = received.Maybe<TLogEntry>();
    ASSERT_TRUE(maybeCasted);
    auto casted = maybeCasted.Cast();
    ASSERT_STREQ(mes->Data, casted->Data);

    h1.destroy(); h2.destroy();
}

TEST(ReadWrite, read_write_payload) {
    auto mes = NewHoldedMessage<TAppendEntriesRequest>();
    char buf[1024];
    mes.InitPayload(1337);
    for (int i = 0; i < 1337; i++) {
        snprintf(buf, sizeof(buf), "message_%d_data", i);
        mes.Payload[i] = MakeEntry(buf);
    }
    mes->Nentries = mes.PayloadSize;

    NNet::TLoop<NNet::TPoll> loop;
    NNet::TSocket socket(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    socket.Bind();
    socket.Listen();

    NNet::TSocket client(BoundAddress(socket), loop.Poller());

    NNet::TVoidSuspendedTask h1 = [](NNet::TSocket& client, TMessageHolder<TMessage> mes) -> NNet::TVoidSuspendedTask
    {
        co_await client.Connect();
        co_await TMessageWriter(client).Write(std::move(mes));
        co_return;
    }(client, mes);

    TMessageHolder<TMessage> received;
    NNet::TVoidSuspendedTask h2 = [](NNet::TSocket& server, TMessageHolder<TMessage>& received) -> NNet::TVoidSuspendedTask
    {
        auto client = std::move(co_await server.Accept());
        received = co_await TMessageReader(client).Read();
        co_return;
    }(socket, received);

    while (!(h1.done() && h2.done())) {
        loop.Step();
    }

    auto maybeCasted = received.Maybe<TAppendEntriesRequest>();
    ASSERT_TRUE(maybeCasted);
    auto casted = maybeCasted.Cast();
    ASSERT_EQ(mes->Nentries, casted->Nentries);

    h1.destroy(); h2.destroy();
}

TEST(ReadWrite, server_stages_and_removes_runtime_learner) {
    NNet::TLoop<NNet::TPoll> loop;
    auto timeSource = std::make_shared<TTimeSource>();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    raft->Become(EState::LEADER);
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    TRaftServer<NNet::TSocket> server(
        loop.Poller(), std::move(listener), raft, std::make_shared<TDummyRsm>(), TNodeDict{}, timeSource);
    auto makeEndpoint = [&] {
        return std::make_shared<TNode<NNet::TSocket>>(
            [&](const NNet::TAddress& addr) { return NNet::TSocket(addr, loop.Poller()); },
            "learner", NNet::TAddress{"127.0.0.1", 65534}, timeSource);
    };
    auto endpoint = makeEndpoint();

    server.AddLearnerTarget(2, endpoint);
    ASSERT_TRUE(raft->GetLearnerIds() == std::vector<uint32_t>({2}));
    ASSERT_EQ(raft->GetNpeers(), 1);
    ASSERT_EQ(raft->GetNservers(), 1);
    const auto readiness = server.CheckJointConfigurationReadiness({1, 2});
    ASSERT_TRUE(readiness.IsLeader);
    ASSERT_FALSE(readiness.HasDurableMembershipStorage);
    ASSERT_TRUE(readiness.MissingPeerTargets.empty());
    ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck == std::vector<uint32_t>({2}));
    ASSERT_FALSE(readiness.Ready());

    const auto lastIndexBeforeRejectedChanges = raft->GetLastIndex();
    bool changeRejected = false;
    try { server.ProposeJointConfiguration({1, 2}); }
    catch (const std::logic_error&) { changeRejected = true; }
    ASSERT_TRUE(changeRejected);
    changeRejected = false;
    try { server.FinalizeConfiguration(); }
    catch (const std::logic_error&) { changeRejected = true; }
    ASSERT_TRUE(changeRejected);
    changeRejected = false;
    try { server.TransferLeadership(2); }
    catch (const std::logic_error&) { changeRejected = true; }
    ASSERT_TRUE(changeRejected);
    ASSERT_EQ(raft->GetLastIndex(), lastIndexBeforeRejectedChanges);

    bool duplicateRejected = false;
    try {
        server.AddLearnerTarget(2, makeEndpoint());
    } catch (const std::invalid_argument&) {
        duplicateRejected = true;
    }
    ASSERT_TRUE(duplicateRejected);
    ASSERT_TRUE(raft->GetLearnerIds() == std::vector<uint32_t>({2}));

    auto removed = server.RemoveLearnerTarget(2);
    ASSERT_TRUE(removed == endpoint);
    ASSERT_TRUE(raft->GetLearnerIds().empty());
    ASSERT_EQ(raft->GetNpeers(), 0);

    raft->Become(EState::FOLLOWER);
    bool nonleaderRejected = false;
    try {
        server.AddLearnerTarget(3, makeEndpoint());
    } catch (const std::logic_error&) {
        nonleaderRejected = true;
    }
    ASSERT_TRUE(nonleaderRejected);
    ASSERT_TRUE(raft->GetLearnerIds().empty());
    ASSERT_EQ(raft->GetNpeers(), 0);

    auto followerEndpoint = makeEndpoint();
    server.RegisterPeerTarget(3, followerEndpoint);
    ASSERT_TRUE(raft->GetLearnerIds() == std::vector<uint32_t>({3}));
    ASSERT_EQ(raft->GetNservers(), 1);
    ASSERT_EQ(raft->GetNpeers(), 1);
    ASSERT_TRUE(server.UnregisterPeerTarget(3) == followerEndpoint);
    ASSERT_TRUE(raft->GetLearnerIds().empty());
    ASSERT_EQ(raft->GetNpeers(), 0);

    raft->Become(EState::LEADER);
    auto retryEndpoint = makeEndpoint();
    server.AddLearnerTarget(3, retryEndpoint);
    ASSERT_TRUE(raft->GetLearnerIds() == std::vector<uint32_t>({3}));
    ASSERT_TRUE(server.RemoveLearnerTarget(3) == retryEndpoint);
    ASSERT_TRUE(raft->GetLearnerIds().empty());
}

TEST(ReadWrite, server_stop_joins_accept_and_timer_tasks) {
    NNet::TLoop<NNet::TPoll> loop;
    auto timeSource = std::make_shared<TTimeSource>();
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    listener.Bind();
    listener.Listen();
    sockaddr_in bound{};
    socklen_t boundSize = sizeof(bound);
    ASSERT_EQ(::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize), 0);
    const NNet::TAddress address(reinterpret_cast<sockaddr*>(&bound), boundSize);
    TRaftServer<NNet::TSocket> server(
        loop.Poller(), std::move(listener), raft, std::make_shared<TDummyRsm>(), TNodeDict{}, timeSource);

    server.Serve();
    ASSERT_FALSE(server.IsStopped());
    NNet::TSocket client(address, loop.Poller());
    bool connected = false;
    ConnectSocketAndMark(client, connected);
    for (size_t step = 0; step < 1000 && !connected; ++step)
        loop.Step();
    ASSERT_TRUE(connected);
    loop.Step(); // Let the accepted connection enter its pending message read.

    bool stopped = false;
    StopServerAndMark(server, stopped);
    ASSERT_FALSE(stopped);
    for (size_t step = 0; step < 1000 && !stopped; ++step)
        loop.Step();
    ASSERT_TRUE(stopped);
    ASSERT_TRUE(server.IsStopped());
}

TEST(ReadWrite, server_forwards_successful_membership_operations) {
#ifdef __linux__
    struct TMembershipRsm : IRsm {
        TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t) override { return {}; }
        TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry>, uint64_t) override { return {}; }
        TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override { return {}; }
        std::string SaveSnapshot() const override { return {}; }
        void ValidateSnapshot(std::string_view, uint64_t) const override { }
        void LoadSnapshot(std::string_view, uint64_t index) override { LastAppliedIndex = index; }
        bool SupportsApplicationSnapshotInstall() const override { return true; }
    };
    struct TEndpoint : INode {
        std::function<void(TMessageHolder<TMessage>)> Route;
        bool SawTimeoutNow = false;
        void Send(TMessageHolder<TMessage> message) override {
            SawTimeoutNow |= message->Type == uint32_t(EMessageType::TIMEOUT_NOW_REQUEST);
            if (Route) Route(std::move(message));
        }
        void Drain() override { }
    };
    struct TManualTimeSource : ITimeSource {
        Time Current{};
        Time Now() override { return Current; }
    };

    const auto dir = std::filesystem::temp_directory_path() / ("miniraft-server-membership-success-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        NNet::TLoop<NNet::TPoll> loop;
        auto timeSource = std::make_shared<TManualTimeSource>();
        auto makeServer = [&](const std::shared_ptr<TRaft>& raft, const TNodeDict& peers) {
            NNet::TSocket listener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
            return std::make_unique<TRaftServer<NNet::TSocket>>(
                loop.Poller(), std::move(listener), raft, std::make_shared<TMembershipRsm>(), peers, timeSource);
        };
        const std::vector<uint32_t> oldVoters{1, 2};
        const std::vector<uint32_t> newVoters{2, 3};
        std::vector<std::shared_ptr<TDurableState>> states(4);
        std::vector<std::shared_ptr<TRaft>> rafts(4);
        std::vector<TNodeDict> peers(4);
        std::vector<std::vector<std::shared_ptr<TEndpoint>>> endpoints(
            4, std::vector<std::shared_ptr<TEndpoint>>(4));

        for (uint32_t id = 1; id <= 3; ++id) {
            states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
            states[id]->BindVoters(oldVoters);
            auto initial = NewHoldedMessage<TLogEntry>();
            initial->Term = 1;
            states[id]->Append(std::move(initial));
            states[id]->CommitIndex = 1;
            states[id]->Commit();
            for (uint32_t peer = 1; peer <= 3; ++peer) {
                if (peer == id) continue;
                endpoints[id][peer] = std::make_shared<TEndpoint>();
                peers[id].emplace(peer, endpoints[id][peer]);
            }
        }
        for (uint32_t id = 1; id <= 3; ++id)
            rafts[id] = std::make_shared<TRaft>(states[id], id, peers[id], std::vector<uint32_t>{3});
        for (uint32_t id = 1; id <= 3; ++id)
            rafts[id]->SetLocalApplicationSnapshotInstallSupport(true);
        for (uint32_t from = 1; from <= 3; ++from) {
            for (uint32_t to = 1; to <= 3; ++to) {
                if (from == to) continue;
                endpoints[from][to]->Route = [&, to](auto message) {
                    rafts[to]->Process(timeSource->Now(), std::move(message));
                };
            }
        }
        auto tick = [&](uint32_t leader) {
            timeSource->Current += std::chrono::seconds(1);
            rafts[leader]->ProcessTimeout(timeSource->Now());
        };

        rafts[1]->Become(EState::LEADER);
        auto oldLeaderServer = makeServer(rafts[1], peers[1]);
        auto newLeaderServer = makeServer(rafts[2], peers[2]);
        for (unsigned i = 0; i < 8 && !rafts[1]->IsLearnerCommitAcknowledged(3); ++i) tick(1);
        ASSERT_TRUE(rafts[1]->IsLearnerCommitAcknowledged(3));
        ASSERT_TRUE(oldLeaderServer->CheckJointConfigurationReadiness(newVoters).Ready());

        const auto jointIndex = oldLeaderServer->ProposeJointConfiguration(newVoters);
        for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick(1);
        ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, jointIndex);
        for (unsigned i = 0; i < 8; ++i) {
            bool propagated = true;
            for (uint32_t id = 2; id <= 3; ++id)
                propagated = propagated && states[id]->CommitIndex >= jointIndex;
            if (propagated) break;
            tick(1);
        }
        for (uint32_t id = 1; id <= 3; ++id)
            ASSERT_TRUE(rafts[id]->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));

        for (unsigned i = 0; i < 8 &&
            (rafts[1]->GetVolatileState()->MatchIndex.at(2) < states[1]->LastLogIndex ||
             rafts[1]->GetVolatileState()->CommitAckIndex.at(2) < rafts[1]->GetVolatileState()->CommitIndex); ++i)
            tick(1);
        oldLeaderServer->TransferLeadership(2);
        ASSERT_TRUE(rafts[1]->CurrentStateName() == EState::FOLLOWER);
        ASSERT_TRUE(endpoints[1][2]->SawTimeoutNow);
        for (unsigned i = 0; i < 4 && rafts[2]->CurrentStateName() != EState::LEADER; ++i) tick(2);
        ASSERT_TRUE(rafts[2]->CurrentStateName() == EState::LEADER);

        for (unsigned i = 0; i < 8 &&
            rafts[2]->GetVolatileState()->CommitIndex < states[2]->LastLogIndex; ++i)
            tick(2);
        ASSERT_TRUE(rafts[2]->GetVolatileState()->CommitIndex > jointIndex);
        const auto stableIndex = newLeaderServer->FinalizeConfiguration();
        for (unsigned i = 0; i < 8 && rafts[2]->GetVolatileState()->CommitIndex < stableIndex; ++i) tick(2);
        ASSERT_EQ(rafts[2]->GetVolatileState()->CommitIndex, stableIndex);
        for (unsigned i = 0; i < 8; ++i) {
            bool propagated = true;
            for (uint32_t id = 1; id <= 3; ++id)
                propagated = propagated && states[id]->CommitIndex >= stableIndex;
            if (propagated) break;
            tick(2);
        }
        for (uint32_t id = 1; id <= 3; ++id) {
            ASSERT_TRUE(rafts[id]->GetVoterIds() == newVoters);
            ASSERT_TRUE(rafts[id]->IsVoter(id) == (id != 1));
            ASSERT_TRUE(states[id]->GetBoundVoters() == oldVoters);
        }
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}

#ifdef __linux__
int RunSocketJointSnapshotMembershipTest(const std::filesystem::path& dir) {
    struct TManualTimeSource : ITimeSource {
        Time Current = std::chrono::steady_clock::now();
        Time Now() override { return Current; }
    };
    struct TSnapshotRsm : IRsm {
        std::string Value;
        size_t Loads = 0;
        TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t) override { return {}; }
        TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t) override {
            const std::string_view payload(entry->Data, entry->Len - sizeof(TLogEntry));
            constexpr std::string_view snapshotPayload = "joint-snapshot-payload";
            const bool isSnapshotPayload = payload == snapshotPayload ||
                (payload.size() == snapshotPayload.size() + 1 && payload.back() == '\0' &&
                    payload.substr(0, snapshotPayload.size()) == snapshotPayload);
            if (isSnapshotPayload)
                Value.assign(256 * 1024, 'x');
            else
                Value.assign(payload);
            return {};
        }
        TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override {
            return NewHoldedMessage<TLogEntry>();
        }
        std::string SaveSnapshot() const override { return Value; }
        void ValidateSnapshot(std::string_view bytes, uint64_t) const override {
            if (bytes.size() != 256 * 1024 || bytes.find_first_not_of('x') != std::string_view::npos)
                throw std::runtime_error("Unexpected joint snapshot application image");
        }
        void LoadSnapshot(std::string_view bytes, uint64_t index) override {
            ValidateSnapshot(bytes, index);
            Value.assign(bytes);
            LastAppliedIndex = index;
            ++Loads;
        }
        bool SupportsApplicationSnapshotInstall() const override { return true; }
    };
    struct TDummyPeer : INode {
        void Send(TMessageHolder<TMessage>) override { }
        void Drain() override { }
    };

    if (!std::filesystem::create_directory(dir)) return 1;

    NNet::TLoop<NNet::TPoll> loop;
    loop.Poller().SetMaxDuration(std::chrono::milliseconds(1));
    auto timeSource = std::make_shared<TManualTimeSource>();
    const std::vector<uint32_t> oldVoters{1, 2};
    const std::vector<uint32_t> newVoters{2, 3};
    std::vector<NNet::TSocket> listeners;
    std::vector<NNet::TAddress> addresses(5);
    listeners.reserve(4);
    for (uint32_t id = 1; id <= 4; ++id) {
        listeners.emplace_back(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
        auto& listener = listeners.back();
        listener.Bind();
        listener.Listen();
        sockaddr_storage bound{};
        socklen_t boundSize = sizeof(bound);
        if (::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&bound), &boundSize) != 0) return 2;
        addresses[id] = NNet::TAddress(reinterpret_cast<sockaddr*>(&bound), boundSize);
    }

    std::vector<TNodeDict> peers(5);
    std::vector<std::vector<std::shared_ptr<TNode<NNet::TSocket>>>> transports(5,
        std::vector<std::shared_ptr<TNode<NNet::TSocket>>>(5));
    for (uint32_t id = 1; id <= 3; ++id) {
        for (uint32_t peer = 1; peer <= 3; ++peer) {
            if (peer == id) continue;
            auto node = std::make_shared<TNode<NNet::TSocket>>(
                [&](const NNet::TAddress& address) { return NNet::TSocket(address, loop.Poller()); },
                "membership-peer-" + std::to_string(id) + "-" + std::to_string(peer),
                addresses[peer], timeSource);
            transports[id][peer] = node;
            peers[id].emplace(peer, std::move(node));
        }
    }

    std::vector<std::shared_ptr<TDurableState>> states(5);
    std::vector<std::shared_ptr<TRaft>> rafts(5);
    std::vector<std::shared_ptr<TSnapshotRsm>> applications(5);
    std::vector<std::unique_ptr<TRaftServer<NNet::TSocket>>> servers(5);
    for (uint32_t id = 1; id <= 3; ++id) {
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
        states[id]->BindVoters(oldVoters);
        auto initial = NewHoldedMessage<TLogEntry>();
        initial->Term = 1;
        states[id]->Append(std::move(initial));
        states[id]->CommitIndex = 1;
        states[id]->Commit();
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers[id], std::vector<uint32_t>{3});
        applications[id] = std::make_shared<TSnapshotRsm>();
        auto* volatileState = const_cast<TVolatileState*>(rafts[id]->GetVolatileState());
        volatileState->ElectionDue = timeSource->Now() + std::chrono::hours(1);
    }
    for (uint32_t id = 1; id <= 3; ++id) {
        servers[id] = std::make_unique<TRaftServer<NNet::TSocket>>(
            loop.Poller(), std::move(listeners[id - 1]), rafts[id], applications[id],
            peers[id], timeSource);
    }

    auto drainPeers = [&] {
        for (uint32_t id = 1; id <= 4; ++id)
            for (uint32_t peer = 1; peer <= 4; ++peer)
                if (transports[id][peer]) transports[id][peer]->Drain();
    };
    // Each wait below advances the manual clock one second per tick and stops
    // as soon as its condition holds. A follower learns a new commit index
    // from the leader's next heartbeat (every 2.5 s), and one that missed a
    // reply is probed again only after the 10 s RPC timeout: four to eight
    // ticks were not enough when the previous stage's majority had left one
    // follower behind (CI sanitizers job, stage 14). Cover a whole RPC timeout
    // and two heartbeats.
    constexpr unsigned maxTicks = (TTimeout::Rpc + 2 * TTimeout::Heartbeat) / std::chrono::seconds(1);
    // Each server runs Raft on its own worker thread, so this thread reads and
    // drives the nodes' Raft, storage and application only while every server
    // is held (TRaftServer::WithSerializedRaft): an unserialized read once copied
    // a configuration history the worker was reassigning (CI sanitizers job,
    // UBSan "reference binding to null pointer", PR #170; docs/ci.md).
    std::function<void(uint32_t, const std::function<void()>&)> holdFrom =
        [&](uint32_t id, const std::function<void()>& body) {
            if (id >= servers.size()) return body();
            if (!servers[id]) return holdFrom(id + 1, body);
            servers[id]->WithSerializedRaft([&](TRaft&) { holdFrom(id + 1, body); });
        };
    auto serialized = [&](auto&& body) {
        using TResult = decltype(body());
        if constexpr (std::is_void_v<TResult>) {
            holdFrom(1, [&] { body(); });
        } else {
            std::optional<TResult> result;
            holdFrom(1, [&] { result.emplace(body()); });
            return std::move(*result);
        }
    };
    auto guarded = [&](auto predicate) { return [&serialized, predicate] { return serialized(predicate); }; };
    auto pumpUntil = [&](const auto& ready, size_t maxSteps) {
        for (size_t step = 0; step < maxSteps && !ready(); ++step) {
            drainPeers();
            loop.Step();
        }
        return ready();
    };

    // Establish the outbound TCP connections before starting response readers,
    // so the server readers begin directly on the capability handshake.
    for (size_t step = 0; step < 1000; ++step) {
        drainPeers();
        loop.Step();
        bool connected = true;
        for (uint32_t id = 1; id <= 3; ++id)
            for (uint32_t peer = 1; peer <= 3; ++peer)
                if (transports[id][peer]) connected = connected && transports[id][peer]->IsConnected();
        if (connected) break;
        if (step == 999) return 3;
    }

    for (uint32_t id = 1; id <= 3; ++id) servers[id]->Serve();
    const auto capabilitiesReady = [&] {
        for (uint32_t id = 1; id <= 3; ++id)
            for (uint32_t peer = 1; peer <= 3; ++peer)
                if (transports[id][peer] && transports[id][peer]->IsCapabilityNegotiating()) return false;
        return true;
    };
    if (!pumpUntil(capabilitiesReady, 500)) return 4;

    serialized([&] { rafts[1]->Become(EState::LEADER); });
    auto tickLeader = [&] {
        timeSource->Current += std::chrono::seconds(1);
        serialized([&] { rafts[1]->ProcessTimeout(timeSource->Now()); });
        drainPeers();
    };
    const auto learnerReady = guarded([&] {
        return rafts[1]->IsLearnerCommitAcknowledged(3) &&
            servers[1]->CheckJointConfigurationReadiness(newVoters).Ready();
    });
    for (unsigned retry = 0; retry < maxTicks && !learnerReady(); ++retry) {
        tickLeader();
        if (pumpUntil(learnerReady, 500)) break;
    }
    if (!learnerReady()) serialized([&] {
        const auto readiness = servers[1]->CheckJointConfigurationReadiness(newVoters);
        const auto* volatileState = rafts[1]->GetVolatileState();
        std::cerr << "socket membership: commit=" << volatileState->CommitIndex
            << " last=" << states[1]->LastLogIndex << " learner-ack="
            << rafts[1]->IsLearnerCommitAcknowledged(3) << '\n';
        for (uint32_t peer = 2; peer <= 3; ++peer) {
            std::cerr << "peer " << peer << " connected=" << transports[1][peer]->IsConnected()
                << " capability-negotiating=" << transports[1][peer]->IsCapabilityNegotiating()
                << " match=" << (volatileState->MatchIndex.contains(peer) ?
                    volatileState->MatchIndex.at(peer) : 0)
                << " commit-ack=" << (volatileState->CommitAckIndex.contains(peer) ?
                    volatileState->CommitAckIndex.at(peer) : 0)
                << " last-sent=" << (volatileState->LastSentSeqno.contains(peer) ?
                    volatileState->LastSentSeqno.at(peer) : 0)
                << " last-ack=" << (volatileState->ReadAckSeqno.contains(peer) ?
                    volatileState->ReadAckSeqno.at(peer) : 0)
                << " capabilities=" << volatileState->PeerCapabilities.contains(peer) << '\n';
        }
        auto printMissing = [](const char* name, const std::vector<uint32_t>& ids) {
            std::cerr << name << ':';
            for (auto id : ids) std::cerr << ' ' << id;
            std::cerr << '\n';
        };
        printMissing("missing targets", readiness.MissingPeerTargets);
        printMissing("added voter commit ACKs", readiness.AddedVotersWithoutCommitAck);
        printMissing("snapshot support", readiness.AddedVotersWithoutSnapshotInstallSupport);
        printMissing("application snapshot install support",
            readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport);
        printMissing("joint support", readiness.VotersWithoutJointConsensusSupport);
    });
    if (!learnerReady()) return 5;

    const auto jointIndex = servers[1]->ProposeJointConfiguration(newVoters);
    tickLeader();
    const auto jointCommitted = guarded([&] { return rafts[1]->GetVolatileState()->CommitIndex >= jointIndex; });
    if (!pumpUntil(jointCommitted, 500)) return 6;

    // Send the newly committed index over the same sockets and ensure every
    // follower applies the joint voter union from its received AppendEntries.
    const auto jointPropagated = guarded([&] {
        for (uint32_t id = 1; id <= 3; ++id)
            if (states[id]->CommitIndex < jointIndex ||
                rafts[id]->GetVoterIds() != std::vector<uint32_t>({1, 2, 3})) return false;
        return true;
    });
    for (unsigned retry = 0; retry < maxTicks && !jointPropagated(); ++retry) {
        tickLeader();
        if (pumpUntil(jointPropagated, 500)) break;
    }
    if (!jointPropagated()) {
        serialized([&] {
            std::cerr << "socket membership: leader commit=" << rafts[1]->GetVolatileState()->CommitIndex
                << " joint index=" << jointIndex << '\n';
            for (uint32_t id = 1; id <= 3; ++id)
                std::cerr << "node " << id << " durable commit=" << states[id]->CommitIndex
                    << " last=" << states[id]->LastLogIndex << " voters="
                    << rafts[id]->GetVoterIds().size() << '\n';
        });
        return 7;
    }
    if (serialized([&] {
            for (uint32_t id = 1; id <= 3; ++id)
                if (states[id]->GetBoundVoters() != oldVoters) return true;
            return false;
        }))
        return 8;

    const auto transferReady = guarded([&] {
        const auto* leaderState = rafts[1]->GetVolatileState();
        return leaderState->MatchIndex.contains(2) &&
            leaderState->MatchIndex.at(2) >= states[1]->LastLogIndex &&
            leaderState->CommitAckIndex.contains(2) &&
            leaderState->CommitAckIndex.at(2) >= leaderState->CommitIndex;
    });
    for (unsigned retry = 0; retry < maxTicks && !transferReady(); ++retry) {
        tickLeader();
        if (pumpUntil(transferReady, 500)) break;
    }
    if (!transferReady()) return 9;

    servers[1]->TransferLeadership(2);
    drainPeers();
    if (!pumpUntil(guarded([&] { return rafts[2]->CurrentStateName() == EState::LEADER; }), 2000)) return 10;

    const auto currentTermEntryCommitted = guarded([&] {
        return rafts[2]->GetVolatileState()->CommitIndex > jointIndex &&
            states[2]->LogTerm(rafts[2]->GetVolatileState()->CommitIndex) == states[2]->CurrentTerm;
    });
    for (unsigned retry = 0; retry < maxTicks && !currentTermEntryCommitted(); ++retry) {
        timeSource->Current += std::chrono::seconds(1);
        serialized([&] { rafts[2]->ProcessTimeout(timeSource->Now()); });
        drainPeers();
        if (pumpUntil(currentTermEntryCommitted, 500)) break;
    }
    if (!currentTermEntryCommitted()) return 11;

    auto tickNewLeader = [&] {
        timeSource->Current += std::chrono::seconds(1);
        serialized([&] { rafts[2]->ProcessTimeout(timeSource->Now()); });
        drainPeers();
    };
    const auto payloadIndex = serialized([&] { return rafts[2]->Append(MakeEntry("joint-snapshot-payload")); });
    const auto payloadApplied = guarded([&] {
        if (rafts[2]->GetVolatileState()->CommitIndex < payloadIndex) return false;
        for (uint32_t id = 1; id <= 3; ++id)
            if (states[id]->CommitIndex < payloadIndex ||
                applications[id]->LastAppliedIndex < payloadIndex) return false;
        return true;
    });
    for (unsigned retry = 0; retry < maxTicks && !payloadApplied(); ++retry) {
        tickNewLeader();
        if (pumpUntil(payloadApplied, 1000)) break;
    }
    if (!payloadApplied()) serialized([&] {
        const auto* leaderState = rafts[2]->GetVolatileState();
        std::cerr << "socket membership: payload index=" << payloadIndex << " leader commit="
            << leaderState->CommitIndex << " term=" << states[2]->CurrentTerm << '\n';
        for (uint32_t id = 1; id <= 3; ++id) {
            std::cerr << "node " << id << " state=" << int(rafts[id]->CurrentStateName())
                << " term=" << states[id]->CurrentTerm << " durable commit=" << states[id]->CommitIndex
                << " volatile commit=" << rafts[id]->GetVolatileState()->CommitIndex
                << " last=" << states[id]->LastLogIndex << " applied="
                << applications[id]->LastAppliedIndex;
            if (id != 2)
                std::cerr << " match=" << (leaderState->MatchIndex.contains(id) ? leaderState->MatchIndex.at(id) : 0)
                    << " commit-ack=" << (leaderState->CommitAckIndex.contains(id) ?
                        leaderState->CommitAckIndex.at(id) : 0)
                    << " connected=" << (transports[2][id] && transports[2][id]->IsConnected());
            std::cerr << '\n';
        }
    });
    if (!payloadApplied()) return 14;

    const auto compactionReady = [&] {
        const auto readiness = servers[2]->CheckCompactionMembershipReadiness();
        return readiness.ActiveVotersWithoutSnapshotInstallSupport.empty() &&
            readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport.empty() &&
            readiness.LocalApplicationSnapshotInstallSupported &&
            readiness.ActiveVotersWithoutConfigurationAck.empty() &&
            (!readiness.RequiresLeaderAcknowledgementBarrier || readiness.HasLeaderAcknowledgementBarrier);
    };
    for (unsigned retry = 0; retry < maxTicks && !compactionReady(); ++retry) {
        tickNewLeader();
        if (pumpUntil(compactionReady, 1000)) break;
    }
    if (!compactionReady()) return 15;

    const auto jointSnapshot = serialized([&] { return rafts[2]->CompactShared(); });
    if (!jointSnapshot->IsJoint() || jointSnapshot->Index != payloadIndex ||
        jointSnapshot->Data.size() <= TInstallSnapshotRequest::MaxChunkBytes) return 16;

    const std::vector<uint32_t> jointBootstrapVoters{1, 2, 3};
    TNodeDict learnerPeers;
    learnerPeers.emplace(1, std::make_shared<TDummyPeer>());
    auto learnerToLeader = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& address) { return NNet::TSocket(address, loop.Poller()); },
        "joint-snapshot-learner-4-to-2", addresses[2], timeSource);
    learnerPeers.emplace(2, learnerToLeader);
    learnerPeers.emplace(3, std::make_shared<TDummyPeer>());
    states[4] = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    states[4]->BindVoters(jointBootstrapVoters);
    applications[4] = std::make_shared<TSnapshotRsm>();
    rafts[4] = std::make_shared<TRaft>(states[4], 4, learnerPeers, std::vector<uint32_t>{4});
    servers[4] = std::make_unique<TRaftServer<NNet::TSocket>>(
        loop.Poller(), std::move(listeners[3]), rafts[4], applications[4], learnerPeers, timeSource);
    transports[4][2] = learnerToLeader;
    auto leaderToLearner = std::make_shared<TNode<NNet::TSocket>>(
        [&](const NNet::TAddress& address) { return NNet::TSocket(address, loop.Poller()); },
        "joint-snapshot-leader-2-to-4", addresses[4], timeSource);
    transports[2][4] = leaderToLearner;
    servers[2]->AddLearnerTarget(4, leaderToLearner);
    servers[4]->Serve();

    const auto learnerTransportsReady = [&] {
        return learnerToLeader->IsConnected() && !learnerToLeader->IsCapabilityNegotiating() &&
            leaderToLearner->IsConnected() && !leaderToLearner->IsCapabilityNegotiating();
    };
    if (!pumpUntil(learnerTransportsReady, 2000)) return 17;

    const auto learnerInstalledJointSnapshot = guarded([&] {
        const auto snapshot = states[4]->GetSnapshot();
        return applications[4]->Loads == 1 && snapshot && snapshot->Index == jointSnapshot->Index &&
            snapshot->IsJoint() && applications[4]->Value == applications[2]->Value &&
            applications[4]->LastAppliedIndex == jointSnapshot->Index &&
            rafts[4]->GetVoterIds() == std::vector<uint32_t>({1, 2, 3}) &&
            rafts[4]->GetConfigurationState().Committed.IsJoint();
    });
    for (unsigned retry = 0; retry < maxTicks && !learnerInstalledJointSnapshot(); ++retry) {
        tickNewLeader();
        if (pumpUntil(learnerInstalledJointSnapshot, 1000)) break;
    }
    if (!learnerInstalledJointSnapshot()) serialized([&] {
        std::cerr << "joint snapshot socket install: learner->leader connected="
            << learnerToLeader->IsConnected() << " leader->learner connected="
            << leaderToLearner->IsConnected() << " loads=" << applications[4]->Loads
            << " snapshot=" << states[4]->SnapshotIndex << " expected=" << jointSnapshot->Index
            << " commit=" << states[4]->CommitIndex << " last=" << states[4]->LastLogIndex
            << " app-index=" << applications[4]->LastAppliedIndex << " voters=";
        for (auto voter : rafts[4]->GetVoterIds()) std::cerr << voter << ' ';
        const auto* leaderVolatile = rafts[2]->GetVolatileState();
        std::cerr << " leader-state=" << int(rafts[2]->CurrentStateName())
            << " leader-commit=" << leaderVolatile->CommitIndex << " leader-last=" << states[2]->LastLogIndex
            << " learner-next=" << (leaderVolatile->NextIndex.contains(4) ? leaderVolatile->NextIndex.at(4) : 0)
            << " learner-match=" << (leaderVolatile->MatchIndex.contains(4) ? leaderVolatile->MatchIndex.at(4) : 0)
            << " learner-capabilities=" << leaderVolatile->PeerCapabilities.contains(4)
            << " learner-snapshot-rpc=" << leaderVolatile->SnapshotRpcs.contains(4);
        if (leaderVolatile->SnapshotRpcs.contains(4)) {
            const auto& rpc = leaderVolatile->SnapshotRpcs.at(4);
            std::cerr << " snapshot-offset=" << rpc.Offset << " snapshot-sent-end=" << rpc.SentEnd
                << " snapshot-seq=" << rpc.Seqno;
        }
        std::cerr << '\n';
    });
    if (!learnerInstalledJointSnapshot()) return 18;

    const auto stableIndex = servers[2]->FinalizeConfiguration();
    const auto stablePropagated = guarded([&] {
        for (uint32_t id = 1; id <= 3; ++id)
            if (states[id]->CommitIndex < stableIndex || rafts[id]->GetVoterIds() != newVoters ||
                rafts[id]->IsVoter(id) != (id != 1)) return false;
        return true;
    });
    for (unsigned retry = 0; retry < maxTicks && !stablePropagated(); ++retry) {
        tickNewLeader();
        if (pumpUntil(stablePropagated, 500)) break;
    }
    if (!stablePropagated()) return 12;
    if (serialized([&] {
            for (uint32_t id = 1; id <= 3; ++id)
                if (states[id]->GetBoundVoters() != oldVoters) return true;
            return false;
        }))
        return 13;
    const auto learnerAppliedStableConfiguration = guarded([&] {
        return states[4]->CommitIndex >= stableIndex && applications[4]->LastAppliedIndex >= stableIndex &&
            rafts[4]->GetVoterIds() == newVoters &&
            !rafts[4]->GetConfigurationState().Committed.IsJoint();
    });
    for (unsigned retry = 0; retry < maxTicks && !learnerAppliedStableConfiguration(); ++retry) {
        tickNewLeader();
        if (pumpUntil(learnerAppliedStableConfiguration, 1000)) break;
    }
    if (!learnerAppliedStableConfiguration() || serialized([&] {
            return applications[4]->Loads != 1 || applications[4]->Value != applications[2]->Value ||
                states[4]->GetBoundVoters() != jointBootstrapVoters;
        }))
        return 19;
    return 0;
}

TEST(ReadWrite, server_transitions_membership_and_installs_joint_snapshot_over_socket_transport) {
    const auto dir = std::filesystem::temp_directory_path() /
        ("miniraft-socket-joint-snapshot-membership-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const auto child = ::fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) _exit(RunSocketJointSnapshotMembershipTest(dir));

    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
    ASSERT_TRUE(WIFEXITED(status));
    if (WEXITSTATUS(status) != 0)
        std::cerr << "Socket membership integration failed at stage " << WEXITSTATUS(status) << '\n';
    ASSERT_EQ(WEXITSTATUS(status), 0);
}

int RunServingServerMembershipReaderTest(const std::filesystem::path& dir) {
    using TTlsSocket = NNet::TRetirableSslSocket<NNet::TSocket>;
    if (!std::filesystem::create_directory(dir)) return 1;

    NNet::TLoop<NNet::TPoll> loop;
    auto timeSource = std::make_shared<TTimeSource>();
    auto clientContext = NNet::TSslContext::Client();
    auto serverContext = NNet::TSslContext::ServerFromMem(testMemCert, testMemKey);
    auto makePeer = [&](const char* name) {
        return std::make_shared<TNode<TTlsSocket>>(
            [&](const NNet::TAddress& address) {
                return TTlsSocket(NNet::TSocket(address, loop.Poller()), clientContext);
            }, name, NNet::TAddress{"127.0.0.1", 1}, timeSource);
    };

    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
    TNodeDict peers{{2, makePeer("old-voter")}};
    auto raft = std::make_shared<TRaft>(state, 1, peers);
    NNet::TSocket rawListener(NNet::TAddress{"127.0.0.1", 0}, loop.Poller());
    rawListener.Bind();
    rawListener.Listen();
    TRaftServer<TTlsSocket> server(loop.Poller(), TTlsSocket(std::move(rawListener), serverContext),
        raft, std::make_shared<TDummyRsm>(), peers, timeSource,
        TRequestProcessor::TAdmissionLimits{}, TOutboundQueueLimits{0, 0});

    auto joiningPeer = makePeer("joining-voter");
    server.RegisterPeerTarget(3, joiningPeer);
    server.Serve(); // Starts readers for voters 1/2 and staged target 3.
    return server.WithSerializedRaft([&](TRaft&) -> int {
    if (!joiningPeer->HasResponseReader()) return 8;

    auto* volatileState = const_cast<TVolatileState*>(raft->GetVolatileState());
    volatileState->CompactionSafeConfigurationTerm = state->CurrentTerm;
    volatileState->HasCompactionSafeInitialConfigurationBarrier = true;
    auto replacedLearner = makePeer("replaced-learner");
    if (server.ReplacePeerTarget(3, replacedLearner) != joiningPeer ||
        !joiningPeer->IsRetired() || !replacedLearner->HasResponseReader() || raft->IsVoter(3) ||
        !volatileState->HasCompactionSafeInitialConfigurationBarrier ||
        volatileState->CompactionSafeConfigurationTerm != state->CurrentTerm) return 14;
    joiningPeer = replacedLearner;

    // A replacement endpoint must not inherit replication or capability proof
    // established by the old transport, and must keep the configured voter role.
    volatileState->PeerCapabilities[2].InstallSnapshot = true;
    volatileState->MatchIndex[2] = 1;
    volatileState->CommitAckIndex[2] = 1;
    volatileState->CompactionSafeConfigurationIndex = 1;
    volatileState->CompactionSafeConfigurationTerm = state->CurrentTerm;
    auto oldVoter = std::dynamic_pointer_cast<TNode<TTlsSocket>>(peers.at(2));
    auto movedVoter = makePeer("moved-voter");
    if (!oldVoter || !oldVoter->HasResponseReader()) return 10;

    // A queue-budget rejection occurs before routing or Raft state changes.
    auto blockedReplacement = makePeer("blocked-replacement");
    blockedReplacement->Send(NewHoldedMessage<TCommandResponse>());
    bool replacementRejected = false;
    try {
        server.ReplacePeerTarget(2, blockedReplacement);
    } catch (const TNodeQueueFull&) {
        replacementRejected = true;
    }
    if (!replacementRejected || oldVoter->IsRetired() || !oldVoter->HasResponseReader() ||
        !raft->GetVolatileState()->PeerCapabilities.contains(2) ||
        !raft->GetVolatileState()->CommitAckIndex.contains(2)) return 13;

    if (server.ReplacePeerTarget(2, movedVoter) != oldVoter || !oldVoter->IsRetired() ||
        !movedVoter->HasResponseReader() || !raft->IsVoter(2) ||
        raft->GetVoterIds() != std::vector<uint32_t>({1, 2})) return 11;
    const auto* replacedState = raft->GetVolatileState();
    if (replacedState->PeerCapabilities.contains(2) || replacedState->MatchIndex.contains(2) ||
        replacedState->CommitAckIndex.contains(2) || replacedState->CompactionSafeConfigurationIndex ||
        replacedState->CompactionSafeConfigurationTerm ||
        replacedState->HasCompactionSafeInitialConfigurationBarrier) return 12;

    TConfigurationRecord addJoint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2}, {1, 2, 3}};
    auto addRequest = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TAppendEntriesRequest{.LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 2, .Nentries = 1});
    addRequest.InitPayload(1);
    addRequest.Payload[0] = EncodeConfigurationEntry(addJoint);
    raft->Process({}, std::move(addRequest));
    if (!raft->IsVoter(3)) return 2;
    bool jointVoterRetirementRejected = false;
    try {
        (void)server.UnregisterPeerTarget(3);
    } catch (const std::invalid_argument&) {
        jointVoterRetirementRejected = true;
    }
    if (!jointVoterRetirementRejected || joiningPeer->IsRetired() ||
        !joiningPeer->HasResponseReader() || !raft->IsVoter(3)) return 15;

    // Registering another endpoint invokes the production reconciliation path
    // while the server is serving, without a timer wait or socket traffic.
    auto unrelatedLearner = makePeer("unrelated-learner");
    server.RegisterPeerTarget(4, unrelatedLearner);
    if (!unrelatedLearner->HasResponseReader()) return 9;

    TConfigurationRecord addStable{EConfigurationPhase::Stable, 2, 1, 2, {1, 2}, {1, 2, 3}};
    TConfigurationRecord removeJoint{EConfigurationPhase::Joint, 2, 2, 2, {1, 2, 3}, {1, 2}};
    TConfigurationRecord removeStable{EConfigurationPhase::Stable, 2, 3, 2, {1, 2, 3}, {1, 2}};
    auto removeRequest = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 2,
            .LeaderCommit = 3 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 2, .Nentries = 2});
    removeRequest.InitPayload(2);
    removeRequest.Payload[0] = EncodeConfigurationEntry(addStable);
    removeRequest.Payload[1] = EncodeConfigurationEntry(removeJoint);
    raft->Process({}, std::move(removeRequest));
    if (!raft->IsVoter(3)) return 17;
    bool pendingRemovalRejected = false;
    try {
        (void)server.UnregisterPeerTarget(3);
    } catch (const std::invalid_argument&) {
        pendingRemovalRejected = true;
    }
    if (!pendingRemovalRejected || joiningPeer->IsRetired() ||
        !joiningPeer->HasResponseReader() || !raft->IsVoter(3)) return 16;

    auto finalizeRemoval = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TAppendEntriesRequest{.PrevLogIndex = 3, .PrevLogTerm = 2,
            .LeaderCommit = 4 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 2, .Nentries = 1});
    finalizeRemoval.InitPayload(1);
    finalizeRemoval.Payload[0] = EncodeConfigurationEntry(removeStable);
    raft->Process({}, std::move(finalizeRemoval));
    if (raft->IsVoter(3)) return 18;

    // Successful retirement proves the serving server started and tracked the
    // reader when peer 3 was promoted, then kept it until demotion completed.
    auto removed = server.UnregisterPeerTarget(3);
    if (removed != joiningPeer || !removed->IsRetired() ||
        raft->GetLearnerIds() != std::vector<uint32_t>({4})) return 4;

    // Reuse the peer ID before the retired endpoint's reader has necessarily
    // unwound. The replacement must get a fresh response reader when promoted.
    auto replacementPeer = makePeer("replacement-voter");
    server.RegisterPeerTarget(3, replacementPeer);
    TConfigurationRecord readdJoint{EConfigurationPhase::Joint, 2, 4, 2, {1, 2}, {1, 2, 3}};
    auto readdRequest = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TAppendEntriesRequest{.PrevLogIndex = 4, .PrevLogTerm = 2,
            .LeaderCommit = 5 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 2, .Nentries = 1});
    readdRequest.InitPayload(1);
    readdRequest.Payload[0] = EncodeConfigurationEntry(readdJoint);
    raft->Process({}, std::move(readdRequest));
    if (!raft->IsVoter(3)) return 5;

    // Reconciliation observes the replacement while it is in the active voter union.
    server.RegisterPeerTarget(5, makePeer("reconciliation-trigger"));
    TConfigurationRecord readdStable{EConfigurationPhase::Stable, 2, 5, 2, {1, 2}, {1, 2, 3}};
    TConfigurationRecord removeAgainJoint{EConfigurationPhase::Joint, 2, 6, 2, {1, 2, 3}, {1, 2}};
    TConfigurationRecord removeAgainStable{EConfigurationPhase::Stable, 2, 7, 2, {1, 2, 3}, {1, 2}};
    auto reuseRequest = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TAppendEntriesRequest{.PrevLogIndex = 5, .PrevLogTerm = 2,
            .LeaderCommit = 8 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 2, .Nentries = 3});
    reuseRequest.InitPayload(3);
    reuseRequest.Payload[0] = EncodeConfigurationEntry(readdStable);
    reuseRequest.Payload[1] = EncodeConfigurationEntry(removeAgainJoint);
    reuseRequest.Payload[2] = EncodeConfigurationEntry(removeAgainStable);
    raft->Process({}, std::move(reuseRequest));
    if (raft->IsVoter(3)) return 6;

    // The demoted replacement still has a reader, so unregister must retire it.
    server.RegisterPeerTarget(6, makePeer("reconciliation-trigger"));
    auto removedReplacement = server.UnregisterPeerTarget(3);
    if (removedReplacement != replacementPeer || !removedReplacement->IsRetired() ||
        raft->GetLearnerIds() != std::vector<uint32_t>({4, 5, 6})) return 7;
    return 0;
    });
}

TEST(ReadWrite, serving_server_retires_demoted_joint_voter_reader) {
    const auto dir = std::filesystem::temp_directory_path() /
        ("miniraft-serving-membership-reader-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const auto child = ::fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) _exit(RunServingServerMembershipReaderTest(dir));

    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
}
#endif
