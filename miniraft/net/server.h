#pragma once

#include <algorithm>
#ifdef __linux__
#include <pthread.h>
#endif
#include <exception>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <coroutine>
#include <cstring>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <charconv>
#include <limits>
#include <optional>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <coroio/all.hpp>
#include <miniraft/net/log_line.h>
#include <miniraft/net/retirable_ssl_socket.h>
#include <miniraft/net/worker_completion.h>

#include <miniraft/timesource.h>
#include <miniraft/messages.h>
#include <miniraft/memory_budget.h>
#include <miniraft/raft.h>
#include <miniraft/membership_reconciler.h>

namespace NNet::TDetail {
// Every registered peer is a replication target, including staged learners
// whose AppendEntries replies provide the catch-up proof needed for promotion.
// The started set prevents duplicate readers until that endpoint is removed.
template<class TPeerMap, class TStarted, class TStartReader>
void ReconcilePeerResponseReaders(const TPeerMap& peers,
        TStarted& started, TStartReader startReader) {
    for (const auto& [id, peer] : peers) {
        auto [entry, inserted] = started.insert(id);
        if (!inserted) continue;
        try {
            startReader(id, peer);
        } catch (...) {
            // A failed launch did not create a reader. Leave this peer
            // eligible for a later reconciliation attempt.
            started.erase(entry);
            throw;
        }
    }
}

template<class TReconcile>
bool TryPeerResponseReaderReconciliation(TReconcile&& reconcile) noexcept {
    try {
        std::forward<TReconcile>(reconcile)();
        return true;
    } catch (...) {
        return false;
    }
}

template<class TConnections, class TClose>
void ExpireIdleConnections(TConnections& connections, ITimeSource::Time now,
        std::chrono::milliseconds idleTimeout, TClose close) {
    for (auto it = connections.begin(); it != connections.end();) {
        if (now < it->second || now - it->second < idleTimeout || !close(it->first))
            ++it;
        else
            it = connections.erase(it);
    }
}

// The connection that has gone longest without a complete message, idle at
// least `minimumIdle`, among those `eligible` accepts; connections.end() if none.
template<typename TConnections, typename TEligible>
auto LeastRecentlyActive(TConnections& connections, ITimeSource::Time now,
        std::chrono::milliseconds minimumIdle, TEligible eligible) {
    auto best = connections.end();
    for (auto it = connections.begin(); it != connections.end(); ++it) {
        if (now < it->second || now - it->second < minimumIdle) continue;
        if (best != connections.end() && !(it->second < best->second)) continue;
        if (eligible(it->first)) best = it;
    }
    return best;
}
}

class TNodeQueueFull : public std::runtime_error {
public:
    TNodeQueueFull() : std::runtime_error("Outbound node queue limit exceeded") {}
};

class TRaftWorkerQueueFull : public std::runtime_error {
public:
    TRaftWorkerQueueFull() : std::runtime_error("Serialized Raft worker queue is full") { }
};

// The poller publishes its latest time into this view. RequestProcessor can
// then read time from its worker thread without calling a caller-supplied
// ITimeSource concurrently with the poller.
class TCachedTimeSource final : public ITimeSource {
public:
    explicit TCachedTimeSource(const std::shared_ptr<ITimeSource>& source)
        : Ticks(source->Now().time_since_epoch().count()) { }

    Time Now() override {
        return Time(Time::duration(Ticks.load(std::memory_order_acquire)));
    }

    void Publish(Time time) {
        Ticks.store(time.time_since_epoch().count(), std::memory_order_release);
    }

private:
    std::atomic<Time::duration::rep> Ticks;
};

// Executes stateful Raft work in FIFO order on one background thread. Futures
// are observed by poller coroutines; the worker never resumes a coroutine or
// calls the poller's non-thread-safe wakeup APIs. The optional afterJob callback
// runs on the worker once a job's future is ready, and must not throw.
//
// A job's captures (for example a connection's node, whose destructor closes
// its socket and updates the poller) must not be released on the worker, so
// the worker keeps finished jobs until the submitting thread calls
// ReleaseFinishedJobs; Submit does so too.
class TSerializedRaftWorker {
    static size_t ValidateQueueLimit(size_t maxQueuedJobs) {
        if (!maxQueuedJobs)
            throw std::invalid_argument("Serialized Raft worker queue limit must be positive");
        return maxQueuedJobs;
    }

public:
    explicit TSerializedRaftWorker(std::recursive_mutex& accessMutex,
            size_t maxQueuedJobs = 1024, std::function<void()> afterJob = {})
        : AccessMutex(accessMutex)
        , MaxQueuedJobs(ValidateQueueLimit(maxQueuedJobs))
        , AfterJob(std::move(afterJob))
        , Thread([this] {
#ifdef __linux__
            // Named for profilers and per-thread CPU (tools/bench/kv_write_bench.py --cpu).
            pthread_setname_np(pthread_self(), "raft-worker");
#endif
            Run();
        }) { }

    TSerializedRaftWorker(const TSerializedRaftWorker&) = delete;
    TSerializedRaftWorker& operator=(const TSerializedRaftWorker&) = delete;

    ~TSerializedRaftWorker() { Stop(); }

    template<typename TFunction>
    auto Submit(TFunction&& function) {
        using TResult = std::invoke_result_t<std::decay_t<TFunction>&>;
        ReleaseFinishedJobs();
        std::lock_guard lock(Mutex);
        if (Stopping) throw std::logic_error("Serialized Raft worker is stopping");
        if (Jobs.size() >= MaxQueuedJobs) throw TRaftWorkerQueueFull{};
        auto task = std::make_shared<std::packaged_task<TResult()>>(
            std::forward<TFunction>(function));
        auto future = task->get_future();
        Jobs.emplace_back([task] { (*task)(); });
        PendingJobs.fetch_add(1, std::memory_order_release);
        Condition.notify_one();
        return future;
    }

    size_t Pending() const { return PendingJobs.load(std::memory_order_acquire); }

    // Destroys finished jobs, and everything they captured, on the caller's
    // thread. Call it from the thread that owns the captured objects.
    void ReleaseFinishedJobs() {
        std::deque<std::function<void()>> finished;
        {
            std::lock_guard lock(Mutex);
            finished.swap(Finished);
        }
    }

    void WaitUntilIdle() const {
        if (Thread.get_id() == std::this_thread::get_id()) return;
        std::unique_lock lock(Mutex);
        Condition.wait(lock, [this] { return PendingJobs.load(std::memory_order_acquire) == 0; });
    }

    void Stop() noexcept {
        {
            std::lock_guard lock(Mutex);
            Stopping = true;
        }
        Condition.notify_all();
        std::lock_guard joinLock(JoinMutex);
        if (Thread.joinable()) Thread.join();
    }

private:
    void Run() noexcept {
        while (true) {
            std::function<void()> job;
            {
                std::unique_lock lock(Mutex);
                Condition.wait(lock, [this] { return Stopping || !Jobs.empty(); });
                if (Jobs.empty()) return;
                job = std::move(Jobs.front());
                Jobs.pop_front();
            }
            try {
                std::lock_guard lock(AccessMutex);
                job();
            } catch (...) {
                // packaged_task stores user exceptions in its future. This
                // catch protects the worker loop from infrastructure errors.
            }
            {
                // Pair the idle transition with WaitUntilIdle's predicate
                // check so a waiter cannot miss the transition to zero. The
                // finished job is handed back first, so it is never destroyed
                // on this thread.
                std::lock_guard lock(Mutex);
                Finished.push_back(std::move(job));
                PendingJobs.fetch_sub(1, std::memory_order_release);
            }
            Condition.notify_all();
            if (AfterJob) AfterJob();
        }
    }

    std::recursive_mutex& AccessMutex;
    const size_t MaxQueuedJobs;
    const std::function<void()> AfterJob;
    mutable std::mutex Mutex;
    std::mutex JoinMutex;
    mutable std::condition_variable Condition;
    std::deque<std::function<void()>> Jobs;
    std::deque<std::function<void()>> Finished;
    std::atomic<size_t> PendingJobs{0};
    bool Stopping = false;
    std::thread Thread;
};

// Destroys objects on the poller thread. A connection's TNode closes its socket
// and updates the poller in its destructor, so its last reference must not be
// dropped on the Raft worker, yet request-processor state on the worker (a
// pending forwarded reply, for example) can hold it. Nodes the server creates
// use Retire as their deleter: off the poller thread it queues the deletion,
// and the poller thread runs it in Release.
class TNodeGraveyard {
public:
    explicit TNodeGraveyard(std::thread::id pollerThread = std::this_thread::get_id())
        : PollerThread(pollerThread) { }
    TNodeGraveyard(const TNodeGraveyard&) = delete;
    TNodeGraveyard& operator=(const TNodeGraveyard&) = delete;
    ~TNodeGraveyard() { Release(); }

    template<typename T>
    void Retire(T* object) {
        if (std::this_thread::get_id() == PollerThread) {
            delete object;
            return;
        }
        std::lock_guard lock(Mutex);
        Pending.emplace_back([object] { delete object; });
    }
    // Call on the poller thread.
    void Release() {
        std::vector<std::function<void()>> pending;
        {
            std::lock_guard lock(Mutex);
            pending.swap(Pending);
        }
        for (auto& destroy : pending) destroy();
    }
    size_t PendingCount() const {
        std::lock_guard lock(Mutex);
        return Pending.size();
    }

private:
    const std::thread::id PollerThread;
    mutable std::mutex Mutex;
    std::vector<std::function<void()>> Pending;
};

struct TOutboundQueueLimits {
    size_t MaxMessages = 4096;
    // Bounds retained frame capacity and payload-holder arrays, not wire length alone.
    uint64_t MaxBytes = 256ULL * 1024 * 1024;
};

// Shared by a server's peer nodes so per-peer limits cannot multiply without
// bound as the cluster grows. A local budget can also reserve against a
// process-wide aggregate. Aggregates must be root budgets (without an aggregate
// of their own). A replacement reserves its new usage atomically with releasing
// the superseded message usage.
class TOutboundQueueBudget {
public:
    explicit TOutboundQueueBudget(TOutboundQueueLimits limits = {},
            std::shared_ptr<TOutboundQueueBudget> aggregate = {},
            std::shared_ptr<TProcessMemoryBudget> processBudget = {})
        : Limits(limits)
        , Aggregate(std::move(aggregate))
        , ProcessBudget(std::move(processBudget)) {
        if (Aggregate && Aggregate->Aggregate)
            throw std::invalid_argument("Outbound queue aggregate must be a root budget");
        if (Aggregate && ProcessBudget)
            throw std::invalid_argument("Outbound queue budget cannot use two aggregate roots");
    }

    ~TOutboundQueueBudget() {
        if (Aggregate) {
            std::lock_guard lock(Mutex);
            Aggregate->Release(UsedMessages, UsedBytes);
        } else if (ProcessBudget) {
            std::lock_guard lock(Mutex);
            ProcessBudget->Release(EProcessMemoryCategory::OutboundQueue,
                UsedMessages, UsedBytes);
        }
    }

    static std::shared_ptr<TOutboundQueueBudget> DefaultProcessBudget() {
        // Leave room for several servers at their existing per-server defaults
        // while preventing an unbounded multiplication across server instances.
        static auto budget = std::make_shared<TOutboundQueueBudget>(
            TOutboundQueueLimits{16 * 1024, 512ULL * 1024 * 1024},
            std::shared_ptr<TOutboundQueueBudget>{},
            TProcessMemoryBudget::DefaultProcessBudget());
        return budget;
    }

    std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget() const {
        std::lock_guard lock(Mutex);
        if (ProcessBudget) return ProcessBudget;
        return Aggregate ? Aggregate->ProcessMemoryBudget() : nullptr;
    }

    // Root budgets can be attached after construction for compatibility with
    // callers that created their aggregate before process-wide accounting was
    // available. Existing reservations are imported as one atomic replacement.
    bool BindProcessMemoryBudget(std::shared_ptr<TProcessMemoryBudget> processBudget) {
        if (!processBudget) return false;
        std::lock_guard lock(Mutex);
        if (Aggregate)
            throw std::logic_error("Only an outbound queue root can bind a process budget");
        if (ProcessBudget) return ProcessBudget == processBudget;
        if (!processBudget->TryReplace(EProcessMemoryCategory::OutboundQueue,
                0, 0, UsedMessages, UsedBytes))
            return false;
        ProcessBudget = std::move(processBudget);
        return true;
    }

    bool TryReplace(size_t oldMessages, uint64_t oldBytes,
            size_t newMessages, uint64_t newBytes) {
        std::lock_guard lock(Mutex);
        if (oldMessages > UsedMessages || oldBytes > UsedBytes)
            throw std::logic_error("Aggregate outbound queue accounting underflow");
        const auto retainedMessages = UsedMessages - oldMessages;
        const auto retainedBytes = UsedBytes - oldBytes;
        if (retainedMessages > Limits.MaxMessages || retainedBytes > Limits.MaxBytes ||
            newMessages > Limits.MaxMessages - retainedMessages ||
            newBytes > Limits.MaxBytes - retainedBytes)
            return false;
        if (Aggregate && !Aggregate->TryReplace(
                oldMessages, oldBytes, newMessages, newBytes))
            return false;
        if (ProcessBudget && !ProcessBudget->TryReplace(
                EProcessMemoryCategory::OutboundQueue,
                oldMessages, oldBytes, newMessages, newBytes))
            return false;
        UsedMessages = retainedMessages + newMessages;
        UsedBytes = retainedBytes + newBytes;
        return true;
    }

    void Release(size_t messages, uint64_t bytes) noexcept {
        std::lock_guard lock(Mutex);
        if (messages > UsedMessages || bytes > UsedBytes) std::terminate();
        if (Aggregate) Aggregate->Release(messages, bytes);
        else if (ProcessBudget)
            ProcessBudget->Release(EProcessMemoryCategory::OutboundQueue, messages, bytes);
        UsedMessages -= messages;
        UsedBytes -= bytes;
    }

private:
    const TOutboundQueueLimits Limits;
    const std::shared_ptr<TOutboundQueueBudget> Aggregate;
    std::shared_ptr<TProcessMemoryBudget> ProcessBudget;
    mutable std::mutex Mutex;
    size_t UsedMessages = 0;
    uint64_t UsedBytes = 0;
};

struct TInboundMessageBudgetLimits {
    uint64_t MaxBytes = 256ULL * 1024 * 1024;
    size_t MaxConnections = 1024;
    std::chrono::milliseconds ConnectionIdleTimeout = std::chrono::seconds(60);
    // At most this much of MaxBytes is held by frames from connections that are
    // not authenticated peers: the client-only listener, and connections without
    // a peer identity when the server has a resolver. The rest stays free for
    // authenticated peers. Without a resolver every connection counts as a peer.
    uint64_t MaxUntrustedBytes = 128ULL * 1024 * 1024;
    // When all MaxConnections are taken, the server closes the connection that
    // has gone longest without a complete message, if that is at least this
    // long, and accepts the newcomer instead of refusing it. Authenticated peers
    // are never closed this way.
    std::chrono::milliseconds EvictionMinimumIdle = std::chrono::seconds(1);
};

// Bounds serialized frame storage and AppendEntries payload-holder arrays while
// the decoded messages remain alive. Per-server limits can reserve against a
// process-wide inbound-network aggregate; this is not a general allocator cap.
class TInboundMessageBudget : public std::enable_shared_from_this<TInboundMessageBudget> {
    class TConnectionReservation {
    public:
        explicit TConnectionReservation(std::shared_ptr<TInboundMessageBudget> budget)
            : Budget(std::move(budget)) { }
        ~TConnectionReservation() { Budget->ReleaseConnection(); }
    private:
        std::shared_ptr<TInboundMessageBudget> Budget;
    };

    class TReservation {
    public:
        TReservation(std::shared_ptr<TInboundMessageBudget> budget, uint64_t bytes, bool untrusted)
            : Budget(std::move(budget)), Bytes(bytes), Untrusted(untrusted) { }
        ~TReservation() { Budget->Release(Bytes, Untrusted); }
    private:
        std::shared_ptr<TInboundMessageBudget> Budget;
        uint64_t Bytes;
        bool Untrusted;
    };

public:
    explicit TInboundMessageBudget(TInboundMessageBudgetLimits limits = {},
            std::shared_ptr<TInboundMessageBudget> aggregate = {},
            std::shared_ptr<TProcessMemoryBudget> processBudget = {})
        : Limits(limits)
        , Aggregate(std::move(aggregate))
        , ProcessBudget(std::move(processBudget)) {
        if (Limits.ConnectionIdleTimeout.count() < 0)
            throw std::invalid_argument("Inbound connection idle timeout cannot be negative");
        if (Limits.EvictionMinimumIdle.count() < 0)
            throw std::invalid_argument("Inbound connection eviction idle time cannot be negative");
        if (Aggregate && Aggregate->Aggregate)
            throw std::invalid_argument("Inbound message aggregate must be a root budget");
        if (Aggregate && ProcessBudget)
            throw std::invalid_argument("Inbound message budget cannot use two aggregate roots");
    }

    static std::shared_ptr<TInboundMessageBudget> DefaultProcessBudget() {
        static auto budget = std::make_shared<TInboundMessageBudget>(
            TInboundMessageBudgetLimits{512ULL * 1024 * 1024, SIZE_MAX,
                std::chrono::seconds(60)},
            std::shared_ptr<TInboundMessageBudget>{},
            TProcessMemoryBudget::DefaultProcessBudget());
        return budget;
    }

    std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget() const {
        std::lock_guard lock(Mutex);
        if (ProcessBudget) return ProcessBudget;
        return Aggregate ? Aggregate->ProcessMemoryBudget() : nullptr;
    }

    bool BindProcessMemoryBudget(std::shared_ptr<TProcessMemoryBudget> processBudget) {
        if (!processBudget) return false;
        std::lock_guard lock(Mutex);
        if (Aggregate)
            throw std::logic_error("Only an inbound message root can bind a process budget");
        if (ProcessBudget) return ProcessBudget == processBudget;
        if (!processBudget->TryReplace(EProcessMemoryCategory::InboundNetwork,
                0, 0, 0, UsedBytes))
            return false;
        ProcessBudget = std::move(processBudget);
        return true;
    }

    // `headroom`: connections being closed to make room, still counted until
    // they unwind; each may be replaced at once.
    std::shared_ptr<void> TryReserveConnection(size_t headroom = 0) {
        {
            std::lock_guard lock(Mutex);
            if (ActiveConnections >= Limits.MaxConnections + headroom) return {};
            ++ActiveConnections;
        }
        try {
            return std::make_shared<TConnectionReservation>(shared_from_this());
        } catch (...) {
            ReleaseConnection();
            throw;
        }
    }

    std::chrono::milliseconds ConnectionIdleTimeout() const {
        return Limits.ConnectionIdleTimeout;
    }

    std::chrono::milliseconds EvictionMinimumIdle() const {
        return Limits.EvictionMinimumIdle;
    }

    std::shared_ptr<void> TryReserve(uint64_t bytes, bool untrusted = false) {
        if (!bytes) return {};
        if (!TryReserveBytes(bytes, untrusted)) return {};
        try {
            return std::make_shared<TReservation>(shared_from_this(), bytes, untrusted);
        } catch (...) {
            Release(bytes, untrusted);
            throw;
        }
    }

private:
    bool TryReserveBytes(uint64_t bytes, bool untrusted = false) {
        std::lock_guard lock(Mutex);
        if (UsedBytes > Limits.MaxBytes || bytes > Limits.MaxBytes - UsedBytes)
            return false;
        const auto untrustedLimit = std::min(Limits.MaxUntrustedBytes, Limits.MaxBytes);
        if (untrusted && (UntrustedBytes > untrustedLimit || bytes > untrustedLimit - UntrustedBytes))
            return false;
        if (Aggregate && !Aggregate->TryReserveBytes(bytes)) return false;
        if (ProcessBudget && !ProcessBudget->TryReplace(
                EProcessMemoryCategory::InboundNetwork, 0, 0, 0, bytes))
            return false;
        UsedBytes += bytes;
        if (untrusted) UntrustedBytes += bytes;
        return true;
    }

    void ReleaseConnection() noexcept {
        std::lock_guard lock(Mutex);
        if (!ActiveConnections) std::terminate();
        --ActiveConnections;
    }

    void Release(uint64_t bytes, bool untrusted = false) noexcept {
        std::lock_guard lock(Mutex);
        if (bytes > UsedBytes || (untrusted && bytes > UntrustedBytes)) std::terminate();
        UsedBytes -= bytes;
        if (untrusted) UntrustedBytes -= bytes;
        if (Aggregate) Aggregate->Release(bytes);
        else if (ProcessBudget)
            ProcessBudget->Release(EProcessMemoryCategory::InboundNetwork, 0, bytes);
    }

    const TInboundMessageBudgetLimits Limits;
    const std::shared_ptr<TInboundMessageBudget> Aggregate;
    std::shared_ptr<TProcessMemoryBudget> ProcessBudget;
    mutable std::mutex Mutex;
    uint64_t UsedBytes = 0;
    uint64_t UntrustedBytes = 0;
    size_t ActiveConnections = 0;
};

template<typename TSocket>
class TMessageReader {
public:
    // `untrusted`, when given, is asked once per message after its header has
    // arrived (a TLS peer's certificate is known by then) and says whether the
    // message counts against the budget's untrusted share.
    TMessageReader(TSocket& socket, TMessageLimits limits = {},
            std::shared_ptr<TInboundMessageBudget> budget = {},
            std::function<bool()> untrusted = {})
        : Socket(socket), Limits(limits), Budget(std::move(budget)), Untrusted(std::move(untrusted)) {
        ValidateMessageLimits(Limits);
    }

    NNet::TValueTask<TMessageHolder<TMessage>> Read() {
        if (Failed) throw TMessageError("Cannot reuse a failed frame reader");
        try {
            uint64_t remaining = Limits.MaxBatchBytes;
            co_return co_await ReadFrame(false, remaining);
        } catch (...) {
            Failed = true;
            throw;
        }
    }

    // A frame's buffer starts at this size and doubles as its bytes arrive, so a
    // connection that sends only a header holds this much, not what it claims.
    static constexpr uint64_t InitialFrameBytes = 64 * 1024;

private:
    std::shared_ptr<void> Reserve(uint64_t bytes) {
        if (!Budget || !bytes) return {};
        auto reservation = Budget->TryReserve(bytes, UntrustedMessage);
        if (!reservation) throw TMessageError("Aggregate inbound message byte limit exceeded");
        return reservation;
    }

    NNet::TValueTask<TMessageHolder<TMessage>> ReadFrame(bool logOnly, uint64_t& remaining) {
        TMessage header;
        co_await NNet::TByteReader(Socket).Read(&header, sizeof(header));
        if (!logOnly) UntrustedMessage = Untrusted && Untrusted();
        ValidateMessageHeader(header.Type, header.Len, Limits);
        if (logOnly && header.Type != uint32_t(EMessageType::LOG_ENTRY))
            throw TMessageError("AppendEntries children must be log entries");
        if (header.Len > remaining) throw TMessageError("Message batch exceeds byte limit");
        remaining -= header.Len;
        // Reserve and allocate as the body arrives. The reservations add up to
        // the buffer's size; the old buffer is freed right after each copy.
        std::vector<std::shared_ptr<void>> reservations;
        uint64_t capacity = std::min<uint64_t>(header.Len, InitialFrameBytes);
        if (auto reservation = Reserve(capacity)) reservations.push_back(std::move(reservation));
        std::unique_ptr<char[]> data(new char[capacity]);
        std::memcpy(data.get(), &header, sizeof(header));
        uint64_t received = sizeof(header);
        while (true) {
            co_await NNet::TByteReader(Socket).Read(data.get() + received, capacity - received);
            received = capacity;
            if (received == header.Len) break;
            const auto next = std::min<uint64_t>(header.Len, capacity * 2);
            if (auto reservation = Reserve(next - capacity)) reservations.push_back(std::move(reservation));
            std::unique_ptr<char[]> grown(new char[next]);
            std::memcpy(grown.get(), data.get(), received);
            data = std::move(grown);
            capacity = next;
        }
        auto* rawMessage = std::launder(reinterpret_cast<TMessage*>(data.get()));
        auto rawData = std::shared_ptr<char[]>(data.release(),
            [reservations = std::move(reservations)](char* bytes) {
                (void)reservations;
                delete[] bytes;
            });
        TMessageHolder<TMessage> message(rawMessage, rawData, 0, {}, header.Len);
        if (header.Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
            const auto count = message.template Cast<TAppendEntriesRequest>()->Nentries;
            if (count > Limits.MaxEntries || uint64_t(count) * sizeof(TLogEntry) > remaining)
                throw TMessageError("AppendEntries count exceeds limits");
            const auto payloadBytes = uint64_t(count) * sizeof(TMessageHolder<TMessage>);
            message.InitPayload(count, Reserve(payloadBytes));
            for (uint32_t i = 0; i < count; ++i)
                message.Payload[i] = co_await ReadFrame(true, remaining);
        }
        co_return message;
    }
    TSocket& Socket;
    TMessageLimits Limits;
    std::shared_ptr<TInboundMessageBudget> Budget;
    std::function<bool()> Untrusted;
    bool UntrustedMessage = false;
    bool Failed = false;
};

template<typename TSocket>
class TMessageWriter {
public:
    TMessageWriter(TSocket& socket, TMessageLimits limits = {})
        : Socket(socket), Limits(limits) { ValidateMessageLimits(Limits); }

    NNet::TValueTask<void> Write(TMessageHolder<TMessage> message) {
        ValidateMessageTree(message, Limits);
        co_await NNet::TByteWriter(Socket).Write(message.Mes, message->Len);
        for (uint32_t i = 0; i < message.PayloadSize; ++i)
            co_await Write(message.Payload[i]);
    }
private:
    TSocket& Socket;
    TMessageLimits Limits;
};

struct THost {
    std::string Address;
    int Port = 0;
    uint32_t Id = 0;

    THost() { }

    operator bool() const {
        return !!Id;
    }

    THost(const std::string& str) {
        const std::string_view input(str);
        size_t addressBegin = 0;
        size_t addressEnd = 0;
        size_t portBegin = 0;
        size_t portEnd = 0;
        size_t idBegin = 0;
        const bool bracketedAddress = !input.empty() && input.front() == '[';

        if (bracketedAddress) {
            const auto close = input.find(']');
            if (close == std::string_view::npos || close == 1 || close + 1 >= input.size() ||
                input[close + 1] != ':')
                throw std::invalid_argument("Invalid bracketed node address");
            addressBegin = 1;
            addressEnd = close;
            portBegin = close + 2;
            portEnd = input.find(':', portBegin);
            if (portEnd == std::string_view::npos || input.find(':', portEnd + 1) != std::string_view::npos)
                throw std::invalid_argument("Node endpoint must be address:port:id");
            idBegin = portEnd + 1;
        } else {
            addressEnd = input.find(':');
            if (addressEnd == std::string_view::npos || addressEnd == 0)
                throw std::invalid_argument("Node endpoint must be address:port:id");
            portBegin = addressEnd + 1;
            portEnd = input.find(':', portBegin);
            if (portEnd == std::string_view::npos || input.find(':', portEnd + 1) != std::string_view::npos)
                throw std::invalid_argument("Node endpoint must be address:port:id");
            idBegin = portEnd + 1;
        }

        const auto address = input.substr(addressBegin, addressEnd - addressBegin);
        const auto port = input.substr(portBegin, portEnd - portBegin);
        const auto id = input.substr(idBegin);
        uint32_t parsedPort = 0;
        const auto parsedPortResult = std::from_chars(port.data(), port.data() + port.size(), parsedPort);
        const auto parsedIdResult = std::from_chars(id.data(), id.data() + id.size(), Id);
        if (address.empty() || parsedPortResult.ec != std::errc{} ||
            parsedPortResult.ptr != port.data() + port.size() || parsedPort == 0 || parsedPort > 65535 ||
            parsedIdResult.ec != std::errc{} || parsedIdResult.ptr != id.data() + id.size() || !Id)
            throw std::invalid_argument("Invalid node address, port, or ID");
        if (bracketedAddress && address.find(':') == std::string_view::npos)
            throw std::invalid_argument("Bracketed node address must be an IPv6 literal");
        (void)NNet::THostPort(std::string(address), static_cast<int>(parsedPort));
        Address.assign(address);
        Port = static_cast<int>(parsedPort);
    }

    void DebugPrint() const {
        NNet::TLogLine() << "Addr: '" << Address << "'\n";
        NNet::TLogLine() << "Port: " << Port << "\n";
        NNet::TLogLine() << "Id: " << Id << "\n";
    }
};

template<typename TSocket>
class TNode: public INode, public ISnapshotTransferResumeNode {
public:
    using TPeerIdentityResolver = std::function<std::optional<uint32_t>(const TSocket&)>;
    static constexpr size_t MaxQueuedDataMessages = 128;
    static constexpr uint64_t MaxQueuedDataBytes = 16 * 1024 * 1024;
    // Accepted connections queue replies, and a whole admission window of them
    // (1,024 requests by default) can come due before any is written.
    static constexpr size_t MaxQueuedReplyMessages = 4096;
    // Four pending control messages; queued retries are coalesced by traffic
    // class. Empty AppendEntries and snapshot chunks share the replication
    // class; AppendEntries with entries are windowed (EQueueClass::AppendWindow).
    static constexpr size_t MaxQueuedRaftMessages = 4;
    // At least TLogLimits::SnapshotTransferWindow (128 by default): a leader
    // sends its whole window at once. Also bounds queued AppendEntries batches.
    static constexpr size_t MaxQueuedWindowMessages = 256;
    static constexpr uint64_t MaxQueuedRaftBytes = 64 * 1024 * 1024 + 4096;

    TNode(const std::function<TSocket(const NNet::TAddress&)> factory, const std::string& name, NNet::TAddress address, const std::shared_ptr<ITimeSource>& ts)
        : Name(name)
        , Address(address)
        , TimeSource(ts)
        , SocketFactory(factory)
    { }

    TNode(const std::string& name, TSocket socket, const std::shared_ptr<ITimeSource>& ts)
        : Name(name)
        , Socket(std::move(socket))
        , Connected(true)
        , TimeSource(ts)
    { }

    // "ip:port" of an outbound node, or an empty string for an accepted connection.
    std::string AddressText() const { return Address ? Address->ToString() : std::string(); }

    ~TNode() {
        // Completed suspended tasks own their coroutine frames until destroyed.
        // The server normally reaps them from Drain(), but standalone nodes can
        // be destroyed after their final drain without another poller turn.
        if (Drainer && Drainer.done()) { Drainer.destroy(); Drainer = {}; }
        if (Connector && Connector.done()) { Connector.destroy(); Connector = {}; }
        std::lock_guard lock(QueueMutex);
        if (const auto& budget = QueueBudget)
            budget->Release(PendingMessageCountLocked(), PendingMessageBytesLocked());
    }

    void Send(TMessageHolder<TMessage> message) override;
    bool TrySend(TMessageHolder<TMessage> message) override;
    void Drain() override;
    // Called after a failed outbound read, once its reader has unwound. A stale
    // reader cannot disconnect a newer connection or its pending connector.
    void Disconnect() { Disconnect(ConnectionGeneration); }
    void Disconnect(uint64_t generation);
    void Retire();
    // Returns true only when this call attached the budget. Reattaching the
    // same budget is harmless; switching budgets requires a prior detach.
    bool AttachQueueBudget(const std::shared_ptr<TOutboundQueueBudget>& budget) {
        if (!budget) throw std::invalid_argument("Outbound queue budget is null");
        std::lock_guard lock(QueueMutex);
        const auto& attachedBudget = QueueBudget;
        if (attachedBudget == budget) return false;
        if (attachedBudget) throw std::logic_error("Node already has an outbound queue budget");
        if (!budget->TryReplace(0, 0, PendingMessageCountLocked(), PendingMessageBytesLocked()))
            throw TNodeQueueFull{};
        QueueBudget = budget;
        return true;
    }
    void DetachQueueBudget(const std::shared_ptr<TOutboundQueueBudget>& budget) noexcept {
        std::lock_guard lock(QueueMutex);
        const auto& attachedBudget = QueueBudget;
        if (!budget || attachedBudget != budget) return;
        attachedBudget->Release(PendingMessageCountLocked(), PendingMessageBytesLocked());
        QueueBudget.reset();
    }
    bool SupportsRetirement() const {
        if constexpr (requires(TSocket& socket) { socket.SupportsRetirement(); }) {
            if (Socket.SupportsRetirement()) return true;
        } else if constexpr (requires(TSocket& socket) { { socket.Shutdown() } noexcept; }) {
            return true;
        } else if constexpr (requires(TSocket& socket) { socket.Fd(); }) {
            if (Socket.Fd() >= 0) return true;
        }
        // A disconnected endpoint with no live writer or connector has no
        // socket operation to interrupt; an idle response reader will exit
        // when its retry timer observes Retired.
        return !Connected && (!Drainer || Drainer.done()) && (!Connector || Connector.done());
    }
    bool IsRetired() const { return Retired; }
    bool HasResponseReader() const { return ResponseReaderActive; }
    void MarkResponseReaderStarted() { ResponseReaderActive = true; }
    void MarkResponseReaderStopped() { ResponseReaderActive = false; }
    bool RetirementComplete() const { return Retired && RetiredCleaned; }
    uint64_t GetConnectionGeneration() const { return ConnectionGeneration; }
    bool IsConnected() { return Connected; }
    bool SupportsExtendedForwarding() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::ExtendedForwarding);
    }
    bool SupportsSessionizedForwarding() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SessionizedForwarding);
    }
    bool SupportsSnapshotTransferManifest() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SnapshotTransferManifest);
    }
    bool SupportsSnapshotTransferResume() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SnapshotTransferResume);
    }
    bool SupportsDurableSnapshotTransferResume() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SnapshotTransferDurableResume);
    }
    bool SupportsSnapshotTransferWindow() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SnapshotTransferWindow);
    }
    bool SupportsSnapshotTransferLarge() const override {
        return Connected && !CapabilityNegotiating &&
            (PeerFeatures & TPeerCapabilitiesRequest::SnapshotTransferLarge);
    }
    // Pending: no connection, a probe in flight, or a legacy fallback to a
    // known peer, which is reprobed shortly. A legacy fallback to any other
    // peer is known to be legacy, so the leader sends it legacy chunks.
    bool SnapshotTransferCapabilitiesPending() const override {
        return !Retired && (!Connected || CapabilityNegotiating ||
            (LegacyFallback && KnownProbingPeer(TimeSource->Now())));
    }
    // The peer answered a probe, no probe has since timed out on a live
    // connection, and its probes have not been failing for long. A probe that
    // fails with its connection is no evidence either way (an outage and an
    // old peer closing it look the same), so this memory is bounded in time.
    bool KnownProbingPeer(ITimeSource::Time now) const {
        if (!PeerAnsweredProbe) return false;
        const auto failing = ProbeFailingSince.load();
        if (failing == NoProbeFailure) return true;
        const auto since = ITimeSource::Time(ITimeSource::Time::duration(failing));
        return now >= since && now - since < KnownPeerProbeMemory;
    }
    static constexpr auto KnownPeerProbeMemory = std::chrono::seconds(60);
    // When the current outbound connection completed (DoConnect).
    std::chrono::steady_clock::time_point GetConnectedAt() const { return ConnectedAt; }
    // Since when the peer silence check gives this connection its full
    // timeout: its connect, or a later timeout of its capability probe. A
    // peer that was stopped or is working through a backlog can answer the
    // probe late, and resetting the connection then would only repeat the
    // probe; a connection that never answers is reset one timeout after it.
    std::chrono::steady_clock::time_point SilenceGraceStart() const {
        return TimedOutCapabilityGeneration && TimedOutCapabilityGeneration == ConnectionGeneration
            ? std::max(ConnectedAt, ProbeTimedOutAt) : ConnectedAt;
    }
    static long long MonotonicMs(std::chrono::steady_clock::time_point at = std::chrono::steady_clock::now()) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(at.time_since_epoch()).count();
    }
    static long long ElapsedMs(std::chrono::steady_clock::time_point since) {
        return since == std::chrono::steady_clock::time_point{} ? -1
            : MonotonicMs() - MonotonicMs(since);
    }
    bool IsCapabilityNegotiating() const { return CapabilityNegotiating; }
    // Lets the server judge an inbound connection by its socket (for example
    // its remote address or TLS certificate).
    template<typename TPredicate>
    bool SocketSatisfies(const TPredicate& predicate) const { return predicate(Socket); }
    void ValidateExpectedPeerIdentity(uint32_t peerId,
            const TPeerIdentityResolver& resolver) const {
        if (!Connected) return;
        const auto authenticatedId = resolver(Socket);
        if (!authenticatedId || *authenticatedId != peerId)
            throw std::invalid_argument("Connected peer identity does not match configured node ID");
    }
    void SetExpectedPeerIdentity(uint32_t peerId,
            std::shared_ptr<const TPeerIdentityResolver> resolver) noexcept {
        ExpectedPeerId = peerId;
        OutboundPeerIdentityResolver = std::move(resolver);
    }
    // knownPeerFallback bounds a legacy-fallback connection to a peer that
    // has answered a probe: its failed probe was almost surely a fault, and
    // the connection carries no forwarding or snapshot ranges.
    bool ExpireCapabilityNegotiation(
            ITimeSource::Time now, ITimeSource::Time::duration timeout,
            std::optional<ITimeSource::Time::duration> knownPeerFallback = std::nullopt) {
        if (timeout <= ITimeSource::Time::duration::zero() ||
                (knownPeerFallback && *knownPeerFallback <= ITimeSource::Time::duration::zero()))
            throw std::invalid_argument("Capability negotiation timeout must be positive");
        const auto fallback = KnownProbingPeer(now) && knownPeerFallback
            ? std::min(timeout, *knownPeerFallback) : timeout;
        if (LegacyFallback && Connected && !Retired && now >= LegacyFallbackStarted &&
                now - LegacyFallbackStarted >= fallback) {
            // A failed negotiation made this connection skip its probe. That is
            // usually a fault (the peer was down, paused or partitioned), not an
            // old peer, and the connection would otherwise stay without
            // sessionized forwarding for its whole life. Shut it down: its reader
            // fails, and the reconnect probes again.
            NNet::TLogLine() << "Legacy fallback to " << Name << " on connection " << ConnectionGeneration
                << " ended after " << ElapsedMs(LegacyFallbackSince) << " ms; reconnecting to probe, at "
                << MonotonicMs() << " ms monotonic\n";
            LegacyFallback = false;
            ShutdownSocket();
            return false;
        }
        if (!CapabilityNegotiating || now < CapabilityNegotiationStarted ||
            now - CapabilityNegotiationStarted < timeout)
            return false;

        TimedOutCapabilityGeneration = ConnectionGeneration;
        ProbeTimedOutAt = std::chrono::steady_clock::now();
        NNet::TLogLine() << "Capability probe to " << Name << " timed out on connection " << ConnectionGeneration
            << " after " << ElapsedMs(ProbeSentAt) << " ms (" << (Connected ? "connected" : "not connected")
            << "), at " << MonotonicMs() << " ms monotonic\n";
        // A live connection whose peer ignores the probe: it may be an old
        // binary, or one that was stopped or is working through a backlog. A
        // peer that answered a probe before stays known for
        // KnownPeerProbeMemory after its probes start failing (recorded by
        // FailCapabilityNegotiation), so its legacy fallback is reprobed
        // shortly; once that memory runs out it is treated as old, and its
        // fallback gets the full timeout.
        FailCapabilityNegotiation(ConnectionGeneration, false);
        // A probe write can also be suspended. Interrupt that writer so the
        // connector can retry without a probe; a completed connection can keep
        // carrying ordinary Raft traffic while its response reader waits.
        if (!Connected) ShutdownSocket();
        return true;
    }
    bool CompleteCapabilityNegotiation(
            const TMessageHolder<TPeerCapabilitiesResponse>& response, uint64_t generation) {
        const bool currentNegotiation = CapabilityNegotiating && generation == ConnectionGeneration;
        const bool lateNegotiation = !CapabilityNegotiating &&
            TimedOutCapabilityGeneration == generation && generation == ConnectionGeneration && Connected;
        if ((!currentNegotiation && !lateNegotiation) ||
            response->ConnectionId != generation || response->Reserved != 0 ||
            response->Version > TPeerCapabilitiesRequest::CurrentVersion ||
            (!response->Version && response->Features) ||
            (response->Features & ~(TPeerCapabilitiesRequest::ExtendedForwarding |
                TPeerCapabilitiesRequest::SessionizedForwarding |
                TPeerCapabilitiesRequest::SnapshotTransferManifest |
                TPeerCapabilitiesRequest::SnapshotTransferResume |
                TPeerCapabilitiesRequest::SnapshotTransferDurableResume |
                TPeerCapabilitiesRequest::SnapshotTransferWindow |
                TPeerCapabilitiesRequest::SnapshotTransferLarge)))
            return false;
        PeerFeatures = response->Version == TPeerCapabilitiesRequest::CurrentVersion
            ? response->Features : 0;
        NNet::TLogLine() << "Capability probe to " << Name << " answered on connection " << generation
            << " after " << ElapsedMs(ProbeSentAt) << " ms" << (lateNegotiation ? " (after its timeout)" : "")
            << ", at " << MonotonicMs() << " ms monotonic\n";
        PeerAnsweredProbe = true;
        ProbeFailingSince = NoProbeFailure;
        CapabilityNegotiating = false;
        CapabilityNegotiationStarted = {};
        TimedOutCapabilityGeneration = 0;
        SkipNextCapabilityProbe = false;
        DropUnsupportedForwardingMessages();
        return true;
    }
    // Shut down this live outbound connection because it has gone silent for
    // `silent` (TRaftServer::SetPeerSilenceTimeout): its peer, a voter, has
    // answered nothing, or, when `toLeader`, this follower's leader keeps
    // missing its answers. Its reader then fails and the connector dials
    // again, as after any other failure. Returns whether it did.
    bool ResetSilentConnection(std::chrono::milliseconds silent, bool toLeader = false) {
        if (!Address || Retired || !Connected) return false;
        NNet::TLogLine line;
        if (toLeader)
            line << "Leader " << Name << " has missed this node's answers for " << silent.count() << " ms or more";
        else
            line << "Peer " << Name << " answered nothing for " << silent.count() << " ms or more";
        line << " while connection " << ConnectionGeneration << " stayed up; reconnecting, at "
            << MonotonicMs() << " ms monotonic\n";
        ShutdownSocket();
        return true;
    }
    void FailCapabilityNegotiation(uint64_t generation, bool logFailure = true) {
        if (!CapabilityNegotiating || generation != ConnectionGeneration) return;
        if (logFailure)
            NNet::TLogLine() << "Capability probe to " << Name << " failed with connection " << generation
                << " after " << ElapsedMs(ProbeSentAt) << " ms, at " << MonotonicMs() << " ms monotonic\n";
        if (PeerAnsweredProbe && ProbeFailingSince == NoProbeFailure)
            ProbeFailingSince = TimeSource->Now().time_since_epoch().count();
        PeerFeatures = 0;
        CapabilityNegotiating = false;
        CapabilityNegotiationStarted = {};
        SkipNextCapabilityProbe = true;
        DiscardForwardedCommands();
    }
    TSocket& Sock() {
        return Socket;
    }

private:
    // Raft classes keep only their newest message, except the windowed ones
    // (SnapshotWindow, AppendWindow): their messages are all delivered, in
    // order, up to MaxQueuedWindowMessages.
    enum class EQueueClass : uint8_t {
        Client, Vote, Replication, TimeoutNow, ConfigurationBarrier, SnapshotWindow,
        // AppendEntries carrying entries. Not coalesced: replacing a queued
        // batch with a newer one would leave a gap the follower must reject.
        // Empty heartbeats and probes stay in Replication and coalesce.
        AppendWindow
    };
    // Classes that are delivered in order rather than coalesced; they share
    // MaxQueuedWindowMessages (a peer never sends both at once).
    static bool IsWindowed(EQueueClass queueClass) {
        return queueClass == EQueueClass::SnapshotWindow || queueClass == EQueueClass::AppendWindow;
    }
    static EQueueClass QueueClassFor(const TMessageHolder<TMessage>& message);
    static bool TryGetMessageTreeBytes(const TMessageHolder<TMessage>& message, uint64_t& bytes);
    size_t PendingMessageCountLocked() const { return PendingDataMessages + PendingRaftMessages; }
    uint64_t PendingMessageBytesLocked() const { return PendingDataBytes + PendingRaftBytes; }
    void RecountPendingMessages();
    void RecountPendingMessagesLocked();
    void CompletePendingMessage(EQueueClass queueClass, uint64_t bytes);

    void Connect();
    void ShutdownSocket() noexcept;
    void DropUnsupportedForwardingMessages() {
        std::lock_guard lock(QueueMutex);
        bool removed = false;
        for (auto it = Messages.begin(); it != Messages.end();) {
            const auto type = EMessageType((*it)->Type);
            const bool unsupportedV1 =
                (type == EMessageType::FORWARDED_COMMAND_REQUEST ||
                 type == EMessageType::FORWARDED_COMMAND_RESPONSE) &&
                !(PeerFeatures & TPeerCapabilitiesRequest::ExtendedForwarding);
            const bool unsupportedSessionized =
                (type == EMessageType::SESSION_FORWARDED_COMMAND_REQUEST ||
                 type == EMessageType::SESSION_FORWARDED_COMMAND_RESPONSE) &&
                !(PeerFeatures & TPeerCapabilitiesRequest::SessionizedForwarding);
            if (unsupportedV1 || unsupportedSessionized) {
                it = Messages.erase(it);
                removed = true;
            } else {
                ++it;
            }
        }
        if (removed) RecountPendingMessagesLocked();
    }
    void DiscardForwardedCommands() {
        std::lock_guard lock(QueueMutex);
        bool removed = false;
        for (auto it = Messages.begin(); it != Messages.end();) {
            const auto type = EMessageType((*it)->Type);
            const bool forwardedClientRequest = type == EMessageType::COMMAND_REQUEST &&
                (it->Cast<TCommandRequest>()->Flags & TCommandRequest::EForwarded);
            const bool forwardedInternalRequest = type == EMessageType::FORWARDED_COMMAND_REQUEST ||
                type == EMessageType::SESSION_FORWARDED_COMMAND_REQUEST;
            if (forwardedClientRequest || forwardedInternalRequest) {
                it = Messages.erase(it);
                removed = true;
            } else {
                ++it;
            }
        }
        if (removed) RecountPendingMessagesLocked();
    }

    NNet::TVoidSuspendedTask DoDrain();
    NNet::TVoidSuspendedTask DoConnect();

    std::string Name;
    std::optional<NNet::TAddress> Address;
    std::shared_ptr<ITimeSource> TimeSource;
    std::function<TSocket(const NNet::TAddress&)> SocketFactory;
    TSocket Socket;
    std::atomic<bool> Connected = false;
    std::atomic<bool> Retired = false;
    // Set by Send() when an accepted connection exceeds its reply bound. The
    // next Drain() retires it on the poller thread.
    std::atomic<bool> ReplyOverflow = false;
    std::atomic<bool> CapabilityNegotiating = false;
    bool SkipNextCapabilityProbe = false;
    // See KnownProbingPeer.
    // Read by the Raft worker (SnapshotTransferCapabilitiesPending).
    std::atomic<bool> PeerAnsweredProbe = false;
    // Ticks of ITimeSource::Time since its epoch; NoProbeFailure if none.
    static constexpr ITimeSource::Time::rep NoProbeFailure =
        std::numeric_limits<ITimeSource::Time::rep>::min();
    std::atomic<ITimeSource::Time::rep> ProbeFailingSince = NoProbeFailure;
    // The current connection skipped its probe after a failed negotiation.
    std::atomic<bool> LegacyFallback = false;
    ITimeSource::Time LegacyFallbackStarted{};
    ITimeSource::Time CapabilityNegotiationStarted{};
    // Diagnostics: when the current probe was sent, and when the current
    // legacy-fallback connection began, on the host's monotonic clock, which
    // the peers' logs share.
    std::chrono::steady_clock::time_point ProbeSentAt{};
    // When the current connection's probe timed out, if it did and has not
    // been answered since (TimedOutCapabilityGeneration).
    std::chrono::steady_clock::time_point ProbeTimedOutAt{};
    std::chrono::steady_clock::time_point ConnectedAt{};
    std::chrono::steady_clock::time_point LegacyFallbackSince{};
    uint64_t TimedOutCapabilityGeneration = 0;
    std::atomic<uint64_t> PeerFeatures = 0;
    bool ResponseReaderActive = false;
    bool RetiredCleaned = false;
    uint64_t ConnectionGeneration = 0;
    uint32_t ExpectedPeerId = 0;
    std::shared_ptr<const TPeerIdentityResolver> OutboundPeerIdentityResolver;

    std::coroutine_handle<> Drainer;
    std::coroutine_handle<> Connector;

    std::vector<TMessageHolder<TMessage>> Messages;
    // Set whenever Messages becomes non-empty, cleared only when it is emptied
    // under QueueMutex: Drain skips idle nodes without locking. A stale true
    // costs one empty DoDrain.
    std::atomic<bool> HasQueuedMessages = false;
    // Raft may enqueue replies from a worker while the poller drains sockets.
    // Queue accounting and its shared budget are changed under this lock; it is
    // never held across socket I/O.
    mutable std::mutex QueueMutex;
    // Includes messages in Messages and in the active writer batch.
    size_t PendingDataMessages = 0, PendingRaftMessages = 0;
    // Of PendingRaftMessages, the windowed snapshot ranges.
    size_t PendingWindowMessages = 0;
    uint64_t PendingDataBytes = 0, PendingRaftBytes = 0;
    // Keep the budget alive with its retained queue memory; otherwise an
    // external peer node could outlive its server and escape the process cap.
    std::shared_ptr<TOutboundQueueBudget> QueueBudget;
};

// Whether a server may run without authenticating its peers. Required makes the
// constructor throw unless a peer identity resolver is supplied, so a missing
// resolver cannot silently leave connections trusted by their claimed IDs.
// Disabled is the legacy behavior: with no resolver, claimed IDs are trusted.
enum class EPeerAuthMode { Disabled, Required };

// A client inside the process, such as an HTTP gateway: TRaftServer hands
// its requests to the request processor as a client connection's, and its
// replies and stream frames queue here until the poller takes them
// (TRaftServer::SendLocal, ReceiveLocal, CloseLocal; docs/kv-gateway.md).
class TLocalConnection final : public INode {
public:
    // Frames held at once; past either bound TrySend refuses (a stream then
    // ends) and Send marks the connection overflowed.
    static constexpr size_t MaxFrames = 4096;
    static constexpr uint64_t MaxBytes = 64 << 20;

    explicit TLocalConnection(std::function<void()> signal) : Signal(std::move(signal)) { }
    void Send(TMessageHolder<TMessage> message) override {
        if (!TrySend(std::move(message))) {
            std::lock_guard lock(Mutex);
            Overflowed = true;
        }
        if (Signal) Signal();
    }
    bool TrySend(TMessageHolder<TMessage> message) override {
        auto frame = message.Cast<TCommandResponse>();
        {
            std::lock_guard lock(Mutex);
            if (Closed || Overflowed || Frames.size() >= MaxFrames || frame->Len > MaxBytes - Bytes) return false;
            Bytes += frame->Len;
            Frames.push_back(std::move(frame));
        }
        if (Signal) Signal();
        return true;
    }
    void Drain() override { }
    // A frame is waiting, or the connection can no longer get one.
    bool Ready() const {
        std::lock_guard lock(Mutex);
        return !Frames.empty() || Overflowed || Closed;
    }
    // The next frame; throws once the connection overflowed or closed.
    TMessageHolder<TCommandResponse> Pop() {
        std::lock_guard lock(Mutex);
        if (Frames.empty()) {
            throw std::runtime_error(Overflowed ? "Local connection overflowed" : "Local connection closed");
        }
        auto frame = std::move(Frames.front());
        Frames.pop_front();
        Bytes -= frame->Len;
        return frame;
    }
    void Close() {
        {
            std::lock_guard lock(Mutex);
            Closed = true;
            Frames.clear();
            Bytes = 0;
        }
        if (Signal) Signal();
    }

private:
    std::function<void()> Signal;
    mutable std::mutex Mutex;
    std::deque<TMessageHolder<TCommandResponse>> Frames;
    uint64_t Bytes = 0;
    bool Overflowed = false;
    bool Closed = false;
};

template<typename TSocket>
class TRaftServer {
public:
    // Return the node ID authenticated by the transport. Inbound connections
    // use it to bind message Src; outbound connections use it to check the
    // configured endpoint ID. Return nullopt for client or unrecognized
    // credentials. This must derive identity from credentials, not message Src.
    using TPeerIdentityResolver = typename TNode<TSocket>::TPeerIdentityResolver;

    // A shared process-memory root ties transport and snapshot heap buffers to
    // one cap. Legacy domain aggregate roots are attached to that root before
    // serving, including importing any reservations they already hold.
    TRaftServer(
        typename TSocket::TPoller& poller,
        TSocket socket,
        const std::shared_ptr<TRaft>& raft,
        const std::shared_ptr<IRsm>& rsm,
        const TNodeDict& nodes,
        const std::shared_ptr<ITimeSource>& ts,
        TRequestProcessor::TAdmissionLimits admissionLimits = {},
        TOutboundQueueLimits outboundQueueLimits = {},
        TInboundMessageBudgetLimits inboundMessageBudgetLimits = {},
        TPeerIdentityResolver peerIdentityResolver = {},
        std::shared_ptr<TOutboundQueueBudget> processOutboundQueueBudget = {},
        std::shared_ptr<TInboundMessageBudget> processInboundMessageBudget = {},
        std::shared_ptr<TProcessMemoryBudget> processMemoryBudget = {},
        EPeerAuthMode peerAuthMode = EPeerAuthMode::Disabled)
        : Poller(poller)
        , Socket(std::move(socket))
        , Raft(raft)
        , TimeSource(ts ? ts : std::make_shared<TTimeSource>())
        , WorkerTimeSource(std::make_shared<TCachedTimeSource>(TimeSource))
        , ProcessMemoryBudget([&] {
            std::shared_ptr<TProcessMemoryBudget> selected;
            if (processMemoryBudget) selected = processMemoryBudget;
            if (processOutboundQueueBudget)
                if (!selected) selected = processOutboundQueueBudget->ProcessMemoryBudget();
            if (processInboundMessageBudget && !selected)
                selected = processInboundMessageBudget->ProcessMemoryBudget();
            if (!selected) selected = TProcessMemoryBudget::DefaultProcessBudget();
            if (!Raft)
                throw std::invalid_argument("Server requires a Raft instance");
            if (Raft->ProcessMemoryBudget() != selected)
                throw std::invalid_argument("Server and Raft must share the process memory budget");
            return selected;
        }())
        , OutboundQueueBudget(std::make_shared<TOutboundQueueBudget>(outboundQueueLimits,
            processOutboundQueueBudget, processOutboundQueueBudget ? nullptr : ProcessMemoryBudget))
        , InboundMessageBudget(std::make_shared<TInboundMessageBudget>(inboundMessageBudgetLimits,
            processInboundMessageBudget, processInboundMessageBudget ? nullptr : ProcessMemoryBudget))
        , RequestProcessor(std::make_shared<TRequestProcessor>(raft, rsm, nodes,
            admissionLimits, WorkerTimeSource))
        , ResolvePeerIdentity(peerIdentityResolver
            ? std::make_shared<const TPeerIdentityResolver>(std::move(peerIdentityResolver))
            : std::shared_ptr<const TPeerIdentityResolver>{})
        , Graveyard(std::make_shared<TNodeGraveyard>())
        , Completion(CreateCompletion(poller))
        , RaftWorker(RaftAccessMutex, 1024, CompletionSignal())
    {
        if (peerAuthMode == EPeerAuthMode::Required && !ResolvePeerIdentity)
            throw std::invalid_argument("Required peer authentication needs a peer identity resolver");
        Raft->EnableGroupCommitByDefault();
        if ((processOutboundQueueBudget &&
                !processOutboundQueueBudget->BindProcessMemoryBudget(ProcessMemoryBudget)) ||
            (processInboundMessageBudget &&
                !processInboundMessageBudget->BindProcessMemoryBudget(ProcessMemoryBudget)))
            throw std::invalid_argument("Server budget roots must share its process memory budget");
        if (ResolvePeerIdentity) {
            for (const auto& [id, node] : nodes) {
                if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node))
                    realNode->ValidateExpectedPeerIdentity(id, *ResolvePeerIdentity);
            }
        }
        try {
            for (const auto& [id, node] : nodes) {
                if (!Nodes.insert(node).second)
                    throw std::invalid_argument("Peer endpoint is registered more than once");
                if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node)) {
                    realNode->AttachQueueBudget(OutboundQueueBudget);
                    PeerNodes.emplace(id, std::move(realNode));
                }
            }
        } catch (...) {
            for (const auto& [_, node] : nodes)
                if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node))
                    realNode->DetachQueueBudget(OutboundQueueBudget);
            throw;
        }
        if (ResolvePeerIdentity) {
            for (const auto& [id, node] : PeerNodes)
                node->SetExpectedPeerIdentity(id, ResolvePeerIdentity);
        }
    }

    void Serve();
    // Stop accepting requests, retire live peers and clients, then wait until
    // every server coroutine and retired node operation has unwound. The caller
    // must keep the poller running until this task completes.
    NNet::TValueTask<void> Stop() {
        RequestStop();
        while (ActiveTasks || HasPendingRetirement()) {
            DrainNodes();
            co_await Poller.Sleep(std::chrono::milliseconds(10));
        }
        DrainNodes();
        while (RaftWorker.Pending())
            co_await Poller.Sleep(std::chrono::milliseconds(1));
        RaftWorker.Stop();
        co_return;
    }
    bool IsStopped() const { return Stopping && ActiveTasks == 0 && !HasPendingRetirement(); }

    // In-process clients. Call from poller coroutines.
    std::shared_ptr<TLocalConnection> OpenLocalConnection() {
        if (!LocalCompletion) LocalCompletion = CreateCompletion(Poller);
        std::function<void()> signal;
#ifdef __linux__
        if (LocalCompletion) signal = [completion = LocalCompletion] { completion->Signal(); };
#endif
        return std::make_shared<TLocalConnection>(std::move(signal));
    }
    // Hands a request to the request processor, as a client connection's
    // request; its reply, or a stream's frames, come through ReceiveLocal.
    // Throws what the processor throws for an invalid request.
    NNet::TValueTask<void> SendLocal(std::shared_ptr<TLocalConnection> connection,
                                     TMessageHolder<TCommandRequest> request) {
        if (Stopping) throw std::runtime_error("Raft server is stopping");
        TTaskGuard taskGuard(*this);
        const auto now = CurrentTime();
        const bool staged = co_await RunOnRaftWorker([this, connection, request = std::move(request), now]() mutable {
            RequestProcessor->OnCommandRequest(std::move(request), connection);
            Raft->ProcessTimeout(now);
            RequestProcessor->CheckStateChange();
            ApplyCommitted();
            RequestProcessor->ProcessWaiting();
            return Raft->HasStagedEntries();
        });
        if (staged) ScheduleFlush();
        DrainNodes();
    }
    // The connection's next frame. Throws once it overflowed or closed, or
    // the server stops.
    NNet::TValueTask<TMessageHolder<TCommandResponse>> ReceiveLocal(std::shared_ptr<TLocalConnection> connection) {
        const auto ready = [this, connection] { return Stopping || connection->Ready(); };
        while (!ready()) {
#ifdef __linux__
            if constexpr (SupportsCompletionEvents) {
                if (LocalCompletion) {
                    co_await TWorkerCompletion::TAwaiter(LocalCompletion, ready);
                    continue;
                }
            }
#endif
            co_await Poller.Sleep(std::chrono::milliseconds(1));
        }
        if (!connection->Ready()) throw std::runtime_error("Raft server is stopping");
        co_return connection->Pop();
    }
    // Ends the connection: its pending requests and streams go, as when a
    // client disconnects.
    NNet::TValueTask<void> CloseLocal(std::shared_ptr<TLocalConnection> connection) {
        connection->Close();
        if (Stopping) co_return;
        TTaskGuard taskGuard(*this);
        co_await RunOnRaftWorker([this, connection] { RequestProcessor->CleanUp(connection); });
    }

    class TSerializedAccessGuard {
    public:
        explicit TSerializedAccessGuard(const TRaftServer& server) : Server(&server) {
            Server->RaftAccessMutex.lock();
            try {
                HeldServers().push_back(Server);
            } catch (...) {
                Server->RaftAccessMutex.unlock();
                throw;
            }
        }
        TSerializedAccessGuard(const TSerializedAccessGuard&) = delete;
        TSerializedAccessGuard& operator=(const TSerializedAccessGuard&) = delete;
        ~TSerializedAccessGuard() {
            auto& held = HeldServers();
            if (held.empty() || held.back() != Server) std::terminate();
            held.pop_back();
            Server->RaftAccessMutex.unlock();
        }

        static bool IsHeldByCurrentThread(const TRaftServer& server) {
            const auto& held = HeldServers();
            return std::find(held.begin(), held.end(), &server) != held.end();
        }

    private:
        static std::vector<const TRaftServer*>& HeldServers() {
            static thread_local std::vector<const TRaftServer*> held;
            return held;
        }
        const TRaftServer* Server;
    };

    void WaitForPriorRaftWork() const {
        if (!TSerializedAccessGuard::IsHeldByCurrentThread(*this))
            RaftWorker.WaitUntilIdle();
    }

    // Run a short external Raft operation after earlier worker jobs drain, under
    // the same serialization gate. Do not retain references into Raft state
    // after the callback returns. Call on the poller thread while serving.
    // Long or blocking work belongs on the worker.
    template<typename TFunction>
    auto WithSerializedRaft(TFunction&& function) const
            -> std::invoke_result_t<std::decay_t<TFunction>&, TRaft&> {
        using TResult = std::invoke_result_t<std::decay_t<TFunction>&, TRaft&>;
        static_assert(!std::is_reference_v<TResult>,
            "Serialized Raft callbacks must not return references");
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        if constexpr (std::is_void_v<TResult>) {
            std::invoke(function, *Raft);
        } else {
            return std::invoke(function, *Raft);
        }
    }

    // Schedule potentially blocking stateful work away from the poller. The
    // callback runs in FIFO order with other Raft work; network I/O and timers
    // continue, but Raft callbacks wait until it returns. Call from a poller
    // coroutine and do not use poller APIs inside the callback.
    template<typename TFunction>
    auto RunSerializedRaftTask(TFunction&& function)
            -> NNet::TValueTask<std::invoke_result_t<std::decay_t<TFunction>&, TRaft&>> {
        using TResult = std::invoke_result_t<std::decay_t<TFunction>&, TRaft&>;
        static_assert(!std::is_reference_v<TResult>,
            "Serialized Raft worker callbacks must not return references");
        auto callable = std::make_shared<std::decay_t<TFunction>>(
            std::forward<TFunction>(function));
        if constexpr (std::is_void_v<TResult>) {
            co_await RunOnRaftWorker([this, callable]() mutable {
                std::invoke(*callable, *Raft);
            });
            co_return;
        } else {
            co_return co_await RunOnRaftWorker([this, callable]() mutable -> TResult {
                return std::invoke(*callable, *Raft);
            });
        }
    }

    // Register local endpoints on any role so every replica can validate and
    // communicate with future voters. This does not change quorum membership.
    // Calls must be serialized with the poller loop and Raft work.
    void RegisterPeerTarget(uint32_t id, std::shared_ptr<TNode<TSocket>> node);
    // Follow replicated membership targets (docs/membership-admin-api-design.md):
    // on every tick, register the endpoints of the newest committed target
    // that this replica lacks, building them with the factory, and on the
    // leader take one reconciliation step towards its voters. Without a
    // factory, targets are ignored. Set before Serve().
    using TMembershipEndpointFactory =
        std::function<std::shared_ptr<TNode<TSocket>>(uint32_t id, const std::string& address)>;
    void SetMembershipEndpointFactory(TMembershipEndpointFactory factory) {
        MembershipEndpointFactory = std::move(factory);
    }
    // The last reconciliation status, for logs and status requests.
    std::string GetMembershipStatus() const { return MembershipStatus; }
    // Decides, from the inbound connection's socket, whether a client may send
    // membership requests (TCommandRequest::EMembership). Without one they are
    // refused. A request forwarded by a follower (EForwarded) was authorized
    // there and is not checked again; deployments that cannot trust every
    // inbound connection must authenticate peers too (peer identity resolver
    // and TLS), as for forwarded writes and Raft messages. Status requests stay
    // open. Set before Serve().
    using TMembershipAdminAuthorizer = std::function<bool(const TSocket&)>;
    void SetMembershipAdminAuthorizer(TMembershipAdminAuthorizer authorizer) {
        MembershipAdminAuthorizer = std::move(authorizer);
    }
    // A second listener for clients only, typically one that verifies clients
    // against a different CA than the peer listener. Its connections may send
    // client requests only: Raft messages, capability probes and forwarded
    // requests are refused, and a request's EForwarded flag is never trusted.
    // Set before Serve().
    void SetClientListener(TSocket socket) {
        if (Serving) throw std::logic_error("Set the client listener before serving");
        ClientSocket.emplace(std::move(socket));
    }
    // Makes the main listener serve peers only: a connection whose identity the
    // resolver does not resolve to a node ID is closed on its first message, so
    // clients must use the client listener. Needs a peer identity resolver.
    void SetPeersOnlyOnMainListener() {
        if (Serving) throw std::logic_error("Set peers-only before serving");
        if (!ResolvePeerIdentity) throw std::invalid_argument("Peers-only needs a peer identity resolver");
        PeersOnly = true;
    }
    // Save the newest committed membership target in this file and reload it
    // on restart: snapshots do not carry targets, and endpoints registered
    // from one are otherwise lost with the process. Set before Serve().
    void SetMembershipTargetFile(std::string path) { MembershipTargetFile = std::move(path); }
    // On a leader, shut down the outbound connection to a voter that has
    // answered nothing for this long while the connection still looks up, so
    // the connector dials it again. On a follower, do the same with its
    // connection to the leader once the leader has resent from below what it
    // acknowledged for this long (TRaft::LeaderMissingAnswers). A middlebox
    // such as a port proxy can keep a connection open after the far end
    // closed it: writes then succeed and vanish, and nothing else notices.
    // Each connection gets at least this
    // long before it is reset again. Zero (the default) turns it off; any
    // other value must be at least two heartbeat intervals.
    void SetPeerSilenceTimeout(std::chrono::milliseconds timeout) {
        if (timeout.count() < 0) throw std::invalid_argument("Peer silence timeout cannot be negative");
        // A healthy voter answers each heartbeat; a shorter timeout would
        // reset connections between two of them.
        if (timeout.count() > 0 && timeout < 2 * Raft->HeartbeatInterval())
            throw std::invalid_argument("Peer silence timeout must be at least two heartbeat intervals");
        PeerSilenceTimeout = timeout;
    }
    // Replace a local transport without changing the peer's Raft role. Active
    // response readers are retired before a reader starts for the new endpoint.
    std::shared_ptr<TNode<TSocket>> ReplacePeerTarget(
        uint32_t id, std::shared_ptr<TNode<TSocket>> node);
    std::shared_ptr<TNode<TSocket>> UnregisterPeerTarget(uint32_t id);
    // Leader-only catch-up staging and endpoint removal wrappers.
    void AddLearnerTarget(uint32_t id, std::shared_ptr<TNode<TSocket>> node);
    std::shared_ptr<TNode<TSocket>> RemoveLearnerTarget(uint32_t id);
    // Local preflight for a joint voter change. Calls must be serialized with
    // the poller loop and Raft work, like endpoint registration.
    TJointConfigurationReadiness CheckJointConfigurationReadiness(
        const std::vector<uint32_t>& newVoters) const {
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        return Raft->CheckJointConfigurationReadiness(newVoters);
    }
    // Start a joint-consensus voter transition after staging added peers with
    // AddLearnerTarget and satisfying the readiness report. FinalizeConfiguration
    // appends the stable successor after the joint entry commits.
    // Calls must be serialized with the poller loop and Raft work.
    uint64_t ProposeJointConfiguration(std::vector<uint32_t> newVoters) {
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        return Raft->ProposeJointConfiguration(std::move(newVoters));
    }
    // Append the stable successor after the joint configuration commits and
    // leadership has transferred to a voter on its new side.
    uint64_t FinalizeConfiguration() {
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        return Raft->FinalizeConfiguration();
    }
    // Transfer leadership to a voter on the new side of a committed joint
    // configuration. Calls must be serialized with the poller loop and Raft work.
    void TransferLeadership(uint32_t target) {
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        Raft->TransferLeadership(target, WorkerTimeSource->Now());
    }
    // Calls must be serialized with the poller loop and Raft work.
    TCompactionMembershipReadiness CheckCompactionMembershipReadiness() const {
        WaitForPriorRaftWork();
        TSerializedAccessGuard lock(*this);
        return Raft->CheckCompactionMembershipReadiness();
    }

private:
    static constexpr auto CapabilityNegotiationTimeout = std::chrono::seconds(5);
    static constexpr auto KnownPeerLegacyFallback = std::chrono::milliseconds(500);
    static constexpr auto AcceptPollInterval = std::chrono::milliseconds(100);
    std::chrono::milliseconds PeerSilenceTimeout{0};
    // A connection reads further command requests while earlier ones are still
    // queued, so that one flush can cover them. It may always have one job; the
    // other limits keep pipelining clients from filling the worker queue, which
    // Raft traffic shares.
    static constexpr size_t MaxConnectionJobs = 64;
    static constexpr uint64_t MaxConnectionJobBytes = 4 * 1024 * 1024;
    static constexpr size_t MaxPipelinedJobs = 512;
    struct TConnectionJobs {
        size_t Count = 0;
        uint64_t Bytes = 0;
        // Read and written only by worker jobs. Once a job fails, later
        // requests from the same connection must not run.
        bool Failed = false;
        std::coroutine_handle<> Reader;
    };
    bool HasJobSlot(const TConnectionJobs& jobs) const {
        return !jobs.Count || (jobs.Count < MaxConnectionJobs &&
            jobs.Bytes < MaxConnectionJobBytes && PipelinedJobs < MaxPipelinedJobs);
    }
    // Suspends a connection's reader until one of its own jobs finishes.
    struct TJobSlotAwaiter {
        const TRaftServer* Server;
        TConnectionJobs* Jobs;
        bool await_ready() const { return Server->HasJobSlot(*Jobs); }
        void await_suspend(std::coroutine_handle<> reader) { Jobs->Reader = reader; }
        void await_resume() const noexcept { }
    };
    struct TTaskGuard {
        explicit TTaskGuard(TRaftServer& server) : Server(&server) { ++Server->ActiveTasks; }
        ~TTaskGuard() {
            if (!Server->ActiveTasks) std::terminate();
            --Server->ActiveTasks;
        }
        TRaftServer* Server;
    };
    NNet::TVoidTask InboundServe(TSocket* listener, bool clientOnly);
    NNet::TVoidTask InboundConnection(TSocket socket, std::shared_ptr<void> connectionReservation,
        bool clientOnly = false);
    NNet::TVoidTask FinishPipelinedJob(std::future<bool> result,
        std::shared_ptr<TNode<TSocket>> client, std::shared_ptr<TConnectionJobs> jobs,
        uint64_t bytes);
    NNet::TVoidTask OutboundServe(std::shared_ptr<TNode<TSocket>>);
    NNet::TVoidTask Idle();
    NNet::TValueTask<void> FollowMembershipTarget(ITimeSource::Time now);
    TMembershipEndpointFactory MembershipEndpointFactory;
    std::string MembershipStatus;
    std::string MembershipTargetFile;
    TMembershipAdminAuthorizer MembershipAdminAuthorizer;
    bool MembershipTargetFileLoaded = false;
    // The endpoint text of each peer that the committed target was last applied
    // for, so an unchanged address costs nothing on later ticks; and the one
    // whose failure was already logged.
    std::unordered_map<uint32_t, std::string> AppliedEndpointText;
    std::unordered_map<uint32_t, std::string> FailedEndpointText;
    uint64_t SavedMembershipTargetIndex = 0;
    // Group commit: flush staged entries in a worker job queued behind the work
    // already submitted, so that one flush covers all of it.
    void ScheduleFlush() {
        FlushRequested = true;
        if (Flushing) return;
        Flushing = true;
        FlushStagedEntries();
    }
    NNet::TVoidTask FlushStagedEntries();
    // Pipelined jobs finish in bursts; draining every node after each one
    // made the poller thread visit each connection once per job. One drain
    // per loop step sends the replies of the whole burst.
    void ScheduleDrain() {
        if (DrainScheduled) return;
        DrainScheduled = true;
        DeferredDrain();
    }
    NNet::TVoidTask DeferredDrain();
    bool DrainScheduled = false;
    // Asynchronous storage: the store's I/O thread counts completions and
    // wakes this task, which releases messages and commits on the worker.
    NNet::TVoidTask FollowDurability();
    std::shared_ptr<std::atomic<uint64_t>> DurableCompletions;
    ITimeSource::Time CurrentTime() {
        std::lock_guard lock(TimeSourceMutex);
        const auto now = TimeSource->Now();
        WorkerTimeSource->Publish(now);
        return now;
    }
#ifdef __linux__
    // Readiness pollers can wait on an eventfd. Others keep polling.
    static constexpr bool SupportsCompletionEvents =
        std::is_same_v<typename TSocket::TPoller, NNet::TPollerBase>;
    using TCompletionPointer = std::shared_ptr<TWorkerCompletion>;
    static TCompletionPointer CreateCompletion(typename TSocket::TPoller& poller) {
        if constexpr (SupportsCompletionEvents)
            return std::make_shared<TWorkerCompletion>(poller);
        else
            return {};
    }
    std::function<void()> CompletionSignal() const {
        if (!Completion) return {};
        return [completion = Completion] { completion->Signal(); };
    }
#else
    using TCompletionPointer = std::nullptr_t;
    static TCompletionPointer CreateCompletion(typename TSocket::TPoller&) { return nullptr; }
    std::function<void()> CompletionSignal() const { return {}; }
#endif
    // Completes without suspending unless the queue is full, so jobs are queued
    // in the order a caller submits them.
    template<typename TFunction>
    auto SubmitToRaftWorker(TFunction&& function)
            -> NNet::TValueTask<std::future<std::invoke_result_t<std::decay_t<TFunction>&>>> {
        using TResult = std::invoke_result_t<std::decay_t<TFunction>&>;
        auto callable = std::make_shared<std::decay_t<TFunction>>(
            std::forward<TFunction>(function));
        std::future<TResult> future;
        while (true) {
            bool queueFull = false;
            try {
                future = RaftWorker.Submit([callable]() mutable -> TResult {
                    return (*callable)();
                });
            } catch (const TRaftWorkerQueueFull&) {
                queueFull = true;
            }
            if (!queueFull) break;
            co_await Poller.Sleep(std::chrono::milliseconds(1));
        }
        co_return std::move(future);
    }
    // Await right after submitting, as TWorkerCompletion requires.
    template<typename TResult>
    NNet::TValueTask<TResult> AwaitRaftWorker(std::future<TResult> future) {
        const auto ready = [&future] {
            return future.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready;
        };
        bool notified = false;
#ifdef __linux__
        if constexpr (SupportsCompletionEvents) {
            co_await TWorkerCompletion::TAwaiter(Completion, ready);
            notified = true;
        }
#endif
        while (!notified && !ready())
            co_await Poller.Sleep(std::chrono::milliseconds(1));
        if constexpr (std::is_void_v<TResult>) {
            future.get();
            co_return;
        } else {
            co_return future.get();
        }
    }
    template<typename TFunction>
    auto RunOnRaftWorker(TFunction&& function)
            -> NNet::TValueTask<std::invoke_result_t<std::decay_t<TFunction>&>> {
        using TResult = std::invoke_result_t<std::decay_t<TFunction>&>;
        auto future = co_await SubmitToRaftWorker(std::forward<TFunction>(function));
        if constexpr (std::is_void_v<TResult>) {
            co_await AwaitRaftWorker(std::move(future));
            co_return;
        } else {
            co_return co_await AwaitRaftWorker(std::move(future));
        }
    }
    NNet::TValueTask<TSocket> AcceptWithDeadline(TSocket& listener);
    void RequestStop();
    bool HasPendingRetirement() const;
    void ReconcilePeerReadersBestEffort() noexcept;
    void ReconcilePeerReaders();
    void DrainNodes();
    void DebugPrint();
    // Applies committed entries. An application write that fails is logged
    // once and retried on later ticks, without failing the caller's connection.
    void ApplyCommitted();
    std::string LastApplicationWriteError;
    void RegisterPeerTargetImpl(uint32_t id, std::shared_ptr<TNode<TSocket>> node, bool stageLearner);
    void ReplaceStandInPeerTarget(uint32_t id, std::shared_ptr<TNode<TSocket>> node, std::shared_ptr<INode> standIn);
    std::shared_ptr<TNode<TSocket>> UnregisterPeerTargetImpl(uint32_t id, bool requireLeader);
    void ValidatePeerIdentity(uint32_t id, const std::shared_ptr<TNode<TSocket>>& node) const {
        if (ResolvePeerIdentity) node->ValidateExpectedPeerIdentity(id, *ResolvePeerIdentity);
    }
    void BindPeerIdentity(uint32_t id, const std::shared_ptr<TNode<TSocket>>& node) const noexcept {
        if (ResolvePeerIdentity) node->SetExpectedPeerIdentity(id, ResolvePeerIdentity);
    }

    typename TSocket::TPoller& Poller;
    TSocket Socket;
    std::optional<TSocket> ClientSocket;
    bool PeersOnly = false;
    std::shared_ptr<TRaft> Raft;
    std::shared_ptr<ITimeSource> TimeSource;
    std::shared_ptr<TCachedTimeSource> WorkerTimeSource;
    mutable std::mutex TimeSourceMutex;
    std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget;
    std::shared_ptr<TOutboundQueueBudget> OutboundQueueBudget;
    std::shared_ptr<TInboundMessageBudget> InboundMessageBudget;
    std::shared_ptr<TRequestProcessor> RequestProcessor;
    std::unordered_set<std::shared_ptr<INode>> Nodes;
    std::unordered_map<uint32_t, std::shared_ptr<TNode<TSocket>>> PeerNodes;
    // Tracks readers for registered endpoint IDs. Removal retires the socket,
    // then retains the node until its read and write coroutines unwind.
    std::unordered_set<uint32_t> PeerResponseReaders;
    std::unordered_set<std::shared_ptr<TNode<TSocket>>> RetiredPeerNodes;
    std::unordered_map<std::shared_ptr<TNode<TSocket>>, ITimeSource::Time> InboundLastActivity;
    // Inbound connections with an authenticated peer identity: never evicted.
    std::unordered_set<std::shared_ptr<TNode<TSocket>>> AuthenticatedInbound;
    // Evicted inbound connections that have not unwound yet (and still hold a slot).
    std::unordered_set<std::shared_ptr<TNode<TSocket>>> EvictingInbound;
    bool EvictLeastRecentlyActiveInbound();
    std::shared_ptr<const TPeerIdentityResolver> ResolvePeerIdentity;
    bool Serving = false;
    bool Stopping = false;
    bool Flushing = false;
    size_t PipelinedJobs = 0;
    bool FlushRequested = false;
    size_t ActiveTasks = 0;

    // for debug
    TStateFields PersistentFields;
    TVolatileState VolatileFields;
    mutable std::recursive_mutex RaftAccessMutex;
    // Must outlive the worker, which signals it.
    std::shared_ptr<TNodeGraveyard> Graveyard;
    TCompletionPointer Completion;
    TCompletionPointer DurabilityCompletion{};
    // Wakes ReceiveLocal; its own, as waiters there can wait long.
    TCompletionPointer LocalCompletion{};
    TSerializedRaftWorker RaftWorker;
};

#include "node_impl.h"
