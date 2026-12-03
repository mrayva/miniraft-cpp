// Seeded randomized simulation of a five-node Raft cluster.
//
// Every node runs a real TRaft over durable storage. Messages go through a
// simulated network that delivers them in random order and can drop,
// duplicate or partition them. Nodes crash and restart from disk, clients
// append entries, the leader changes membership with joint consensus (as the
// KV example's ReconcileMembership does) and nodes compact their logs. After
// every step the checker verifies:
//   - election safety: at most one leader per term;
//   - committed entries never change: every node's committed log agrees at
//     each index (term, kind and payload), across restarts and compaction;
//   - state machine safety: every node applies the same entry at each index,
//     whether from the log or from an installed snapshot, and a snapshot
//     contains every application entry before its index;
//   - API calls that report readiness succeed (compaction, joint proposals);
//   - with SIM_CLIENTS=1, what clients see: writes and consistent reads go
//     through TRequestProcessor, an acknowledged write is applied at the
//     index it was acknowledged with, and a consistent read reflects every
//     write acknowledged and every read answered before it was sent.
// Finally the network heals, every node restarts, and each node must apply a
// new entry within a time limit (liveness).
//
// Environment: SIM_SEEDS (default 20), SIM_FIRST_SEED (default 1),
// SIM_STEPS (default 2000), SIM_VERBOSE=1 prints the action trace of every
// seed, SIM_GROUP_COMMIT=1 enables leader group commit, SIM_CLIENTS=1 sends
// client requests through the request processor, SIM_TRANSFERS=1 makes
// leaders hand leadership to random voters, SIM_PRIORITY=1 gives nodes
// election priorities, SIM_ADMIN=1 sends membership targets as admin requests. Safety violations always fail the test. A cluster that does not
// recover is reported, and fails the test with SIM_STRICT_LIVENESS=1 (set in
// CI). Seeds that found bugs since fixed always run, and must recover. A
// failure prints the seed and the last actions; rerun it with
// SIM_FIRST_SEED=<seed> SIM_SEEDS=1 SIM_VERBOSE=1.
#include <miniraft/configuration.h>
#include <miniraft/durable.h>
#include <miniraft/raft.h>
#include <miniraft/membership_target.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <vector>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

namespace {

constexpr uint32_t NodeCount = 5;
constexpr auto Tick = std::chrono::milliseconds(50);

uint64_t EnvNumber(const char* name, uint64_t fallback) {
    const char* value = std::getenv(name);
    return value && *value ? std::strtoull(value, nullptr, 10) : fallback;
}

std::string List(const std::vector<uint32_t>& ids) {
    std::string out;
    for (auto id : ids) out += (out.empty() ? "" : ",") + std::to_string(id);
    return out;
}

// Global invariants, shared by every node of one simulation.
struct TChecker {
    std::string Failure;
    // Set when the only failure is that the cluster did not recover in time.
    bool LivenessOnly = false;
    // Application entries applied by any node: index -> operation id.
    std::map<uint64_t, uint64_t> Applied;
    // Committed log entries seen on any node: index -> (term, flags, operation id).
    std::map<uint64_t, std::tuple<uint64_t, uint32_t, uint64_t>> Committed;
    std::map<uint64_t, uint32_t> LeaderOfTerm;
    // Client history. Every node applies the same operation at each index
    // (checked above), so the state a read observes is fully described by the
    // index its node had applied: reads return that index.
    uint64_t AcknowledgedIndex = 0;  // Highest index of an acknowledged write.
    uint64_t AnsweredReadIndex = 0;  // Highest index returned by a read.

    void Fail(const std::string& message) {
        if (Failure.empty()) Failure = message;
    }
    void ObserveApplied(uint32_t node, uint64_t index, uint64_t op) {
        auto [it, inserted] = Applied.emplace(index, op);
        if (!inserted && it->second != op)
            Fail("node " + std::to_string(node) + " applied operation " + std::to_string(op) + " at index " +
                std::to_string(index) + ", another node applied " + std::to_string(it->second));
    }
};

uint64_t OperationOf(const TMessageHolder<TLogEntry>& entry) {
    uint64_t op = 0;
    if (entry->Len >= sizeof(TLogEntry) + sizeof(op)) memcpy(&op, entry->Data, sizeof(op));
    return op;
}

// The application keeps the ordered list of applied operations, so a
// snapshot carries the whole state and can be checked entry by entry.
struct TCheckRsm : IRsm {
    TChecker& Checker;
    uint32_t Node;
    std::vector<std::pair<uint64_t, uint64_t>> Log;  // (index, operation id)

    TCheckRsm(TChecker& checker, uint32_t node) : Checker(checker), Node(node) { }

    // A read answers with the index this node has applied: its whole state.
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t) override {
        return NewHoldedMessage(TCommandResponse{.Index = LastAppliedIndex});
    }
    // A client write carries its operation id.
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> command) override {
        auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + sizeof(uint64_t));
        memcpy(entry->Data, command->Data, sizeof(uint64_t));
        return entry;
    }
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t index) override {
        if (index != LastAppliedIndex + 1 && !Log.empty() && index <= Log.back().first)
            Checker.Fail("node " + std::to_string(Node) + " applied index " + std::to_string(index) + " out of order");
        const auto op = OperationOf(entry);
        Checker.ObserveApplied(Node, index, op);
        Log.emplace_back(index, op);
        LastAppliedIndex = index;
        return {};
    }
    std::string SaveSnapshot() const override {
        std::ostringstream out;
        for (const auto& [index, op] : Log) out << index << ' ' << op << '\n';
        return out.str();
    }
    static std::vector<std::pair<uint64_t, uint64_t>> Parse(std::string_view data, uint64_t index) {
        std::vector<std::pair<uint64_t, uint64_t>> log;
        std::istringstream in{std::string(data)};
        uint64_t entryIndex, op;
        while (in >> entryIndex >> op) {
            if (entryIndex > index || (!log.empty() && entryIndex <= log.back().first))
                throw std::runtime_error("Invalid simulation snapshot");
            log.emplace_back(entryIndex, op);
        }
        return log;
    }
    void ValidateSnapshot(std::string_view data, uint64_t index) const override { Parse(data, index); }
    void LoadSnapshot(std::string_view data, uint64_t index) override {
        auto log = Parse(data, index);
        std::set<uint64_t> present;
        for (const auto& [entryIndex, op] : log) {
            Checker.ObserveApplied(Node, entryIndex, op);
            present.insert(entryIndex);
        }
        for (auto it = Checker.Applied.begin(); it != Checker.Applied.end() && it->first <= index; ++it)
            if (!present.contains(it->first))
                Checker.Fail("node " + std::to_string(Node) + " installed a snapshot through " + std::to_string(index) +
                    " without the entry applied at " + std::to_string(it->first));
        Log = std::move(log);
        LastAppliedIndex = index;
    }
    bool SupportsApplicationSnapshotInstall() const override { return true; }
};

struct TSimulation;

struct TEndpoint : INode {
    TSimulation* Simulation = nullptr;
    uint32_t From = 0, To = 0;
    void Send(TMessageHolder<TMessage> message) override;
    void Drain() override { }
};

// A client's connection: replies arrive as soon as a node sends them.
struct TClient : INode {
    TSimulation* Simulation = nullptr;
    void Send(TMessageHolder<TMessage> message) override;
    void Drain() override { }
};

// TDurableState with publications that complete later (SIM_ASYNC_STORAGE=1,
// docs/storage-off-event-loop-design.md): every mutation gets a ticket, and
// the simulation decides when tickets are durable. DurableIndex() follows the
// durable ticket, so a leader counts its own copy only once it is durable.
struct TAsyncDurableState : TDurableState {
    using TDurableState::TDurableState;
    uint64_t Ticket = 0, Durable = 0, DurableLogIndex = 0;
    void Bump() { ++Ticket; }
    void RemoveLast() override { TDurableState::RemoveLast(); Bump(); }
    void Append(TMessageHolder<TLogEntry> entry) override { TDurableState::Append(std::move(entry)); Bump(); }
    void AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries) override {
        TDurableState::AppendBatch(entries); Bump();
    }
    void AppendBatchAndCommit(const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override {
        TDurableState::AppendBatchAndCommit(entries, commitIndex); Bump();
    }
    void ReplaceSuffixAndAppendBatch(uint64_t firstIndex, const std::vector<TMessageHolder<TLogEntry>>& entries,
            uint64_t commitIndex) override {
        TDurableState::ReplaceSuffixAndAppendBatch(firstIndex, entries, commitIndex); Bump();
    }
    void Commit() override { TDurableState::Commit(); Bump(); }
    void Flush() override { TDurableState::Flush(); Bump(); }
    void InstallSnapshot(const TSnapshot& snapshot) override { TDurableState::InstallSnapshot(snapshot); Bump(); }
    void InstallRaftSnapshot(const TSnapshot& snapshot, const TRaftInstallSnapshotPermit& permit) override {
        TDurableState::InstallRaftSnapshot(snapshot, permit); Bump();
    }
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot, const TRaftInstallSnapshotPermit& permit) override {
        TDurableState::InstallRaftSnapshot(std::move(snapshot), permit); Bump();
    }
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot, const TRaftInstallSnapshotPermit& permit,
            std::optional<TApplicationSnapshotGenerationReference> generation) override {
        TDurableState::InstallRaftSnapshot(std::move(snapshot), permit, std::move(generation)); Bump();
    }
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot, const TRaftInstallSnapshotPermit& permit,
            std::optional<TApplicationSnapshotGenerationReference> generation,
            std::optional<TSnapshotCompactionCertificate> certificate) override {
        TDurableState::InstallRaftSnapshot(std::move(snapshot), permit, std::move(generation), std::move(certificate));
        Bump();
    }
    void BindVoters(const std::vector<uint32_t>& voters) override { TDurableState::BindVoters(voters); Bump(); }
    bool PublishesAsynchronously() const override { return true; }
    uint64_t MutationTicket() const override { return Ticket; }
    uint64_t DurableTicket() const override { return Durable; }
    uint64_t DurableIndex() const override { return std::min(TDurableState::DurableIndex(), DurableLogIndex); }
    uint64_t PublishedIndex() const { return TDurableState::DurableIndex(); }
};

struct TSimNode {
    std::shared_ptr<TDurableState> State;
    std::shared_ptr<TAsyncDurableState> Async;  // The same state, with SIM_ASYNC_STORAGE=1.
    // A completion scheduled for this ticket, with the log index it covers.
    std::deque<std::pair<uint64_t, uint64_t>> Completions;
    std::shared_ptr<TRaft> Raft;
    std::shared_ptr<TCheckRsm> Rsm;
    std::shared_ptr<TRequestProcessor> Processor;
    bool Up = false;
    // Committed indices of this incarnation already checked against the others.
    uint64_t CheckedCommit = 0;
};

struct TSimulation {
    struct TInFlight { uint32_t From, To; TMessageHolder<TMessage> Message; };

    uint64_t Seed;
    std::mt19937_64 Rng;
    std::filesystem::path Dir;
    TChecker Checker;
    std::array<TSimNode, NodeCount + 1> Nodes{};
    std::array<std::array<std::shared_ptr<TEndpoint>, NodeCount + 1>, NodeCount + 1> Endpoints{};
    std::vector<TInFlight> Network;
    std::set<std::pair<uint32_t, uint32_t>> Cut;  // Directed links that drop messages.
    std::vector<uint32_t> Target{1, 2, 3};
    ITimeSource::Time Now{};
    uint64_t NextOperation = 1;
    uint64_t Step = 0;
    std::deque<std::string> Trace;
    bool Verbose = false;
    // Leader group commit, as TRaftServer enables by default: client entries
    // are staged in memory and published by a later flush, so a crash can
    // lose them before they are durable.
    bool GroupCommit = false;
    // Client requests through TRequestProcessor, with their outcomes checked.
    bool Clients = false;
    // Per-node clock rates: with SIM_CLOCK_SKEW=1 each node's clock runs at a
    // fixed rate between 0.5 and 2 of simulated time, so a deposed leader can
    // still believe it leads after a newer one is elected.
    std::array<double, NodeCount + 1> ClockRate{};
    // With SIM_TRANSFERS=1 leaders also hand leadership to a random voter.
    bool Transfers = false;
    // With SIM_ADMIN=1 membership targets go to a leader as admin requests
    // (TCommandRequest::EMembership) and leaders follow committed targets.
    bool Admin = false;
    std::set<uint32_t> AdminCookies;
    // With SIM_ASYNC_STORAGE=1 publications complete at random later steps
    // and a crash loses those that have not.
    bool AsyncStorage = false;
    // Nodes whose publications do not complete (targeted scenarios).
    std::set<uint32_t> FrozenStorage;
    // Chance that a step completes some publication (SIM_ASYNC_COMPLETION_PERCENT).
    double AsyncCompletionChance = 0.05;
    // With SIM_PRIORITY=1 every node has an election priority from 1 to 3.
    std::map<uint32_t, uint32_t> Priorities;
    struct TRequest {
        bool Write = false;
        uint64_t Operation = 0;
        uint32_t Node = 0;
        // Acknowledged write and answered read indices when it was sent.
        uint64_t AcknowledgedBefore = 0, AnsweredBefore = 0;
    };
    std::map<uint32_t, TRequest> Requests;  // By cookie, until answered.
    std::array<uint64_t, NodeCount + 1> ReadLeaderTerm{};
    std::vector<std::pair<uint64_t, uint64_t>> Acknowledged;  // (index, operation) of acknowledged writes.  // Newest term each leader was read in.
    uint32_t NextCookie = 1;
    std::shared_ptr<TClient> Client;
    std::map<std::string, uint64_t> Stats;
    std::string LastReadiness;

    TSimulation(uint64_t seed, const std::filesystem::path& dir)
        : Seed(seed), Rng(seed), Dir(dir), Verbose(EnvNumber("SIM_VERBOSE", 0) != 0)
        , GroupCommit(EnvNumber("SIM_GROUP_COMMIT", 0) != 0)
        , Clients(EnvNumber("SIM_CLIENTS", 0) != 0)
        , Transfers(EnvNumber("SIM_TRANSFERS", 0) != 0)
        , Admin(EnvNumber("SIM_ADMIN", 0) != 0)
        , AsyncStorage(EnvNumber("SIM_ASYNC_STORAGE", 0) != 0)
        , AsyncCompletionChance(double(EnvNumber("SIM_ASYNC_COMPLETION_PERCENT", 5)) / 100)
    {
        Client = std::make_shared<TClient>();
        Client->Simulation = this;
        ClockRate.fill(1.0);
        if (EnvNumber("SIM_PRIORITY", 0) != 0) {
            std::mt19937_64 priorities(seed ^ 0x9e37'79b9);
            for (uint32_t id = 1; id <= NodeCount; ++id)
                Priorities[id] = 1 + std::uniform_int_distribution<uint32_t>(0, 2)(priorities);
        }
        if (EnvNumber("SIM_CLOCK_SKEW", 0) != 0) {
            std::mt19937_64 clocks(seed ^ 0x5eed'c10c);
            for (uint32_t id = 1; id <= NodeCount; ++id)
                ClockRate[id] = std::exp2(std::uniform_real_distribution<double>(-1, 1)(clocks));
        }
        for (uint32_t from = 1; from <= NodeCount; ++from)
            for (uint32_t to = 1; to <= NodeCount; ++to)
                if (from != to) {
                    auto endpoint = std::make_shared<TEndpoint>();
                    endpoint->Simulation = this;
                    endpoint->From = from; endpoint->To = to;
                    Endpoints[from][to] = endpoint;
                }
        for (uint32_t id = 1; id <= NodeCount; ++id) Start(id);
    }

    ~TSimulation() {
        Network.clear();
        for (uint32_t id = 1; id <= NodeCount; ++id) Stop(id);
    }

    // Node id's local clock.
    ITimeSource::Time Clock(uint32_t id) const {
        const auto elapsed = std::chrono::duration<double, std::nano>(Now.time_since_epoch()).count();
        return ITimeSource::Time(std::chrono::duration_cast<ITimeSource::Time::duration>(
            std::chrono::duration<double, std::nano>(elapsed * ClockRate[id])));
    }

    uint64_t Random(uint64_t bound) { return std::uniform_int_distribution<uint64_t>(0, bound - 1)(Rng); }
    bool Chance(double p) { return std::uniform_real_distribution<double>(0, 1)(Rng) < p; }

    void Note(const std::string& line) {
        const auto text = "step " + std::to_string(Step) + " t=" +
            std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(Now.time_since_epoch()).count()) +
            "ms: " + line;
        if (Verbose) std::cerr << text << "\n";
        Trace.push_back(text);
        if (Trace.size() > 60) Trace.pop_front();
    }

    TNodeDict Peers(uint32_t id) {
        TNodeDict peers;
        for (uint32_t peer = 1; peer <= NodeCount; ++peer)
            if (peer != id) peers.emplace(peer, Endpoints[id][peer]);
        return peers;
    }

    TRaft::TLogLimits Limits() const {
        TRaft::TLogLimits limits;
        limits.GroupCommit = GroupCommit;
        limits.ElectionPriority = Priorities;
        limits.ElectionTimeout = std::chrono::milliseconds(300);
        limits.HeartbeatInterval = std::chrono::milliseconds(150);
        limits.RpcTimeout = std::chrono::milliseconds(600);
        limits.LeadershipExpiration = std::chrono::milliseconds(1200);
        return limits;
    }

    // A node's durable files (not its lock), and copies of them: one per
    // scheduled completion, promoted to the durable image when it completes.
    std::vector<std::filesystem::path> NodeFiles(uint32_t id) const {
        std::vector<std::filesystem::path> files;
        const auto prefix = "raft.durable." + std::to_string(id);
        for (const auto& entry : std::filesystem::directory_iterator(Dir)) {
            const auto name = entry.path().filename().string();
            const bool ofNode = name.rfind(prefix, 0) == 0 &&
                (name.size() == prefix.size() || name[prefix.size()] == '.');
            const bool lock = name.size() >= 5 && name.compare(name.size() - 5, 5, ".lock") == 0;
            if (entry.is_regular_file() && ofNode && !lock) files.push_back(entry.path());
        }
        return files;
    }
    std::filesystem::path Image(uint32_t id, const std::string& name) const {
        return Dir / ("image-" + std::to_string(id) + "-" + name);
    }
    void CopyFilesTo(uint32_t id, const std::filesystem::path& image) {
        std::filesystem::remove_all(image);
        std::filesystem::create_directories(image);
        for (const auto& file : NodeFiles(id)) std::filesystem::copy_file(file, image / file.filename());
    }
    void RestoreDurableImage(uint32_t id) {
        for (const auto& file : NodeFiles(id)) std::filesystem::remove(file);
        for (const auto& entry : std::filesystem::directory_iterator(Image(id, "durable")))
            std::filesystem::copy_file(entry.path(), Dir / entry.path().filename());
    }

    // Schedule a completion for each node's newest ticket.
    void ScheduleCompletions() {
        if (!AsyncStorage) return;
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            auto& node = Nodes[id];
            if (!node.Up) continue;
            const auto scheduled = node.Completions.empty() ? node.Async->Durable : node.Completions.back().first;
            if (node.Async->Ticket > scheduled) {
                node.Completions.emplace_back(node.Async->Ticket, node.Async->PublishedIndex());
                CopyFilesTo(id, Image(id, std::to_string(node.Async->Ticket)));
            }
        }
    }
    // Complete a node's oldest pending publication: what it covers is now on
    // "disk" and survives a crash.
    void Complete(uint32_t id) {
        auto& node = Nodes[id];
        if (!node.Up || node.Completions.empty() || FrozenStorage.contains(id)) return;
        const auto [ticket, index] = node.Completions.front();
        node.Completions.pop_front();
        node.Async->Durable = ticket;
        node.Async->DurableLogIndex = index;
        std::filesystem::remove_all(Image(id, "durable"));
        std::filesystem::rename(Image(id, std::to_string(ticket)), Image(id, "durable"));
        ++Stats["publications completed"];
        Guard(id, "ReleaseDurableMessages", [&] {
            node.Raft->ReleaseDurableMessages();
            Settle(node);
        });
    }
    void CompleteAll() {
        if (!AsyncStorage) return;
        ScheduleCompletions();
        for (uint32_t id = 1; id <= NodeCount; ++id)
            while (Nodes[id].Up && !Nodes[id].Completions.empty() && !FrozenStorage.contains(id)) Complete(id);
    }

    void Start(uint32_t id) {
        auto& node = Nodes[id];
        if (AsyncStorage) {
            node.Async = std::make_shared<TAsyncDurableState>((Dir / "raft").string(), id);
            node.State = node.Async;
            node.Async->DurableLogIndex = node.Async->LastLogIndex;
            node.Completions.clear();
        } else {
            node.State = std::make_shared<TDurableState>((Dir / "raft").string(), id);
        }
        auto peers = Peers(id);
        node.Raft = std::make_shared<TRaft>(node.State, id, peers, std::vector<uint32_t>{4, 5}, Limits());
        node.Rsm = std::make_shared<TCheckRsm>(Checker, id);
        node.Processor = std::make_shared<TRequestProcessor>(node.Raft, node.Rsm, peers);
        node.Up = true;
        node.CheckedCommit = node.State->SnapshotIndex;
        if (AsyncStorage) {
            // What it recovered is on disk; so is anything Raft wrote while starting.
            node.Async->Durable = node.Async->Ticket;
            node.Async->DurableLogIndex = node.Async->PublishedIndex();
            CopyFilesTo(id, Image(id, "durable"));
        }
    }

    void Stop(uint32_t id) {
        auto& node = Nodes[id];
        node.Up = false;
        node.Processor.reset();
        node.Raft.reset();
        node.Rsm.reset();
        node.State.reset();
        node.Async.reset();
        for (const auto& [ticket, index] : node.Completions)
            std::filesystem::remove_all(Image(id, std::to_string(ticket)));
        node.Completions.clear();
    }

    void Send(uint32_t from, uint32_t to, TMessageHolder<TMessage> message) {
        if (!Nodes[from].Up) return;
        Network.push_back({from, to, std::move(message)});
    }

    // Raft entry points: any exception escaping them is a failure.
    template<class F>
    void Guard(uint32_t id, const char* what, F f) {
        try {
            f();
        } catch (const std::exception& error) {
            Checker.Fail("node " + std::to_string(id) + " " + what + " threw: " + error.what());
        }
    }

    // A node that cannot start again is unavailable, not unsafe: report it
    // with the clusters that do not recover.
    void Restart(uint32_t id) {
        try {
            Start(id);
        } catch (const std::exception& error) {
            if (Checker.Failure.empty()) Checker.LivenessOnly = true;
            Checker.Fail("node " + std::to_string(id) + " cannot restart: " + error.what());
        }
    }

    void Deliver(size_t position) {
        auto message = std::move(Network[position]);
        Network.erase(Network.begin() + position);
        if (!Nodes[message.To].Up || Cut.contains({message.From, message.To})) {
            ++Stats["dropped by fault"];
            return;
        }
        auto& node = Nodes[message.To];
        ++Stats["delivered"];
        if (Verbose)
            Note("deliver type " + std::to_string(message.Message->Type) + " n" + std::to_string(message.From) +
                " -> n" + std::to_string(message.To) + " term " + std::to_string(message.Message.template Cast<TMessageEx>()->Term) +
                (message.Message->Type == uint32_t(EMessageType::PRE_VOTE_RESPONSE)
                    ? " granted " + std::to_string(message.Message.template Cast<TPreVoteResponse>()->VoteGranted) : ""));
        Guard(message.To, "Process", [&] {
            node.Raft->Process(Clock(message.To), std::move(message.Message));
            Settle(node);
        });
    }

    void TickAll() {
        Now += Tick;
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            if (!Nodes[id].Up) continue;
            const bool wasLeader = Nodes[id].Raft->CurrentStateName() == EState::LEADER;
            Guard(id, "ProcessTimeout", [&] {
                Nodes[id].Raft->ProcessTimeout(Clock(id));
                Settle(Nodes[id]);
            });
            if (wasLeader && Nodes[id].Raft->CurrentStateName() != EState::LEADER &&
                Nodes[id].Raft->GetVolatileState()->LeadershipTransfer) {
                ++Stats["transfers handed over after draining"];
                Note("n" + std::to_string(id) + " hands over to n" +
                    std::to_string(Nodes[id].Raft->GetVolatileState()->LeadershipTransfer->TargetId));
            }
            // TRaftServer flushes staged entries on its timer as well.
            if (GroupCommit && Nodes[id].Up) Flush(id);
        }
    }

    // TRaftServer's FlushStagedEntries: publish staged entries, then let the
    // leader advance its commit index.
    void Flush(uint32_t id) {
        auto& node = Nodes[id];
        if (!node.Raft->HasStagedEntries() && node.Raft->CurrentStateName() != EState::LEADER) return;
        if (node.Raft->HasStagedEntries()) ++Stats["flushes"];
        Guard(id, "FlushLog", [&] {
            node.Raft->FlushLog();
            Settle(node);
        });
    }

    // What TRaftServer does after each Raft call: apply committed entries,
    // dispatch requests waiting for a leader and answer finished ones.
    void Settle(TSimNode& node) {
        node.Processor->ProcessCommitted();
        node.Processor->CheckStateChange();
        node.Processor->ProcessWaiting();
    }

    // A client sends a write or a consistent read to a node that believes it
    // leads. Clients that still believe in a deposed leader send it reads;
    // writes go to the leader of the newest term, so a deposed leader can be
    // asked to read while it has nothing uncommitted to wait for.
    void ClientRequest(uint32_t id, bool mayWrite, bool forceWrite = false) {
        auto& node = Nodes[id];
        TRequest request;
        request.Write = forceWrite || (mayWrite && Chance(0.5));
        request.Node = id;
        request.AcknowledgedBefore = Checker.AcknowledgedIndex;
        request.AnsweredBefore = Checker.AnsweredReadIndex;
        const auto cookie = NextCookie++;
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(uint64_t));
        command->Cookie = cookie;
        if (request.Write) {
            command->Flags = TCommandRequest::EWrite;
            request.Operation = NextOperation++;
            memcpy(command->Data, &request.Operation, sizeof(uint64_t));
        } else {
            command->Flags = TCommandRequest::EConsistent;
        }
        Requests.emplace(cookie, request);
        ++Stats[request.Write ? "client writes" : "client reads"];
        Guard(id, "OnCommandRequest", [&] {
            node.Processor->OnCommandRequest(std::move(command), Client);
            Settle(node);
        });
    }

    // Send the current target to a random leader as an admin request.
    void SendTarget() {
        const auto leaders = Leaders();
        if (leaders.empty()) return;
        const auto id = leaders[Random(leaders.size())];
        const auto bytes = EncodeMembershipTarget(TMembershipTarget{Target, {}, {}});
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + bytes.size());
        command->Flags = TCommandRequest::EMembership;
        command->Cookie = NextCookie++;
        memcpy(command->Data, bytes.data(), bytes.size());
        AdminCookies.insert(command->Cookie);
        ++Stats["admin requests"];
        Guard(id, "OnCommandRequest", [&] {
            Nodes[id].Processor->OnCommandRequest(std::move(command), Client);
            Settle(Nodes[id]);
        });
    }

    void OnReply(TMessageHolder<TMessage> message) {
        if (message->Type != uint32_t(EMessageType::COMMAND_RESPONSE)) return;
        const auto reply = message.template Cast<TCommandResponse>();
        if (AdminCookies.erase(reply->Cookie)) {
            ++Stats[reply->ErrorCode == TCommandResponse::Success ? "admin requests accepted" :
                "admin requests refused or failed"];
            return;
        }
        auto it = Requests.find(reply->Cookie);
        if (it == Requests.end()) {
            Checker.Fail("reply to unknown or already answered client request " + std::to_string(reply->Cookie));
            return;
        }
        const auto request = it->second;
        Requests.erase(it);
        if (reply->ErrorCode != TCommandResponse::Success) {
            ++Stats["client requests failed"];
            return;
        }
        const auto index = reply->Index;
        const auto who = "n" + std::to_string(request.Node);
        if (request.Write) {
            ++Stats["client writes acknowledged"];
            Acknowledged.emplace_back(index, request.Operation);
            auto applied = Checker.Applied.find(index);
            if (applied == Checker.Applied.end() || applied->second != request.Operation)
                Checker.Fail(who + " acknowledged operation " + std::to_string(request.Operation) + " at index " +
                    std::to_string(index) + ", which holds " +
                    (applied == Checker.Applied.end() ? std::string("no client operation") :
                        "operation " + std::to_string(applied->second)));
            Checker.AcknowledgedIndex = std::max(Checker.AcknowledgedIndex, index);
        } else {
            ++Stats["client reads answered"];
            if (index < request.AcknowledgedBefore)
                Checker.Fail(who + " answered a consistent read with index " + std::to_string(index) +
                    ", missing a write acknowledged at " + std::to_string(request.AcknowledgedBefore) +
                    " before the read was sent");
            if (index < request.AnsweredBefore)
                Checker.Fail(who + " answered a consistent read with index " + std::to_string(index) +
                    ", older than a read answered at " + std::to_string(request.AnsweredBefore) +
                    " before it was sent");
            Checker.AnsweredReadIndex = std::max(Checker.AnsweredReadIndex, index);
        }
        Note("client " + std::string(request.Write ? "write" : "read") + " answered by " + who +
            " at index " + std::to_string(index));
    }

    std::vector<uint32_t> Leaders() {
        std::vector<uint32_t> leaders;
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (Nodes[id].Up && Nodes[id].Raft->CurrentStateName() == EState::LEADER) leaders.push_back(id);
        return leaders;
    }

    bool ClientAppend(uint32_t id) {
        auto& node = Nodes[id];
        auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + sizeof(uint64_t));
        entry->Term = node.State->CurrentTerm;
        const auto op = NextOperation;
        memcpy(entry->Data, &op, sizeof(op));
        try {
            const auto index = node.Raft->Append(std::move(entry));
            ++NextOperation;
            ++Stats["appended"];
            Note("n" + std::to_string(id) + " appended op " + std::to_string(op) + " at " + std::to_string(index));
            Guard(id, "ProcessCommitted", [&] { Settle(node); });
            return true;
        } catch (const std::exception& error) {
            ++Stats["append refused"];
            return false;
        }
    }

    // The KV example's ReconcileMembership, driven by the simulation's clock.
    void Reconcile(uint32_t id) {
        auto& raft = *Nodes[id].Raft;
        if (raft.CurrentStateName() != EState::LEADER) return;
        // With admin requests the leader follows its committed target.
        std::vector<uint32_t> Target = this->Target;
        if (Admin) {
            const auto committedTarget = raft.GetCommittedMembershipTarget();
            if (!committedTarget) return;
            Target = committedTarget->second.Voters;
        }
        const auto configuration = raft.GetConfigurationState();
        if (configuration.HasUncommittedConfiguration()) return;
        const auto& committed = configuration.Committed;
        if (committed.IsJoint()) {
            const auto& next = committed.NewVoters();
            if (std::binary_search(next.begin(), next.end(), id)) {
                try {
                    raft.FinalizeConfiguration();
                    ++Stats["finalized"];
                    Note("n" + std::to_string(id) + " finalizes " + List(committed.OldVoters()) + " -> " + List(next));
                } catch (const std::exception& error) {
                    // A new leader must commit an entry of its own term first;
                    // the KV example retries, and so does the simulation.
                    if (std::string(error.what()).find("current-term entry must be committed") == std::string::npos)
                        Checker.Fail("node " + std::to_string(id) + " FinalizeConfiguration threw: " + error.what());
                    ++Stats["finalize deferred"];
                }
                return;
            }
            if (raft.GetVolatileState()->LeadershipTransfer) return;
            const auto& match = raft.GetVolatileState()->MatchIndex;
            uint32_t best = 0;
            uint64_t bestMatch = 0;
            for (const auto voter : next) {
                const auto found = match.find(voter);
                const auto index = found == match.end() ? 0 : found->second;
                if (!best || index > bestMatch) { best = voter; bestMatch = index; }
            }
            try {
                const bool wasDraining = raft.IsDrainingForTransfer();
                raft.TransferLeadership(best, Clock(id));
                if (raft.GetVolatileState()->LeadershipTransfer) {
                    ++Stats["leadership transfers"];
                    Note("n" + std::to_string(id) + " transfers leadership to n" + std::to_string(best));
                } else if (!wasDraining && raft.IsDrainingForTransfer()) {
                    ++Stats["transfers waiting for target"];
                    Note("n" + std::to_string(id) + " stops writes until n" + std::to_string(best) + " catches up");
                }
            } catch (const std::exception& error) {
                Note("n" + std::to_string(id) + " transfer refused: " + error.what());
            }
            return;
        }
        if (committed.OldVoters() == Target) { LastReadiness.clear(); return; }
        const auto readiness = raft.CheckJointConfigurationReadiness(Target);
        if (!readiness.Ready()) {
            std::string missing;
            auto note = [&](bool ok, const std::string& what) {
                if (!ok) missing += (missing.empty() ? "" : ", ") + what;
            };
            note(readiness.HasDurableMembershipStorage, "durable membership storage");
            note(readiness.HasStableConfiguration, "stable configuration");
            note(readiness.HasCommittedCurrentTermEntry, "committed current-term entry");
            note(readiness.ChangesVoterSet, "changes voter set");
            note(readiness.HasLogCapacity, "log capacity");
            note(readiness.MissingPeerTargets.empty(), "peer targets " + List(readiness.MissingPeerTargets));
            note(readiness.AddedVotersWithoutCommitAck.empty(),
                "commit ack from " + List(readiness.AddedVotersWithoutCommitAck));
            note(readiness.AddedVotersWithoutSnapshotInstallSupport.empty(),
                "snapshot support of " + List(readiness.AddedVotersWithoutSnapshotInstallSupport));
            note(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport.empty(),
                "application snapshot support of " + List(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport));
            note(readiness.VotersWithoutJointConsensusSupport.empty(),
                "joint consensus support of " + List(readiness.VotersWithoutJointConsensusSupport));
            note(readiness.HasOldSideJointElectionFenceQuorum, "old-side fence quorum");
            LastReadiness = "n" + std::to_string(id) + " not ready for " + List(Target) + ": " +
                (missing.empty() ? "other" : missing);
            return;
        }
        LastReadiness.clear();
        Guard(id, "ProposeJointConfiguration", [&] {
            raft.ProposeJointConfiguration(Target);
            ++Stats["proposed"];
            Note("n" + std::to_string(id) + " proposes " + List(committed.OldVoters()) + " -> " + List(Target));
        });
    }

    void Compact(uint32_t id) {
        auto& node = Nodes[id];
        if (node.Rsm->LastAppliedIndex < node.State->SnapshotIndex + 4) return;
        if (!node.Raft->CheckCompactionMembershipReadiness().Ready()) return;
        try {
            const auto snapshot = node.Raft->CompactShared();
            ++Stats["compactions"];
            Note("n" + std::to_string(id) + " compacts through " + std::to_string(snapshot->Index));
        } catch (const TCompactionDeferred&) {
            ++Stats["compactions deferred"];
        } catch (const std::exception& error) {
            Checker.Fail("node " + std::to_string(id) + " compaction failed while ready: " + error.what());
        }
    }

    void CheckInvariants() {
        if (Leaders().size() > 1) ++Stats["steps with two leaders"];
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            auto& node = Nodes[id];
            if (!node.Up) continue;
            if (node.Raft->CurrentStateName() == EState::LEADER) {
                const auto term = node.State->CurrentTerm;
                auto [it, inserted] = Checker.LeaderOfTerm.emplace(term, id);
                if (!inserted && it->second != id)
                    Checker.Fail("two leaders in term " + std::to_string(term) + ": n" +
                        std::to_string(it->second) + " and n" + std::to_string(id));
            }
            const auto commit = node.Raft->GetVolatileState()->CommitIndex;
            if (commit > node.State->LastLogIndex)
                Checker.Fail("node " + std::to_string(id) + " commit index " + std::to_string(commit) +
                    " is past its last log index " + std::to_string(node.State->LastLogIndex));
            const auto from = std::max(node.CheckedCommit, node.State->SnapshotIndex) + 1;
            for (uint64_t index = from; index <= std::min(commit, node.State->LastLogIndex); ++index) {
                const auto entry = node.State->Get(index);
                const auto value = std::make_tuple(uint64_t(entry->Term), uint32_t(entry->Flags), OperationOf(entry));
                auto [it, inserted] = Checker.Committed.emplace(index, value);
                if (!inserted && it->second != value)
                    Checker.Fail("node " + std::to_string(id) + " committed entry " + std::to_string(index) +
                        " (term " + std::to_string(std::get<0>(value)) + ") differs from one committed before (term " +
                        std::to_string(std::get<0>(it->second)) + ")");
            }
            node.CheckedCommit = std::max(node.CheckedCommit, commit);
        }
    }

    void Partition() {
        Cut.clear();
        const auto kind = Random(3);
        if (kind == 0) {
            // Split into two sides.
            std::vector<uint32_t> side;
            for (uint32_t id = 1; id <= NodeCount; ++id) if (Chance(0.5)) side.push_back(id);
            for (uint32_t a = 1; a <= NodeCount; ++a)
                for (uint32_t b = 1; b <= NodeCount; ++b) {
                    const bool aIn = std::find(side.begin(), side.end(), a) != side.end();
                    const bool bIn = std::find(side.begin(), side.end(), b) != side.end();
                    if (a != b && aIn != bIn) Cut.insert({a, b});
                }
            Note("partition: {" + List(side) + "} from the rest");
        } else if (kind == 1) {
            // Bridge: two groups that each see one node in the middle.
            std::vector<uint32_t> order{1, 2, 3, 4, 5};
            std::shuffle(order.begin(), order.end(), Rng);
            const auto bridge = order[0];
            for (uint32_t a : {order[1], order[2]})
                for (uint32_t b : {order[3], order[4]}) { Cut.insert({a, b}); Cut.insert({b, a}); }
            Note("partition: bridge through n" + std::to_string(bridge));
        } else {
            const uint32_t a = Random(NodeCount) + 1;
            uint32_t b = Random(NodeCount - 1) + 1;
            if (b >= a) ++b;
            Cut.insert({a, b});
            Note("partition: one way n" + std::to_string(a) + " -> n" + std::to_string(b));
        }
        ++Stats["partitions"];
    }

    std::string Describe() {
        std::ostringstream out;
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            const auto& node = Nodes[id];
            out << "  n" << id;
            if (!node.Up) { out << " down\n"; continue; }
            const auto configuration = node.Raft->GetConfigurationState();
            out << " state " << int(node.Raft->CurrentStateName()) << " term " << node.State->CurrentTerm
                << " commit " << node.Raft->GetVolatileState()->CommitIndex << " last " << node.State->LastLogIndex
                << "/" << node.State->LastLogTerm
                << " snapshot " << node.State->SnapshotIndex << " applied " << node.Rsm->LastAppliedIndex
                << " voters " << List(configuration.Committed.OldVoters());
            if (configuration.Committed.IsJoint()) out << "->" << List(configuration.Committed.NewVoters());
            out << " @" << configuration.Committed.ConfigurationIndex() << "/" << configuration.Committed.ConfigurationTerm();
            if (configuration.HasUncommittedConfiguration())
                out << " pending " << List(configuration.Latest.OldVoters()) << "->" << List(configuration.Latest.NewVoters())
                    << " @" << configuration.Latest.ConfigurationIndex() << "/" << configuration.Latest.ConfigurationTerm();
            out << "\n";
            if (node.Raft->CurrentStateName() == EState::LEADER) {
                const auto* volatileState = node.Raft->GetVolatileState();
                auto value = [](const auto& map, uint32_t peer) -> std::string {
                    const auto it = map.find(peer);
                    return it == map.end() ? "-" : std::to_string(it->second);
                };
                out << "     peers (match/commit ack/last sent/last acked):";
                for (uint32_t peer = 1; peer <= NodeCount; ++peer) {
                    if (peer == id) continue;
                    out << " n" << peer << " " << value(volatileState->MatchIndex, peer) << "/"
                        << value(volatileState->CommitAckIndex, peer) << "/"
                        << value(volatileState->LastSentSeqno, peer) << "/"
                        << value(volatileState->ReadAckSeqno, peer)
                        << (node.Raft->IsLearnerCommitAcknowledged(peer) ? " ack" : "");
                }
                out << "\n";
            }
            if (const auto snapshot = node.State->GetSnapshot()) {
                out << "     snapshot " << snapshot->Index << "/" << snapshot->Term << " config " << List(snapshot->Voters);
                if (snapshot->IsJoint()) out << "->" << List(snapshot->JointVoters);
                out << " @" << snapshot->ConfigurationIndex << "/" << snapshot->ConfigurationTerm << " history:";
                for (const auto& t : snapshot->ConfigurationTransitions)
                    out << " [" << List(t.OldVoters) << "->" << List(t.NewVoters) << " joint " << t.JointIndex << "/"
                        << t.JointTerm << " stable " << t.StableIndex << "/" << t.StableTerm << "]";
                out << "\n";
            }
        }
        return out.str();
    }

    std::string Report() {
        std::ostringstream out;
        out << "seed " << Seed << " step " << Step << ": " << Checker.Failure << "\n" << Describe();
        if (!LastReadiness.empty()) out << "  last readiness: " << LastReadiness << "\n";
        out << "  in flight: " << Network.size() << " messages\n";
        out
            << "last actions:\n";
        for (const auto& line : Trace) out << "  " << line << "\n";
        out << "rerun: SIM_FIRST_SEED=" << Seed << " SIM_SEEDS=1 SIM_VERBOSE=1\n";
        return out.str();
    }

    // A leader asks a random other voter to take over. Refusals are expected
    // while a configuration is uncommitted or the leader has nothing
    // committed in its term.
    void RandomTransfer(uint32_t id) {
        auto& raft = *Nodes[id].Raft;
        const auto voters = raft.GetVoterIds();
        std::vector<uint32_t> others;
        for (auto voter : voters) if (voter != id) others.push_back(voter);
        if (others.empty()) return;
        const auto target = others[Random(others.size())];
        try {
            raft.TransferLeadership(target, Clock(id));
            ++Stats[raft.GetVolatileState()->LeadershipTransfer ? "random transfers handed over" :
                "random transfers waiting for target"];
            Note("n" + std::to_string(id) + " transfers leadership to n" + std::to_string(target) + " on request");
        } catch (const std::invalid_argument&) {
            ++Stats["random transfers refused"];
        } catch (const std::logic_error&) {
            ++Stats["random transfers refused"];
        }
    }

    void RandomStep() {
        // Only in these modes, so other schedules stay as they were.
        if (AsyncStorage) {
            ScheduleCompletions();
            if (Chance(AsyncCompletionChance)) {
                std::vector<uint32_t> pending;
                for (uint32_t id = 1; id <= NodeCount; ++id)
                    if (Nodes[id].Up && !Nodes[id].Completions.empty()) pending.push_back(id);
                if (!pending.empty()) {
                    Complete(pending[Random(pending.size())]);
                    return;
                }
            }
        }
        if (Transfers && Chance(0.01)) {
            for (auto id : Leaders()) RandomTransfer(id);
            return;
        }
        if (GroupCommit && Chance(0.15)) {
            const uint32_t id = Random(NodeCount) + 1;
            if (Nodes[id].Up) Flush(id);
            return;
        }
        const auto roll = Random(1000);
        if (roll < 450) {
            if (!Network.empty()) Deliver(Random(Network.size()));
        } else if (roll < 650) {
            TickAll();
        } else if (roll < 760) {
            const auto leaders = Leaders();
            uint32_t newest = 0;
            for (auto id : leaders)
                if (!newest || Nodes[id].State->CurrentTerm > Nodes[newest].State->CurrentTerm) newest = id;
            for (auto id : leaders)
                if (Chance(0.7)) {
                    if (Clients) {
                        if (id != newest) ++Stats["client reads to older leaders"];
                        ClientRequest(id, id == newest);
                    }
                    else ClientAppend(id);
                }
        } else if (roll < 790) {
            if (!Network.empty()) {
                Network.erase(Network.begin() + Random(Network.size()));
                ++Stats["dropped"];
            }
        } else if (roll < 815) {
            if (!Network.empty()) {
                const auto& message = Network[Random(Network.size())];
                Network.push_back({message.From, message.To, message.Message});
                ++Stats["duplicated"];
            }
        } else if (roll < 825) {
            std::vector<uint32_t> up;
            for (uint32_t id = 1; id <= NodeCount; ++id) if (Nodes[id].Up) up.push_back(id);
            if (up.size() > 3) {
                const auto id = up[Random(up.size())];
                Note("crash n" + std::to_string(id));
                if (Nodes[id].Raft->HasStagedEntries()) {
                    ++Stats["crashes losing staged entries"];
                    Stats["staged entries lost"] += Nodes[id].State->LastLogIndex - Nodes[id].State->DurableIndex();
                }
                const bool unsynced = AsyncStorage && Nodes[id].Async->Durable < Nodes[id].Async->Ticket;
                Stop(id);
                if (unsynced) {
                    // Power loss: publications that had not completed are gone.
                    RestoreDurableImage(id);
                    ++Stats["crashes losing unsynced publications"];
                }
                ++Stats["crashes"];
            }
        } else if (roll < 860) {
            std::vector<uint32_t> down;
            for (uint32_t id = 1; id <= NodeCount; ++id) if (!Nodes[id].Up) down.push_back(id);
            if (!down.empty()) {
                const auto id = down[Random(down.size())];
                Note("restart n" + std::to_string(id));
                Restart(id);
                ++Stats["restarts"];
            }
        } else if (roll < 880) {
            if (Cut.empty()) Partition();
            else { Cut.clear(); Note("heal"); }
        } else if (roll < 890) {
            std::vector<uint32_t> target;
            while (target.empty())
                for (uint32_t id = 1; id <= NodeCount; ++id) if (Chance(0.6)) target.push_back(id);
            Target = target;
            Note("membership target " + List(Target));
            ++Stats["targets"];
            if (Admin) SendTarget();
        } else if (roll < 960) {
            for (auto id : Leaders()) Reconcile(id);
        } else {
            const uint32_t id = Random(NodeCount) + 1;
            if (Nodes[id].Up) Compact(id);
        }
    }

    // With priorities, a healed cluster must also move leadership to a
    // voter of the highest priority within 10 simulated seconds.
    void ConvergeOnPriority() {
        auto topLeader = [&] {
            for (auto id : Leaders()) {
                uint32_t highest = 0;
                for (auto voter : Nodes[id].Raft->GetVoterIds()) highest = std::max(highest, Priorities[voter]);
                if (Priorities[id] == highest) return true;
            }
            return false;
        };
        if (topLeader()) { ++Stats["converged under a top-priority leader"]; return; }
        const auto deadline = Now + std::chrono::seconds(10);
        while (Now < deadline && Checker.Failure.empty()) {
            ++Step;
            HealthyTick();
            if (topLeader()) { ++Stats["moved to a top-priority leader"]; return; }
        }
        if (Checker.Failure.empty()) {
            Checker.LivenessOnly = true;
            Checker.Fail("no leader of the highest voter priority within 10 s after converging");
        }
    }

    // Heal everything, restart every node and require a new entry to reach
    // every node's application within a bounded simulated time.
    void Converge() {
        Note("final: heal, restart every node, wait for a new entry everywhere");
        Cut.clear();
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (!Nodes[id].Up) Restart(id);
        uint64_t finalIndex = 0;
        const auto deadline = Now + std::chrono::seconds(120);
        while (Now < deadline && Checker.Failure.empty()) {
            ++Step;
            // A healthy network: everything sent in a tick arrives within it,
            // so a reconciling leader sees its peers' latest answers. (With
            // a heartbeat always in flight to some peer, readiness, which
            // needs every added voter to have answered the latest request,
            // could never be reached.)
            CompleteAll();
            TickAll();
            for (size_t i = 0; i < 4096 && !Network.empty(); ++i) Deliver(Random(Network.size()));
            for (auto id : Leaders()) Reconcile(id);
            CheckInvariants();
            if (Admin && (Step % 20) == 0) {
                bool committed = false;
                for (auto id : Leaders()) {
                    const auto commit = Nodes[id].Raft->GetVolatileState()->CommitIndex;
                    const auto target = Nodes[id].Raft->GetCommittedMembershipTarget();
                    committed = committed || (Nodes[id].State->LogTerm(commit) == Nodes[id].State->CurrentTerm &&
                        target && target->second.Voters == Target);
                }
                if (!committed) SendTarget();
            }
            if (!finalIndex) {
                for (auto id : Leaders()) {
                    const auto configuration = Nodes[id].Raft->GetConfigurationState();
                    if (configuration.HasUncommittedConfiguration() || configuration.Committed.IsJoint() ||
                        configuration.Committed.OldVoters() != Target)
                        continue;
                    // With admin requests the leader must also have committed
                    // the final target; an older committed one would still
                    // move it away (seed 450 with every mode).
                    if (Admin) {
                        // Only once it committed an entry of its own term does
                        // a new leader know every committed target (seed 450).
                        const auto& raft = *Nodes[id].Raft;
                        const auto commit = raft.GetVolatileState()->CommitIndex;
                        if (Nodes[id].State->LogTerm(commit) != Nodes[id].State->CurrentTerm) continue;
                        const auto target = raft.GetCommittedMembershipTarget();
                        if (!target || target->second.Voters != Target) continue;
                    }
                    if (ClientAppend(id)) finalIndex = Nodes[id].State->LastLogIndex;
                }
                continue;
            }
            bool done = true;
            for (uint32_t id = 1; id <= NodeCount; ++id)
                done = done && Nodes[id].Rsm->LastAppliedIndex >= finalIndex;
            if (done) {
                // Every node holds the same application history.
                for (uint32_t id = 2; id <= NodeCount; ++id)
                    if (Nodes[id].Rsm->Log.size() && Nodes[1].Rsm->Log.size()) {
                        const auto& a = Nodes[1].Rsm->Log;
                        const auto& b = Nodes[id].Rsm->Log;
                        const auto common = std::min(a.back().first, b.back().first);
                        std::vector<std::pair<uint64_t, uint64_t>> x, y;
                        for (auto& e : a) if (e.first <= common) x.push_back(e);
                        for (auto& e : b) if (e.first <= common) y.push_back(e);
                        if (x != y) Checker.Fail("n1 and n" + std::to_string(id) + " applied different histories");
                    }
                Note("converged at index " + std::to_string(finalIndex));
                if (!Priorities.empty()) ConvergeOnPriority();
                return;
            }
        }
        if (Checker.Failure.empty()) Checker.LivenessOnly = true;
        if (Checker.Failure.empty())
            Checker.Fail(std::string("no convergence within 120 s after healing (") +
                (finalIndex ? "entry " + std::to_string(finalIndex) + " not applied everywhere" :
                    "no leader with voters " + List(Target) + " appended an entry") + ")");
    }

    // Clients that find a new leader read from it at once, while it may not
    // yet know what its predecessors committed.
    void ReadFromNewLeaders() {
        for (auto id : Leaders()) {
            const auto term = Nodes[id].State->CurrentTerm;
            if (ReadLeaderTerm[id] == term) continue;
            ReadLeaderTerm[id] = term;
            ClientRequest(id, false);
        }
    }

    // A healthy network for one tick: every message sent arrives within it.
    void HealthyTick() {
        CompleteAll();
        TickAll();
        for (size_t i = 0; i < 4096 && !Network.empty(); ++i) Deliver(Random(Network.size()));
        CheckInvariants();
    }

    // The read that a consistent read's leadership round exists for: isolate
    // a leader with nothing uncommitted, let its successor acknowledge a
    // write, then ask the old leader, which still believes it leads, for a
    // consistent read. It must not answer from its older state. Returns
    // whether the scenario was reached.
    bool DeposedLeaderRead() {
        uint32_t old = 0;
        for (int i = 0; i < 400 && !old && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            for (auto id : Leaders()) {
                const auto& node = Nodes[id];
                const auto commit = node.Raft->GetVolatileState()->CommitIndex;
                if (node.State->LastLogTerm == node.State->CurrentTerm && commit == node.State->LastLogIndex &&
                    node.Rsm->LastAppliedIndex == commit)
                    old = id;
            }
        }
        if (!old) return false;
        const auto oldTerm = Nodes[old].State->CurrentTerm;
        const auto oldApplied = Nodes[old].Rsm->LastAppliedIndex;
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (id != old) { Cut.insert({old, id}); Cut.insert({id, old}); }
        Note("isolate leader n" + std::to_string(old) + " (term " + std::to_string(oldTerm) + ")");
        uint64_t writeCookie = 0;
        for (int i = 0; i < 200 && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            if (Nodes[old].Raft->CurrentStateName() != EState::LEADER) return false;
            if (Checker.AcknowledgedIndex > oldApplied) break;
            for (auto id : Leaders())
                if (id != old && Nodes[id].State->CurrentTerm > oldTerm && !Requests.contains(writeCookie)) {
                    writeCookie = NextCookie;
                    ClientRequest(id, true, true);
                }
        }
        if (Checker.AcknowledgedIndex <= oldApplied || Nodes[old].Raft->CurrentStateName() != EState::LEADER)
            return false;
        Note("read from deposed leader n" + std::to_string(old));
        ClientRequest(old, false);
        for (int i = 0; i < 10 && Checker.Failure.empty(); ++i) { ++Step; HealthyTick(); }
        return true;
    }

    // Leadership transfer with the old leader isolated in the middle of it:
    // a membership target without the current leader makes Reconcile commit
    // a joint configuration and transfer leadership, while clients keep
    // writing to the leader. When the transfer starts, the old leader is cut
    // off, before or after its TimeoutNow reaches the target. Every write sent
    // to it must then be answered, and every acknowledged write must still
    // hold its index once the cluster converges. Returns whether a transfer
    // was isolated.
    bool IsolatedTransfer() {
        uint32_t old = 0;
        for (int i = 0; i < 400 && !old && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            for (auto id : Leaders()) Reconcile(id);
            for (auto id : Leaders()) {
                const auto configuration = Nodes[id].Raft->GetConfigurationState();
                if (!configuration.HasUncommittedConfiguration() && !configuration.Committed.IsJoint() &&
                    configuration.Committed.OldVoters() == Target)
                    old = id;
            }
        }
        if (!old) return false;
        // Keep the other voters and add a learner, if there is one.
        std::vector<uint32_t> target;
        for (auto id : Target) if (id != old) target.push_back(id);
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (std::find(Target.begin(), Target.end(), id) == Target.end()) { target.push_back(id); break; }
        std::sort(target.begin(), target.end());
        Target = target;
        Note("membership target " + List(Target) + " without leader n" + std::to_string(old));
        std::set<uint32_t> toOld;  // Cookies of writes sent to the old leader.
        // The old leader hands over in Reconcile, or on its timer once a
        // draining transfer's target catches up.
        auto handedOver = [&] {
            return Nodes[old].Raft->CurrentStateName() != EState::LEADER &&
                Nodes[old].Raft->GetVolatileState()->LeadershipTransfer.has_value();
        };
        bool transferred = false;
        for (int i = 0; i < 400 && Checker.Failure.empty() && !transferred; ++i) {
            ++Step;
            // A write every tick: the transfer has to stop them to catch the
            // target up (TRaft::TransferLeadership).
            if (Nodes[old].Raft->CurrentStateName() == EState::LEADER) {
                toOld.insert(NextCookie);
                ClientRequest(old, true, true);
            }
            CompleteAll();
            TickAll();
            if ((transferred = handedOver())) break;
            for (size_t j = 0; j < 4096 && !Network.empty(); ++j) Deliver(Random(Network.size()));
            for (auto id : Leaders()) Reconcile(id);
            CheckInvariants();
            transferred = handedOver();
        }
        if (!transferred) {
            Note("no transfer; " + LastReadiness);
            return false;
        }
        // Isolate the old leader before or after its TimeoutNow is delivered.
        const bool delivered = Chance(0.5);
        if (delivered)
            for (size_t j = 0; j < 4096 && !Network.empty(); ++j) Deliver(Random(Network.size()));
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (id != old) { Cut.insert({old, id}); Cut.insert({id, old}); }
        Note(std::string("isolate n") + std::to_string(old) + " during its transfer, TimeoutNow " +
            (delivered ? "delivered" : "not delivered"));
        for (int i = 0; i < 200 && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            for (auto id : Leaders()) {
                if (id != old) {
                    if (Chance(0.3)) ClientRequest(id, true, true);
                    Reconcile(id);
                }
            }
        }
        for (const auto cookie : toOld)
            if (Requests.contains(cookie))
                Checker.Fail("a write sent to n" + std::to_string(old) + " before its transfer was never answered");
        // A client gives up on a node it cannot reach; drop what was in flight to it.
        for (auto it = Requests.begin(); it != Requests.end();)
            it = it->second.Node == old ? Requests.erase(it) : std::next(it);
        Converge();
        for (const auto& [index, op] : Acknowledged) {
            auto applied = Checker.Applied.find(index);
            if (applied == Checker.Applied.end() || applied->second != op)
                Checker.Fail("acknowledged operation " + std::to_string(op) + " at index " + std::to_string(index) +
                    " is not there after the transfer");
        }
        return true;
    }

    // A candidate must not ask for votes before its new term and self-vote
    // are durable. Voters 1,2,3: the leader hands leadership to voter A while
    // A's storage is frozen and the third voter C is cut off; A starts an
    // election in a new term; A then crashes and loses whatever was not
    // durable, and C campaigns. Had A asked for votes early, it could have won
    // that term, and after the crash vote for C in the same term: two leaders
    // in one term. Returns whether A had started the election when it crashed.
    bool CandidateCrashBeforeDurableVote() {
        for (int i = 0; i < 400 && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            const auto leaders = Leaders();
            if (leaders.size() == 1) {
                const auto& state = *Nodes[leaders[0]].State;
                if (state.LogTerm(Nodes[leaders[0]].Raft->GetVolatileState()->CommitIndex) == state.CurrentTerm &&
                    Nodes[leaders[0]].Raft->GetVoterIds() == std::vector<uint32_t>{1, 2, 3})
                    break;
            }
        }
        const auto leaders = Leaders();
        if (leaders.size() != 1 || Nodes[leaders[0]].Raft->GetVoterIds() != std::vector<uint32_t>{1, 2, 3})
            return false;
        const auto x = leaders[0];
        std::vector<uint32_t> others;
        for (uint32_t id : {1u, 2u, 3u}) if (id != x) others.push_back(id);
        const auto a = others[Random(2)], c = a == others[0] ? others[1] : others[0];
        const auto term = Nodes[x].State->CurrentTerm;
        FrozenStorage.insert(a);
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (id != c) { Cut.insert({c, id}); Cut.insert({id, c}); }
        Note("freeze n" + std::to_string(a) + "'s storage, cut off n" + std::to_string(c) +
            ", n" + std::to_string(x) + " transfers leadership to n" + std::to_string(a));
        try {
            Nodes[x].Raft->TransferLeadership(a, Clock(x));
        } catch (const std::exception&) {
            FrozenStorage.erase(a);
            return false;
        }
        // Wait for A's election, then give its vote requests time to be
        // answered: with the gate they are held, so A cannot win.
        bool started = false;
        int since = 0;
        for (int i = 0; i < 200 && Checker.Failure.empty(); ++i) {
            ++Step;
            HealthyTick();
            started = started || (Nodes[a].State->CurrentTerm > term && Nodes[a].Async->Durable < Nodes[a].Async->Ticket);
            if (started && (++since >= 20 || Nodes[a].Raft->CurrentStateName() == EState::LEADER)) break;
        }
        if (!started || Nodes[a].Async->Durable >= Nodes[a].Async->Ticket) { FrozenStorage.erase(a); return false; }
        if (Nodes[a].Raft->CurrentStateName() == EState::LEADER) ++Stats["candidates that won before a durable vote"];
        Note("crash n" + std::to_string(a) + " before its term " +
            std::to_string(Nodes[a].State->CurrentTerm) + " is durable");
        Stop(a);
        RestoreDurableImage(a);
        FrozenStorage.erase(a);
        Restart(a);
        // C campaigns with only A to answer: X stays cut off, and only C's
        // timer runs, so A cannot campaign first. C needs A's vote in A's
        // forgotten term.
        Cut.clear();
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (id != x) { Cut.insert({x, id}); Cut.insert({id, x}); }
        Note("n" + std::to_string(c) + " campaigns, n" + std::to_string(x) + " cut off");
        for (int i = 0; i < 100 && Checker.Failure.empty() &&
                Nodes[c].Raft->CurrentStateName() != EState::LEADER; ++i) {
            ++Step;
            Now += Tick;
            CompleteAll();
            Guard(c, "ProcessTimeout", [&] {
                Nodes[c].Raft->ProcessTimeout(Clock(c));
                Settle(Nodes[c]);
            });
            for (size_t j = 0; j < 4096 && !Network.empty(); ++j) Deliver(Random(Network.size()));
            CheckInvariants();
        }
        Cut.clear();
        for (int i = 0; i < 200 && Checker.Failure.empty(); ++i) { ++Step; HealthyTick(); }
        return true;
    }

    bool Run(uint64_t steps) {
        for (Step = 1; Step <= steps && Checker.Failure.empty(); ++Step) {
            RandomStep();
            if (Clients) ReadFromNewLeaders();
            CheckInvariants();
        }
        if (Checker.Failure.empty()) Converge();
        return Checker.Failure.empty();
    }
};

void TEndpoint::Send(TMessageHolder<TMessage> message) {
    Simulation->Send(From, To, std::move(message));
}

void TClient::Send(TMessageHolder<TMessage> message) {
    Simulation->OnReply(std::move(message));
}

void test_randomized_cluster_simulation(void**) {
#ifdef __linux__
    const auto seeds = EnvNumber("SIM_SEEDS", 20);
    const auto first = EnvNumber("SIM_FIRST_SEED", 1);
    const auto steps = EnvNumber("SIM_STEPS", 2000);
    const auto root = std::filesystem::temp_directory_path() / ("miniraft-simulation-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const bool strictLiveness = EnvNumber("SIM_STRICT_LIVENESS", 0) != 0;
    std::map<std::string, uint64_t> totals;
    uint64_t failures = 0, livenessFailures = 0;
    // Seeds that found bugs now fixed; they must also recover.
    const std::set<uint64_t> regressionSeeds{5, 6, 18, 35, 81, 153, 187, 233, 271, 439, 443, 475, 525, 544, 546, 880, 1164, 1757, 1870, 2631, 2967, 3354, 3817, 4094, 5021, 5188, 5904, 6517, 7933, 10323, 18736, 21036, 21220, 23007, 30694, 32421, 32685, 35455, 37778, 41793, 824420};
    std::vector<uint64_t> schedule(regressionSeeds.begin(), regressionSeeds.end());
    for (uint64_t seed = first; seed < first + seeds; ++seed)
        if (!regressionSeeds.contains(seed)) schedule.push_back(seed);
    for (const auto seed : schedule) {
        const auto dir = root / std::to_string(seed);
        std::filesystem::create_directories(dir);
        bool ok = false, livenessOnly = false;
        std::string report;
        {
            TSimulation simulation(seed, dir);
            ok = simulation.Run(steps);
            livenessOnly = simulation.Checker.LivenessOnly;
            if (!ok) report = simulation.Report();
            for (const auto& [name, count] : simulation.Stats) totals[name] += count;
        }
        const bool strict = strictLiveness || regressionSeeds.contains(seed);
        if (!ok && livenessOnly && !strict) {
            ++livenessFailures;
            std::cerr << "SIMULATION LIVENESS " << report;
        } else if (!ok) {
            ++failures;
            std::cerr << "SIMULATION FAILURE " << report;
        }
        if (ok || (livenessOnly && !strict)) {
            std::error_code ignored;
            std::filesystem::remove_all(dir, ignored);
        }
    }
    std::cerr << "simulated " << schedule.size() << " seeds of " << steps << " steps: " << failures <<
        " safety failures, " << livenessFailures << " clusters that did not recover;";
    for (const auto& [name, count] : totals) std::cerr << " " << name << "=" << count;
    std::cerr << "\n";
    std::error_code ignored;
    if (!failures) std::filesystem::remove_all(root, ignored);
    else std::cerr << "failing seeds keep their storage under " << root << "\n";
    assert_int_equal(failures, 0);
#endif
}

// A deposed leader asked for a consistent read after its successor
// acknowledged a write (TSimulation::DeposedLeaderRead), from the state each
// seed's random schedule leaves. SIM_SCENARIO_SEEDS sets the number of seeds
// (default 20); SIM_STEPS the random steps before it (default 300).
void test_deposed_leader_consistent_read(void**) {
#ifdef __linux__
    const auto seeds = EnvNumber("SIM_SCENARIO_SEEDS", 20);
    const auto steps = EnvNumber("SIM_STEPS", 300);
    const auto root = std::filesystem::temp_directory_path() / ("miniraft-deposed-read-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    uint64_t reached = 0, failures = 0;
    for (uint64_t seed = 1; seed <= seeds; ++seed) {
        const auto dir = root / std::to_string(seed);
        std::filesystem::create_directories(dir);
        TSimulation simulation(seed, dir);
        simulation.Clients = true;
        simulation.Admin = false;  // The scenarios drive Reconcile with their own Target.
        for (simulation.Step = 1; simulation.Step <= steps && simulation.Checker.Failure.empty(); ++simulation.Step) {
            simulation.RandomStep();
            simulation.CheckInvariants();
        }
        // Start from a healed, fully running cluster.
        simulation.Cut.clear();
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (!simulation.Nodes[id].Up) simulation.Restart(id);
        if (simulation.Checker.Failure.empty() && simulation.DeposedLeaderRead()) ++reached;
        if (!simulation.Checker.Failure.empty() && !simulation.Checker.LivenessOnly) {
            ++failures;
            std::cerr << "DEPOSED LEADER READ FAILURE " << simulation.Report();
        }
    }
    std::cerr << "deposed-leader reads: reached in " << reached << " of " << seeds << " seeds, " <<
        failures << " failures\n";
    std::error_code ignored;
    std::filesystem::remove_all(root, ignored);
    assert_int_equal(failures, 0);
    assert_true(reached * 4 >= seeds);  // The scenario must stay reachable.
#endif
}

// A candidate crashing before its new term and self-vote are durable
// (TSimulation::CandidateCrashBeforeDurableVote), with asynchronous storage.
void test_candidate_crash_before_durable_vote(void**) {
#ifdef __linux__
    const auto seeds = EnvNumber("SIM_SCENARIO_SEEDS", 20);
    const auto root = std::filesystem::temp_directory_path() / ("miniraft-candidate-crash-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const char* previous = std::getenv("SIM_ASYNC_STORAGE");
    const std::string saved = previous ? previous : "";
    setenv("SIM_ASYNC_STORAGE", "1", 1);
    uint64_t reached = 0, failures = 0;
    for (uint64_t seed = 1; seed <= seeds; ++seed) {
        const auto dir = root / std::to_string(seed);
        std::filesystem::create_directories(dir);
        TSimulation simulation(seed, dir);
        simulation.Clients = false;
        simulation.Admin = false;
        if (simulation.Checker.Failure.empty() && simulation.CandidateCrashBeforeDurableVote()) ++reached;
        if (!simulation.Checker.Failure.empty() && !simulation.Checker.LivenessOnly) {
            ++failures;
            std::cerr << "CANDIDATE CRASH FAILURE " << simulation.Report();
        }
    }
    if (previous) setenv("SIM_ASYNC_STORAGE", saved.c_str(), 1);
    else unsetenv("SIM_ASYNC_STORAGE");
    std::cerr << "candidate crashes before a durable vote: reached in " << reached << " of " << seeds <<
        " seeds, " << failures << " failures\n";
    std::error_code ignored;
    std::filesystem::remove_all(root, ignored);
    assert_int_equal(failures, 0);
    assert_true(reached * 4 >= seeds);  // The scenario must stay reachable.
#endif
}

// Leadership transfer with the old leader isolated in the middle of it
// (TSimulation::IsolatedTransfer). SIM_SCENARIO_SEEDS and SIM_STEPS as above.
void test_isolated_leadership_transfer(void**) {
#ifdef __linux__
    const auto seeds = EnvNumber("SIM_SCENARIO_SEEDS", 20);
    const auto steps = EnvNumber("SIM_STEPS", 300);
    const auto root = std::filesystem::temp_directory_path() / ("miniraft-isolated-transfer-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    uint64_t reached = 0, failures = 0;
    for (uint64_t seed = 1; seed <= seeds; ++seed) {
        const auto dir = root / std::to_string(seed);
        std::filesystem::create_directories(dir);
        TSimulation simulation(seed, dir);
        simulation.Clients = true;
        simulation.Admin = false;  // The scenarios drive Reconcile with their own Target.
        for (simulation.Step = 1; simulation.Step <= steps && simulation.Checker.Failure.empty(); ++simulation.Step) {
            simulation.RandomStep();
            simulation.CheckInvariants();
        }
        simulation.Cut.clear();
        for (uint32_t id = 1; id <= NodeCount; ++id)
            if (!simulation.Nodes[id].Up) simulation.Restart(id);
        if (simulation.Checker.Failure.empty() && simulation.IsolatedTransfer()) ++reached;
        if (!simulation.Checker.Failure.empty()) {
            ++failures;
            std::cerr << "ISOLATED TRANSFER FAILURE " << simulation.Report();
        }
    }
    std::cerr << "isolated transfers: reached in " << reached << " of " << seeds << " seeds, " <<
        failures << " failures\n";
    std::error_code ignored;
    std::filesystem::remove_all(root, ignored);
    assert_int_equal(failures, 0);
    assert_true(reached * 4 >= seeds);  // The scenario must stay reachable.
#endif
}

} // namespace

int main() {
    const struct CMUnitTest tests[] = {
        cmocka_unit_test(test_randomized_cluster_simulation),
        cmocka_unit_test(test_deposed_leader_consistent_read),
        cmocka_unit_test(test_isolated_leadership_transfer),
        cmocka_unit_test(test_candidate_crash_before_durable_vote),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
