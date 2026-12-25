#include "../examples/kv.h"
#include "../examples/kv_messages.h"
#include "../examples/kv_ops.h"

#include <miniraft/raft.h>

#include <cstring>
#include <deque>
#include <set>
#include <gtest/gtest.h>

using namespace NKvOps;
using namespace std::chrono_literals;

namespace {

struct TClock : ITimeSource {
    Time Current{};
    Time Now() override { return Current; }
};

constexpr auto Extension = 5s;

std::string Reply(TMessageHolder<TMessage> message, uint32_t* error = nullptr) {
    if (error) *error = TCommandResponse::Success;
    if (!message) return {};  // Legacy writes answer nothing.
    auto reply = message.Cast<TCommandResponse>();
    if (error) *error = reply->ErrorCode;
    return std::string(reply->Data, reply->Len - sizeof(TCommandResponse));
}

// Applies a write command through the log entry path, as replicas do.
std::string Write(TKv& kv, const TMessageHolder<TCommandRequest>& command, uint64_t index, uint32_t* error = nullptr) {
    kv.Validate(command);
    return Reply(kv.Write(kv.Prepare(command), index), error);
}

TLeaseResult Grant(TKv& kv, int64_t ttl, uint64_t index, int64_t id = 0) {
    uint32_t error = 0;
    const auto data = Write(kv, MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = id, .Ttl = ttl}), index, &error);
    EXPECT_EQ(error, TCommandResponse::Success) << data;
    return DecodeLeaseResult(data);
}

std::string Rejected(TKv& kv, const TMessageHolder<TCommandRequest>& command, uint64_t index) {
    uint32_t error = 0;
    const auto data = Write(kv, command, index, &error);
    EXPECT_EQ(error, TCommandResponse::ApplicationRejected);
    EXPECT_EQ(kv.LastAppliedIndex, index);
    return data;
}

TMessageHolder<TCommandRequest> Revoke(int64_t id) { return MakeLeaseRequest({.Kind = EKind::LeaseRevoke, .Id = id}); }

TMessageHolder<TCommandRequest> Put(const std::string& key, uint64_t lease, bool ignoreLease = false) {
    return MakeTxnRequest({.Success = {TPutOp{.Key = key, .Value = "v", .Lease = lease, .IgnoreLease = ignoreLease}}});
}

TLeaseResult Read(TKv& kv, TLeaseRequest request) {
    auto command = MakeLeaseRequest(request);
    kv.Validate(command);
    return DecodeLeaseResult(Reply(kv.Read(command, kv.LastAppliedIndex)));
}

std::set<std::string> Keys(TKv& kv) {
    std::set<std::string> keys;
    for (const auto& kvs : kv.Range({.Key = std::string(1, '\0'), .RangeEnd = std::string(1, '\0')}).Kvs)
        keys.insert(kvs.Key);
    return keys;
}

std::shared_ptr<TClock> LeadingClock(TKv& kv) {
    auto clock = std::make_shared<TClock>();
    kv.SetLeaseClock(clock, Extension);
    kv.OnLeadershipStarted(1);
    return clock;
}

}

TEST(KvLeases, revoking_a_lease_deletes_its_keys_and_only_those) {
    TKv kv;
    (void)LeadingClock(kv);
    const auto lease = Grant(kv, 10, 1);
    ASSERT_EQ(lease.Id, 1);  // The grant's index, as every replica picks.
    ASSERT_EQ(lease.Ttl, 10);
    Write(kv, Put("a", 1), 2);
    Write(kv, Put("b", 0), 3);
    Write(kv, Put("c", 1), 4);
    const auto ttl = Read(kv, {.Kind = EKind::LeaseTimeToLive, .Id = 1, .Keys = true});
    ASSERT_EQ(ttl.GrantedTtl, 10);
    ASSERT_EQ(ttl.Keys, (std::vector<std::string>{"a", "c"}));
    ASSERT_EQ(kv.Range({.Key = "a"}).Kvs.at(0).Lease, 1u);

    ASSERT_EQ(DecodeLeaseResult(Write(kv, Revoke(1), 5)).Id, 1);
    ASSERT_EQ(Keys(kv), std::set<std::string>{"b"});
    ASSERT_TRUE(kv.Leases().empty());
    ASSERT_EQ(Read(kv, {.Kind = EKind::LeaseTimeToLive, .Id = 1}).Ttl, -1);
    ASSERT_TRUE(Read(kv, {.Kind = EKind::LeaseLeases}).Leases.empty());
}

TEST(KvLeases, invalid_lease_writes_are_rejected_and_change_nothing) {
    TKv kv;
    Grant(kv, 10, 1, 7);
    Write(kv, Put("a", 7), 2);
    ASSERT_EQ(Rejected(kv, Put("b", 8), 3), "etcdserver: requested lease not found");
    ASSERT_EQ(Rejected(kv, MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = 7, .Ttl = 5}), 4),
              "etcdserver: lease already exists");
    ASSERT_EQ(Rejected(kv, Revoke(8), 5), "etcdserver: requested lease not found");
    // A transaction with one bad put changes nothing at all.
    ASSERT_EQ(Rejected(kv, MakeTxnRequest({.Success = {TPutOp{.Key = "c", .Value = "1"},
                                                       TPutOp{.Key = "d", .Value = "1", .Lease = 9}}}), 6),
              "etcdserver: requested lease not found");
    ASSERT_EQ(Keys(kv), std::set<std::string>{"a"});
    // Refused before the log: a bad time to live or id.
    EXPECT_THROW(MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Ttl = 0}), TMessageError);
    EXPECT_THROW(MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Ttl = MaxLeaseTtl + 1}), TMessageError);
    EXPECT_THROW(MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = -1, .Ttl = 5}), TMessageError);
    EXPECT_THROW(MakeLeaseRequest({.Kind = EKind::LeaseRevoke, .Id = 0}), TMessageError);
    // A picked id skips one already taken.
    ASSERT_EQ(Grant(kv, 5, 7).Id, 8);
}

TEST(KvLeases, a_key_leaves_its_lease_when_put_without_it_or_deleted) {
    TKv kv;
    Grant(kv, 10, 1);
    Grant(kv, 10, 2);
    for (uint64_t i = 0; i < 5; ++i) Write(kv, Put(std::string(1, char('a' + i)), 1), 3 + i);  // a..e, 3..7
    Write(kv, Put("a", 0), 8);                 // Detached.
    Write(kv, Put("b", 0, true), 9);           // Keeps lease 1.
    Write(kv, Put("c", 2), 10);                // Moves to lease 2.
    Write(kv, MakeTxnRequest({.Success = {TDeleteOp{.Key = "d"}}}), 11);
    auto del = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + 1);  // The legacy del.
    del->Flags = TCommandRequest::EWrite;
    del->KeySize = 1;
    del->TKvEntry::Data[0] = 'e';
    Write(kv, del, 12);
    ASSERT_EQ(kv.Leases().at(1).Keys, (std::set<std::string, std::less<>>{"b"}));
    ASSERT_EQ(kv.Leases().at(2).Keys, (std::set<std::string, std::less<>>{"c"}));
    // d and e come back without a lease.
    Write(kv, Put("d", 0), 13);
    Write(kv, Put("e", 0), 14);
    Write(kv, Revoke(1), 15);
    ASSERT_EQ(Keys(kv), (std::set<std::string>{"a", "c", "d", "e"}));
}

TEST(KvLeases, only_a_leader_expires_leases_and_a_new_leader_extends_them) {
    TKv kv;
    auto clock = std::make_shared<TClock>();
    kv.SetLeaseClock(clock, Extension);
    Grant(kv, 10, 1);
    // A follower never expires anything, however long it waits.
    clock->Current += 1h;
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
    EXPECT_THROW(Read(kv, {.Kind = EKind::LeaseKeepAlive, .Id = 1}), TMessageError);

    kv.OnLeadershipStarted(2);  // Deadline: now + 10 s + the extension.
    clock->Current += 15s - 1ms;
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
    clock->Current += 1ms;
    ASSERT_EQ(kv.TakeExpiredLeases(), std::vector<int64_t>{1});
    // Offered once; again only if the revoke has not applied within the extension.
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
    // Its revoke is under way: a keep-alive finds no lease.
    ASSERT_EQ(Read(kv, {.Kind = EKind::LeaseKeepAlive, .Id = 1}).Ttl, 0);
    clock->Current += Extension;
    ASSERT_EQ(kv.TakeExpiredLeases(), std::vector<int64_t>{1});
    // Losing leadership forgets the offers, and stops expiry.
    kv.OnLeadershipStopped(2);
    clock->Current += 1h;
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
    kv.OnLeadershipStarted(3);
    clock->Current += 15s;
    ASSERT_EQ(kv.TakeExpiredLeases(), std::vector<int64_t>{1});
    Write(kv, Revoke(1), 2);
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
}

TEST(KvLeases, keep_alive_moves_the_deadline_and_time_to_live_reports_it) {
    TKv kv;
    auto clock = LeadingClock(kv);
    Grant(kv, 10, 1);
    clock->Current += 9s;
    auto renewed = Read(kv, {.Kind = EKind::LeaseKeepAlive, .Id = 1});
    ASSERT_EQ(renewed.Id, 1);
    ASSERT_EQ(renewed.Ttl, 10);
    clock->Current += 9s + 500ms;
    ASSERT_TRUE(kv.TakeExpiredLeases().empty());
    ASSERT_EQ(Read(kv, {.Kind = EKind::LeaseTimeToLive, .Id = 1}).Ttl, 1);  // 0.5 s, rounded up.
    clock->Current += 500ms;
    ASSERT_EQ(kv.TakeExpiredLeases(), std::vector<int64_t>{1});
    ASSERT_EQ(Read(kv, {.Kind = EKind::LeaseKeepAlive, .Id = 99}).Ttl, 0);
    ASSERT_EQ(Read(kv, {.Kind = EKind::LeaseTimeToLive, .Id = 99}).Ttl, -1);
}

TEST(KvLeases, snapshots_carry_leases_and_stay_readable_without_them) {
    TKv kv;
    Write(kv, Put("plain", 0), 1);
    const auto plain = kv.SaveSnapshot();
    ASSERT_EQ(plain.substr(0, 8), "MRKV0002");  // No leases: nodes without lease support read it.
    Grant(kv, 30, 2);
    Grant(kv, 60, 3, 100);
    Write(kv, Put("a", 2), 4);
    Write(kv, Put("b", 100), 5);
    const auto image = kv.SaveSnapshot();
    ASSERT_EQ(image.substr(0, 8), "MRKV0003");
    struct TSink : ISnapshotSink {
        std::string Bytes;
        void Write(std::span<const char> bytes) override { Bytes.append(bytes.data(), bytes.size()); }
    } sink;
    kv.WriteSnapshot(5, sink);
    ASSERT_EQ(sink.Bytes, image);

    TStreamingKv restored;
    restored.LoadSnapshot(image, 5);
    ASSERT_EQ(restored.Leases().at(2).Ttl, 30);
    ASSERT_EQ(restored.Leases().at(100).Keys, (std::set<std::string, std::less<>>{"b"}));
    restored.EnableRetainedSnapshotSources();
    auto source = restored.OpenSnapshotSource(5);
    std::string frozen(source->Size(), '\0');
    ASSERT_EQ(source->Read(0, std::span<char>(frozen.data(), frozen.size())), frozen.size());
    ASSERT_EQ(frozen, image);
    // The lease table is rebuilt from the records: revoking deletes the key.
    Write(restored, Revoke(100), 6);
    ASSERT_EQ(Keys(restored), (std::set<std::string>{"a", "plain"}));

    // A record on a lease the table lacks, or a lease in an MRKV0002 image, is refused.
    auto orphan = image;
    orphan.replace(orphan.size() - 16, 8, std::string("\x65\0\0\0\0\0\0\0", 8));  // Lease 100 -> 101.
    EXPECT_THROW(TKv().LoadSnapshot(orphan, 5), std::runtime_error);
    auto noTable = image.substr(0, image.size() - 8 - 2 * 16);
    noTable.replace(0, 8, "MRKV0002");
    EXPECT_THROW(TKv().LoadSnapshot(noTable, 5), std::runtime_error);
}

namespace {

struct TEndpoint : INode {
    std::function<void(TMessageHolder<TMessage>)> Deliver;
    explicit TEndpoint(std::function<void(TMessageHolder<TMessage>)> f) : Deliver(std::move(f)) {}
    void Send(TMessageHolder<TMessage> m) override { Deliver(std::move(m)); }
    void Drain() override {}
};

// Three replicas in virtual time, each with its own lease clock that runs at
// the cluster's rate from its own offset.
struct TLeaseCluster {
    ITimeSource::Time Now{};
    std::vector<std::shared_ptr<TRaft>> Nodes;
    std::vector<std::shared_ptr<TKv>> Kvs;
    std::vector<std::shared_ptr<TClock>> Clocks;
    std::vector<ITimeSource::Time::duration> Offsets;
    std::vector<std::unique_ptr<TRequestProcessor>> Processors;
    std::deque<TMessageHolder<TMessage>> Packets;
    std::set<uint32_t> Isolated;

    TLeaseCluster() {
        for (uint32_t id = 1; id <= 3; ++id) {
            TNodeDict peers;
            for (uint32_t dst = 1; dst <= 3; ++dst) {
                if (dst != id) peers[dst] = std::make_shared<TEndpoint>([this](auto m) { Packets.push_back(std::move(m)); });
            }
            Nodes.push_back(std::make_shared<TRaft>(std::make_shared<TState>(), id, peers));
            Kvs.push_back(std::make_shared<TKv>());
            Clocks.push_back(std::make_shared<TClock>());
            Offsets.push_back({});
            Kvs.back()->SetLeaseClock(Clocks.back(), Extension);
            Processors.push_back(std::make_unique<TRequestProcessor>(Nodes.back(), Kvs.back(), TNodeDict{}));
        }
    }
    void Advance(ITimeSource::Time::duration by) {
        Now += by;
        for (size_t i = 0; i < Clocks.size(); ++i) Clocks[i]->Current = Now + Offsets[i];
    }
    void Settle() {
        for (auto& processor : Processors) {
            processor->CheckStateChange();
            processor->ProcessCommitted();
        }
    }
    void Drain() {
        for (size_t budget = 100000; !Packets.empty(); --budget) {
            ASSERT_TRUE(budget > 0);
            auto m = Packets.front();
            Packets.pop_front();
            auto ex = m.Cast<TMessageEx>();
            if (Isolated.count(ex->Src) || Isolated.count(ex->Dst)) continue;
            Nodes.at(ex->Dst - 1)->Process(Now, m);
        }
        Settle();
    }
    // Heartbeat rounds from every node that believes it leads.
    void Run(ITimeSource::Time::duration total, ITimeSource::Time::duration step = 500ms) {
        for (auto spent = ITimeSource::Time::duration::zero(); spent < total; spent += step) {
            Advance(step);
            for (auto& node : Nodes) node->ProcessTimeout(Now);
            Drain();
        }
    }
    void Elect(uint32_t id) {
        Drain();
        Advance(30s);
        for (int i = 0; i < 3; ++i) { Nodes.at(id - 1)->ProcessTimeout(Now); Drain(); }
        ASSERT_EQ(Nodes.at(id - 1)->CurrentStateName(), EState::LEADER);
        Run(2s);  // The term's first entry commits and the node is told it leads.
        ASSERT_TRUE(Kvs.at(id - 1)->IsLeading());
    }
    uint64_t Propose(uint32_t id, const TMessageHolder<TCommandRequest>& command) {
        Kvs.at(id - 1)->Validate(command);
        return Nodes.at(id - 1)->Append(Kvs.at(id - 1)->Prepare(command));
    }
    // What the kv server's expiry loop does on each node.
    void ProposeExpired() {
        for (uint32_t id = 1; id <= Nodes.size(); ++id) {
            for (const auto lease : Kvs[id - 1]->TakeExpiredLeases()) Propose(id, Revoke(lease));
        }
    }
    bool HasLease(uint32_t id, int64_t lease) { return Kvs.at(id - 1)->Leases().contains(lease); }
};

}

TEST(KvLeases, a_new_leader_extends_every_lease_and_then_expires_it_through_the_log) {
    TLeaseCluster cluster;
    cluster.Elect(1);
    cluster.Propose(1, MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = 5, .Ttl = 10}));
    cluster.Propose(1, Put("lock", 5));
    cluster.Run(3s);  // Followers learn the commit with the next heartbeat.
    for (uint32_t id = 1; id <= 3; ++id) ASSERT_TRUE(cluster.HasLease(id, 5));

    // The leader fails 3 s after the grant; node 2 takes over about 30 s later.
    cluster.Isolated.insert(1);
    cluster.Elect(2);
    ASSERT_FALSE(cluster.Kvs[0]->IsLeading());  // Its own leadership expired meanwhile.
    // Node 2 gives the lease 10 s plus the extension from when it took over,
    // during the last 2 s of Elect: 12 s more is not enough, 15 s is.
    for (int i = 0; i < 24; ++i) {
        cluster.Run(500ms);
        cluster.ProposeExpired();
    }
    ASSERT_TRUE(cluster.HasLease(2, 5));
    cluster.Run(3s);
    cluster.ProposeExpired();
    cluster.Run(3s);
    ASSERT_FALSE(cluster.HasLease(2, 5));
    ASSERT_FALSE(cluster.HasLease(3, 5));
    ASSERT_TRUE(cluster.Kvs[2]->Range({.Key = "lock"}).Kvs.empty());
    // The old leader, once back, learns the revoke from the log.
    cluster.Isolated.clear();
    cluster.Run(3s);
    ASSERT_FALSE(cluster.HasLease(1, 5));
}

TEST(KvLeases, a_partitioned_leaders_expiry_never_commits) {
    TLeaseCluster cluster;
    cluster.Elect(1);
    cluster.Propose(1, MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = 5, .Ttl = 3}));
    cluster.Run(3s);
    ASSERT_TRUE(cluster.HasLease(3, 5));
    // Cut off, node 1 still leads for a while, sees the lease expire and
    // proposes its revoke, which no quorum hears.
    cluster.Isolated.insert(1);
    bool proposed = false;
    for (int i = 0; i < 12 && cluster.Kvs[0]->IsLeading(); ++i) {
        cluster.Run(500ms);
        if (!cluster.Kvs[0]->TakeExpiredLeases().empty()) {
            cluster.Propose(1, Revoke(5));
            proposed = true;
        }
    }
    ASSERT_TRUE(proposed);
    // Node 2 leads the majority and keeps the lease alive.
    cluster.Elect(2);
    for (int i = 0; i < 10; ++i) {
        cluster.Run(1s);
        ASSERT_EQ(DecodeLeaseResult(Reply(cluster.Kvs[1]->Read(
            MakeLeaseRequest({.Kind = EKind::LeaseKeepAlive, .Id = 5}), 0))).Ttl, 3);
        cluster.ProposeExpired();
    }
    // Healed: node 1's revoke is replaced by node 2's log, and the lease lives.
    cluster.Isolated.clear();
    cluster.Run(3s);
    for (uint32_t id = 1; id <= 3; ++id) ASSERT_TRUE(cluster.HasLease(id, 5)) << id;
}

TEST(KvLeases, clock_offsets_never_expire_a_lease_early_after_a_leader_change) {
    TLeaseCluster cluster;
    cluster.Elect(1);
    cluster.Propose(1, MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = 5, .Ttl = 10}));
    cluster.Run(3s);
    // Node 2's clock is an hour ahead and node 3's an hour behind: they do
    // not lead, so they expire nothing.
    cluster.Offsets[1] = 1h;
    cluster.Offsets[2] = -1h;
    cluster.Advance(0s);
    cluster.ProposeExpired();
    cluster.Run(1s);
    ASSERT_TRUE(cluster.HasLease(1, 5));
    // When node 2 takes over, its deadlines start from its own clock, so the
    // offset does not shorten the lease.
    cluster.Isolated.insert(1);
    cluster.Elect(2);
    cluster.Run(10s);  // At most 12 s of its 15.
    cluster.ProposeExpired();
    cluster.Run(500ms);
    ASSERT_TRUE(cluster.HasLease(2, 5));
    // A jump on the leader's own clock is time passing for it.
    cluster.Offsets[1] += 1h;
    cluster.Advance(0s);
    cluster.ProposeExpired();
    cluster.Run(3s);
    ASSERT_FALSE(cluster.HasLease(2, 5));
    ASSERT_FALSE(cluster.HasLease(3, 5));
}
