#include <miniraft/raft.h>
#include <miniraft/idempotency.h>
#include <deque>
#include <functional>
#include <set>
#include <cstring>
#include <gtest/gtest.h>
#include "failure_format.h"

namespace {
struct TEndpoint : INode {
    std::function<void(TMessageHolder<TMessage>)> Deliver;
    explicit TEndpoint(std::function<void(TMessageHolder<TMessage>)> f) : Deliver(std::move(f)) {}
    void Send(TMessageHolder<TMessage> m) override { Deliver(std::move(m)); }
    void Drain() override {}
};

struct TManualTimeSource : ITimeSource {
    Time Current{};
    Time Now() override { return Current; }
};

// Virtual time and a manually scheduled network: no sockets, sleeps or wall clock.
struct TCluster {
    ITimeSource::Time Now{};
    TRaft::TLogLimits Limits;
    std::vector<std::shared_ptr<TRaft>> Nodes;
    std::deque<TMessageHolder<TMessage>> Packets;
    std::set<uint32_t> Isolated;
    std::set<std::pair<uint32_t, uint32_t>> Blocked; // One-way links (src, dst) that lose every packet.
    std::set<uint32_t> HoldTo; // Packets to these nodes wait in Held until released.
    std::deque<TMessageHolder<TMessage>> Held;
    explicit TCluster(uint32_t count, TRaft::TLogLimits limits = {},
            std::function<std::shared_ptr<IState>()> makeState = [] { return std::make_shared<TState>(); })
        : Limits(std::move(limits)) {
        for (uint32_t id = 1; id <= count; ++id) {
            TNodeDict peers;
            for (uint32_t dst = 1; dst <= count; ++dst) {
                if (dst != id) peers[dst] = std::make_shared<TEndpoint>([this](auto m) {
                    Packets.push_back(std::move(m));
                });
            }
            Nodes.push_back(std::make_shared<TRaft>(makeState(), id, peers,
                std::vector<uint32_t>{}, Limits));
        }
    }
    void Restart(uint32_t id) {
        auto state = Nodes.at(id - 1)->GetState();
        TNodeDict peers;
        for (uint32_t dst = 1; dst <= Nodes.size(); ++dst) {
            if (dst != id) peers[dst] = std::make_shared<TEndpoint>([this](auto m) {
                Packets.push_back(std::move(m));
            });
        }
        // Retain stable term/vote/log; discard all Raft volatile state.
        Nodes.at(id - 1) = std::make_shared<TRaft>(state, id, peers,
            std::vector<uint32_t>{}, Limits);
    }
    void Drain(bool reverse = false, bool duplicate = false) {
        size_t budget = 10000;
        while (!Packets.empty()) {
            ASSERT_TRUE(budget-- > 0);
            auto m = reverse ? Packets.back() : Packets.front();
            if (reverse) Packets.pop_back(); else Packets.pop_front();
            auto ex = m.Cast<TMessageEx>();
            if (Isolated.count(ex->Src) || Isolated.count(ex->Dst)) continue;
            if (Blocked.count({ex->Src, ex->Dst})) continue;
            if (HoldTo.count(ex->Dst)) { Held.push_back(m); continue; }
            Nodes.at(ex->Dst - 1)->Process(Now, m);
            if (duplicate) Nodes.at(ex->Dst - 1)->Process(Now, m);
        }
    }
    void Elect(uint32_t id) {
        Drain(); // Deliver prior leader activity before measuring the timeout interval.
        Now += std::chrono::seconds(30);
        auto& node = Nodes.at(id - 1);
        node->ProcessTimeout(Now);
        Drain();
        node->ProcessTimeout(Now);
        Drain();
        node->ProcessTimeout(Now);
        Drain();
        ASSERT_EQ(node->CurrentStateName(), EState::LEADER);
    }
    void Replicate(uint32_t id, bool reverse = false, bool duplicate = false) {
        for (int round = 0; round < 12; ++round) {
            Now += std::chrono::milliseconds(500);
            Nodes.at(id - 1)->ProcessTimeout(Now);
            Drain(reverse, duplicate);
        }
    }
    void AssertCommittedPrefix() {
        for (auto& a : Nodes) for (auto& b : Nodes) {
            auto end = std::min(a->GetVolatileState()->CommitIndex, b->GetVolatileState()->CommitIndex);
            for (uint64_t i = 1; i <= end; ++i) {
                auto x = a->GetState()->Get(i), y = b->GetState()->Get(i);
                ASSERT_EQ(x->Len, y->Len);
                ASSERT_EQ(0, std::memcmp(x.Mes, y.Mes, x->Len));
            }
        }
    }
    void AssertSafety() {
        for (size_t i = 0; i < Nodes.size(); ++i) {
            if (Nodes[i]->CurrentStateName() != EState::LEADER) continue;
            for (size_t j = i + 1; j < Nodes.size(); ++j) {
                if (Nodes[j]->CurrentStateName() != EState::LEADER) continue;
                ASSERT_FALSE(Nodes[i]->GetState()->CurrentTerm == Nodes[j]->GetState()->CurrentTerm);
            }
        }
        AssertCommittedPrefix();
    }
    TMessageHolder<TMessage> Take(uint32_t src, uint32_t dst) {
        for (auto it = Packets.begin(); it != Packets.end(); ++it) {
            auto ex = it->Cast<TMessageEx>();
            if (ex->Src == src && ex->Dst == dst) {
                auto message = *it;
                Packets.erase(it);
                return message;
            }
        }
        ADD_FAILURE() << FormatFailure("Expected a queued packet from %u to %u", src, dst);
        return {};
    }
    TMessageHolder<TMessage> DeliverOne(uint32_t src, uint32_t dst) {
        for (auto it = Packets.begin(); it != Packets.end(); ++it) {
            auto ex = it->Cast<TMessageEx>();
            if (ex->Src == src && ex->Dst == dst) {
                auto message = *it;
                Packets.erase(it);
                Nodes.at(dst - 1)->Process(Now, message);
                return message;
            }
        }
        ADD_FAILURE() << FormatFailure("Expected a queued packet from %u to %u", src, dst);
        return {};
    }
    void RoundTrip(uint32_t leader, uint32_t peer, bool duplicate = false) {
        DeliverOne(leader, peer);
        auto response = DeliverOne(peer, leader);
        if (duplicate) Nodes.at(leader - 1)->Process(Now, response);
    }
};

struct TReadClient {
    struct TReply { uint32_t Cookie; uint32_t Error; };
    std::vector<TReply> Replies;
    std::shared_ptr<TDummyRsm> Rsm = std::make_shared<TDummyRsm>();
    TRequestProcessor Processor;
    std::shared_ptr<TEndpoint> Endpoint;
    explicit TReadClient(std::shared_ptr<TRaft> raft)
        : Processor(raft, Rsm, {})
        , Endpoint(std::make_shared<TEndpoint>([this](auto message) {
            auto response = message.template Cast<TCommandResponse>();
            Replies.push_back({response->Cookie, response->ErrorCode});
        })) {}
    void Read(uint32_t cookie, uint32_t flags = TCommandRequest::EConsistent) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        int64_t index = 0;
        memcpy(command->Data, &index, sizeof(index));
        command->Cookie = cookie;
        command->Flags = flags;
        Processor.OnCommandRequest(command, Endpoint);
    }
    void Poll() { Processor.ProcessCommitted(); Processor.ProcessWaiting(); }
};

struct TEchoRsm : IRsm {
    std::vector<std::string> Applied;
    std::weak_ptr<char[]> LastReply;
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t index) override {
        return NewHoldedMessage(TCommandResponse{.Index = index});
    }
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> command) override {
        const auto size = command->Len - sizeof(TCommandRequest);
        auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + size);
        memcpy(entry->Data, command->Data, size);
        return entry;
    }
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t index) override {
        const auto size = entry->Len - sizeof(TLogEntry);
        Applied.emplace_back(entry->Data, size);
        LastAppliedIndex = index;
        auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + size);
        reply->Index = index;
        memcpy(reply->Data, entry->Data, size);
        LastReply = reply.RawData;
        return reply;
    }
};
struct TDeadlineAdvancingRsm : TEchoRsm {
    std::shared_ptr<TManualTimeSource> Clock;
    bool AdvanceValidate = false;
    bool AdvancePrepare = false;
    bool AdvanceRead = false;
    explicit TDeadlineAdvancingRsm(std::shared_ptr<TManualTimeSource> clock) : Clock(std::move(clock)) {}
    void Validate(TMessageHolder<TCommandRequest>) const override {
        if (AdvanceValidate) Clock->Current += std::chrono::milliseconds(10);
    }
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> command) override {
        if (AdvancePrepare) Clock->Current += std::chrono::milliseconds(10);
        return TEchoRsm::Prepare(std::move(command));
    }
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest> command, uint64_t index) override {
        if (AdvanceRead) Clock->Current += std::chrono::milliseconds(10);
        return TEchoRsm::Read(std::move(command), index);
    }
};
struct TCountingValidateRsm : TEchoRsm {
    mutable uint32_t Validated = 0;
    void Validate(TMessageHolder<TCommandRequest>) const override { ++Validated; }
};
struct TWriteClient {
    struct TReply { uint32_t Cookie, Error; std::string Data; };
    std::vector<TReply> Replies;
    std::shared_ptr<TEchoRsm> Rsm = std::make_shared<TEchoRsm>();
    TRequestProcessor Processor;
    std::shared_ptr<TEndpoint> Endpoint;
    explicit TWriteClient(std::shared_ptr<TRaft> raft)
        : Processor(raft, Rsm, {})
        , Endpoint(std::make_shared<TEndpoint>([this](auto message) {
            auto response = message.template Cast<TCommandResponse>();
            Replies.push_back({response->Cookie, response->ErrorCode,
                std::string(response->Data, response->Len - sizeof(TCommandResponse))});
        })) {}
    void Write(uint32_t cookie, const std::string& value) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + value.size());
        command->Cookie = cookie;
        command->Flags = TCommandRequest::EWrite;
        memcpy(command->Data, value.data(), value.size());
        Processor.OnCommandRequest(command, Endpoint);
    }
    void Read(uint32_t cookie, uint32_t flags = 0) {
        auto command = NewHoldedMessage<TCommandRequest>();
        command->Cookie = cookie;
        command->Flags = flags;
        Processor.OnCommandRequest(command, Endpoint);
    }
    void Poll() { Processor.ProcessCommitted(); Processor.ProcessWaiting(); }
};
TMessageHolder<TLogEntry> LogValue(const std::string& value) {
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + value.size());
    memcpy(entry->Data, value.data(), value.size());
    return entry;
}

TEST(Correctness, nonleader_proposal_rejection_preserves_store_and_input) {
    for (int phase = 0; phase < 3; ++phase) {
        TCluster cluster(3);
        auto raft = cluster.Nodes[0];
        if (phase == 1) {
            raft->ProcessTimeout(cluster.Now);
            ASSERT_EQ(raft->CurrentStateName(), EState::CANDIDATE);
        } else if (phase == 2) {
            cluster.Elect(1); cluster.Replicate(1);
            auto vote = NewHoldedMessage(
                TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm + 1},
                TRequestVoteRequest{.LastLogIndex = raft->GetLastIndex(),
                    .LastLogTerm = raft->GetState()->LastLogTerm, .CandidateId = 2});
            raft->Process(cluster.Now, vote);
            ASSERT_EQ(raft->CurrentStateName(), EState::FOLLOWER);
        }
        const auto before = static_cast<TStateFields>(*raft->GetState());
        auto entry = LogValue("must not be proposed"); entry->Term = 77;
        bool rejected = false;
        try { raft->Append(entry); } catch (const std::logic_error&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(static_cast<TStateFields>(*raft->GetState()) == before);
        ASSERT_EQ(entry->Term, 77);
    }
}
TEST(Correctness, mutating_proposal_after_append_cannot_change_committed_command) {
    TCluster cluster(3); cluster.Elect(1); cluster.Replicate(1);
    TWriteClient leader(cluster.Nodes[0]), follower(cluster.Nodes[1]), other(cluster.Nodes[2]);
    auto entry = LogValue("valid");
    auto index = cluster.Nodes[0]->Append(entry);
    memcpy(entry->Data, "rogue", 5);
    cluster.Replicate(1, true, true);
    leader.Poll(); follower.Poll(); other.Poll();
    for (auto* client : {&leader, &follower, &other}) {
        ASSERT_EQ(client->Rsm->Applied.size(), 1);
        ASSERT_STREQ(client->Rsm->Applied[0].c_str(), "valid");
    }
    ASSERT_TRUE(cluster.Nodes[0]->GetVolatileState()->CommitIndex >= index);
    cluster.AssertCommittedPrefix();
}

TEST(Correctness, follower_proposal_cannot_diverge_same_term_committed_command) {
    TCluster cluster(3); cluster.Elect(1); cluster.Replicate(1);
    TWriteClient leader(cluster.Nodes[0]), follower(cluster.Nodes[1]), other(cluster.Nodes[2]);
    bool rejected = false;
    try { cluster.Nodes[1]->Append(LogValue("rogue")); }
    catch (const std::logic_error&) { rejected = true; }
    leader.Write(77, "valid"); // Same index/term as the unauthorized follower entry on old code.
    cluster.Replicate(1, true, true);
    leader.Poll(); follower.Poll(); other.Poll();
    for (auto* client : {&leader, &follower, &other}) {
        ASSERT_EQ(client->Rsm->Applied.size(), 1);
        ASSERT_STREQ(client->Rsm->Applied[0].c_str(), "valid");
    }
    cluster.AssertCommittedPrefix();
    ASSERT_TRUE(rejected);
    ASSERT_EQ(leader.Replies.size(), 1);
    ASSERT_EQ(leader.Replies[0].Error, 0);
}

TEST(Correctness, forwarded_write_and_strong_read_complete_through_real_raft) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    std::deque<TMessageHolder<TCommandRequest>> requests;
    std::deque<TMessageHolder<TCommandResponse>> responses;
    auto peer = std::make_shared<TEndpoint>([&](auto message) {
        requests.push_back(message.template Cast<TCommandRequest>());
    });
    auto returnPath = std::make_shared<TEndpoint>([&](auto message) {
        responses.push_back(message.template Cast<TCommandResponse>());
    });
    auto leaderRsm = std::make_shared<TEchoRsm>();
    auto originRsm = std::make_shared<TEchoRsm>();
    TRequestProcessor leader(cluster.Nodes[0], leaderRsm, {});
    TRequestProcessor origin(cluster.Nodes[1], originRsm, TNodeDict{{1, peer}});
    std::vector<uint32_t> cookies;
    auto client = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        ASSERT_EQ(response->ErrorCode, 0);
        cookies.push_back(response->Cookie);
    });
    for (uint32_t cookie : {42, 77}) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
        command->Cookie = cookie;
        command->Flags = cookie == 42 ? TCommandRequest::EWrite : TCommandRequest::EConsistent;
        memcpy(command->Data, "value", 5);
        origin.OnCommandRequest(command, client);
        ASSERT_EQ(requests.size(), 1);
        leader.OnCommandRequest(requests.front(), returnPath);
        requests.pop_front();
        cluster.Replicate(1, true, true);
        leader.ProcessCommitted();
        leader.ProcessWaiting();
        ASSERT_EQ(responses.size(), 1);
        origin.OnCommandResponse(responses.front(), peer);
        origin.OnCommandResponse(responses.front(), peer);
        responses.pop_front();
        ASSERT_EQ(cookies.back(), cookie);
    }
    ASSERT_EQ(cookies.size(), 2);
    ASSERT_EQ(leaderRsm->Applied.size(), 1);
    ASSERT_STREQ(leaderRsm->Applied[0].c_str(), "value");
    ASSERT_TRUE(originRsm->Applied.empty());
}

TEST(Correctness, replaced_write_never_receives_another_commands_reply) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->Append(LogValue("uncommitted-padding"));
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "lost-command"); // index 3, old term
    cluster.Isolated = {1};
    cluster.Elect(2); // new-term no-op at index 2
    cluster.Nodes[1]->Append(LogValue("replacement-command")); // index 3, new term
    cluster.Replicate(2);
    cluster.Isolated.clear();
    cluster.Replicate(2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 11);
    ASSERT_EQ(client.Replies[0].Error, 1);
    ASSERT_TRUE(client.Replies[0].Data.empty());
    ASSERT_EQ(client.Rsm->Applied.size(), 1);
    ASSERT_STREQ(client.Rsm->Applied[0].c_str(), "replacement-command");
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
}

TEST(Correctness, stepdown_rejects_write_without_waiting_for_application) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "pending");
    cluster.Elect(2);
    client.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}

TEST(Correctness, pending_write_admission_is_bounded_and_released_on_completion_or_disconnect) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);

    auto rsm = std::make_shared<TCountingValidateRsm>();
    std::vector<std::pair<uint32_t, uint32_t>> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        replies.emplace_back(response->Cookie, response->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], rsm, {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 1,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
        });
    auto write = [&](uint32_t cookie, std::string_view data) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + data.size());
        command->Cookie = cookie;
        command->Flags = TCommandRequest::EWrite;
        memcpy(command->Data, data.data(), data.size());
        processor.OnCommandRequest(command, endpoint);
    };

    const auto before = cluster.Nodes[0]->GetLastIndex();
    write(11, "first");
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before + 1);
    ASSERT_EQ(rsm->Validated, 1);
    write(12, "rejected");
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before + 1);
    ASSERT_EQ(rsm->Validated, 1);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0].first, 12);
    ASSERT_EQ(replies[0].second, TCommandResponse::Overloaded);

    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
    ASSERT_EQ(replies[1].first, 11);
    ASSERT_EQ(replies[1].second, TCommandResponse::Success);
    write(13, "after completion");
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before + 2);

    processor.CleanUp(endpoint);
    write(14, "after disconnect cleanup");
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before + 3);
}

TEST(Correctness, pending_write_deadline_releases_admission_but_does_not_cancel_log_entry) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto clock = std::make_shared<TManualTimeSource>();
    auto rsm = std::make_shared<TEchoRsm>();
    std::vector<std::pair<uint32_t, uint32_t>> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        replies.emplace_back(response->Cookie, response->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], rsm, {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 1,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
            .RequestTimeout = std::chrono::milliseconds(10),
        }, clock);
    auto write = [&](uint32_t cookie, std::string_view data) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + data.size());
        command->Cookie = cookie;
        command->Flags = TCommandRequest::EWrite;
        memcpy(command->Data, data.data(), data.size());
        processor.OnCommandRequest(command, endpoint);
    };

    const auto before = cluster.Nodes[0]->GetLastIndex();
    write(41, "outcome unknown after timeout");
    const auto timedOutIndex = cluster.Nodes[0]->GetLastIndex();
    ASSERT_EQ(timedOutIndex, before + 1);
    write(42, "budget still occupied");
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0].first, 42);
    ASSERT_EQ(replies[0].second, TCommandResponse::Overloaded);

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
    ASSERT_EQ(replies[1].first, 41);
    ASSERT_EQ(replies[1].second, TCommandResponse::TimedOut);
    write(43, "admission released");
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), timedOutIndex + 1);

    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_TRUE(rsm->Applied == (std::vector<std::string>{
        "outcome unknown after timeout", "admission released"}));
    ASSERT_EQ(replies.size(), 3);
    ASSERT_EQ(replies[2].first, 43);
    ASSERT_EQ(replies[2].second, TCommandResponse::Success);
}

TEST(Correctness, write_deadline_releases_already_cached_application_reply) {
    TCluster cluster(1);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto clock = std::make_shared<TManualTimeSource>();
    auto rsm = std::make_shared<TEchoRsm>();
    std::vector<uint32_t> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        replies.push_back(message.template Cast<TCommandResponse>()->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], rsm, {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 2,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
            .RequestTimeout = std::chrono::milliseconds(10),
        }, clock);
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    command->Cookie = 44;
    command->Flags = TCommandRequest::EWrite;
    memcpy(command->Data, "reply", 5);
    processor.OnCommandRequest(command, endpoint);

    cluster.Replicate(1);
    processor.ProcessCommitted(); // Cache the reply but do not complete the waiter.
    ASSERT_FALSE(rsm->LastReply.expired());
    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0], TCommandResponse::TimedOut);
    ASSERT_TRUE(rsm->LastReply.expired());
}

TEST(Correctness, deadlines_expire_local_reads_and_leader_waiters) {
    TCluster cluster(3);
    auto clock = std::make_shared<TManualTimeSource>();
    std::vector<std::pair<uint32_t, uint32_t>> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        replies.emplace_back(response->Cookie, response->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], std::make_shared<TDummyRsm>(), {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 4,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
            .RequestTimeout = std::chrono::milliseconds(10),
        }, clock);
    auto read = [&](uint32_t cookie, uint32_t flags) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        command->Cookie = cookie;
        command->Flags = flags;
        const int64_t index = 0;
        memcpy(command->Data, &index, sizeof(index));
        processor.OnCommandRequest(command, endpoint);
    };
    read(51, TCommandRequest::EStale);      // Local committed-prefix queue.
    read(52, TCommandRequest::EConsistent); // Waiting for leader discovery.
    ASSERT_TRUE(replies.empty());

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
    ASSERT_EQ(replies[0].first, 51);
    ASSERT_EQ(replies[0].second, TCommandResponse::TimedOut);
    ASSERT_EQ(replies[1].first, 52);
    ASSERT_EQ(replies[1].second, TCommandResponse::TimedOut);

    cluster.Elect(1);
    processor.CheckStateChange();
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
}

TEST(Correctness, deadline_expires_strong_read_waiting_for_quorum) {
    TCluster cluster(3);
    cluster.Elect(1);
    auto clock = std::make_shared<TManualTimeSource>();
    std::vector<uint32_t> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        replies.push_back(message.template Cast<TCommandResponse>()->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], std::make_shared<TDummyRsm>(), {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 2,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
            .RequestTimeout = std::chrono::milliseconds(10),
        }, clock);
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
    command->Cookie = 61;
    command->Flags = TCommandRequest::EConsistent;
    const int64_t index = 0;
    memcpy(command->Data, &index, sizeof(index));
    processor.OnCommandRequest(command, endpoint);
    ASSERT_TRUE(replies.empty());

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0], TCommandResponse::TimedOut);
    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 1);
}

TEST(Correctness, deadlines_cover_slow_validation_preparation_and_read_callbacks) {
    TCluster cluster(1);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto clock = std::make_shared<TManualTimeSource>();
    auto rsm = std::make_shared<TDeadlineAdvancingRsm>(clock);
    std::vector<std::pair<uint32_t, uint32_t>> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        replies.emplace_back(response->Cookie, response->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], rsm, {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 4,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = 1024,
            .RequestTimeout = std::chrono::milliseconds(10),
        }, clock);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    const auto before = cluster.Nodes[0]->GetLastIndex();
    auto write = [&](uint32_t cookie) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 1);
        command->Cookie = cookie;
        command->Flags = TCommandRequest::EWrite;
        command->Data[0] = 'x';
        processor.OnCommandRequest(command, endpoint);
    };

    rsm->AdvanceValidate = true;
    write(71);
    rsm->AdvanceValidate = false;
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0].first, 71);
    ASSERT_EQ(replies[0].second, TCommandResponse::TimedOut);

    rsm->AdvancePrepare = true;
    write(72);
    rsm->AdvancePrepare = false;
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), before);
    ASSERT_EQ(replies.size(), 2);
    ASSERT_EQ(replies[1].first, 72);
    ASSERT_EQ(replies[1].second, TCommandResponse::TimedOut);

    rsm->AdvanceRead = true;
    auto read = NewHoldedMessage<TCommandRequest>();
    read->Cookie = 73;
    read->Flags = TCommandRequest::EStale;
    processor.OnCommandRequest(read, endpoint);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 3);
    ASSERT_EQ(replies[2].first, 73);
    ASSERT_EQ(replies[2].second, TCommandResponse::TimedOut);
}

TEST(Correctness, leader_expires_after_losing_fresh_voter_quorum) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Replicate(1);
    cluster.Replicate(1);
    cluster.Replicate(1); // Fresh quorum responses keep leadership alive beyond one expiry window.
    auto& leader = cluster.Nodes[0];
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::seconds(3);
    leader->ProcessTimeout(cluster.Now);
    cluster.Drain(); // Establish a known fresh quorum response at this timestamp.
    cluster.Isolated.insert(1);
    cluster.Now += TTimeout::LeadershipExpiration - std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(leader->CurrentStateName(), EState::FOLLOWER);
    ASSERT_EQ(leader->GetLeaderId(), 0);
}

// The leader's link to node 3 loses everything while node 3 itself is fine,
// as a connection a port proxy keeps open after its far end closed. Node 3
// answers nothing, so SilentVoters names it once the silence lasts, and only
// it; one answer after the link heals clears it. TRaftServer then redials it
// (SetPeerSilenceTimeout).
TEST(Correctness, silent_voters_names_a_voter_the_leader_cannot_reach) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = cluster.Nodes[0];
    constexpr auto silence = TTimeout::Election * 4; // kv's default ratio
    ASSERT_TRUE(leader->SilentVoters(cluster.Now, silence).empty());
    // Not a leader: nothing to report, however short the silence.
    ASSERT_TRUE(cluster.Nodes[1]->SilentVoters(cluster.Now, std::chrono::milliseconds(0)).empty());

    cluster.Blocked = {{1, 3}};
    // Silence counts from node 3's last answer, which may predate the cut.
    const auto lastAnswer = leader->GetVolatileState()->QuorumResponseTime.at(3);
    auto tick = [&] {
        cluster.Now += std::chrono::milliseconds(100);
        leader->ProcessTimeout(cluster.Now);
        cluster.Drain();
    };
    while (cluster.Now + std::chrono::milliseconds(100) < lastAnswer + silence) tick();
    ASSERT_TRUE(leader->SilentVoters(cluster.Now, silence).empty());
    while (cluster.Now < lastAnswer + silence) tick();
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
    ASSERT_EQ(leader->SilentVoters(cluster.Now, silence), std::vector<uint32_t>{3});

    cluster.Blocked.clear();
    for (int i = 0; i < 300 && !leader->SilentVoters(cluster.Now, silence).empty(); ++i) tick();
    ASSERT_TRUE(leader->SilentVoters(cluster.Now, silence).empty());
}

// The reverse: node 3's link to the leader loses everything, so node 3
// receives entries but the leader never hears it acknowledge them and keeps
// resending from below what node 3 acknowledged. Node 3 names the leader
// once that lasts, and the leader still names node 3 as silent. One answer
// after the link heals clears both.
TEST(Correctness, follower_names_a_leader_that_keeps_missing_its_answers) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = cluster.Nodes[0];
    auto& follower = cluster.Nodes[2];
    constexpr auto silence = TTimeout::Election * 4;
    ASSERT_FALSE(follower->LeaderMissingAnswers(cluster.Now, std::chrono::milliseconds(0)));
    ASSERT_FALSE(leader->LeaderMissingAnswers(cluster.Now, std::chrono::milliseconds(0)));

    cluster.Blocked = {{3, 1}};
    leader->Append(LogValue("unanswered"));
    auto tick = [&] {
        cluster.Now += std::chrono::milliseconds(100);
        leader->ProcessTimeout(cluster.Now);
        follower->ProcessTimeout(cluster.Now);
        cluster.Drain();
    };
    // Node 3 has the entry, but the leader resends from below it.
    std::optional<ITimeSource::Time> behind;
    for (int i = 0; i < 1000 && !follower->LeaderMissingAnswers(cluster.Now, silence); ++i) {
        tick();
        if (!behind && follower->GetVolatileState()->AnswerWatch.BehindSince != ITimeSource::Max)
            behind = follower->GetVolatileState()->AnswerWatch.BehindSince;
    }
    ASSERT_TRUE(behind);
    ASSERT_EQ(follower->LeaderMissingAnswers(cluster.Now, silence), std::optional<uint32_t>{1});
    ASSERT_GE(cluster.Now - *behind, silence);
    ASSERT_LT(cluster.Now - *behind, silence + std::chrono::milliseconds(200));
    ASSERT_EQ(follower->CurrentStateName(), EState::FOLLOWER);
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
    ASSERT_EQ(leader->SilentVoters(cluster.Now, silence), std::vector<uint32_t>{3});

    cluster.Blocked.clear();
    for (int i = 0; i < 300 && (follower->LeaderMissingAnswers(cluster.Now, silence) ||
            !leader->SilentVoters(cluster.Now, silence).empty()); ++i) tick();
    ASSERT_FALSE(follower->LeaderMissingAnswers(cluster.Now, silence));
    ASSERT_TRUE(leader->SilentVoters(cluster.Now, silence).empty());
}

TEST(Correctness, leader_expiration_uses_configured_timeout) {
    constexpr auto timeout = std::chrono::seconds(4);
    TCluster cluster(3, TRaft::TLogLimits{.LeadershipExpiration = timeout});
    cluster.Elect(1);
    cluster.Replicate(1);

    auto& leader = cluster.Nodes[0];
    cluster.Now += std::chrono::seconds(2);
    leader->ProcessTimeout(cluster.Now);
    cluster.Drain(); // Anchor expiry to a fresh quorum response at a known time.
    cluster.Isolated.insert(1);

    cluster.Now += timeout - std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(leader->CurrentStateName(), EState::FOLLOWER);
    ASSERT_EQ(leader->GetLeaderId(), 0);
}

// Asymmetric partition: the leader still reaches node 2, so node 2 refuses
// node 3's pre-votes, but no reply reaches the leader. The leader must yield
// once LeadershipExpiration passes without quorum contact, and node 2 or 3
// must then win an election and commit in its term. The bound is the
// expiration, one election timeout for node 2's leader contact to lapse, and
// one more for the election itself.
TEST(Correctness, leader_that_hears_no_majority_yields_under_asymmetric_partition) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    const auto oldTerm = cluster.Nodes[0]->GetState()->CurrentTerm;

    cluster.Blocked = {{2, 1}, {1, 3}};
    const auto start = cluster.Now;
    const auto deadline = start + TTimeout::LeadershipExpiration + 2 * 2 * TTimeout::Election;
    std::optional<ITimeSource::Time> yielded;
    uint32_t newLeader = 0;
    while (cluster.Now < deadline && !newLeader) {
        cluster.Now += std::chrono::milliseconds(50);
        for (auto& node : cluster.Nodes) {
            node->ProcessTimeout(cluster.Now);
            cluster.Drain();
        }
        if (!yielded && cluster.Nodes[0]->CurrentStateName() != EState::LEADER) yielded = cluster.Now;
        for (uint32_t id = 2; id <= 3; ++id) {
            if (cluster.Nodes[id - 1]->CurrentStateName() == EState::LEADER) newLeader = id;
        }
        cluster.AssertSafety();
    }
    ASSERT_TRUE(yielded.has_value()) << "the leader never yielded";
    // Expiry is anchored to the last quorum response, at most one heartbeat before the partition.
    ASSERT_TRUE(*yielded <= start + TTimeout::LeadershipExpiration + std::chrono::milliseconds(50));
    ASSERT_NE(newLeader, 0u) << "no other node was elected before the deadline";

    auto& leader = cluster.Nodes[newLeader - 1];
    ASSERT_GT(leader->GetState()->CurrentTerm, oldTerm);
    const auto index = leader->Append(LogValue("after-partition"));
    for (int round = 0; round < 40 && leader->GetVolatileState()->CommitIndex < index; ++round) {
        cluster.Now += std::chrono::milliseconds(50);
        for (auto& node : cluster.Nodes) {
            node->ProcessTimeout(cluster.Now);
            cluster.Drain();
        }
    }
    ASSERT_GE(leader->GetVolatileState()->CommitIndex, index);
    cluster.AssertSafety();
}

// Replies to a healthy leader stall (a slow fsync, a paused process, a
// congested link) and then arrive together. Heartbeats still reach the
// followers, so nobody campaigns; only expiration could end the leadership.
// A stall shorter than LeadershipExpiration, counted from the last quorum
// response, must leave the leader and every term unchanged. The control, a
// stall past the expiration, shows the scenario does reach expiry.
TEST(Correctness, leader_survives_reply_stall_shorter_than_expiration) {
    struct TOutcome { bool Yielded; ITimeSource::Time::duration YieldedAfter; bool TermsChanged; };
    auto stall = [](std::chrono::milliseconds length) -> TOutcome {
        TCluster cluster(3);
        cluster.Elect(1);
        cluster.Replicate(1);
        auto& leader = cluster.Nodes[0];
        const auto step = std::chrono::milliseconds(50);
        auto tick = [&] {
            cluster.Now += step;
            for (auto& node : cluster.Nodes) {
                node->ProcessTimeout(cluster.Now);
                cluster.Drain();
            }
        };
        // Start the stall right after a fresh quorum response, so the
        // expiration counts from the stall's start.
        auto fresh = [&] {
            for (const auto& [id, at] : leader->GetVolatileState()->QuorumResponseTime)
                if (at == cluster.Now) return true;
            return false;
        };
        for (int i = 0; i < 200 && !fresh(); ++i) tick();
        EXPECT_TRUE(fresh());
        std::vector<uint64_t> terms;
        for (auto& node : cluster.Nodes) terms.push_back(node->GetState()->CurrentTerm);

        const auto start = cluster.Now;
        TOutcome outcome{false, {}, false};
        cluster.HoldTo = {1};
        while (cluster.Now < start + length) {
            tick();
            if (!outcome.Yielded && leader->CurrentStateName() != EState::LEADER) {
                outcome.Yielded = true;
                outcome.YieldedAfter = cluster.Now - start;
            }
        }
        cluster.HoldTo.clear();
        for (auto& m : cluster.Held) cluster.Packets.push_back(std::move(m));
        cluster.Held.clear();
        for (int i = 0; i < 100; ++i) {
            tick(); // Five more seconds with every reply delivered.
            if (!outcome.Yielded && leader->CurrentStateName() != EState::LEADER) {
                outcome.Yielded = true;
                outcome.YieldedAfter = cluster.Now - start;
            }
        }
        for (size_t i = 0; i < cluster.Nodes.size(); ++i)
            outcome.TermsChanged |= cluster.Nodes[i]->GetState()->CurrentTerm != terms[i];
        cluster.AssertSafety();
        return outcome;
    };

    static_assert(TTimeout::LeadershipExpiration > std::chrono::seconds(8));
    const auto shortStall = stall(std::chrono::seconds(8));
    ASSERT_FALSE(shortStall.Yielded) << "the leader yielded during an 8 s reply stall";
    ASSERT_FALSE(shortStall.TermsChanged);

    const auto longStall = stall(TTimeout::LeadershipExpiration + std::chrono::milliseconds(500));
    ASSERT_TRUE(longStall.Yielded) << "a stall past the expiration did not end the leadership";
    ASSERT_TRUE(longStall.YieldedAfter == TTimeout::LeadershipExpiration);
}

TRaft::TLogLimits FastTiming() {
    TRaft::TLogLimits limits;
    limits.ElectionTimeout = std::chrono::milliseconds(100);
    limits.HeartbeatInterval = std::chrono::milliseconds(20);
    limits.RpcTimeout = std::chrono::milliseconds(50);
    limits.LeadershipExpiration = std::chrono::milliseconds(400);
    return limits;
}

TEST(Correctness, election_timeout_is_configurable) {
    using std::chrono::milliseconds;
    TCluster cluster(3, FastTiming());
    cluster.Elect(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now);
    cluster.Drain(); // The followers' last contact is at cluster.Now.
    ASSERT_EQ(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    auto& follower = cluster.Nodes[1];
    const auto contact = cluster.Now;

    // The randomized election timeout lies within [ElectionTimeout, twice it].
    follower->ProcessTimeout(contact + milliseconds(99));
    ASSERT_EQ(follower->CurrentStateName(), EState::FOLLOWER);
    follower->ProcessTimeout(contact + milliseconds(201));
    ASSERT_EQ(follower->CurrentStateName(), EState::CANDIDATE);
}

TEST(Correctness, heartbeat_interval_is_configurable) {
    using std::chrono::milliseconds;
    TCluster cluster(3, FastTiming());
    cluster.Elect(1);
    auto& leader = cluster.Nodes[0];
    // Replicate the new leader's no-op so that only heartbeats remain.
    for (int round = 0; round < 3; ++round) {
        leader->ProcessTimeout(cluster.Now);
        cluster.Drain();
        cluster.Now += milliseconds(20);
    }
    leader->ProcessTimeout(cluster.Now); // Anchor the next heartbeat.
    cluster.Drain();
    cluster.Now += milliseconds(20);
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(cluster.Packets.size(), 2);
    cluster.Drain();
    leader->ProcessTimeout(cluster.Now + milliseconds(19));
    ASSERT_TRUE(cluster.Packets.empty());
    leader->ProcessTimeout(cluster.Now + milliseconds(20));
    ASSERT_EQ(cluster.Packets.size(), 2);
}

TEST(Correctness, rpc_timeout_is_configurable) {
    using std::chrono::milliseconds;
    TCluster cluster(3, FastTiming());
    auto& candidate = cluster.Nodes[0];
    cluster.Now += std::chrono::seconds(30);
    candidate->ProcessTimeout(cluster.Now);
    ASSERT_EQ(cluster.Packets.size(), 2); // Pre-vote requests.
    cluster.Packets.clear();                     // Both are lost.
    candidate->ProcessTimeout(cluster.Now + milliseconds(49));
    ASSERT_TRUE(cluster.Packets.empty());
    candidate->ProcessTimeout(cluster.Now + milliseconds(50));
    ASSERT_EQ(cluster.Packets.size(), 2);
}

TEST(Correctness, invalid_timing_is_rejected) {
    using std::chrono::milliseconds;
    const auto rejected = [](auto change) {
        TRaft::TLogLimits limits;
        change(limits);
        try {
            TRaft raft(std::make_shared<TState>(), 1, TNodeDict{}, {}, limits);
        } catch (const std::invalid_argument&) {
            return true;
        }
        return false;
    };
    ASSERT_FALSE(rejected([](auto&) {}));
    for (const auto bad : {milliseconds(0), milliseconds(-1), milliseconds(std::chrono::hours(25))}) {
        ASSERT_TRUE(rejected([&](auto& l) { l.ElectionTimeout = bad; }));
        ASSERT_TRUE(rejected([&](auto& l) { l.HeartbeatInterval = bad; }));
        ASSERT_TRUE(rejected([&](auto& l) { l.RpcTimeout = bad; }));
        ASSERT_TRUE(rejected([&](auto& l) { l.LeadershipTransferRetry = bad; }));
        ASSERT_TRUE(rejected([&](auto& l) { l.SnapshotTransferIdle = bad; }));
        ASSERT_TRUE(rejected([&](auto& l) { l.ConfigurationBarrierRefresh = bad; }));
    }
    // A follower must not time out between two heartbeats.
    ASSERT_TRUE(rejected([](auto& l) { l.HeartbeatInterval = l.ElectionTimeout; }));
    // Transfers are retried by the heartbeat, so they must outlive one.
    ASSERT_TRUE(rejected([](auto& l) { l.SnapshotTransferIdle = l.HeartbeatInterval; }));
    ASSERT_TRUE(rejected([](auto& l) { l.LeadershipExpiration = l.HeartbeatInterval; }));
}

// In-memory stand-in for a backend with deferred sync. Everything except
// AppendDeferred() is durable at once; Crash() drops what was only staged.
struct TStagedState : TState {
    uint64_t Durable = 0;
    int Flushes = 0;
    bool SupportsDeferredSync() const override { return true; }
    void Append(TMessageHolder<TLogEntry> entry) override {
        TState::Append(std::move(entry));
        Durable = LastLogIndex;
    }
    void AppendDeferred(TMessageHolder<TLogEntry> entry) override { TState::Append(std::move(entry)); }
    void ReplaceSuffixAndAppendBatch(uint64_t first,
            const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commit) override {
        TState::ReplaceSuffixAndAppendBatch(first, entries, commit);
        Durable = LastLogIndex;
    }
    uint64_t DurableIndex() const override { return std::min(Durable, LastLogIndex); }
    void Flush() override { ++Flushes; Durable = LastLogIndex; }
    void Commit() override { Durable = LastLogIndex; }
    void Crash() {
        Log.resize(DurableIndex() - SnapshotIndex);
        LastLogIndex = SnapshotIndex + Log.size();
        LastLogTerm = Log.empty() ? SnapshotTerm : Log.back()->Term;
    }
};

TCluster GroupCommitCluster(uint32_t count) {
    TRaft::TLogLimits limits;
    limits.GroupCommit = true;
    return TCluster(count, limits, [] { return std::make_shared<TStagedState>(); });
}

std::shared_ptr<TStagedState> Staged(TCluster& cluster, uint32_t id) {
    return std::static_pointer_cast<TStagedState>(cluster.Nodes.at(id - 1)->GetState());
}

TMessageHolder<TLogEntry> ClientEntry() { return NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 4); }

void ElectWithCommittedNoop(TCluster& cluster) {
    cluster.Elect(1);
    cluster.Replicate(1);
}

TEST(Correctness, leader_copy_counts_toward_quorum_only_when_durable) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    cluster.Isolated.insert(3); // One follower and the leader form a quorum.
    const auto index = leader->Append(ClientEntry());
    ASSERT_EQ(Staged(cluster, 1)->DurableIndex(), index - 1);
    cluster.Replicate(1);
    ASSERT_EQ(Staged(cluster, 2)->DurableIndex(), index);
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, index - 1);
    ASSERT_TRUE(leader->HasStagedEntries());

    leader->FlushLog();
    ASSERT_FALSE(leader->HasStagedEntries());
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, index);
}

TEST(Correctness, durable_follower_majority_commits_staged_leader_entry) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    const auto index = leader->Append(ClientEntry());
    cluster.Replicate(1);
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, index);
    // Publishing the commit boundary also made the leader's copy durable.
    ASSERT_FALSE(leader->HasStagedEntries());
}

TEST(Correctness, sole_voter_commits_group_on_flush) {
    auto cluster = GroupCommitCluster(1);
    cluster.Elect(1);
    auto& leader = cluster.Nodes[0];
    const auto committed = leader->GetVolatileState()->CommitIndex;
    leader->Append(ClientEntry());
    const auto last = leader->Append(ClientEntry());
    leader->ProcessTimeout(cluster.Now);
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, committed);
    leader->FlushLog();
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, last);
    ASSERT_EQ(leader->GetState()->CommitIndex, last);
    ASSERT_EQ(Staged(cluster, 1)->Flushes, 1);
}

TEST(Correctness, direct_raft_users_stay_durable_on_append) {
    TCluster cluster(3, {}, [] { return std::make_shared<TStagedState>(); });
    ElectWithCommittedNoop(cluster);
    cluster.Nodes[0]->Append(ClientEntry());
    ASSERT_FALSE(cluster.Nodes[0]->HasStagedEntries());
}

TEST(Correctness, follower_flushes_staged_entries_before_acknowledging) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    const auto index = leader->Append(ClientEntry());
    auto state = Staged(cluster, 2);
    state->AppendDeferred(leader->GetState()->Get(index)); // Already held, not yet durable.
    ASSERT_EQ(state->DurableIndex(), index - 1);
    cluster.Now += std::chrono::seconds(5);
    leader->ProcessTimeout(cluster.Now);
    auto request = cluster.DeliverOne(1, 2);
    ASSERT_TRUE(bool(request));
    ASSERT_EQ(state->DurableIndex(), index);
}

TEST(Correctness, crashed_leader_loses_only_uncommitted_staged_entries) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    const auto committed = cluster.Nodes[0]->Append(ClientEntry());
    cluster.Replicate(1);
    cluster.Isolated.insert(1);
    cluster.Nodes[0]->Append(ClientEntry()); // Staged and never sent.
    Staged(cluster, 1)->Crash();
    cluster.Restart(1);
    cluster.Isolated.clear();
    ASSERT_EQ(cluster.Nodes[0]->GetState()->LastLogIndex, committed);
    cluster.Elect(2);
    cluster.Replicate(2);
    ASSERT_TRUE(cluster.Nodes[0]->GetVolatileState()->CommitIndex > committed);
    cluster.AssertSafety();
}

TEST(Correctness, leader_initial_expiration_uses_configured_timeout) {
    for (const auto timeout : {std::chrono::seconds(4), std::chrono::seconds(25)}) {
        TCluster cluster(3, TRaft::TLogLimits{.LeadershipExpiration = timeout});
        auto& leader = cluster.Nodes[0];
        cluster.Now += std::chrono::seconds(30);
        leader->ProcessTimeout(cluster.Now);
        cluster.Drain(); // Pre-votes.
        leader->ProcessTimeout(cluster.Now);
        cluster.Drain(); // Election votes.
        cluster.Isolated.insert(1);
        leader->ProcessTimeout(cluster.Now);
        cluster.Drain(); // Drop replication traffic from the new leader.

        ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
        ASSERT_TRUE(leader->GetVolatileState()->QuorumResponseTime.empty());
        const auto electedTerm = leader->GetState()->CurrentTerm;

        cluster.Now += timeout - std::chrono::milliseconds(1);
        leader->ProcessTimeout(cluster.Now);
        ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);

        cluster.Now += std::chrono::milliseconds(1);
        leader->ProcessTimeout(cluster.Now);
        ASSERT_EQ(leader->CurrentStateName(), EState::FOLLOWER);
        ASSERT_EQ(leader->GetLeaderId(), 0);
        ASSERT_EQ(leader->GetState()->CurrentTerm, electedTerm);
    }
}

TEST(Correctness, leadership_expiration_deadline_saturates_at_the_clock_maximum) {
    // The longest expiration the options accept is the clock's whole range
    // in milliseconds, which leaves under a millisecond of headroom: every
    // deadline after the first millisecond would overflow the time point.
    const auto longest = std::chrono::duration_cast<std::chrono::milliseconds>(
        ITimeSource::Time::duration::max());
    TCluster cluster(3, TRaft::TLogLimits{.LeadershipExpiration = longest});
    auto& leader = cluster.Nodes[0];
    cluster.Elect(1); // Elected 30 s after the epoch.
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
    ASSERT_TRUE(leader->GetVolatileState()->LeadershipExpiryDue == ITimeSource::Max);

    cluster.Replicate(1); // Followers' acknowledgements move the deadline.
    ASSERT_FALSE(leader->GetVolatileState()->QuorumResponseTime.empty());
    ASSERT_TRUE(leader->GetVolatileState()->LeadershipExpiryDue == ITimeSource::Max);

    // Cut off from every follower, it keeps leading far past any election.
    cluster.Isolated.insert(1);
    cluster.Now += std::chrono::hours(24 * 365);
    leader->ProcessTimeout(cluster.Now);
    cluster.Drain();
    ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
    ASSERT_TRUE(leader->GetVolatileState()->LeadershipExpiryDue == ITimeSource::Max);
}

TEST(Correctness, invalid_leadership_expiration_is_rejected) {
    for (auto timeout : {std::chrono::milliseconds::zero(), std::chrono::milliseconds(-1),
                         TTimeout::Election / 2}) {
        auto limits = TRaft::TLogLimits{};
        limits.LeadershipExpiration = timeout;
        bool rejected = false;
        try {
            TRaft raft(std::make_shared<TState>(), 1, TNodeDict{}, std::vector<uint32_t>{}, limits);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        ASSERT_TRUE(rejected);
    }
}

TEST(Correctness, uncommitted_log_budget_survives_disconnect_and_releases_after_commit) {
    TCluster cluster(3, TRaft::TLogLimits{
        .MaxUncommittedBytes = 1024, .MaxUncommittedEntries = 2});
    cluster.Elect(1);
    auto raft = cluster.Nodes[0];
    auto state = raft->GetState();

    TWriteClient client(raft);
    client.Write(31, "survives disconnect");
    const auto acceptedIndex = raft->GetLastIndex();
    client.Processor.CleanUp(client.Endpoint);
    client.Write(32, "over capacity");
    ASSERT_EQ(raft->GetLastIndex(), acceptedIndex);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 32);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Overloaded);

    cluster.Replicate(1);
    ASSERT_TRUE(state->CommitIndex >= acceptedIndex);
    client.Write(33, "capacity released");
    ASSERT_EQ(raft->GetLastIndex(), acceptedIndex + 1);
}

TEST(Correctness, raising_log_capacity_resumes_current_term_commit) {
    constexpr uint64_t EntryBytes = sizeof(TLogEntry);
    const TRaft::TLogLimits limits{
        .MaxUncommittedBytes = 2 * EntryBytes,
        .MaxUncommittedEntries = 2,
    };
    std::array<std::shared_ptr<TState>, 3> states;
    std::array<std::shared_ptr<TRaft>, 3> nodes;
    std::deque<TMessageHolder<TMessage>> packets;
    ITimeSource::Time now{};
    for (uint32_t id = 1; id <= nodes.size(); ++id) {
        states[id - 1] = std::make_shared<TState>();
        for (int i = 0; i < 2; ++i) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = 1;
            states[id - 1]->Append(std::move(entry));
        }
        TNodeDict peers;
        for (uint32_t destination = 1; destination <= nodes.size(); ++destination) {
            if (destination == id) continue;
            peers[destination] = std::make_shared<TEndpoint>([&](auto message) {
                packets.push_back(std::move(message));
            });
        }
        nodes[id - 1] = std::make_shared<TRaft>(states[id - 1], id, peers,
            std::vector<uint32_t>{}, limits);
    }
    auto drain = [&] {
        size_t budget = 10000;
        while (!packets.empty()) {
            ASSERT_TRUE(budget-- > 0);
            auto message = std::move(packets.front());
            packets.pop_front();
            auto rpc = message.Cast<TMessageEx>();
            nodes.at(rpc->Dst - 1)->Process(now, std::move(message));
        }
    };

    now += std::chrono::seconds(30);
    for (int attempt = 0; attempt < 3; ++attempt) {
        nodes[0]->ProcessTimeout(now);
        drain();
    }
    ASSERT_TRUE(nodes[0]->CurrentStateName() == EState::LEADER);
    ASSERT_EQ(states[0]->LastLogIndex, 2); // The reserved no-op did not fit.
    ASSERT_EQ(states[0]->LastLogTerm, 1);

    bool insufficientRaiseRejected = false;
    try { nodes[0]->RaiseUncommittedLogLimits(2 * EntryBytes, 2); }
    catch (const TRaftLogCapacityExceeded&) { insufficientRaiseRejected = true; }
    ASSERT_TRUE(insufficientRaiseRejected);
    ASSERT_EQ(states[0]->LastLogIndex, 2);

    // Followers must also increase their receive bounds before the leader can
    // replicate the recovery entry.
    for (size_t i = 1; i < nodes.size(); ++i)
        nodes[i]->RaiseUncommittedLogLimits(3 * EntryBytes, 3);
    nodes[0]->RaiseUncommittedLogLimits(3 * EntryBytes, 3);
    ASSERT_EQ(states[0]->LastLogIndex, 3);
    ASSERT_EQ(states[0]->LastLogTerm, 2);

    for (int attempt = 0; attempt < 8 && states[0]->CommitIndex < 3; ++attempt) {
        now += std::chrono::seconds(1);
        nodes[0]->ProcessTimeout(now);
        drain();
    }
    ASSERT_EQ(states[0]->CommitIndex, 3);
    for (int attempt = 0; attempt < 4; ++attempt) {
        now += std::chrono::seconds(1);
        nodes[0]->ProcessTimeout(now);
        drain();
    }
    for (const auto& state : states) ASSERT_TRUE(state->CommitIndex >= 3);

    ASSERT_EQ(nodes[0]->Append(NewHoldedMessage<TLogEntry>()), 4);
}

TEST(Correctness, follower_rejects_append_batch_that_exceeds_uncommitted_log_budget) {
    TMessageHolder<TAppendEntriesResponse> response;
    auto peer = std::make_shared<TEndpoint>([&](auto message) {
        response = message.template Cast<TAppendEntriesResponse>();
    });
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, TNodeDict{{2, peer}}, std::vector<uint32_t>{},
        TRaft::TLogLimits{.MaxUncommittedBytes = 1024, .MaxUncommittedEntries = 1});

    auto first = NewHoldedMessage<TLogEntry>();
    auto second = NewHoldedMessage<TLogEntry>();
    first->Term = second->Term = 1;
    auto request = NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = 1, .Seqno = 1},
        TAppendEntriesRequest{
            .PrevLogIndex = 0, .PrevLogTerm = 0, .LeaderCommit = 0,
            .LeaderId = 2, .Nentries = 2,
        });
    request.InitPayload(2);
    request.Payload[0] = first;
    request.Payload[1] = second;
    raft.Process({}, request);

    ASSERT_EQ(state->LastLogIndex, 0);
    ASSERT_TRUE(response);
    ASSERT_FALSE(response->Success);
}

TEST(Correctness, follower_log_budget_counts_only_post_commit_suffix) {
    for (uint64_t advertisedCommit : {0, 1, 2, 3}) {
        TMessageHolder<TAppendEntriesResponse> response;
        auto peer = std::make_shared<TEndpoint>([&](auto message) {
            response = message.template Cast<TAppendEntriesResponse>();
        });
        auto state = std::make_shared<TState>();
        auto retained = NewHoldedMessage<TLogEntry>();
        retained->Term = 1;
        state->Append(retained);
        TRaft raft(state, 1, TNodeDict{{2, peer}}, {},
            TRaft::TLogLimits{.MaxUncommittedBytes = sizeof(TLogEntry), .MaxUncommittedEntries = 1});
        auto request = NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = 1, .Seqno = 1},
            TAppendEntriesRequest{
                .PrevLogIndex = 1, .PrevLogTerm = 1, .LeaderCommit = advertisedCommit,
                .LeaderId = 2, .Nentries = 2,
            });
        request.InitPayload(2);
        request.Payload[0] = retained;
        request.Payload[1] = retained;
        raft.Process({}, request);

        const bool fits = advertisedCommit >= 2;
        ASSERT_TRUE(response);
        ASSERT_EQ(response->Success, fits);
        // A capacity rejection still names the matching entry, so the leader
        // does not treat this follower's log as diverged.
        ASSERT_EQ(response->MatchIndex, fits ? 3 : 1);
        ASSERT_EQ(state->LastLogIndex, fits ? 3 : 1);
        ASSERT_EQ(state->CommitIndex, fits ? advertisedCommit : 0);
    }
}

TEST(Correctness, follower_log_budget_is_reclaimed_when_leader_replaces_uncommitted_suffix) {
    TMessageHolder<TAppendEntriesResponse> response;
    auto peer = std::make_shared<TEndpoint>([&](auto message) {
        response = message.template Cast<TAppendEntriesResponse>();
    });
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, TNodeDict{{2, peer}}, std::vector<uint32_t>{},
        TRaft::TLogLimits{.MaxUncommittedBytes = 1024, .MaxUncommittedEntries = 1});
    auto append = [&](uint64_t term, uint64_t seqno) {
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = term;
        auto request = NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = term, .Seqno = seqno},
            TAppendEntriesRequest{
                .PrevLogIndex = 0, .PrevLogTerm = 0, .LeaderCommit = 0,
                .LeaderId = 2, .Nentries = 1,
            });
        request.InitPayload(1);
        request.Payload[0] = entry;
        raft.Process({}, request);
        return response;
    };

    auto first = append(1, 1);
    ASSERT_TRUE(first && first->Success);
    ASSERT_EQ(state->LastLogTerm, 1);
    auto replacement = append(2, 2);
    ASSERT_TRUE(replacement && replacement->Success);
    ASSERT_EQ(state->LastLogIndex, 1);
    ASSERT_EQ(state->LastLogTerm, 2);
}

TEST(Correctness, pending_request_byte_admission_covers_leader_wait_queue) {
    TCluster cluster(3);
    std::vector<uint32_t> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        replies.push_back(message.template Cast<TCommandResponse>()->ErrorCode);
    });
    constexpr uint64_t requestBytes = sizeof(TCommandRequest) + sizeof(int64_t);
    TRequestProcessor processor(cluster.Nodes[0], std::make_shared<TDummyRsm>(), {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 10,
            .MaxPendingRequestBytes = requestBytes,
            .MaxPendingReplyBytes = 1024,
        });
    auto read = [&](uint32_t cookie) {
        auto command = NewHoldedMessage<TCommandRequest>(requestBytes);
        command->Cookie = cookie;
        command->Flags = TCommandRequest::EConsistent;
        const int64_t index = 0;
        memcpy(command->Data, &index, sizeof(index));
        processor.OnCommandRequest(command, endpoint);
    };

    read(21); // Waits for leader discovery and consumes the complete byte budget.
    read(22);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0], TCommandResponse::Overloaded);
    processor.CleanUp(endpoint);
    read(23);
    ASSERT_EQ(replies.size(), 1);
}

TEST(Correctness, cached_write_reply_budget_returns_unknown_outcome) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    std::vector<uint32_t> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        replies.push_back(message.template Cast<TCommandResponse>()->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], std::make_shared<TEchoRsm>(), {},
        TRequestProcessor::TAdmissionLimits{
            .MaxPendingRequests = 2,
            .MaxPendingRequestBytes = 1024,
            .MaxPendingReplyBytes = sizeof(TCommandResponse),
        });
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    command->Flags = TCommandRequest::EWrite;
    memcpy(command->Data, "reply", 5);
    processor.OnCommandRequest(command, endpoint);

    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0], TCommandResponse::Failed);
}

TEST(Correctness, committed_but_unanswered_write_has_unknown_outcome_on_stepdown) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "committed");
    cluster.Replicate(1);
    client.Processor.ProcessCommitted(); // application reply cached, not sent
    ASSERT_FALSE(client.Rsm->LastReply.expired());
    cluster.Elect(2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
    ASSERT_EQ(client.Rsm->Applied.size(), 1);
    ASSERT_STREQ(client.Rsm->Applied[0].c_str(), "committed");
    ASSERT_TRUE(client.Rsm->LastReply.expired());
    client.Poll();
    ASSERT_EQ(client.Rsm->Applied.size(), 1);
    ASSERT_EQ(client.Replies.size(), 1);
}

TEST(Correctness, old_write_is_rejected_after_unobserved_reelection) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "lost");
    cluster.Elect(2);
    cluster.Elect(1);
    cluster.Replicate(1);
    client.Write(22, "new");
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 11);
    ASSERT_EQ(client.Replies[0].Error, 1);
    cluster.Replicate(1);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 22);
    ASSERT_EQ(client.Replies[1].Error, 0);
    ASSERT_STREQ(client.Replies[1].Data.c_str(), "new");
}

TEST(Correctness, default_read_of_lost_tail_is_rejected_on_stepdown) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->Append(LogValue("lost-1"));
    cluster.Nodes[0]->Append(LogValue("lost-2"));
    TWriteClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.Elect(2);
    client.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}

TEST(Correctness, request_waiting_for_leader_runs_when_local_node_is_elected) {
    for (uint32_t count : {1, 3}) {
        TCluster cluster(count);
        TWriteClient client(cluster.Nodes[0]);
        client.Write(0, "waiting-for-election");
        cluster.Elect(1);
        client.Processor.CheckStateChange();
        ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), 2);
        cluster.Replicate(1);
        client.Poll();
        ASSERT_EQ(client.Replies.size(), 1);
        ASSERT_EQ(client.Replies[0].Error, 0);
        ASSERT_STREQ(client.Replies[0].Data.c_str(), "waiting-for-election");
    }
}

TEST(Correctness, write_replaced_by_noop_is_rejected_without_application_reply) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "lost");
    cluster.Elect(2);
    cluster.Replicate(2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 11);
    ASSERT_EQ(client.Replies[0].Error, 1);
    ASSERT_TRUE(client.Rsm->Applied.empty());
}

TEST(Correctness, stale_read_does_not_wait_for_uncommitted_tail) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->Append(LogValue("uncommitted"));
    TWriteClient client(cluster.Nodes[0]);
    client.Read(11, TCommandRequest::EStale);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 0);
    ASSERT_TRUE(client.Rsm->Applied.empty());
}

TEST(Correctness, disconnect_removes_local_write_and_read_waiters) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "still-may-commit");
    client.Read(22);
    client.Read(33, TCommandRequest::EConsistent);
    std::vector<uint32_t> otherReplies;
    auto other = std::make_shared<TEndpoint>([&](auto message) {
        auto reply = message.template Cast<TCommandResponse>();
        ASSERT_EQ(reply->ErrorCode, 0);
        otherReplies.push_back(reply->Cookie);
    });
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    command->Cookie = 44;
    command->Flags = TCommandRequest::EWrite;
    memcpy(command->Data, "other", 5);
    client.Processor.OnCommandRequest(command, other);
    std::weak_ptr<INode> endpoint = client.Endpoint;
    client.Processor.CleanUp(client.Endpoint);
    client.Endpoint.reset();
    ASSERT_TRUE(endpoint.expired());
    cluster.Replicate(1);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    ASSERT_EQ(client.Rsm->Applied.size(), 2);
    ASSERT_EQ(otherReplies.size(), 1);
    ASSERT_EQ(otherReplies[0], 44);
    ASSERT_TRUE(client.Rsm->LastReply.expired());
}

TEST(Correctness, disconnect_removes_requests_waiting_for_leader) {
    TCluster cluster(3);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(0, "disconnected-before-election");
    std::weak_ptr<INode> endpoint = client.Endpoint;
    client.Processor.CleanUp(client.Endpoint);
    client.Endpoint.reset();
    ASSERT_TRUE(endpoint.expired());
    cluster.Elect(1);
    client.Processor.CheckStateChange();
    ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), 1);
}

TEST(Correctness, disconnect_releases_cached_write_reply) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "committed");
    cluster.Replicate(1);
    client.Processor.ProcessCommitted();
    ASSERT_FALSE(client.Rsm->LastReply.expired());
    client.Processor.CleanUp(client.Endpoint);
    ASSERT_TRUE(client.Rsm->LastReply.expired());
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
}

TEST(Correctness, follower_application_does_not_retain_unused_replies) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient follower(cluster.Nodes[1]);
    cluster.Nodes[0]->Append(LogValue("background-command"));
    cluster.Replicate(1);
    follower.Processor.ProcessCommitted();
    ASSERT_EQ(follower.Rsm->Applied.size(), 1);
    ASSERT_TRUE(follower.Rsm->LastReply.expired());
}

TEST(Correctness, strong_reads_require_fresh_majority_in_all_cluster_sizes) {
    for (uint32_t count = 1; count <= 8; ++count) {
        TCluster cluster(count);
        cluster.Elect(1);
        cluster.Replicate(1);
        TReadClient client(cluster.Nodes[0]);
        client.Read(11);
        client.Poll();
        ASSERT_EQ(client.Replies.size(), count == 1 ? 1 : 0);
        for (uint32_t peer = 2; peer <= count; ++peer) {
            cluster.RoundTrip(1, peer, true);
            client.Poll();
            ASSERT_EQ(client.Replies.size(), peer >= count / 2 + 1 ? 1 : 0);
        }
        ASSERT_EQ(client.Replies[0].Cookie, 11);
        ASSERT_EQ(client.Replies[0].Error, 0);
    }
}

TEST(Correctness, stale_leader_with_one_follower_cannot_serve_strong_read) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    // The majority elects a new leader and commits a later entry while the
    // old leader remains connected to one old-term follower.
    cluster.Isolated = {1, 2};
    cluster.Elect(3);
    auto latest = cluster.Nodes[2]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(3);
    ASSERT_TRUE(cluster.Nodes[2]->GetVolatileState()->CommitIndex >= latest);
    cluster.Isolated.clear();
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    // A current-term leader's follower reveals the higher term. Pending reads
    // must fail, rather than serving the old leader's state.
    cluster.RoundTrip(1, 3);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}

TEST(Correctness, new_read_cannot_reuse_previous_read_quorum) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2);
    cluster.RoundTrip(1, 3);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    client.Read(22);
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    cluster.RoundTrip(1, 3);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 22);
}

TEST(Correctness, ready_read_is_cancelled_on_leadership_change) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2);
    cluster.Elect(2); // Lose leadership before the application processes reads.
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}

TEST(Correctness, consistent_flag_takes_precedence_over_stale) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11, TCommandRequest::EConsistent | TCommandRequest::EStale);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    cluster.RoundTrip(1, 2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 0);
}

TEST(Correctness, delayed_pre_read_replies_cannot_confirm_new_read) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now += TTimeout::Election);
    for (uint32_t peer = 2; peer <= 5; ++peer) cluster.DeliverOne(1, peer);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    for (uint32_t peer = 2; peer <= 5; ++peer) cluster.DeliverOne(peer, 1);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    cluster.RoundTrip(1, 3);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
}

TEST(Correctness, new_leader_waits_for_current_term_commit_and_application) {
    TCluster cluster(3);
    for (auto& node : cluster.Nodes) {
        node->GetState()->Append(NewHoldedMessage<TLogEntry>());
        const_cast<TVolatileState*>(node->GetVolatileState())->CommitIndex = 1;
    }
    cluster.Elect(1);
    // First RPCs probe the old prefix; the new-term no-op is not committed yet.
    ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 1);
    ASSERT_EQ(cluster.Nodes[0]->CommitSeqno(), 0);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    client.Poll();
    ASSERT_TRUE(client.Replies.empty());
    cluster.RoundTrip(1, 2);
    ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 2);
    // Fresh confirmation alone is insufficient until the local state machine
    // has applied the read's target prefix.
    client.Processor.ProcessWaiting();
    ASSERT_TRUE(client.Replies.empty());
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 0);
}

TEST(Correctness, old_term_read_is_rejected_after_reelection) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.Elect(2);
    cluster.Elect(1);
    cluster.Replicate(1);
    // No application poll observed the intermediate follower state. The term
    // tag must still reject the old operation before accepting another read.
    client.Read(22);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 11);
    ASSERT_EQ(client.Replies[0].Error, 1);
    cluster.RoundTrip(1, 2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 22);
    ASSERT_EQ(client.Replies[1].Error, 0);
}

TEST(Correctness, majority_all_cluster_sizes) {
    for (int count = 1; count <= 8; ++count) {
        TState state;
        state.Append(NewHoldedMessage<TLogEntry>());
        for (int copies = 1; copies <= count; ++copies) {
            TVolatileState v;
            std::vector<uint32_t> voters;
            for (int id = 1; id <= count; ++id) voters.push_back(id);
            for (int peer = 1; peer < copies; ++peer) v.MatchIndex[peer + 1] = 1;
            v.CommitAdvance(voters, 1, state);
            ASSERT_EQ(v.CommitIndex, copies >= count / 2 + 1 ? 1 : 0);
        }
    }
}

void CheckRequests(uint32_t flags, bool partial) {
    auto state = std::make_shared<TState>();
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    if (flags & TCommandRequest::EConsistent) raft->ProcessTimeout(ITimeSource::Time{});
    else raft->Become(EState::LEADER);
    auto rsm = std::make_shared<TDummyRsm>();
    TRequestProcessor processor(raft, rsm, {});
    std::vector<uint32_t> replies;
    auto client = std::make_shared<TEndpoint>([&](auto m) {
        replies.push_back(m.template Cast<TCommandResponse>()->Cookie);
    });
    for (uint32_t cookie : {11, 22}) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        int64_t readIndex = 0;
        memcpy(command->Data, &readIndex, sizeof(readIndex));
        command->Flags = flags;
        command->Cookie = cookie;
        processor.OnCommandRequest(command, client);
    }
    if (partial) {
        // Only the first write is committed; a later request must not block it.
        const_cast<TVolatileState*>(raft->GetVolatileState())->CommitIndex = 1;
        processor.ProcessCommitted();
        processor.ProcessWaiting();
        ASSERT_EQ(replies.size(), 1);
        ASSERT_EQ(replies[0], 11);
    }
    raft->ProcessTimeout(ITimeSource::Time{});
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
    ASSERT_EQ(replies[0], 11);
    ASSERT_EQ(replies[1], 22);
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
}
TEST(Correctness, read_fifo) { CheckRequests(0, false); }
TEST(Correctness, strong_read_fifo) { CheckRequests(TCommandRequest::EConsistent, false); }
TEST(Correctness, write_fifo) { CheckRequests(TCommandRequest::EWrite, false); }
TEST(Correctness, partial_write_completion) { CheckRequests(TCommandRequest::EWrite, true); }

TEST(Correctness, loss_reorder_duplicate_and_recovery) {
    TCluster cluster(3);
    cluster.Elect(1);
    auto index = cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Nodes[0]->ProcessTimeout(cluster.Now += std::chrono::seconds(1));
    cluster.Packets.clear(); // Drop a complete replication round.
    ASSERT_TRUE(cluster.Nodes[0]->GetVolatileState()->CommitIndex < index);
    cluster.Replicate(1, true, true);
    for (auto& node : cluster.Nodes) ASSERT_EQ(node->GetVolatileState()->CommitIndex, index);
    cluster.AssertCommittedPrefix();
}

TEST(Correctness, partition_leader_replacement_and_heal) {
    TCluster cluster(3);
    cluster.Elect(1);
    auto committed = cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now += std::chrono::seconds(1));
    auto delayed = std::move(cluster.Packets);
    cluster.Packets.clear();
    cluster.Isolated.insert(1);
    auto lost = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1);
    lost->Data[0] = 'x'; // Distinguish the minority's uncommitted entry.
    auto minority = cluster.Nodes[0]->Append(lost);
    cluster.Replicate(1);
    ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, committed);
    cluster.Elect(2);
    auto replacement = cluster.Nodes[1]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(2);
    ASSERT_TRUE(cluster.Nodes[1]->GetVolatileState()->CommitIndex >= replacement);
    cluster.AssertCommittedPrefix();
    cluster.Isolated.clear();
    // Old-term traffic arrives after the new leader has committed its entry.
    cluster.Packets = std::move(delayed);
    cluster.Drain(true, true);
    cluster.Replicate(2, true, true);
    ASSERT_EQ(cluster.Nodes[0]->CurrentStateName(), EState::FOLLOWER);
    for (auto& node : cluster.Nodes) {
        ASSERT_EQ(node->GetVolatileState()->CommitIndex, replacement);
        ASSERT_EQ(node->GetState()->Get(minority)->Flags, TLogEntry::EStub);
    }
    cluster.AssertCommittedPrefix();
}

TEST(Correctness, stale_isolated_candidate_cannot_raise_live_voter_terms) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    const auto liveTerm = cluster.Nodes[0]->GetState()->CurrentTerm;
    const auto candidateState = cluster.Nodes[2]->GetState();
    candidateState->CurrentTerm = liveTerm + 100;
    candidateState->VotedFor = 3; // A term inflated during an earlier isolation.
    candidateState->Commit();
    const auto isolatedTerm = candidateState->CurrentTerm;

    // The leader is separated, while voter 2 still has recent heartbeat contact.
    // Candidate 3 can reach voter 2, but its high term is carried by pre-vote RPCs
    // and must not demote the healthy voter or disturb the surviving leader.
    cluster.Isolated = {1};
    cluster.Nodes[2]->ProcessTimeout(cluster.Now);
    cluster.Drain();
    ASSERT_EQ(candidateState->CurrentTerm, isolatedTerm);
    ASSERT_EQ(candidateState->VotedFor, 3);
    ASSERT_EQ(cluster.Nodes[1]->GetState()->CurrentTerm, liveTerm);
    ASSERT_TRUE(cluster.Nodes[1]->GetVolatileState()->ElectionDue > cluster.Now);
    ASSERT_EQ(cluster.Nodes[0]->GetState()->CurrentTerm, liveTerm);
    ASSERT_EQ(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
}

// A follower that restarts with an empty in-memory log while the leader lives
// still catches up (upstream 46874e2).
// Upstream issue #75: Seqno restarts with the leader, so an AppendEntries of
// its previous run, delivered late, can carry the Seqno of an RPC of its new
// run. The rejection of that old-term request must not match the new RPC.
TEST(Correctness, answer_to_an_older_term_does_not_match_a_new_rpc) {
    TCluster cluster(3);
    cluster.Elect(1);
    (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += std::chrono::milliseconds(500);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now);
    auto stale = cluster.Take(1, 2);   // an RPC of the old run, delayed
    ASSERT_TRUE(stale);
    cluster.Drain();
    cluster.Restart(1);
    cluster.Elect(1);
    (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += std::chrono::milliseconds(500);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now);
    auto probe = cluster.Take(1, 2);
    ASSERT_TRUE(probe);
    ASSERT_TRUE(probe.Cast<TMessageEx>()->Term > stale.Cast<TMessageEx>()->Term);
    stale.Cast<TMessageEx>()->Seqno = probe.Cast<TMessageEx>()->Seqno;   // the collision
    const auto* leader = cluster.Nodes[0]->GetVolatileState();
    cluster.Nodes[1]->Process(cluster.Now, stale);
    auto rejection = cluster.Take(2, 1);
    ASSERT_TRUE(rejection);
    ASSERT_EQ(rejection.Cast<TMessageEx>()->Seqno, 0u);
    cluster.Nodes[0]->Process(cluster.Now, rejection);
    cluster.Nodes[1]->Process(cluster.Now, probe);
    cluster.DeliverOne(2, 1);
    // The probe's answer counts: the old-term rejection did not take its place.
    const auto followerLast = cluster.Nodes[1]->GetState()->LastLogIndex;
    ASSERT_TRUE(followerLast > 0);
    ASSERT_EQ(leader->MatchIndex.at(2), followerLast);
    ASSERT_EQ(leader->NextIndex.at(2), followerLast + 1);
    ASSERT_EQ(leader->BackOff.at(2), 1);
}

// Upstream issue #76: node 3 fails r before it takes entry 1 and
// acknowledges s after it, and the answers arrive in the other order.
TEST(Correctness, reordered_failure_keeps_match_index) {
    TCluster cluster(3);
    for (uint32_t id : {1u, 2u}) {
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = 1;
        cluster.Nodes[id - 1]->GetState()->Append(entry);
    }
    cluster.Isolated = {3};
    cluster.Elect(1);
    cluster.Isolated.clear();
    auto& leader = cluster.Nodes[0];
    auto& follower = cluster.Nodes[2];
    // Probes a, s and r to node 3 on three heartbeats, held back.
    std::vector<TMessageHolder<TMessage>> probes;
    for (int i = 0; i < 40 && probes.size() < 3; ++i) {
        cluster.Now += std::chrono::milliseconds(500);
        leader->ProcessTimeout(cluster.Now);
        for (auto it = cluster.Packets.begin(); it != cluster.Packets.end();) {
            auto ex = it->Cast<TMessageEx>();
            if (ex->Src == 1 && ex->Dst == 3 && it->Maybe<TAppendEntriesRequest>()) {
                probes.push_back(*it); it = cluster.Packets.erase(it);
            } else ++it;
        }
        cluster.Drain();
    }
    ASSERT_EQ(probes.size(), 3u);
    follower->Process(cluster.Now, probes[0]);
    cluster.DeliverOne(3, 1); // fail(a)
    follower->Process(cluster.Now, probes[2]);
    auto failure = cluster.Take(3, 1); // fail(r) is delayed
    ASSERT_FALSE(failure.Cast<TAppendEntriesResponse>()->Success);
    cluster.Now += std::chrono::milliseconds(500);
    leader->ProcessTimeout(cluster.Now); // g: PrevLogIndex 0 with entry 1
    auto g = cluster.Take(1, 3);
    follower->Process(cluster.Now, g);
    cluster.Take(3, 1); // ack(g) is delayed too
    follower->Process(cluster.Now, probes[1]);
    ASSERT_TRUE(cluster.DeliverOne(3, 1).Cast<TAppendEntriesResponse>()->Success); // ack(s)
    const auto* progress = leader->GetVolatileState();
    const auto match = progress->MatchIndex.at(3);
    ASSERT_TRUE(match > 0);
    leader->Process(cluster.Now, failure);
    ASSERT_EQ(progress->MatchIndex.at(3), match);
    ASSERT_EQ(progress->NextIndex.at(3), match + 1);
    ASSERT_EQ(progress->BackOff.at(3), 1);
}

// A follower that refuses entries it cannot store, though its log matches,
// names the matching prefix; the leader keeps its progress rather than taking
// the refusal for a lost log.
TEST(Correctness, refused_entries_do_not_reset_follower_progress) {
    TCluster cluster(3);
    cluster.Elect(1);
    for (int i = 0; i < 3; ++i) (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    const auto last = leader.GetState()->LastLogIndex;
    const auto term = leader.GetState()->CurrentTerm;
    ASSERT_EQ(leader.GetVolatileState()->MatchIndex.at(3), last);

    auto application = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1);
    application->Term = term;
    application->Data[0] = 'x';
    TIdempotentOperationIdentity identity{.Epoch = 1, .SessionIdLow = 1, .Sequence = 1};
    identity.PayloadDigest = ComputeIdempotentPayloadDigest(std::string_view("x", 1));
    auto request = NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 3, .Term = term, .Seqno = 1000000},
        TAppendEntriesRequest{.PrevLogIndex = last, .PrevLogTerm = leader.GetState()->LogTerm(last),
            .LeaderCommit = 0, .LeaderId = 1, .Nentries = 1});
    request.InitPayload(1);
    request.Payload[0] = EncodeIdempotentLogEntry(identity, application);
    cluster.Packets.clear();
    cluster.Nodes[2]->Process(cluster.Now, request);
    ASSERT_EQ(cluster.Packets.size(), 1);
    auto reply = cluster.Packets.front().Cast<TAppendEntriesResponse>();
    cluster.Packets.clear();
    ASSERT_FALSE(reply->Success);
    ASSERT_EQ(reply->MatchIndex, last); // Not 0: the log matched.
    ASSERT_EQ(cluster.Nodes[2]->GetState()->LastLogIndex, last);

    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    progress.LastSentSeqno[3] = reply->Seqno;
    progress.PendingAppendRpcs[3].push_back({reply->Seqno, last, last + 1, 0});
    leader.Process(cluster.Now, reply);
    ASSERT_EQ(progress.MatchIndex.at(3), last);
    ASSERT_TRUE(progress.NextIndex.at(3) > last);
}
// A heartbeat or batch the transport refuses never reaches the peer, so the
// leader must not wait for its reply: no pending request and no LastSentSeqno.
TEST(Correctness, refused_append_entries_is_not_recorded_as_sent) {
    struct TGate : INode {
        std::deque<TMessageHolder<TMessage>>* Packets;
        bool Accept = false;
        unsigned Refused = 0;
        void Send(TMessageHolder<TMessage> message) override { Packets->push_back(std::move(message)); }
        bool TrySend(TMessageHolder<TMessage> message) override {
            if (!Accept) { ++Refused; return false; }
            Send(std::move(message));
            return true;
        }
        void Drain() override {}
    };
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    auto gate = std::make_shared<TGate>();
    gate->Packets = &cluster.Packets;
    leader.ReplacePeerTarget(2, gate);
    const auto lastSent = progress.LastSentSeqno[2];
    const auto pending = progress.PendingAppendRpcs[2].size();
    const auto otherLastSent = progress.LastSentSeqno[3];

    cluster.Now += leader.HeartbeatInterval() + std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now);
    ASSERT_TRUE(gate->Refused > 0);
    ASSERT_EQ(progress.LastSentSeqno[2], lastSent);
    ASSERT_EQ(progress.PendingAppendRpcs[2].size(), pending);
    ASSERT_TRUE(progress.LastSentSeqno[3] > otherLastSent); // The other peer's went out.
    cluster.Drain();

    // Accepted again: recorded, and the reply matches it.
    gate->Accept = true;
    const auto match = progress.MatchIndex[2];
    leader.Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += leader.HeartbeatInterval() + std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now);
    ASSERT_TRUE(progress.LastSentSeqno[2] > lastSent);
    ASSERT_FALSE(progress.PendingAppendRpcs[2].empty());
    cluster.Drain();
    ASSERT_TRUE(progress.MatchIndex[2] > match);
}
// Takes the AppendEntries requests from `src` to `dst`, oldest first.
std::vector<TMessageHolder<TAppendEntriesRequest>> TakeAppends(TCluster& cluster, uint32_t src, uint32_t dst) {
    std::vector<TMessageHolder<TAppendEntriesRequest>> taken;
    std::deque<TMessageHolder<TMessage>> rest;
    for (auto& packet : cluster.Packets) {
        const auto header = packet.Cast<TMessageEx>();
        if (header->Src == src && header->Dst == dst &&
                header->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST))
            taken.push_back(packet.Cast<TAppendEntriesRequest>());
        else
            rest.push_back(packet);
    }
    cluster.Packets = std::move(rest);
    return taken;
}
// Delivers a request to follower `id` and returns its reply.
TMessageHolder<TAppendEntriesResponse> ReplyFrom(TCluster& cluster, uint32_t id, TMessageHolder<TMessage> request) {
    auto before = cluster.Packets.size();
    cluster.Nodes[id - 1]->Process(cluster.Now, request);
    EXPECT_EQ(cluster.Packets.size(), before + 1);
    auto reply = cluster.Packets.back().Cast<TAppendEntriesResponse>();
    cluster.Packets.pop_back();
    return reply;
}
// After a success the peer is in the Replicate state: each tick with new
// entries sends another batch without waiting for the last one's reply, up
// to MaxInflightAppends, and every reply advances its progress.
TEST(Correctness, replicate_window_sends_batches_without_waiting) {
    TRaft::TLogLimits limits;
    limits.MaxInflightAppends = 3;
    TCluster cluster(3, limits);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    ASSERT_TRUE(progress.Replicating.contains(2));
    const auto start = leader.GetState()->LastLogIndex;
    ASSERT_EQ(progress.MatchIndex.at(2), start);

    for (int i = 0; i < 4; ++i) {
        (void)leader.Append(NewHoldedMessage<TLogEntry>());
        cluster.Now += limits.PipelineHold;
        leader.ProcessTimeout(cluster.Now);
    }
    auto batches = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(batches.size(), 3); // The window: the fourth entry waits.
    for (size_t i = 0; i < batches.size(); ++i) {
        ASSERT_EQ(batches[i]->PrevLogIndex, start + i);
        ASSERT_EQ(batches[i]->Nentries, 1);
    }
    ASSERT_EQ(progress.NextIndex.at(2), start + 4);
    ASSERT_EQ(progress.MatchIndex.at(2), start);

    // Each reply frees a slot; the waiting entry goes after the first.
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, batches[0]));
    ASSERT_EQ(progress.MatchIndex.at(2), start + 1);
    ASSERT_EQ(progress.NextIndex.at(2), start + 4); // Not rewound.
    leader.ProcessTimeout(cluster.Now);
    auto fourth = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(fourth.size(), 1);
    ASSERT_EQ(fourth[0]->PrevLogIndex, start + 3);
    for (size_t i = 1; i < batches.size(); ++i) leader.Process(cluster.Now, ReplyFrom(cluster, 2, batches[i]));
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, fourth[0]));
    ASSERT_EQ(progress.MatchIndex.at(2), start + 4);
    ASSERT_EQ(progress.NextIndex.at(2), start + 5);
    ASSERT_TRUE(progress.Replicating.contains(2));
}
// Staleness is by send order: a rejection of a request sent after the last
// backoff counts even when the request starts beyond NextIndex, as a snapshot
// boundary probe does (it starts at the snapshot, wherever NextIndex is).
TEST(Correctness, rejection_sent_after_a_backoff_is_not_stale) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    const auto term = leader.GetState()->CurrentTerm;
    progress.Replicating.erase(2);
    progress.MatchIndex[2] = 0;
    progress.NextIndex[2] = 2;
    progress.BackOff[2] = 4;
    progress.BackOffSeqno[2] = 100;
    progress.LastSentSeqno[2] = 101;
    auto& pending = progress.PendingAppendRpcs[2];
    pending.clear();
    pending.push_back({100, 5, 5, 0}); // Sent before the backoff: stale.
    pending.push_back({101, 5, 5, 0}); // Sent after it, from beyond NextIndex.
    auto reject = [&](uint64_t seqno) {
        leader.Process(cluster.Now, NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = term, .Seqno = seqno},
            TAppendEntriesResponse{.MatchIndex = 0, .Success = false}));
    };
    reject(100);
    ASSERT_EQ(progress.BackOff.at(2), 4);
    reject(101);
    ASSERT_EQ(progress.BackOff.at(2), 8);
    ASSERT_EQ(progress.BackOffSeqno.at(2), 101);
}
// With a batch in flight, a partial batch waits out PipelineHold, so writes
// arriving one at a time are sent together; a full batch goes at once, and an
// empty window never waits.
TEST(Correctness, partial_pipelined_batch_waits_out_the_hold) {
    TRaft::TLogLimits limits;
    limits.PipelineHold = std::chrono::milliseconds(10);
    TCluster cluster(3, limits);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    const auto start = leader.GetState()->LastLogIndex;

    (void)leader.Append(NewHoldedMessage<TLogEntry>());
    leader.ProcessTimeout(cluster.Now); // Empty window: sent at once.
    ASSERT_EQ(TakeAppends(cluster, 1, 2).size(), 1);
    for (int i = 0; i < 3; ++i) {
        (void)leader.Append(NewHoldedMessage<TLogEntry>());
        cluster.Now += std::chrono::milliseconds(3);
        leader.ProcessTimeout(cluster.Now);
        ASSERT_EQ(TakeAppends(cluster, 1, 2).size(), 0); // Held.
    }
    cluster.Now += std::chrono::milliseconds(1); // 10 ms after the first batch.
    leader.ProcessTimeout(cluster.Now);
    auto together = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(together.size(), 1);
    ASSERT_EQ(together[0]->PrevLogIndex, start + 1);
    ASSERT_EQ(together[0]->Nentries, 3);

    // A full batch is not held.
    progress.BatchSize[2] = 2;
    (void)leader.Append(NewHoldedMessage<TLogEntry>());
    (void)leader.Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now);
    auto full = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(full.size(), 1);
    ASSERT_EQ(full[0]->Nentries, 2);
}
// A batch lost in the middle of a window: the follower rejects every later
// request. The first rejection returns the peer to Probe and backs off once;
// the rest are stale and change nothing. The probe then recovers the gap.
TEST(Correctness, rejection_in_a_window_backs_off_once) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    const auto start = leader.GetState()->LastLogIndex;
    for (int i = 0; i < 3; ++i) {
        (void)leader.Append(NewHoldedMessage<TLogEntry>());
        cluster.Now += TRaft::TLogLimits{}.PipelineHold;
        leader.ProcessTimeout(cluster.Now);
    }
    cluster.Now += leader.HeartbeatInterval() + std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now); // A heartbeat after the window.
    auto requests = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(requests.size(), 4);
    ASSERT_EQ(requests[3]->Nentries, 0);
    ASSERT_EQ(requests[3]->PrevLogIndex, start + 3);

    // The second batch is lost.
    auto first = ReplyFrom(cluster, 2, requests[0]);
    auto third = ReplyFrom(cluster, 2, requests[2]);
    auto heartbeat = ReplyFrom(cluster, 2, requests[3]);
    ASSERT_TRUE(first->Success);
    ASSERT_FALSE(third->Success);
    ASSERT_FALSE(heartbeat->Success);
    leader.Process(cluster.Now, first);
    leader.Process(cluster.Now, third);
    ASSERT_FALSE(progress.Replicating.contains(2));
    const auto next = progress.NextIndex.at(2);
    const auto backOff = progress.BackOff.at(2);
    ASSERT_EQ(next, start + 2); // The lost batch's entry.
    leader.Process(cluster.Now, heartbeat);
    ASSERT_EQ(progress.NextIndex.at(2), next);
    ASSERT_EQ(progress.BackOff.at(2), backOff);

    leader.ProcessTimeout(cluster.Now);
    auto probe = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(probe.size(), 1);
    ASSERT_EQ(probe[0]->PrevLogIndex, start + 1);
    ASSERT_EQ(probe[0]->Nentries, 1); // A rejection restarts the batch size at 1.
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, probe[0]));
    ASSERT_EQ(progress.MatchIndex.at(2), start + 2);
    ASSERT_TRUE(progress.Replicating.contains(2));
    leader.ProcessTimeout(cluster.Now);
    auto rest = TakeAppends(cluster, 1, 2);
    ASSERT_EQ(rest.size(), 1);
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, rest[0]));
    ASSERT_EQ(progress.MatchIndex.at(2), start + 3);
}
// An application write that throws leaves its entry unapplied:
// ProcessCommitted reports it and applies it again on the next call, and the
// client is answered once it succeeds.
TEST(Correctness, failed_application_write_is_reported_and_retried) {
    struct TFlakyRsm : TDummyRsm {
        int Failures = 2;
        int Applied = 0;
        TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t index) override {
            if (Failures > 0) {
                --Failures;
                throw std::runtime_error("database is busy");
            }
            ++Applied;
            return TDummyRsm::Write(std::move(entry), index);
        }
    };
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto rsm = std::make_shared<TFlakyRsm>();
    std::vector<std::pair<uint32_t, uint32_t>> replies;
    auto endpoint = std::make_shared<TEndpoint>([&](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        replies.emplace_back(response->Cookie, response->ErrorCode);
    });
    TRequestProcessor processor(cluster.Nodes[0], rsm, {});
    processor.ProcessCommitted();
    const auto applied = rsm->LastAppliedIndex;

    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    command->Cookie = 21;
    command->Flags = TCommandRequest::EWrite;
    memcpy(command->Data, "value", 5);
    processor.OnCommandRequest(command, endpoint);
    cluster.Replicate(1);
    const auto index = cluster.Nodes[0]->GetVolatileState()->CommitIndex;
    ASSERT_TRUE(index > applied);

    for (int attempt = 0; attempt < 2; ++attempt) {
        bool reported = false;
        try {
            processor.ProcessCommitted();
        } catch (const TApplicationWriteError& error) {
            reported = true;
            ASSERT_EQ(error.Index, index);
            ASSERT_TRUE(strstr(error.what(), "database is busy"));
        }
        ASSERT_TRUE(reported);
        ASSERT_EQ(rsm->LastAppliedIndex, index - 1);
        processor.ProcessWaiting();
        ASSERT_TRUE(replies.empty());
    }
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(rsm->Applied, 1);
    ASSERT_EQ(rsm->LastAppliedIndex, index);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(replies[0].first, 21);
    ASSERT_EQ(replies[0].second, TCommandResponse::Success);
}

// Requests in flight to a healthy follower: a retry overtakes the original,
// and the replies come back newest first. Neither the original's late success
// nor a stale failure for it may lower the follower's MatchIndex or drop its
// commit acknowledgement.
TEST(Correctness, reordered_append_replies_keep_follower_progress) {
    // An RPC-timeout retry with no replies in between: keep the leader past it.
    TCluster cluster(3, TRaft::TLogLimits{.LeadershipExpiration = 4 * TTimeout::Election});
    cluster.Elect(1);
    for (int i = 0; i < 3; ++i) (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    const auto before = leader.GetState()->LastLogIndex;
    ASSERT_EQ(progress.MatchIndex.at(3), before);

    // Take the next AppendEntries from the leader to follower 3; others go on.
    auto requestTo3 = [&] {
        TMessageHolder<TMessage> taken;
        std::deque<TMessageHolder<TMessage>> rest;
        for (auto& packet : cluster.Packets) {
            const auto header = packet.Cast<TMessageEx>();
            if (!taken && header->Src == 1 && header->Dst == 3 &&
                    header->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST))
                taken = packet;
            else
                rest.push_back(packet);
        }
        cluster.Packets = std::move(rest);
        EXPECT_TRUE(bool(taken));
        return taken;
    };
    // Deliver a request to follower 3 and take its reply.
    auto replyFrom3 = [&](TMessageHolder<TMessage> request) {
        cluster.Packets.clear();
        cluster.Nodes[2]->Process(cluster.Now, request);
        EXPECT_EQ(cluster.Packets.size(), 1);
        auto reply = cluster.Packets.front();
        cluster.Packets.clear();
        return reply;
    };

    for (int i = 0; i < 2; ++i) (void)leader.Append(NewHoldedMessage<TLogEntry>());
    const auto last = leader.GetState()->LastLogIndex;
    cluster.Packets.clear();
    cluster.Now += std::chrono::seconds(1);
    leader.ProcessTimeout(cluster.Now);
    auto original = requestTo3();
    cluster.Packets.clear();
    cluster.Now += std::chrono::seconds(10); // Past the RPC timeout: a retry.
    leader.ProcessTimeout(cluster.Now);
    auto retry = requestTo3();
    cluster.Packets.clear();
    ASSERT_TRUE(retry.Cast<TMessageEx>()->Seqno > original.Cast<TMessageEx>()->Seqno);
    ASSERT_EQ(original.Cast<TAppendEntriesRequest>()->PrevLogIndex, before);
    ASSERT_EQ(retry.Cast<TAppendEntriesRequest>()->PrevLogIndex, before);

    // The retry reaches the follower first; the original arrives late.
    auto retryReply = replyFrom3(retry);
    auto originalReply = replyFrom3(original);
    ASSERT_TRUE(retryReply.Cast<TAppendEntriesResponse>()->Success);
    ASSERT_TRUE(originalReply.Cast<TAppendEntriesResponse>()->Success);

    leader.Process(cluster.Now, retryReply);
    cluster.Packets.clear();
    ASSERT_EQ(progress.MatchIndex.at(3), last);
    const auto commitAck = progress.CommitAckIndex.at(3);

    // A stale failure for the original, as from before the follower caught up.
    auto stale = NewHoldedMessage(
        TMessageEx{.Src = 3, .Dst = 1, .Term = leader.GetState()->CurrentTerm,
            .Seqno = original.Cast<TMessageEx>()->Seqno},
        TAppendEntriesResponse{.MatchIndex = 0, .Success = false});
    for (auto reply : {TMessageHolder<TMessage>(stale), originalReply}) {
        leader.Process(cluster.Now, reply);
        cluster.Packets.clear();
        ASSERT_EQ(progress.MatchIndex.at(3), last);
        ASSERT_EQ(progress.NextIndex.at(3), last + 1);
        ASSERT_EQ(progress.CommitAckIndex.at(3), commitAck);
    }
}

// Default (flags 0) reads are a documented fast path, not linearizable: the
// leader answers without confirming it still leads. Leader 1 is cut off
// without ticking while nodes 2 and 3 elect node 2, which commits a later
// entry. A default read reaching node 1 before any other message is answered
// from node 1's older state. A consistent read in the same position waits for
// a quorum and fails once node 1 hears of the higher term.
TEST(Correctness, default_leader_read_is_stale_on_a_deposed_leader) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    const auto oldLast = cluster.Nodes[0]->GetLastIndex();
    cluster.Isolated = {1};
    cluster.Elect(2);
    const auto latest = cluster.Nodes[1]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(2);
    ASSERT_TRUE(cluster.Nodes[1]->GetVolatileState()->CommitIndex >= latest);
    ASSERT_TRUE(latest > oldLast);
    cluster.Packets.clear();
    cluster.Isolated.clear();

    TReadClient client(cluster.Nodes[0]);
    client.Poll();
    ASSERT_EQ(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    client.Read(11, TCommandRequest::ENone);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 11);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Success); // Stale: index 3 is committed.
    ASSERT_EQ(client.Rsm->LastAppliedIndex, oldLast);

    client.Read(12, TCommandRequest::EConsistent);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 1);
    cluster.RoundTrip(1, 2);
    client.Poll();
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 12);
    ASSERT_TRUE(client.Replies[1].Error != TCommandResponse::Success);
}

TEST(Correctness, even_cluster_partition_requires_majority) {
    TCluster cluster(4);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto previous = cluster.Nodes[0]->GetVolatileState()->CommitIndex;
    cluster.Isolated = {3, 4};
    auto index = cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, previous);
    ASSERT_EQ(cluster.Nodes[1]->GetVolatileState()->CommitIndex, previous);
    cluster.Isolated.clear();
    cluster.Replicate(1, true, true);
    for (auto& node : cluster.Nodes) ASSERT_EQ(node->GetVolatileState()->CommitIndex, index);
    cluster.AssertCommittedPrefix();
}
std::shared_ptr<TEchoRsm> RecoverApplication(const TEchoRsm& old) {
    auto recovered = std::make_shared<TEchoRsm>();
    recovered->Applied = old.Applied;
    recovered->LastAppliedIndex = old.LastAppliedIndex;
    return recovered;
}
TEST(Correctness, recovered_application_progress_is_not_rewound) {
    TCluster cluster(1);
    cluster.Elect(1);
    cluster.Nodes[0]->Append(LogValue("once"));
    cluster.Replicate(1);
    auto original = std::make_shared<TEchoRsm>();
    { TRequestProcessor processor(cluster.Nodes[0], original, {}); processor.ProcessCommitted(); }
    auto recovered = RecoverApplication(*original);
    cluster.Restart(1);
    TRequestProcessor processor(cluster.Nodes[0], recovered, {});
    processor.ProcessCommitted(); // timer before the first post-restart election
    ASSERT_EQ(recovered->LastAppliedIndex, original->LastAppliedIndex);
    cluster.Elect(1);
    processor.ProcessCommitted();
    processor.ProcessCommitted();
    ASSERT_TRUE(recovered->Applied == std::vector<std::string>{"once"});
}
TEST(Correctness, application_progress_never_decreases_on_lower_commit_input) {
    TCluster cluster(1);
    cluster.Elect(1);
    auto recovered = std::make_shared<TEchoRsm>();
    recovered->LastAppliedIndex = 1;
    TRequestProcessor processor(cluster.Nodes[0], recovered, {});
    // Defensive check even if an embedder violates commit-index monotonicity.
    const_cast<TVolatileState*>(cluster.Nodes[0]->GetVolatileState())->CommitIndex = 0;
    processor.ProcessCommitted();
    ASSERT_EQ(recovered->LastAppliedIndex, 1);
}
TEST(Correctness, recovered_applied_prefix_is_protected_and_suffix_can_change) {
    TCluster cluster(2);
    auto state = cluster.Nodes[0]->GetState();
    state->CurrentTerm = 2;
    for (const std::string value : {"applied", "uncommitted"}) {
        auto entry = LogValue(value);
        entry->Term = 2;
        state->Append(entry);
    }
    auto recovered = std::make_shared<TEchoRsm>();
    recovered->Applied = {"applied"};
    recovered->LastAppliedIndex = 1;
    TRequestProcessor processor(cluster.Nodes[0], recovered, {});
    auto request = [&](uint64_t prev, uint64_t prevTerm, const std::string& value) {
        auto message = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 3},
            TAppendEntriesRequest{.PrevLogIndex = prev, .PrevLogTerm = prevTerm,
                .LeaderCommit = 2, .LeaderId = 2, .Nentries = 1});
        message.InitPayload(1);
        auto entry = LogValue(value);
        entry->Term = 3;
        message.Payload[0] = entry;
        return message;
    };
    cluster.Nodes[0]->Process(cluster.Now, request(0, 0, "overwrite-applied"));
    ASSERT_EQ(state->LogTerm(1), 2);
    ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 1);
    cluster.Nodes[0]->Process(cluster.Now, request(1, 2, "replacement"));
    processor.ProcessCommitted();
    ASSERT_TRUE(recovered->Applied == (std::vector<std::string>{"applied", "replacement"}));
    ASSERT_EQ(recovered->LastAppliedIndex, 2);
}
TEST(Correctness, application_ahead_of_recovered_log_is_rejected) {
    TCluster cluster(1);
    for (const auto index : {uint64_t(1), UINT64_MAX}) {
        auto recovered = std::make_shared<TEchoRsm>();
        recovered->LastAppliedIndex = index;
        bool rejected = false;
        try { TRequestProcessor processor(cluster.Nodes[0], recovered, {}); }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(recovered->LastAppliedIndex == index);
        ASSERT_EQ(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 0);
        ASSERT_EQ(cluster.Nodes[0]->GetLastIndex(), 0);
    }
}
TEST(Correctness, cluster_restart_preserves_applied_history_and_rebuilds_volatile_application) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Nodes[0]->Append(LogValue("first"));
    cluster.Replicate(1);
    std::vector<std::shared_ptr<TEchoRsm>> recovered;
    for (auto& node : cluster.Nodes) {
        auto rsm = std::make_shared<TEchoRsm>();
        TRequestProcessor processor(node, rsm, {});
        processor.ProcessCommitted();
        recovered.push_back(RecoverApplication(*rsm));
    }
    cluster.Nodes[0]->Append(LogValue("old-uncommitted-tail"));
    // Keep delayed old-term traffic across all node restarts.
    cluster.Nodes[0]->ProcessTimeout(cluster.Now + std::chrono::seconds(1));
    auto delayed = std::move(cluster.Packets);
    cluster.Packets.clear();
    for (uint32_t id = 1; id <= 3; ++id) cluster.Restart(id);
    // Node 3 instead uses a volatile application and must rebuild from index zero.
    recovered[2] = std::make_shared<TEchoRsm>();
    std::vector<std::unique_ptr<TRequestProcessor>> processors;
    for (size_t i = 0; i < recovered.size(); ++i) {
        processors.push_back(std::make_unique<TRequestProcessor>(cluster.Nodes[i], recovered[i], TNodeDict{}));
        processors.back()->ProcessCommitted();
    }
    cluster.Elect(2);
    // Recovered old-term commitment cannot replace a fresh current-term read quorum.
    ASSERT_EQ(cluster.Nodes[1]->CommitSeqno(), 0);
    cluster.Nodes[1]->Append(LogValue("second"));
    cluster.Replicate(2, true, true);
    cluster.Packets = std::move(delayed);
    cluster.Drain(true, true);
    cluster.Replicate(2, true, true);
    for (auto& processor : processors) { processor->ProcessCommitted(); processor->ProcessCommitted(); }
    for (const auto& rsm : recovered) {
        ASSERT_TRUE(rsm->Applied == (std::vector<std::string>{"first", "second"}));
        ASSERT_EQ(rsm->LastAppliedIndex, cluster.Nodes[1]->GetVolatileState()->CommitIndex);
    }
    cluster.AssertCommittedPrefix();
}

TEST(Correctness, generated_partition_restart_schedules_preserve_committed_application_history) {
    for (uint32_t seed = 1; seed <= 8; ++seed) {
        const uint32_t nodeCount = 3 + seed % 3;
        uint32_t random = UINT32_C(0x9e3779b9) ^ (seed * UINT32_C(0x85ebca6b));
        auto next = [&] {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            return random;
        };

        TCluster cluster(nodeCount);
        const uint32_t initialLeader = seed % nodeCount + 1;
        cluster.Elect(initialLeader);
        std::vector<std::shared_ptr<TEchoRsm>> applications;
        std::vector<std::unique_ptr<TRequestProcessor>> processors;
        for (auto& node : cluster.Nodes) {
            auto application = std::make_shared<TEchoRsm>();
            processors.push_back(std::make_unique<TRequestProcessor>(node, application, TNodeDict{}));
            processors.back()->ProcessCommitted();
            applications.push_back(std::move(application));
        }

        auto assertAppliedPrefix = [&] {
            for (size_t i = 0; i < applications.size(); ++i) {
                ASSERT_TRUE(applications[i]->LastAppliedIndex <=
                    cluster.Nodes[i]->GetVolatileState()->CommitIndex);
                size_t applied = 0;
                for (uint64_t index = 1; index <= applications[i]->LastAppliedIndex; ++index) {
                    const auto entry = cluster.Nodes[i]->GetState()->Get(index);
                    if ((entry->Flags & TLogEntry::EConfiguration) || entry->Flags == TLogEntry::EStub ||
                        entry->Flags == TLogEntry::EIdempotencyControl || (entry->Flags & TLogEntry::EIdempotent))
                        continue;
                    ASSERT_TRUE(applied < applications[i]->Applied.size());
                    const std::string value(entry->Data, entry->Len - sizeof(TLogEntry));
                    ASSERT_TRUE(applications[i]->Applied[applied++] == value);
                }
                ASSERT_EQ(applied, applications[i]->Applied.size());
                for (size_t j = i + 1; j < applications.size(); ++j) {
                    const auto common = std::min(applications[i]->Applied.size(),
                        applications[j]->Applied.size());
                    for (uint64_t index = 0; index < common; ++index)
                        ASSERT_TRUE(applications[i]->Applied[index] == applications[j]->Applied[index]);
                }
            }
        };

        cluster.AssertSafety();
        for (uint32_t wave = 0; wave < 4; ++wave) {
            uint32_t leader = 0;
            uint64_t leaderTerm = 0;
            for (uint32_t id = 1; id <= nodeCount; ++id) {
                if (cluster.Nodes[id - 1]->CurrentStateName() == EState::LEADER &&
                    cluster.Nodes[id - 1]->GetState()->CurrentTerm >= leaderTerm) {
                    leader = id;
                    leaderTerm = cluster.Nodes[id - 1]->GetState()->CurrentTerm;
                }
            }
            ASSERT_TRUE(leader != 0);

            uint32_t isolated = 0;
            do { isolated = next() % nodeCount + 1; } while (isolated == leader);
            cluster.Isolated.insert(isolated);
            const auto value = std::to_string(seed) + "/" + std::to_string(wave);
            const auto proposed = cluster.Nodes[leader - 1]->Append(LogValue(value));
            cluster.Replicate(leader, next() & 1, next() % 3 == 0);
            for (auto& processor : processors) processor->ProcessCommitted();
            ASSERT_TRUE(cluster.Nodes[leader - 1]->GetVolatileState()->CommitIndex >= proposed);
            cluster.AssertSafety();
            assertAppliedPrefix();

            // Restart the isolated voter with its retained Raft state and
            // recovered application history; its volatile protocol state and
            // network progress must be rebuilt after healing.
            processors[isolated - 1].reset();
            cluster.Restart(isolated);
            applications[isolated - 1] = RecoverApplication(*applications[isolated - 1]);
            processors[isolated - 1] = std::make_unique<TRequestProcessor>(
                cluster.Nodes[isolated - 1], applications[isolated - 1], TNodeDict{});
            processors[isolated - 1]->ProcessCommitted();
            cluster.Isolated.clear();
            cluster.Replicate(leader, next() & 1, next() % 3 == 0);
            for (auto& processor : processors) processor->ProcessCommitted();
            cluster.AssertSafety();
            assertAppliedPrefix();
            for (const auto& application : applications) {
                ASSERT_TRUE(application->Applied == applications.front()->Applied);
                ASSERT_EQ(application->LastAppliedIndex, applications.front()->LastAppliedIndex);
            }
        }
    }
}

}

// Exact-size reserve() on every batch would reallocate (and move) the whole log
// each time, making a growing log quadratic.
TEST(Correctness, batched_appends_grow_log_capacity_geometrically) {
    for (const bool replace : {false, true}) {
        TState state;
        size_t reallocations = 0, capacity = 0;
        for (int i = 0; i < 1024; ++i) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = 1;
            if (replace) state.ReplaceSuffixAndAppendBatch(state.LastLogIndex + 1, {entry}, 0);
            else state.AppendBatch({entry});
            if (state.Log.capacity() != capacity) {
                capacity = state.Log.capacity();
                ++reallocations;
            }
        }
        ASSERT_EQ(state.LastLogIndex, 1024);
        ASSERT_TRUE(reallocations <= 16);
    }
}

// Many reads can be issued within one round trip. Their probes must not push
// every request a peer is still going to answer out of the correlation window.
TEST(Correctness, strong_read_burst_does_not_starve_acknowledgements) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = cluster.Nodes[0];
    for (const size_t readsPerRoundTrip : {300, 1000}) {
        std::deque<TMessageHolder<TMessage>> wire;
        const auto collect = [&] {
            while (!cluster.Packets.empty()) {
                wire.push_back(cluster.Packets.front());
                cluster.Packets.pop_front();
            }
        };
        std::vector<uint64_t> barriers;
        size_t reads = 0;
        // Node 3 never answers, so node 2's acknowledgements decide the quorum.
        for (size_t step = 0; step < 4 * readsPerRoundTrip; ++step) {
            barriers.push_back(leader->ApproveRead());
            ++reads;
            collect();
            if (reads < readsPerRoundTrip) continue;
            // One round trip's worth of time has passed: answer the oldest probe.
            while (!wire.empty() && wire.front().Cast<TMessageEx>()->Dst != 2) wire.pop_front();
            if (wire.empty()) continue;
            auto request = wire.front();
            wire.pop_front();
            cluster.Nodes[1]->Process(cluster.Now, request);
            auto reply = cluster.Packets.back();
            cluster.Packets.pop_back();
            leader->Process(cluster.Now, reply);
            collect();
        }
        ASSERT_TRUE(leader->CommitSeqno() >= barriers.front());
        // Once the network drains, every read is confirmed without a timer tick.
        while (!wire.empty()) {
            auto request = wire.front();
            wire.pop_front();
            if (request.Cast<TMessageEx>()->Dst != 2) continue;
            cluster.Nodes[1]->Process(cluster.Now, request);
            auto reply = cluster.Packets.back();
            cluster.Packets.pop_back();
            leader->Process(cluster.Now, reply);
            collect();
        }
        ASSERT_TRUE(leader->CommitSeqno() >= barriers.back());
    }
}

namespace {
// Records leadership notifications, and what the application had applied when
// each start arrived.
struct TObservingRsm : TDummyRsm, ILeadershipObserver {
    std::vector<std::string> Events;
    void OnLeadershipStarted(uint64_t term) override {
        Events.push_back("start " + std::to_string(term) + " at " + std::to_string(LastAppliedIndex));
    }
    void OnLeadershipStopped(uint64_t term) override { Events.push_back("stop " + std::to_string(term)); }
};

struct TObservedCluster {
    TCluster Cluster;
    std::vector<std::shared_ptr<TObservingRsm>> Rsms;
    std::vector<std::unique_ptr<TRequestProcessor>> Processors;
    explicit TObservedCluster(uint32_t count, TRaft::TLogLimits limits = {}) : Cluster(count, std::move(limits)) {
        for (auto& node : Cluster.Nodes) {
            Rsms.push_back(std::make_shared<TObservingRsm>());
            Processors.push_back(std::make_unique<TRequestProcessor>(node, Rsms.back(), TNodeDict{}));
        }
    }
    // What a server does after each Raft step, on every node.
    void Settle() {
        for (auto& processor : Processors) {
            processor->CheckStateChange();
            processor->ProcessCommitted();
        }
    }
    std::vector<std::string>& Events(uint32_t id) { return Rsms.at(id - 1)->Events; }
};
}

TEST(Correctness, leadership_starts_once_the_leader_applies_its_first_entry_of_the_term) {
    TObservedCluster observed(3);
    auto& cluster = observed.Cluster;
    // Win the election while the followers' replies to AppendEntries are
    // held back, so the leader's first entry of the term cannot commit.
    const auto deliverHoldingAppendReplies = [&] {
        while (!cluster.Packets.empty()) {
            auto message = cluster.Packets.front();
            cluster.Packets.pop_front();
            if (message->Type == uint32_t(EMessageType::APPEND_ENTRIES_RESPONSE)) continue;
            cluster.Nodes.at(message.Cast<TMessageEx>()->Dst - 1)->Process(cluster.Now, message);
        }
    };
    cluster.Now += std::chrono::seconds(30);
    for (int step = 0; step < 4; ++step) {
        cluster.Nodes[0]->ProcessTimeout(cluster.Now);
        deliverHoldingAppendReplies();
        cluster.Now += std::chrono::milliseconds(100);
    }
    observed.Settle();
    // Leading, but its term's first entry has not committed: not yet.
    ASSERT_EQ(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    ASSERT_LT(cluster.Nodes[0]->GetVolatileState()->CommitIndex, cluster.Nodes[0]->GetState()->LastLogIndex);
    ASSERT_TRUE(observed.Events(1).empty());
    cluster.Isolated.clear();
    cluster.Replicate(1);
    observed.Settle();
    const auto term = cluster.Nodes[0]->GetState()->CurrentTerm;
    const auto first = cluster.Nodes[0]->GetVolatileState()->CommitIndex;
    ASSERT_EQ(observed.Events(1), std::vector<std::string>{"start " + std::to_string(term) + " at " +
                                                         std::to_string(first)});
    // Followers are never told anything, and a second settle repeats nothing.
    observed.Settle();
    ASSERT_EQ(observed.Events(1).size(), 1u);
    ASSERT_TRUE(observed.Events(2).empty());
    ASSERT_TRUE(observed.Events(3).empty());
}

TEST(Correctness, leadership_stops_when_another_node_wins_a_later_term) {
    TObservedCluster observed(3);
    auto& cluster = observed.Cluster;
    cluster.Elect(1);
    cluster.Replicate(1);
    observed.Settle();
    const auto first = cluster.Nodes[0]->GetState()->CurrentTerm;
    cluster.Elect(2);
    observed.Settle();
    ASSERT_EQ(observed.Events(1).back(), "stop " + std::to_string(first));
    cluster.Replicate(2);
    observed.Settle();
    const auto second = cluster.Nodes[1]->GetState()->CurrentTerm;
    ASSERT_GT(second, first);
    ASSERT_EQ(observed.Events(2).size(), 1u);
    ASSERT_EQ(observed.Events(2)[0].rfind("start " + std::to_string(second) + " ", 0), 0u);
    // Node 1 leads again in a third term: its stop came before this start.
    cluster.Elect(1);
    cluster.Replicate(1);
    observed.Settle();
    const auto third = cluster.Nodes[0]->GetState()->CurrentTerm;
    ASSERT_EQ(observed.Events(1).size(), 3u);
    ASSERT_EQ(observed.Events(1)[2].rfind("start " + std::to_string(third) + " ", 0), 0u);
    ASSERT_EQ(observed.Events(2).back(), "stop " + std::to_string(second));
}

TEST(Correctness, leadership_stops_when_it_expires_without_a_quorum) {
    TObservedCluster observed(3);
    auto& cluster = observed.Cluster;
    cluster.Elect(1);
    cluster.Replicate(1);
    observed.Settle();
    const auto term = cluster.Nodes[0]->GetState()->CurrentTerm;
    cluster.Isolated.insert(1);
    cluster.Now += TTimeout::LeadershipExpiration + std::chrono::milliseconds(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now);
    ASSERT_NE(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    observed.Settle();
    ASSERT_EQ(observed.Events(1).back(), "stop " + std::to_string(term));
    ASSERT_EQ(observed.Events(1).size(), 2u);
}
