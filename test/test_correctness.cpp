#include <miniraft/raft.h>
#include <miniraft/idempotency.h>
#include <deque>
#include <functional>
#include <set>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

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
            assert_true(budget-- > 0);
            auto m = reverse ? Packets.back() : Packets.front();
            if (reverse) Packets.pop_back(); else Packets.pop_front();
            auto ex = m.Cast<TMessageEx>();
            if (Isolated.count(ex->Src) || Isolated.count(ex->Dst)) continue;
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
        assert_int_equal(node->CurrentStateName(), EState::LEADER);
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
                assert_int_equal(x->Len, y->Len);
                assert_memory_equal(x.Mes, y.Mes, x->Len);
            }
        }
    }
    void AssertSafety() {
        for (size_t i = 0; i < Nodes.size(); ++i) {
            if (Nodes[i]->CurrentStateName() != EState::LEADER) continue;
            for (size_t j = i + 1; j < Nodes.size(); ++j) {
                if (Nodes[j]->CurrentStateName() != EState::LEADER) continue;
                assert_false(Nodes[i]->GetState()->CurrentTerm == Nodes[j]->GetState()->CurrentTerm);
            }
        }
        AssertCommittedPrefix();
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
        fail_msg("Expected a queued packet from %u to %u", src, dst);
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

void test_nonleader_proposal_rejection_preserves_store_and_input(void**) {
    for (int phase = 0; phase < 3; ++phase) {
        TCluster cluster(3);
        auto raft = cluster.Nodes[0];
        if (phase == 1) {
            raft->ProcessTimeout(cluster.Now);
            assert_int_equal(raft->CurrentStateName(), EState::CANDIDATE);
        } else if (phase == 2) {
            cluster.Elect(1); cluster.Replicate(1);
            auto vote = NewHoldedMessage(
                TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm + 1},
                TRequestVoteRequest{.LastLogIndex = raft->GetLastIndex(),
                    .LastLogTerm = raft->GetState()->LastLogTerm, .CandidateId = 2});
            raft->Process(cluster.Now, vote);
            assert_int_equal(raft->CurrentStateName(), EState::FOLLOWER);
        }
        const auto before = static_cast<TStateFields>(*raft->GetState());
        auto entry = LogValue("must not be proposed"); entry->Term = 77;
        bool rejected = false;
        try { raft->Append(entry); } catch (const std::logic_error&) { rejected = true; }
        assert_true(rejected);
        assert_true(static_cast<TStateFields>(*raft->GetState()) == before);
        assert_int_equal(entry->Term, 77);
    }
}
void test_mutating_proposal_after_append_cannot_change_committed_command(void**) {
    TCluster cluster(3); cluster.Elect(1); cluster.Replicate(1);
    TWriteClient leader(cluster.Nodes[0]), follower(cluster.Nodes[1]), other(cluster.Nodes[2]);
    auto entry = LogValue("valid");
    auto index = cluster.Nodes[0]->Append(entry);
    memcpy(entry->Data, "rogue", 5);
    cluster.Replicate(1, true, true);
    leader.Poll(); follower.Poll(); other.Poll();
    for (auto* client : {&leader, &follower, &other}) {
        assert_int_equal(client->Rsm->Applied.size(), 1);
        assert_string_equal(client->Rsm->Applied[0].c_str(), "valid");
    }
    assert_true(cluster.Nodes[0]->GetVolatileState()->CommitIndex >= index);
    cluster.AssertCommittedPrefix();
}

void test_follower_proposal_cannot_diverge_same_term_committed_command(void**) {
    TCluster cluster(3); cluster.Elect(1); cluster.Replicate(1);
    TWriteClient leader(cluster.Nodes[0]), follower(cluster.Nodes[1]), other(cluster.Nodes[2]);
    bool rejected = false;
    try { cluster.Nodes[1]->Append(LogValue("rogue")); }
    catch (const std::logic_error&) { rejected = true; }
    leader.Write(77, "valid"); // Same index/term as the unauthorized follower entry on old code.
    cluster.Replicate(1, true, true);
    leader.Poll(); follower.Poll(); other.Poll();
    for (auto* client : {&leader, &follower, &other}) {
        assert_int_equal(client->Rsm->Applied.size(), 1);
        assert_string_equal(client->Rsm->Applied[0].c_str(), "valid");
    }
    cluster.AssertCommittedPrefix();
    assert_true(rejected);
    assert_int_equal(leader.Replies.size(), 1);
    assert_int_equal(leader.Replies[0].Error, 0);
}

void test_forwarded_write_and_strong_read_complete_through_real_raft(void**) {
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
        assert_int_equal(response->ErrorCode, 0);
        cookies.push_back(response->Cookie);
    });
    for (uint32_t cookie : {42, 77}) {
        auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
        command->Cookie = cookie;
        command->Flags = cookie == 42 ? TCommandRequest::EWrite : TCommandRequest::EConsistent;
        memcpy(command->Data, "value", 5);
        origin.OnCommandRequest(command, client);
        assert_int_equal(requests.size(), 1);
        leader.OnCommandRequest(requests.front(), returnPath);
        requests.pop_front();
        cluster.Replicate(1, true, true);
        leader.ProcessCommitted();
        leader.ProcessWaiting();
        assert_int_equal(responses.size(), 1);
        origin.OnCommandResponse(responses.front(), peer);
        origin.OnCommandResponse(responses.front(), peer);
        responses.pop_front();
        assert_int_equal(cookies.back(), cookie);
    }
    assert_int_equal(cookies.size(), 2);
    assert_int_equal(leaderRsm->Applied.size(), 1);
    assert_string_equal(leaderRsm->Applied[0].c_str(), "value");
    assert_true(originRsm->Applied.empty());
}

void test_replaced_write_never_receives_another_commands_reply(void**) {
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
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 11);
    assert_int_equal(client.Replies[0].Error, 1);
    assert_true(client.Replies[0].Data.empty());
    assert_int_equal(client.Rsm->Applied.size(), 1);
    assert_string_equal(client.Rsm->Applied[0].c_str(), "replacement-command");
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
}

void test_stepdown_rejects_write_without_waiting_for_application(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "pending");
    cluster.Elect(2);
    client.Processor.CheckStateChange();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}

void test_pending_write_admission_is_bounded_and_released_on_completion_or_disconnect(void**) {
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
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before + 1);
    assert_int_equal(rsm->Validated, 1);
    write(12, "rejected");
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before + 1);
    assert_int_equal(rsm->Validated, 1);
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0].first, 12);
    assert_int_equal(replies[0].second, TCommandResponse::Overloaded);

    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
    assert_int_equal(replies[1].first, 11);
    assert_int_equal(replies[1].second, TCommandResponse::Success);
    write(13, "after completion");
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before + 2);

    processor.CleanUp(endpoint);
    write(14, "after disconnect cleanup");
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before + 3);
}

void test_pending_write_deadline_releases_admission_but_does_not_cancel_log_entry(void**) {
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
    assert_int_equal(timedOutIndex, before + 1);
    write(42, "budget still occupied");
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0].first, 42);
    assert_int_equal(replies[0].second, TCommandResponse::Overloaded);

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
    assert_int_equal(replies[1].first, 41);
    assert_int_equal(replies[1].second, TCommandResponse::TimedOut);
    write(43, "admission released");
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), timedOutIndex + 1);

    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_true(rsm->Applied == (std::vector<std::string>{
        "outcome unknown after timeout", "admission released"}));
    assert_int_equal(replies.size(), 3);
    assert_int_equal(replies[2].first, 43);
    assert_int_equal(replies[2].second, TCommandResponse::Success);
}

void test_write_deadline_releases_already_cached_application_reply(void**) {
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
    assert_false(rsm->LastReply.expired());
    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0], TCommandResponse::TimedOut);
    assert_true(rsm->LastReply.expired());
}

void test_deadlines_expire_local_reads_and_leader_waiters(void**) {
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
    assert_true(replies.empty());

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
    assert_int_equal(replies[0].first, 51);
    assert_int_equal(replies[0].second, TCommandResponse::TimedOut);
    assert_int_equal(replies[1].first, 52);
    assert_int_equal(replies[1].second, TCommandResponse::TimedOut);

    cluster.Elect(1);
    processor.CheckStateChange();
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
}

void test_deadline_expires_strong_read_waiting_for_quorum(void**) {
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
    assert_true(replies.empty());

    clock->Current += std::chrono::milliseconds(10);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0], TCommandResponse::TimedOut);
    cluster.Replicate(1);
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 1);
}

void test_deadlines_cover_slow_validation_preparation_and_read_callbacks(void**) {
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
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before);
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0].first, 71);
    assert_int_equal(replies[0].second, TCommandResponse::TimedOut);

    rsm->AdvancePrepare = true;
    write(72);
    rsm->AdvancePrepare = false;
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), before);
    assert_int_equal(replies.size(), 2);
    assert_int_equal(replies[1].first, 72);
    assert_int_equal(replies[1].second, TCommandResponse::TimedOut);

    rsm->AdvanceRead = true;
    auto read = NewHoldedMessage<TCommandRequest>();
    read->Cookie = 73;
    read->Flags = TCommandRequest::EStale;
    processor.OnCommandRequest(read, endpoint);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 3);
    assert_int_equal(replies[2].first, 73);
    assert_int_equal(replies[2].second, TCommandResponse::TimedOut);
}

void test_leader_expires_after_losing_fresh_voter_quorum(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Replicate(1);
    cluster.Replicate(1);
    cluster.Replicate(1); // Fresh quorum responses keep leadership alive beyond one expiry window.
    auto& leader = cluster.Nodes[0];
    assert_int_equal(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::seconds(3);
    leader->ProcessTimeout(cluster.Now);
    cluster.Drain(); // Establish a known fresh quorum response at this timestamp.
    cluster.Isolated.insert(1);
    cluster.Now += TTimeout::LeadershipExpiration - std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    assert_int_equal(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    assert_int_equal(leader->CurrentStateName(), EState::FOLLOWER);
    assert_int_equal(leader->GetLeaderId(), 0);
}

void test_leader_expiration_uses_configured_timeout(void**) {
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
    assert_int_equal(leader->CurrentStateName(), EState::LEADER);

    cluster.Now += std::chrono::milliseconds(1);
    leader->ProcessTimeout(cluster.Now);
    assert_int_equal(leader->CurrentStateName(), EState::FOLLOWER);
    assert_int_equal(leader->GetLeaderId(), 0);
}

TRaft::TLogLimits FastTiming() {
    TRaft::TLogLimits limits;
    limits.ElectionTimeout = std::chrono::milliseconds(100);
    limits.HeartbeatInterval = std::chrono::milliseconds(20);
    limits.RpcTimeout = std::chrono::milliseconds(50);
    limits.LeadershipExpiration = std::chrono::milliseconds(400);
    return limits;
}

void test_election_timeout_is_configurable(void**) {
    using std::chrono::milliseconds;
    TCluster cluster(3, FastTiming());
    cluster.Elect(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now);
    cluster.Drain(); // The followers' last contact is at cluster.Now.
    assert_int_equal(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    auto& follower = cluster.Nodes[1];
    const auto contact = cluster.Now;

    // The randomized election timeout lies within [ElectionTimeout, twice it].
    follower->ProcessTimeout(contact + milliseconds(99));
    assert_int_equal(follower->CurrentStateName(), EState::FOLLOWER);
    follower->ProcessTimeout(contact + milliseconds(201));
    assert_int_equal(follower->CurrentStateName(), EState::CANDIDATE);
}

void test_heartbeat_interval_is_configurable(void**) {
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
    assert_int_equal(cluster.Packets.size(), 2);
    cluster.Drain();
    leader->ProcessTimeout(cluster.Now + milliseconds(19));
    assert_true(cluster.Packets.empty());
    leader->ProcessTimeout(cluster.Now + milliseconds(20));
    assert_int_equal(cluster.Packets.size(), 2);
}

void test_rpc_timeout_is_configurable(void**) {
    using std::chrono::milliseconds;
    TCluster cluster(3, FastTiming());
    auto& candidate = cluster.Nodes[0];
    cluster.Now += std::chrono::seconds(30);
    candidate->ProcessTimeout(cluster.Now);
    assert_int_equal(cluster.Packets.size(), 2); // Pre-vote requests.
    cluster.Packets.clear();                     // Both are lost.
    candidate->ProcessTimeout(cluster.Now + milliseconds(49));
    assert_true(cluster.Packets.empty());
    candidate->ProcessTimeout(cluster.Now + milliseconds(50));
    assert_int_equal(cluster.Packets.size(), 2);
}

void test_invalid_timing_is_rejected(void**) {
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
    assert_false(rejected([](auto&) {}));
    for (const auto bad : {milliseconds(0), milliseconds(-1), milliseconds(std::chrono::hours(25))}) {
        assert_true(rejected([&](auto& l) { l.ElectionTimeout = bad; }));
        assert_true(rejected([&](auto& l) { l.HeartbeatInterval = bad; }));
        assert_true(rejected([&](auto& l) { l.RpcTimeout = bad; }));
        assert_true(rejected([&](auto& l) { l.LeadershipTransferRetry = bad; }));
        assert_true(rejected([&](auto& l) { l.SnapshotTransferIdle = bad; }));
        assert_true(rejected([&](auto& l) { l.ConfigurationBarrierRefresh = bad; }));
    }
    // A follower must not time out between two heartbeats.
    assert_true(rejected([](auto& l) { l.HeartbeatInterval = l.ElectionTimeout; }));
    // Transfers are retried by the heartbeat, so they must outlive one.
    assert_true(rejected([](auto& l) { l.SnapshotTransferIdle = l.HeartbeatInterval; }));
    assert_true(rejected([](auto& l) { l.LeadershipExpiration = l.HeartbeatInterval; }));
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

void test_leader_copy_counts_toward_quorum_only_when_durable(void**) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    cluster.Isolated.insert(3); // One follower and the leader form a quorum.
    const auto index = leader->Append(ClientEntry());
    assert_int_equal(Staged(cluster, 1)->DurableIndex(), index - 1);
    cluster.Replicate(1);
    assert_int_equal(Staged(cluster, 2)->DurableIndex(), index);
    assert_int_equal(leader->GetVolatileState()->CommitIndex, index - 1);
    assert_true(leader->HasStagedEntries());

    leader->FlushLog();
    assert_false(leader->HasStagedEntries());
    assert_int_equal(leader->GetVolatileState()->CommitIndex, index);
}

void test_durable_follower_majority_commits_staged_leader_entry(void**) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    const auto index = leader->Append(ClientEntry());
    cluster.Replicate(1);
    assert_int_equal(leader->GetVolatileState()->CommitIndex, index);
    // Publishing the commit boundary also made the leader's copy durable.
    assert_false(leader->HasStagedEntries());
}

void test_sole_voter_commits_group_on_flush(void**) {
    auto cluster = GroupCommitCluster(1);
    cluster.Elect(1);
    auto& leader = cluster.Nodes[0];
    const auto committed = leader->GetVolatileState()->CommitIndex;
    leader->Append(ClientEntry());
    const auto last = leader->Append(ClientEntry());
    leader->ProcessTimeout(cluster.Now);
    assert_int_equal(leader->GetVolatileState()->CommitIndex, committed);
    leader->FlushLog();
    assert_int_equal(leader->GetVolatileState()->CommitIndex, last);
    assert_int_equal(leader->GetState()->CommitIndex, last);
    assert_int_equal(Staged(cluster, 1)->Flushes, 1);
}

void test_direct_raft_users_stay_durable_on_append(void**) {
    TCluster cluster(3, {}, [] { return std::make_shared<TStagedState>(); });
    ElectWithCommittedNoop(cluster);
    cluster.Nodes[0]->Append(ClientEntry());
    assert_false(cluster.Nodes[0]->HasStagedEntries());
}

void test_follower_flushes_staged_entries_before_acknowledging(void**) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    auto& leader = cluster.Nodes[0];
    const auto index = leader->Append(ClientEntry());
    auto state = Staged(cluster, 2);
    state->AppendDeferred(leader->GetState()->Get(index)); // Already held, not yet durable.
    assert_int_equal(state->DurableIndex(), index - 1);
    cluster.Now += std::chrono::seconds(5);
    leader->ProcessTimeout(cluster.Now);
    auto request = cluster.DeliverOne(1, 2);
    assert_true(bool(request));
    assert_int_equal(state->DurableIndex(), index);
}

void test_crashed_leader_loses_only_uncommitted_staged_entries(void**) {
    auto cluster = GroupCommitCluster(3);
    ElectWithCommittedNoop(cluster);
    const auto committed = cluster.Nodes[0]->Append(ClientEntry());
    cluster.Replicate(1);
    cluster.Isolated.insert(1);
    cluster.Nodes[0]->Append(ClientEntry()); // Staged and never sent.
    Staged(cluster, 1)->Crash();
    cluster.Restart(1);
    cluster.Isolated.clear();
    assert_int_equal(cluster.Nodes[0]->GetState()->LastLogIndex, committed);
    cluster.Elect(2);
    cluster.Replicate(2);
    assert_true(cluster.Nodes[0]->GetVolatileState()->CommitIndex > committed);
    cluster.AssertSafety();
}

void test_leader_initial_expiration_uses_configured_timeout(void**) {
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

        assert_int_equal(leader->CurrentStateName(), EState::LEADER);
        assert_true(leader->GetVolatileState()->QuorumResponseTime.empty());
        const auto electedTerm = leader->GetState()->CurrentTerm;

        cluster.Now += timeout - std::chrono::milliseconds(1);
        leader->ProcessTimeout(cluster.Now);
        assert_int_equal(leader->CurrentStateName(), EState::LEADER);

        cluster.Now += std::chrono::milliseconds(1);
        leader->ProcessTimeout(cluster.Now);
        assert_int_equal(leader->CurrentStateName(), EState::FOLLOWER);
        assert_int_equal(leader->GetLeaderId(), 0);
        assert_int_equal(leader->GetState()->CurrentTerm, electedTerm);
    }
}

void test_invalid_leadership_expiration_is_rejected(void**) {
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
        assert_true(rejected);
    }
}

void test_uncommitted_log_budget_survives_disconnect_and_releases_after_commit(void**) {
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
    assert_int_equal(raft->GetLastIndex(), acceptedIndex);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 32);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Overloaded);

    cluster.Replicate(1);
    assert_true(state->CommitIndex >= acceptedIndex);
    client.Write(33, "capacity released");
    assert_int_equal(raft->GetLastIndex(), acceptedIndex + 1);
}

void test_raising_log_capacity_resumes_current_term_commit(void**) {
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
            assert_true(budget-- > 0);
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
    assert_true(nodes[0]->CurrentStateName() == EState::LEADER);
    assert_int_equal(states[0]->LastLogIndex, 2); // The reserved no-op did not fit.
    assert_int_equal(states[0]->LastLogTerm, 1);

    bool insufficientRaiseRejected = false;
    try { nodes[0]->RaiseUncommittedLogLimits(2 * EntryBytes, 2); }
    catch (const TRaftLogCapacityExceeded&) { insufficientRaiseRejected = true; }
    assert_true(insufficientRaiseRejected);
    assert_int_equal(states[0]->LastLogIndex, 2);

    // Followers must also increase their receive bounds before the leader can
    // replicate the recovery entry.
    for (size_t i = 1; i < nodes.size(); ++i)
        nodes[i]->RaiseUncommittedLogLimits(3 * EntryBytes, 3);
    nodes[0]->RaiseUncommittedLogLimits(3 * EntryBytes, 3);
    assert_int_equal(states[0]->LastLogIndex, 3);
    assert_int_equal(states[0]->LastLogTerm, 2);

    for (int attempt = 0; attempt < 8 && states[0]->CommitIndex < 3; ++attempt) {
        now += std::chrono::seconds(1);
        nodes[0]->ProcessTimeout(now);
        drain();
    }
    assert_int_equal(states[0]->CommitIndex, 3);
    for (int attempt = 0; attempt < 4; ++attempt) {
        now += std::chrono::seconds(1);
        nodes[0]->ProcessTimeout(now);
        drain();
    }
    for (const auto& state : states) assert_true(state->CommitIndex >= 3);

    assert_int_equal(nodes[0]->Append(NewHoldedMessage<TLogEntry>()), 4);
}

void test_follower_rejects_append_batch_that_exceeds_uncommitted_log_budget(void**) {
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

    assert_int_equal(state->LastLogIndex, 0);
    assert_non_null(response);
    assert_false(response->Success);
}

void test_follower_log_budget_counts_only_post_commit_suffix(void**) {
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
        assert_non_null(response);
        assert_int_equal(response->Success, fits);
        // A capacity rejection still names the matching entry, so the leader
        // does not treat this follower's log as diverged.
        assert_int_equal(response->MatchIndex, fits ? 3 : 1);
        assert_int_equal(state->LastLogIndex, fits ? 3 : 1);
        assert_int_equal(state->CommitIndex, fits ? advertisedCommit : 0);
    }
}

void test_follower_log_budget_is_reclaimed_when_leader_replaces_uncommitted_suffix(void**) {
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
    assert_true(first && first->Success);
    assert_int_equal(state->LastLogTerm, 1);
    auto replacement = append(2, 2);
    assert_true(replacement && replacement->Success);
    assert_int_equal(state->LastLogIndex, 1);
    assert_int_equal(state->LastLogTerm, 2);
}

void test_pending_request_byte_admission_covers_leader_wait_queue(void**) {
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
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0], TCommandResponse::Overloaded);
    processor.CleanUp(endpoint);
    read(23);
    assert_int_equal(replies.size(), 1);
}

void test_cached_write_reply_budget_returns_unknown_outcome(void**) {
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
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0], TCommandResponse::Failed);
}

void test_committed_but_unanswered_write_has_unknown_outcome_on_stepdown(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "committed");
    cluster.Replicate(1);
    client.Processor.ProcessCommitted(); // application reply cached, not sent
    assert_false(client.Rsm->LastReply.expired());
    cluster.Elect(2);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
    assert_int_equal(client.Rsm->Applied.size(), 1);
    assert_string_equal(client.Rsm->Applied[0].c_str(), "committed");
    assert_true(client.Rsm->LastReply.expired());
    client.Poll();
    assert_int_equal(client.Rsm->Applied.size(), 1);
    assert_int_equal(client.Replies.size(), 1);
}

void test_old_write_is_rejected_after_unobserved_reelection(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "lost");
    cluster.Elect(2);
    cluster.Elect(1);
    cluster.Replicate(1);
    client.Write(22, "new");
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 11);
    assert_int_equal(client.Replies[0].Error, 1);
    cluster.Replicate(1);
    client.Poll();
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 22);
    assert_int_equal(client.Replies[1].Error, 0);
    assert_string_equal(client.Replies[1].Data.c_str(), "new");
}

void test_default_read_of_lost_tail_is_rejected_on_stepdown(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->Append(LogValue("lost-1"));
    cluster.Nodes[0]->Append(LogValue("lost-2"));
    TWriteClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.Elect(2);
    client.Processor.CheckStateChange();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}

void test_request_waiting_for_leader_runs_when_local_node_is_elected(void**) {
    for (uint32_t count : {1, 3}) {
        TCluster cluster(count);
        TWriteClient client(cluster.Nodes[0]);
        client.Write(0, "waiting-for-election");
        cluster.Elect(1);
        client.Processor.CheckStateChange();
        assert_int_equal(cluster.Nodes[0]->GetLastIndex(), 2);
        cluster.Replicate(1);
        client.Poll();
        assert_int_equal(client.Replies.size(), 1);
        assert_int_equal(client.Replies[0].Error, 0);
        assert_string_equal(client.Replies[0].Data.c_str(), "waiting-for-election");
    }
}

void test_write_replaced_by_noop_is_rejected_without_application_reply(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "lost");
    cluster.Elect(2);
    cluster.Replicate(2);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 11);
    assert_int_equal(client.Replies[0].Error, 1);
    assert_true(client.Rsm->Applied.empty());
}

void test_stale_read_does_not_wait_for_uncommitted_tail(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->Append(LogValue("uncommitted"));
    TWriteClient client(cluster.Nodes[0]);
    client.Read(11, TCommandRequest::EStale);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 0);
    assert_true(client.Rsm->Applied.empty());
}

void test_disconnect_removes_local_write_and_read_waiters(void**) {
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
        assert_int_equal(reply->ErrorCode, 0);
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
    assert_true(endpoint.expired());
    cluster.Replicate(1);
    client.Poll();
    assert_true(client.Replies.empty());
    assert_int_equal(client.Rsm->Applied.size(), 2);
    assert_int_equal(otherReplies.size(), 1);
    assert_int_equal(otherReplies[0], 44);
    assert_true(client.Rsm->LastReply.expired());
}

void test_disconnect_removes_requests_waiting_for_leader(void**) {
    TCluster cluster(3);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(0, "disconnected-before-election");
    std::weak_ptr<INode> endpoint = client.Endpoint;
    client.Processor.CleanUp(client.Endpoint);
    client.Endpoint.reset();
    assert_true(endpoint.expired());
    cluster.Elect(1);
    client.Processor.CheckStateChange();
    assert_int_equal(cluster.Nodes[0]->GetLastIndex(), 1);
}

void test_disconnect_releases_cached_write_reply(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient client(cluster.Nodes[0]);
    client.Write(11, "committed");
    cluster.Replicate(1);
    client.Processor.ProcessCommitted();
    assert_false(client.Rsm->LastReply.expired());
    client.Processor.CleanUp(client.Endpoint);
    assert_true(client.Rsm->LastReply.expired());
    client.Poll();
    assert_true(client.Replies.empty());
}

void test_follower_application_does_not_retain_unused_replies(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TWriteClient follower(cluster.Nodes[1]);
    cluster.Nodes[0]->Append(LogValue("background-command"));
    cluster.Replicate(1);
    follower.Processor.ProcessCommitted();
    assert_int_equal(follower.Rsm->Applied.size(), 1);
    assert_true(follower.Rsm->LastReply.expired());
}

void test_strong_reads_require_fresh_majority_in_all_cluster_sizes(void**) {
    for (uint32_t count = 1; count <= 8; ++count) {
        TCluster cluster(count);
        cluster.Elect(1);
        cluster.Replicate(1);
        TReadClient client(cluster.Nodes[0]);
        client.Read(11);
        client.Poll();
        assert_int_equal(client.Replies.size(), count == 1 ? 1 : 0);
        for (uint32_t peer = 2; peer <= count; ++peer) {
            cluster.RoundTrip(1, peer, true);
            client.Poll();
            assert_int_equal(client.Replies.size(), peer >= count / 2 + 1 ? 1 : 0);
        }
        assert_int_equal(client.Replies[0].Cookie, 11);
        assert_int_equal(client.Replies[0].Error, 0);
    }
}

void test_stale_leader_with_one_follower_cannot_serve_strong_read(void**) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    // The majority elects a new leader and commits a later entry while the
    // old leader remains connected to one old-term follower.
    cluster.Isolated = {1, 2};
    cluster.Elect(3);
    auto latest = cluster.Nodes[2]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(3);
    assert_true(cluster.Nodes[2]->GetVolatileState()->CommitIndex >= latest);
    cluster.Isolated.clear();
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    assert_true(client.Replies.empty());
    // A current-term leader's follower reveals the higher term. Pending reads
    // must fail, rather than serving the old leader's state.
    cluster.RoundTrip(1, 3);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}

void test_new_read_cannot_reuse_previous_read_quorum(void**) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2);
    cluster.RoundTrip(1, 3);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    client.Read(22);
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    cluster.RoundTrip(1, 3);
    client.Poll();
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 22);
}

void test_ready_read_is_cancelled_on_leadership_change(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    cluster.RoundTrip(1, 2);
    cluster.Elect(2); // Lose leadership before the application processes reads.
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}

void test_consistent_flag_takes_precedence_over_stale(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11, TCommandRequest::EConsistent | TCommandRequest::EStale);
    client.Poll();
    assert_true(client.Replies.empty());
    cluster.RoundTrip(1, 2);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 0);
}

void test_delayed_pre_read_replies_cannot_confirm_new_read(void**) {
    TCluster cluster(5);
    cluster.Elect(1);
    cluster.Replicate(1);
    cluster.Nodes[0]->ProcessTimeout(cluster.Now += TTimeout::Election);
    for (uint32_t peer = 2; peer <= 5; ++peer) cluster.DeliverOne(1, peer);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    for (uint32_t peer = 2; peer <= 5; ++peer) cluster.DeliverOne(peer, 1);
    client.Poll();
    assert_true(client.Replies.empty());
    cluster.RoundTrip(1, 2, true);
    client.Poll();
    assert_true(client.Replies.empty());
    cluster.RoundTrip(1, 3);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
}

void test_new_leader_waits_for_current_term_commit_and_application(void**) {
    TCluster cluster(3);
    for (auto& node : cluster.Nodes) {
        node->GetState()->Append(NewHoldedMessage<TLogEntry>());
        const_cast<TVolatileState*>(node->GetVolatileState())->CommitIndex = 1;
    }
    cluster.Elect(1);
    // First RPCs probe the old prefix; the new-term no-op is not committed yet.
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 1);
    assert_int_equal(cluster.Nodes[0]->CommitSeqno(), 0);
    TReadClient client(cluster.Nodes[0]);
    client.Read(11);
    client.Poll();
    assert_true(client.Replies.empty());
    cluster.RoundTrip(1, 2);
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 2);
    // Fresh confirmation alone is insufficient until the local state machine
    // has applied the read's target prefix.
    client.Processor.ProcessWaiting();
    assert_true(client.Replies.empty());
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 0);
}

void test_old_term_read_is_rejected_after_reelection(void**) {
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
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 11);
    assert_int_equal(client.Replies[0].Error, 1);
    cluster.RoundTrip(1, 2);
    client.Poll();
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 22);
    assert_int_equal(client.Replies[1].Error, 0);
}

void test_majority_all_cluster_sizes(void**) {
    for (int count = 1; count <= 8; ++count) {
        TState state;
        state.Append(NewHoldedMessage<TLogEntry>());
        for (int copies = 1; copies <= count; ++copies) {
            TVolatileState v;
            std::vector<uint32_t> voters;
            for (int id = 1; id <= count; ++id) voters.push_back(id);
            for (int peer = 1; peer < copies; ++peer) v.MatchIndex[peer + 1] = 1;
            v.CommitAdvance(voters, 1, state);
            assert_int_equal(v.CommitIndex, copies >= count / 2 + 1 ? 1 : 0);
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
        assert_int_equal(replies.size(), 1);
        assert_int_equal(replies[0], 11);
    }
    raft->ProcessTimeout(ITimeSource::Time{});
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
    assert_int_equal(replies[0], 11);
    assert_int_equal(replies[1], 22);
    processor.ProcessWaiting();
    assert_int_equal(replies.size(), 2);
}
void test_read_fifo(void**) { CheckRequests(0, false); }
void test_strong_read_fifo(void**) { CheckRequests(TCommandRequest::EConsistent, false); }
void test_write_fifo(void**) { CheckRequests(TCommandRequest::EWrite, false); }
void test_partial_write_completion(void**) { CheckRequests(TCommandRequest::EWrite, true); }

void test_loss_reorder_duplicate_and_recovery(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    auto index = cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Nodes[0]->ProcessTimeout(cluster.Now += std::chrono::seconds(1));
    cluster.Packets.clear(); // Drop a complete replication round.
    assert_true(cluster.Nodes[0]->GetVolatileState()->CommitIndex < index);
    cluster.Replicate(1, true, true);
    for (auto& node : cluster.Nodes) assert_int_equal(node->GetVolatileState()->CommitIndex, index);
    cluster.AssertCommittedPrefix();
}

void test_partition_leader_replacement_and_heal(void**) {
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
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, committed);
    cluster.Elect(2);
    auto replacement = cluster.Nodes[1]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(2);
    assert_true(cluster.Nodes[1]->GetVolatileState()->CommitIndex >= replacement);
    cluster.AssertCommittedPrefix();
    cluster.Isolated.clear();
    // Old-term traffic arrives after the new leader has committed its entry.
    cluster.Packets = std::move(delayed);
    cluster.Drain(true, true);
    cluster.Replicate(2, true, true);
    assert_int_equal(cluster.Nodes[0]->CurrentStateName(), EState::FOLLOWER);
    for (auto& node : cluster.Nodes) {
        assert_int_equal(node->GetVolatileState()->CommitIndex, replacement);
        assert_int_equal(node->GetState()->Get(minority)->Flags, TLogEntry::EStub);
    }
    cluster.AssertCommittedPrefix();
}

void test_stale_isolated_candidate_cannot_raise_live_voter_terms(void**) {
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
    assert_int_equal(candidateState->CurrentTerm, isolatedTerm);
    assert_int_equal(candidateState->VotedFor, 3);
    assert_int_equal(cluster.Nodes[1]->GetState()->CurrentTerm, liveTerm);
    assert_true(cluster.Nodes[1]->GetVolatileState()->ElectionDue > cluster.Now);
    assert_int_equal(cluster.Nodes[0]->GetState()->CurrentTerm, liveTerm);
    assert_int_equal(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
}

// A follower that restarts with an empty in-memory log while the leader lives
// still catches up (upstream 46874e2).
void test_follower_restarted_without_storage_catches_up(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    for (int i = 0; i < 3; ++i) (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    const auto last = cluster.Nodes[0]->GetState()->LastLogIndex;
    const auto committed = cluster.Nodes[0]->GetVolatileState()->CommitIndex;
    assert_int_equal(cluster.Nodes[2]->GetState()->LastLogIndex, last);
    TNodeDict peers;
    for (uint32_t dst : {1u, 2u})
        peers[dst] = std::make_shared<TEndpoint>([&cluster](auto m) { cluster.Packets.push_back(std::move(m)); });
    cluster.Nodes[2] = std::make_shared<TRaft>(std::make_shared<TState>(), 3, peers,
        std::vector<uint32_t>{}, cluster.Limits);
    cluster.Replicate(1);
    assert_int_equal(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    assert_int_equal(cluster.Nodes[2]->GetState()->LastLogIndex, last);
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->MatchIndex.at(3), last);
    assert_true(cluster.Nodes[0]->GetVolatileState()->CommitIndex >= committed);
    cluster.AssertCommittedPrefix();
}
// A follower that refuses entries it cannot store, though its log matches,
// names the matching prefix; the leader keeps its progress rather than taking
// the refusal for a lost log.
void test_refused_entries_do_not_reset_follower_progress(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    for (int i = 0; i < 3; ++i) (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    const auto last = leader.GetState()->LastLogIndex;
    const auto term = leader.GetState()->CurrentTerm;
    assert_int_equal(leader.GetVolatileState()->MatchIndex.at(3), last);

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
    assert_int_equal(cluster.Packets.size(), 1);
    auto reply = cluster.Packets.front().Cast<TAppendEntriesResponse>();
    cluster.Packets.clear();
    assert_false(reply->Success);
    assert_int_equal(reply->MatchIndex, last); // Not 0: the log matched.
    assert_int_equal(cluster.Nodes[2]->GetState()->LastLogIndex, last);

    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    progress.LastSentSeqno[3] = reply->Seqno;
    progress.PendingAppendRpcs[3].push_back({reply->Seqno, last, last + 1, 0});
    leader.Process(cluster.Now, reply);
    assert_int_equal(progress.MatchIndex.at(3), last);
    assert_true(progress.NextIndex.at(3) > last);
}
// A heartbeat or batch the transport refuses never reaches the peer, so the
// leader must not wait for its reply: no pending request and no LastSentSeqno.
void test_refused_append_entries_is_not_recorded_as_sent(void**) {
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
    assert_true(gate->Refused > 0);
    assert_int_equal(progress.LastSentSeqno[2], lastSent);
    assert_int_equal(progress.PendingAppendRpcs[2].size(), pending);
    assert_true(progress.LastSentSeqno[3] > otherLastSent); // The other peer's went out.
    cluster.Drain();

    // Accepted again: recorded, and the reply matches it.
    gate->Accept = true;
    const auto match = progress.MatchIndex[2];
    leader.Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += leader.HeartbeatInterval() + std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now);
    assert_true(progress.LastSentSeqno[2] > lastSent);
    assert_false(progress.PendingAppendRpcs[2].empty());
    cluster.Drain();
    assert_true(progress.MatchIndex[2] > match);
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
    assert_int_equal(cluster.Packets.size(), before + 1);
    auto reply = cluster.Packets.back().Cast<TAppendEntriesResponse>();
    cluster.Packets.pop_back();
    return reply;
}
// After a success the peer is in the Replicate state: each tick with new
// entries sends another batch without waiting for the last one's reply, up
// to MaxInflightAppends, and every reply advances its progress.
void test_replicate_window_sends_batches_without_waiting(void**) {
    TRaft::TLogLimits limits;
    limits.MaxInflightAppends = 3;
    TCluster cluster(3, limits);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    assert_true(progress.Replicating.contains(2));
    const auto start = leader.GetState()->LastLogIndex;
    assert_int_equal(progress.MatchIndex.at(2), start);

    for (int i = 0; i < 4; ++i) {
        (void)leader.Append(NewHoldedMessage<TLogEntry>());
        cluster.Now += limits.PipelineHold;
        leader.ProcessTimeout(cluster.Now);
    }
    auto batches = TakeAppends(cluster, 1, 2);
    assert_int_equal(batches.size(), 3); // The window: the fourth entry waits.
    for (size_t i = 0; i < batches.size(); ++i) {
        assert_int_equal(batches[i]->PrevLogIndex, start + i);
        assert_int_equal(batches[i]->Nentries, 1);
    }
    assert_int_equal(progress.NextIndex.at(2), start + 4);
    assert_int_equal(progress.MatchIndex.at(2), start);

    // Each reply frees a slot; the waiting entry goes after the first.
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, batches[0]));
    assert_int_equal(progress.MatchIndex.at(2), start + 1);
    assert_int_equal(progress.NextIndex.at(2), start + 4); // Not rewound.
    leader.ProcessTimeout(cluster.Now);
    auto fourth = TakeAppends(cluster, 1, 2);
    assert_int_equal(fourth.size(), 1);
    assert_int_equal(fourth[0]->PrevLogIndex, start + 3);
    for (size_t i = 1; i < batches.size(); ++i) leader.Process(cluster.Now, ReplyFrom(cluster, 2, batches[i]));
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, fourth[0]));
    assert_int_equal(progress.MatchIndex.at(2), start + 4);
    assert_int_equal(progress.NextIndex.at(2), start + 5);
    assert_true(progress.Replicating.contains(2));
}
// Staleness is by send order: a rejection of a request sent after the last
// backoff counts even when the request starts beyond NextIndex, as a snapshot
// boundary probe does (it starts at the snapshot, wherever NextIndex is).
void test_rejection_sent_after_a_backoff_is_not_stale(void**) {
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
    assert_int_equal(progress.BackOff.at(2), 4);
    reject(101);
    assert_int_equal(progress.BackOff.at(2), 8);
    assert_int_equal(progress.BackOffSeqno.at(2), 101);
}
// With a batch in flight, a partial batch waits out PipelineHold, so writes
// arriving one at a time are sent together; a full batch goes at once, and an
// empty window never waits.
void test_partial_pipelined_batch_waits_out_the_hold(void**) {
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
    assert_int_equal(TakeAppends(cluster, 1, 2).size(), 1);
    for (int i = 0; i < 3; ++i) {
        (void)leader.Append(NewHoldedMessage<TLogEntry>());
        cluster.Now += std::chrono::milliseconds(3);
        leader.ProcessTimeout(cluster.Now);
        assert_int_equal(TakeAppends(cluster, 1, 2).size(), 0); // Held.
    }
    cluster.Now += std::chrono::milliseconds(1); // 10 ms after the first batch.
    leader.ProcessTimeout(cluster.Now);
    auto together = TakeAppends(cluster, 1, 2);
    assert_int_equal(together.size(), 1);
    assert_int_equal(together[0]->PrevLogIndex, start + 1);
    assert_int_equal(together[0]->Nentries, 3);

    // A full batch is not held.
    progress.BatchSize[2] = 2;
    (void)leader.Append(NewHoldedMessage<TLogEntry>());
    (void)leader.Append(NewHoldedMessage<TLogEntry>());
    cluster.Now += std::chrono::milliseconds(1);
    leader.ProcessTimeout(cluster.Now);
    auto full = TakeAppends(cluster, 1, 2);
    assert_int_equal(full.size(), 1);
    assert_int_equal(full[0]->Nentries, 2);
}
// A batch lost in the middle of a window: the follower rejects every later
// request. The first rejection returns the peer to Probe and backs off once;
// the rest are stale and change nothing. The probe then recovers the gap.
void test_rejection_in_a_window_backs_off_once(void**) {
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
    assert_int_equal(requests.size(), 4);
    assert_int_equal(requests[3]->Nentries, 0);
    assert_int_equal(requests[3]->PrevLogIndex, start + 3);

    // The second batch is lost.
    auto first = ReplyFrom(cluster, 2, requests[0]);
    auto third = ReplyFrom(cluster, 2, requests[2]);
    auto heartbeat = ReplyFrom(cluster, 2, requests[3]);
    assert_true(first->Success);
    assert_false(third->Success);
    assert_false(heartbeat->Success);
    leader.Process(cluster.Now, first);
    leader.Process(cluster.Now, third);
    assert_false(progress.Replicating.contains(2));
    const auto next = progress.NextIndex.at(2);
    const auto backOff = progress.BackOff.at(2);
    assert_int_equal(next, start + 2); // The lost batch's entry.
    leader.Process(cluster.Now, heartbeat);
    assert_int_equal(progress.NextIndex.at(2), next);
    assert_int_equal(progress.BackOff.at(2), backOff);

    leader.ProcessTimeout(cluster.Now);
    auto probe = TakeAppends(cluster, 1, 2);
    assert_int_equal(probe.size(), 1);
    assert_int_equal(probe[0]->PrevLogIndex, start + 1);
    assert_int_equal(probe[0]->Nentries, 1); // A rejection restarts the batch size at 1.
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, probe[0]));
    assert_int_equal(progress.MatchIndex.at(2), start + 2);
    assert_true(progress.Replicating.contains(2));
    leader.ProcessTimeout(cluster.Now);
    auto rest = TakeAppends(cluster, 1, 2);
    assert_int_equal(rest.size(), 1);
    leader.Process(cluster.Now, ReplyFrom(cluster, 2, rest[0]));
    assert_int_equal(progress.MatchIndex.at(2), start + 3);
}
// An application write that throws leaves its entry unapplied:
// ProcessCommitted reports it and applies it again on the next call, and the
// client is answered once it succeeds.
void test_failed_application_write_is_reported_and_retried(void**) {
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
    assert_true(index > applied);

    for (int attempt = 0; attempt < 2; ++attempt) {
        bool reported = false;
        try {
            processor.ProcessCommitted();
        } catch (const TApplicationWriteError& error) {
            reported = true;
            assert_int_equal(error.Index, index);
            assert_non_null(strstr(error.what(), "database is busy"));
        }
        assert_true(reported);
        assert_int_equal(rsm->LastAppliedIndex, index - 1);
        processor.ProcessWaiting();
        assert_true(replies.empty());
    }
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    assert_int_equal(rsm->Applied, 1);
    assert_int_equal(rsm->LastAppliedIndex, index);
    assert_int_equal(replies.size(), 1);
    assert_int_equal(replies[0].first, 21);
    assert_int_equal(replies[0].second, TCommandResponse::Success);
}

// Requests in flight to a healthy follower: a retry overtakes the original,
// and the replies come back newest first. Neither the original's late success
// nor a stale failure for it may lower the follower's MatchIndex or drop its
// commit acknowledgement.
void test_reordered_append_replies_keep_follower_progress(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    for (int i = 0; i < 3; ++i) (void)cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    auto& leader = *cluster.Nodes[0];
    auto& progress = *const_cast<TVolatileState*>(leader.GetVolatileState());
    const auto before = leader.GetState()->LastLogIndex;
    assert_int_equal(progress.MatchIndex.at(3), before);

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
        assert_true(bool(taken));
        return taken;
    };
    // Deliver a request to follower 3 and take its reply.
    auto replyFrom3 = [&](TMessageHolder<TMessage> request) {
        cluster.Packets.clear();
        cluster.Nodes[2]->Process(cluster.Now, request);
        assert_int_equal(cluster.Packets.size(), 1);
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
    assert_true(retry.Cast<TMessageEx>()->Seqno > original.Cast<TMessageEx>()->Seqno);
    assert_int_equal(original.Cast<TAppendEntriesRequest>()->PrevLogIndex, before);
    assert_int_equal(retry.Cast<TAppendEntriesRequest>()->PrevLogIndex, before);

    // The retry reaches the follower first; the original arrives late.
    auto retryReply = replyFrom3(retry);
    auto originalReply = replyFrom3(original);
    assert_true(retryReply.Cast<TAppendEntriesResponse>()->Success);
    assert_true(originalReply.Cast<TAppendEntriesResponse>()->Success);

    leader.Process(cluster.Now, retryReply);
    cluster.Packets.clear();
    assert_int_equal(progress.MatchIndex.at(3), last);
    const auto commitAck = progress.CommitAckIndex.at(3);

    // A stale failure for the original, as from before the follower caught up.
    auto stale = NewHoldedMessage(
        TMessageEx{.Src = 3, .Dst = 1, .Term = leader.GetState()->CurrentTerm,
            .Seqno = original.Cast<TMessageEx>()->Seqno},
        TAppendEntriesResponse{.MatchIndex = 0, .Success = false});
    for (auto reply : {TMessageHolder<TMessage>(stale), originalReply}) {
        leader.Process(cluster.Now, reply);
        cluster.Packets.clear();
        assert_int_equal(progress.MatchIndex.at(3), last);
        assert_int_equal(progress.NextIndex.at(3), last + 1);
        assert_int_equal(progress.CommitAckIndex.at(3), commitAck);
    }
}

// Default (flags 0) reads are a documented fast path, not linearizable: the
// leader answers without confirming it still leads. Leader 1 is cut off
// without ticking while nodes 2 and 3 elect node 2, which commits a later
// entry. A default read reaching node 1 before any other message is answered
// from node 1's older state. A consistent read in the same position waits for
// a quorum and fails once node 1 hears of the higher term.
void test_default_leader_read_is_stale_on_a_deposed_leader(void**) {
    TCluster cluster(3);
    cluster.Elect(1);
    cluster.Replicate(1);
    const auto oldLast = cluster.Nodes[0]->GetLastIndex();
    cluster.Isolated = {1};
    cluster.Elect(2);
    const auto latest = cluster.Nodes[1]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(2);
    assert_true(cluster.Nodes[1]->GetVolatileState()->CommitIndex >= latest);
    assert_true(latest > oldLast);
    cluster.Packets.clear();
    cluster.Isolated.clear();

    TReadClient client(cluster.Nodes[0]);
    client.Poll();
    assert_int_equal(cluster.Nodes[0]->CurrentStateName(), EState::LEADER);
    client.Read(11, TCommandRequest::ENone);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 11);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Success); // Stale: index 3 is committed.
    assert_int_equal(client.Rsm->LastAppliedIndex, oldLast);

    client.Read(12, TCommandRequest::EConsistent);
    client.Poll();
    assert_int_equal(client.Replies.size(), 1);
    cluster.RoundTrip(1, 2);
    client.Poll();
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 12);
    assert_true(client.Replies[1].Error != TCommandResponse::Success);
}

void test_even_cluster_partition_requires_majority(void**) {
    TCluster cluster(4);
    cluster.Elect(1);
    cluster.Replicate(1);
    auto previous = cluster.Nodes[0]->GetVolatileState()->CommitIndex;
    cluster.Isolated = {3, 4};
    auto index = cluster.Nodes[0]->Append(NewHoldedMessage<TLogEntry>());
    cluster.Replicate(1);
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, previous);
    assert_int_equal(cluster.Nodes[1]->GetVolatileState()->CommitIndex, previous);
    cluster.Isolated.clear();
    cluster.Replicate(1, true, true);
    for (auto& node : cluster.Nodes) assert_int_equal(node->GetVolatileState()->CommitIndex, index);
    cluster.AssertCommittedPrefix();
}
std::shared_ptr<TEchoRsm> RecoverApplication(const TEchoRsm& old) {
    auto recovered = std::make_shared<TEchoRsm>();
    recovered->Applied = old.Applied;
    recovered->LastAppliedIndex = old.LastAppliedIndex;
    return recovered;
}
void test_recovered_application_progress_is_not_rewound(void**) {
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
    assert_int_equal(recovered->LastAppliedIndex, original->LastAppliedIndex);
    cluster.Elect(1);
    processor.ProcessCommitted();
    processor.ProcessCommitted();
    assert_true(recovered->Applied == std::vector<std::string>{"once"});
}
void test_application_progress_never_decreases_on_lower_commit_input(void**) {
    TCluster cluster(1);
    cluster.Elect(1);
    auto recovered = std::make_shared<TEchoRsm>();
    recovered->LastAppliedIndex = 1;
    TRequestProcessor processor(cluster.Nodes[0], recovered, {});
    // Defensive check even if an embedder violates commit-index monotonicity.
    const_cast<TVolatileState*>(cluster.Nodes[0]->GetVolatileState())->CommitIndex = 0;
    processor.ProcessCommitted();
    assert_int_equal(recovered->LastAppliedIndex, 1);
}
void test_recovered_applied_prefix_is_protected_and_suffix_can_change(void**) {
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
    assert_int_equal(state->LogTerm(1), 2);
    assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 1);
    cluster.Nodes[0]->Process(cluster.Now, request(1, 2, "replacement"));
    processor.ProcessCommitted();
    assert_true(recovered->Applied == (std::vector<std::string>{"applied", "replacement"}));
    assert_int_equal(recovered->LastAppliedIndex, 2);
}
void test_application_ahead_of_recovered_log_is_rejected(void**) {
    TCluster cluster(1);
    for (const auto index : {uint64_t(1), UINT64_MAX}) {
        auto recovered = std::make_shared<TEchoRsm>();
        recovered->LastAppliedIndex = index;
        bool rejected = false;
        try { TRequestProcessor processor(cluster.Nodes[0], recovered, {}); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert_true(rejected);
        assert_true(recovered->LastAppliedIndex == index);
        assert_int_equal(cluster.Nodes[0]->GetVolatileState()->CommitIndex, 0);
        assert_int_equal(cluster.Nodes[0]->GetLastIndex(), 0);
    }
}
void test_cluster_restart_preserves_applied_history_and_rebuilds_volatile_application(void**) {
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
    assert_int_equal(cluster.Nodes[1]->CommitSeqno(), 0);
    cluster.Nodes[1]->Append(LogValue("second"));
    cluster.Replicate(2, true, true);
    cluster.Packets = std::move(delayed);
    cluster.Drain(true, true);
    cluster.Replicate(2, true, true);
    for (auto& processor : processors) { processor->ProcessCommitted(); processor->ProcessCommitted(); }
    for (const auto& rsm : recovered) {
        assert_true(rsm->Applied == (std::vector<std::string>{"first", "second"}));
        assert_int_equal(rsm->LastAppliedIndex, cluster.Nodes[1]->GetVolatileState()->CommitIndex);
    }
    cluster.AssertCommittedPrefix();
}

void test_generated_partition_restart_schedules_preserve_committed_application_history(void**) {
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
                assert_true(applications[i]->LastAppliedIndex <=
                    cluster.Nodes[i]->GetVolatileState()->CommitIndex);
                size_t applied = 0;
                for (uint64_t index = 1; index <= applications[i]->LastAppliedIndex; ++index) {
                    const auto entry = cluster.Nodes[i]->GetState()->Get(index);
                    if ((entry->Flags & TLogEntry::EConfiguration) || entry->Flags == TLogEntry::EStub ||
                        entry->Flags == TLogEntry::EIdempotencyControl || (entry->Flags & TLogEntry::EIdempotent))
                        continue;
                    assert_true(applied < applications[i]->Applied.size());
                    const std::string value(entry->Data, entry->Len - sizeof(TLogEntry));
                    assert_true(applications[i]->Applied[applied++] == value);
                }
                assert_int_equal(applied, applications[i]->Applied.size());
                for (size_t j = i + 1; j < applications.size(); ++j) {
                    const auto common = std::min(applications[i]->Applied.size(),
                        applications[j]->Applied.size());
                    for (uint64_t index = 0; index < common; ++index)
                        assert_true(applications[i]->Applied[index] == applications[j]->Applied[index]);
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
            assert_true(leader != 0);

            uint32_t isolated = 0;
            do { isolated = next() % nodeCount + 1; } while (isolated == leader);
            cluster.Isolated.insert(isolated);
            const auto value = std::to_string(seed) + "/" + std::to_string(wave);
            const auto proposed = cluster.Nodes[leader - 1]->Append(LogValue(value));
            cluster.Replicate(leader, next() & 1, next() % 3 == 0);
            for (auto& processor : processors) processor->ProcessCommitted();
            assert_true(cluster.Nodes[leader - 1]->GetVolatileState()->CommitIndex >= proposed);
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
                assert_true(application->Applied == applications.front()->Applied);
                assert_int_equal(application->LastAppliedIndex, applications.front()->LastAppliedIndex);
            }
        }
    }
}

}

// Exact-size reserve() on every batch would reallocate (and move) the whole log
// each time, making a growing log quadratic.
void test_batched_appends_grow_log_capacity_geometrically(void**) {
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
        assert_int_equal(state.LastLogIndex, 1024);
        assert_true(reallocations <= 16);
    }
}

// Many reads can be issued within one round trip. Their probes must not push
// every request a peer is still going to answer out of the correlation window.
void test_strong_read_burst_does_not_starve_acknowledgements(void**) {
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
        assert_true(leader->CommitSeqno() >= barriers.front());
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
        assert_true(leader->CommitSeqno() >= barriers.back());
    }
}

int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_leader_copy_counts_toward_quorum_only_when_durable),
        cmocka_unit_test(test_durable_follower_majority_commits_staged_leader_entry),
        cmocka_unit_test(test_sole_voter_commits_group_on_flush),
        cmocka_unit_test(test_direct_raft_users_stay_durable_on_append),
        cmocka_unit_test(test_follower_flushes_staged_entries_before_acknowledging),
        cmocka_unit_test(test_crashed_leader_loses_only_uncommitted_staged_entries),
        cmocka_unit_test(test_election_timeout_is_configurable),
        cmocka_unit_test(test_heartbeat_interval_is_configurable),
        cmocka_unit_test(test_rpc_timeout_is_configurable),
        cmocka_unit_test(test_invalid_timing_is_rejected),
        cmocka_unit_test(test_batched_appends_grow_log_capacity_geometrically),
        cmocka_unit_test(test_strong_read_burst_does_not_starve_acknowledgements),
        cmocka_unit_test(test_nonleader_proposal_rejection_preserves_store_and_input),
        cmocka_unit_test(test_mutating_proposal_after_append_cannot_change_committed_command),
        cmocka_unit_test(test_follower_proposal_cannot_diverge_same_term_committed_command),
        cmocka_unit_test(test_recovered_application_progress_is_not_rewound),
        cmocka_unit_test(test_application_progress_never_decreases_on_lower_commit_input),
        cmocka_unit_test(test_recovered_applied_prefix_is_protected_and_suffix_can_change),
        cmocka_unit_test(test_application_ahead_of_recovered_log_is_rejected),
        cmocka_unit_test(test_cluster_restart_preserves_applied_history_and_rebuilds_volatile_application),
        cmocka_unit_test(test_generated_partition_restart_schedules_preserve_committed_application_history),
        cmocka_unit_test(test_majority_all_cluster_sizes),
        cmocka_unit_test(test_read_fifo),
        cmocka_unit_test(test_strong_read_fifo),
        cmocka_unit_test(test_write_fifo),
        cmocka_unit_test(test_partial_write_completion),
        cmocka_unit_test(test_loss_reorder_duplicate_and_recovery),
        cmocka_unit_test(test_partition_leader_replacement_and_heal),
        cmocka_unit_test(test_stale_isolated_candidate_cannot_raise_live_voter_terms),
        cmocka_unit_test(test_even_cluster_partition_requires_majority),
        cmocka_unit_test(test_default_leader_read_is_stale_on_a_deposed_leader),
        cmocka_unit_test(test_reordered_append_replies_keep_follower_progress),
        cmocka_unit_test(test_refused_append_entries_is_not_recorded_as_sent),
        cmocka_unit_test(test_replicate_window_sends_batches_without_waiting),
        cmocka_unit_test(test_rejection_in_a_window_backs_off_once),
        cmocka_unit_test(test_partial_pipelined_batch_waits_out_the_hold),
        cmocka_unit_test(test_rejection_sent_after_a_backoff_is_not_stale),
        cmocka_unit_test(test_failed_application_write_is_reported_and_retried),
        cmocka_unit_test(test_follower_restarted_without_storage_catches_up),
        cmocka_unit_test(test_refused_entries_do_not_reset_follower_progress),
        cmocka_unit_test(test_strong_reads_require_fresh_majority_in_all_cluster_sizes),
        cmocka_unit_test(test_stale_leader_with_one_follower_cannot_serve_strong_read),
        cmocka_unit_test(test_new_read_cannot_reuse_previous_read_quorum),
        cmocka_unit_test(test_ready_read_is_cancelled_on_leadership_change),
        cmocka_unit_test(test_consistent_flag_takes_precedence_over_stale),
        cmocka_unit_test(test_delayed_pre_read_replies_cannot_confirm_new_read),
        cmocka_unit_test(test_new_leader_waits_for_current_term_commit_and_application),
        cmocka_unit_test(test_old_term_read_is_rejected_after_reelection),
        cmocka_unit_test(test_replaced_write_never_receives_another_commands_reply),
        cmocka_unit_test(test_stepdown_rejects_write_without_waiting_for_application),
        cmocka_unit_test(test_pending_write_admission_is_bounded_and_released_on_completion_or_disconnect),
        cmocka_unit_test(test_pending_write_deadline_releases_admission_but_does_not_cancel_log_entry),
        cmocka_unit_test(test_write_deadline_releases_already_cached_application_reply),
        cmocka_unit_test(test_deadlines_expire_local_reads_and_leader_waiters),
        cmocka_unit_test(test_deadline_expires_strong_read_waiting_for_quorum),
        cmocka_unit_test(test_deadlines_cover_slow_validation_preparation_and_read_callbacks),
        cmocka_unit_test(test_leader_expires_after_losing_fresh_voter_quorum),
        cmocka_unit_test(test_leader_expiration_uses_configured_timeout),
        cmocka_unit_test(test_leader_initial_expiration_uses_configured_timeout),
        cmocka_unit_test(test_invalid_leadership_expiration_is_rejected),
        cmocka_unit_test(test_uncommitted_log_budget_survives_disconnect_and_releases_after_commit),
        cmocka_unit_test(test_raising_log_capacity_resumes_current_term_commit),
        cmocka_unit_test(test_follower_rejects_append_batch_that_exceeds_uncommitted_log_budget),
        cmocka_unit_test(test_follower_log_budget_counts_only_post_commit_suffix),
        cmocka_unit_test(test_follower_log_budget_is_reclaimed_when_leader_replaces_uncommitted_suffix),
        cmocka_unit_test(test_pending_request_byte_admission_covers_leader_wait_queue),
        cmocka_unit_test(test_cached_write_reply_budget_returns_unknown_outcome),
        cmocka_unit_test(test_committed_but_unanswered_write_has_unknown_outcome_on_stepdown),
        cmocka_unit_test(test_old_write_is_rejected_after_unobserved_reelection),
        cmocka_unit_test(test_default_read_of_lost_tail_is_rejected_on_stepdown),
        cmocka_unit_test(test_request_waiting_for_leader_runs_when_local_node_is_elected),
        cmocka_unit_test(test_disconnect_removes_local_write_and_read_waiters),
        cmocka_unit_test(test_disconnect_removes_requests_waiting_for_leader),
        cmocka_unit_test(test_disconnect_releases_cached_write_reply),
        cmocka_unit_test(test_follower_application_does_not_retain_unused_replies),
        cmocka_unit_test(test_write_replaced_by_noop_is_rejected_without_application_reply),
        cmocka_unit_test(test_stale_read_does_not_wait_for_uncommitted_tail),
        cmocka_unit_test(test_forwarded_write_and_strong_read_complete_through_real_raft),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
