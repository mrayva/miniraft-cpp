#include <chrono>
#include <coroutine>
#include <cstdint>
#include <iostream>
#include <memory>
#include <functional>

#include <miniraft/messages.h>
#include <miniraft/raft.h>
#include <miniraft/timesource.h>
#include <miniraft/persist.h>

#include <cstring>
#include <gtest/gtest.h>

namespace {

using OnSendFunc = const std::function<void(TMessageHolder<TMessage>)>;

class TFakeNode: public INode {
public:
    TFakeNode(const OnSendFunc& sendFunc = {})
        : SendFunc(sendFunc)
    { }

    void Send(TMessageHolder<TMessage> message) override {
        if (SendFunc) {
            SendFunc(std::move(message));
        }
    }

    void Drain() override { }

private:
    OnSendFunc SendFunc;
};

class TFakeTimeSource: public ITimeSource {
public:
    TFakeTimeSource()
        : T(std::chrono::steady_clock::now())
    { }

    ITimeSource::Time Now() override {
        return T;
    }

    template<typename A, typename B>
    void Advance(std::chrono::duration<A, B> duration) {
        T += duration;
    }

private:
    ITimeSource::Time T;
};

std::shared_ptr<TRaft> MakeRaft(
    const OnSendFunc& sendFunc = {},
    int count = 3,
    TState st = {})
{
    TNodeDict nodes;
    for (int i = 2; i <= count; i++) {
        nodes[i] = std::make_shared<TFakeNode>(sendFunc);
    }
    std::shared_ptr<IState> state = std::make_shared<TState>(st);
    return std::make_shared<TRaft>(std::move(state), 1, nodes);
}

struct TCountingAppendState: TState {
    size_t AppendCalls = 0;
    size_t AppendBatchAndCommitCalls = 0;

    void Append(TMessageHolder<TLogEntry> entry) override {
        ++AppendCalls;
        TState::Append(std::move(entry));
    }

    void AppendBatchAndCommit(
            const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override {
        ++AppendBatchAndCommitCalls;
        TState::AppendBatchAndCommit(entries, commitIndex);
    }
};

template<typename T=TMessage>
std::vector<TMessageHolder<T>> MakeLog(const std::vector<uint64_t>& terms) {
    std::vector<TMessageHolder<T>> entries;
    for (auto term : terms) {
        auto mes = NewHoldedMessage<TLogEntry>();
        mes->Term = term;
        entries.push_back(mes);
    }
    return entries;
}

template<typename T>
void SetPayload(TMessageHolder<T>& dst, const std::vector<TMessageHolder<TMessage>>& payload) {
    dst.InitPayload(payload.size());
    for (uint32_t i = 0; i < payload.size(); ++i) {
        dst.Payload[i] = payload[i];
    }
}

void assert_terms(const std::vector<TMessageHolder<TLogEntry>>& log, const std::vector<uint64_t>& terms)
{
    ASSERT_EQ(log.size(), terms.size());
    for (size_t i = 0; i < log.size(); i++) {
        ASSERT_EQ(log[i]->Term, terms[i]);
    }
}

template<typename T>
void assert_message_equal(TMessageHolder<TMessage> m1, const T& m2) {
    auto mm = m1.Maybe<T>();
    assert(mm);
    auto m = mm.Cast();
    if (memcmp(m.Mes, &m2, sizeof(T)) != 0) {
        const char* p1 = (const char*)m.Mes;
        const char* p2 = (const char*)&m2;
        ASSERT_EQ(0, std::memcmp(p1, p2, sizeof(m2)));
    }
}

} // namespace {

TEST(Raft, empty) {

}

TEST(Raft, message_create) {
    auto mes = NewHoldedMessage<TMessage>(0, 8);
    ASSERT_TRUE(mes->Len == 8);
    ASSERT_TRUE(mes->Type == 0);
}

TEST(Raft, message_cast) {
    TMessageHolder<TMessage> mes = NewHoldedMessage(TLogEntry{});
    auto casted = mes.Cast<TLogEntry>();
    ASSERT_TRUE(mes.RawData == casted.RawData);
    ASSERT_TRUE(mes->Len == casted->Len);

    auto casted2 = mes.Maybe<TRequestVoteRequest>();
    ASSERT_FALSE(casted2);

    auto maybeCasted = mes.Maybe<TLogEntry>();
    ASSERT_TRUE(maybeCasted);
    auto casted3 = maybeCasted.Cast();
    ASSERT_TRUE(mes.RawData == casted3.RawData);
    ASSERT_TRUE(mes->Len == casted3->Len);
}

TEST(Raft, initial) {
    auto raft = MakeRaft();
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
}

TEST(Raft, numbers) {
    auto raft = MakeRaft({}, 3);
    ASSERT_EQ(raft->GetMinVotes(), 2);
    ASSERT_EQ(raft->GetNservers(), 3);
    ASSERT_EQ(raft->GetNpeers(), 2);

    raft = MakeRaft({}, 2);
    ASSERT_EQ(raft->GetMinVotes(), 2);
    ASSERT_EQ(raft->GetNservers(), 2);
    ASSERT_EQ(raft->GetNpeers(), 1);

    raft = MakeRaft({}, 1);
    ASSERT_EQ(raft->GetMinVotes(), 1);
    ASSERT_EQ(raft->GetNservers(), 1);
    ASSERT_EQ(raft->GetNpeers(), 0);

    raft = MakeRaft({}, 5);
    ASSERT_EQ(raft->GetMinVotes(), 3);
    ASSERT_EQ(raft->GetNservers(), 5);
    ASSERT_EQ(raft->GetNpeers(), 4);

    raft = MakeRaft({}, 10);
    ASSERT_EQ(raft->GetMinVotes(), 6);
    ASSERT_EQ(raft->GetNservers(), 10);
    ASSERT_EQ(raft->GetNpeers(), 9);
}

TEST(Raft, become) {
    auto raft = MakeRaft();
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
    raft->Become(EState::CANDIDATE);
    ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
}

TEST(Raft, become_same_func) {
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft({}, 3);
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::FOLLOWER);
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
}

TEST(Raft, follower_to_candidate_on_timeout) {
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft({}, 3);
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->ProcessTimeout(ts->Now());
    ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
}

TEST(Raft, follower_append_entries_small_term) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 0,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 0,
        .PrevLogTerm = 0,
        .LeaderCommit = 0,
        .LeaderId = 2,
        .Nentries = 0,
    });
    raft->Process(ts->Now(), mes);

    ASSERT_TRUE(messages.size() == 1);
    auto maybeReply = messages[0].Maybe<TAppendEntriesResponse>();
    ASSERT_TRUE(maybeReply);
    auto reply = maybeReply.Cast();
    ASSERT_TRUE(reply->Dst == 2);
    ASSERT_FALSE(reply->Success);
}

TEST(Raft, stale_append_entries_does_not_postpone_election) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    // Start a pre-vote without persisting a new term.
    raft->ProcessTimeout(ts->Now());
    ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
    auto term = raft->GetState()->CurrentTerm;
    auto electionDue = raft->GetVolatileState()->ElectionDue;
    ASSERT_TRUE(electionDue > ts->Now());

    // a stale leader keeps sending append entries with an outdated term
    for (int i = 0; i < 10; i++) {
        ts->Advance(std::chrono::milliseconds(100));
        auto mes = NewHoldedMessage(TMessageEx {
            .Src = 2,
            .Dst = 1,
            .Term = term - 1,
        }, TAppendEntriesRequest {
            .PrevLogIndex = 0,
            .PrevLogTerm = 0,
            .LeaderCommit = 0,
            .LeaderId = 2,
            .Nentries = 0,
        });
        raft->Process(ts->Now(), mes);
        raft->ProcessTimeout(ts->Now());
        ASSERT_TRUE(raft->GetVolatileState()->ElectionDue == electionDue);
        ASSERT_EQ(raft->GetState()->CurrentTerm, term);
    }

    // the original deadline starts another pre-vote round; it still does not
    // persist a term without a voter quorum.
    ts->Advance(std::chrono::duration_cast<std::chrono::milliseconds>(electionDue - ts->Now()));
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->CurrentTerm, term);
    ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
}

TEST(Raft, follower_append_entries_7a) {
    // leader: 1,1,1,4,4,5,5,6,6,6
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3, TState{
        /*.CurrentTerm =*/ 6,
        /*.VotedFor =*/ 2,
        /*.Log =*/ MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6})
    });
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 6,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 9,
        .PrevLogTerm = 6,
        .LeaderCommit = 9,
        .LeaderId = 2,
        .Nentries = 1,
    });
    SetPayload(mes, MakeLog({6}));
    raft->Process(ts->Now(), mes);
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    ASSERT_TRUE(last->Success);
    ASSERT_EQ(last->MatchIndex, 10);
    ASSERT_TRUE(raft->GetState()->LastLogIndex == 10);
}

// A store whose appends become durable only when the test says so.
struct TLaggingState : TState {
    explicit TLaggingState(const TState& state) : TState(state) {}
    uint64_t Ticket = 0, Durable = 0;
    void Commit() override { TState::Commit(); ++Ticket; }
    void Append(TMessageHolder<TLogEntry> entry) override { TState::Append(std::move(entry)); ++Ticket; }
    void AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries) override {
        TState::AppendBatch(entries); ++Ticket;
    }
    void AppendBatchAndCommit(const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override {
        TState::AppendBatchAndCommit(entries, commitIndex); ++Ticket;
    }
    void ReplaceSuffixAndAppendBatch(uint64_t firstIndex,
            const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override {
        TState::ReplaceSuffixAndAppendBatch(firstIndex, entries, commitIndex); ++Ticket;
    }
    bool PublishesAsynchronously() const override { return true; }
    uint64_t MutationTicket() const override { return Ticket; }
    uint64_t DurableTicket() const override { return Durable; }
};

// A rejection needs nothing durable, but it must not overtake a success that
// waits for its entries: the leader would rewind for the rejection and then
// drop the success as stale.
TEST(Raft, follower_rejection_waits_behind_held_success) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto state = std::make_shared<TLaggingState>(TState{
        /*.CurrentTerm =*/ 6,
        /*.VotedFor =*/ 2,
        /*.Log =*/ MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6})
    });
    state->Durable = state->Ticket;
    TNodeDict nodes;
    for (int i = 2; i <= 3; i++) nodes[i] = std::make_shared<TFakeNode>(onSend);
    auto raft = std::make_shared<TRaft>(state, 1, nodes);
    auto request = [](uint64_t prevIndex, uint64_t seqno, int entries) {
        return NewHoldedMessage(TMessageEx {.Src = 2, .Dst = 1, .Term = 6, .Seqno = seqno},
            TAppendEntriesRequest {
                .PrevLogIndex = prevIndex,
                .PrevLogTerm = 6,
                .LeaderCommit = 9,
                .LeaderId = 2,
                .Nentries = uint32_t(entries),
            });
    };
    auto append = request(9, 1, 1);
    SetPayload(append, MakeLog({6}));
    raft->Process(ts->Now(), append);
    ASSERT_EQ(raft->GetState()->LastLogIndex, 10);
    ASSERT_EQ(messages.size(), 0);   // The success waits for entry 10.

    raft->Process(ts->Now(), request(20, 2, 0));  // Index 20 is missing: rejected.
    ASSERT_EQ(messages.size(), 0);   // Held behind the success.
    ASSERT_EQ(raft->PendingDurableMessages(), 2);

    state->Durable = state->Ticket;
    raft->ReleaseDurableMessages();
    ASSERT_EQ(messages.size(), 2);
    auto first = messages[0].Cast<TAppendEntriesResponse>();
    auto second = messages[1].Cast<TAppendEntriesResponse>();
    ASSERT_TRUE(first->Success);
    ASSERT_EQ(first->MatchIndex, 10);
    ASSERT_FALSE(second->Success);
    ASSERT_EQ(second->Seqno, 2);

    // With nothing held, a rejection goes out at once.
    messages.clear();
    raft->Process(ts->Now(), request(30, 3, 0));
    ASSERT_EQ(messages.size(), 1);
    ASSERT_FALSE(messages[0].Cast<TAppendEntriesResponse>()->Success);
}

TEST(Raft, follower_append_entries_7b) {
    // leader: 1,1,1,4,4,5,5,6,6,6
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3, TState{
        /*.CurrentTerm =*/ 6,
        /*.VotedFor =*/ 2,
        /*.Log =*/ MakeLog<TLogEntry>({1,1,1,4})
    });
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 6,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 4,
        .PrevLogTerm = 4,
        .LeaderCommit = 9,
        .LeaderId = 2,
        .Nentries = 6,
    });
    SetPayload(mes, MakeLog({4,5,5,6,6,6}));
    raft->Process(ts->Now(), mes);
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    ASSERT_TRUE(last->Success);
    ASSERT_EQ(last->MatchIndex, 10);
    ASSERT_TRUE(raft->GetState()->LastLogIndex == 10);
}

TEST(Raft, follower_append_entries_7c) {
    // leader: 1,1,1,4,4,5,5,6,6,6
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3, TState{
        /*.CurrentTerm =*/ 6,
        /*.VotedFor =*/ 2,
        /*.Log =*/ MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6,6,6})
    });
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 6,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 9,
        .PrevLogTerm = 6,
        .LeaderCommit = 9,
        .LeaderId = 2,
        .Nentries = 1,
    });
    SetPayload(mes, MakeLog({6}));
    raft->Process(ts->Now(), mes);
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    ASSERT_TRUE(last->Success);
    ASSERT_EQ(last->MatchIndex, 10);
    ASSERT_TRUE(raft->GetState()->LastLogIndex == 11);
}

TEST(Raft, follower_append_entries_7f) {
    // leader: 1,1,1,4,4,5,5,6,6,6
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3, TState{
        /*.CurrentTerm =*/ 3,
        /*.VotedFor =*/ 2,
        /*.Log =*/ MakeLog<TLogEntry>({1,1,1,2,2,2,3,3,3,3,3})
    });
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 8,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 3,
        .PrevLogTerm = 1,
        .LeaderCommit = 9,
        .LeaderId = 2,
        .Nentries = 7,
    });
    SetPayload(mes, MakeLog({4,4,5,5,6,6,6}));
    raft->Process(ts->Now(), mes);
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    ASSERT_TRUE(last->Success);
    ASSERT_EQ(last->MatchIndex, 10);
    ASSERT_TRUE(raft->GetState()->LastLogIndex == 10);
    assert_terms(std::static_pointer_cast<TState>(raft->GetState())->Log, {1,1,1,4,4,5,5,6,6,6});
}

TEST(Raft, follower_append_entries_empty_to_empty_log) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    auto mes = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 1,
    }, TAppendEntriesRequest {
        .PrevLogIndex = 0,
        .PrevLogTerm = 0,
        .LeaderCommit = 0,
        .LeaderId = 2,
        .Nentries = 0,
    });
    raft->Process(ts->Now(), mes);
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    ASSERT_EQ(last->Dst, 2);
    ASSERT_TRUE(last->Success);
    ASSERT_EQ(last->MatchIndex, 0);
}

TEST(Raft, candidate_initiate_election) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    ts->Advance(std::chrono::milliseconds(10000));
    auto term = raft->GetState()->CurrentTerm;
    raft->Become(EState::CANDIDATE);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->CurrentTerm, term);
    ASSERT_EQ(raft->GetState()->VotedFor, 0);
    ASSERT_EQ(messages.size(), 2);
    auto preVote = NewHoldedMessage(TMessageEx {
        .Src = 1,
        .Dst = 0,
        .Term = term,
        .Seqno = messages[0].Cast<TMessageEx>()->Seqno,
    }, TPreVoteRequest {
        .ProspectiveTerm = term+1,
        .LastLogIndex = 0,
        .LastLogTerm = 0,
        .CandidateId = raft->GetId(),
        .Padding = TPreVoteRequest::JointConsensusCapable,
    });
    messages[0].Cast<TMessageEx>()->Dst = 0;
    assert_message_equal(messages[0], *preVote.Mes);
    messages[1].Cast<TMessageEx>()->Dst = 0;
    assert_message_equal(messages[1], *preVote.Mes);

    raft->Process(ts->Now(), NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = term,
            .Seqno = messages[0].Cast<TMessageEx>()->Seqno},
        TPreVoteResponse{.ProspectiveTerm = term+1, .VoteGranted = 1}));
    ASSERT_TRUE(raft->GetVolatileState()->PreVoting);
    ASSERT_TRUE(raft->GetVolatileState()->Votes.contains(2));
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->CurrentTerm, term+1);
    ASSERT_EQ(raft->GetState()->VotedFor, 1);
    ASSERT_EQ(messages.size(), 4);
    auto vote = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 0, .Term = term+1},
        TRequestVoteRequest{.LastLogIndex = 0, .LastLogTerm = 0, .CandidateId = 1,
            .Padding = TRequestVoteRequest::JointConsensusCapable});
    for (size_t i = 2; i < messages.size(); ++i) {
        messages[i].Cast<TMessageEx>()->Dst = 0;
        assert_message_equal(messages[i], *vote.Mes);
    }
}

TEST(Raft, stale_pre_vote_response_cannot_authorize_retry_campaign) {
    auto ts = std::make_shared<TFakeTimeSource>();
    std::vector<TMessageHolder<TMessage>> messages;
    auto raft = MakeRaft([&](auto message) { messages.emplace_back(std::move(message)); }, 3);
    ts->Advance(std::chrono::seconds(10));
    raft->ProcessTimeout(ts->Now());
    const auto firstSeqno = raft->GetVolatileState()->PreVoteSeqno;
    const auto prospectiveTerm = raft->GetVolatileState()->PreVoteTerm;
    ASSERT_TRUE(firstSeqno != 0);

    const_cast<TVolatileState*>(raft->GetVolatileState())->ElectionDue = ts->Now();
    ts->Advance(std::chrono::milliseconds(1));
    raft->ProcessTimeout(ts->Now());
    const auto retrySeqno = raft->GetVolatileState()->PreVoteSeqno;
    ASSERT_TRUE(retrySeqno != firstSeqno);
    raft->Process(ts->Now(), NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm, .Seqno = firstSeqno},
        TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
    ASSERT_FALSE(raft->GetVolatileState()->Votes.contains(2));
    raft->Process(ts->Now(), NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm, .Seqno = retrySeqno},
        TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
    ASSERT_TRUE(raft->GetVolatileState()->Votes.contains(2));
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->CurrentTerm, prospectiveTerm);
}

TEST(Raft, candidate_vote_request_small_term) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };

    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    auto req = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 0,
    }, TRequestVoteRequest {
        .LastLogIndex = 0,
        .LastLogTerm = 0,
        .CandidateId = 2,
    });
    raft->Process(ts->Now(), std::move(req));
    auto res = NewHoldedMessage(TMessageEx {
        .Src = 1,
        .Dst = 2,
        .Term = raft->GetState()->CurrentTerm,
    }, TRequestVoteResponse {
        .VoteGranted = false,
    });
    ASSERT_EQ(messages.size(), 1);
    assert_message_equal(messages[0], *res.Mes);
    ASSERT_EQ(raft->GetState()->CurrentTerm, 1);
}

TEST(Raft, candidate_vote_request_ok_term) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };

    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    auto req = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 1,
    }, TRequestVoteRequest {
        .LastLogIndex = 1,
        .LastLogTerm = 1,
        .CandidateId = 2,
    });
    raft->Process(ts->Now(), std::move(req));
    auto res = NewHoldedMessage(TMessageEx {
        .Src = 1,
        .Dst = 2,
        .Term = raft->GetState()->CurrentTerm,
    }, TRequestVoteResponse {
        .VoteGranted = true,
    });
    ASSERT_EQ(messages.size(), 1);
    assert_message_equal(messages[0], *res.Mes);
    ASSERT_EQ(raft->GetState()->CurrentTerm, 1);
}

TEST(Raft, candidate_vote_request_big) {
    auto raft = MakeRaft();
    auto ts = std::make_shared<TFakeTimeSource>();
    raft->Become(EState::CANDIDATE);
    auto req = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 3,
    }, TRequestVoteRequest {
        .LastLogIndex = 1,
        .LastLogTerm = 1,
        .CandidateId = 2,
    });
    raft->Process(ts->Now(), req);
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
}

TEST(Raft, candidate_vote_after_start) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    ASSERT_TRUE(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::CANDIDATE);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->VotedFor, 0);
    ASSERT_EQ(raft->GetState()->CurrentTerm, 1);
    raft->Process(ts->Now(), NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 1,
            .Seqno = raft->GetVolatileState()->PreVoteSeqno},
        TPreVoteResponse{.ProspectiveTerm = 2, .VoteGranted = 1}));
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->GetState()->VotedFor, 1);
    ASSERT_EQ(raft->GetState()->CurrentTerm, 2);
    auto req = NewHoldedMessage(TMessageEx {
        .Src = 2,
        .Dst = 1,
        .Term = 2,
    }, TRequestVoteRequest {
        .LastLogIndex = 1,
        .LastLogTerm = 1,
        .CandidateId = 2,
    });
    raft->Process(ts->Now(), req);
    auto last = messages.back().Cast<TRequestVoteResponse>();
    ASSERT_EQ(last->VoteGranted, false);

    // request with higher term => follower
    req = NewHoldedMessage(TMessageEx {
        .Src = 3,
        .Dst = 1,
        .Term = 3,
    }, TRequestVoteRequest {
        .LastLogIndex = 1,
        .LastLogTerm = 1,
        .CandidateId = 3,
    });
    raft->Process(ts->Now(), req);
    last = messages.back().Cast<TRequestVoteResponse>();
    ASSERT_EQ(raft->GetState()->VotedFor, 3);
    ASSERT_EQ(last->VoteGranted, true);
}

TEST(Raft, election_5_nodes) {
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft({}, 5);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::CANDIDATE);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->ProcessTimeout(ts->Now());
    auto preVote = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 1,
            .Seqno = raft->GetVolatileState()->PreVoteSeqno},
        TPreVoteResponse{.ProspectiveTerm = 2, .VoteGranted = 1});
    raft->Process(ts->Now(), preVote);
    preVote->Src = 3;
    raft->Process(ts->Now(), preVote);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->CurrentStateName(), EState::CANDIDATE);
    auto vote = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TRequestVoteResponse{.VoteGranted = 1});
    raft->Process(ts->Now(), vote);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->CurrentStateName(), EState::CANDIDATE);
    vote->Src = 4;
    raft->Process(ts->Now(), vote);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(raft->CurrentStateName(), EState::LEADER);
}

TEST(Raft, commit_advance) {
    auto state = TState {
        /*.CurrentTerm =*/ 1,
        0,
        /*.Log =*/ MakeLog<TLogEntry>({1})
    };
    const std::vector<uint32_t> three{1, 2, 3}, five{1, 2, 3, 4, 5};

    // Node 1 leads; its own durable copy counts.
    auto s = TVolatileState {
        .MatchIndex = {{2, 1}}
    };

    auto s1 = TVolatileState(s).CommitAdvance(three, 1, state);
    ASSERT_EQ(s1.CommitIndex, 1);
    s1 = TVolatileState(s).CommitAdvance(five, 1, state);
    ASSERT_EQ(s1.CommitIndex, 0);

    s = TVolatileState {
        .MatchIndex = {{2, 1}, {3, 2}}
    };
    auto add = MakeLog<TLogEntry>({1});
    for (auto& entry : add) {
        state.Append(entry);
    }
    s1 = TVolatileState(s).CommitAdvance(three, 1, state);
    ASSERT_EQ(s1.CommitIndex, 2);
    s1 = TVolatileState(s).CommitAdvance(five, 1, state);
    ASSERT_EQ(s1.CommitIndex, 1);

    // A learner's copy (node 4) does not count toward the voters' quorum.
    s = TVolatileState {
        .MatchIndex = {{2, 0}, {3, 0}, {4, 2}}
    };
    s1 = TVolatileState(s).CommitAdvance(three, 1, state);
    ASSERT_EQ(s1.CommitIndex, 0);
}

TEST(Raft, commit_advance_wrong_term) {
    auto state = TState {
        /*.CurrentTerm =*/ 2,
        0,
        /*.Log =*/ MakeLog<TLogEntry>({1,1})
    };
    auto s = TVolatileState {
        .MatchIndex = {{2, 1}, {3, 2}}
    };
    auto s1 = TVolatileState(s).CommitAdvance(std::vector<uint32_t>{1, 2, 3}, 1, state);
    ASSERT_EQ(s1.CommitIndex, 0);
}

TEST(Raft, single_voter_proposal_publishes_append_and_commit_together) {
    auto singleState = std::make_shared<TCountingAppendState>();
    auto singleRaft = std::make_shared<TRaft>(singleState, 1, TNodeDict{});
    singleRaft->Become(EState::LEADER);
    ASSERT_EQ(singleRaft->Append(NewHoldedMessage<TLogEntry>()), 1);
    ASSERT_EQ(singleState->AppendBatchAndCommitCalls, 1);
    ASSERT_EQ(singleState->CommitIndex, 1);
    ASSERT_EQ(singleRaft->GetVolatileState()->CommitIndex, 1);

    auto multiState = std::make_shared<TCountingAppendState>();
    TNodeDict peers {{2, std::make_shared<TFakeNode>()}};
    auto multiRaft = std::make_shared<TRaft>(multiState, 1, peers);
    multiRaft->Become(EState::LEADER);
    ASSERT_EQ(multiRaft->Append(NewHoldedMessage<TLogEntry>()), 1);
    ASSERT_EQ(multiState->AppendBatchAndCommitCalls, 0);
    ASSERT_EQ(multiState->AppendCalls, 1);
    ASSERT_EQ(multiState->CommitIndex, 0);
    ASSERT_EQ(multiRaft->GetVolatileState()->CommitIndex, 0);
}

TEST(Raft, leader_heartbeat) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::LEADER);
    raft->ProcessTimeout(ts->Now());
    ASSERT_EQ(messages.size(), 2);
    auto maybeReq0 = messages[0].Maybe<TAppendEntriesRequest>();
    auto maybeReq1 = messages[1].Maybe<TAppendEntriesRequest>();
    ASSERT_TRUE(maybeReq0);
    ASSERT_TRUE(maybeReq1);
    auto req0 = maybeReq0.Cast();
    auto req1 = maybeReq1.Cast();
    ASSERT_EQ(req0->Src, 1);
    ASSERT_EQ(req1->Src, 1);
    ASSERT_TRUE((req0->Dst == 2 && req1->Dst == 3) || (req0->Dst == 3 && req1->Dst == 2));
    ASSERT_EQ(req0->Nentries, 0);
    ASSERT_EQ(req1->Nentries, 0);
}

namespace {

TRaft::TLogLimits LeaseLimits() {
    TRaft::TLogLimits limits;
    limits.LeaderLease = true;
    return limits;
}

bool GrantsPreVote(TRaft& raft, ITimeSource::Time at, std::deque<TMessageHolder<TMessage>>& queue) {
    const auto& state = *raft.GetState();
    raft.Process(at, NewHoldedMessage(
        TMessageEx{.Src = 3, .Dst = raft.GetId(), .Term = state.CurrentTerm, .Seqno = 77},
        TPreVoteRequest{.ProspectiveTerm = state.CurrentTerm + 1,
            .LastLogIndex = state.LastLogIndex, .LastLogTerm = state.LogTerm(), .CandidateId = 3}));
    EXPECT_FALSE(queue.empty());
    if (queue.empty()) return false;
    auto response = std::move(queue.back());
    queue.clear();
    return bool(response.Cast<TPreVoteResponse>()->VoteGranted);
}

// Three nodes with TLogLimits::LeaderLease; node 1 leads and every message
// has been delivered.
struct TLeaseCluster {
    std::deque<TMessageHolder<TMessage>> Queue;
    std::map<uint32_t, std::shared_ptr<TRaft>> Rafts;
    ITimeSource::Time Now = ITimeSource::Time{} + std::chrono::seconds(20);

    TLeaseCluster() {
        auto send = [this](TMessageHolder<TMessage> message) { Queue.push_back(std::move(message)); };
        for (uint32_t id : {1u, 2u, 3u}) {
            TNodeDict peers;
            for (uint32_t peer : {1u, 2u, 3u})
                if (peer != id) peers[peer] = std::make_shared<TFakeNode>(send);
            Rafts[id] = std::make_shared<TRaft>(std::make_shared<TState>(), id, peers,
                std::vector<uint32_t>{}, LeaseLimits());
        }
        // The followers start refusing pre-votes, so the first campaign fails.
        Rafts[1]->ProcessTimeout(Now);
        DeliverAll();
        Now += 3 * TTimeout::Election;
        for (int i = 0; i < 8; ++i) { Rafts[1]->ProcessTimeout(Now); DeliverAll(); }
    }

    void DeliverAll() {
        while (!Queue.empty()) {
            auto message = std::move(Queue.front());
            Queue.pop_front();
            Rafts.at(message.Cast<TMessageEx>()->Dst)->Process(Now, std::move(message));
        }
    }
};

} // namespace

// A restarted node no longer knows when it last heard from a leader, and a
// lease that leader reported may count on it refusing pre-votes.
TEST(Raft, leader_lease_refuses_pre_votes_for_one_election_timeout_after_start) {
    std::deque<TMessageHolder<TMessage>> queue;
    auto send = [&](TMessageHolder<TMessage> message) { queue.push_back(std::move(message)); };
    TNodeDict peers{{2, std::make_shared<TFakeNode>(send)}, {3, std::make_shared<TFakeNode>(send)}};
    const auto start = ITimeSource::Time{} + std::chrono::seconds(20);

    TRaft leased(std::make_shared<TState>(), 1u, peers, {}, LeaseLimits());
    EXPECT_FALSE(GrantsPreVote(leased, start, queue));
    EXPECT_FALSE(GrantsPreVote(leased, start + TTimeout::Election - std::chrono::milliseconds(1), queue));
    EXPECT_TRUE(GrantsPreVote(leased, start + TTimeout::Election, queue));

    TRaft plain(std::make_shared<TState>(), 1u, peers);
    EXPECT_TRUE(GrantsPreVote(plain, start, queue));
}

// The lease runs from when the leader sent what a quorum answered, not from
// when the answers arrived; followers report none.
TEST(Raft, leader_lease_counts_from_the_quorum_send_time) {
    TLeaseCluster cluster;
    auto& leader = *cluster.Rafts[1];
    ASSERT_EQ(leader.CurrentStateName(), EState::LEADER);
    const auto election = std::chrono::duration_cast<std::chrono::milliseconds>(TTimeout::Election);
    EXPECT_EQ(leader.IssueLeaderLease(cluster.Now), election);
    EXPECT_EQ(cluster.Rafts[2]->IssueLeaderLease(cluster.Now), std::chrono::milliseconds::zero());

    // Answers sent now but delivered 300 ms later still count from now.
    const auto sent = cluster.Now + std::chrono::milliseconds(100);
    cluster.Now = sent;
    leader.ProcessTimeout(sent);
    cluster.DeliverAll();
    leader.ApproveRead();
    std::deque<TMessageHolder<TMessage>> requests;
    requests.swap(cluster.Queue);
    cluster.Now = sent + std::chrono::milliseconds(300);
    for (auto& request : requests)
        cluster.Rafts.at(request.Cast<TMessageEx>()->Dst)->Process(cluster.Now, std::move(request));
    cluster.DeliverAll();
    EXPECT_EQ(leader.IssueLeaderLease(cluster.Now), election - std::chrono::milliseconds(300));

    // With no further answers the lease runs out.
    EXPECT_EQ(leader.IssueLeaderLease(sent + election), std::chrono::milliseconds::zero());
}

// A follower learns that an entry committed about one round trip after the
// commit, not at the next heartbeat: the leader sends the new commit index to
// an idle follower as soon as it moves. The clock never moves here, so no
// heartbeat falls due after the election.
TEST(Raft, follower_grants_pre_vote_one_election_timeout_after_leader_contact) {
    // As etcd's check-quorum lease: a follower refuses pre-votes for one fixed
    // election timeout after leader contact, not until its own randomized
    // election deadline (one to two timeouts), so the first survivor to time
    // out after a leader dies can win at once.
    std::deque<TMessageHolder<TMessage>> queue;
    auto send = [&](TMessageHolder<TMessage> message) { queue.push_back(std::move(message)); };
    std::map<uint32_t, std::shared_ptr<TRaft>> rafts;
    for (uint32_t id : {1u, 2u, 3u}) {
        TNodeDict peers;
        for (uint32_t peer : {1u, 2u, 3u})
            if (peer != id) peers[peer] = std::make_shared<TFakeNode>(send);
        rafts[id] = std::make_shared<TRaft>(std::make_shared<TState>(), id, peers);
    }
    auto now = ITimeSource::Time{} + std::chrono::seconds(20);
    auto deliverAll = [&] {
        while (!queue.empty()) {
            auto message = std::move(queue.front());
            queue.pop_front();
            rafts.at(message.Cast<TMessageEx>()->Dst)->Process(now, std::move(message));
        }
    };
    for (int i = 0; i < 8; ++i) { rafts[1]->ProcessTimeout(now); deliverAll(); }
    ASSERT_EQ(rafts[1]->CurrentStateName(), EState::LEADER);
    auto& follower = *rafts[2];
    const auto contact = now;
    ASSERT_TRUE(follower.GetVolatileState()->LeaderContactDue == contact + TTimeout::Election);
    // The randomized deadline lies past the window, so the old rule refused here.
    ASSERT_TRUE(follower.GetVolatileState()->ElectionDue > contact + TTimeout::Election);

    auto preVote = [&](ITimeSource::Time at) {
        const auto& state = *rafts[3]->GetState();
        follower.Process(at, NewHoldedMessage(
            TMessageEx{.Src = 3, .Dst = 2, .Term = state.CurrentTerm, .Seqno = 77},
            TPreVoteRequest{.ProspectiveTerm = state.CurrentTerm + 1,
                .LastLogIndex = state.LastLogIndex, .LastLogTerm = state.LogTerm(), .CandidateId = 3}));
        EXPECT_EQ(queue.size(), 1u);
        auto response = std::move(queue.back());
        queue.clear();
        return bool(response.Cast<TPreVoteResponse>()->VoteGranted);
    };
    EXPECT_FALSE(preVote(contact + TTimeout::Election - std::chrono::milliseconds(1)));
    EXPECT_TRUE(preVote(contact + TTimeout::Election));
    EXPECT_EQ(follower.CurrentStateName(), EState::FOLLOWER); // a pre-vote changes no term
}

TEST(Raft, follower_learns_commit_without_waiting_for_heartbeat) {
    std::deque<TMessageHolder<TMessage>> queue;
    auto send = [&](TMessageHolder<TMessage> message) { queue.push_back(std::move(message)); };
    std::map<uint32_t, std::shared_ptr<TRaft>> rafts;
    for (uint32_t id : {1u, 2u, 3u}) {
        TNodeDict peers;
        for (uint32_t peer : {1u, 2u, 3u})
            if (peer != id) peers[peer] = std::make_shared<TFakeNode>(send);
        rafts[id] = std::make_shared<TRaft>(std::make_shared<TState>(), id, peers);
    }
    auto now = ITimeSource::Time{} + std::chrono::seconds(20);
    auto& leader = *rafts[1];
    auto deliverAll = [&] {
        while (!queue.empty()) {
            auto message = std::move(queue.front());
            queue.pop_front();
            rafts.at(message.Cast<TMessageEx>()->Dst)->Process(now, std::move(message));
        }
    };
    auto round = [&] {
        leader.ProcessTimeout(now);
        deliverAll();
    };
    for (int i = 0; i < 5; ++i) round();
    ASSERT_EQ(leader.CurrentStateName(), EState::LEADER);
    for (int i = 0; i < 3; ++i) round();
    const auto before = leader.GetVolatileState()->CommitIndex;
    for (uint32_t id : {2u, 3u}) ASSERT_EQ(rafts[id]->GetVolatileState()->CommitIndex, before);

    const auto index = leader.Append(NewHoldedMessage<TLogEntry>());
    for (int i = 0; i < 3; ++i) round();
    ASSERT_EQ(leader.GetVolatileState()->CommitIndex, index);
    for (uint32_t id : {2u, 3u}) ASSERT_EQ(rafts[id]->GetVolatileState()->CommitIndex, index) << "node " << id;
    // Nothing more to tell: further rounds send nothing.
    leader.ProcessTimeout(now);
    ASSERT_TRUE(queue.empty());
}

TEST(Raft, disk_state) {
    remove("test_disk_state.entries.1");
    remove("test_disk_state.index.1");
    remove("test_disk_state.state.1");

    TDiskState state("test_disk_state", 1);
    ASSERT_EQ(state.LastLogIndex, 0);
    ASSERT_EQ(state.CurrentTerm, 1);
    ASSERT_EQ(state.VotedFor, 0);
    state.CurrentTerm = 6;
    state.Commit();
    auto log = MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6});
    for (auto entry : log) {
        state.Append(entry);
    }
    ASSERT_EQ(state.LastLogIndex, 9);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state.LastLogIndex; i++) {
        auto entry = state.Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1,1,1,4,4,5,5,6,6});
}

TEST(Raft, disk_state_restore1) {
    remove("test_disk_state_restore1.entries.1");
    remove("test_disk_state_restore1.index.1");
    remove("test_disk_state_restore1.state.1");

    std::unique_ptr<TDiskState> state = std::make_unique<TDiskState>("test_disk_state_restore1", 1);
    ASSERT_EQ(state->LastLogIndex, 0);
    ASSERT_EQ(state->CurrentTerm, 1);
    ASSERT_EQ(state->VotedFor, 0);
    auto log = MakeLog<TLogEntry>({1});
    for (auto entry : log) {
        state->Append(entry);
    }
    ASSERT_EQ(state->LastLogIndex, 1);

    state.reset();
    state = std::make_unique<TDiskState>("test_disk_state_restore1", 1);
    ASSERT_EQ(state->CurrentTerm, 1);
    ASSERT_EQ(state->VotedFor, 0);
    ASSERT_EQ(state->LastLogIndex, 1);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state->LastLogIndex; i++) {
        auto entry = state->Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1});
}


TEST(Raft, disk_state_restore) {
    remove("test_disk_state_restore.entries.1");
    remove("test_disk_state_restore.index.1");
    remove("test_disk_state_restore.state.1");

    std::unique_ptr<TDiskState> state = std::make_unique<TDiskState>("test_disk_state_restore", 1);
    ASSERT_EQ(state->LastLogIndex, 0);
    ASSERT_EQ(state->CurrentTerm, 1);
    ASSERT_EQ(state->VotedFor, 0);
    // Raft persists a new current term before appending entries from that term.
    state->CurrentTerm = 10;
    state->Commit();
    auto log = MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6});
    for (auto entry : log) {
        state->Append(entry);
    }
    ASSERT_EQ(state->LastLogIndex, 9);
    state->VotedFor = 2;
    state->Commit();

    state.reset();
    state = std::make_unique<TDiskState>("test_disk_state_restore", 1);
    ASSERT_EQ(state->CurrentTerm, 10);
    ASSERT_EQ(state->VotedFor, 2);
    ASSERT_EQ(state->LastLogIndex, 9);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state->LastLogIndex; i++) {
        auto entry = state->Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1,1,1,4,4,5,5,6,6});
}
