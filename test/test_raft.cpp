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

#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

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
    assert_int_equal(log.size(), terms.size());
    for (size_t i = 0; i < log.size(); i++) {
        assert_int_equal(log[i]->Term, terms[i]);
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
        assert_memory_equal(p1, p2, sizeof(m2));
    }
}

} // namespace {

void test_empty(void** state) {

}

void test_message_create(void** state) {
    auto mes = NewHoldedMessage<TMessage>(0, 8);
    assert_true(mes->Len == 8);
    assert_true(mes->Type == 0);
}

void test_message_cast(void** state) {
    TMessageHolder<TMessage> mes = NewHoldedMessage(TLogEntry{});
    auto casted = mes.Cast<TLogEntry>();
    assert_true(mes.RawData == casted.RawData);
    assert_true(mes->Len == casted->Len);

    auto casted2 = mes.Maybe<TRequestVoteRequest>();
    assert_false(casted2);

    auto maybeCasted = mes.Maybe<TLogEntry>();
    assert_true(maybeCasted);
    auto casted3 = maybeCasted.Cast();
    assert_true(mes.RawData == casted3.RawData);
    assert_true(mes->Len == casted3->Len);
}

void test_initial(void**) {
    auto raft = MakeRaft();
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
}

void test_numbers(void**) {
    auto raft = MakeRaft({}, 3);
    assert_int_equal(raft->GetMinVotes(), 2);
    assert_int_equal(raft->GetNservers(), 3);
    assert_int_equal(raft->GetNpeers(), 2);

    raft = MakeRaft({}, 2);
    assert_int_equal(raft->GetMinVotes(), 2);
    assert_int_equal(raft->GetNservers(), 2);
    assert_int_equal(raft->GetNpeers(), 1);

    raft = MakeRaft({}, 1);
    assert_int_equal(raft->GetMinVotes(), 1);
    assert_int_equal(raft->GetNservers(), 1);
    assert_int_equal(raft->GetNpeers(), 0);

    raft = MakeRaft({}, 5);
    assert_int_equal(raft->GetMinVotes(), 3);
    assert_int_equal(raft->GetNservers(), 5);
    assert_int_equal(raft->GetNpeers(), 4);

    raft = MakeRaft({}, 10);
    assert_int_equal(raft->GetMinVotes(), 6);
    assert_int_equal(raft->GetNservers(), 10);
    assert_int_equal(raft->GetNpeers(), 9);
}

void test_become(void**) {
    auto raft = MakeRaft();
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
    raft->Become(EState::CANDIDATE);
    assert_true(raft->CurrentStateName() == EState::CANDIDATE);
}

void test_become_same_func(void**) {
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft({}, 3);
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::FOLLOWER);
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
}

void test_follower_to_candidate_on_timeout(void**) {
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft({}, 3);
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->ProcessTimeout(ts->Now());
    assert_true(raft->CurrentStateName() == EState::CANDIDATE);
}

void test_follower_append_entries_small_term(void**) {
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

    assert_true(messages.size() == 1);
    auto maybeReply = messages[0].Maybe<TAppendEntriesResponse>();
    assert_true(maybeReply);
    auto reply = maybeReply.Cast();
    assert_true(reply->Dst == 2);
    assert_false(reply->Success);
}

void test_stale_append_entries_does_not_postpone_election(void**) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](const TMessageHolder<TMessage>& message) {
        messages.push_back(message);
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    // Start a pre-vote without persisting a new term.
    raft->ProcessTimeout(ts->Now());
    assert_true(raft->CurrentStateName() == EState::CANDIDATE);
    auto term = raft->GetState()->CurrentTerm;
    auto electionDue = raft->GetVolatileState()->ElectionDue;
    assert_true(electionDue > ts->Now());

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
        assert_true(raft->GetVolatileState()->ElectionDue == electionDue);
        assert_int_equal(raft->GetState()->CurrentTerm, term);
    }

    // the original deadline starts another pre-vote round; it still does not
    // persist a term without a voter quorum.
    ts->Advance(std::chrono::duration_cast<std::chrono::milliseconds>(electionDue - ts->Now()));
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->GetState()->CurrentTerm, term);
    assert_true(raft->CurrentStateName() == EState::CANDIDATE);
}

void test_follower_append_entries_7a(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_true(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    assert_true(last->Success);
    assert_int_equal(last->MatchIndex, 10);
    assert_true(raft->GetState()->LastLogIndex == 10);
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
void test_follower_rejection_waits_behind_held_success(void**) {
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
    assert_int_equal(raft->GetState()->LastLogIndex, 10);
    assert_int_equal(messages.size(), 0);   // The success waits for entry 10.

    raft->Process(ts->Now(), request(20, 2, 0));  // Index 20 is missing: rejected.
    assert_int_equal(messages.size(), 0);   // Held behind the success.
    assert_int_equal(raft->PendingDurableMessages(), 2);

    state->Durable = state->Ticket;
    raft->ReleaseDurableMessages();
    assert_int_equal(messages.size(), 2);
    auto first = messages[0].Cast<TAppendEntriesResponse>();
    auto second = messages[1].Cast<TAppendEntriesResponse>();
    assert_true(first->Success);
    assert_int_equal(first->MatchIndex, 10);
    assert_false(second->Success);
    assert_int_equal(second->Seqno, 2);

    // With nothing held, a rejection goes out at once.
    messages.clear();
    raft->Process(ts->Now(), request(30, 3, 0));
    assert_int_equal(messages.size(), 1);
    assert_false(messages[0].Cast<TAppendEntriesResponse>()->Success);
}

void test_follower_append_entries_7b(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_true(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    assert_true(last->Success);
    assert_int_equal(last->MatchIndex, 10);
    assert_true(raft->GetState()->LastLogIndex == 10);
}

void test_follower_append_entries_7c(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_true(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    assert_true(last->Success);
    assert_int_equal(last->MatchIndex, 10);
    assert_true(raft->GetState()->LastLogIndex == 11);
}

void test_follower_append_entries_7f(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_true(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    assert_true(last->Success);
    assert_int_equal(last->MatchIndex, 10);
    assert_true(raft->GetState()->LastLogIndex == 10);
    assert_terms(std::static_pointer_cast<TState>(raft->GetState())->Log, {1,1,1,4,4,5,5,6,6,6});
}

void test_follower_append_entries_empty_to_empty_log(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_true(messages.back().Maybe<TAppendEntriesResponse>());
    auto last = messages.back().Cast<TAppendEntriesResponse>();
    assert_int_equal(last->Dst, 2);
    assert_true(last->Success);
    assert_int_equal(last->MatchIndex, 0);
}

void test_candidate_initiate_election(void**) {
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
    assert_int_equal(raft->GetState()->CurrentTerm, term);
    assert_int_equal(raft->GetState()->VotedFor, 0);
    assert_int_equal(messages.size(), 2);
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
    assert_true(raft->GetVolatileState()->PreVoting);
    assert_true(raft->GetVolatileState()->Votes.contains(2));
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->GetState()->CurrentTerm, term+1);
    assert_int_equal(raft->GetState()->VotedFor, 1);
    assert_int_equal(messages.size(), 4);
    auto vote = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 0, .Term = term+1},
        TRequestVoteRequest{.LastLogIndex = 0, .LastLogTerm = 0, .CandidateId = 1,
            .Padding = TRequestVoteRequest::JointConsensusCapable});
    for (size_t i = 2; i < messages.size(); ++i) {
        messages[i].Cast<TMessageEx>()->Dst = 0;
        assert_message_equal(messages[i], *vote.Mes);
    }
}

void test_stale_pre_vote_response_cannot_authorize_retry_campaign(void**) {
    auto ts = std::make_shared<TFakeTimeSource>();
    std::vector<TMessageHolder<TMessage>> messages;
    auto raft = MakeRaft([&](auto message) { messages.emplace_back(std::move(message)); }, 3);
    ts->Advance(std::chrono::seconds(10));
    raft->ProcessTimeout(ts->Now());
    const auto firstSeqno = raft->GetVolatileState()->PreVoteSeqno;
    const auto prospectiveTerm = raft->GetVolatileState()->PreVoteTerm;
    assert_true(firstSeqno != 0);

    const_cast<TVolatileState*>(raft->GetVolatileState())->ElectionDue = ts->Now();
    ts->Advance(std::chrono::milliseconds(1));
    raft->ProcessTimeout(ts->Now());
    const auto retrySeqno = raft->GetVolatileState()->PreVoteSeqno;
    assert_true(retrySeqno != firstSeqno);
    raft->Process(ts->Now(), NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm, .Seqno = firstSeqno},
        TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
    assert_false(raft->GetVolatileState()->Votes.contains(2));
    raft->Process(ts->Now(), NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = raft->GetState()->CurrentTerm, .Seqno = retrySeqno},
        TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
    assert_true(raft->GetVolatileState()->Votes.contains(2));
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->GetState()->CurrentTerm, prospectiveTerm);
}

void test_candidate_vote_request_small_term(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_message_equal(messages[0], *res.Mes);
    assert_int_equal(raft->GetState()->CurrentTerm, 1);
}

void test_candidate_vote_request_ok_term(void**) {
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
    assert_int_equal(messages.size(), 1);
    assert_message_equal(messages[0], *res.Mes);
    assert_int_equal(raft->GetState()->CurrentTerm, 1);
}

void test_candidate_vote_request_big(void**) {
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
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
}

void test_candidate_vote_after_start(void**) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    assert_true(raft->CurrentStateName() == EState::FOLLOWER);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::CANDIDATE);
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->GetState()->VotedFor, 0);
    assert_int_equal(raft->GetState()->CurrentTerm, 1);
    raft->Process(ts->Now(), NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 1,
            .Seqno = raft->GetVolatileState()->PreVoteSeqno},
        TPreVoteResponse{.ProspectiveTerm = 2, .VoteGranted = 1}));
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->GetState()->VotedFor, 1);
    assert_int_equal(raft->GetState()->CurrentTerm, 2);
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
    assert_int_equal(last->VoteGranted, false);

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
    assert_int_equal(raft->GetState()->VotedFor, 3);
    assert_int_equal(last->VoteGranted, true);
}

void test_election_5_nodes(void**) {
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
    assert_int_equal(raft->CurrentStateName(), EState::CANDIDATE);
    auto vote = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
        TRequestVoteResponse{.VoteGranted = 1});
    raft->Process(ts->Now(), vote);
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->CurrentStateName(), EState::CANDIDATE);
    vote->Src = 4;
    raft->Process(ts->Now(), vote);
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(raft->CurrentStateName(), EState::LEADER);
}

void test_commit_advance(void**) {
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
    assert_int_equal(s1.CommitIndex, 1);
    s1 = TVolatileState(s).CommitAdvance(five, 1, state);
    assert_int_equal(s1.CommitIndex, 0);

    s = TVolatileState {
        .MatchIndex = {{2, 1}, {3, 2}}
    };
    auto add = MakeLog<TLogEntry>({1});
    for (auto& entry : add) {
        state.Append(entry);
    }
    s1 = TVolatileState(s).CommitAdvance(three, 1, state);
    assert_int_equal(s1.CommitIndex, 2);
    s1 = TVolatileState(s).CommitAdvance(five, 1, state);
    assert_int_equal(s1.CommitIndex, 1);

    // A learner's copy (node 4) does not count toward the voters' quorum.
    s = TVolatileState {
        .MatchIndex = {{2, 0}, {3, 0}, {4, 2}}
    };
    s1 = TVolatileState(s).CommitAdvance(three, 1, state);
    assert_int_equal(s1.CommitIndex, 0);
}

void test_commit_advance_wrong_term(void**) {
    auto state = TState {
        /*.CurrentTerm =*/ 2,
        0,
        /*.Log =*/ MakeLog<TLogEntry>({1,1})
    };
    auto s = TVolatileState {
        .MatchIndex = {{2, 1}, {3, 2}}
    };
    auto s1 = TVolatileState(s).CommitAdvance(std::vector<uint32_t>{1, 2, 3}, 1, state);
    assert_int_equal(s1.CommitIndex, 0);
}

void test_single_voter_proposal_publishes_append_and_commit_together(void**) {
    auto singleState = std::make_shared<TCountingAppendState>();
    auto singleRaft = std::make_shared<TRaft>(singleState, 1, TNodeDict{});
    singleRaft->Become(EState::LEADER);
    assert_int_equal(singleRaft->Append(NewHoldedMessage<TLogEntry>()), 1);
    assert_int_equal(singleState->AppendBatchAndCommitCalls, 1);
    assert_int_equal(singleState->CommitIndex, 1);
    assert_int_equal(singleRaft->GetVolatileState()->CommitIndex, 1);

    auto multiState = std::make_shared<TCountingAppendState>();
    TNodeDict peers {{2, std::make_shared<TFakeNode>()}};
    auto multiRaft = std::make_shared<TRaft>(multiState, 1, peers);
    multiRaft->Become(EState::LEADER);
    assert_int_equal(multiRaft->Append(NewHoldedMessage<TLogEntry>()), 1);
    assert_int_equal(multiState->AppendBatchAndCommitCalls, 0);
    assert_int_equal(multiState->AppendCalls, 1);
    assert_int_equal(multiState->CommitIndex, 0);
    assert_int_equal(multiRaft->GetVolatileState()->CommitIndex, 0);
}

void test_leader_heartbeat(void**) {
    std::vector<TMessageHolder<TMessage>> messages;
    auto onSend = [&](auto message) {
        messages.emplace_back(std::move(message));
    };
    auto ts = std::make_shared<TFakeTimeSource>();
    auto raft = MakeRaft(onSend, 3);
    ts->Advance(std::chrono::milliseconds(10000));
    raft->Become(EState::LEADER);
    raft->ProcessTimeout(ts->Now());
    assert_int_equal(messages.size(), 2);
    auto maybeReq0 = messages[0].Maybe<TAppendEntriesRequest>();
    auto maybeReq1 = messages[1].Maybe<TAppendEntriesRequest>();
    assert_true(maybeReq0);
    assert_true(maybeReq1);
    auto req0 = maybeReq0.Cast();
    auto req1 = maybeReq1.Cast();
    assert_int_equal(req0->Src, 1);
    assert_int_equal(req1->Src, 1);
    assert_true((req0->Dst == 2 && req1->Dst == 3) || (req0->Dst == 3 && req1->Dst == 2));
    assert_int_equal(req0->Nentries, 0);
    assert_int_equal(req1->Nentries, 0);
}

void test_disk_state(void**) {
    remove("test_disk_state.entries.1");
    remove("test_disk_state.index.1");
    remove("test_disk_state.state.1");

    TDiskState state("test_disk_state", 1);
    assert_int_equal(state.LastLogIndex, 0);
    assert_int_equal(state.CurrentTerm, 1);
    assert_int_equal(state.VotedFor, 0);
    state.CurrentTerm = 6;
    state.Commit();
    auto log = MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6});
    for (auto entry : log) {
        state.Append(entry);
    }
    assert_int_equal(state.LastLogIndex, 9);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state.LastLogIndex; i++) {
        auto entry = state.Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1,1,1,4,4,5,5,6,6});
}

void test_disk_state_restore1(void**) {
    remove("test_disk_state_restore1.entries.1");
    remove("test_disk_state_restore1.index.1");
    remove("test_disk_state_restore1.state.1");

    std::unique_ptr<TDiskState> state = std::make_unique<TDiskState>("test_disk_state_restore1", 1);
    assert_int_equal(state->LastLogIndex, 0);
    assert_int_equal(state->CurrentTerm, 1);
    assert_int_equal(state->VotedFor, 0);
    auto log = MakeLog<TLogEntry>({1});
    for (auto entry : log) {
        state->Append(entry);
    }
    assert_int_equal(state->LastLogIndex, 1);

    state.reset();
    state = std::make_unique<TDiskState>("test_disk_state_restore1", 1);
    assert_int_equal(state->CurrentTerm, 1);
    assert_int_equal(state->VotedFor, 0);
    assert_int_equal(state->LastLogIndex, 1);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state->LastLogIndex; i++) {
        auto entry = state->Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1});
}


void test_disk_state_restore(void**) {
    remove("test_disk_state_restore.entries.1");
    remove("test_disk_state_restore.index.1");
    remove("test_disk_state_restore.state.1");

    std::unique_ptr<TDiskState> state = std::make_unique<TDiskState>("test_disk_state_restore", 1);
    assert_int_equal(state->LastLogIndex, 0);
    assert_int_equal(state->CurrentTerm, 1);
    assert_int_equal(state->VotedFor, 0);
    // Raft persists a new current term before appending entries from that term.
    state->CurrentTerm = 10;
    state->Commit();
    auto log = MakeLog<TLogEntry>({1,1,1,4,4,5,5,6,6});
    for (auto entry : log) {
        state->Append(entry);
    }
    assert_int_equal(state->LastLogIndex, 9);
    state->VotedFor = 2;
    state->Commit();

    state.reset();
    state = std::make_unique<TDiskState>("test_disk_state_restore", 1);
    assert_int_equal(state->CurrentTerm, 10);
    assert_int_equal(state->VotedFor, 2);
    assert_int_equal(state->LastLogIndex, 9);

    std::vector<TMessageHolder<TLogEntry>> log2;
    for (int i = 1; i <= state->LastLogIndex; i++) {
        auto entry = state->Get(i);
        log2.emplace_back(entry);
    }

    assert_terms(log2, {1,1,1,4,4,5,5,6,6});
}

int main() {
    const struct CMUnitTest tests[] = {
        cmocka_unit_test(test_empty),
        cmocka_unit_test(test_message_create),
        cmocka_unit_test(test_message_cast),
        cmocka_unit_test(test_initial),
        cmocka_unit_test(test_numbers),
        cmocka_unit_test(test_become),
        cmocka_unit_test(test_become_same_func),
        cmocka_unit_test(test_follower_to_candidate_on_timeout),
        cmocka_unit_test(test_follower_append_entries_small_term),
        cmocka_unit_test(test_stale_append_entries_does_not_postpone_election),
        cmocka_unit_test(test_follower_append_entries_7a),
        cmocka_unit_test(test_follower_rejection_waits_behind_held_success),
        cmocka_unit_test(test_follower_append_entries_7b),
        cmocka_unit_test(test_follower_append_entries_7c),
        cmocka_unit_test(test_follower_append_entries_7f),
        cmocka_unit_test(test_follower_append_entries_empty_to_empty_log),
        cmocka_unit_test(test_candidate_initiate_election),
        cmocka_unit_test(test_stale_pre_vote_response_cannot_authorize_retry_campaign),
        cmocka_unit_test(test_candidate_vote_request_small_term),
        cmocka_unit_test(test_candidate_vote_request_ok_term),
        cmocka_unit_test(test_candidate_vote_request_big),
        cmocka_unit_test(test_candidate_vote_after_start),
        cmocka_unit_test(test_election_5_nodes),
        cmocka_unit_test(test_commit_advance),
        cmocka_unit_test(test_commit_advance_wrong_term),
        cmocka_unit_test(test_single_voter_proposal_publishes_append_and_commit_together),
        cmocka_unit_test(test_leader_heartbeat),
        cmocka_unit_test(test_disk_state),
        cmocka_unit_test(test_disk_state_restore1),
        cmocka_unit_test(test_disk_state_restore),
    };
    return cmocka_run_group_tests(tests, NULL, NULL);
}

