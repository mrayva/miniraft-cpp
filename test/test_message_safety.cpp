#include <miniraft/raft.h>
#include <functional>
#include <gtest/gtest.h>

namespace {
TEST(MessageSafety, typed_allocations_reject_undersized_storage) {
    for (uint32_t size : {0u, 7u, 8u, uint32_t(sizeof(TRequestVoteRequest) - 1)}) {
        for (bool explicitType : {false, true}) {
            bool rejected = false;
            try {
                if (explicitType) NewHoldedMessage<TRequestVoteRequest>(uint32_t(EMessageType::REQUEST_VOTE_REQUEST), size);
                else NewHoldedMessage<TRequestVoteRequest>(size);
            } catch (const std::invalid_argument&) { rejected = true; }
            ASSERT_TRUE(rejected);
        }
    }
}
TEST(MessageSafety, short_wrong_type_and_empty_casts_are_rejected) {
    auto shortFrame = NewHoldedMessage<TMessage>(uint32_t(EMessageType::REQUEST_VOTE_REQUEST), sizeof(TMessage));
    auto wrongType = NewHoldedMessage<TMessage>(uint32_t(EMessageType::LOG_ENTRY), sizeof(TRequestVoteRequest));
    for (auto message : {shortFrame, wrongType, TMessageHolder<TMessage>{}}) {
        ASSERT_FALSE(message.IsEx());
        ASSERT_FALSE(message.Maybe<TRequestVoteRequest>());
        bool rejected = false;
        try { message.Cast<TRequestVoteRequest>(); } catch (const std::bad_cast&) { rejected = true; }
        ASSERT_TRUE(rejected);
    }
}
TEST(MessageSafety, snapshot_range_frames_have_bounded_variable_payloads) {
    auto range = NewHoldedMessage<TInstallSnapshotRangeRequest>(sizeof(TInstallSnapshotRangeRequest) + 1);
    range->Data[0] = 'x';
    ASSERT_TRUE(range.IsEx());
    ValidateMessageTree(TMessageHolder<TMessage>(range));

    auto shortRange = range;
    shortRange->Len = sizeof(TInstallSnapshotRangeRequest);
    bool rejected = false;
    try { ValidateMessageTree(TMessageHolder<TMessage>(shortRange)); }
    catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);

    rejected = false;
    try {
        ValidateMessageHeader(uint32_t(EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST),
            sizeof(TInstallSnapshotRangeRequest) + TInstallSnapshotRangeRequest::MaxChunkBytes + 1);
    } catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
TEST(MessageSafety, idempotent_request_validation_is_strict_and_fail_closed) {
    auto request = NewHoldedMessage<TIdempotentCommandRequest>(sizeof(TIdempotentCommandRequest) + 3);
    request->Epoch = 1;
    request->SessionIdLow = 7;
    request->Sequence = 1;
    memcpy(request->Data, "cmd", 3);
    ValidateIdempotentCommandRequest(request);

    auto reject = [](TMessageHolder<TIdempotentCommandRequest> candidate) {
        bool rejected = false;
        try { ValidateIdempotentCommandRequest(candidate); }
        catch (const TMessageError&) { rejected = true; }
        ASSERT_TRUE(rejected);
    };
    auto invalid = NewHoldedMessage<TIdempotentCommandRequest>();
    invalid->Epoch = 1; invalid->SessionIdLow = 7; invalid->Sequence = 1;
    invalid->Flags = TCommandRequest::EStale;
    reject(invalid);
    invalid->Flags = TCommandRequest::EWrite; invalid->Version++;
    reject(invalid);
    invalid->Version = TIdempotentCommandRequest::CurrentVersion; invalid->Reserved = 1;
    reject(invalid);
    invalid->Reserved = 0;
    invalid->Epoch = 0;
    reject(invalid);
    invalid->Epoch = 1; invalid->SessionIdLow = 0;
    reject(invalid);
    invalid->SessionIdHigh = 3; invalid->Sequence = 0;
    reject(invalid);
    invalid->Sequence = 1; invalid->Type = uint32_t(EMessageType::COMMAND_REQUEST);
    reject(invalid);

    auto response = NewHoldedMessage<TIdempotentCommandResponse>();
    response->Epoch = 1; response->SessionIdLow = 7; response->Sequence = 1;
    response->ErrorCode = TCommandResponse::Unsupported;
    ValidateIdempotentCommandResponse(response);
    response->ErrorCode = TCommandResponse::Success;
    bool rejected = false;
    try { ValidateIdempotentCommandResponse(response); }
    catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected); // A success always identifies an applied log index.
}
struct TEndpoint : INode {
    std::vector<TMessageHolder<TAppendEntriesRequest>> Sent;
    void Send(TMessageHolder<TMessage> message) override {
        if (message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST))
            Sent.push_back(message.Cast<TAppendEntriesRequest>());
    }
    void Drain() override {}
};
struct TCountingState : TState {
    mutable unsigned Reads = 0;
    TMessageHolder<TLogEntry> Get(int64_t index) const override {
        ++Reads; return TState::Get(index);
    }
};
TEST(MessageSafety, memory_term_lookup_avoids_copying_full_entry) {
    TCountingState state;
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1024 * 1024);
    entry->Term = 1; entry->Data[0] = 'x'; state.Append(entry);
    for (int i = 0; i < 20; ++i) ASSERT_EQ(state.LogTerm(1), 1);
    ASSERT_EQ(state.Reads, 0);
    auto copy = state.Get(1); copy->Term = 9; copy->Data[0] = 'y';
    ASSERT_EQ(state.LogTerm(1), 1);
    ASSERT_EQ(state.Get(1)->Data[0], 'x');
}
TEST(MessageSafety, memory_log_does_not_alias_proposed_or_read_entries) {
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1);
    entry->Data[0] = 'a';
    TState state;
    state.Append(entry);
    entry->Term = 9; entry->Data[0] = 'b';
    auto read = state.Get(1);
    ASSERT_EQ(read->Term, 1); ASSERT_EQ(read->Data[0], 'a');
    read->Term = 7; read->Data[0] = 'c';
    ASSERT_EQ(state.Get(1)->Term, 1); ASSERT_EQ(state.Get(1)->Data[0], 'a');
    ASSERT_EQ(state.LastLogTerm, 1);
}
TEST(MessageSafety, memory_log_constructor_owns_initial_entries) {
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1);
    entry->Data[0] = 'x';
    TState state(1, 0, {entry});
    entry->Data[0] = 'y'; entry->Term = 2;
    ASSERT_EQ(state.Get(1)->Data[0], 'x'); ASSERT_EQ(state.LogTerm(1), 1);
}
TEST(MessageSafety, memory_state_copies_do_not_share_mutable_log_entries) {
    TState source; source.Append(NewHoldedMessage<TLogEntry>());
    TState copied(source), assigned; assigned = source;
    source.Log[0]->Term = 4;
    ASSERT_EQ(copied.LogTerm(1), 1);
    ASSERT_EQ(assigned.LogTerm(1), 1);
    copied.Log[0]->Term = 5;
    ASSERT_EQ(assigned.LogTerm(1), 1);
}
TEST(MessageSafety, raft_batches_respect_budget_and_continue_replication) {
    auto state = std::make_shared<TState>();
    state->CurrentTerm = 2;
    auto entry = NewHoldedMessage<TLogEntry>(1024 * 1024);
    entry->Term = 2;
    for (int i = 0; i < 100; ++i) state->Append(entry);
    auto peer = std::make_shared<TEndpoint>();
    TRaft raft(state, 1, {{2, peer}});
    raft.Become(EState::LEADER);
    auto* progress = const_cast<TVolatileState*>(raft.GetVolatileState());
    progress->BatchSize[2] = 1024;
    raft.ProcessTimeout(ITimeSource::Time{});
    ASSERT_EQ(peer->Sent.size(), 1);
    auto first = peer->Sent[0];
    ValidateMessageTree(first);
    ASSERT_TRUE(first->Nentries > 0);
    ASSERT_TRUE(first->Nentries < 100);
    ASSERT_EQ(first->Nentries, first.PayloadSize);
    auto reply = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 2, .Seqno = first->Seqno},
                                 TAppendEntriesResponse{.MatchIndex = first->Nentries, .Success = 1});
    raft.Process(ITimeSource::Time{}, reply);
    raft.ProcessTimeout(ITimeSource::Time{});
    ASSERT_EQ(peer->Sent.size(), 2);
    auto second = peer->Sent[1];
    ValidateMessageTree(second);
    ASSERT_EQ(second->PrevLogIndex, first->Nentries);
    ASSERT_EQ(first->Nentries + second->Nentries, 100);
    ASSERT_TRUE(second->Nentries > 0);
}
TEST(MessageSafety, invalid_proposal_does_not_mutate_persistent_state) {
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, {});
    raft.Become(EState::LEADER);
    for (uint32_t length : {0u, uint32_t(sizeof(TLogEntry) - 1), TMessageLimits{}.MaxFrameBytes + 1}) {
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Len = length;
        entry->Term = 99;
        bool rejected = false;
        try { raft.Append(entry); } catch (const TMessageError&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_EQ(state->LastLogIndex, 0);
        ASSERT_EQ(entry->Term, 99);
    }
    for (uint64_t flags : {uint64_t(TLogEntry::EStub), uint64_t(TLogEntry::EConfiguration), uint64_t(1) << 40}) {
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Flags = flags;
        entry->Term = 99;
        bool rejected = false;
        try { raft.Append(entry); } catch (const TMessageError&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_EQ(state->LastLogIndex, 0);
        ASSERT_EQ(entry->Term, 99);
    }
}
TEST(MessageSafety, declared_length_cannot_exceed_actual_proposal_buffer) {
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, {}); raft.Become(EState::LEADER);
    auto entry = NewHoldedMessage<TLogEntry>();
    entry->Len = sizeof(TLogEntry) + 8;
    bool rejected = false;
    try { raft.Append(entry); } catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);
    ASSERT_EQ(state->LastLogIndex, 0);
}
TEST(MessageSafety, invalid_holder_extents_are_rejected_before_batch_access) {
    auto shortEntry = NewHoldedMessage<TLogEntry>();
    shortEntry->Len += 8;
    ASSERT_FALSE(shortEntry.Maybe<TLogEntry>());
    bool rejected = false;
    try { ValidateMessageTree(shortEntry); } catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);
    auto append = NewHoldedMessage(TAppendEntriesRequest{.Nentries = 2});
    append.InitPayload(1); append.Payload[0] = NewHoldedMessage<TLogEntry>();
    append.PayloadSize = 2;
    rejected = false;
    try { ValidateMessageTree(append); } catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);
    append.PayloadSize = 1; append->Nentries = 1; append.Payload[0] = shortEntry;
    rejected = false;
    try { ValidateMessageTree(append); } catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
}
