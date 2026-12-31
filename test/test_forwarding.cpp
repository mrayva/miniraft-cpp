#include <miniraft/raft.h>
#include <functional>
#include <string>
#include <cstring>
#include <gtest/gtest.h>

struct TRequestProcessorTestAccess {
    static void StartForwardIdAt(TRequestProcessor& processor, uint64_t next) {
        processor.NextForwardId = next;
    }
};

namespace {
struct TEndpoint : INode {
    std::function<void(TMessageHolder<TMessage>)> Callback;
    std::vector<TMessageHolder<TMessage>> Rejected;
    bool Accept = true;
    bool ExtendedForwarding = false;
    bool SessionizedForwarding = false;
    explicit TEndpoint(std::function<void(TMessageHolder<TMessage>)> cb, bool extendedForwarding = false)
        : Callback(std::move(cb)), ExtendedForwarding(extendedForwarding) {}
    void Send(TMessageHolder<TMessage> message) override { Callback(std::move(message)); }
    bool SupportsExtendedForwarding() const override { return ExtendedForwarding; }
    bool SupportsSessionizedForwarding() const override { return SessionizedForwarding; }
    bool TrySend(TMessageHolder<TMessage> message) override {
        if (!Accept) { Rejected.push_back(std::move(message)); return false; }
        Send(std::move(message));
        return true;
    }
    void Drain() override {}
};
struct TManualTimeSource : ITimeSource {
    Time Current{};
    Time Now() override { return Current; }
};
struct TClient {
    struct TReply { uint32_t Cookie, Error; std::string Data; };
    std::vector<TReply> Replies;
    std::shared_ptr<TEndpoint> Endpoint = std::make_shared<TEndpoint>([this](auto message) {
        auto response = message.template Cast<TCommandResponse>();
        Replies.push_back({response->Cookie, response->ErrorCode,
            std::string(response->Data, response->Len - sizeof(TCommandResponse))});
    });
};
struct TIdempotentClient {
    std::vector<TMessageHolder<TIdempotentCommandResponse>> Replies;
    std::shared_ptr<TEndpoint> Endpoint = std::make_shared<TEndpoint>([this](auto message) {
        Replies.push_back(message.template Cast<TIdempotentCommandResponse>());
    });
};
struct TFollower {
    std::vector<TMessageHolder<TCommandRequest>> Sent;
    std::vector<TMessageHolder<TForwardedCommandRequest>> ExtendedSent;
    std::vector<TMessageHolder<TSessionForwardedCommandRequest>> SessionSent;
    std::shared_ptr<TEndpoint> Leader = std::make_shared<TEndpoint>([this](auto message) {
        if (message->Type == uint32_t(EMessageType::COMMAND_REQUEST))
            Sent.push_back(message.template Cast<TCommandRequest>());
        else if (message->Type == uint32_t(EMessageType::FORWARDED_COMMAND_REQUEST))
            ExtendedSent.push_back(message.template Cast<TForwardedCommandRequest>());
        else if (message->Type == uint32_t(EMessageType::SESSION_FORWARDED_COMMAND_REQUEST))
            SessionSent.push_back(message.template Cast<TSessionForwardedCommandRequest>());
    }, true);
    std::shared_ptr<TEndpoint> Other = std::make_shared<TEndpoint>([this](auto message) {
        if (message->Type == uint32_t(EMessageType::COMMAND_REQUEST))
            Sent.push_back(message.template Cast<TCommandRequest>());
    });
    TNodeDict Peers{{1, Leader}, {3, Other}};
    std::shared_ptr<TRaft> Raft = std::make_shared<TRaft>(std::make_shared<TState>(), 2, Peers);
    std::shared_ptr<TDummyRsm> Rsm = std::make_shared<TDummyRsm>();
    TRequestProcessor Processor{Raft, Rsm, Peers};
    explicit TFollower(bool known = true,
            TRequestProcessor::TAdmissionLimits limits = TRequestProcessor::TAdmissionLimits{},
            std::shared_ptr<ITimeSource> timeSource = {})
        : Processor{Raft, Rsm, Peers, limits, std::move(timeSource)} {
        if (known) LearnLeader(1, 3);
    }
    void LearnLeader(uint32_t id, uint64_t term) {
        auto message = NewHoldedMessage(TMessageEx{.Src = id, .Dst = 2, .Term = term},
                                       TAppendEntriesRequest{.LeaderId = id});
        Raft->Process(ITimeSource::Time{}, message);
    }
    TMessageHolder<TCommandRequest> Request(TRequestProcessor& processor, TClient& client,
            uint32_t cookie, uint32_t extra = 0) {
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
        request->Cookie = cookie;
        request->Flags = TCommandRequest::EWrite | extra;
        memcpy(request->Data, "value", 5);
        processor.OnCommandRequest(request, client.Endpoint);
        return request;
    }
    TMessageHolder<TCommandRequest> Request(TClient& client, uint32_t cookie, uint32_t extra = 0) {
        return Request(Processor, client, cookie, extra);
    }
    TMessageHolder<TCommandResponse> Response(size_t sent, uint32_t error = 0) {
        auto response = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + 6);
        response->Cookie = Sent.at(sent)->Cookie;
        response->ErrorCode = error;
        memcpy(response->Data, "answer", 6);
        return response;
    }
    void Reply(size_t sent, uint32_t error = 0) {
        Processor.OnCommandResponse(Response(sent, error), Leader);
    }
};

// A reply too large to send must still answer its client. TNode validates each
// queued message and throws, so the request processor sends a small error
// reply with the same cookie instead (upstream 4d29ae3).
struct TOversizedReadRsm : TDummyRsm {
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t index) override {
        auto response = NewHoldedMessage<TCommandResponse>(
            sizeof(TCommandResponse) + TMessageLimits{}.MaxFrameBytes);
        response->Index = index;
        return response;
    }
};
TEST(Forwarding, oversized_read_reply_becomes_error_reply) {
    TNodeDict peers{{2, std::make_shared<TEndpoint>([](auto) {})}};
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, peers);
    auto rsm = std::make_shared<TOversizedReadRsm>();
    TRequestProcessor processor{raft, rsm, peers};
    std::vector<TMessageHolder<TCommandResponse>> replies;
    // Validates as TNode::TrySend does.
    auto client = std::make_shared<TEndpoint>([&](auto message) {
        ValidateMessageTree(message);
        replies.push_back(message.template Cast<TCommandResponse>());
    });
    for (uint32_t cookie : {7u, 8u}) {
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
        request->Cookie = cookie;
        request->Flags = TCommandRequest::EStale;
        const int64_t readIndex = 0;
        memcpy(request->Data, &readIndex, sizeof(readIndex));
        processor.OnCommandRequest(request, client);
    }
    processor.ProcessCommitted();
    processor.ProcessWaiting();
    ASSERT_EQ(replies.size(), 2);
    for (size_t i = 0; i < replies.size(); ++i) {
        ASSERT_EQ(replies[i]->Cookie, 7 + i);
        ASSERT_EQ(replies[i]->ErrorCode, TCommandResponse::Failed);
        ASSERT_EQ(replies[i]->Len, sizeof(TCommandResponse));
    }
}

TEST(Forwarding, malformed_forwarded_reply_does_not_consume_route) {
    TFollower follower; TClient client;
    follower.Request(client, 42);
    auto response = follower.Response(0);
    response->Len += 8;
    bool rejected = false;
    try { follower.Processor.OnCommandResponse(response, follower.Leader); }
    catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected); ASSERT_TRUE(client.Replies.empty());
    auto wrong = follower.Response(0);
    wrong->Type = uint32_t(EMessageType::LOG_ENTRY);
    rejected = false;
    try { follower.Processor.OnCommandResponse(wrong, follower.Leader); }
    catch (const TMessageError&) { rejected = true; }
    ASSERT_TRUE(rejected); ASSERT_TRUE(client.Replies.empty());
    follower.Reply(0);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 42);
    ASSERT_STREQ(client.Replies[0].Data.c_str(), "answer");
}

TEST(Forwarding, forwarded_send_rejection_fails_client_and_discards_route) {
    TFollower follower;
    TClient client;
    follower.Leader->Accept = false;
    follower.Request(client, 42);

    ASSERT_EQ(follower.Leader->Rejected.size(), 1);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 42);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Overloaded);

    const auto forwarded = follower.Leader->Rejected[0].Cast<TCommandRequest>();
    auto lateReply = NewHoldedMessage(TCommandResponse{.Cookie = forwarded->Cookie});
    follower.Processor.OnCommandResponse(lateReply, follower.Leader);
    ASSERT_EQ(client.Replies.size(), 1);
}

TEST(Forwarding, idempotent_requests_are_explicitly_rejected_before_forwarding_or_append) {
    TFollower follower;
    TIdempotentClient client;
    auto request = NewHoldedMessage<TIdempotentCommandRequest>(
        sizeof(TIdempotentCommandRequest) + 5);
    request->Epoch = 4;
    request->SessionIdHigh = 12;
    request->SessionIdLow = 34;
    request->Sequence = 9;
    request->Cookie = 77;
    request->Flags = TCommandRequest::EWrite;
    memcpy(request->Data, "write", 5);

    follower.Processor.OnIdempotentCommandRequest(request, client.Endpoint);

    ASSERT_EQ(client.Replies.size(), 1);
    const auto& response = client.Replies.front();
    ASSERT_EQ(response->Epoch, 4);
    ASSERT_EQ(response->SessionIdHigh, 12);
    ASSERT_EQ(response->SessionIdLow, 34);
    ASSERT_EQ(response->Sequence, 9);
    ASSERT_EQ(response->Cookie, 77);
    ASSERT_EQ(response->ErrorCode, TCommandResponse::Unsupported);
    ASSERT_EQ(follower.Raft->GetState()->LastLogIndex, 0);
    ASSERT_TRUE(follower.Sent.empty());
    ASSERT_TRUE(follower.Leader->Rejected.empty());
}

TEST(Forwarding, forwarded_requests_share_admission_budget_and_release_it) {
    TFollower follower(true, TRequestProcessor::TAdmissionLimits{
        .MaxPendingRequests = 1,
        .MaxPendingRequestBytes = 1024,
        .MaxPendingReplyBytes = 1024,
    });
    TClient first, second;
    follower.Request(first, 11);
    ASSERT_EQ(follower.Sent.size(), 1);
    follower.Request(second, 22);
    ASSERT_EQ(follower.Sent.size(), 1);
    ASSERT_EQ(second.Replies.size(), 1);
    ASSERT_EQ(second.Replies[0].Cookie, 22);
    ASSERT_EQ(second.Replies[0].Error, TCommandResponse::Overloaded);

    follower.Reply(0);
    ASSERT_EQ(first.Replies.size(), 1);
    follower.Request(second, 23); // Completing the route releases its reservation.
    ASSERT_EQ(follower.Sent.size(), 2);
    follower.Processor.CleanUp(second.Endpoint);
    follower.Request(second, 24); // Disconnect cleanup releases the replacement route.
    ASSERT_EQ(follower.Sent.size(), 3);
}

TEST(Forwarding, forwarded_request_deadline_removes_route_and_ignores_late_reply) {
    auto clock = std::make_shared<TManualTimeSource>();
    TFollower follower(true, TRequestProcessor::TAdmissionLimits{
        .MaxPendingRequests = 2,
        .MaxPendingRequestBytes = 1024,
        .MaxPendingReplyBytes = 1024,
        .RequestTimeout = std::chrono::milliseconds(10),
    }, clock);
    TClient client;
    follower.Request(client, 71);
    ASSERT_EQ(follower.Sent.size(), 1);
    const auto forwardedCookie = follower.Sent[0]->Cookie;

    clock->Current += std::chrono::milliseconds(10);
    follower.Processor.ProcessWaiting();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 71);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::TimedOut);

    auto late = NewHoldedMessage(TCommandResponse{.Cookie = forwardedCookie});
    follower.Processor.OnCommandResponse(late, follower.Leader);
    ASSERT_EQ(client.Replies.size(), 1);
    follower.Request(client, 72); // Expiration released the shared admission slot.
    ASSERT_EQ(follower.Sent.size(), 2);
}

TEST(Forwarding, nonzero_client_cookies_are_forwarded) {
    for (uint32_t cookie : {42u, UINT32_MAX}) {
        TFollower follower;
        TClient client;
        follower.Request(client, cookie);
        ASSERT_EQ(follower.Sent.size(), 1);
        follower.Reply(0);
        ASSERT_EQ(client.Replies.size(), 1);
        ASSERT_EQ(client.Replies[0].Cookie, cookie);
        ASSERT_EQ(client.Replies[0].Error, 0);
    }
}
TEST(Forwarding, zero_client_cookie_is_restored) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    ASSERT_EQ(follower.Sent.size(), 1);
    follower.Reply(0);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 0);
    ASSERT_STREQ(client.Replies[0].Data.c_str(), "answer");
}
TEST(Forwarding, forwarding_copies_request_and_marks_one_hop) {
    TFollower follower;
    TClient client;
    auto original = follower.Request(client, 0);
    ASSERT_EQ(original->Cookie, 0);
    ASSERT_EQ(original->Flags, TCommandRequest::EWrite);
    ASSERT_TRUE(follower.Sent[0]->Flags & TCommandRequest::EForwarded);
    ASSERT_TRUE(follower.Sent[0].RawData != original.RawData);
}
TEST(Forwarding, forwarding_extends_correlation_past_32_bit_cookie_range) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(follower.Processor, UINT32_MAX);
    TClient client;
    follower.Request(client, 51);
    follower.Request(client, 52);

    ASSERT_EQ(follower.Sent.size(), 1);
    ASSERT_EQ(follower.Sent[0]->Cookie, UINT32_MAX);
    ASSERT_EQ(follower.ExtendedSent.size(), 1);
    const auto extendedCookie = uint64_t(UINT32_MAX) + 1;
    ASSERT_TRUE(follower.ExtendedSent[0]->ForwardCookie == extendedCookie);
    ASSERT_EQ(follower.ExtendedSent[0]->ClientCookie, 52);
    ASSERT_TRUE(follower.ExtendedSent[0]->Flags & TCommandRequest::EForwarded);
    ASSERT_EQ(0, std::memcmp(follower.ExtendedSent[0]->Data, "value", 5));

    auto nested = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + 6);
    nested->Cookie = 52;
    nested->Index = 77;
    memcpy(nested->Data, "answer", 6);
    auto extendedReply = NewHoldedMessage<TForwardedCommandResponse>(
        sizeof(TForwardedCommandResponse) + 6);
    extendedReply->ForwardCookie = extendedCookie;
    extendedReply->Index = nested->Index;
    extendedReply->ClientCookie = nested->Cookie;
    extendedReply->ErrorCode = nested->ErrorCode;
    memcpy(extendedReply->Data, nested->Data, 6);
    follower.Processor.OnForwardedCommandResponse(extendedReply, follower.Leader);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 52);
    ASSERT_STREQ(client.Replies[0].Data.c_str(), "answer");

    follower.Reply(0);
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 51);
}
TEST(Forwarding, forwarding_cookie_exhaustion_never_wraps_or_reuses) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(follower.Processor, UINT64_MAX);
    TClient client;
    follower.Request(client, 61);
    follower.Request(client, 62);

    ASSERT_EQ(follower.ExtendedSent.size(), 1);
    ASSERT_TRUE(follower.ExtendedSent[0]->ForwardCookie == UINT64_MAX);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 62);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Failed);

    auto response = NewHoldedMessage<TForwardedCommandResponse>(sizeof(TForwardedCommandResponse) + 6);
    response->ForwardCookie = UINT64_MAX;
    memcpy(response->Data, "answer", 6);
    follower.Processor.OnForwardedCommandResponse(response, follower.Leader);
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 61);
    ASSERT_STREQ(client.Replies[1].Data.c_str(), "answer");
}
TEST(Forwarding, extended_forwarding_is_disabled_without_peer_capability) {
    TFollower follower;
    follower.Leader->ExtendedForwarding = false;
    TRequestProcessorTestAccess::StartForwardIdAt(
        follower.Processor, uint64_t(UINT32_MAX) + 1);
    TClient client;
    follower.Request(client, 64);

    ASSERT_TRUE(follower.ExtendedSent.empty());
    ASSERT_TRUE(follower.Sent.empty());
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 64);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Failed);
}
TEST(Forwarding, sessionized_forwarding_rejects_stale_processor_reply) {
    TFollower follower;
    follower.Leader->SessionizedForwarding = true;
    TClient oldClient, currentClient;
    auto oldProcessor = std::make_unique<TRequestProcessor>(
        follower.Raft, follower.Rsm, follower.Peers);
    follower.Request(*oldProcessor, oldClient, 71);
    ASSERT_EQ(follower.SessionSent.size(), 1);
    const auto oldSession = follower.SessionSent[0]->SessionId;
    const auto oldId = follower.SessionSent[0]->ForwardCookie;
    ASSERT_TRUE(oldSession != 0);
    oldProcessor.reset();

    TRequestProcessor currentProcessor{follower.Raft, follower.Rsm, follower.Peers};
    follower.Request(currentProcessor, currentClient, 72);
    ASSERT_EQ(follower.SessionSent.size(), 2);
    const auto currentSession = follower.SessionSent[1]->SessionId;
    const auto currentId = follower.SessionSent[1]->ForwardCookie;
    ASSERT_TRUE(currentSession != oldSession);
    ASSERT_TRUE(currentId == oldId);

    // A response from a pre-sessionized processor can still arrive in the
    // legacy COMMAND_RESPONSE shape on this retained peer connection.
    auto staleLegacy = NewHoldedMessage(TCommandResponse{.Cookie = uint32_t(oldId)});
    currentProcessor.OnCommandResponse(staleLegacy, follower.Leader);
    ASSERT_TRUE(currentClient.Replies.empty());

    auto stale = NewHoldedMessage<TSessionForwardedCommandResponse>(
        sizeof(TSessionForwardedCommandResponse) + 3);
    stale->SessionId = oldSession;
    stale->ForwardCookie = oldId;
    memcpy(stale->Data, "old", 3);
    currentProcessor.OnSessionForwardedCommandResponse(stale, follower.Leader);
    ASSERT_TRUE(currentClient.Replies.empty());

    auto current = NewHoldedMessage<TSessionForwardedCommandResponse>(
        sizeof(TSessionForwardedCommandResponse) + 3);
    current->SessionId = currentSession;
    current->ForwardCookie = currentId;
    memcpy(current->Data, "new", 3);
    currentProcessor.OnSessionForwardedCommandResponse(current, follower.Leader);
    ASSERT_EQ(currentClient.Replies.size(), 1);
    ASSERT_EQ(currentClient.Replies[0].Cookie, 72);
    ASSERT_STREQ(currentClient.Replies[0].Data.c_str(), "new");
}
TEST(Forwarding, oversized_extended_forwarding_fails_without_sending) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(
        follower.Processor, uint64_t(UINT32_MAX) + 1);
    TClient client;
    auto request = NewHoldedMessage<TCommandRequest>(TMessageLimits{}.MaxFrameBytes);
    request->Cookie = 63;
    request->Flags = TCommandRequest::EWrite;
    follower.Processor.OnCommandRequest(request, client.Endpoint);

    ASSERT_TRUE(follower.Sent.empty());
    ASSERT_TRUE(follower.ExtendedSent.empty());
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 63);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Overloaded);
}
TEST(Forwarding, extended_forwarded_request_returns_extended_response) {
    TFollower follower;
    std::vector<TMessageHolder<TMessage>> replies;
    auto peer = std::make_shared<TEndpoint>([&](auto message) { replies.push_back(std::move(message)); });
    auto request = NewHoldedMessage<TForwardedCommandRequest>(sizeof(TForwardedCommandRequest) + 5);
    request->ForwardCookie = uint64_t(UINT32_MAX) + 1;
    request->Flags = TCommandRequest::EWrite | TCommandRequest::EForwarded;
    request->ClientCookie = 91;
    memcpy(request->Data, "value", 5);
    follower.Processor.OnForwardedCommandRequest(request, peer);

    ASSERT_EQ(replies.size(), 1);
    auto response = replies.back().Cast<TForwardedCommandResponse>();
    ASSERT_TRUE(response->ForwardCookie == request->ForwardCookie);
    ASSERT_EQ(response->ClientCookie, 91);
    ASSERT_EQ(response->ErrorCode, TCommandResponse::Failed);
}
TEST(Forwarding, sessionized_forwarded_request_returns_sessionized_response) {
    TFollower follower;
    std::vector<TMessageHolder<TMessage>> replies;
    auto peer = std::make_shared<TEndpoint>([&](auto message) { replies.push_back(std::move(message)); });
    auto request = NewHoldedMessage<TSessionForwardedCommandRequest>(
        sizeof(TSessionForwardedCommandRequest) + 5);
    request->SessionId = 912;
    request->ForwardCookie = 44;
    request->Flags = TCommandRequest::EWrite | TCommandRequest::EForwarded;
    request->ClientCookie = 91;
    memcpy(request->Data, "value", 5);
    follower.Processor.OnSessionForwardedCommandRequest(request, peer);

    ASSERT_EQ(replies.size(), 1);
    auto response = replies.back().Cast<TSessionForwardedCommandResponse>();
    ASSERT_TRUE(response->SessionId == request->SessionId);
    ASSERT_TRUE(response->ForwardCookie == request->ForwardCookie);
    ASSERT_EQ(response->ClientCookie, 91);
    ASSERT_EQ(response->ErrorCode, TCommandResponse::Failed);
}
TEST(Forwarding, out_of_order_and_duplicate_replies_preserve_client_routes) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 0);
    follower.Request(second, 0);
    ASSERT_NE(follower.Sent[0]->Cookie, follower.Sent[1]->Cookie);
    follower.Reply(1);
    follower.Reply(1);
    ASSERT_TRUE(first.Replies.empty());
    ASSERT_EQ(second.Replies.size(), 1);
    ASSERT_EQ(second.Replies[0].Cookie, 0);
    follower.Reply(0);
    ASSERT_EQ(first.Replies.size(), 1);
    ASSERT_EQ(first.Replies[0].Cookie, 0);
}
TEST(Forwarding, forwarded_request_is_rejected_on_term_change) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.LearnLeader(3, 4);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 0);
    ASSERT_EQ(client.Replies[0].Error, 1);
    follower.Reply(0);
    ASSERT_EQ(client.Replies.size(), 1);
}
TEST(Forwarding, candidate_transition_rejects_forwarded_requests) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.Raft->ProcessTimeout(ITimeSource::Time{} + std::chrono::seconds(20));
    ASSERT_EQ(follower.Raft->CurrentStateName(), EState::CANDIDATE);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}
TEST(Forwarding, late_reply_prunes_stale_route_before_application_poll) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.LearnLeader(3, 4);
    follower.Reply(0); // No CheckStateChange/ProcessWaiting in between.
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
    ASSERT_EQ(client.Replies[0].Cookie, 0);
}
TEST(Forwarding, client_disconnect_releases_only_its_forwarded_route) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 0);
    follower.Request(second, 0);
    std::weak_ptr<INode> endpoint = first.Endpoint;
    follower.Processor.CleanUp(first.Endpoint);
    first.Endpoint.reset();
    ASSERT_TRUE(endpoint.expired());
    follower.Reply(0);
    ASSERT_TRUE(first.Replies.empty());
    follower.Reply(1);
    ASSERT_EQ(second.Replies.size(), 1);
    ASSERT_EQ(second.Replies[0].Error, 0);
}
TEST(Forwarding, already_forwarded_request_is_not_relayed_again) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0, TCommandRequest::EForwarded);
    ASSERT_TRUE(follower.Sent.empty());
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, 1);
}
TEST(Forwarding, nonzero_cookie_waits_for_leader_discovery) {
    TFollower follower(false);
    TClient client;
    follower.Request(client, 77);
    ASSERT_TRUE(client.Replies.empty());
    ASSERT_TRUE(follower.Sent.empty());
    follower.LearnLeader(1, 3);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(follower.Sent.size(), 1);
    follower.Reply(0);
    ASSERT_EQ(client.Replies[0].Cookie, 77);
}
// A node that knows no leader, such as one cut off from a majority, answers
// a queued request Failed once LeaderWaitTimeout passes, not at RequestTimeout.
TEST(Forwarding, leaderless_request_fails_after_leader_wait_timeout) {
    auto clock = std::make_shared<TManualTimeSource>();
    TFollower follower(false, TRequestProcessor::TAdmissionLimits{
        .MaxPendingRequests = 1,
        .RequestTimeout = std::chrono::seconds(30),
        .LeaderWaitTimeout = std::chrono::seconds(2),
    }, clock);
    TClient client;
    follower.Request(client, 77);
    clock->Current += std::chrono::milliseconds(1999);
    follower.Processor.CheckStateChange();
    ASSERT_TRUE(client.Replies.empty());
    clock->Current += std::chrono::milliseconds(1);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 77);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::Failed);
    ASSERT_TRUE(follower.Sent.empty());

    // The admission slot was released: the next request waits, and a leader
    // found within the bound gets it forwarded.
    follower.Request(client, 78);
    ASSERT_EQ(client.Replies.size(), 1);
    clock->Current += std::chrono::milliseconds(1500);
    follower.LearnLeader(1, 3);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(follower.Sent.size(), 1);
    clock->Current += std::chrono::seconds(5);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1); // Forwarded requests keep RequestTimeout.
    follower.Reply(0);
    ASSERT_EQ(client.Replies.size(), 2);
    ASSERT_EQ(client.Replies[1].Cookie, 78);
    ASSERT_EQ(client.Replies[1].Error, 0);
}
TEST(Forwarding, leaderless_request_waits_for_request_timeout_without_leader_wait_bound) {
    auto clock = std::make_shared<TManualTimeSource>();
    TFollower follower(false, TRequestProcessor::TAdmissionLimits{
        .RequestTimeout = std::chrono::seconds(30),
    }, clock);
    TClient client;
    follower.Request(client, 79);
    clock->Current += std::chrono::seconds(29);
    follower.Processor.CheckStateChange();
    ASSERT_TRUE(client.Replies.empty());
    clock->Current += std::chrono::seconds(1);
    follower.Processor.CheckStateChange();
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Error, TCommandResponse::TimedOut);
}
TEST(Forwarding, response_requires_original_peer_and_preserves_wire_message) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    auto response = follower.Response(0, 77);
    const auto cookie = response->Cookie;
    follower.Processor.OnCommandResponse(response);
    follower.Processor.OnCommandResponse(response, follower.Other);
    ASSERT_TRUE(client.Replies.empty());
    follower.Processor.OnCommandResponse(response, follower.Leader);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 0);
    ASSERT_EQ(client.Replies[0].Error, 77);
    ASSERT_EQ(response->Cookie, cookie);
}
TEST(Forwarding, peer_disconnect_cancels_once_and_does_not_reuse_cookies) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 42);
    follower.Request(second, 43);
    follower.Processor.OnPeerDisconnected(follower.Other);
    ASSERT_TRUE(first.Replies.empty());
    ASSERT_TRUE(second.Replies.empty());
    follower.Processor.OnPeerDisconnected(follower.Leader);
    follower.Processor.OnPeerDisconnected(follower.Leader);
    ASSERT_EQ(first.Replies.size(), 1);
    ASSERT_EQ(second.Replies.size(), 1);
    ASSERT_EQ(first.Replies[0].Cookie, 42);
    ASSERT_EQ(second.Replies[0].Cookie, 43);
    ASSERT_EQ(first.Replies[0].Error, 1);
    ASSERT_EQ(second.Replies[0].Error, 1);
    std::weak_ptr<INode> endpoint = first.Endpoint;
    first.Endpoint.reset();
    ASSERT_TRUE(endpoint.expired());
    TClient afterReconnect;
    follower.Request(afterReconnect, 44);
    ASSERT_TRUE(follower.Sent[2]->Cookie > follower.Sent[1]->Cookie);
    follower.Reply(0); // Late old-connection reply cannot redeem the new route.
    ASSERT_TRUE(afterReconnect.Replies.empty());
    follower.Reply(2);
    ASSERT_EQ(afterReconnect.Replies.size(), 1);
    ASSERT_EQ(afterReconnect.Replies[0].Cookie, 44);
    ASSERT_EQ(afterReconnect.Replies[0].Error, 0);
}
TEST(Forwarding, runtime_peer_endpoint_updates_forwarding_routes) {
    auto originalPeer = std::make_shared<TEndpoint>([](auto) {});
    std::vector<TMessageHolder<TCommandRequest>> sent;
    auto addedPeer = std::make_shared<TEndpoint>([&](auto message) {
        if (message->Type == uint32_t(EMessageType::COMMAND_REQUEST))
            sent.push_back(message.template Cast<TCommandRequest>());
    });
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 2,
        TNodeDict{{1, originalPeer}, {3, addedPeer}});
    // Model a transport target added after the request processor was created.
    TRequestProcessor processor{raft, std::make_shared<TDummyRsm>(), TNodeDict{{1, originalPeer}}};
    auto contact = NewHoldedMessage(TMessageEx{.Src = 3, .Dst = 2, .Term = 2},
        TAppendEntriesRequest{.LeaderId = 3});
    raft->Process(ITimeSource::Time{}, contact);
    ASSERT_EQ(raft->GetLeaderId(), 3);

    TClient client;
    auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    request->Cookie = 17;
    request->Flags = TCommandRequest::EWrite;
    memcpy(request->Data, "value", 5);
    processor.OnCommandRequest(request, client.Endpoint);
    ASSERT_TRUE(sent.empty()); // The new leader is not in the startup route map yet.

    processor.AddPeerEndpoint(3, addedPeer);
    processor.CheckStateChange();
    ASSERT_EQ(sent.size(), 1);
    ASSERT_TRUE(sent[0]->Flags & TCommandRequest::EForwarded);
    processor.OnCommandResponse(NewHoldedMessage(TCommandResponse{.Cookie = sent[0]->Cookie}), addedPeer);
    ASSERT_EQ(client.Replies.size(), 1);
    ASSERT_EQ(client.Replies[0].Cookie, 17);
    ASSERT_EQ(client.Replies[0].Error, 0);

    processor.RemovePeerEndpoint(3, addedPeer);
    TClient afterRemoval;
    request->Cookie = 18;
    processor.OnCommandRequest(request, afterRemoval.Endpoint);
    ASSERT_EQ(sent.size(), 1); // A removed endpoint is no longer a forwarding route.
}
}
