#include <miniraft/raft.h>
#include <functional>
#include <string>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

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
void test_oversized_read_reply_becomes_error_reply(void**) {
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
    assert_int_equal(replies.size(), 2);
    for (size_t i = 0; i < replies.size(); ++i) {
        assert_int_equal(replies[i]->Cookie, 7 + i);
        assert_int_equal(replies[i]->ErrorCode, TCommandResponse::Failed);
        assert_int_equal(replies[i]->Len, sizeof(TCommandResponse));
    }
}

void test_malformed_forwarded_reply_does_not_consume_route(void**) {
    TFollower follower; TClient client;
    follower.Request(client, 42);
    auto response = follower.Response(0);
    response->Len += 8;
    bool rejected = false;
    try { follower.Processor.OnCommandResponse(response, follower.Leader); }
    catch (const TMessageError&) { rejected = true; }
    assert_true(rejected); assert_true(client.Replies.empty());
    auto wrong = follower.Response(0);
    wrong->Type = uint32_t(EMessageType::LOG_ENTRY);
    rejected = false;
    try { follower.Processor.OnCommandResponse(wrong, follower.Leader); }
    catch (const TMessageError&) { rejected = true; }
    assert_true(rejected); assert_true(client.Replies.empty());
    follower.Reply(0);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 42);
    assert_string_equal(client.Replies[0].Data.c_str(), "answer");
}

void test_forwarded_send_rejection_fails_client_and_discards_route(void**) {
    TFollower follower;
    TClient client;
    follower.Leader->Accept = false;
    follower.Request(client, 42);

    assert_int_equal(follower.Leader->Rejected.size(), 1);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 42);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Overloaded);

    const auto forwarded = follower.Leader->Rejected[0].Cast<TCommandRequest>();
    auto lateReply = NewHoldedMessage(TCommandResponse{.Cookie = forwarded->Cookie});
    follower.Processor.OnCommandResponse(lateReply, follower.Leader);
    assert_int_equal(client.Replies.size(), 1);
}

void test_idempotent_requests_are_explicitly_rejected_before_forwarding_or_append(void**) {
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

    assert_int_equal(client.Replies.size(), 1);
    const auto& response = client.Replies.front();
    assert_int_equal(response->Epoch, 4);
    assert_int_equal(response->SessionIdHigh, 12);
    assert_int_equal(response->SessionIdLow, 34);
    assert_int_equal(response->Sequence, 9);
    assert_int_equal(response->Cookie, 77);
    assert_int_equal(response->ErrorCode, TCommandResponse::Unsupported);
    assert_int_equal(follower.Raft->GetState()->LastLogIndex, 0);
    assert_true(follower.Sent.empty());
    assert_true(follower.Leader->Rejected.empty());
}

void test_forwarded_requests_share_admission_budget_and_release_it(void**) {
    TFollower follower(true, TRequestProcessor::TAdmissionLimits{
        .MaxPendingRequests = 1,
        .MaxPendingRequestBytes = 1024,
        .MaxPendingReplyBytes = 1024,
    });
    TClient first, second;
    follower.Request(first, 11);
    assert_int_equal(follower.Sent.size(), 1);
    follower.Request(second, 22);
    assert_int_equal(follower.Sent.size(), 1);
    assert_int_equal(second.Replies.size(), 1);
    assert_int_equal(second.Replies[0].Cookie, 22);
    assert_int_equal(second.Replies[0].Error, TCommandResponse::Overloaded);

    follower.Reply(0);
    assert_int_equal(first.Replies.size(), 1);
    follower.Request(second, 23); // Completing the route releases its reservation.
    assert_int_equal(follower.Sent.size(), 2);
    follower.Processor.CleanUp(second.Endpoint);
    follower.Request(second, 24); // Disconnect cleanup releases the replacement route.
    assert_int_equal(follower.Sent.size(), 3);
}

void test_forwarded_request_deadline_removes_route_and_ignores_late_reply(void**) {
    auto clock = std::make_shared<TManualTimeSource>();
    TFollower follower(true, TRequestProcessor::TAdmissionLimits{
        .MaxPendingRequests = 2,
        .MaxPendingRequestBytes = 1024,
        .MaxPendingReplyBytes = 1024,
        .RequestTimeout = std::chrono::milliseconds(10),
    }, clock);
    TClient client;
    follower.Request(client, 71);
    assert_int_equal(follower.Sent.size(), 1);
    const auto forwardedCookie = follower.Sent[0]->Cookie;

    clock->Current += std::chrono::milliseconds(10);
    follower.Processor.ProcessWaiting();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 71);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::TimedOut);

    auto late = NewHoldedMessage(TCommandResponse{.Cookie = forwardedCookie});
    follower.Processor.OnCommandResponse(late, follower.Leader);
    assert_int_equal(client.Replies.size(), 1);
    follower.Request(client, 72); // Expiration released the shared admission slot.
    assert_int_equal(follower.Sent.size(), 2);
}

void test_nonzero_client_cookies_are_forwarded(void**) {
    for (uint32_t cookie : {42u, UINT32_MAX}) {
        TFollower follower;
        TClient client;
        follower.Request(client, cookie);
        assert_int_equal(follower.Sent.size(), 1);
        follower.Reply(0);
        assert_int_equal(client.Replies.size(), 1);
        assert_int_equal(client.Replies[0].Cookie, cookie);
        assert_int_equal(client.Replies[0].Error, 0);
    }
}
void test_zero_client_cookie_is_restored(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    assert_int_equal(follower.Sent.size(), 1);
    follower.Reply(0);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 0);
    assert_string_equal(client.Replies[0].Data.c_str(), "answer");
}
void test_forwarding_copies_request_and_marks_one_hop(void**) {
    TFollower follower;
    TClient client;
    auto original = follower.Request(client, 0);
    assert_int_equal(original->Cookie, 0);
    assert_int_equal(original->Flags, TCommandRequest::EWrite);
    assert_true(follower.Sent[0]->Flags & TCommandRequest::EForwarded);
    assert_true(follower.Sent[0].RawData != original.RawData);
}
void test_forwarding_extends_correlation_past_32_bit_cookie_range(void**) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(follower.Processor, UINT32_MAX);
    TClient client;
    follower.Request(client, 51);
    follower.Request(client, 52);

    assert_int_equal(follower.Sent.size(), 1);
    assert_int_equal(follower.Sent[0]->Cookie, UINT32_MAX);
    assert_int_equal(follower.ExtendedSent.size(), 1);
    const auto extendedCookie = uint64_t(UINT32_MAX) + 1;
    assert_true(follower.ExtendedSent[0]->ForwardCookie == extendedCookie);
    assert_int_equal(follower.ExtendedSent[0]->ClientCookie, 52);
    assert_true(follower.ExtendedSent[0]->Flags & TCommandRequest::EForwarded);
    assert_memory_equal(follower.ExtendedSent[0]->Data, "value", 5);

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
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 52);
    assert_string_equal(client.Replies[0].Data.c_str(), "answer");

    follower.Reply(0);
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 51);
}
void test_forwarding_cookie_exhaustion_never_wraps_or_reuses(void**) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(follower.Processor, UINT64_MAX);
    TClient client;
    follower.Request(client, 61);
    follower.Request(client, 62);

    assert_int_equal(follower.ExtendedSent.size(), 1);
    assert_true(follower.ExtendedSent[0]->ForwardCookie == UINT64_MAX);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 62);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Failed);

    auto response = NewHoldedMessage<TForwardedCommandResponse>(sizeof(TForwardedCommandResponse) + 6);
    response->ForwardCookie = UINT64_MAX;
    memcpy(response->Data, "answer", 6);
    follower.Processor.OnForwardedCommandResponse(response, follower.Leader);
    assert_int_equal(client.Replies.size(), 2);
    assert_int_equal(client.Replies[1].Cookie, 61);
    assert_string_equal(client.Replies[1].Data.c_str(), "answer");
}
void test_extended_forwarding_is_disabled_without_peer_capability(void**) {
    TFollower follower;
    follower.Leader->ExtendedForwarding = false;
    TRequestProcessorTestAccess::StartForwardIdAt(
        follower.Processor, uint64_t(UINT32_MAX) + 1);
    TClient client;
    follower.Request(client, 64);

    assert_true(follower.ExtendedSent.empty());
    assert_true(follower.Sent.empty());
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 64);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Failed);
}
void test_sessionized_forwarding_rejects_stale_processor_reply(void**) {
    TFollower follower;
    follower.Leader->SessionizedForwarding = true;
    TClient oldClient, currentClient;
    auto oldProcessor = std::make_unique<TRequestProcessor>(
        follower.Raft, follower.Rsm, follower.Peers);
    follower.Request(*oldProcessor, oldClient, 71);
    assert_int_equal(follower.SessionSent.size(), 1);
    const auto oldSession = follower.SessionSent[0]->SessionId;
    const auto oldId = follower.SessionSent[0]->ForwardCookie;
    assert_true(oldSession != 0);
    oldProcessor.reset();

    TRequestProcessor currentProcessor{follower.Raft, follower.Rsm, follower.Peers};
    follower.Request(currentProcessor, currentClient, 72);
    assert_int_equal(follower.SessionSent.size(), 2);
    const auto currentSession = follower.SessionSent[1]->SessionId;
    const auto currentId = follower.SessionSent[1]->ForwardCookie;
    assert_true(currentSession != oldSession);
    assert_true(currentId == oldId);

    // A response from a pre-sessionized processor can still arrive in the
    // legacy COMMAND_RESPONSE shape on this retained peer connection.
    auto staleLegacy = NewHoldedMessage(TCommandResponse{.Cookie = uint32_t(oldId)});
    currentProcessor.OnCommandResponse(staleLegacy, follower.Leader);
    assert_true(currentClient.Replies.empty());

    auto stale = NewHoldedMessage<TSessionForwardedCommandResponse>(
        sizeof(TSessionForwardedCommandResponse) + 3);
    stale->SessionId = oldSession;
    stale->ForwardCookie = oldId;
    memcpy(stale->Data, "old", 3);
    currentProcessor.OnSessionForwardedCommandResponse(stale, follower.Leader);
    assert_true(currentClient.Replies.empty());

    auto current = NewHoldedMessage<TSessionForwardedCommandResponse>(
        sizeof(TSessionForwardedCommandResponse) + 3);
    current->SessionId = currentSession;
    current->ForwardCookie = currentId;
    memcpy(current->Data, "new", 3);
    currentProcessor.OnSessionForwardedCommandResponse(current, follower.Leader);
    assert_int_equal(currentClient.Replies.size(), 1);
    assert_int_equal(currentClient.Replies[0].Cookie, 72);
    assert_string_equal(currentClient.Replies[0].Data.c_str(), "new");
}
void test_oversized_extended_forwarding_fails_without_sending(void**) {
    TFollower follower;
    TRequestProcessorTestAccess::StartForwardIdAt(
        follower.Processor, uint64_t(UINT32_MAX) + 1);
    TClient client;
    auto request = NewHoldedMessage<TCommandRequest>(TMessageLimits{}.MaxFrameBytes);
    request->Cookie = 63;
    request->Flags = TCommandRequest::EWrite;
    follower.Processor.OnCommandRequest(request, client.Endpoint);

    assert_true(follower.Sent.empty());
    assert_true(follower.ExtendedSent.empty());
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 63);
    assert_int_equal(client.Replies[0].Error, TCommandResponse::Overloaded);
}
void test_extended_forwarded_request_returns_extended_response(void**) {
    TFollower follower;
    std::vector<TMessageHolder<TMessage>> replies;
    auto peer = std::make_shared<TEndpoint>([&](auto message) { replies.push_back(std::move(message)); });
    auto request = NewHoldedMessage<TForwardedCommandRequest>(sizeof(TForwardedCommandRequest) + 5);
    request->ForwardCookie = uint64_t(UINT32_MAX) + 1;
    request->Flags = TCommandRequest::EWrite | TCommandRequest::EForwarded;
    request->ClientCookie = 91;
    memcpy(request->Data, "value", 5);
    follower.Processor.OnForwardedCommandRequest(request, peer);

    assert_int_equal(replies.size(), 1);
    auto response = replies.back().Cast<TForwardedCommandResponse>();
    assert_true(response->ForwardCookie == request->ForwardCookie);
    assert_int_equal(response->ClientCookie, 91);
    assert_int_equal(response->ErrorCode, TCommandResponse::Failed);
}
void test_sessionized_forwarded_request_returns_sessionized_response(void**) {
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

    assert_int_equal(replies.size(), 1);
    auto response = replies.back().Cast<TSessionForwardedCommandResponse>();
    assert_true(response->SessionId == request->SessionId);
    assert_true(response->ForwardCookie == request->ForwardCookie);
    assert_int_equal(response->ClientCookie, 91);
    assert_int_equal(response->ErrorCode, TCommandResponse::Failed);
}
void test_out_of_order_and_duplicate_replies_preserve_client_routes(void**) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 0);
    follower.Request(second, 0);
    assert_int_not_equal(follower.Sent[0]->Cookie, follower.Sent[1]->Cookie);
    follower.Reply(1);
    follower.Reply(1);
    assert_true(first.Replies.empty());
    assert_int_equal(second.Replies.size(), 1);
    assert_int_equal(second.Replies[0].Cookie, 0);
    follower.Reply(0);
    assert_int_equal(first.Replies.size(), 1);
    assert_int_equal(first.Replies[0].Cookie, 0);
}
void test_forwarded_request_is_rejected_on_term_change(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.LearnLeader(3, 4);
    follower.Processor.CheckStateChange();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 0);
    assert_int_equal(client.Replies[0].Error, 1);
    follower.Reply(0);
    assert_int_equal(client.Replies.size(), 1);
}
void test_candidate_transition_rejects_forwarded_requests(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.Raft->ProcessTimeout(ITimeSource::Time{} + std::chrono::seconds(20));
    assert_int_equal(follower.Raft->CurrentStateName(), EState::CANDIDATE);
    follower.Processor.CheckStateChange();
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}
void test_late_reply_prunes_stale_route_before_application_poll(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    follower.LearnLeader(3, 4);
    follower.Reply(0); // No CheckStateChange/ProcessWaiting in between.
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
    assert_int_equal(client.Replies[0].Cookie, 0);
}
void test_client_disconnect_releases_only_its_forwarded_route(void**) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 0);
    follower.Request(second, 0);
    std::weak_ptr<INode> endpoint = first.Endpoint;
    follower.Processor.CleanUp(first.Endpoint);
    first.Endpoint.reset();
    assert_true(endpoint.expired());
    follower.Reply(0);
    assert_true(first.Replies.empty());
    follower.Reply(1);
    assert_int_equal(second.Replies.size(), 1);
    assert_int_equal(second.Replies[0].Error, 0);
}
void test_already_forwarded_request_is_not_relayed_again(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0, TCommandRequest::EForwarded);
    assert_true(follower.Sent.empty());
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Error, 1);
}
void test_nonzero_cookie_waits_for_leader_discovery(void**) {
    TFollower follower(false);
    TClient client;
    follower.Request(client, 77);
    assert_true(client.Replies.empty());
    assert_true(follower.Sent.empty());
    follower.LearnLeader(1, 3);
    follower.Processor.CheckStateChange();
    assert_int_equal(follower.Sent.size(), 1);
    follower.Reply(0);
    assert_int_equal(client.Replies[0].Cookie, 77);
}
void test_response_requires_original_peer_and_preserves_wire_message(void**) {
    TFollower follower;
    TClient client;
    follower.Request(client, 0);
    auto response = follower.Response(0, 77);
    const auto cookie = response->Cookie;
    follower.Processor.OnCommandResponse(response);
    follower.Processor.OnCommandResponse(response, follower.Other);
    assert_true(client.Replies.empty());
    follower.Processor.OnCommandResponse(response, follower.Leader);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 0);
    assert_int_equal(client.Replies[0].Error, 77);
    assert_int_equal(response->Cookie, cookie);
}
void test_peer_disconnect_cancels_once_and_does_not_reuse_cookies(void**) {
    TFollower follower;
    TClient first, second;
    follower.Request(first, 42);
    follower.Request(second, 43);
    follower.Processor.OnPeerDisconnected(follower.Other);
    assert_true(first.Replies.empty());
    assert_true(second.Replies.empty());
    follower.Processor.OnPeerDisconnected(follower.Leader);
    follower.Processor.OnPeerDisconnected(follower.Leader);
    assert_int_equal(first.Replies.size(), 1);
    assert_int_equal(second.Replies.size(), 1);
    assert_int_equal(first.Replies[0].Cookie, 42);
    assert_int_equal(second.Replies[0].Cookie, 43);
    assert_int_equal(first.Replies[0].Error, 1);
    assert_int_equal(second.Replies[0].Error, 1);
    std::weak_ptr<INode> endpoint = first.Endpoint;
    first.Endpoint.reset();
    assert_true(endpoint.expired());
    TClient afterReconnect;
    follower.Request(afterReconnect, 44);
    assert_true(follower.Sent[2]->Cookie > follower.Sent[1]->Cookie);
    follower.Reply(0); // Late old-connection reply cannot redeem the new route.
    assert_true(afterReconnect.Replies.empty());
    follower.Reply(2);
    assert_int_equal(afterReconnect.Replies.size(), 1);
    assert_int_equal(afterReconnect.Replies[0].Cookie, 44);
    assert_int_equal(afterReconnect.Replies[0].Error, 0);
}
void test_runtime_peer_endpoint_updates_forwarding_routes(void**) {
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
    assert_int_equal(raft->GetLeaderId(), 3);

    TClient client;
    auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + 5);
    request->Cookie = 17;
    request->Flags = TCommandRequest::EWrite;
    memcpy(request->Data, "value", 5);
    processor.OnCommandRequest(request, client.Endpoint);
    assert_true(sent.empty()); // The new leader is not in the startup route map yet.

    processor.AddPeerEndpoint(3, addedPeer);
    processor.CheckStateChange();
    assert_int_equal(sent.size(), 1);
    assert_true(sent[0]->Flags & TCommandRequest::EForwarded);
    processor.OnCommandResponse(NewHoldedMessage(TCommandResponse{.Cookie = sent[0]->Cookie}), addedPeer);
    assert_int_equal(client.Replies.size(), 1);
    assert_int_equal(client.Replies[0].Cookie, 17);
    assert_int_equal(client.Replies[0].Error, 0);

    processor.RemovePeerEndpoint(3, addedPeer);
    TClient afterRemoval;
    request->Cookie = 18;
    processor.OnCommandRequest(request, afterRemoval.Endpoint);
    assert_int_equal(sent.size(), 1); // A removed endpoint is no longer a forwarding route.
}
}

int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_malformed_forwarded_reply_does_not_consume_route),
        cmocka_unit_test(test_oversized_read_reply_becomes_error_reply),
        cmocka_unit_test(test_forwarded_send_rejection_fails_client_and_discards_route),
        cmocka_unit_test(test_idempotent_requests_are_explicitly_rejected_before_forwarding_or_append),
        cmocka_unit_test(test_forwarded_requests_share_admission_budget_and_release_it),
        cmocka_unit_test(test_forwarded_request_deadline_removes_route_and_ignores_late_reply),
        cmocka_unit_test(test_nonzero_client_cookies_are_forwarded),
        cmocka_unit_test(test_zero_client_cookie_is_restored),
        cmocka_unit_test(test_forwarding_copies_request_and_marks_one_hop),
        cmocka_unit_test(test_forwarding_extends_correlation_past_32_bit_cookie_range),
        cmocka_unit_test(test_forwarding_cookie_exhaustion_never_wraps_or_reuses),
        cmocka_unit_test(test_extended_forwarding_is_disabled_without_peer_capability),
        cmocka_unit_test(test_sessionized_forwarding_rejects_stale_processor_reply),
        cmocka_unit_test(test_oversized_extended_forwarding_fails_without_sending),
        cmocka_unit_test(test_extended_forwarded_request_returns_extended_response),
        cmocka_unit_test(test_sessionized_forwarded_request_returns_sessionized_response),
        cmocka_unit_test(test_out_of_order_and_duplicate_replies_preserve_client_routes),
        cmocka_unit_test(test_forwarded_request_is_rejected_on_term_change),
        cmocka_unit_test(test_candidate_transition_rejects_forwarded_requests),
        cmocka_unit_test(test_late_reply_prunes_stale_route_before_application_poll),
        cmocka_unit_test(test_client_disconnect_releases_only_its_forwarded_route),
        cmocka_unit_test(test_already_forwarded_request_is_not_relayed_again),
        cmocka_unit_test(test_nonzero_cookie_waits_for_leader_discovery),
        cmocka_unit_test(test_response_requires_original_peer_and_preserves_wire_message),
        cmocka_unit_test(test_peer_disconnect_cancels_once_and_does_not_reuse_cookies),
        cmocka_unit_test(test_runtime_peer_endpoint_updates_forwarding_routes),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
