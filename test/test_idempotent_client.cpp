#include "../miniraft/idempotent_client.h"

#include <stdexcept>
#include <string>
#include <cstring>
#include <gtest/gtest.h>

namespace {
struct TMemoryClientStore final : IIdempotentClientStateStore {
    std::optional<TIdempotentClientSessionState> Saved;
    bool FailNextSave = false;

    std::optional<TIdempotentClientSessionState> Load() override { return Saved; }
    void Save(const TIdempotentClientSessionState& state) override {
        if (FailNextSave) {
            FailNextSave = false;
            throw std::runtime_error("injected state-store failure");
        }
        Saved = state;
    }
};

template<class F> void Reject(F&& f) {
    bool rejected = false;
    try { f(); } catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
}

TMessageHolder<TIdempotentCommandResponse> Response(
        const TMessageHolder<TIdempotentCommandRequest>& request, uint32_t error) {
    auto response = NewHoldedMessage<TIdempotentCommandResponse>();
    response->Epoch = request->Epoch;
    response->SessionIdHigh = request->SessionIdHigh;
    response->SessionIdLow = request->SessionIdLow;
    response->Sequence = request->Sequence;
    response->Index = error == TCommandResponse::Success ? 42 : 0;
    response->ErrorCode = error;
    return response;
}
}

TEST(IdempotentClient, client_persists_pending_identity_and_retries_after_restart) {
    auto store = std::make_shared<TMemoryClientStore>();
    TIdempotentClientSession client(store);
    Reject([&] { client.BeginWrite("work"); });

    client.StartSession(1, 0xabc, 0xdef);
    ASSERT_TRUE(store->Saved && store->Saved->Initialized);
    store->FailNextSave = true;
    Reject([&] { client.BeginWrite("work", 9); });
    ASSERT_FALSE(client.State().HasPending);
    ASSERT_FALSE(store->Saved->HasPending);

    auto request = client.BeginWrite("work", 9);
    ASSERT_TRUE(client.State().HasPending);
    ASSERT_TRUE(store->Saved->HasPending);
    ASSERT_TRUE(store->Saved->PendingPayload == "work");
    auto retry = client.BeginWrite("work", 10);
    ASSERT_EQ(retry->Epoch, request->Epoch);
    ASSERT_EQ(retry->SessionIdHigh, request->SessionIdHigh);
    ASSERT_EQ(retry->SessionIdLow, request->SessionIdLow);
    ASSERT_EQ(retry->Sequence, request->Sequence);
    ASSERT_EQ(retry->Cookie, 10);
    Reject([&] { client.BeginWrite("other", 11); });

    auto unrelated = Response(request, TCommandResponse::Success);
    unrelated->Sequence++;
    ASSERT_FALSE(client.Complete(unrelated));
    ASSERT_FALSE(client.Complete(Response(request, TCommandResponse::TimedOut)));
    ASSERT_TRUE(client.State().HasPending);

    TIdempotentClientSession restarted(store);
    auto afterRestart = restarted.RetryPending(12);
    ASSERT_EQ(afterRestart->Epoch, request->Epoch);
    ASSERT_EQ(afterRestart->SessionIdHigh, request->SessionIdHigh);
    ASSERT_EQ(afterRestart->SessionIdLow, request->SessionIdLow);
    ASSERT_EQ(afterRestart->Sequence, request->Sequence);
    ASSERT_TRUE(std::string(afterRestart->Data,
        afterRestart->Len - sizeof(TIdempotentCommandRequest)) == "work");

    store->FailNextSave = true;
    Reject([&] { restarted.Complete(Response(afterRestart, TCommandResponse::Success)); });
    ASSERT_TRUE(restarted.State().HasPending);
    ASSERT_TRUE(store->Saved->HasPending);

    TIdempotentClientSession recovered(store);
    auto finalRetry = recovered.RetryPending(13);
    ASSERT_TRUE(recovered.Complete(Response(finalRetry, TCommandResponse::Success)));
    ASSERT_FALSE(recovered.State().HasPending);
    ASSERT_EQ(recovered.State().NextSequence, 2);
    ASSERT_FALSE(store->Saved->HasPending);
    ASSERT_EQ(store->Saved->NextSequence, 2);

    auto second = recovered.BeginWrite("next", 14);
    ASSERT_EQ(second->Sequence, 2);
    Reject([&] { recovered.StartSession(1, 0xabc, 0xdef); });
    ASSERT_TRUE(recovered.Complete(Response(second, TCommandResponse::Success)));
    recovered.StartSession(2, 0xabc, 0xdef);
    ASSERT_EQ(recovered.State().Epoch, 2);
    ASSERT_EQ(recovered.State().NextSequence, 1);
}

TEST(IdempotentClient, client_replaces_only_a_matching_terminal_session) {
    auto store = std::make_shared<TMemoryClientStore>();
    TIdempotentClientSession client(store);
    client.StartSession(1, 2, 3);
    auto pending = client.BeginWrite("pending");
    auto closed = Response(pending, TCommandResponse::SessionClosed);
    ASSERT_FALSE(client.ReplaceTerminalSession(closed, 1, 2, 4)); // No committed index.
    closed->Index = 10;
    ++closed->Sequence;
    ASSERT_FALSE(client.ReplaceTerminalSession(closed, 1, 2, 4));
    --closed->Sequence;
    auto timedOut = Response(pending, TCommandResponse::TimedOut);
    ASSERT_FALSE(client.ReplaceTerminalSession(timedOut, 1, 2, 4));
    Reject([&] { client.ReplaceTerminalSession(closed, 1, 2, 3); });

    store->FailNextSave = true;
    Reject([&] { client.ReplaceTerminalSession(closed, 1, 2, 4); });
    ASSERT_TRUE(client.State().HasPending);
    ASSERT_TRUE(store->Saved == client.State());
    ASSERT_TRUE(client.ReplaceTerminalSession(closed, 1, 2, 4));

    TIdempotentClientSession recovered(store);
    ASSERT_FALSE(recovered.State().HasPending);
    auto next = recovered.BeginWrite("new payload");
    ASSERT_EQ(next->Sequence, 1);
    ASSERT_EQ(next->SessionIdLow, 4);
    auto stale = Response(next, TCommandResponse::StaleEpoch);
    stale->Index = 12;
    ASSERT_TRUE(recovered.ReplaceTerminalSession(stale, 2, 2, 5));
    ASSERT_EQ(store->Saved->Epoch, 2);
}
