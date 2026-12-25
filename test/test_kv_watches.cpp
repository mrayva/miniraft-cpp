#include "../examples/kv.h"
#include "../examples/kv_messages.h"
#include "../examples/kv_ops.h"

#include <miniraft/raft.h>

#include <cstring>
#include <gtest/gtest.h>

using namespace NKvOps;
using EType = TWatchEvent::EType;

namespace {

struct TConnection : INode {
    struct TFrame { uint32_t Cookie, Error; TWatchResponse Response; };
    std::vector<TFrame> Frames;
    bool Accept = true;
    void Send(TMessageHolder<TMessage> message) override {
        auto frame = message.Cast<TCommandResponse>();
        const std::string_view data(frame->Data, frame->Len - sizeof(TCommandResponse));
        TFrame item{frame->Cookie, frame->ErrorCode, {}};
        if (frame->ErrorCode == TCommandResponse::Success || frame->ErrorCode == TCommandResponse::StreamEnded)
            item.Response = DecodeWatchResponse(data);
        Frames.push_back(std::move(item));
    }
    bool TrySend(TMessageHolder<TMessage> message) override {
        if (!Accept) return false;
        Send(std::move(message));
        return true;
    }
    void Drain() override {}
    // The events of every frame for cookie, in order.
    std::vector<TWatchEvent> Events(uint32_t cookie) const {
        std::vector<TWatchEvent> events;
        for (const auto& frame : Frames) {
            if (frame.Cookie != cookie) continue;
            events.insert(events.end(), frame.Response.Events.begin(), frame.Response.Events.end());
        }
        return events;
    }
};

struct TFixture {
    std::shared_ptr<TKv> Kv;
    std::shared_ptr<TRaft> Raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    std::unique_ptr<TRequestProcessor> Processor;
    std::shared_ptr<TConnection> Client = std::make_shared<TConnection>();
    uint64_t Index = 0;

    explicit TFixture(std::shared_ptr<TKv> kv = std::make_shared<TKv>()) : Kv(std::move(kv)) {
        Processor = std::make_unique<TRequestProcessor>(Raft, Kv, TNodeDict{});
    }
    void Watch(uint32_t cookie, TWatchRequest request, std::shared_ptr<TConnection> client = {}) {
        auto message = MakeWatchRequest(request);
        message->Cookie = cookie;
        Processor->OnCommandRequest(message, client ? client : Client);
    }
    uint64_t Write(const TMessageHolder<TCommandRequest>& command) {
        Kv->Validate(command);
        Kv->Write(Kv->Prepare(command), ++Index);
        return Index;
    }
    uint64_t Put(const std::string& key, const std::string& value, uint64_t lease = 0) {
        return Write(MakeTxnRequest({.Success = {TPutOp{.Key = key, .Value = value, .Lease = lease}}}));
    }
    uint64_t Delete(const std::string& key, const std::string& end = {}) {
        return Write(MakeTxnRequest({.Success = {TDeleteOp{.Key = key, .RangeEnd = end}}}));
    }
};

TWatchEvent PutEvent(std::string key, std::string value, uint64_t create, uint64_t mod, uint64_t version) {
    return {EType::Put, {std::move(key), std::move(value), create, mod, version, 0}, std::nullopt};
}

TWatchEvent DeleteEvent(std::string key, uint64_t revision) {
    return {EType::Delete, {.Key = std::move(key), .ModRevision = revision}, std::nullopt};
}

}

TEST(KvWatches, a_watch_sees_changes_to_its_keys_only) {
    TFixture fixture;
    fixture.Put("a", "0");
    fixture.Watch(1, {.Key = "a"});
    fixture.Watch(2, {.Key = "p/", .RangeEnd = "p0"});
    ASSERT_EQ(fixture.Client->Frames.size(), 2u);
    ASSERT_TRUE(fixture.Client->Frames[0].Response.Created);
    ASSERT_EQ(fixture.Client->Frames[0].Response.Revision, 1u);
    fixture.Put("a", "1");          // 2
    fixture.Put("b", "x");          // 3: nobody's.
    fixture.Put("p/1", "y");        // 4
    fixture.Delete("a");            // 5
    fixture.Write(MakeTxnRequest({.Success = {TPutOp{.Key = "p/2", .Value = "z"}, TPutOp{.Key = "p/3", .Value = "w"}}}));
    ASSERT_EQ(fixture.Client->Events(1), (std::vector{PutEvent("a", "1", 1, 2, 2), DeleteEvent("a", 5)}));
    ASSERT_EQ(fixture.Client->Events(2), (std::vector{PutEvent("p/1", "y", 4, 4, 1), PutEvent("p/2", "z", 6, 6, 1),
                                                       PutEvent("p/3", "w", 6, 6, 1)}));
    // A transaction's changes go out in one frame at its revision.
    const auto& last = fixture.Client->Frames.back();
    ASSERT_EQ(last.Cookie, 2u);
    ASSERT_EQ(last.Response.Revision, 6u);
    ASSERT_EQ(last.Response.Events.size(), 2u);
}

TEST(KvWatches, filters_and_previous_values) {
    TFixture fixture;
    fixture.Watch(1, {.Key = "k", .PrevKv = true, .NoDelete = true});
    fixture.Watch(2, {.Key = "k", .NoPut = true});
    fixture.Put("k", "1");
    fixture.Put("k", "2");
    fixture.Delete("k");
    auto puts = fixture.Client->Events(1);
    ASSERT_EQ(puts.size(), 2u);
    ASSERT_FALSE(puts[0].PrevKv);
    ASSERT_EQ(puts[1].PrevKv, (TKeyValue{"k", "1", 1, 1, 1, 0}));
    ASSERT_EQ(fixture.Client->Events(2), std::vector{DeleteEvent("k", 3)});
}

TEST(KvWatches, a_watch_catches_up_from_history_then_follows) {
    TFixture fixture;
    fixture.Put("k", "1");  // 1
    fixture.Put("k", "2");  // 2
    fixture.Put("k", "3");  // 3
    fixture.Watch(1, {.Key = "k", .StartRevision = 2});
    ASSERT_EQ(fixture.Client->Events(1), (std::vector{PutEvent("k", "2", 1, 2, 2), PutEvent("k", "3", 1, 3, 3)}));
    fixture.Put("k", "4");
    ASSERT_EQ(fixture.Client->Events(1).back(), PutEvent("k", "4", 1, 4, 4));
    // Start 0: only changes after now. A start in the future skips until it.
    fixture.Watch(2, {.Key = "k"});
    fixture.Watch(3, {.Key = "k", .StartRevision = 7});
    fixture.Put("k", "5");  // 5
    fixture.Put("k", "6");  // 6
    fixture.Put("k", "7");  // 7
    ASSERT_EQ(fixture.Client->Events(2).size(), 3u);
    ASSERT_EQ(fixture.Client->Events(3), std::vector{PutEvent("k", "7", 1, 7, 7)});
}

TEST(KvWatches, a_start_revision_lost_from_history_is_refused) {
    auto kv = std::make_shared<TKv>();
    kv->SetWatchHistoryLimits(3, 1 << 20);
    TFixture fixture(kv);
    for (int i = 0; i < 5; ++i) fixture.Put("k", std::to_string(i));  // 1..5; 3..5 kept.
    ASSERT_EQ(kv->WatchCompactRevision(), 2u);
    fixture.Watch(1, {.Key = "k", .StartRevision = 2});
    const auto& refused = fixture.Client->Frames.back();
    ASSERT_EQ(refused.Error, TCommandResponse::StreamEnded);
    ASSERT_TRUE(refused.Response.Created && refused.Response.Canceled);
    ASSERT_EQ(refused.Response.CompactRevision, 2u);
    ASSERT_EQ(refused.Response.CancelReason, "etcdserver: mvcc: required revision has been compacted");
    ASSERT_EQ(kv->WatchCount(), 0u);
    // The revision after it is still whole.
    fixture.Watch(2, {.Key = "k", .StartRevision = 3});
    ASSERT_EQ(fixture.Client->Events(2).size(), 3u);
    // A transaction's revision leaves the history whole.
    fixture.Write(MakeTxnRequest({.Success = {TPutOp{.Key = "x", .Value = "1"}, TPutOp{.Key = "y", .Value = "1"},
                                              TPutOp{.Key = "z", .Value = "1"}}}));
    ASSERT_EQ(kv->WatchCompactRevision(), 5u);
}

TEST(KvWatches, cancel_progress_and_progress_notifications) {
    TFixture fixture;
    fixture.Watch(1, {.Key = "a", .ProgressNotify = true});
    fixture.Watch(2, {.Key = "b", .ProgressNotify = true});
    fixture.Watch(3, {.Key = "c"});
    fixture.Put("a", "1");
    auto& frames = fixture.Client->Frames;
    frames.clear();
    // Watch 1 had a frame since the last round; 3 did not ask.
    fixture.Kv->NotifyWatchProgress();
    ASSERT_EQ(frames.size(), 1u);
    ASSERT_EQ(frames[0].Cookie, 2u);
    ASSERT_EQ(frames[0].Response.Revision, 1u);
    ASSERT_TRUE(frames[0].Response.Events.empty());
    fixture.Kv->NotifyWatchProgress();
    ASSERT_EQ(frames.size(), 3u);  // Both idle now.
    // Asked for: a frame with the current revision.
    fixture.Watch(3, {.Action = TWatchRequest::EAction::Progress});
    ASSERT_EQ(frames.back().Cookie, 3u);
    ASSERT_EQ(frames.back().Response.Revision, 1u);
    fixture.Watch(3, {.Action = TWatchRequest::EAction::Cancel});
    ASSERT_EQ(frames.back().Error, TCommandResponse::StreamEnded);
    ASSERT_TRUE(frames.back().Response.Canceled);
    ASSERT_EQ(fixture.Kv->WatchCount(), 2u);
    ASSERT_EQ(fixture.Processor->OpenStreams(), 2u);
    // Cancel of a watch that does not exist.
    fixture.Watch(9, {.Action = TWatchRequest::EAction::Cancel});
    ASSERT_EQ(frames.back().Cookie, 9u);
    ASSERT_EQ(frames.back().Error, TCommandResponse::ApplicationRejected);
}

TEST(KvWatches, revoked_leases_and_legacy_writes_make_events) {
    TFixture fixture;
    fixture.Watch(1, {.Key = std::string(1, '\0'), .RangeEnd = std::string(1, '\0')});  // Every key.
    fixture.Write(MakeLeaseRequest({.Kind = EKind::LeaseGrant, .Id = 7, .Ttl = 10}));  // 1
    fixture.Put("l", "1", 7);                                                         // 2
    auto set = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + 2);                      // 3: set s v
    set->Flags = TCommandRequest::EWrite;
    set->KeySize = 1;
    set->ValSize = 1;
    memcpy(set->TKvEntry::Data, "sv", 2);
    fixture.Write(set);
    fixture.Write(MakeLeaseRequest({.Kind = EKind::LeaseRevoke, .Id = 7}));           // 4
    ASSERT_EQ(fixture.Client->Events(1), (std::vector{TWatchEvent{EType::Put, {"l", "1", 2, 2, 1, 7}, std::nullopt},
                                                       PutEvent("s", "v", 3, 3, 1), DeleteEvent("l", 4)}));
}

TEST(KvWatches, closed_slow_and_snapshot_reset_watches_go_away) {
    TFixture fixture;
    auto other = std::make_shared<TConnection>();
    fixture.Watch(1, {.Key = "k"});
    fixture.Watch(2, {.Key = "k"}, other);
    fixture.Watch(3, {.Key = "k"});
    // A connection that closes takes its watch.
    fixture.Processor->CleanUp(other);
    ASSERT_EQ(fixture.Kv->WatchCount(), 2u);
    // One that cannot keep up ends it with Overloaded.
    fixture.Client->Accept = false;
    fixture.Put("k", "1");
    ASSERT_EQ(fixture.Kv->WatchCount(), 0u);
    ASSERT_EQ(fixture.Client->Frames.back().Error, TCommandResponse::Overloaded);
    fixture.Client->Accept = true;

    // A snapshot install skips changes: watches end, and history restarts there.
    fixture.Watch(4, {.Key = "k"});
    TKv source;
    source.Write(source.Prepare(MakeTxnRequest({.Success = {TPutOp{.Key = "k", .Value = "9"}}})), 50);
    fixture.Kv->LoadSnapshot(source.SaveSnapshot(), 50);
    ASSERT_EQ(fixture.Kv->WatchCount(), 0u);
    const auto& reset = fixture.Client->Frames.back();
    ASSERT_EQ(reset.Cookie, 4u);
    ASSERT_TRUE(reset.Response.Canceled);
    ASSERT_EQ(reset.Response.CompactRevision, 50u);
    ASSERT_EQ(fixture.Kv->WatchCompactRevision(), 50u);
}

TEST(KvWatches, large_changes_are_split_across_frames) {
    TFixture fixture;
    fixture.Watch(1, {.Key = "big/", .RangeEnd = "big0"});
    TTxn txn;
    for (int i = 0; i < 3; ++i) txn.Success.push_back(TPutOp{.Key = "big/" + std::to_string(i),
                                                             .Value = std::string(MaxValueBytes, char('a' + i))});
    fixture.Write(MakeTxnRequest(txn));
    ASSERT_EQ(fixture.Client->Frames.size(), 4u);  // Created, then one event each.
    const auto events = fixture.Client->Events(1);
    ASSERT_EQ(events.size(), 3u);
    ASSERT_EQ(events[2].Kv.Value, std::string(MaxValueBytes, 'c'));
}

TEST(KvWatches, encodings_round_trip) {
    TWatchRequest request{.Key = "a", .RangeEnd = "b", .StartRevision = 5, .PrevKv = true, .ProgressNotify = true,
                          .NoDelete = true};
    const auto decoded = DecodeWatchPayload(EncodeWatchPayload(request));
    ASSERT_EQ(decoded.Key, "a");
    ASSERT_EQ(decoded.StartRevision, 5u);
    ASSERT_TRUE(decoded.PrevKv && decoded.ProgressNotify && decoded.NoDelete && !decoded.NoPut);
    TWatchResponse response{.Revision = 9, .Canceled = true, .CompactRevision = 3, .CancelReason = "why",
                            .Events = {PutEvent("a", "1", 1, 2, 3), DeleteEvent("b", 4)}};
    response.Events[0].PrevKv = TKeyValue{"a", "0", 1, 1, 1, 0};
    const auto encoded = EncodeWatchResponse(response);
    ASSERT_EQ(DecodeWatchResponse(encoded), response);
    EXPECT_THROW(DecodeWatchResponse(encoded.substr(0, encoded.size() - 1)), TMessageError);
    EXPECT_THROW(MakeWatchRequest({.Key = ""}), TMessageError);
}
