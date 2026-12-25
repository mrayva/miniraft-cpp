#include <miniraft/raft.h>

#include <cstring>
#include <functional>
#include <string>
#include <gtest/gtest.h>

namespace {

struct TConnection : INode {
    struct TFrame { uint32_t Cookie, Error; uint64_t Index; std::string Data; };
    std::vector<TFrame> Frames;
    bool Accept = true;
    void Send(TMessageHolder<TMessage> message) override {
        auto frame = message.Cast<TCommandResponse>();
        Frames.push_back({frame->Cookie, frame->ErrorCode, frame->Index,
                          std::string(frame->Data, frame->Len - sizeof(TCommandResponse))});
    }
    bool TrySend(TMessageHolder<TMessage> message) override {
        if (!Accept) return false;
        Send(std::move(message));
        return true;
    }
    void Drain() override {}
};

// Keeps every stream; "hello" answers with a frame, "bye" ends the stream,
// "bad" is rejected.
struct TStreamingRsm : TDummyRsm, IStreamingRsm {
    std::vector<std::shared_ptr<TPushStream>> Streams;
    std::vector<std::shared_ptr<TPushStream>> Closed;
    std::vector<std::pair<uint32_t, bool>> Requests;  // Cookie, opened.
    void OnStreamRequest(TMessageHolder<TCommandRequest> request, const std::shared_ptr<TPushStream>& stream,
                         bool opened) override {
        const std::string body(request->Data, request->Len - sizeof(TCommandRequest));
        Requests.emplace_back(request->Cookie, opened);
        if (body == "bad") throw TMessageError("bad request");
        if (opened) Streams.push_back(stream);
        if (body == "hello") stream->Push("hi", 7);
        if (body == "bye") stream->End(TCommandResponse::StreamEnded, "done");
    }
    void OnStreamClosed(const std::shared_ptr<TPushStream>& stream) override { Closed.push_back(stream); }
};

TMessageHolder<TCommandRequest> StreamRequest(uint32_t cookie, std::string_view body, uint32_t flags = TCommandRequest::EStream) {
    auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + body.size());
    request->Cookie = cookie;
    request->Flags = flags;
    memcpy(request->Data, body.data(), body.size());
    return request;
}

struct TFixture {
    std::shared_ptr<TRaft> Raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    std::shared_ptr<TStreamingRsm> Rsm = std::make_shared<TStreamingRsm>();
    std::unique_ptr<TRequestProcessor> Processor;
    std::shared_ptr<TConnection> Client = std::make_shared<TConnection>();
    explicit TFixture(TRequestProcessor::TAdmissionLimits limits = {})
        : Processor(std::make_unique<TRequestProcessor>(Raft, Rsm, TNodeDict{}, limits)) { }
    void Request(uint32_t cookie, std::string_view body, std::shared_ptr<TConnection> client = {}) {
        Processor->OnCommandRequest(StreamRequest(cookie, body), client ? client : Client);
    }
};

}

TEST(Streams, frames_carry_the_cookie_until_the_last_one) {
    TFixture fixture;
    fixture.Request(5, "hello");
    ASSERT_EQ(fixture.Processor->OpenStreams(), 1u);
    auto stream = fixture.Rsm->Streams.at(0);
    ASSERT_TRUE(stream->Push("later", 9));
    stream->End(TCommandResponse::StreamEnded, "finished");
    ASSERT_FALSE(stream->IsOpen());
    ASSERT_FALSE(stream->Push("after"));
    stream->End();  // Nothing more.
    auto& frames = fixture.Client->Frames;
    ASSERT_EQ(frames.size(), 3u);
    for (const auto& frame : frames) ASSERT_EQ(frame.Cookie, 5u);
    ASSERT_EQ(frames[0].Error, TCommandResponse::Success);
    ASSERT_EQ(frames[0].Data, "hi");
    ASSERT_EQ(frames[0].Index, 7u);
    ASSERT_EQ(frames[1].Data, "later");
    ASSERT_EQ(frames[2].Error, TCommandResponse::StreamEnded);
    ASSERT_EQ(frames[2].Data, "finished");
    ASSERT_EQ(fixture.Processor->OpenStreams(), 0u);
    ASSERT_TRUE(fixture.Rsm->Closed.empty());  // Ended by the application: no callback.
}

TEST(Streams, a_request_with_an_open_cookie_reaches_that_stream) {
    TFixture fixture;
    fixture.Request(5, "open");
    fixture.Request(6, "open");
    fixture.Request(5, "bye");  // Ends stream 5 only.
    ASSERT_EQ(fixture.Rsm->Requests, (std::vector<std::pair<uint32_t, bool>>{{5, true}, {6, true}, {5, false}}));
    ASSERT_EQ(fixture.Rsm->Streams.size(), 2u);
    ASSERT_FALSE(fixture.Rsm->Streams[0]->IsOpen());
    ASSERT_TRUE(fixture.Rsm->Streams[1]->IsOpen());
    ASSERT_EQ(fixture.Processor->OpenStreams(), 1u);
    // A closed stream's cookie opens a new one.
    fixture.Request(5, "open");
    ASSERT_EQ(fixture.Rsm->Requests.back(), (std::pair<uint32_t, bool>{5, true}));
    // The same cookie on another connection is another stream.
    auto other = std::make_shared<TConnection>();
    fixture.Request(6, "open", other);
    ASSERT_EQ(fixture.Rsm->Requests.back(), (std::pair<uint32_t, bool>{6, true}));
    ASSERT_EQ(fixture.Processor->OpenStreams(), 3u);
}

TEST(Streams, closing_a_connection_closes_its_streams_and_tells_the_application) {
    TFixture fixture;
    auto other = std::make_shared<TConnection>();
    fixture.Request(1, "open");
    fixture.Request(2, "open");
    fixture.Request(1, "open", other);
    fixture.Processor->CleanUp(fixture.Client);
    ASSERT_EQ(fixture.Rsm->Closed.size(), 2u);
    for (const auto& stream : fixture.Rsm->Closed) ASSERT_FALSE(stream->IsOpen());
    ASSERT_FALSE(fixture.Rsm->Closed[0]->Push("lost"));
    ASSERT_TRUE(fixture.Client->Frames.empty());
    ASSERT_EQ(fixture.Processor->OpenStreams(), 1u);
    ASSERT_TRUE(fixture.Rsm->Streams[2]->IsOpen());
}

TEST(Streams, a_connection_that_cannot_keep_up_ends_the_stream) {
    TFixture fixture;
    fixture.Request(3, "open");
    auto stream = fixture.Rsm->Streams.at(0);
    fixture.Client->Accept = false;
    ASSERT_FALSE(stream->Push("dropped", 4));
    ASSERT_FALSE(stream->IsOpen());
    ASSERT_EQ(fixture.Processor->OpenStreams(), 0u);
    // The last frame went through Send, which a real connection either
    // queues or answers by closing.
    ASSERT_EQ(fixture.Client->Frames.size(), 1u);
    ASSERT_EQ(fixture.Client->Frames[0].Error, TCommandResponse::Overloaded);
    ASSERT_EQ(fixture.Client->Frames[0].Data, "stream overflowed");
    ASSERT_TRUE(fixture.Rsm->Closed.empty());
}

TEST(Streams, rejected_unsupported_and_excess_streams_are_answered) {
    TFixture fixture(TRequestProcessor::TAdmissionLimits{.MaxStreams = 2});
    fixture.Request(1, "bad");
    ASSERT_EQ(fixture.Client->Frames.back().Error, TCommandResponse::ApplicationRejected);
    ASSERT_EQ(fixture.Client->Frames.back().Data, "bad request");
    ASSERT_EQ(fixture.Processor->OpenStreams(), 0u);
    fixture.Request(2, "open");
    fixture.Request(3, "open");
    fixture.Request(4, "open");
    ASSERT_EQ(fixture.Client->Frames.back().Cookie, 4u);
    ASSERT_EQ(fixture.Client->Frames.back().Error, TCommandResponse::Overloaded);
    ASSERT_EQ(fixture.Processor->OpenStreams(), 2u);
    // EStream goes alone.
    EXPECT_THROW(fixture.Processor->OnCommandRequest(
        StreamRequest(5, "open", TCommandRequest::EStream | TCommandRequest::EWrite), fixture.Client), TMessageError);

    // An application without streams answers Unsupported, whatever the role.
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1, TNodeDict{});
    TRequestProcessor plain(raft, std::make_shared<TDummyRsm>(), TNodeDict{});
    auto client = std::make_shared<TConnection>();
    plain.OnCommandRequest(StreamRequest(9, "open"), client);
    ASSERT_EQ(client->Frames.size(), 1u);
    ASSERT_EQ(client->Frames[0].Cookie, 9u);
    ASSERT_EQ(client->Frames[0].Error, TCommandResponse::Unsupported);
}

TEST(Streams, streams_held_past_the_processor_stay_closed) {
    std::shared_ptr<TPushStream> kept;
    {
        TFixture fixture;
        fixture.Request(1, "open");
        kept = fixture.Rsm->Streams.at(0);
        fixture.Rsm->Streams.clear();
    }
    ASSERT_FALSE(kept->IsOpen());
    ASSERT_FALSE(kept->Push("x"));
    kept->End();
}
