#pragma once

// etcd v3 JSON gateway for the kv example (docs/kv-gateway.md): HTTP/1.1
// requests in the form of etcd's gRPC gateway, carried out through the kv
// node's request processor as an in-process client.

#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <variant>

#include <coroio/all.hpp>
#include <miniraft/net/server.h>

#include "json.h"
#include "kv_ops.h"

namespace NKvGateway {

struct TOptions {
    uint32_t MemberId = 0;
    uint64_t ClusterId = 0;
    size_t MaxHeaderBytes = 64 << 10;
    size_t MaxBodyBytes = 16 << 20;
    // An idle keep-alive connection is closed after this long.
    std::chrono::seconds IdleTimeout = std::chrono::seconds(300);
    // The node's state machine. A write is answered once this node has
    // applied it, so a client that stays with one node sees its own writes.
    std::shared_ptr<IRsm> Rsm;
    std::chrono::milliseconds ApplyWait = std::chrono::milliseconds(5000);
};

struct TReply {
    int Status = 200;
    std::string Body;
    // For an error: its gRPC code and message, as a stream line needs them.
    int Code = 0;
    std::string Message;
};

// etcd's error body and the HTTP status for a gRPC code.
TReply Error(int grpcCode, std::string_view message);
// The gRPC code etcd gives an error text.
int CodeForText(std::string_view message);

// A request to the kv node, and how to answer once its reply comes.
struct TCall {
    TMessageHolder<TCommandRequest> Request;
    bool Write = false;
    std::function<TReply(uint32_t errorCode, uint64_t index, std::string_view data)> Answer;
};

// A streaming call (lease keepalive): one item for each JSON object of the
// request body, answered in order as lines of one response, each
// {"result":...} or {"error":{...}} as etcd's gateway writes them.
struct TStream {
    std::vector<std::variant<TReply, TCall>> Items;
};

// The line of a stream for one item's reply.
std::string StreamLine(const TReply& reply);

// What a request needs: an answer now, a call to the node, or several.
std::variant<TReply, TCall, TStream> Route(std::string_view method, std::string_view target, std::string_view body,
                                           const TOptions& options);

// Gateway coroutines still running; the kv server waits for them on stop.
inline std::atomic<int> ActiveTasks = 0;

struct TTaskCount {
    TTaskCount() { ++ActiveTasks; }
    ~TTaskCount() { --ActiveTasks; }
};

const char* Reason(int status);

namespace NDetail {

// One HTTP request, parsed from the start of a buffer.
struct TRequest {
    std::string Method, Target, Body;
    bool KeepAlive = true;
    bool ExpectContinue = false;
    size_t HeaderBytes = 0, BodyBytes = 0;
};

enum class EParse { Incomplete, Done, Bad, TooLarge, LengthRequired };
EParse ParseHead(std::string_view buffer, const TOptions& options, TRequest& request);

std::string Response(const TReply& reply, bool keepAlive);

} // namespace NDetail

// Sends one call through connection and makes its answer. A write is
// answered once this node has applied it (TOptions::Rsm).
template<typename TServer, typename TPoller, typename TConnection>
NNet::TValueTask<TReply> RunCall(TServer& server, TPoller& poller, const TConnection& connection, TCall& call,
                                 uint32_t cookie, const TOptions& options, const std::function<bool()>& stopping) {
    call.Request->Cookie = cookie;
    try {
        co_await server.SendLocal(connection, call.Request);
        while (true) {
            auto frame = co_await server.ReceiveLocal(connection);
            if (frame->Cookie != cookie) continue;
            if (call.Write && frame->ErrorCode == TCommandResponse::Success && options.Rsm) {
                const auto index = frame->Index;
                const auto until = std::chrono::steady_clock::now() + options.ApplyWait;
                auto rsm = options.Rsm;
                while (std::chrono::steady_clock::now() < until && !stopping() &&
                        co_await server.RunSerializedRaftTask([rsm](TRaft&) { return rsm->LastAppliedIndex; }) < index)
                    co_await poller.Sleep(std::chrono::milliseconds(1));
            }
            co_return call.Answer(frame->ErrorCode, frame->Index,
                std::string_view(frame->Data, frame->Len - sizeof(TCommandResponse)));
        }
    } catch (const TMessageError& error) {
        co_return Error(CodeForText(error.what()), error.what());
    }
}

template<typename TServer, typename TSocket, typename TPoller>
NNet::TVoidTask ServeConnection(TSocket socket, TServer& server, TPoller& poller, TOptions options,
                                std::function<bool()> stopping) {
    TTaskCount task;
    auto connection = server.OpenLocalConnection();
    uint32_t cookie = 0;
    std::string buffer;
    bool continued = false;  // 100 Continue sent for the request being read.
    char chunk[16384];
    auto idleSince = std::chrono::steady_clock::now();
    const auto write = [&](const std::string& bytes) -> NNet::TValueTask<void> {
        co_await NNet::TByteWriter(socket).Write(bytes.data(), bytes.size());
    };
    try {
        while (!stopping()) {
            NDetail::TRequest request;
            auto parsed = NDetail::ParseHead(buffer, options, request);
            if (parsed == NDetail::EParse::Incomplete ||
                    (parsed == NDetail::EParse::Done && buffer.size() < request.HeaderBytes + request.BodyBytes)) {
                if (parsed == NDetail::EParse::Done && request.ExpectContinue && !continued) {
                    co_await write("HTTP/1.1 100 Continue\r\n\r\n");
                    continued = true;
                }
                const auto size = co_await socket.ReadSome(chunk, sizeof(chunk),
                    NNet::TClock::now() + std::chrono::milliseconds(200));
                if (size == 0) break;
                if (size < 0) {
                    if (buffer.empty() && std::chrono::steady_clock::now() - idleSince > options.IdleTimeout) break;
                    continue;
                }
                buffer.append(chunk, size_t(size));
                continue;
            }
            if (parsed != NDetail::EParse::Done) {
                const int status = parsed == NDetail::EParse::TooLarge ? 413
                    : parsed == NDetail::EParse::LengthRequired ? 411 : 400;
                co_await write(NDetail::Response(Error(3, Reason(status)), false));
                break;
            }
            continued = false;
            request.Body = buffer.substr(request.HeaderBytes, request.BodyBytes);
            buffer.erase(0, request.HeaderBytes + request.BodyBytes);
            TReply reply;
            auto routed = Route(request.Method, request.Target, request.Body, options);
            if (auto* immediate = std::get_if<TReply>(&routed)) {
                reply = std::move(*immediate);
            } else if (auto* call = std::get_if<TCall>(&routed)) {
                reply = co_await RunCall(server, poller, connection, *call, ++cookie, options, stopping);
            } else {
                for (auto& item : std::get<TStream>(routed).Items) {
                    TReply line = std::holds_alternative<TReply>(item) ? std::get<TReply>(item)
                        : co_await RunCall(server, poller, connection, std::get<TCall>(item), ++cookie, options,
                                           stopping);
                    reply.Body += StreamLine(line);
                    reply.Body += '\n';
                }
            }
            co_await write(NDetail::Response(reply, request.KeepAlive));
            if (!request.KeepAlive) break;
            idleSince = std::chrono::steady_clock::now();
        }
    } catch (const std::exception& error) {
        if (!stopping()) std::cerr << "Gateway connection: " << error.what() << "\n";
    }
    try {
        co_await server.CloseLocal(connection);
    } catch (const std::exception&) {
    }
}

// Accepts on listener (a plain TCP socket of the server's poller) until
// stopping() returns true.
template<typename TServer, typename TSocket, typename TPoller>
NNet::TVoidTask Serve(TSocket listener, TServer& server, TPoller& poller, TOptions options,
                      std::function<bool()> stopping) {
    TTaskCount task;
    while (!stopping()) {
        try {
            auto client = co_await listener.Accept(NNet::TClock::now() + std::chrono::milliseconds(200));
            ServeConnection(std::move(client), server, poller, options, stopping);
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::timed_out) std::cerr << "Gateway accept: " << error.what() << "\n";
        } catch (const std::exception& error) {
            std::cerr << "Gateway accept: " << error.what() << "\n";
        }
    }
}

} // namespace NKvGateway
