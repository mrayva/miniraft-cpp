#pragma once

// etcd v3 JSON gateway for the kv example (docs/kv-gateway.md): HTTP/1.1
// requests in the form of etcd's gRPC gateway, carried out through the kv
// node's request processor as an in-process client.

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <sys/socket.h>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <coroio/all.hpp>
#include <coroio/ssl.hpp>
#include <miniraft/membership_target.h>
#include <miniraft/net/server.h>

#include "json.h"
#include "kv_ops.h"
#include "kv.h"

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
    // For /v3/cluster/member/list: each member's Raft address and gateway
    // URL, by node id. A member without a gateway URL has no clientURLs.
    std::map<uint32_t, std::string> PeerUrls;
    std::map<uint32_t, std::string> ClientUrls;
    // Per connection: the client passed the node's membership admin check
    // (--membership-admin-from, --membership-admin-cert-name), which
    // /v3/cluster/member/add, remove, update and promote require.
    bool Admin = false;
    // How long a member change retries a change in flight, a leader
    // election or a busy leader, as kv --admin does.
    std::chrono::milliseconds MemberChangeWait = std::chrono::milliseconds(10000);
};

struct TReply {
    int Status = 200;
    std::string Body;
    // For an error: its gRPC code and message, as a stream line needs them.
    int Code = 0;
    std::string Message;
};

// What the node knows of itself and the cluster, read on the Raft worker.
struct TNodeInfo {
    uint32_t Id = 0;
    uint32_t LeaderId = 0;
    uint64_t Term = 0;
    uint64_t CommitIndex = 0;
    uint64_t AppliedIndex = 0;
    // The store's revision (TKv::CurrentRevision), the header revision.
    uint64_t Revision = 0;
    // TKv::HashKeys, filled only for a TInfoCall that asks for it.
    uint32_t Hash = 0;
    // The kv snapshot image (TKv::SaveSnapshot) at AppliedIndex, filled only
    // for a TInfoCall that asks for it; ImageBytes is its size bound, and the
    // image is left empty when that exceeds MaxGatewaySnapshotBytes.
    std::string Image;
    uint64_t ImageBytes = 0;
    std::vector<uint32_t> Voters;
    std::vector<uint32_t> Learners;
    // Raft addresses ("ip:port") from the newest committed membership
    // target, which carries forward those of the members it keeps: members
    // added or moved by kv --admin or the gateway.
    std::map<uint32_t, std::string> TargetAddresses;
    // TRaft::IssueLeaderLease, filled only for a TInfoCall that asks for it:
    // a leader transfer waits until a lease reported here has expired.
    uint64_t LeaseMs = 0;
};

// The leader's membership status (TCommandRequest::EMembershipStatus), as
// kv --admin reads it.
struct TMembershipStatus {
    uint64_t Index = 0;                // The committed configuration entry.
    bool Settled = false;              // Stable, with nothing uncommitted.
    std::vector<uint32_t> Voters;      // The committed (old, if joint) voters.
    uint64_t TargetIndex = 0;          // The newest committed target, if any.
    std::vector<uint32_t> TargetVoters;
};

TMembershipStatus ParseMembershipStatus(std::string_view report);

// A membership change (POST /v3/cluster/member/add, remove, update and
// promote): Plan builds the target from the leader's status and this node's
// facts, or answers at once; the target is sent with the status's index as
// its expected configuration, and Answer makes the reply once it commits.
struct TMemberChange {
    std::function<std::variant<TReply, TMembershipTarget>(const TMembershipStatus&, const TNodeInfo&)> Plan;
    std::function<TReply(const TMembershipTarget&, uint64_t index, const TNodeInfo&)> Answer;
};

// A request answered from TNodeInfo (member list, status).
struct TInfoCall {
    std::function<TReply(const TNodeInfo&)> Answer;
    bool Hash = false;  // Fill TNodeInfo::Hash (walks the whole store).
    bool Image = false;  // Fill TNodeInfo::Image (copies the whole store).
    bool Lease = false;  // Fill TNodeInfo::LeaseMs (TRaft::IssueLeaderLease).
};

// The largest image /v3/maintenance/snapshot sends: it is built in memory on
// the Raft worker, then sent base64-encoded.
inline constexpr uint64_t MaxGatewaySnapshotBytes = 64ull << 20;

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

// A watch request (POST /v3/watch): each create_request of the body opens
// one kv watch (an EStream request); the response is chunked, one line for
// each frame, until every watch ends or the client goes away.
struct TWatchItem {
    TMessageHolder<TCommandRequest> Request;
    int64_t WatchId = 0;
};

struct TWatches {
    std::vector<std::variant<TReply, TWatchItem>> Items;
};

// The line for one watch frame; last is set for the watch's final frame.
std::string WatchLine(const TOptions& options, int64_t watchId, uint32_t errorCode, std::string_view data,
                      bool& last);

// What a request needs: an answer now, a call to the node, several, watches,
// the node's own facts, or a membership change.
using TRouted = std::variant<TReply, TCall, TStream, TWatches, TInfoCall, TMemberChange>;
TRouted Route(std::string_view method, std::string_view target, std::string_view body, const TOptions& options);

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
// The head of a chunked response, and one chunk.
std::string ChunkedHead(bool keepAlive);
std::string Chunk(std::string_view data);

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

// The node's facts (TNodeInfo), read on the Raft worker.
template<typename TServer>
NNet::TValueTask<TNodeInfo> ReadNodeInfo(TServer& server, const TOptions& options, bool hash = false,
                                         bool image = false, bool lease = false) {
    auto rsm = options.Rsm;
    co_return co_await server.RunSerializedRaftTask([rsm, hash, image, lease](TRaft& raft) {
        TNodeInfo node;
        // The current time, not the worker's cached one: an earlier time
        // would report a longer lease.
        if (lease) node.LeaseMs = uint64_t(raft.IssueLeaderLease(std::chrono::steady_clock::now()).count());
        node.Id = raft.GetId();
        node.LeaderId = raft.GetLeaderId();
        node.Term = raft.GetState()->CurrentTerm;
        node.CommitIndex = raft.GetVolatileState()->CommitIndex;
        node.AppliedIndex = rsm ? rsm->LastAppliedIndex : 0;
        const auto kv = std::dynamic_pointer_cast<TKv>(rsm);
        node.Revision = kv ? kv->CurrentRevision() : node.AppliedIndex;
        if (hash && kv) node.Hash = kv->HashKeys();
        if (image && kv) {
            node.ImageBytes = kv->SnapshotSizeUpperBound().value_or(0);
            if (node.ImageBytes <= MaxGatewaySnapshotBytes) node.Image = kv->SaveSnapshot();
        }
        node.Voters = raft.GetVoterIds();
        node.Learners = raft.GetLearnerIds();
        if (const auto target = raft.GetCommittedMembershipTarget()) {
            for (const auto& endpoint : target->second.Endpoints)
                if (!std::binary_search(target->second.Retire.begin(), target->second.Retire.end(), endpoint.Id))
                    node.TargetAddresses[endpoint.Id] = endpoint.Address;
        }
        return node;
    });
}

// One request through connection and its reply.
struct TExchanged {
    uint32_t ErrorCode = 0;
    uint64_t Index = 0;
    std::string Data;
};

template<typename TServer, typename TConnection>
NNet::TValueTask<TExchanged> Exchange(TServer& server, const TConnection& connection,
                                      TMessageHolder<TCommandRequest> request, uint32_t cookie) {
    request->Cookie = cookie;
    co_await server.SendLocal(connection, request);
    while (true) {
        auto frame = co_await server.ReceiveLocal(connection);
        if (frame->Cookie != cookie) continue;
        co_return TExchanged{frame->ErrorCode, frame->Index,
                             std::string(frame->Data, frame->Len - sizeof(TCommandResponse))};
    }
}

TMessageHolder<TCommandRequest> MembershipRequest(uint32_t flag, std::string_view payload);

// Carries out a membership change as kv --admin does: reads the leader's
// status, builds the target, and sends it with the status's configuration
// index; a change in flight, a leader election or a busy leader is retried
// until TOptions::MemberChangeWait runs out.
template<typename TServer, typename TPoller, typename TConnection>
NNet::TValueTask<TReply> RunMemberChange(TServer& server, TPoller& poller, const TConnection& connection,
                                         const TMemberChange& change, uint32_t& cookie, const TOptions& options,
                                         const std::function<bool()>& stopping) {
    const auto deadline = std::chrono::steady_clock::now() + options.MemberChangeWait;
    std::string reason = "no attempt completed";
    try {
        for (int attempt = 0; !stopping(); ++attempt) {
            if (attempt) {
                if (std::chrono::steady_clock::now() >= deadline) break;
                co_await poller.Sleep(std::chrono::milliseconds(200));
            }
            const auto status = co_await Exchange(server, connection,
                MembershipRequest(TCommandRequest::EMembershipStatus, ""), ++cookie);
            if (status.ErrorCode == TCommandResponse::Failed || status.ErrorCode == TCommandResponse::Overloaded) {
                reason = status.Data.empty() ? "no leader answered" : status.Data;
                continue;
            }
            if (status.ErrorCode != TCommandResponse::Success)
                co_return Error(9, "etcdserver: " + (status.Data.empty() ? std::string("membership changes are not "
                    "enabled (--membership-admin)") : status.Data));
            const auto parsed = ParseMembershipStatus(status.Data);
            if (!parsed.Settled) { reason = "a membership change is already in progress"; continue; }
            const auto node = co_await ReadNodeInfo(server, options);
            auto plan = change.Plan(parsed, node);
            if (auto* reply = std::get_if<TReply>(&plan)) co_return *reply;
            auto target = std::get<TMembershipTarget>(std::move(plan));
            target.ExpectedConfigurationIndex = parsed.Index;
            const auto result = co_await Exchange(server, connection,
                MembershipRequest(TCommandRequest::EMembership, EncodeMembershipTarget(target)), ++cookie);
            if (result.ErrorCode == TCommandResponse::Success) co_return change.Answer(target, result.Index, node);
            if (!result.Data.empty()) reason = result.Data;
            else reason = result.ErrorCode == TCommandResponse::Overloaded ? "the leader is overloaded"
                                                                           : "no leader answered";
            // Another change committed first, or is still in flight: read the status again.
            if (result.Data.find("not the expected") != std::string::npos ||
                    result.Data.find("in progress") != std::string::npos)
                continue;
            if (result.ErrorCode != TCommandResponse::Failed && result.ErrorCode != TCommandResponse::Overloaded)
                co_return Error(9, "etcdserver: " + result.Data);
        }
    } catch (const TMessageError& error) {
        co_return Error(CodeForText(error.what()), error.what());
    }
    co_return Error(14, "etcdserver: request timed out: " + reason);
}

// Without blocking: moves bytes the client sent (a pipelined request) to
// buffer, and tells whether it closed its side or the socket failed.
inline bool PeerClosed(int fd, std::string& buffer) {
    char chunk[4096];
    while (true) {
        const auto size = ::recv(fd, chunk, sizeof(chunk), MSG_DONTWAIT);
        if (size > 0) {
            buffer.append(chunk, size_t(size));
            continue;
        }
        if (size == 0) return true;
        return errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR;
    }
}

// How often an idle watch looks for its client having gone.
inline constexpr auto WatchIdleCheck = std::chrono::milliseconds(20);

// Opens the watches and writes their frames as chunks. True when every
// watch ended and the connection can serve another request.
template<typename TServer, typename TSocket, typename TPoller, typename TConnection, typename TWrite>
NNet::TValueTask<bool> ServeWatches(TSocket& socket, TServer& server, TPoller& poller,
                                    const TConnection& connection, TWatches& watches, uint32_t& cookie,
                                    std::string& buffer, const TOptions& options,
                                    const std::function<bool()>& stopping, TWrite& write) {
    std::map<uint32_t, int64_t> open;
    for (auto& item : watches.Items) {
        if (auto* reply = std::get_if<TReply>(&item)) {
            co_await write(NDetail::Chunk(StreamLine(*reply) + "\n"));
            continue;
        }
        auto& watch = std::get<TWatchItem>(item);
        watch.Request->Cookie = ++cookie;
        open.emplace(cookie, watch.WatchId);
        co_await server.SendLocal(connection, watch.Request);
    }
    if (open.empty()) co_return true;
    bool finished = false;
    try {
        while (!open.empty() && !stopping()) {
            if (!connection->Ready()) {
                // A client that went away ends its watches at once, even idle ones.
                if (PeerClosed(socket.Fd(), buffer)) break;
                co_await poller.Sleep(WatchIdleCheck);
                continue;
            }
            auto frame = co_await server.ReceiveLocal(connection);
            const auto it = open.find(frame->Cookie);
            if (it == open.end()) continue;
            bool last = false;
            const auto line = WatchLine(options, it->second, frame->ErrorCode,
                std::string_view(frame->Data, frame->Len - sizeof(TCommandResponse)), last);
            co_await write(NDetail::Chunk(line + "\n"));
            if (last) open.erase(it);
        }
        finished = open.empty();
    } catch (const std::exception&) {
        // The local connection failed (overflowed) or the server stops.
    }
    co_return finished;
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
                ssize_t size = -1;
                try {
                    size = co_await socket.ReadSome(chunk, sizeof(chunk),
                        NNet::TClock::now() + std::chrono::milliseconds(200));
                } catch (const std::system_error& error) {
                    // A read that timed out: look at stopping and the idle time.
                    if (error.code() != std::errc::timed_out) throw;
                }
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
            } else if (auto* info = std::get_if<TInfoCall>(&routed)) {
                reply = info->Answer(co_await ReadNodeInfo(server, options, info->Hash, info->Image, info->Lease));
            } else if (auto* change = std::get_if<TMemberChange>(&routed)) {
                reply = co_await RunMemberChange(server, poller, connection, *change, cookie, options, stopping);
            } else if (auto* watches = std::get_if<TWatches>(&routed)) {
                co_await write(NDetail::ChunkedHead(request.KeepAlive));
                const bool finished = co_await ServeWatches(socket, server, poller, connection, *watches, cookie,
                                                            buffer, options, stopping, write);
                co_await write(NDetail::Chunk(""));
                if (!finished || !request.KeepAlive) break;
                idleSince = std::chrono::steady_clock::now();
                continue;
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
// admin, if set, decides from an accepted socket whether its client may
// change membership (TOptions::Admin).
template<typename TServer, typename TSocket, typename TPoller>
NNet::TVoidTask Serve(TSocket listener, TServer& server, TPoller& poller, TOptions options,
                      std::function<bool()> stopping, std::function<bool(const TSocket&)> admin = {}) {
    TTaskCount task;
    while (!stopping()) {
        try {
            auto client = co_await listener.Accept(NNet::TClock::now() + std::chrono::milliseconds(200));
            auto connectionOptions = options;
            connectionOptions.Admin = admin && admin(client);
            ServeConnection(std::move(client), server, poller, std::move(connectionOptions), stopping);
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::timed_out) std::cerr << "Gateway accept: " << error.what() << "\n";
        } catch (const std::exception& error) {
            std::cerr << "Gateway accept: " << error.what() << "\n";
        }
    }
}

// ---- TLS: each accepted connection is terminated here and piped through a
// socket pair to ServeConnection, whose idle reads and disconnect checks
// work on the plain end. Two pumps copy bytes, as a TLS peer connection's
// reader and writer do.

namespace NDetail {

inline NNet::TAddress PairAddress() { return NNet::TAddress{"127.0.0.1", 0}; }

// Copies the plain end to the TLS socket until either side ends.
template<typename TTls, typename TSocket>
NNet::TVoidTask PumpDown(TTls& tls, TSocket& plain, int tlsFd, std::shared_ptr<bool> done) {
    TTaskCount task;
    char buffer[16384];
    try {
        while (true) {
            const auto size = co_await plain.ReadSome(buffer, sizeof(buffer));
            if (size == 0) break;
            if (size < 0) continue;
            const char* p = buffer;
            auto left = size_t(size);
            while (left) {
                const auto written = co_await tls.WriteSome(p, left);
                if (written <= 0) throw std::runtime_error("TLS write failed");
                p += written;
                left -= size_t(written);
            }
        }
    } catch (const std::exception&) {
    }
    // Wakes the other pump if it waits for the client.
    ::shutdown(tlsFd, SHUT_RDWR);
    *done = true;
}

// Ends a handshake that takes longer than its time or outlasts the server:
// *state is 0 while it runs, and the descriptor is still the connection's.
template<typename TPoller>
NNet::TVoidTask HandshakeWatchdog(TPoller& poller, int fd, std::shared_ptr<int> state,
                                  std::function<bool()> stopping, std::chrono::seconds limit) {
    TTaskCount task;
    const auto until = std::chrono::steady_clock::now() + limit;
    while (*state == 0) {
        if (stopping() || std::chrono::steady_clock::now() > until) {
            ::shutdown(fd, SHUT_RDWR);
            break;
        }
        co_await poller.Sleep(std::chrono::milliseconds(100));
    }
}

} // namespace NDetail

template<typename TServer, typename TTls, typename TPoller, typename TAdmin>
NNet::TVoidTask ServeTlsConnection(TTls tls, TServer& server, TPoller& poller, TOptions options,
                                   std::function<bool()> stopping, TAdmin admin) {
    using TSocket = typename TPoller::TSocket;
    TTaskCount task;
    int fds[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) != 0) {
        std::cerr << "Gateway TLS: socketpair: " << strerror(errno) << "\n";
        co_return;
    }
    TSocket outer(NDetail::PairAddress(), fds[1], poller);
    // Served once the handshake gives the client's certificate, which the
    // admin check reads; closed with this frame if it never completes.
    std::optional<TSocket> inner(std::in_place, NDetail::PairAddress(), fds[0], poller);
    const int tlsFd = tls.Fd();
    auto done = std::make_shared<bool>(false);
    bool pumping = false;
    auto handshake = std::make_shared<int>(0);
    NDetail::HandshakeWatchdog(poller, tlsFd, handshake, stopping, std::chrono::seconds(10));
    try {
        try {
            co_await tls.AcceptHandshake();
        } catch (...) {
            *handshake = 1;
            throw;
        }
        *handshake = 1;
        options.Admin = admin(std::as_const(tls));
        ServeConnection(std::move(*inner), server, poller, options, stopping);
        inner.reset();
        NDetail::PumpDown(tls, outer, tlsFd, done);
        pumping = true;
        char buffer[16384];
        while (true) {
            const auto size = co_await tls.ReadSome(buffer, sizeof(buffer));
            if (size <= 0) break;
            co_await NNet::TByteWriter(outer).Write(buffer, size_t(size));
        }
    } catch (const std::exception& error) {
        if (!stopping() && !pumping) std::cerr << "Gateway TLS: " << error.what() << "\n";
    }
    // The client is done: the plain end sees end of file, ServeConnection
    // finishes, and PumpDown ends with it.
    ::shutdown(fds[1], SHUT_WR);
    if (!pumping) ::shutdown(fds[1], SHUT_RDWR);
    while (pumping && !*done) co_await poller.Sleep(std::chrono::milliseconds(5));
}

// Accepts TLS connections on listener (a TSslSocket over a plain listening
// socket of the server's poller) until stopping() returns true.
// admin(const TSslSocket&) decides whether a client, once its handshake is
// done, may change membership (TOptions::Admin).
template<typename TServer, typename TTlsListener, typename TPoller, typename TAdmin>
NNet::TVoidTask ServeTls(TTlsListener listener, TServer& server, TPoller& poller, TOptions options,
                         std::function<bool()> stopping, TAdmin admin) {
    TTaskCount task;
    while (!stopping()) {
        try {
            auto client = co_await listener.Accept(NNet::TClock::now() + std::chrono::milliseconds(200));
            ServeTlsConnection(std::move(client), server, poller, options, stopping, admin);
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::timed_out) std::cerr << "Gateway accept: " << error.what() << "\n";
        } catch (const std::exception& error) {
            std::cerr << "Gateway accept: " << error.what() << "\n";
        }
    }
}

} // namespace NKvGateway
