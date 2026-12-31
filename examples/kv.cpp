#include <future>
#include <system_error>
#include <iostream>
#include <thread>
#include <string_view>
#include <algorithm>
#include <chrono>
#include <charconv>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <unistd.h>
#include <fstream>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>

#include <miniraft/membership_reconciler.h>
#include <miniraft/membership_target.h>
#include <miniraft/net/peer_identity.h>
#include "kv_gateway.h"
#include "kv_ops.h"
#include "membership_admin.h"
#include "peer_config.h"
#include "storage_intent.h"
#include "tls_options.h"
#include <miniraft/net/server.h>
#include <miniraft/persist.h>
#include <miniraft/durable.h>
#include <miniraft/snapshot.h>

#include "kv.h"

#include <openssl/sha.h>

#include "kv_messages.h"

#include "idempotent_kv_rsm.h"
#include <miniraft/idempotent_client.h>
#include <miniraft/net/idempotent_client_transport.h>

#include <random>

static std::pair<uint64_t, uint64_t> NewClientSessionId() {
    std::random_device random;
    const auto random64 = [&] { return (uint64_t(random()) << 32) | uint64_t(random()); };
    const auto high = random64();
    auto low = random64();
    if (!high && !low) low = 1;
    return {high, low};
}

std::string EncodeIdempotentKvWrite(std::string_view key, std::string_view value) {
    if (key.size() > UINT16_MAX || value.size() > UINT16_MAX)
        throw std::length_error("KV key or value is too large");
    const auto keySize = static_cast<uint16_t>(key.size());
    const auto valueSize = static_cast<uint16_t>(value.size());
    std::string payload(sizeof(TKvEntry) + key.size() + value.size(), '\0');
    memcpy(payload.data(), &keySize, sizeof(keySize));
    memcpy(payload.data() + sizeof(keySize), &valueSize, sizeof(valueSize));
    if (!key.empty()) memcpy(payload.data() + sizeof(TKvEntry), key.data(), key.size());
    if (!value.empty())
        memcpy(payload.data() + sizeof(TKvEntry) + key.size(), value.data(), value.size());
    return payload;
}

void ReportIdempotentReply(const TMessageHolder<TIdempotentCommandResponse>& response) {
    ValidateIdempotentCommandResponse(response);
    if (response->ErrorCode != TCommandResponse::Success) {
        std::cout << "Idempotent write unresolved (error " << response->ErrorCode
                  << "); its operation remains saved for retry.\n";
        return;
    }
    std::cout << "Idempotent write committed at " << response->Index << "\n";
    const auto size = response->Len - sizeof(TIdempotentCommandResponse);
    if (size) std::cout << std::string_view(response->Data, size) << "\n";
}

// Idempotent writes reconnect through sockets they build themselves, which a
// TLS socket (it needs a context) cannot do yet. main refuses the combination;
// this stands in so the client still compiles for TLS sockets.
struct TUnsupportedIdempotentTransport {
    struct TState { bool HasPending = false; std::string PendingPayload; };
    template<typename... TArgs> explicit TUnsupportedIdempotentTransport(TArgs&&...) {}
    const TState& State() const { static const TState state; return state; }
    NNet::TFuture<TMessageHolder<TIdempotentCommandResponse>> RetryPending() {
        throw std::logic_error("Idempotent writes are not supported over TLS");
        co_return TMessageHolder<TIdempotentCommandResponse>{};
    }
    NNet::TFuture<TMessageHolder<TIdempotentCommandResponse>> Write(const std::string&) {
        throw std::logic_error("Idempotent writes are not supported over TLS");
        co_return TMessageHolder<TIdempotentCommandResponse>{};
    }
};

// The end of the range of keys with this prefix, as etcd computes it: the
// prefix with its last byte below 0xff incremented and what follows dropped;
// "\0" (every key from the prefix on) when there is no such byte.
static std::string PrefixEnd(std::string prefix) {
    while (!prefix.empty()) {
        if (static_cast<unsigned char>(prefix.back()) < 0xff) {
            prefix.back() = char(static_cast<unsigned char>(prefix.back()) + 1);
            return prefix;
        }
        prefix.pop_back();
    }
    return std::string("\0", 1);
}

static void PrintKeyValue(const NKvOps::TKeyValue& kv) {
    std::cout << kv.Key << " = " << kv.Value << " (create " << kv.CreateRevision << ", mod " << kv.ModRevision
              << ", version " << kv.Version << ")\n";
}

template<typename TPoller, typename TSocket>
NNet::TFuture<void> Client(TPoller& poller, std::unique_ptr<TSocket> socket,
        NNet::TAddress address, uint32_t flags,
        std::shared_ptr<TIdempotentClientSession> idempotentClient,
        std::function<std::unique_ptr<TSocket>()> makeSocket,
        std::function<void(TSocket&)> verifyServer = {}) {
    using TFileHandle = typename TPoller::TFileHandle;
    TFileHandle input{0, poller}; // stdin
    bool socketConnected = false;
    try {
        co_await socket->Connect(NNet::TClock::now() + std::chrono::seconds(2));
        if (verifyServer) verifyServer(*socket);
        socketConnected = true;
        std::cout << "Connected\n";
    } catch (const std::exception& error) {
        if (!idempotentClient) throw;
        std::cout << "Initial connection failed; idempotent writes can retry: "
                  << error.what() << "\n";
    }

    using TIdempotentTransport = std::conditional_t<std::is_same_v<TSocket, typename TPoller::TSocket>,
        NNet::TIdempotentClient<TPoller, TSocket>, TUnsupportedIdempotentTransport>;
    std::unique_ptr<TIdempotentTransport> idempotentTransport;
    if (idempotentClient) {
        idempotentTransport = std::make_unique<TIdempotentTransport>(
            poller, address, socket, socketConnected, *idempotentClient);
    }
    TMessageHolder<TIdempotentCommandResponse> terminalReply;
    const auto report = [&](const TMessageHolder<TIdempotentCommandResponse>& response) {
        ReportIdempotentReply(response);
        if (response->Index && (response->ErrorCode == TCommandResponse::StaleEpoch ||
                response->ErrorCode == TCommandResponse::SessionClosed)) {
            terminalReply = response;
            std::cout << "After resolving the old outcome, use replace-terminal-session <epoch>.\n";
        } else if (response->ErrorCode == TCommandResponse::Success) {
            terminalReply = {};
        }
    };

    NNet::TLine line;
    TCommandRequest header;
    header.Flags = TCommandRequest::EWrite;
    header.Type = static_cast<uint32_t>(TCommandRequest::MessageType);
    auto lineReader = NNet::TLineReader(input, 2*1024);
    const char* sep = " \t\r\n";

    try {
        if (idempotentTransport && idempotentTransport->State().HasPending) {
            try {
                auto response = co_await idempotentTransport->RetryPending();
                report(response);
            } catch (const std::exception& error) {
                std::cout << "Pending idempotent write remains saved after reconnect retries: "
                          << error.what() << "\n";
            }
        }
        std::cout << "> " << std::flush;
        while ((line = co_await lineReader.Read())) {
            std::string strLine;
            strLine += std::string_view(line.Part1.data(), line.Part1.size());
            strLine += std::string_view(line.Part2.data(), line.Part2.size());
            auto prefix = strtok((char*)strLine.data(), sep);
            if (!prefix) { std::cout << "> " << std::flush; continue; }
            TMessageHolder<TMessage> req;
            bool isWrite = false;
            std::string idempotentPayload;
            // How to print the reply of an extended operation.
            enum class EReply { Plain, Range, Swap, Lease, Put, Watch } replyKind = EReply::Plain;
            NKvOps::EKind leaseKind{};
            const auto extended = [&]() {
                if (!idempotentClient) return true;
                std::cout << "Revision commands are not available with --idempotent\n> " << std::flush;
                return false;
            };

            if (!strcmp(prefix, "replace-terminal-session") && idempotentClient) {
                const auto* argument = strtok(nullptr, sep);
                uint64_t epoch = 0;
                if (argument) {
                    const auto* end = argument + strlen(argument);
                    const auto result = std::from_chars(argument, end, epoch);
                    if (result.ec != std::errc{} || result.ptr != end) epoch = 0;
                }
                if (!epoch || strtok(nullptr, sep)) {
                    std::cout << "Expected replace-terminal-session <positive epoch>\n";
                } else if (!terminalReply) {
                    std::cout << "A matching stale epoch or closed session reply is required.\n";
                } else {
                    try {
                        const auto [high, low] = NewClientSessionId();
                        if (idempotentClient->ReplaceTerminalSession(terminalReply, epoch, high, low)) {
                            terminalReply = {};
                            std::cout << "Started a new session. The previous operation can have applied earlier.\n";
                        }
                    } catch (const std::exception& error) {
                        std::cout << "Could not replace the session: " << error.what() << "\n";
                    }
                }
                std::cout << "> " << std::flush;
                continue;
            } else if (!strcmp(prefix, "set")) {
                auto key = strtok(nullptr, sep);
                auto val = strtok(nullptr, sep);
                if (!key || !val) { std::cout << "Expected set <key> <value>\n"; continue; }
                auto keySize = strlen(key);
                auto valSize = strlen(val);
                isWrite = true;
                if (idempotentClient) idempotentPayload = EncodeIdempotentKvWrite(
                    std::string_view(key, keySize), std::string_view(val, valSize));
                auto mes = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + keySize + valSize);
                mes->Flags = TCommandRequest::EWrite;
                mes->KeySize = keySize;
                mes->ValSize = valSize;
                memcpy(mes->TKvEntry::Data, key, keySize);
                memcpy(mes->TKvEntry::Data+keySize, val, valSize);
                req = mes;
            } else if (!strcmp(prefix, "get")) {
                auto key = strtok(nullptr, sep);
                if (!key) { std::cout << "Expected a key\n"; continue; }
                auto size = strlen(key);
                auto mes = NewHoldedMessage<TReadKv>(sizeof(TReadKv) + size);
                mes->Flags = flags;
                mes->KeySize = size;
                memcpy(mes->Data, key, size);
                req = mes;
            } else if (!strcmp(prefix, "list")) {
                auto mes = NewHoldedMessage<TReadKv>(sizeof(TReadKv));
                mes->Flags = flags;
                req = mes;
            } else if (!strcmp(prefix, "del")) {
                auto key = strtok(nullptr, sep);
                if (!key) { std::cout << "Expected a key\n"; continue; }
                auto size = strlen(key);
                isWrite = true;
                if (idempotentClient) idempotentPayload = EncodeIdempotentKvWrite(
                    std::string_view(key, size), {});
                auto mes = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + size);
                mes->Flags = TCommandRequest::EWrite;
                mes->KeySize = size;
                mes->ValSize = 0;
                memcpy(mes->TKvEntry::Data, key, size);
                req = mes;
            } else if (!strcmp(prefix, "rev") || !strcmp(prefix, "range") || !strcmp(prefix, "prefix")) {
                // rev <key>, range <from> <to>, prefix <prefix>: keys with their revisions.
                const bool single = !strcmp(prefix, "rev"), byPrefix = !strcmp(prefix, "prefix");
                auto key = strtok(nullptr, sep);
                auto end = single || byPrefix ? nullptr : strtok(nullptr, sep);
                if (!key || (!single && !byPrefix && !end)) {
                    std::cout << "Expected rev <key>, range <from> <to> or prefix <prefix>\n> " << std::flush;
                    continue;
                }
                if (!extended()) continue;
                NKvOps::TRangeOp range{.Key = key};
                if (end) range.RangeEnd = end;
                if (byPrefix) range.RangeEnd = PrefixEnd(key);
                req = NKvOps::MakeRangeRequest(range, flags);
                replyKind = EReply::Range;
            } else if (!strcmp(prefix, "cas") || !strcmp(prefix, "cad")) {
                // cas <key> <mod revision> <value>: set the key only if its mod
                // revision is still that (0: only if it is absent); cad <key>
                // <mod revision> deletes it on the same condition.
                const bool remove = !strcmp(prefix, "cad");
                auto key = strtok(nullptr, sep);
                auto revision = strtok(nullptr, sep);
                auto val = remove ? nullptr : strtok(nullptr, sep);
                uint64_t expected = 0;
                const auto parsed = revision ? std::from_chars(revision, revision + strlen(revision), expected)
                                             : std::from_chars_result{nullptr, std::errc::invalid_argument};
                if (!key || parsed.ec != std::errc{} || *parsed.ptr || (!remove && !val)) {
                    std::cout << "Expected cas <key> <mod revision> <value> or cad <key> <mod revision>\n> "
                              << std::flush;
                    continue;
                }
                if (!extended()) continue;
                NKvOps::TTxn txn{
                    .Compares = {{.Target = NKvOps::ECompareTarget::Mod, .Key = key, .Number = expected}},
                    .Failure = {NKvOps::TRangeOp{.Key = key}}};
                if (remove) txn.Success.push_back(NKvOps::TDeleteOp{.Key = key});
                else txn.Success.push_back(NKvOps::TPutOp{.Key = key, .Value = val});
                try {
                    req = NKvOps::MakeTxnRequest(txn);
                } catch (const std::exception& error) {
                    std::cout << error.what() << "\n> " << std::flush;
                    continue;
                }
                replyKind = EReply::Swap;
            } else if (!strcmp(prefix, "grant") || !strcmp(prefix, "revoke") || !strcmp(prefix, "keepalive") ||
                       !strcmp(prefix, "ttl") || !strcmp(prefix, "leases")) {
                // grant <ttl seconds> [id], revoke <id>, keepalive <id>,
                // ttl <id>: the time left and the keys, leases: every lease.
                using NKvOps::EKind;
                NKvOps::TLeaseRequest lease;
                lease.Kind = !strcmp(prefix, "grant") ? EKind::LeaseGrant
                    : !strcmp(prefix, "revoke") ? EKind::LeaseRevoke
                    : !strcmp(prefix, "keepalive") ? EKind::LeaseKeepAlive
                    : !strcmp(prefix, "ttl") ? EKind::LeaseTimeToLive : EKind::LeaseLeases;
                const auto number = [&](int64_t& out) {
                    const auto* text = strtok(nullptr, sep);
                    if (!text) return false;
                    const auto parsed = std::from_chars(text, text + strlen(text), out);
                    return parsed.ec == std::errc{} && !*parsed.ptr;
                };
                bool ok = true;
                if (lease.Kind == EKind::LeaseGrant) {
                    ok = number(lease.Ttl);
                    int64_t id = 0;
                    if (ok && number(id)) lease.Id = id;
                } else if (lease.Kind != EKind::LeaseLeases) {
                    ok = number(lease.Id);
                }
                lease.Keys = lease.Kind == EKind::LeaseTimeToLive;
                if (!ok) {
                    std::cout << "Expected grant <ttl> [id], revoke <id>, keepalive <id>, ttl <id> or leases\n> "
                              << std::flush;
                    continue;
                }
                if (!extended()) continue;
                try {
                    req = NKvOps::MakeLeaseRequest(lease, flags);
                } catch (const std::exception& error) {
                    std::cout << error.what() << "\n> " << std::flush;
                    continue;
                }
                replyKind = EReply::Lease;
                leaseKind = lease.Kind;
            } else if (!strcmp(prefix, "watch") || !strcmp(prefix, "watchprefix")) {
                // watch <key> [revision], watchprefix <prefix> [revision]:
                // prints changes until the stream ends (interrupt to stop).
                auto key = strtok(nullptr, sep);
                auto revision = strtok(nullptr, sep);
                uint64_t start = 0;
                const bool parsed = !revision ||
                    (std::from_chars(revision, revision + strlen(revision), start).ec == std::errc{});
                if (!key || !parsed) {
                    std::cout << "Expected watch <key> [revision] or watchprefix <prefix> [revision]\n> " << std::flush;
                    continue;
                }
                if (!extended()) continue;
                NKvOps::TWatchRequest watch{.Key = key, .StartRevision = start};
                if (!strcmp(prefix, "watchprefix")) watch.RangeEnd = PrefixEnd(key);
                req = NKvOps::MakeWatchRequest(watch);
                replyKind = EReply::Watch;
            } else if (!strcmp(prefix, "lput")) {
                // lput <key> <lease id> <value>: a put attached to a lease.
                auto key = strtok(nullptr, sep);
                auto id = strtok(nullptr, sep);
                auto val = strtok(nullptr, sep);
                uint64_t lease = 0;
                const auto parsed = id ? std::from_chars(id, id + strlen(id), lease)
                                       : std::from_chars_result{nullptr, std::errc::invalid_argument};
                if (!key || !val || parsed.ec != std::errc{} || *parsed.ptr) {
                    std::cout << "Expected lput <key> <lease id> <value>\n> " << std::flush;
                    continue;
                }
                if (!extended()) continue;
                NKvOps::TTxn txn{.Success = {NKvOps::TPutOp{.Key = key, .Value = val, .Lease = lease}}};
                try {
                    req = NKvOps::MakeTxnRequest(txn);
                } catch (const std::exception& error) {
                    std::cout << error.what() << "\n> " << std::flush;
                    continue;
                }
                replyKind = EReply::Put;
            } else {
                std::cout << "Cannot parse command: " << strLine << "\n";
                continue;
            }

            if (idempotentTransport && isWrite) {
                if (idempotentTransport->State().HasPending &&
                    idempotentTransport->State().PendingPayload != idempotentPayload) {
                    TMessageHolder<TIdempotentCommandResponse> previous;
                    try {
                        previous = co_await idempotentTransport->RetryPending();
                    } catch (const std::exception& error) {
                        std::cout << "Pending idempotent write remains saved after reconnect retries: "
                                  << error.what() << "\n";
                        std::cout << "> " << std::flush;
                        continue;
                    }
                    report(previous);
                    if (idempotentTransport->State().HasPending) {
                        std::cout << "Resolve the pending write before starting another write.\n";
                        std::cout << "> " << std::flush;
                        continue;
                    }
                }
                try {
                    auto response = co_await idempotentTransport->Write(idempotentPayload);
                    report(response);
                } catch (const std::exception& error) {
                    std::cout << "Pending idempotent write remains saved after reconnect retries: "
                              << error.what() << "\n";
                }
            } else {
                if (!socketConnected) {
                    socket = makeSocket();
                    co_await socket->Connect(NNet::TClock::now() + std::chrono::seconds(2));
                    if (verifyServer) verifyServer(*socket);
                    socketConnected = true;
                }
                co_await TMessageWriter(*socket).Write(std::move(req));
                if (replyKind == EReply::Watch) {
                    // Frames until the last one.
                    while (true) {
                        auto frame = (co_await TMessageReader(*socket).Read()).template Cast<TCommandResponse>();
                        const std::string_view data(frame->Data, frame->Len - sizeof(TCommandResponse));
                        if (frame->ErrorCode != TCommandResponse::Success &&
                                frame->ErrorCode != TCommandResponse::StreamEnded) {
                            std::cout << "Watch failed (error " << frame->ErrorCode << "): " << data << "\n";
                            break;
                        }
                        const auto response = NKvOps::DecodeWatchResponse(data);
                        if (response.Created) std::cout << "Watching, revision " << response.Revision << "\n";
                        for (const auto& event : response.Events) {
                            if (event.Type == NKvOps::TWatchEvent::EType::Put) {
                                std::cout << "PUT ";
                                PrintKeyValue(event.Kv);
                            } else {
                                std::cout << "DELETE " << event.Kv.Key << " at revision " << event.Kv.ModRevision << "\n";
                            }
                        }
                        if (response.Events.empty() && !response.Created && !response.Canceled)
                            std::cout << "Progress: revision " << response.Revision << "\n";
                        std::cout << std::flush;
                        if (response.Canceled) {
                            std::cout << "Watch canceled" << (response.CancelReason.empty() ? "" : ": ")
                                      << response.CancelReason << "\n";
                            break;
                        }
                        if (frame->ErrorCode == TCommandResponse::StreamEnded) break;
                    }
                    std::cout << "> " << std::flush;
                    continue;
                }
                auto reply = co_await TMessageReader(*socket).Read();
                auto res = reply.template Cast<TCommandResponse>();
                auto len = res->Len - sizeof(TCommandResponse);
                std::string_view data(res->Data, len);
                if (res->ErrorCode == TCommandResponse::ApplicationRejected) {
                    std::cout << "Rejected at index " << res->Index << ": " << data << "\n";
                } else if (res->ErrorCode) {
                    std::cout << "Request failed (error " << res->ErrorCode
                              << "). A write may still have committed.\n";
                } else if (replyKind == EReply::Range) {
                    const auto result = NKvOps::DecodeRangeResult(data);
                    std::cout << "Ok, revision " << (result.Revision ? result.Revision : res->Index) << ", "
                              << result.Count << " key(s)\n";
                    for (const auto& kv : result.Kvs) PrintKeyValue(kv);
                } else if (replyKind == EReply::Put) {
                    std::cout << "Ok, revision " << res->Index << "\n";
                } else if (replyKind == EReply::Lease) {
                    const auto result = NKvOps::DecodeLeaseResult(data);
                    using NKvOps::EKind;
                    if (leaseKind == EKind::LeaseGrant) {
                        std::cout << "Granted lease " << result.Id << ", ttl " << result.Ttl << "\n";
                    } else if (leaseKind == EKind::LeaseRevoke) {
                        std::cout << "Revoked lease " << result.Id << " at revision " << res->Index << "\n";
                    } else if (leaseKind == EKind::LeaseKeepAlive) {
                        if (result.Ttl) std::cout << "Lease " << result.Id << " renewed, ttl " << result.Ttl << "\n";
                        else std::cout << "Lease " << result.Id << " not found\n";
                    } else if (leaseKind == EKind::LeaseTimeToLive) {
                        if (result.Ttl < 0) {
                            std::cout << "Lease " << result.Id << " not found\n";
                        } else {
                            std::cout << "Lease " << result.Id << ": " << result.Ttl << " of " << result.GrantedTtl
                                      << " s left, " << result.Keys.size() << " key(s)\n";
                            for (const auto& key : result.Keys) std::cout << "  " << key << "\n";
                        }
                    } else {
                        std::cout << result.Leases.size() << " lease(s)\n";
                        for (const auto id : result.Leases) std::cout << "  " << id << "\n";
                    }
                } else if (replyKind == EReply::Swap) {
                    const auto result = NKvOps::DecodeTxnResult(data);
                    if (result.Succeeded) {
                        std::cout << "Swapped at revision " << res->Index << "\n";
                    } else {
                        const auto& current = std::get<NKvOps::TRangeResult>(result.Results.at(0));
                        std::cout << "Not swapped: ";
                        if (current.Kvs.empty()) std::cout << "the key is absent\n";
                        else std::cout << "its mod revision is " << current.Kvs[0].ModRevision << "\n";
                    }
                } else {
                    std::cout << "Ok, commitIndex: " << res->Index << "\n";
                    if (!data.empty()) std::cout << data << "\n";
                }
            }
            std::cout << "> " << std::flush;
        }
    } catch (const std::exception& ex) {
        std::cout << "Exception: " << ex.what() << "\n";
    }
    co_return;
}

// The first SIGTERM or SIGINT asks the server to stop cleanly; a second one,
// while it is stopping, exits at once.
static volatile std::sig_atomic_t StopRequested = 0;

static void RequestStop(int signal) {
    if (StopRequested) _exit(1);
    StopRequested = signal;
}

// Background loops that use the server: a stop waits for them to return
// before it stops the server, so none is left suspended holding the server,
// the state machine or durable storage.
static int RunningBackgroundLoops = 0;

struct TBackgroundLoopGuard {
    TBackgroundLoopGuard() { ++RunningBackgroundLoops; }
    ~TBackgroundLoopGuard() { --RunningBackgroundLoops; }
    TBackgroundLoopGuard(const TBackgroundLoopGuard&) = delete;
    TBackgroundLoopGuard& operator=(const TBackgroundLoopGuard&) = delete;
};

template<typename TSocket>
NNet::TVoidTask StopServerAndMark(TRaftServer<TSocket>& server, bool& stopped) {
    co_await server.Stop();
    stopped = true;
}

template<typename TPoller, typename TSocket>
NNet::TVoidTask CheckpointLoop(TPoller& poller, TRaftServer<TSocket>& server,
    std::shared_ptr<IRsm> rsm, std::shared_ptr<TSnapshotStore> store, uint64_t interval, uint64_t saved,
    bool trustLocalImages, std::shared_ptr<TDurableState> durable) {
    // Compaction waits while voters have not all acknowledged the committed
    // configuration and snapshot support; log only when that starts and ends.
    bool deferred = false;
    // --async-compaction: the checkpoint whose files are being written, and
    // when it was compacted.
    uint64_t pendingIndex = 0;
    // When the last compaction began, on the monotonic clock, so a harness
    // can line client latency up with it.
    auto compactBegan = std::chrono::steady_clock::now();
    auto pendingSince = std::chrono::steady_clock::now();
    TBackgroundLoopGuard running;
    while (true) {
        co_await poller.Sleep(std::chrono::seconds(1));
        if (StopRequested) co_return;
        try {
            if (pendingIndex) {
                // A store idle since the compaction switches only when asked.
                // On the Raft worker, like every call here: waiting for it on
                // the poller would stall network I/O, capability probes
                // included, behind a long capture.
                const bool switched = co_await server.RunSerializedRaftTask([&](TRaft&) {
                    durable->PublishPendingSnapshot();
                    return !durable->HasPendingCompaction();
                });
                if (switched) {
                    std::cerr << "Checkpoint " << pendingIndex << " published in the background after "
                              << std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - pendingSince).count() << " ms\n";
                    pendingIndex = 0;
                }
            }
            // Capture on the Raft worker: network I/O and timers continue,
            // though Raft callbacks wait for it.
            auto snapshot = co_await server.RunSerializedRaftTask([&](TRaft& raft) -> std::shared_ptr<const TSnapshot> {
                if (rsm->LastAppliedIndex <= saved || rsm->LastAppliedIndex - saved < interval)
                    return {};
                const bool ready = raft.CheckCompactionMembershipReadiness().Ready();
                if (ready == deferred) {
                    deferred = !ready;
                    std::cerr << (deferred
                        ? "Checkpoint deferred until every voter acknowledges the configuration\n"
                        : "Checkpoint resumed\n");
                }
                if (!ready) return {};
                compactBegan = std::chrono::steady_clock::now();
                return raft.CompactShared();
            });
            if (!snapshot) continue;
            // Export on a thread of its own, so neither the event loop nor
            // Raft waits for a large image to be written and synced. The
            // snapshot is immutable and its sources are safe to read
            // concurrently; this loop runs one export at a time.
            const auto [timings, storage] = co_await server.RunSerializedRaftTask([&](TRaft& raft) {
                return std::make_pair(raft.LastCompactionTimings(), durable
                    ? durable->LastSnapshotPublicationTimings() : TDurableState::TSnapshotPublicationTimings{});
            });
            const auto exportBegan = std::chrono::steady_clock::now();
            auto exported = std::async(std::launch::async, [store, snapshot] { store->Save(*snapshot); });
            while (exported.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
                co_await poller.Sleep(std::chrono::milliseconds(20));
            exported.get();
            saved = snapshot->Index;
            // Stopping: the server is waiting for this loop to end.
            if (StopRequested) co_return;
            if (durable && co_await server.RunSerializedRaftTask([&](TRaft&) { return durable->HasPendingCompaction(); })) {
                pendingIndex = snapshot->Index;
                pendingSince = exportBegan;
            }
            if (timings.Index == snapshot->Index) {
                const auto ms = [](auto duration) {
                    return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
                };
                std::cerr << "Checkpoint " << snapshot->Index << ": " << timings.ImageBytes / (1024 * 1024)
                          << " MiB, Raft worker " << ms(timings.Total()) << " ms (bound " << ms(timings.Bound)
                          << ", capture " << ms(timings.Capture) << ", encode " << ms(timings.Encode)
                          << ", validate " << (trustLocalImages ? std::string("skipped")
                                 : std::to_string(ms(timings.Validate)))
                          << ", install " << ms(timings.Install)
                          << "), export " << ms(std::chrono::steady_clock::now() - exportBegan) << " ms, began at "
                          << std::chrono::duration_cast<std::chrono::milliseconds>(
                                 compactBegan.time_since_epoch()).count() << " ms monotonic\n";
                if (storage.Index == snapshot->Index) {
                    // Where install went: durable storage's stages, in order.
                    static constexpr std::pair<TDurableState::EStage, const char*> stages[] = {
                        {TDurableState::EStage::PayloadFileSynced, "payload sync+link"},
                        {TDurableState::EStage::PayloadRenamed, "payload rename"},
                        {TDurableState::EStage::SnapshotTempCreated, "sidecar create"},
                        {TDurableState::EStage::SnapshotWritten, "sidecar write"},
                        {TDurableState::EStage::SnapshotFileSynced, "sidecar sync"},
                        {TDurableState::EStage::SnapshotRenamed, "sidecar rename"},
                        {TDurableState::EStage::LogTempCreated, "log create"},
                        {TDurableState::EStage::LogWritten, "log write"},
                        {TDurableState::EStage::LogFileSynced, "log sync"},
                        {TDurableState::EStage::LogRenamed, "log rename"},
                        {TDurableState::EStage::SnapshotDirectorySynced, "dir sync"},
                        {TDurableState::EStage::LogDirectorySynced, "dir sync"},
                        {TDurableState::EStage::TempCreated, "manifest create"},
                        {TDurableState::EStage::PayloadStarted, "manifest write"},
                        {TDurableState::EStage::Written, "manifest write"},
                        {TDurableState::EStage::FileSynced, "manifest sync"},
                        {TDurableState::EStage::Renamed, "manifest rename"},
                        {TDurableState::EStage::DirectorySynced, "manifest dir sync"},
                    };
                    std::cerr << "Checkpoint " << snapshot->Index << " storage " << ms(storage.Total())
                              << " ms: queue drain " << ms(storage.QueueDrain);
                    for (const auto& [stage, name] : stages)
                        if (const auto spent = ms(storage.Stages[size_t(stage)]))
                            std::cerr << " " << name << " " << spent;
                    std::cerr << ", remove replaced " << ms(storage.RemoveReplaced) << "\n";
                }
            }
        } catch (const TCompactionDeferred& error) {
            std::cerr << "Checkpoint deferred: " << error.what() << "\n";
        } catch (const std::exception& error) {
            // The durable state image already contains the authoritative snapshot.
            // A failed standalone checkpoint export can be retried safely.
            std::cerr << "Checkpoint failed: " << error.what() << "\n";
        }
    }
}

#ifdef __linux__
static volatile std::sig_atomic_t PeerConfigReloadRequested = 0;
// Read the membership file at startup and again on SIGUSR1.
static volatile std::sig_atomic_t MembershipReloadRequested = 1;

static void RequestMembershipReload(int) {
    MembershipReloadRequested = 1;
}

// Stands in for a voter of the local configuration that the peer config no
// longer lists: messages to it are dropped.
struct TUnreachableNode : INode {
    void Send(TMessageHolder<TMessage>) override {}
    bool TrySend(TMessageHolder<TMessage>) override { return false; }
    void Drain() override {}
};

// The target voter set: node IDs separated by spaces, commas or newlines;
// '#' starts a comment.
static std::vector<uint32_t> LoadMembershipTarget(const std::string& path) {
    std::ifstream file(path);
    if (!file) throw std::runtime_error("Cannot open membership file: " + path);
    std::vector<uint32_t> voters;
    std::string line;
    while (std::getline(file, line)) {
        line = line.substr(0, line.find('#'));
        for (auto& c : line) if (c == ',') c = ' ';
        std::istringstream words(line);
        std::string word;
        while (words >> word) {
            uint32_t id = 0;
            const auto result = std::from_chars(word.data(), word.data() + word.size(), id);
            if (result.ec != std::errc{} || result.ptr != word.data() + word.size() || !id)
                throw std::runtime_error("Invalid voter ID in membership file: " + word);
            voters.push_back(id);
        }
    }
    std::sort(voters.begin(), voters.end());
    if (voters.empty() || std::adjacent_find(voters.begin(), voters.end()) != voters.end())
        throw std::runtime_error("Membership file must list distinct voter IDs");
    return voters;
}

// Lease expiry: the leader revokes, through the log, each lease whose
// deadline has passed on its clock (docs/kv-leases.md). Idle watches that
// asked for progress get a progress frame every 10 s (docs/kv-watches.md).
template<typename TPoller, typename TSocket>
NNet::TVoidTask LeaseExpiryLoop(TPoller& poller, TRaftServer<TSocket>& server, std::shared_ptr<TKv> kv) {
    TBackgroundLoopGuard running;
    for (uint64_t tick = 1;; ++tick) {
        co_await poller.Sleep(std::chrono::milliseconds(100));
        if (StopRequested) co_return;
        try {
            co_await server.RunSerializedRaftTask([&](TRaft& raft) {
                if (tick % 100 == 0) kv->NotifyWatchProgress();
                for (const auto id : kv->TakeExpiredLeases()) {
                    try {
                        const NKvOps::TLeaseRequest revoke{.Kind = NKvOps::EKind::LeaseRevoke, .Id = id};
                        raft.Append(kv->Prepare(NKvOps::MakeLeaseRequest(revoke)));
                    } catch (const std::exception& error) {
                        // Offered again once the extension passes.
                        std::cerr << "Lease " << id << " expired, revoke not proposed: " << error.what() << "\n";
                    }
                }
            });
        } catch (const std::exception& error) {
            std::cerr << "Lease expiry: " << error.what() << "\n";
        }
    }
}

static std::string VoterList(const std::vector<uint32_t>& voters) {
    std::string out;
    for (const auto id : voters) out += (out.empty() ? "" : ",") + std::to_string(id);
    return out;
}

template<typename TPoller, typename TSocket>
NNet::TVoidTask MembershipLoop(TPoller& poller, TRaftServer<TSocket>& server, std::string path) {
    std::vector<uint32_t> target;
    std::string lastStatus;
    TBackgroundLoopGuard running;
    while (true) {
        co_await poller.Sleep(std::chrono::milliseconds(200));
        if (StopRequested) co_return;
        if (MembershipReloadRequested) {
            MembershipReloadRequested = 0;
            try {
                target = LoadMembershipTarget(path);
                std::cerr << "Membership target: " << VoterList(target) << "\n";
            } catch (const std::exception& error) {
                std::cerr << "Membership file: " << error.what() << "\n";
            }
        }
        if (target.empty()) continue;
        std::string status;
        try {
            status = server.WithSerializedRaft([&](TRaft& raft) { return ReconcileMembershipStep(raft, target, std::chrono::steady_clock::now()); });
        } catch (const std::exception& error) {
            status = std::string("retrying: ") + error.what();
        }
        if (status != lastStatus) {
            std::cerr << "Membership: " << status << "\n";
            lastStatus = std::move(status);
        }
    }
}

static void RequestPeerConfigReload(int) {
    PeerConfigReloadRequested = 1;
}

#endif

// --config path: options read from a file, one per line, as "name value",
// "name=value" or a bare "name" for a switch; the leading "--" is optional,
// and blank lines and lines starting with '#' are skipped. They take the
// place of "--config path" on the command line, so options after it
// override single-valued ones from the file, and list options (--node,
// --learner) add to the file's. Origins[i] names the file and line an
// argument came from, empty for the command line.
static bool ExpandConfigFile(int argc, char** argv, std::vector<std::string>& args, std::vector<std::string>& origins) {
    args.assign(1, argv[0]);
    origins.assign(1, "");
    bool seen = false;
    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--config")) {
            args.emplace_back(argv[i]);
            origins.emplace_back();
            continue;
        }
        if (i + 1 >= argc) { std::cerr << "--config requires a file\n"; return false; }
        if (seen) { std::cerr << "--config may be given only once\n"; return false; }
        seen = true;
        const std::string path = argv[++i];
        std::ifstream file(path);
        if (!file) {
            std::cerr << "Cannot read config file " << path << ": " << std::strerror(errno) << "\n";
            return false;
        }
        std::string line;
        for (int number = 1; std::getline(file, line); ++number) {
            const auto origin = "config file " + path + " line " + std::to_string(number);
            const auto first = line.find_first_not_of(" \t\r");
            if (first == std::string::npos || line[first] == '#') continue;
            line = line.substr(first, line.find_last_not_of(" \t\r") + 1 - first);
            auto split = line.find_first_of(" \t=");
            std::string name = line.substr(0, split), value;
            if (split != std::string::npos) {
                const auto start = line.find_first_not_of(" \t", line[split] == '=' ? split + 1 : split);
                // "name value", "name=value" and "name = value".
                if (start != std::string::npos && line[start] == '=' && line[split] != '=') {
                    const auto after = line.find_first_not_of(" \t", start + 1);
                    value = after == std::string::npos ? "" : line.substr(after);
                } else if (start != std::string::npos) {
                    value = line.substr(start);
                }
                if (value.empty()) {
                    std::cerr << origin << ": " << name << " has an empty value\n";
                    return false;
                }
            }
            if (name.rfind("--", 0) != 0) name = "--" + name;
            if (name == "--config") { std::cerr << origin << ": --config cannot be nested\n"; return false; }
            args.push_back(name);
            origins.push_back(origin);
            if (!value.empty()) {
                args.push_back(value);
                origins.push_back(origin);
            }
        }
        if (file.bad()) {
            std::cerr << "Cannot read config file " << path << ": " << std::strerror(errno) << "\n";
            return false;
        }
    }
    return true;
}

void usage(const char* prog) {
    std::cerr << prog << " [--config path (options from a file, one per line: \"name value\")] "
        "--client|--server --id myid "
        "(--node ip:port:id [--node ip:port:id ...] [--learner id ...] | --peer-config path) "
        "[--persist|--durable [--sync-storage|--sync-compaction]] "
        "[--initialize (create the Raft storage: only the first time a node runs)] "
        "[--data-dir dir (storage files; default the working directory)] [--snapshots entries] "
        "[--snapshot-staging-dir path --snapshot-staging-namespace group] "
        "[--tls-cert pem --tls-key pem --tls-ca pem [--tls-cluster-id name | --tls-identity cn] "
        "[--tls-expiry-warn-days n (7; 0: no early warning)] "
        "[--tls-expiry-report-seconds n (86400)] [--tls-crl pem (revocation lists, checked for peers and clients; reloaded on SIGHUP)] "
        "[--gateway-listen ip:port (etcd v3 JSON over HTTP, docs/kv-gateway.md) [--gateway-member id=url ...] "
        "[--gateway-tls-cert pem --gateway-tls-key pem [--gateway-tls-ca pem [--gateway-tls-crl pem]] (HTTPS; the CA verifies client certificates, the CRL revokes them; reloaded on SIGHUP)]] "
        "[--client-listen ip:port --client-tls-ca pem [--client-tls-cert pem --client-tls-key pem] [--peers-only-main-port] (a client-only listener verified against its own CA)]] "
        "[--snapshot-transfer-window ranges (1 sends one at a time)] "
        "[--large-snapshot-image-bytes n (large-image mode; needs the staging options)] "
        "[--validate-local-snapshots (decode each checkpoint's own image before publishing it)] "
        "[--compaction-certificate-max-term-age terms (0 disables)] "
        "[--election-timeout-ms n (1000)] [--heartbeat-ms n (100; half the election timeout when that is given)] [--rpc-timeout-ms n] "
        "[--leadership-expiration-ms n] "
        "[--leader-wait-ms n (twice the election timeout; 0 waits for the request timeout)] "
        "[--peer-silence-ms n (four election timeouts, at least 5000; 0 never reconnects a silent peer)] "
        "[--max-inflight-appends batches (1..128; 1 sends one batch per round trip)] "
        "[--pipeline-hold-ms n (0 sends every write at once)] "
        "[--idempotent [--client-state path]] [--stale] [--consistent] "
        "[--membership-file path (target voter IDs, reread on SIGUSR1) | --membership-admin "
        "(follow replicated membership targets from admin requests) "
        "[--membership-admin-from ip ... | --membership-admin-cert-name name ... (TLS: clients whose "
        "certificate has the name miniraft://<cluster>/admin/<name>)]\n";
    exit(0);
}

#ifdef __linux__
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

// kv --admin ip:port status | add <id> <ip:port> [--force] | remove <id> [--force] | transfer <id>
// Membership admin client: reads the status from any server, builds the new
// voter set from the committed configuration and sends it as a membership
// target with that configuration's index as a compare-and-set, retrying when
// another change got there first or a change is still in progress. --force
// sends it without the compare-and-set, replacing a change in flight (for
// example one that adds an unreachable node).
namespace NAdmin {

struct TReply { uint64_t Index = 0; uint32_t Error = 0; std::string Text; };

// --tls-ca, --tls-cert and --tls-key: mutual TLS with the cluster's CA. The
// server's certificate is checked against that CA only, not for which node it
// names, so the CA is the root of trust for who receives admin requests.
struct TTls {
    std::string Ca, Cert, Key, ClusterId, Identity, ExpectNode, Crl;
    bool Enabled() const { return !Ca.empty(); }
};
TTls Tls;

// The whole command, retries included, must end by this time (--admin-timeout).
int TimeoutSeconds = 30;
std::chrono::steady_clock::time_point Deadline;

// A step that ran out of time, as opposed to one that failed.
// Sent is set once the request may have reached the node, so that it may have been applied.
struct TTimedOut : std::runtime_error {
    TTimedOut(const std::string& message, bool sent) : std::runtime_error(message), Sent(sent) {}
    bool Sent;
};

[[noreturn]] void TimedOut(const std::string& what, const std::string& server, bool sent = false) {
    throw TTimedOut("timed out after " + std::to_string(TimeoutSeconds) + " s waiting for " + what + " from " + server,
                    sent);
}

// What is left of the budget, at least a second so that one last exchange can finish.
timeval Remaining() {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
        Deadline - std::chrono::steady_clock::now()).count();
    const auto ms = std::max<long long>(left, 1000);
    return timeval{time_t(ms / 1000), suseconds_t((ms % 1000) * 1000)};
}

bool WouldBlock() { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINPROGRESS; }

TReply Exchange(const std::string& server, uint32_t flags, const std::string& data, uint32_t cookie) {
    const auto colon = server.rfind(':');
    if (colon == std::string::npos) throw std::invalid_argument("--admin requires ip:port");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(uint16_t(std::stoi(server.substr(colon + 1))));
    if (inet_pton(AF_INET, server.substr(0, colon).c_str(), &address.sin_addr) != 1)
        throw std::invalid_argument("--admin requires an IPv4 ip:port");
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "socket");
    struct TCloser { int Fd; ~TCloser() { ::close(Fd); } } closer{fd};
    {
        // Connect without blocking past the deadline, then read and write with what is left.
        const int flagsBefore = ::fcntl(fd, F_GETFL, 0);
        ::fcntl(fd, F_SETFL, flagsBefore | O_NONBLOCK);
        if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
            if (errno != EINPROGRESS) throw std::system_error(errno, std::generic_category(), "connect");
            const auto wait = Remaining();
            pollfd waiting{fd, POLLOUT, 0};
            const int ready = ::poll(&waiting, 1, int(wait.tv_sec * 1000 + wait.tv_usec / 1000));
            if (ready == 0) TimedOut("a connection", server);
            int failure = 0;
            socklen_t length = sizeof(failure);
            if (ready < 0 || ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &failure, &length) != 0)
                throw std::system_error(errno, std::generic_category(), "connect");
            if (failure) throw std::system_error(failure, std::generic_category(), "connect");
        }
        ::fcntl(fd, F_SETFL, flagsBefore);
        const auto left = Remaining();
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &left, sizeof(left));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &left, sizeof(left));
    }
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(nullptr, &SSL_CTX_free);
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl(nullptr, &SSL_free);
    if (Tls.Enabled()) {
        context.reset(SSL_CTX_new(TLS_client_method()));
        if (!context) throw std::runtime_error("cannot create a TLS context");
        if (SSL_CTX_load_verify_locations(context.get(), Tls.Ca.c_str(), nullptr) != 1)
            throw std::runtime_error("cannot load --tls-ca");
        if (SSL_CTX_use_certificate_chain_file(context.get(), Tls.Cert.c_str()) != 1 ||
            SSL_CTX_use_PrivateKey_file(context.get(), Tls.Key.c_str(), SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(context.get()) != 1)
            throw std::runtime_error("cannot load --tls-cert and --tls-key");
        if (!Tls.Crl.empty()) NPeerIdentity::LoadCrl(context.get(), Tls.Crl);
        SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER, nullptr);
        ssl.reset(SSL_new(context.get()));
        if (!ssl || SSL_set_fd(ssl.get(), fd) != 1) throw std::runtime_error("TLS handshake failed");
        errno = 0;
        if (SSL_connect(ssl.get()) != 1) {
            if (WouldBlock()) TimedOut("the TLS handshake", server);
            throw std::runtime_error("TLS handshake failed");
        }
        if (!Tls.ExpectNode.empty()) {
            TTlsOptions expect;
            expect.ExpectNode = *NPeerIdentity::ParseNodeId(Tls.ExpectNode);
            NPeerIdentity::TPolicy policy;
            policy.Source = Tls.Identity == "cn" ? NPeerIdentity::ESource::CommonName
                : NPeerIdentity::ESource::SanUri;
            policy.ClusterId = Tls.ClusterId;
            NPeerIdentity::ValidatePolicy(policy);
            std::unique_ptr<X509, decltype(&X509_free)> certificate(SSL_get1_peer_certificate(ssl.get()),
                &X509_free);
            expect.VerifyServerNode(certificate.get(), policy);
        }
    }
    std::string frame(16, '\0');
    const uint32_t header[4] = {uint32_t(EMessageType::COMMAND_REQUEST), uint32_t(16 + data.size()), flags, cookie};
    memcpy(frame.data(), header, sizeof(header));
    frame += data;
    const ssize_t sent = ssl ? SSL_write(ssl.get(), frame.data(), int(frame.size()))
        : ::send(fd, frame.data(), frame.size(), MSG_NOSIGNAL);
    if (sent != ssize_t(frame.size())) {
        if (WouldBlock()) TimedOut("the request to be accepted", server, sent > 0);
        throw std::runtime_error("send failed");
    }
    auto readAll = [&](size_t size) {
        std::string bytes(size, '\0');
        for (size_t done = 0; done < size;) {
            errno = 0;
            const ssize_t got = ssl ? SSL_read(ssl.get(), bytes.data() + done, int(size - done))
                : ::recv(fd, bytes.data() + done, size - done, 0);
            if (got <= 0) {
                if (got < 0 && WouldBlock()) TimedOut("a reply", server, true);
                throw std::runtime_error("connection closed");
            }
            done += size_t(got);
        }
        return bytes;
    };
    uint32_t kindLength[2];
    memcpy(kindLength, readAll(8).data(), 8);
    if (kindLength[0] != uint32_t(EMessageType::COMMAND_RESPONSE) || kindLength[1] < 24 || kindLength[1] > (1u << 24))
        throw std::runtime_error("unexpected reply");
    const auto body = readAll(kindLength[1] - 8);
    TReply reply;
    uint32_t cookieAndError[2];
    memcpy(&reply.Index, body.data(), 8);
    memcpy(cookieAndError, body.data() + 8, 8);
    reply.Error = cookieAndError[1];
    reply.Text = body.substr(16);
    return reply;
}

// The committed configuration from a status report: its index, voters, and
// whether it is settled (stable, nothing pending).
using TStatus = NKvGateway::TMembershipStatus;

TStatus ParseStatus(const std::string& report) { return NKvGateway::ParseMembershipStatus(report); }

// The change was sent and no reply came. Asks once more, with a short fresh budget, whether a
// newer target with the requested voters is committed (the report names the voters, not the
// endpoints). Exits 3 when it is, 4 when none is committed (yet: a leader that still holds the
// request can commit it later) and 1 when the node cannot be asked.
int CheckAfterTimeout(const std::string& timedOut, const std::string& server,
        const std::vector<uint32_t>& voters, uint64_t targetBefore, uint32_t& cookie) {
    TimeoutSeconds = std::min(TimeoutSeconds, 5);
    Deadline = std::chrono::steady_clock::now() + std::chrono::seconds(TimeoutSeconds);
    TStatus after;
    try {
        after = ParseStatus(Exchange(server, TCommandRequest::EMembershipStatus, "", ++cookie).Text);
    } catch (const std::exception& error) {
        throw std::runtime_error(timedOut + "; the request may still have been applied, and checking failed: " +
            error.what());
    }
    const bool committed = after.TargetIndex > targetBefore && after.TargetVoters == voters;
    std::cerr << "kv --admin: " << timedOut << "; ";
    if (committed) std::cerr << "the change is committed (target index " << after.TargetIndex << ")\n";
    else std::cerr << "no such change is committed yet (it may still commit later)\n";
    return committed ? 3 : 4;
}

int Run(int argc, char** argv) {
    // The TLS options can come anywhere after --admin; the rest keeps its order.
    std::vector<char*> kept{argv[0], argv[1]};
    int& timeoutSeconds = TimeoutSeconds;
    for (int i = 2; i < argc; ++i) {
        const std::string_view option(argv[i]);
        if (option == "--admin-timeout") {
            const std::string_view text = i + 1 < argc ? argv[i + 1] : "";
            const auto parsed = std::from_chars(text.data(), text.data() + text.size(), timeoutSeconds);
            if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() ||
                    timeoutSeconds < 1 || timeoutSeconds > 3600) {
                std::cerr << "--admin-timeout takes a number of seconds from 1 to 3600\n"; return 2;
            }
            ++i;
            continue;
        }
        std::string* target = option == "--tls-ca" ? &Tls.Ca : option == "--tls-cert" ? &Tls.Cert
            : option == "--tls-key" ? &Tls.Key : option == "--tls-cluster-id" ? &Tls.ClusterId
            : option == "--tls-identity" ? &Tls.Identity : option == "--tls-expect-node" ? &Tls.ExpectNode
            : option == "--tls-crl" ? &Tls.Crl
            : nullptr;
        if (!target) { kept.push_back(argv[i]); continue; }
        if (i + 1 >= argc || !argv[i + 1][0] || !target->empty()) {
            std::cerr << option << " requires one path\n"; return 2;
        }
        *target = argv[++i];
    }
    if (!Tls.Ca.empty() != !Tls.Cert.empty() || !Tls.Ca.empty() != !Tls.Key.empty()) {
        std::cerr << "TLS requires --tls-ca, --tls-cert and --tls-key\n"; return 2;
    }
    if (!Tls.ExpectNode.empty() && (!Tls.Enabled() || !NPeerIdentity::ParseNodeId(Tls.ExpectNode))) {
        std::cerr << "--tls-expect-node takes a positive node ID and needs TLS\n"; return 2;
    }
    if (Tls.ExpectNode.empty() && (!Tls.ClusterId.empty() || !Tls.Identity.empty())) {
        std::cerr << "--tls-cluster-id and --tls-identity need --tls-expect-node\n"; return 2;
    }
    if (!Tls.Identity.empty() && Tls.Identity != "san" && Tls.Identity != "cn") {
        std::cerr << "--tls-identity must be san or cn\n"; return 2;
    }
    if (Tls.Identity == "cn" && !Tls.ClusterId.empty()) {
        std::cerr << "--tls-cluster-id applies to --tls-identity san only\n"; return 2;
    }
    if (!Tls.Crl.empty() && !Tls.Enabled()) {
        std::cerr << "--tls-crl needs TLS\n"; return 2;
    }
    if (!Tls.ExpectNode.empty()) {
        NPeerIdentity::TPolicy policy;
        policy.Source = Tls.Identity == "cn" ? NPeerIdentity::ESource::CommonName : NPeerIdentity::ESource::SanUri;
        policy.ClusterId = Tls.ClusterId;
        try { NPeerIdentity::ValidatePolicy(policy); }
        catch (const std::invalid_argument& error) { std::cerr << error.what() << " (--tls-cluster-id)\n"; return 2; }
    }
    argc = int(kept.size());
    argv = kept.data();
    if (argc < 4) {
        std::cerr << "usage: kv --admin ip:port status | add <id> <ip:port> [--force] | move <id> <ip:port> [--force] | remove <id> [--force] "
                     "| transfer <id> | load-image <file> [--admin-timeout seconds] [--tls-ca pem --tls-cert pem --tls-key pem [--tls-expect-node id [--tls-cluster-id name | --tls-identity cn]] [--tls-crl pem]]\n";
        return 2;
    }
    const std::string server = argv[2], command = argv[3];
    Deadline = std::chrono::steady_clock::now() + std::chrono::seconds(timeoutSeconds);
    uint32_t cookie = 1;
    if (command == "status") {
        const auto reply = Exchange(server, TCommandRequest::EMembershipStatus, "", cookie);
        std::cout << reply.Text;
        return reply.Error ? 1 : 0;
    }
    if (command == "load-image") {
        // Replays a gateway snapshot (/v3/maintenance/snapshot: the image and
        // its SHA-256) into an empty cluster as ordinary puts. Keys get new
        // revisions and leases are not restored (docs/kv-gateway.md).
        if (argc != 5) { std::cerr << "usage: kv --admin ip:port load-image <file>\n"; return 2; }
        std::ifstream file(argv[4], std::ios::binary);
        if (!file) { std::cerr << "kv --admin: cannot read " << argv[4] << "\n"; return 1; }
        std::string blob((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
        if (blob.size() < SHA256_DIGEST_LENGTH) { std::cerr << "kv --admin: " << argv[4] << " is too short\n"; return 1; }
        const auto image = std::string_view(blob).substr(0, blob.size() - SHA256_DIGEST_LENGTH);
        unsigned char digest[SHA256_DIGEST_LENGTH];
        SHA256(reinterpret_cast<const unsigned char*>(image.data()), image.size(), digest);
        if (memcmp(digest, blob.data() + image.size(), sizeof(digest)) != 0) {
            std::cerr << "kv --admin: " << argv[4] << " fails its SHA-256 check\n"; return 1;
        }
        TKv source;
        try {
            // Its index only bounds the image's revisions; any past them will do.
            source.LoadSnapshot(image, uint64_t(INT64_MAX));
        } catch (const std::exception& error) {
            std::cerr << "kv --admin: " << argv[4] << " is not a kv image: " << error.what() << "\n"; return 1;
        }
        const NKvOps::TRangeOp everything{.Key = std::string(1, '\0'), .RangeEnd = std::string(1, '\0')};
        auto all = source.Read(NKvOps::MakeRangeRequest(everything), source.LastAppliedIndex).Cast<TCommandResponse>();
        const auto keys = NKvOps::DecodeRangeResult(std::string_view(all->Data, all->Len - sizeof(TCommandResponse))).Kvs;
        // Retries a write until the deadline: an election or a busy leader passes.
        auto send = [&](const TMessageHolder<TCommandRequest>& request) {
            const std::string payload(request->Data, request->Len - sizeof(TCommandRequest));
            std::string reason = "no attempt completed";
            for (int attempts = 0;; ++attempts) {
                if (attempts && std::chrono::steady_clock::now() >= Deadline)
                    throw std::runtime_error("gave up after " + std::to_string(timeoutSeconds) + " s: " + reason);
                if (attempts) std::this_thread::sleep_for(std::chrono::milliseconds(200));
                const auto reply = Exchange(server, request->Flags, payload, ++cookie);
                if (!reply.Error) return reply;
                if (reply.Error != TCommandResponse::Failed && reply.Error != TCommandResponse::Overloaded)
                    throw std::runtime_error("refused: " + reply.Text);
                reason = reply.Text.empty() ? "no leader answered" : reply.Text;
            }
        };
        // Only into an empty store: a restore must not merge with live keys.
        const auto present = send(NKvOps::MakeRangeRequest(NKvOps::TRangeOp{
            .Key = everything.Key, .RangeEnd = everything.RangeEnd, .CountOnly = true}, TCommandRequest::EConsistent));
        if (NKvOps::DecodeRangeResult(present.Text).Count) {
            std::cerr << "kv --admin: the cluster already has keys; load-image needs an empty one\n"; return 1;
        }
        size_t transactions = 0;
        uint64_t revision = 0;
        for (size_t first = 0; first < keys.size();) {
            NKvOps::TTxn txn;
            size_t bytes = 0;
            while (first < keys.size() && txn.Success.size() < NKvOps::MaxTxnOps &&
                   (txn.Success.empty() || bytes + keys[first].Key.size() + keys[first].Value.size() < (1u << 20))) {
                bytes += keys[first].Key.size() + keys[first].Value.size();
                txn.Success.push_back(NKvOps::TPutOp{.Key = keys[first].Key, .Value = keys[first].Value});
                ++first;
            }
            revision = send(NKvOps::MakeTxnRequest(txn)).Index;
            ++transactions;
        }
        std::cout << "loaded " << keys.size() << " keys in " << transactions << " transactions";
        if (transactions) std::cout << " at index " << revision;
        std::cout << "\n";
        return 0;
    }
    if (command == "transfer") {
        // Hands leadership to a voter; the reply comes once it leads.
        uint32_t target = 0;
        const std::string_view text = argc == 5 ? argv[4] : "";
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), target);
        if (argc != 5 || parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() || !target) {
            std::cerr << "usage: kv --admin ip:port transfer <id>\n";
            return 2;
        }
        std::string payload(sizeof(target), '\0');
        memcpy(payload.data(), &target, sizeof(target));
        std::string reason = "no attempt completed";
        int attempts = 0;
        for (;;) {
            if (attempts && std::chrono::steady_clock::now() >= Deadline) break;
            if (attempts++) std::this_thread::sleep_for(std::chrono::milliseconds(500));
            const auto reply = Exchange(server, TCommandRequest::ELeadershipTransfer, payload, ++cookie);
            if (!reply.Error) { std::cout << reply.Text; return 0; }
            if (reply.Error != TCommandResponse::Failed && reply.Error != TCommandResponse::Overloaded) {
                std::cerr << "refused: " << reply.Text << "\n";
                return 1;
            }
            reason = !reply.Text.empty() ? reply.Text
                : reply.Error == TCommandResponse::Overloaded ? "the leader is overloaded" : "no leader answered";
        }
        std::cerr << "gave up after " << timeoutSeconds << " s (" << attempts << " attempts): " << reason << "\n";
        return 1;
    }
    const bool force = argc >= 5 && !strcmp(argv[argc - 1], "--force");
    const int arguments = argc - (force ? 1 : 0);
    if ((command != "add" || arguments != 6) && (command != "move" || arguments != 6) &&
            (command != "remove" || arguments != 5)) {
        std::cerr << "usage: kv --admin ip:port status | add <id> <ip:port> [--force] | move <id> <ip:port> [--force] | remove <id> [--force] | transfer <id>\n";
        return 2;
    }
    uint32_t id = 0;
    {
        const std::string_view text = argv[4];
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), id);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() || !id) {
            std::cerr << "kv --admin: invalid node id " << text << "\n";
            return 2;
        }
    }
    if (command != "remove") {
        // Catches an address no replica could parse (shape, port range, id) before it is
        // committed. A host name that fails to resolve is only found by the replicas.
        try {
            (void)THost(std::string(argv[5]) + ":" + std::to_string(id));
        } catch (const std::exception& error) {
            std::cerr << "kv --admin: invalid address " << argv[5] << ": " << error.what() << "\n";
            return 2;
        }
    }
    // Retried until the deadline: a change in flight, a leader election and a busy
    // leader all pass; the last reason is reported if the time runs out.
    const auto deadline = Deadline;
    std::string reason = "no attempt completed";
    int attempts = 0;
    for (;;) {
        if (attempts && std::chrono::steady_clock::now() >= deadline) break;
        if (attempts++) std::this_thread::sleep_for(std::chrono::milliseconds(500));
        const auto status = ParseStatus(Exchange(server, TCommandRequest::EMembershipStatus, "", ++cookie).Text);
        if (!status.Settled && !force) { reason = "a membership change is already in progress"; continue; }
        TMembershipTarget target;
        target.Voters = status.Voters;
        if (command == "move") {
            // The same voters, with a new address for one of them.
            if (std::find(target.Voters.begin(), target.Voters.end(), id) == target.Voters.end()) {
                std::cerr << "kv --admin: move needs a current voter\n"; return 1;
            }
            target.Endpoints = {{id, argv[5]}};
        } else if (command == "add") {
            if (std::find(target.Voters.begin(), target.Voters.end(), id) == target.Voters.end())
                target.Voters.push_back(id);
            std::sort(target.Voters.begin(), target.Voters.end());
            target.Endpoints = {{id, argv[5]}};
        } else {
            target.Voters.erase(std::remove(target.Voters.begin(), target.Voters.end(), id), target.Voters.end());
        }
        if (!force) target.ExpectedConfigurationIndex = status.Index;
        TReply reply;
        try {
            reply = Exchange(server, TCommandRequest::EMembership, EncodeMembershipTarget(target), ++cookie);
        } catch (const TTimedOut& error) {
            // The leader may have logged the target before the reply was lost.
            if (!error.Sent) throw;
            return CheckAfterTimeout(error.what(), server, target.Voters, status.TargetIndex, cookie);
        }
        if (!reply.Error) {
            std::cout << "accepted target";
            for (auto voter : target.Voters) std::cout << ' ' << voter;
            std::cout << " at index " << reply.Index << "\n";
            return 0;
        }
        // Another change committed first, or is still in flight: read the
        // status again.
        if (!reply.Text.empty()) reason = reply.Text;
        else reason = reply.Error == TCommandResponse::Overloaded ? "the leader is overloaded"
                                                                  : "no leader answered";
        if (reply.Text.find("not the expected") != std::string::npos ||
            reply.Text.find("in progress") != std::string::npos)
            continue;
        if (reply.Error != TCommandResponse::Failed && reply.Error != TCommandResponse::Overloaded) {
            std::cerr << "refused: " << reply.Text << "\n";
            return 1;
        }
    }
    std::cerr << "gave up after " << timeoutSeconds << " s (" << attempts << " attempts): " << reason << "\n";
    return 1;
}

} // namespace NAdmin
#endif

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
#ifdef __linux__
    if (argc >= 2 && !strcmp(argv[1], "--admin")) {
        try { return NAdmin::Run(argc, argv); }
        catch (const std::exception& error) { std::cerr << "kv --admin: " << error.what() << "\n"; return 1; }
    }
#endif
    std::vector<std::string> expandedArgs, argOrigins;
    if (!ExpandConfigFile(argc, argv, expandedArgs, argOrigins)) return 1;
    std::vector<char*> expandedArgv;
    for (auto& arg : expandedArgs) expandedArgv.push_back(arg.data());
    expandedArgv.push_back(nullptr);
    argc = static_cast<int>(expandedArgs.size());
    argv = expandedArgv.data();
    std::string dataDir;
    std::vector<THost> hosts;
    THost myHost;
    TNodeDict nodes;
    std::vector<uint32_t> learners;
    uint32_t id = 0;
    bool server = false;
    bool persist = false;
    bool durable = false;
    bool initialize = false;
    // --durable publishes on an I/O thread unless --sync-storage is given
    // (docs/storage-off-event-loop-design.md).
    std::optional<bool> asyncStorage;
    // Checkpoints publish in the background with asynchronous storage
    // unless --sync-compaction is given (docs/large-snapshot-design.md).
    std::optional<bool> asyncCompaction;
    // Heap budget for captures held in memory (large-image mode with
    // asynchronous compaction); default one image at the full limit.
    std::optional<uint64_t> snapshotHeapBytes;
    bool idempotent = false;
    std::string peerConfig;
    std::string membershipFile;
    bool membershipAdmin = false;  // Follow replicated membership targets.
    // Client addresses allowed to send membership requests; none: refused.
    std::vector<std::string> membershipAdminFrom;
    // With TLS: certificate names (miniraft://<cluster>/admin/<name>) allowed to
    // send membership requests.
    std::vector<std::string> membershipAdminCertNames;
    // Mutual TLS for peer and client connections (docs/peer-authentication-design.md).
    TTlsOptions tlsOptions;
    auto& tlsCert = tlsOptions.Cert;
    auto& tlsKey = tlsOptions.Key;
    auto& tlsCa = tlsOptions.Ca;
    std::string clientListen, clientTlsCa, clientTlsCert, clientTlsKey;
    std::string gatewayListen, gatewayTlsCert, gatewayTlsKey, gatewayTlsCa, gatewayTlsCrl;
    std::map<uint32_t, std::string> gatewayMembers;
    bool peersOnly = false;
    auto& tlsClusterId = tlsOptions.ClusterId;
    auto& tlsIdentity = tlsOptions.Identity;
    TRaft::TLogLimits logLimits;
    // This KV's encoder writes the images it captures; followers and restarts
    // still validate what they install.
    logLimits.TrustLocalSnapshotImages = true;
    // Zero keeps the default, or derives it from --election-timeout-ms.
    uint32_t electionMs = 0, heartbeatMs = 0, rpcMs = 0, expirationMs = 0;
    // A request on a node that knows no leader is answered Failed after this
    // long. Unset: twice the election timeout. Zero: the request timeout.
    std::optional<uint32_t> leaderWaitMs;
    // A leader redials a voter that has answered nothing for this long while
    // its connection stays up, and a follower its leader when the leader has
    // kept missing its answers this long. Unset: four election timeouts, at
    // least 5 s.
    std::optional<uint32_t> peerSilenceMs;
    bool pipelineOptions = false;
    std::string clientStatePath;
    uint64_t snapshotInterval = 0;
    std::optional<uint64_t> certificateMaxTermAge;
    uint32_t flags = 0;
    int i = 1;
    const int parseError = [&]() -> int {
    for (; i < argc; i++) {
        if (!strcmp(argv[i], "--server")) {
            server = true;
        } else if (!strcmp(argv[i], "--data-dir")) {
            if (i + 1 >= argc) { std::cerr << "--data-dir requires a directory\n"; return 1; }
            dataDir = argv[++i];
        } else if (!strcmp(argv[i], "--node")) {
            if (i + 1 >= argc) { std::cerr << "--node requires address:port:id\n"; return 1; }
            try { hosts.emplace_back(argv[++i]); }
            catch (const std::invalid_argument& error) { std::cerr << error.what() << "\n"; return 1; }
        } else if (std::string tlsError; tlsOptions.Take(argc, argv, i, tlsError)) {
            if (!tlsError.empty()) { std::cerr << tlsError << "\n"; return 1; }
        } else if (!strcmp(argv[i], "--peers-only-main-port")) {
            peersOnly = true;
        } else if (!strcmp(argv[i], "--gateway-listen")) {
            if (i + 1 >= argc || !argv[i + 1][0] || !gatewayListen.empty()) {
                std::cerr << argv[i] << " requires one value\n"; return 1;
            }
            gatewayListen = argv[++i];
        } else if (!strcmp(argv[i], "--gateway-tls-cert") || !strcmp(argv[i], "--gateway-tls-key") ||
                   !strcmp(argv[i], "--gateway-tls-ca") || !strcmp(argv[i], "--gateway-tls-crl")) {
            std::string& target = !strcmp(argv[i], "--gateway-tls-cert") ? gatewayTlsCert
                : !strcmp(argv[i], "--gateway-tls-key") ? gatewayTlsKey
                : !strcmp(argv[i], "--gateway-tls-ca") ? gatewayTlsCa : gatewayTlsCrl;
            if (i + 1 >= argc || !argv[i + 1][0] || !target.empty()) {
                std::cerr << argv[i] << " requires one value\n"; return 1;
            }
            target = argv[++i];
        } else if (!strcmp(argv[i], "--gateway-member")) {
            // id=url: a member's gateway URL for /v3/cluster/member/list.
            const std::string_view value = i + 1 < argc ? argv[i + 1] : "";
            const auto equals = value.find('=');
            uint32_t id = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + std::min(equals, value.size()), id);
            if (equals == std::string_view::npos || parsed.ec != std::errc{} ||
                    parsed.ptr != value.data() + equals || !id || equals + 1 == value.size() ||
                    gatewayMembers.contains(id)) {
                std::cerr << "--gateway-member requires id=url, once per id\n"; return 1;
            }
            gatewayMembers.emplace(id, std::string(value.substr(equals + 1)));
            ++i;
        } else if (!strcmp(argv[i], "--client-listen") || !strcmp(argv[i], "--client-tls-ca") ||
                   !strcmp(argv[i], "--client-tls-cert") || !strcmp(argv[i], "--client-tls-key")) {
            std::string& target = !strcmp(argv[i], "--client-listen") ? clientListen
                : !strcmp(argv[i], "--client-tls-ca") ? clientTlsCa
                : !strcmp(argv[i], "--client-tls-cert") ? clientTlsCert : clientTlsKey;
            if (i + 1 >= argc || !argv[i + 1][0] || !target.empty()) {
                std::cerr << argv[i] << " requires one value\n"; return 1;
            }
            target = argv[++i];
        } else if (!strcmp(argv[i], "--membership-admin-cert-name")) {
            if (i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--membership-admin-cert-name requires a name\n"; return 1;
            }
            membershipAdminCertNames.push_back(argv[++i]);
        } else if (!strcmp(argv[i], "--membership-admin")) {
            membershipAdmin = true;
        } else if (!strcmp(argv[i], "--membership-admin-from")) {
            if (i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--membership-admin-from requires an IP address\n"; return 1;
            }
            membershipAdminFrom.push_back(argv[++i]);
        } else if (!strcmp(argv[i], "--membership-file")) {
            if (!membershipFile.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--membership-file requires one path\n"; return 1;
            }
            membershipFile = argv[++i];
        } else if (!strcmp(argv[i], "--peer-config")) {
            if (!peerConfig.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--peer-config requires one path\n"; return 1;
            }
            peerConfig = argv[++i];
        } else if (!strcmp(argv[i], "--id")) {
            if (i + 1 >= argc) { std::cerr << "--id requires a positive node ID\n"; return 1; }
            const std::string_view value(argv[++i]);
            const auto result = std::from_chars(value.data(), value.data() + value.size(), id);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || !id) {
                std::cerr << "--id requires a positive node ID\n"; return 1;
            }
        } else if (!strcmp(argv[i], "--persist")) {
            persist = true;
        } else if (!strcmp(argv[i], "--durable")) {
            persist = true;
            durable = true;
        } else if (!strcmp(argv[i], "--initialize")) {
            initialize = true;
        } else if (!strcmp(argv[i], "--async-storage") || !strcmp(argv[i], "--sync-storage")) {
            const bool async = !strcmp(argv[i], "--async-storage");
            if (asyncStorage && *asyncStorage != async) {
                std::cerr << "--async-storage and --sync-storage are exclusive\n"; return 1;
            }
            asyncStorage = async;
        } else if (!strcmp(argv[i], "--async-compaction") || !strcmp(argv[i], "--sync-compaction")) {
            const bool async = !strcmp(argv[i], "--async-compaction");
            if (asyncCompaction && *asyncCompaction != async) {
                std::cerr << "--async-compaction and --sync-compaction are exclusive\n"; return 1;
            }
            asyncCompaction = async;
        } else if (!strcmp(argv[i], "--idempotent")) {
            idempotent = true;
        } else if (!strcmp(argv[i], "--client-state")) {
            if (i + 1 >= argc) { std::cerr << "--client-state requires a path\n"; return 1; }
            clientStatePath = argv[++i];
        } else if (!strcmp(argv[i], "--snapshot-staging-dir")) {
            if (!logLimits.SnapshotStagingDirectory.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--snapshot-staging-dir requires one directory\n"; return 1;
            }
            logLimits.SnapshotStagingDirectory = argv[++i];
        } else if (!strcmp(argv[i], "--validate-local-snapshots")) {
            logLimits.TrustLocalSnapshotImages = false;
        } else if (!strcmp(argv[i], "--large-snapshot-image-bytes")) {
            char* end = nullptr;
            const auto bytes = i + 1 < argc ? strtoull(argv[i + 1], &end, 10) : 0;
            if (i + 1 >= argc || end == argv[i + 1] || *end ||
                bytes <= TSnapshot::MaxStreamedBytes || bytes > TSnapshot::MaxLargeBytes) {
                std::cerr << "--large-snapshot-image-bytes requires a size above "
                    << TSnapshot::MaxStreamedBytes << " and at most " << TSnapshot::MaxLargeBytes << "\n";
                return 1;
            }
            logLimits.MaxLargeSnapshotImageBytes = bytes; ++i;
        } else if (!strcmp(argv[i], "--snapshot-heap-bytes")) {
            char* end = nullptr;
            const auto bytes = i + 1 < argc ? strtoull(argv[i + 1], &end, 10) : 0;
            if (i + 1 >= argc || end == argv[i + 1] || *end || !bytes || bytes > TSnapshot::MaxLargeBytes) {
                std::cerr << "--snapshot-heap-bytes requires a size from 1 to " << TSnapshot::MaxLargeBytes << "\n";
                return 1;
            }
            snapshotHeapBytes = bytes; ++i;
        } else if (!strcmp(argv[i], "--max-inflight-appends")) {
            char* end = nullptr;
            const auto batches = i + 1 < argc ? strtoul(argv[i + 1], &end, 10) : 0;
            if (i + 1 >= argc || end == argv[i + 1] || *end || batches < 1 || batches > 128) {
                std::cerr << "--max-inflight-appends requires 1..128 batches\n"; return 1;
            }
            logLimits.MaxInflightAppends = uint32_t(batches); pipelineOptions = true; ++i;
        } else if (!strcmp(argv[i], "--pipeline-hold-ms")) {
            char* end = nullptr;
            const auto hold = i + 1 < argc ? strtoul(argv[i + 1], &end, 10) : 0;
            if (i + 1 >= argc || end == argv[i + 1] || *end || argv[i + 1][0] == '-' || hold > 60000) {
                std::cerr << "--pipeline-hold-ms requires 0..60000 milliseconds\n"; return 1;
            }
            logLimits.PipelineHold = std::chrono::milliseconds(hold); pipelineOptions = true; ++i;
        } else if (!strcmp(argv[i], "--snapshot-transfer-window")) {
            char* end = nullptr;
            const auto window = i + 1 < argc ? strtoul(argv[i + 1], &end, 10) : 0;
            // At most the node transport's per-peer queue of windowed ranges.
            if (i + 1 >= argc || end == argv[i + 1] || *end || window < 1 || window > 256) {
                std::cerr << "--snapshot-transfer-window requires 1..256 ranges\n"; return 1;
            }
            logLimits.SnapshotTransferWindow = uint32_t(window); ++i;
        } else if (!strcmp(argv[i], "--snapshot-staging-namespace")) {
            if (!logLimits.SnapshotStagingNamespace.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--snapshot-staging-namespace requires one stable group name\n"; return 1;
            }
            logLimits.SnapshotStagingNamespace = argv[++i];
        } else if (!strcmp(argv[i], "--election-timeout-ms") || !strcmp(argv[i], "--heartbeat-ms") ||
                   !strcmp(argv[i], "--rpc-timeout-ms") || !strcmp(argv[i], "--leadership-expiration-ms")) {
            const std::string_view name(argv[i]);
            auto& target = name == "--election-timeout-ms" ? electionMs
                : name == "--heartbeat-ms" ? heartbeatMs
                : name == "--rpc-timeout-ms" ? rpcMs : expirationMs;
            const std::string_view value(i + 1 < argc ? argv[++i] : "");
            const auto result = std::from_chars(value.data(), value.data() + value.size(), target);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || !target) {
                std::cerr << name << " requires a positive number of milliseconds\n"; return 1;
            }
        } else if (!strcmp(argv[i], "--leader-wait-ms")) {
            const std::string_view value(i + 1 < argc ? argv[++i] : "");
            uint32_t parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (value.empty() || result.ec != std::errc{} || result.ptr != value.data() + value.size()) {
                std::cerr << "--leader-wait-ms requires a number of milliseconds (0 waits for the request timeout)\n";
                return 1;
            }
            leaderWaitMs = parsed;
        } else if (!strcmp(argv[i], "--peer-silence-ms")) {
            const std::string_view value(i + 1 < argc ? argv[++i] : "");
            uint32_t parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (value.empty() || result.ec != std::errc{} || result.ptr != value.data() + value.size()) {
                std::cerr << "--peer-silence-ms requires a number of milliseconds (0 turns it off)\n";
                return 1;
            }
            peerSilenceMs = parsed;
        } else if (!strcmp(argv[i], "--snapshots")) {
            if (i + 1 >= argc) { std::cerr << "--snapshots requires a positive entry interval\n"; return 1; }
            const std::string_view value(argv[++i]);
            const auto result = std::from_chars(value.data(), value.data() + value.size(), snapshotInterval);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || !snapshotInterval) {
                std::cerr << "--snapshots requires a positive entry interval\n"; return 1;
            }
        } else if (!strcmp(argv[i], "--compaction-certificate-max-term-age")) {
            uint64_t terms = 0;
            const std::string_view value(i + 1 < argc ? argv[++i] : "");
            const auto result = std::from_chars(value.data(), value.data() + value.size(), terms);
            if (certificateMaxTermAge || value.empty() || result.ec != std::errc{} ||
                    result.ptr != value.data() + value.size()) {
                std::cerr << "--compaction-certificate-max-term-age requires one term count (0 disables)\n";
                return 1;
            }
            certificateMaxTermAge = terms;
        } else if (!strcmp(argv[i], "--learner")) {
            if (i + 1 >= argc) { std::cerr << "--learner requires a positive node ID\n"; return 1; }
            const std::string_view value(argv[++i]);
            uint32_t learner = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), learner);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || !learner) {
                std::cerr << "--learner requires a positive node ID\n"; return 1;
            }
            learners.push_back(learner);
        } else if (!strcmp(argv[i], "--stale")) {
            flags |= TCommandRequest::EStale;
        } else if (!strcmp(argv[i], "--consistent")) {
            flags |= TCommandRequest::EConsistent;
        } else if (!strcmp(argv[i], "--help")) {
            usage(argv[0]);
        } else if (strcmp(argv[i], "--client")) { // Client mode is the default.
            std::cerr << "Unknown argument: " << argv[i] << "\n";
            return 1;
        }
    }
    return 0;
    }();
    if (parseError) {
        const auto& origin = argOrigins[std::min(i, argc - 1)];
        if (!origin.empty()) std::cerr << "  (from " << origin << ")\n";
        return parseError;
    }
    if (!dataDir.empty()) {
        std::error_code error;
        if (!server) { std::cerr << "--data-dir requires --server\n"; return 1; }
        if (!std::filesystem::is_directory(dataDir, error)) {
            std::cerr << "--data-dir " << dataDir << " is not an existing directory\n"; return 1;
        }
    }
    // Storage files: state.durable.<id>, state.snapshot.<id> and the like.
    const std::string storageBase = dataDir.empty() ? "state" : (std::filesystem::path(dataDir) / "state").string();

    if (asyncStorage && (!server || !durable)) {
        std::cerr << (*asyncStorage ? "--async-storage" : "--sync-storage")
                  << " requires --server --durable\n"; return 1;
    }
    if (asyncCompaction && (!server || !durable)) {
        std::cerr << (*asyncCompaction ? "--async-compaction" : "--sync-compaction")
                  << " requires --server --durable\n"; return 1;
    }
    if (asyncCompaction.value_or(false) && !asyncStorage.value_or(true)) {
        std::cerr << "--async-compaction requires asynchronous storage (not --sync-storage)\n"; return 1;
    }
    if (!membershipFile.empty() && (!server || !durable)) {
        std::cerr << "--membership-file requires --server --durable\n"; return 1;
    }
    if (membershipAdmin && (!server || !durable || !membershipFile.empty())) {
        std::cerr << "--membership-admin requires --server --durable and replaces --membership-file\n"; return 1;
    }
    if (!peerConfig.empty()) {
        if (!server || !durable || !hosts.empty() || !learners.empty()) {
            std::cerr << "--peer-config requires --server --durable and replaces --node and --learner\n";
            return 1;
        }
        try {
            LoadPeerConfig(peerConfig, hosts, learners);
            if (std::none_of(hosts.begin(), hosts.end(), [id](const THost& host) { return host.Id == id; }))
                throw std::invalid_argument("Local node ID is missing from peer config");
        } catch (const std::exception& error) {
            std::cerr << error.what() << "\n";
            return 1;
        }
    }
    if (!logLimits.SnapshotStagingDirectory.empty()) {
#ifdef __linux__
        std::error_code error;
        if (!TRaft::TLogLimits::IsValidSnapshotStagingNamespace(logLimits.SnapshotStagingNamespace) ||
            !server || !durable ||
            !std::filesystem::is_directory(logLimits.SnapshotStagingDirectory, error)) {
            std::cerr << "--snapshot-staging-dir requires --server --durable, a valid group namespace, and an existing directory\n";
            return 1;
        }
        // Checked now: otherwise every checkpoint and received snapshot fails.
        if (const auto problem = TRaft::TLogLimits::SnapshotStagingDirectoryProblem(logLimits.SnapshotStagingDirectory); !problem.empty()) {
            std::cerr << "--snapshot-staging-dir: " << problem << "\n";
            return 1;
        }
#else
        std::cerr << "--snapshot-staging-dir requires Linux\n"; return 1;
#endif
    } else if (!logLimits.SnapshotStagingNamespace.empty()) {
        std::cerr << "--snapshot-staging-namespace requires --snapshot-staging-dir\n"; return 1;
    }
    if (logLimits.MaxLargeSnapshotImageBytes) {
        // The idempotent RSM installs only from a materialized image.
        if (logLimits.SnapshotStagingDirectory.empty() || idempotent) {
            std::cerr << "--large-snapshot-image-bytes requires --snapshot-staging-dir and not --idempotent\n";
            return 1;
        }
        // Room for one capture and one incoming transfer at the full limit;
        // the default staging budget is MaxStreamedBytes.
        logLimits.SnapshotStagingBudget = std::make_shared<TSnapshotInstallBudget>(
            2 * logLimits.MaxLargeSnapshotImageBytes);
    }
    if (certificateMaxTermAge) {
        if (!server) { std::cerr << "--compaction-certificate-max-term-age requires --server\n"; return 1; }
        logLimits.CompactionCertificateMaxTermAge = *certificateMaxTermAge;
    }
    if (pipelineOptions && !server) { std::cerr << "Replication pipeline options require --server\n"; return 1; }
    // etcd's timing by default: a 1000 ms election timeout and a 100 ms
    // heartbeat (the library's 5000 ms and 2500 ms took a failover about
    // 7 s). The RPC timeout and leadership expiration scale with it.
    if (server && !electionMs) {
        electionMs = 1000;
        if (!heartbeatMs) heartbeatMs = 100;
    }
    if (electionMs || heartbeatMs || rpcMs || expirationMs) {
        if (!server) { std::cerr << "Timing options require --server\n"; return 1; }
        using std::chrono::milliseconds;
        if (electionMs) {
            // Scale the related settings with the election timeout, keeping the
            // ratios of the defaults.
            logLimits.ElectionTimeout = milliseconds(electionMs);
            logLimits.HeartbeatInterval = milliseconds(electionMs) / 2;
            logLimits.RpcTimeout = milliseconds(electionMs) * 2;
            logLimits.LeadershipExpiration = milliseconds(electionMs) * 2;
        }
        if (heartbeatMs) logLimits.HeartbeatInterval = milliseconds(heartbeatMs);
        if (rpcMs) logLimits.RpcTimeout = milliseconds(rpcMs);
        if (expirationMs) logLimits.LeadershipExpiration = milliseconds(expirationMs);
        try { logLimits.ValidateTiming(); }
        catch (const std::invalid_argument& error) { std::cerr << error.what() << "\n"; return 1; }
    }
    // The gateway's status reports the leader's lease
    // (leaderLeaseRemainingMs), which this keeps valid.
    if (server) logLimits.LeaderLease = true;
    if (leaderWaitMs && !server) { std::cerr << "--leader-wait-ms requires --server\n"; return 1; }
    if (peerSilenceMs && !server) { std::cerr << "--peer-silence-ms requires --server\n"; return 1; }
    // A port proxy can keep a peer connection open after its far end closed:
    // the leader's messages then vanish and nothing else notices
    // (docs/timing.md, "Silent peers").
    const auto peerSilence = peerSilenceMs
        ? std::chrono::milliseconds(*peerSilenceMs)
        : std::max(std::chrono::milliseconds(5000),
            std::chrono::duration_cast<std::chrono::milliseconds>(logLimits.ElectionTimeout * 4));
    if (peerSilence.count() > 0 && peerSilence < 2 * logLimits.HeartbeatInterval) {
        std::cerr << "--peer-silence-ms must be 0 or at least two heartbeat intervals ("
            << (2 * logLimits.HeartbeatInterval).count() << " ms)\n";
        return 1;
    }
    // A node cut off from a majority never learns a leader; without a bound its
    // clients would wait out the whole request timeout. Two election timeouts
    // cover a normal election.
    TRequestProcessor::TAdmissionLimits admissionLimits;
    admissionLimits.LeaderWaitTimeout = leaderWaitMs
        ? std::chrono::duration_cast<ITimeSource::Time::duration>(std::chrono::milliseconds(*leaderWaitMs))
        : std::chrono::duration_cast<ITimeSource::Time::duration>(logLimits.ElectionTimeout * 2);
    if (!learners.empty() && (!server || !durable)) {
        std::cerr << "--learner requires --server --durable\n"; return 1;
    }
    if (snapshotInterval && (!server || !durable)) {
        std::cerr << "--snapshots requires --server --durable\n"; return 1;
    }
    if (idempotent && server && !durable) {
        std::cerr << "--idempotent server mode requires --durable\n"; return 1;
    }
    if (idempotent && !server && clientStatePath.empty()) {
        std::cerr << "--idempotent client mode requires --client-state\n"; return 1;
    }
    if (!idempotent && !clientStatePath.empty()) {
        std::cerr << "--client-state requires --idempotent\n"; return 1;
    }
    if (server && !clientStatePath.empty()) {
        std::cerr << "--client-state is only valid in client mode\n"; return 1;
    }
    if (hosts.empty()) { std::cerr << "No node endpoints configured\n"; return 1; }
    // --tls-expiry-* alone, with gateway TLS, set the gateway certificate's
    // expiry report and leave the peers without TLS.
    const bool tls = tlsOptions.Enabled() && !(server && !gatewayTlsCert.empty() && tlsOptions.OnlyExpiryOptions());
    NPeerIdentity::TPolicy tlsPolicy;
    if (clientListen.empty() != clientTlsCa.empty()) {
        std::cerr << "--client-listen and --client-tls-ca go together\n"; return 1;
    }
    if (clientTlsCert.empty() != clientTlsKey.empty() || (!clientTlsCert.empty() && clientListen.empty())) {
        std::cerr << "--client-tls-cert and --client-tls-key go together and need --client-listen\n"; return 1;
    }
    if (!gatewayMembers.empty() && gatewayListen.empty()) {
        std::cerr << "--gateway-member needs --gateway-listen\n"; return 1;
    }
    if (gatewayTlsCert.empty() != gatewayTlsKey.empty() || (!gatewayTlsCa.empty() && gatewayTlsCert.empty()) ||
            (!gatewayTlsCert.empty() && gatewayListen.empty())) {
        std::cerr << "--gateway-tls-cert and --gateway-tls-key go together and need --gateway-listen; "
                     "--gateway-tls-ca needs them\n";
        return 1;
    }
    if (!gatewayTlsCrl.empty() && gatewayTlsCa.empty()) {
        std::cerr << "--gateway-tls-crl needs --gateway-tls-ca: it revokes client certificates\n"; return 1;
    }
    // The gateway's own TLS, independent of the peers': built before the
    // server starts so a bad file stops startup.
    // SIGHUP builds a fresh one and swaps it in: new connections use it,
    // established ones keep theirs.
    const auto makeGatewayTlsContext = [&] {
        const auto log = [](const char* message) { std::cerr << message << "\n"; };
        auto context = gatewayTlsCa.empty()
            ? NNet::TSslContext::Server(gatewayTlsCert.c_str(), gatewayTlsKey.c_str(), log)
            : NNet::TSslContext::MutualTlsServer(gatewayTlsCert.c_str(), gatewayTlsKey.c_str(),
                                                 gatewayTlsCa.c_str(), log);
        // Client certificates are checked against these revocation lists.
        if (!gatewayTlsCrl.empty()) NPeerIdentity::LoadCrl(context.Ctx, gatewayTlsCrl);
        return context;
    };
    std::shared_ptr<NNet::TSslContext> gatewayTlsContext;
    // As the peers' certificate is: at startup, after a reload, and every
    // --tls-expiry-report-seconds.
    const auto reportGatewayExpiry = [&] {
        if (const auto notice = NPeerIdentity::CertificateExpiryNotice(gatewayTlsCert, tlsOptions.ExpiryWarnDays);
                !notice.empty())
            std::cerr << "Gateway " << notice << "\n";
        if (!gatewayTlsCrl.empty())
            if (const auto notice = NPeerIdentity::CrlNotice(gatewayTlsCrl, tlsOptions.ExpiryWarnDays); !notice.empty())
                std::cerr << "Gateway " << notice << "\n";
    };
    if (!gatewayTlsCert.empty()) {
        try {
            gatewayTlsContext = std::make_shared<NNet::TSslContext>(makeGatewayTlsContext());
        } catch (const std::exception& error) {
            std::cerr << "Cannot set up gateway TLS: " << error.what() << "\n"; return 1;
        }
        reportGatewayExpiry();
    }
    if (!gatewayListen.empty()) {
        if (!server || idempotent) { std::cerr << "--gateway-listen needs --server, without --idempotent\n"; return 1; }
        try { THost{gatewayListen + ":1"}; }
        catch (const std::invalid_argument&) { std::cerr << "--gateway-listen requires ip:port\n"; return 1; }
    }
    if (peersOnly && clientListen.empty()) {
        std::cerr << "--peers-only-main-port needs --client-listen\n"; return 1;
    }
    if (!clientListen.empty()) {
        if (!server || !tls) { std::cerr << "--client-listen needs --server and TLS\n"; return 1; }
        try { THost{clientListen + ":1"}; }
        catch (const std::invalid_argument&) { std::cerr << "--client-listen requires ip:port\n"; return 1; }
    }
    if (!membershipAdminCertNames.empty() && !tls) {
        std::cerr << "--membership-admin-cert-name requires TLS\n"; return 1;
    }
    if (tls) {
        if (tlsCert.empty() || tlsKey.empty() || tlsCa.empty()) {
            std::cerr << "TLS requires --tls-cert, --tls-key and --tls-ca\n"; return 1;
        }
        if (server && tlsOptions.ExpectNode) {
            std::cerr << "--tls-expect-node applies to clients only\n"; return 1;
        }
        if (!server) {
            if (!membershipAdminCertNames.empty() ||
                    (!tlsOptions.ExpectNode && (!tlsClusterId.empty() || !tlsIdentity.empty()))) {
                std::cerr << "--membership-admin-cert-name applies to --server only, and --tls-cluster-id and "
                    "--tls-identity to --server or --tls-expect-node\n";
                return 1;
            }
            if (idempotent) { std::cerr << "--idempotent does not support TLS yet\n"; return 1; }
        }
        if (!tlsIdentity.empty() && tlsIdentity != "san" && tlsIdentity != "cn") {
            std::cerr << "--tls-identity must be san or cn\n"; return 1;
        }
        tlsPolicy.Source = tlsIdentity == "cn" ? NPeerIdentity::ESource::CommonName
            : NPeerIdentity::ESource::SanUri;
        tlsPolicy.ClusterId = tlsClusterId;
        if (tlsPolicy.Source == NPeerIdentity::ESource::CommonName && !tlsClusterId.empty()) {
            std::cerr << "--tls-cluster-id applies to --tls-identity san only\n"; return 1;
        }
        if (server || tlsOptions.ExpectNode) {
            try { NPeerIdentity::ValidatePolicy(tlsPolicy); }
            catch (const std::invalid_argument& error) {
                std::cerr << error.what() << " (--tls-cluster-id)\n"; return 1;
            }
            if (!membershipAdminCertNames.empty() && tlsPolicy.Source != NPeerIdentity::ESource::SanUri) {
                std::cerr << "--membership-admin-cert-name needs the san identity and a cluster id\n"; return 1;
            }
            for (const auto& name : membershipAdminCertNames)
                if (!NPeerIdentity::IsValidClusterId(name)) {
                    std::cerr << "--membership-admin-cert-name takes letters, digits, '.', '_' and '-'\n"; return 1;
                }
        }
    }
    if (tls) tlsOptions.ReportCertificateExpiry();
#ifdef MINIRAFT_KV_POLLER
    // Another coroio poller for comparisons, e.g. -DMINIRAFT_KV_POLLER=TUring.
    using TPoller = NNet::MINIRAFT_KV_POLLER;
#else
    using TPoller = NNet::TDefaultPoller;
#endif
    std::shared_ptr<ITimeSource> timeSource = std::make_shared<TTimeSource>();
    NNet::TLoop<TPoller> loop;

    if (server) {
        // One body for plain TCP and for mutual TLS: TSock is the socket type
        // of every peer and of the listener.
        auto serve = [&]<typename TSock>(
                std::function<TSock(const NNet::TAddress&)> makeSocket,
                std::function<TSock(TPoller::TSocket&&)> makeListener,
                std::function<std::optional<uint32_t>(const TSock&)> resolver,
                std::function<void()> reloadTls,
                std::function<TSock(TPoller::TSocket&&)> makeClientListener) -> int {
            const auto makeEndpoint = [&](const THost& host) {
                return std::make_shared<TNode<TSock>>(
                    [&](const NNet::TAddress& addr) { return makeSocket(addr); },
                    std::to_string(host.Id), NNet::TAddress{host.Address, host.Port}, timeSource);
            };
            std::unordered_set<uint32_t> hostIds;
            for (auto& host : hosts) {
                if (!hostIds.insert(host.Id).second) { std::cerr << "Duplicate node ID\n"; return 1; }
                if (!host) {
                    std::cerr << "Empty host\n"; return 1;
                }
                if (host.Id == id) {
                    myHost = host;
                } else {
                    nodes[host.Id] = makeEndpoint(host);
                }
            }

            if (!myHost) {
                std::cerr << "Host not found\n"; return 1;
            }
            TTlsOptions::WarnIfUnauthenticated(myHost.Address, tls);

            std::shared_ptr<IRsm> rsm = idempotent
                ? std::static_pointer_cast<IRsm>(std::make_shared<TIdempotentKvRsm>())
                : std::static_pointer_cast<IRsm>(std::make_shared<TStreamingKv>());
            // Large images with background compaction: a capture keeps a frozen
            // image in memory, charged to the snapshot heap budget, rather than
            // writing it to staging on the Raft worker; durable storage writes
            // its payload file in the background and then reads from that file.
            const bool asyncCompactionOn = durable && asyncStorage.value_or(true) && asyncCompaction.value_or(true);
            if (logLimits.MaxLargeSnapshotImageBytes && asyncCompactionOn && !idempotent) {
                std::static_pointer_cast<TStreamingKv>(rsm)->EnableRetainedSnapshotSources();
                // Room for one image at the full limit, on top of the default
                // process limits; a capture the budget cannot hold falls back to
                // staging (--snapshot-heap-bytes lowers it).
                const auto heapBytes = snapshotHeapBytes.value_or(logLimits.MaxLargeSnapshotImageBytes);
                if (!logLimits.ProcessMemoryBudget) {
                    TProcessMemoryBudgetLimits limits;
                    limits.MaxSnapshotHeapBytes = std::max(heapBytes, limits.MaxSnapshotHeapBytes);
                    limits.MaxBytes += limits.MaxSnapshotHeapBytes;
                    logLimits.ProcessMemoryBudget = std::make_shared<TProcessMemoryBudget>(limits);
                }
                logLimits.SnapshotInstallBudget = std::make_shared<TSnapshotInstallBudget>(
                    heapBytes, logLimits.ProcessMemoryBudget);
            } else if (snapshotHeapBytes) {
                std::cerr << "--snapshot-heap-bytes requires --large-snapshot-image-bytes with asynchronous "
                    "compaction, and not --idempotent\n";
                return 1;
            }
            std::shared_ptr<IState> state = std::make_shared<TState>();
            if (initialize && !persist) {
                std::cerr << "--initialize requires --persist or --durable\n"; return 1;
            }
            if (persist && !CheckStorageIntent(storageBase, myHost.Id, initialize)) return 1;
            if (persist) {
                // A new store carries its voter binding from its first write
                // (the voters Raft derives: this node and its peers, less
                // learners), so a node stopped before Raft's own binding was
                // durable can still restart (kv soak seed 11000158).
                std::vector<uint32_t> initialVoters;
                if (initialize) {
                    const auto learner = [&](uint32_t id) {
                        return std::find(learners.begin(), learners.end(), id) != learners.end();
                    };
                    if (!learner(myHost.Id)) initialVoters.push_back(myHost.Id);
                    for (const auto& [id, _] : nodes)
                        if (!learner(id)) initialVoters.push_back(id);
                    std::sort(initialVoters.begin(), initialVoters.end());
                }
                // With a staging directory, captured snapshot payloads are
                // linked into the state directory rather than copied and hashed.
                // Recovery refuses damaged storage (checksums, digests and
                // bounds). Say so and exit, rather than abort through an
                // uncaught exception: the node must not serve, and an operator
                // replaces it (docs/durable-state.md, "Lost storage").
                try {
                    if (durable) state = std::make_shared<TDurableState>(storageBase, myHost.Id,
                        TDurableState::TOptions{.AsyncPublication = asyncStorage.value_or(true),
                            .AdoptSnapshotPayload = !logLimits.SnapshotStagingDirectory.empty(),
                            .AsyncCompaction = asyncCompactionOn,
                            .Open = initialize ? TDurableState::EOpen::CreateNew : TDurableState::EOpen::OpenExisting,
                            .InitialVoters = initialVoters});
                    else state = std::make_shared<TDiskState>(storageBase, myHost.Id);
                } catch (const std::exception& error) {
                    std::cerr << "Cannot open Raft storage: " << error.what() << "\n";
                    return 1;
                }
            }
            // A server that was down while a voter was removed may restart with a
            // peer config that no longer lists it while its own log still has the
            // removal pending. Give such voters an unreachable placeholder so the
            // server starts and learns the newer configuration by replication.
            std::shared_ptr<TRaft> raft;
            // Raft validates the recovered state against the configuration;
            // a mismatch stops the node with the reason, not an abort.
            try {
                for (;;) {
                    try {
                        raft = std::make_shared<TRaft>(state, myHost.Id, nodes, learners, logLimits);
                        break;
                    } catch (const TMissingReplicationTargets& missing) {
                        bool added = false;
                        for (const auto voter : missing.Ids) {
                            if (nodes.contains(voter)) continue;
                            nodes[voter] = std::make_shared<TUnreachableNode>();
                            added = true;
                            std::cerr << "Peer config has no endpoint for voter " << voter
                                      << " of the local configuration; it stays unreachable\n";
                        }
                        if (!added) throw;
                    }
                }
            } catch (const std::exception& error) {
                std::cerr << "Cannot start Raft from the recovered state: " << error.what() << "\n";
                return 1;
            }
            std::shared_ptr<TSnapshotStore> snapshots;
            uint64_t savedSnapshot = state->SnapshotIndex;
            if (snapshotInterval) {
                snapshots = std::make_shared<TSnapshotStore>(storageBase, myHost.Id);
                // A damaged checkpoint export stops the node like damaged Raft
                // storage: detected corruption points at the disk, and the
                // operator decides (test/smoke_kv_checkpoints.py).
                std::optional<TSnapshot> exported;
                try {
                    exported = snapshots->Load();
                } catch (const std::exception& error) {
                    std::cerr << "Cannot open checkpoint export: " << error.what() << "\n";
                    return 1;
                }
                if (auto snapshot = std::move(exported)) {
                    // With background compaction a checkpoint is exported before
                    // durable storage switches to it, so after a crash it can be
                    // ahead of the commit index durable storage recovered. It is
                    // only a shortcut: skip it and rebuild from durable state.
                    const auto commitIndex = raft->GetVolatileState()->CommitIndex;
                    if (snapshot->Index > state->SnapshotIndex && snapshot->Index > commitIndex) {
                        std::cerr << "Checkpoint " << snapshot->Index << " is ahead of the recovered commit index "
                                  << commitIndex << "; recovering from durable state instead\n";
                    } else if (snapshot->Index > state->SnapshotIndex) {
                        RestoreSnapshot(*snapshot, *raft, *rsm);
                        savedSnapshot = snapshot->Index;
                    }
                }
            }
            TPoller::TSocket socket(NNet::TAddress{myHost.Address, myHost.Port}, loop.Poller());
    #ifdef __linux__
            // Always, so that SIGHUP from a supervisor (systemd's ExecReload,
            // a wrapper forwarding its own reload) never ends a server that
            // has nothing to reload: its default action would.
            {
                struct sigaction action{};
                action.sa_handler = RequestPeerConfigReload;
                sigemptyset(&action.sa_mask);
                if (sigaction(SIGHUP, &action, nullptr) != 0) {
                    std::cerr << "Cannot install peer config reload handler\n";
                    return 1;
                }
            }
    #endif
            socket.Bind();
            socket.Listen();
            std::optional<TPoller::TSocket> clientSocket;
            if (makeClientListener) {
                const THost clientHost{clientListen + ":1"};
                clientSocket.emplace(NNet::TAddress{clientHost.Address, clientHost.Port}, loop.Poller());
                clientSocket->Bind();
                clientSocket->Listen();
            }
            // A new leader gives every lease an election timeout on top of its
            // time to live, as etcd does. Set before the server starts its
            // Raft worker, which calls TKv::OnLeadershipStarted (a data race
            // under ThreadSanitizer when it was set afterwards).
            if (auto kv = std::dynamic_pointer_cast<TKv>(rsm))
                kv->SetLeaseClock(std::make_shared<TTimeSource>(), logLimits.ElectionTimeout);
            // Raft's process memory budget: kv's own in large-image mode.
            TRaftServer server(loop.Poller(), makeListener(std::move(socket)), raft, rsm, nodes, timeSource,
                admissionLimits, {}, {}, resolver, {}, {}, raft->ProcessMemoryBudget(),
                tls ? EPeerAuthMode::Required : EPeerAuthMode::Disabled);
            if (clientSocket) server.SetClientListener(makeClientListener(std::move(*clientSocket)));
            if (peersOnly) server.SetPeersOnlyOnMainListener();
            server.SetPeerSilenceTimeout(peerSilence);
            if (membershipAdmin) {
                // Addresses in membership targets are "ip:port".
                server.SetMembershipEndpointFactory([&](uint32_t id, const std::string& address) {
                    return makeEndpoint(THost(address + ":" + std::to_string(id)));
                });
                server.SetMembershipTargetFile(storageBase + ".membership-target." + std::to_string(myHost.Id));
                if (!membershipAdminFrom.empty() || !membershipAdminCertNames.empty()) {
                    server.SetMembershipAdminAuthorizer(MakeMembershipAdminAuthorizer<TSock>(
                        membershipAdminFrom, membershipAdminCertNames, tlsPolicy.ClusterId));
                }
            }
            server.Serve();
            if (!gatewayListen.empty()) {
                // The etcd v3 JSON gateway (docs/kv-gateway.md), plain HTTP.
                const THost gatewayHost{gatewayListen + ":1"};
                TPoller::TSocket gatewaySocket(NNet::TAddress{gatewayHost.Address, gatewayHost.Port}, loop.Poller());
                gatewaySocket.Bind();
                gatewaySocket.Listen();
                NKvGateway::TOptions gatewayOptions{.MemberId = myHost.Id, .Rsm = rsm};
                for (const auto& host : hosts) {
                    const bool v6 = host.Address.find(':') != std::string::npos;
                    gatewayOptions.PeerUrls[host.Id] = "http://" + (v6 ? "[" + host.Address + "]" : host.Address) +
                                                       ":" + std::to_string(host.Port);
                }
                gatewayOptions.ClientUrls = gatewayMembers;
                gatewayOptions.ClientUrls.try_emplace(myHost.Id,
                    (gatewayTlsContext ? "https://" : "http://") + gatewayListen);
                // Member changes through the gateway pass the same check as kv
                // --admin: a client address in --membership-admin-from, or over
                // gateway TLS a certificate named by --membership-admin-cert-name.
                const bool gatewayAdmin = membershipAdmin &&
                    (!membershipAdminFrom.empty() || !membershipAdminCertNames.empty());
                if (gatewayTlsContext) {
                    using TGatewayTls = NNet::TSslSocket<TPoller::TSocket>;
                    std::function<bool(const TGatewayTls&)> admin = [](const TGatewayTls&) { return false; };
                    if (gatewayAdmin)
                        admin = MakeMembershipAdminAuthorizer<TGatewayTls>(membershipAdminFrom,
                            membershipAdminCertNames, tlsPolicy.ClusterId);
                    NKvGateway::ServeTls(TGatewayTls(std::move(gatewaySocket), *gatewayTlsContext),
                        server, loop.Poller(), std::move(gatewayOptions), [] { return StopRequested != 0; },
                        std::move(admin));
                } else {
                    std::function<bool(const TPoller::TSocket&)> admin;
                    if (gatewayAdmin)
                        admin = MakeMembershipAdminAuthorizer<TPoller::TSocket>(membershipAdminFrom,
                            membershipAdminCertNames, tlsPolicy.ClusterId);
                    NKvGateway::Serve(std::move(gatewaySocket), server, loop.Poller(), std::move(gatewayOptions),
                        [] { return StopRequested != 0; }, std::move(admin));
                }
            }
            if (snapshots) CheckpointLoop(loop.Poller(), server, rsm, snapshots, snapshotInterval, savedSnapshot,
                logLimits.TrustLocalSnapshotImages, std::dynamic_pointer_cast<TDurableState>(state));
            if (auto kv = std::dynamic_pointer_cast<TKv>(rsm)) LeaseExpiryLoop(loop.Poller(), server, kv);
    #ifdef __linux__
            if (!membershipFile.empty()) {
                struct sigaction action{};
                action.sa_handler = RequestMembershipReload;
                sigemptyset(&action.sa_mask);
                if (sigaction(SIGUSR1, &action, nullptr) != 0) {
                    std::cerr << "Cannot install membership reload handler\n";
                    return 1;
                }
                MembershipLoop(loop.Poller(), server, membershipFile);
            }
    #endif
            // Before this point SIGTERM keeps its default action: the durable
            // store survives a kill, so there is nothing to finish yet.
            for (const int signal : {SIGTERM, SIGINT}) {
                struct sigaction action{};
                action.sa_handler = RequestStop;
                sigemptyset(&action.sa_mask);
                if (sigaction(signal, &action, nullptr) != 0) {
                    std::cerr << "Cannot install the stop handler\n";
                    return 1;
                }
            }
            // Readiness for a supervisor: the listeners accept connections.
            std::cout << "ready node " << myHost.Id << " listening on " << myHost.Address << ":"
                      << myHost.Port << std::endl;
    #ifdef __linux__
            {
                auto nextExpiryReport = std::chrono::steady_clock::now() +
                    std::chrono::seconds(tlsOptions.ExpiryReportSeconds);
                while (!StopRequested) {
                    loop.Step();
                    if (std::chrono::steady_clock::now() >= nextExpiryReport) {
                        nextExpiryReport = std::chrono::steady_clock::now() +
                            std::chrono::seconds(tlsOptions.ExpiryReportSeconds);
                        if (tls) tlsOptions.ReportCertificateExpiry();
                        if (gatewayTlsContext) reportGatewayExpiry();
                    }
                    if (!PeerConfigReloadRequested) continue;
                    PeerConfigReloadRequested = 0;
                    if (peerConfig.empty() && !reloadTls && !gatewayTlsContext)
                        std::cerr << "SIGHUP: nothing to reload\n";
                    if (!peerConfig.empty()) {
                        try {
                            ReloadPeerConfig(peerConfig, myHost.Id, hosts, learners, server, makeEndpoint);
                        } catch (const std::exception& error) {
                            std::cerr << "Peer config reload failed: " << error.what() << "\n";
                        }
                    }
                    if (reloadTls) {
                        try {
                            reloadTls();
                            std::cerr << "TLS certificates reloaded\n";
                            tlsOptions.ReportCertificateExpiry();
                        } catch (const std::exception& error) {
                            std::cerr << "TLS reload failed, keeping the current certificates: "
                                << error.what() << "\n";
                        }
                    }
                    if (gatewayTlsContext) {
                        try {
                            auto fresh = makeGatewayTlsContext();
                            std::swap(gatewayTlsContext->Ctx, fresh.Ctx);
                            std::cerr << "Gateway TLS certificates reloaded\n";
                            reportGatewayExpiry();
                        } catch (const std::exception& error) {
                            std::cerr << "Gateway TLS reload failed, keeping the current certificates: "
                                << error.what() << "\n";
                        }
                    }
                }
            }
    #endif
            while (!StopRequested) loop.Step();
            std::cerr << "Received " << (StopRequested == SIGINT ? "SIGINT" : "SIGTERM") << ", stopping\n";
            // Let a checkpoint in progress finish first; it needs the server.
            // Exporting a large image can take longer than the server's own
            // stop (16 s for 357 MiB on a CI runner), so it has its own
            // deadline, inside systemd's default stop timeout of 90 s.
            const auto checkpointDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
            while (RunningBackgroundLoops && std::chrono::steady_clock::now() < checkpointDeadline) loop.Step();
            const auto deadline = std::chrono::steady_clock::now() +
                (RunningBackgroundLoops ? std::chrono::seconds(0) : std::chrono::seconds(10));
            bool stopped = false;
            if (!RunningBackgroundLoops) StopServerAndMark(server, stopped);
            while (!stopped && std::chrono::steady_clock::now() < deadline) loop.Step();
            // Gateway connections waiting on the server give up once it stops.
            while (NKvGateway::ActiveTasks && std::chrono::steady_clock::now() < deadline) loop.Step();
            if (!stopped) {
                std::cerr << (RunningBackgroundLoops
                    ? "A checkpoint did not finish within 60 s; exiting without a clean stop\n"
                    : "The server did not stop within 10 s; exiting without a clean stop\n");
                std::cerr.flush();
                _exit(1);
            }
            // The Raft worker has stopped, so nothing else touches storage now.
            try {
                state->Flush();
            } catch (const std::exception& error) {
                std::cerr << "Cannot flush storage while stopping: " << error.what() << "\n";
                return 1;
            }
            std::cerr << "Stopped\n";
            return 0;
        };
        if (!tls) {
            return serve.template operator()<TPoller::TSocket>(
                [&](const NNet::TAddress& addr) { return TPoller::TSocket(addr, loop.Poller()); },
                [](TPoller::TSocket&& listener) { return std::move(listener); }, {}, {}, {});
        }
        using TTlsSocket = NNet::TRetirableSslSocket<TPoller::TSocket>;
        std::shared_ptr<NNet::TSslContext> clientContext, serverContext, clientListenContext;
        try {
            const auto log = [](const char* message) { std::cerr << message << "\n"; };
            clientContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsClient(
                tlsCa.c_str(), tlsCert.c_str(), tlsKey.c_str(), log));
            serverContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsServer(
                tlsCert.c_str(), tlsKey.c_str(), tlsCa.c_str(), log));
            tlsOptions.ApplyCrl(clientContext->Ctx);
            tlsOptions.ApplyCrl(serverContext->Ctx);
            if (!clientListen.empty()) {
                // Same certificate and key, a different CA for the clients.
                clientListenContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsServer(
                    (clientTlsCert.empty() ? tlsCert : clientTlsCert).c_str(),
                    (clientTlsKey.empty() ? tlsKey : clientTlsKey).c_str(), clientTlsCa.c_str(), log));
                tlsOptions.ApplyCrl(clientListenContext->Ctx);
            }
        } catch (const std::exception& error) {
            std::cerr << "Cannot set up TLS: " << error.what() << "\n"; return 1;
        }
        return serve.template operator()<TTlsSocket>(
            [&](const NNet::TAddress& addr) {
                return TTlsSocket(TPoller::TSocket(addr, loop.Poller()), *clientContext);
            },
            [&](TPoller::TSocket&& listener) { return TTlsSocket(std::move(listener), *serverContext); },
            NPeerIdentity::MakeResolver<TTlsSocket>(tlsPolicy),
            // SIGHUP: load the certificate, key and CA files again. New
            // connections use them; established ones keep the SSL contexts
            // they started with. Both contexts are built before either is
            // replaced, so a bad file changes nothing. Sockets read the context
            // when they create a connection, on this thread.
            [&] {
                const auto log = [](const char* message) { std::cerr << message << "\n"; };
                auto freshClient = NNet::TSslContext::MutualTlsClient(
                    tlsCa.c_str(), tlsCert.c_str(), tlsKey.c_str(), log);
                auto freshServer = NNet::TSslContext::MutualTlsServer(
                    tlsCert.c_str(), tlsKey.c_str(), tlsCa.c_str(), log);
                tlsOptions.ApplyCrl(freshClient.Ctx);
                tlsOptions.ApplyCrl(freshServer.Ctx);
                std::optional<NNet::TSslContext> freshClientListen;
                if (clientListenContext) {
                    freshClientListen.emplace(NNet::TSslContext::MutualTlsServer(
                        (clientTlsCert.empty() ? tlsCert : clientTlsCert).c_str(),
                        (clientTlsKey.empty() ? tlsKey : clientTlsKey).c_str(), clientTlsCa.c_str(), log));
                    tlsOptions.ApplyCrl(freshClientListen->Ctx);
                }
                std::swap(clientContext->Ctx, freshClient.Ctx);
                std::swap(serverContext->Ctx, freshServer.Ctx);
                if (freshClientListen) std::swap(clientListenContext->Ctx, freshClientListen->Ctx);
            },
            clientListenContext
                ? std::function<TTlsSocket(TPoller::TSocket&&)>([&](TPoller::TSocket&& listener) {
                      return TTlsSocket(std::move(listener), *clientListenContext);
                  })
                : std::function<TTlsSocket(TPoller::TSocket&&)>());
    } else {
        NNet::TAddress addr{hosts[0].Address, hosts[0].Port};
        if (tls) {
            using TTlsSocket = NNet::TRetirableSslSocket<TPoller::TSocket>;
            std::shared_ptr<NNet::TSslContext> context;
            try {
                context = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsClient(
                    tlsCa.c_str(), tlsCert.c_str(), tlsKey.c_str(),
                    [](const char* message) { std::cerr << message << "\n"; }));
                tlsOptions.ApplyCrl(context->Ctx);
            } catch (const std::exception& error) {
                std::cerr << "Cannot set up TLS: " << error.what() << "\n"; return 1;
            }
            auto makeSocket = [addr, context, &loop]() {
                return std::make_unique<TTlsSocket>(TPoller::TSocket(addr, loop.Poller()), *context);
            };
            auto h = Client<TPoller, TTlsSocket>(loop.Poller(), makeSocket(), addr, flags, nullptr, makeSocket,
                [&](TTlsSocket& connected) {
                    tlsOptions.VerifyServerNode(connected.GetPeerCertificate().get(), tlsPolicy);
                });
            while (!h.done()) loop.Step();
            try { h.await_resume(); }
            catch (const std::exception& error) { std::cerr << "TLS client: " << error.what() << "\n"; return 1; }
            return 0;
        }
        auto makePlainSocket = [addr, &loop]() { return std::make_unique<TPoller::TSocket>(addr, loop.Poller()); };
        auto socket = makePlainSocket();

        std::shared_ptr<TIdempotentClientSession> idempotentClient;
        if (idempotent) {
            auto store = std::make_shared<TDurableIdempotentClientStateStore>(clientStatePath);
            idempotentClient = std::make_shared<TIdempotentClientSession>(store);
            if (!idempotentClient->State().Initialized) {
                const auto [high, low] = NewClientSessionId();
                idempotentClient->StartSession(1, high, low);
            }
        }
        auto h = Client<TPoller, TPoller::TSocket>(loop.Poller(), std::move(socket), std::move(addr), flags,
            std::move(idempotentClient), makePlainSocket);
        while (!h.done()) {
            loop.Step();
        }
    }

    return 0;
}
