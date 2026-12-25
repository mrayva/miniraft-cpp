// A Maelstrom node (https://github.com/jepsen-io/maelstrom) for the lin-kv
// workload: TRaft and TRequestProcessor over Maelstrom's JSON-on-stdio network.
// Raft messages travel base64-encoded in {"type":"raft","data":...} bodies, in
// the same frame format as the TCP transport. Client operations go through the
// request processor, so forwarding, admission and the chosen read path are the
// ones under test. Run it with tools/maelstrom/run.sh.
//
//   maelstrom [--reads consistent|leader|log] [--election-timeout-ms N]
//
// consistent (default) confirms leadership with a quorum before reading,
// leader reads on the leader without that check, and log puts reads in the log.
#include <miniraft/raft.h>
#include <miniraft/messages.h>
#include <miniraft/timesource.h>

#include <poll.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>
#include "kv.h"
#include "kv_ops.h"

namespace {

// ---- Minimal JSON: what Maelstrom sends (objects, arrays, strings, integers).
struct TJson;
using TJsonObject = std::map<std::string, TJson>;
using TJsonArray = std::vector<TJson>;
struct TJson {
    std::variant<std::nullptr_t, bool, int64_t, double, std::string, TJsonArray, TJsonObject> Value;

    bool IsNumber() const { return std::holds_alternative<int64_t>(Value); }
    int64_t Int() const {
        if (!IsNumber()) throw std::invalid_argument("expected an integer");
        return std::get<int64_t>(Value);
    }
    const std::string& Str() const { return std::get<std::string>(Value); }
    const TJsonArray& Arr() const { return std::get<TJsonArray>(Value); }
    const TJsonObject& Obj() const { return std::get<TJsonObject>(Value); }
    const TJson* Find(const std::string& key) const {
        const auto& object = Obj();
        const auto it = object.find(key);
        return it == object.end() ? nullptr : &it->second;
    }
    const TJson& At(const std::string& key) const {
        if (const auto* value = Find(key)) return *value;
        throw std::invalid_argument("missing field " + key);
    }
};

class TJsonParser {
public:
    explicit TJsonParser(std::string_view text) : Text(text) { }
    TJson Parse() {
        auto value = ParseValue();
        Skip();
        if (Pos != Text.size()) throw std::invalid_argument("trailing JSON");
        return value;
    }

private:
    void Skip() { while (Pos < Text.size() && isspace(static_cast<unsigned char>(Text[Pos]))) ++Pos; }
    char Peek() { Skip(); if (Pos >= Text.size()) throw std::invalid_argument("short JSON"); return Text[Pos]; }
    void Expect(char c) { if (Peek() != c) throw std::invalid_argument("bad JSON"); ++Pos; }
    bool Literal(std::string_view word) {
        if (Text.substr(Pos, word.size()) != word) return false;
        Pos += word.size();
        return true;
    }
    TJson ParseValue() {
        const char c = Peek();
        if (c == '{') {
            ++Pos;
            TJsonObject object;
            if (Peek() == '}') { ++Pos; return {object}; }
            while (true) {
                auto key = ParseString();
                Expect(':');
                object.emplace(std::move(key), ParseValue());
                if (Peek() == ',') { ++Pos; continue; }
                Expect('}');
                return {std::move(object)};
            }
        }
        if (c == '[') {
            ++Pos;
            TJsonArray array;
            if (Peek() == ']') { ++Pos; return {array}; }
            while (true) {
                array.push_back(ParseValue());
                if (Peek() == ',') { ++Pos; continue; }
                Expect(']');
                return {std::move(array)};
            }
        }
        if (c == '"') return {ParseString()};
        if (Literal("true")) return {true};
        if (Literal("false")) return {false};
        if (Literal("null")) return {nullptr};
        const auto start = Pos;
        if (Text[Pos] == '-') ++Pos;
        bool real = false;
        while (Pos < Text.size() && (isdigit(static_cast<unsigned char>(Text[Pos])) ||
                Text[Pos] == '.' || Text[Pos] == 'e' || Text[Pos] == 'E' || Text[Pos] == '+' || Text[Pos] == '-')) {
            real |= !isdigit(static_cast<unsigned char>(Text[Pos]));
            ++Pos;
        }
        const std::string number(Text.substr(start, Pos - start));
        if (number.empty() || number == "-") throw std::invalid_argument("bad JSON value");
        if (real) return {std::stod(number)};
        return {static_cast<int64_t>(std::stoll(number))};
    }
    std::string ParseString() {
        Expect('"');
        std::string out;
        while (Pos < Text.size() && Text[Pos] != '"') {
            char c = Text[Pos++];
            if (c == '\\') {
                if (Pos >= Text.size()) break;
                const char e = Text[Pos++];
                switch (e) {
                case 'n': out += '\n'; break;
                case 't': out += '\t'; break;
                case 'r': out += '\r'; break;
                case 'b': out += '\b'; break;
                case 'f': out += '\f'; break;
                case 'u': {
                    const auto code = std::stoul(std::string(Text.substr(Pos, 4)), nullptr, 16);
                    Pos += 4;
                    out += code < 0x80 ? char(code) : '?';
                    break;
                }
                default: out += e;
                }
            } else {
                out += c;
            }
        }
        Expect('"');
        return out;
    }
    std::string_view Text;
    size_t Pos = 0;
};

std::string Quote(std::string_view text) {
    std::string out = "\"";
    for (const char c : text) {
        if (c == '"' || c == '\\') { out += '\\'; out += c; }
        else if (c == '\n') out += "\\n";
        else if (static_cast<unsigned char>(c) < 0x20) out += ' ';
        else out += c;
    }
    return out + "\"";
}

// ---- base64 for Raft frames.
constexpr char Alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

std::string Base64(std::string_view data) {
    std::string out;
    uint32_t buffer = 0;
    int bits = 0;
    for (const unsigned char c : data) {
        buffer = (buffer << 8) | c;
        bits += 8;
        while (bits >= 6) { bits -= 6; out += Alphabet[(buffer >> bits) & 63]; }
    }
    if (bits) out += Alphabet[(buffer << (6 - bits)) & 63];
    while (out.size() % 4) out += '=';
    return out;
}

std::string Unbase64(std::string_view text) {
    std::string out;
    uint32_t buffer = 0;
    int bits = 0;
    for (const char c : text) {
        if (c == '=') break;
        const auto* found = strchr(Alphabet, c);
        if (!found || !c) throw std::invalid_argument("bad base64");
        buffer = (buffer << 6) | uint32_t(found - Alphabet);
        bits += 6;
        if (bits >= 8) { bits -= 8; out += char((buffer >> bits) & 0xff); }
    }
    return out;
}

// ---- Raft frames, as TMessageWriter and TMessageReader lay them out.
void AppendFrame(std::string& out, const TMessageHolder<TMessage>& message) {
    out.append(reinterpret_cast<const char*>(message.Mes), message->Len);
    for (uint32_t i = 0; i < message.PayloadSize; ++i) AppendFrame(out, message.Payload[i]);
}

TMessageHolder<TMessage> ReadFrame(std::string_view& in, bool logOnly) {
    TMessage header;
    if (in.size() < sizeof(header)) throw TMessageError("short frame");
    memcpy(&header, in.data(), sizeof(header));
    const TMessageLimits limits;
    ValidateMessageHeader(header.Type, header.Len, limits);
    if (logOnly && header.Type != uint32_t(EMessageType::LOG_ENTRY))
        throw TMessageError("AppendEntries children must be log entries");
    if (in.size() < header.Len) throw TMessageError("short frame");
    auto message = NewHoldedMessage<TMessage>(header.Type, header.Len);
    memcpy(message.Mes, in.data(), header.Len);
    in.remove_prefix(header.Len);
    if (header.Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
        const auto count = message.Cast<TAppendEntriesRequest>()->Nentries;
        if (count > limits.MaxEntries) throw TMessageError("too many entries");
        message.InitPayload(count);
        for (uint32_t i = 0; i < count; ++i) message.Payload[i] = ReadFrame(in, true);
    }
    return message;
}

// ---- Output.
struct TOutput {
    std::string Self;
    uint64_t NextMsgId = 1;
    void Send(const std::string& dest, const std::string& body) {
        std::cout << "{\"src\":" << Quote(Self) << ",\"dest\":" << Quote(dest)
                  << ",\"body\":" << body << "}\n" << std::flush;
    }
};

// A peer: Raft and forwarded client messages to another Maelstrom node.
struct TPeer final : INode {
    TPeer(std::shared_ptr<TOutput> output, std::string dest)
        : Output(std::move(output)), Dest(std::move(dest)) { }
    void Send(TMessageHolder<TMessage> message) override {
        ValidateMessageTree(message);
        std::string frame;
        AppendFrame(frame, message);
        Output->Send(Dest, "{\"type\":\"raft\",\"data\":" + Quote(Base64(frame)) + "}");
    }
    void Drain() override { }
    std::shared_ptr<TOutput> Output;
    std::string Dest;
};

// ---- lin-kv over the kv example's state machine: keys and values are the
// decimal integers; writes and compare-and-swap are extended kv transactions
// (examples/kv_ops.h), reads are extended ranges (transactions with --reads log).
enum class EOp : uint8_t { Read = 1, Write = 2, Cas = 3 };

// Client replies: TRequestProcessor answers here, keyed by cookie.
struct TClients final : INode {
    // Txn: the reply is a transaction result; otherwise a range result.
    struct TPending { std::string Client; int64_t MsgId; EOp Op; bool Txn; };
    explicit TClients(std::shared_ptr<TOutput> output) : Output(std::move(output)) { }

    void Send(TMessageHolder<TMessage> message) override {
        auto response = message.Cast<TCommandResponse>();
        const auto it = Pending.find(response->Cookie);
        if (it == Pending.end()) return;
        const auto pending = it->second;
        Pending.erase(it);
        std::string body;
        const auto reply = [&](const std::string& fields) {
            body = "{" + fields + ",\"in_reply_to\":" + std::to_string(pending.MsgId) + "}";
        };
        const auto error = [&](int code, const std::string& text) {
            reply("\"type\":\"error\",\"code\":" + std::to_string(code) + ",\"text\":" + Quote(text));
        };
        if (response->ErrorCode != TCommandResponse::Success) {
            // A read never changed anything, so its failure is definite. A write
            // may still commit unless it was refused before reaching the log.
            const bool definite = pending.Op == EOp::Read ||
                response->ErrorCode == TCommandResponse::Overloaded ||
                response->ErrorCode == TCommandResponse::Unsupported;
            error(definite ? 11 : 0, "miniraft error " + std::to_string(response->ErrorCode));
        } else {
            try {
                const std::string_view data(response->Data, response->Len - sizeof(TCommandResponse));
                NKvOps::TRangeResult read;
                bool succeeded = true;
                if (pending.Txn) {
                    auto result = NKvOps::DecodeTxnResult(data);
                    succeeded = result.Succeeded;
                    if (!result.Results.empty())
                        if (auto* range = std::get_if<NKvOps::TRangeResult>(&result.Results[0])) read = *range;
                } else {
                    read = NKvOps::DecodeRangeResult(data);
                }
                if (pending.Op == EOp::Write) {
                    reply("\"type\":\"write_ok\"");
                } else if (pending.Op == EOp::Cas && succeeded) {
                    reply("\"type\":\"cas_ok\"");
                } else if (read.Kvs.empty()) {
                    error(20, "key does not exist");
                } else if (pending.Op == EOp::Cas) {
                    error(22, "expected a different value");
                } else {
                    reply("\"type\":\"read_ok\",\"value\":" + read.Kvs[0].Value);
                }
            } catch (const std::exception& failure) {
                error(pending.Op == EOp::Read ? 11 : 0, std::string("bad reply: ") + failure.what());
            }
        }
        Output->Send(pending.Client, body);
    }
    void Drain() override { }

    std::shared_ptr<TOutput> Output;
    std::unordered_map<uint32_t, TPending> Pending;
    uint32_t NextCookie = 1;
};

enum class EReads { Consistent, Leader, Log };

class TNodeRunner {
public:
    TNodeRunner(EReads reads, TRaft::TLogLimits limits) : Reads(reads), Limits(std::move(limits)) { }

    void Handle(const TJson& message) {
        const auto& src = message.At("src").Str();
        const auto& body = message.At("body");
        const auto& type = body.At("type").Str();
        if (type == "init") return Init(src, body);
        if (!Raft) return;
        if (type == "raft") return OnRaft(src, body.At("data").Str());
        if (type == "read" || type == "write" || type == "cas") return OnClient(src, type, body);
    }

    void Tick() {
        if (!Raft) return;
        const auto now = std::chrono::steady_clock::now();
        Raft->ProcessTimeout(now);
        Settle();
    }

private:
    void Init(const std::string& src, const TJson& body) {
        Output->Self = body.At("node_id").Str();
        std::vector<std::string> ids;
        for (const auto& id : body.At("node_ids").Arr()) ids.push_back(id.Str());
        uint32_t self = 0;
        TNodeDict peers;
        for (size_t i = 0; i < ids.size(); ++i) {
            const auto raftId = uint32_t(i + 1);
            if (ids[i] == Output->Self) { self = raftId; continue; }
            auto peer = std::make_shared<TPeer>(Output, ids[i]);
            peers[raftId] = peer;
            PeersByName[ids[i]] = peer;
        }
        if (!self) throw std::invalid_argument("node_id is not in node_ids");
        auto state = std::make_shared<TState>();
        std::vector<uint32_t> voters;
        for (size_t i = 0; i < ids.size(); ++i) voters.push_back(uint32_t(i + 1));
        state->BindVoters(voters);
        Raft = std::make_shared<TRaft>(state, self, peers, std::vector<uint32_t>{}, Limits);
        Rsm = std::make_shared<TKv>();
        TRequestProcessor::TAdmissionLimits limits;
        limits.RequestTimeout = std::chrono::seconds(5);
        Processor = std::make_unique<TRequestProcessor>(Raft, Rsm, peers, limits);
        Output->Send(src, "{\"type\":\"init_ok\",\"in_reply_to\":" +
            std::to_string(body.At("msg_id").Int()) + "}");
        std::cerr << "init " << Output->Self << " as raft node " << self << " of " << ids.size() << "\n";
    }

    void OnRaft(const std::string& src, const std::string& data) {
        const auto peer = PeersByName.find(src);
        if (peer == PeersByName.end()) return;
        const auto bytes = Unbase64(data);
        std::string_view in(bytes);
        auto message = ReadFrame(in, false);
        if (!in.empty()) throw TMessageError("trailing frame bytes");
        ValidateMessageTree(message);
        const auto now = std::chrono::steady_clock::now();
        std::shared_ptr<INode> node = peer->second;
        if (auto maybe = message.Maybe<TSessionForwardedCommandRequest>()) {
            Processor->OnSessionForwardedCommandRequest(std::move(maybe.Cast()), node);
        } else if (auto maybe = message.Maybe<TSessionForwardedCommandResponse>()) {
            Processor->OnSessionForwardedCommandResponse(std::move(maybe.Cast()), node);
        } else if (auto maybe = message.Maybe<TForwardedCommandRequest>()) {
            Processor->OnForwardedCommandRequest(std::move(maybe.Cast()), node);
        } else if (auto maybe = message.Maybe<TForwardedCommandResponse>()) {
            Processor->OnForwardedCommandResponse(std::move(maybe.Cast()), node);
        } else if (auto maybe = message.Maybe<TCommandRequest>()) {
            Processor->OnCommandRequest(std::move(maybe.Cast()), node);
        } else if (auto maybe = message.Maybe<TCommandResponse>()) {
            Processor->OnCommandResponse(std::move(maybe.Cast()), node);
        } else {
            Raft->Process(now, std::move(message), node);
        }
        Settle();
    }

    void OnClient(const std::string& src, const std::string& type, const TJson& body) {
        const auto msgId = body.At("msg_id").Int();
        const auto key = std::to_string(body.At("key").Int());
        EOp op = EOp::Read;
        NKvOps::TTxn txn;
        TMessageHolder<TCommandRequest> request;
        if (type == "read") {
            if (Reads == EReads::Log) {
                txn.Success.push_back(NKvOps::TRangeOp{.Key = key});
            } else {
                request = NKvOps::MakeRangeRequest({.Key = key},
                    Reads == EReads::Consistent ? uint32_t(TCommandRequest::EConsistent) : 0u);
            }
        } else if (type == "write") {
            op = EOp::Write;
            txn.Success.push_back(NKvOps::TPutOp{.Key = key, .Value = std::to_string(body.At("value").Int())});
        } else {
            op = EOp::Cas;
            txn.Compares.push_back({.Target = NKvOps::ECompareTarget::Value, .Key = key,
                                    .Value = std::to_string(body.At("from").Int())});
            txn.Success.push_back(NKvOps::TPutOp{.Key = key, .Value = std::to_string(body.At("to").Int())});
            txn.Failure.push_back(NKvOps::TRangeOp{.Key = key});
        }
        const bool isTxn = !request;
        if (isTxn) request = NKvOps::MakeTxnRequest(txn);
        const auto cookie = Clients->NextCookie++;
        if (!Clients->NextCookie) Clients->NextCookie = 1;
        request->Cookie = cookie;
        Clients->Pending[cookie] = {src, msgId, op, isTxn};
        Processor->OnCommandRequest(request, Clients);
        Settle();
    }

    void Settle() {
        Processor->CheckStateChange();
        try {
            Processor->ProcessCommitted();
        } catch (const TApplicationWriteError& error) {
            std::cerr << error.what() << "\n";
        }
        Processor->ProcessWaiting();
    }

    const EReads Reads;
    const TRaft::TLogLimits Limits;
    std::shared_ptr<TOutput> Output = std::make_shared<TOutput>();
    std::shared_ptr<TClients> Clients = std::make_shared<TClients>(Output);
    std::unordered_map<std::string, std::shared_ptr<TPeer>> PeersByName;
    std::shared_ptr<TRaft> Raft;
    std::shared_ptr<TKv> Rsm;
    std::unique_ptr<TRequestProcessor> Processor;
};

} // namespace

int main(int argc, char** argv) {
    EReads reads = EReads::Consistent;
    int electionMs = 300;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "--reads" && i + 1 < argc) {
            const std::string_view mode(argv[++i]);
            if (mode == "consistent") reads = EReads::Consistent;
            else if (mode == "leader") reads = EReads::Leader;
            else if (mode == "log") reads = EReads::Log;
            else { std::cerr << "--reads takes consistent, leader or log\n"; return 1; }
        } else if (arg == "--election-timeout-ms" && i + 1 < argc) {
            electionMs = std::atoi(argv[++i]);
            if (electionMs <= 0) { std::cerr << "--election-timeout-ms takes a positive number\n"; return 1; }
        } else {
            std::cerr << "usage: " << argv[0]
                      << " [--reads consistent|leader|log] [--election-timeout-ms N]\n";
            return 1;
        }
    }
    // Scale the related timings as examples/kv.cpp does, keeping the default ratios.
    TRaft::TLogLimits limits;
    const std::chrono::milliseconds election(electionMs);
    limits.ElectionTimeout = election;
    limits.HeartbeatInterval = election / 2;
    limits.RpcTimeout = election * 2;
    limits.LeadershipExpiration = election * 2;
    limits.ValidateTiming();
    std::ios::sync_with_stdio(false);
    TNodeRunner node(reads, limits);
    std::string buffer;
    char chunk[65536];
    while (true) {
        pollfd input{.fd = STDIN_FILENO, .events = POLLIN, .revents = 0};
        const int ready = ::poll(&input, 1, 5);
        if (ready < 0 && errno != EINTR) return 1;
        if (ready > 0) {
            const auto got = ::read(STDIN_FILENO, chunk, sizeof(chunk));
            if (got == 0) return 0;
            if (got > 0) buffer.append(chunk, size_t(got));
        }
        size_t newline;
        while ((newline = buffer.find('\n')) != std::string::npos) {
            const auto line = buffer.substr(0, newline);
            buffer.erase(0, newline + 1);
            if (line.empty()) continue;
            try {
                node.Handle(TJsonParser(line).Parse());
            } catch (const std::exception& error) {
                std::cerr << "dropped message: " << error.what() << "\n";
            }
        }
        try {
            node.Tick();
        } catch (const std::exception& error) {
            std::cerr << "tick: " << error.what() << "\n";
        }
    }
}
