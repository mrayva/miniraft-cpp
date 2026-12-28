#include "kv_gateway.h"

#include <openssl/sha.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <set>

namespace NKvGateway {

using NJson::TJson;
using NJson::TJsonObject;
using namespace NKvOps;

namespace {

// Keep-alives in one request body.
constexpr size_t MaxStreamItems = 1024;

// ---- Reading etcd's gateway JSON: snake_case or camelCase names, 64-bit
// numbers as numbers or strings, enums as names or numbers, bytes in base64.

class TBadRequest : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

std::string Camel(std::string_view snake) {
    std::string out;
    bool upper = false;
    for (const char c : snake) {
        if (c == '_') { upper = true; continue; }
        out += upper ? char(toupper(static_cast<unsigned char>(c))) : c;
        upper = false;
    }
    return out;
}

const TJson* Field(const TJson& object, std::string_view name) {
    if (!object.IsObject()) throw TBadRequest("expected a JSON object");
    if (const auto* value = object.Find(std::string(name))) return value;
    return object.Find(Camel(name));
}

uint64_t Unsigned(const TJson& object, std::string_view name) {
    const auto* value = Field(object, name);
    if (!value || std::holds_alternative<std::nullptr_t>(value->Value)) return 0;
    if (value->IsNumber()) {
        if (value->Int() < 0) throw TBadRequest(std::string(name) + " must not be negative");
        return uint64_t(value->Int());
    }
    if (value->IsString()) {
        const auto& text = value->Str();
        uint64_t out = 0;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), out);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
            throw TBadRequest("bad number in " + std::string(name));
        return out;
    }
    throw TBadRequest("bad number in " + std::string(name));
}

int64_t Signed(const TJson& object, std::string_view name) {
    const auto* value = Field(object, name);
    if (!value || std::holds_alternative<std::nullptr_t>(value->Value)) return 0;
    if (value->IsNumber()) return value->Int();
    if (value->IsString()) {
        const auto& text = value->Str();
        int64_t out = 0;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), out);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
            throw TBadRequest("bad number in " + std::string(name));
        return out;
    }
    throw TBadRequest("bad number in " + std::string(name));
}

bool Flag(const TJson& object, std::string_view name) {
    const auto* value = Field(object, name);
    if (!value || std::holds_alternative<std::nullptr_t>(value->Value)) return false;
    if (value->IsBool()) return value->Bool();
    if (value->IsString() && (value->Str() == "true" || value->Str() == "false")) return value->Str() == "true";
    throw TBadRequest("bad boolean in " + std::string(name));
}

std::string Bytes(const TJson& object, std::string_view name) {
    const auto* value = Field(object, name);
    if (!value || std::holds_alternative<std::nullptr_t>(value->Value)) return {};
    if (!value->IsString()) throw TBadRequest("bad bytes in " + std::string(name));
    try {
        return NJson::Unbase64(value->Str());
    } catch (const std::invalid_argument&) {
        throw TBadRequest("illegal base64 data in " + std::string(name));
    }
}

int Enum(const TJson& object, std::string_view name, std::initializer_list<std::string_view> names) {
    const auto* value = Field(object, name);
    if (!value || std::holds_alternative<std::nullptr_t>(value->Value)) return 0;
    if (value->IsNumber()) {
        if (value->Int() < 0 || size_t(value->Int()) >= names.size())
            throw TBadRequest("bad value of " + std::string(name));
        return int(value->Int());
    }
    if (value->IsString()) {
        int i = 0;
        for (const auto candidate : names) {
            if (candidate == value->Str()) return i;
            ++i;
        }
    }
    throw TBadRequest("bad value of " + std::string(name));
}

// ---- Writing answers: 64-bit numbers as strings, defaults left out.

class TObjectWriter {
public:
    TObjectWriter& Raw(std::string_view name, std::string_view json) {
        Out += Out.size() > 1 ? "," : "";
        Out += NJson::Quote(name);
        Out += ':';
        Out += json;
        return *this;
    }
    TObjectWriter& Number(std::string_view name, uint64_t value) {
        return value ? Raw(name, "\"" + std::to_string(value) + "\"") : *this;
    }
    TObjectWriter& SignedNumber(std::string_view name, int64_t value) {
        return value ? Raw(name, "\"" + std::to_string(value) + "\"") : *this;
    }
    TObjectWriter& Bool(std::string_view name, bool value) { return value ? Raw(name, "true") : *this; }
    TObjectWriter& Bytes(std::string_view name, std::string_view value) {
        return value.empty() ? *this : Raw(name, NJson::Quote(NJson::Base64(value)));
    }
    TObjectWriter& String(std::string_view name, std::string_view value) {
        return value.empty() ? *this : Raw(name, NJson::Quote(value));
    }
    std::string Done() { return Out + "}"; }

private:
    std::string Out = "{";
};

std::string Header(const TOptions& options, uint64_t revision, uint64_t term = 0) {
    return TObjectWriter()
        .Number("cluster_id", options.ClusterId)
        .Number("member_id", options.MemberId)
        .Number("revision", revision)
        .Number("raft_term", term)
        .Done();
}

std::string KeyValue(const TKeyValue& kv) {
    return TObjectWriter()
        .Bytes("key", kv.Key)
        .Number("create_revision", kv.CreateRevision)
        .Number("mod_revision", kv.ModRevision)
        .Number("version", kv.Version)
        .Bytes("value", kv.Value)
        .Number("lease", kv.Lease)
        .Done();
}

std::string KeyValues(const std::vector<TKeyValue>& kvs) {
    std::string out = "[";
    for (const auto& kv : kvs) {
        if (out.size() > 1) out += ',';
        out += KeyValue(kv);
    }
    return out + "]";
}

// ---- Range: sorting and the revision filters are applied here, over the
// whole range, before the limit.

struct TRangeRequest {
    TRangeOp Op;
    int SortOrder = 0;   // NONE, ASCEND, DESCEND
    int SortTarget = 0;  // KEY, VERSION, CREATE, MOD, VALUE
    bool Serializable = false;
    uint64_t MinMod = 0, MaxMod = 0, MinCreate = 0, MaxCreate = 0;
    uint64_t Limit = 0;
    bool KeysOnly = false;

    bool PostProcessed() const {
        return MinMod || MaxMod || MinCreate || MaxCreate || SortOrder > 1 || (SortOrder == 1 && SortTarget) ||
               (SortOrder == 0 && SortTarget);
    }
};

TRangeRequest ParseRange(const TJson& body) {
    TRangeRequest request;
    request.Op.Key = Bytes(body, "key");
    request.Op.RangeEnd = Bytes(body, "range_end");
    request.Limit = Unsigned(body, "limit");
    request.Op.Revision = Unsigned(body, "revision");
    request.KeysOnly = Flag(body, "keys_only");
    request.Op.CountOnly = Flag(body, "count_only");
    request.SortOrder = Enum(body, "sort_order", {"NONE", "ASCEND", "DESCEND"});
    request.SortTarget = Enum(body, "sort_target", {"KEY", "VERSION", "CREATE", "MOD", "VALUE"});
    request.Serializable = Flag(body, "serializable");
    request.MinMod = Unsigned(body, "min_mod_revision");
    request.MaxMod = Unsigned(body, "max_mod_revision");
    request.MinCreate = Unsigned(body, "min_create_revision");
    request.MaxCreate = Unsigned(body, "max_create_revision");
    if (request.PostProcessed()) {
        // The whole range, values too when they decide the order.
        request.Op.Limit = 0;
        request.Op.KeysOnly = request.KeysOnly && request.SortTarget != 4;
        request.Op.CountOnly = false;
    } else {
        request.Op.Limit = request.Limit;
        request.Op.KeysOnly = request.KeysOnly;
    }
    return request;
}

void PostProcess(const TRangeRequest& request, TRangeResult& result, bool countOnly) {
    if (!request.PostProcessed()) return;
    auto& kvs = result.Kvs;
    std::erase_if(kvs, [&](const TKeyValue& kv) {
        return (request.MinMod && kv.ModRevision < request.MinMod) ||
               (request.MaxMod && kv.ModRevision > request.MaxMod) ||
               (request.MinCreate && kv.CreateRevision < request.MinCreate) ||
               (request.MaxCreate && kv.CreateRevision > request.MaxCreate);
    });
    const int order = request.SortOrder == 0 && request.SortTarget ? 1 : request.SortOrder;
    if (order) {
        const auto less = [&](const TKeyValue& a, const TKeyValue& b) {
            switch (request.SortTarget) {
            case 1: return a.Version < b.Version;
            case 2: return a.CreateRevision < b.CreateRevision;
            case 3: return a.ModRevision < b.ModRevision;
            case 4: return a.Value < b.Value;
            default: return a.Key < b.Key;
            }
        };
        std::stable_sort(kvs.begin(), kvs.end(), less);
        if (order == 2) std::reverse(kvs.begin(), kvs.end());
    }
    result.More = request.Limit && kvs.size() > request.Limit;
    if (request.Limit && kvs.size() > request.Limit) kvs.resize(request.Limit);
    if (request.KeysOnly) for (auto& kv : kvs) kv.Value.clear();
    if (countOnly) kvs.clear();
}

std::string RangeBody(const TOptions& options, uint64_t revision, const TRangeResult& result) {
    TObjectWriter out;
    out.Raw("header", Header(options, revision));
    if (!result.Kvs.empty()) out.Raw("kvs", KeyValues(result.Kvs));
    return out.Bool("more", result.More).Number("count", result.Count).Done();
}

// ---- Transactions.

TCompare ParseCompare(const TJson& json) {
    TCompare compare;
    compare.Key = Bytes(json, "key");
    compare.RangeEnd = Bytes(json, "range_end");
    compare.Result = ECompareResult(Enum(json, "result", {"EQUAL", "GREATER", "LESS", "NOT_EQUAL"}));
    switch (Enum(json, "target", {"VERSION", "CREATE", "MOD", "VALUE", "LEASE"})) {
    case 0: compare.Target = ECompareTarget::Version; compare.Number = Unsigned(json, "version"); break;
    case 1: compare.Target = ECompareTarget::Create; compare.Number = Unsigned(json, "create_revision"); break;
    case 2: compare.Target = ECompareTarget::Mod; compare.Number = Unsigned(json, "mod_revision"); break;
    case 3: compare.Target = ECompareTarget::Value; compare.Value = Bytes(json, "value"); break;
    case 4: compare.Target = ECompareTarget::Lease; compare.Number = uint64_t(Signed(json, "lease")); break;
    }
    return compare;
}

TPutOp ParsePut(const TJson& json) {
    TPutOp put;
    put.Key = Bytes(json, "key");
    put.Value = Bytes(json, "value");
    const auto lease = Signed(json, "lease");
    if (lease < 0) throw TMessageError("etcdserver: lease ID is invalid");
    put.Lease = uint64_t(lease);
    put.PrevKv = Flag(json, "prev_kv");
    put.IgnoreValue = Flag(json, "ignore_value");
    put.IgnoreLease = Flag(json, "ignore_lease");
    return put;
}

TDeleteOp ParseDelete(const TJson& json) {
    return TDeleteOp{.Key = Bytes(json, "key"), .RangeEnd = Bytes(json, "range_end"), .PrevKv = Flag(json, "prev_kv")};
}

// What the gateway does to a txn's results after the store answers: the
// sorting, revision filters and limits of its ranges, which the store does
// not apply, as for a plain range. Mirrors the txn's operations.
struct TTxnPost;

struct TOpPost {
    std::optional<TRangeRequest> Range;  // A range to post-process.
    bool CountOnly = false;
    std::shared_ptr<TTxnPost> Nested;    // A nested txn with such ranges.
};

struct TTxnPost {
    std::vector<TOpPost> Success, Failure;
    bool Needed() const {
        for (const auto* ops : {&Success, &Failure})
            for (const auto& op : *ops)
                if (op.Range || op.Nested) return true;
        return false;
    }
};

TTxn ParseTxn(const TJson& body, TTxnPost* post = nullptr);

std::vector<TOp> ParseOps(const TJson& body, std::string_view name, std::vector<TOpPost>* post) {
    std::vector<TOp> ops;
    const auto* list = Field(body, name);
    if (!list || std::holds_alternative<std::nullptr_t>(list->Value)) return ops;
    if (!list->IsArray()) throw TBadRequest(std::string(name) + " must be an array");
    for (const auto& item : list->Arr()) {
        TOpPost opPost;
        if (const auto* range = Field(item, "request_range")) {
            auto parsed = ParseRange(*range);
            if (parsed.PostProcessed()) {
                opPost.Range = parsed;
                opPost.CountOnly = Flag(*range, "count_only");
            }
            ops.push_back(parsed.Op);
        } else if (const auto* put = Field(item, "request_put")) {
            ops.push_back(ParsePut(*put));
        } else if (const auto* remove = Field(item, "request_delete_range")) {
            ops.push_back(ParseDelete(*remove));
        } else if (const auto* nested = Field(item, "request_txn")) {
            auto nestedPost = std::make_shared<TTxnPost>();
            ops.push_back(TTxnOp{std::make_shared<const TTxn>(ParseTxn(*nested, nestedPost.get()))});
            if (nestedPost->Needed()) opPost.Nested = std::move(nestedPost);
        } else {
            throw TBadRequest("an operation needs request_range, request_put, request_delete_range or request_txn");
        }
        if (post) post->push_back(std::move(opPost));
    }
    return ops;
}

TTxn ParseTxn(const TJson& body, TTxnPost* post) {
    TTxn txn;
    if (const auto* compares = Field(body, "compare"); compares && compares->IsArray()) {
        for (const auto& compare : compares->Arr()) txn.Compares.push_back(ParseCompare(compare));
    }
    txn.Success = ParseOps(body, "success", post ? &post->Success : nullptr);
    txn.Failure = ParseOps(body, "failure", post ? &post->Failure : nullptr);
    return txn;
}

// Applies a txn's range options to the results of the branch that ran.
void PostProcessTxn(const TTxnPost& post, TTxnResult& result) {
    const auto& ops = result.Succeeded ? post.Success : post.Failure;
    for (size_t i = 0; i < ops.size() && i < result.Results.size(); ++i) {
        auto& item = result.Results[i];
        if (ops[i].Range) {
            if (auto* range = std::get_if<TRangeResult>(&item)) PostProcess(*ops[i].Range, *range, ops[i].CountOnly);
        } else if (ops[i].Nested) {
            if (auto* nested = std::get_if<TTxnOpResult>(&item); nested && nested->Result) {
                auto copy = *nested->Result;
                PostProcessTxn(*ops[i].Nested, copy);
                nested->Result = std::make_shared<const TTxnResult>(std::move(copy));
            }
        }
    }
}

std::string PutBody(const TOptions& options, uint64_t revision, const TPutResult& result) {
    TObjectWriter out;
    out.Raw("header", Header(options, revision));
    if (result.PrevKv) out.Raw("prev_kv", KeyValue(*result.PrevKv));
    return out.Done();
}

std::string DeleteBody(const TOptions& options, uint64_t revision, const TDeleteResult& result) {
    TObjectWriter out;
    out.Raw("header", Header(options, revision)).Number("deleted", result.Deleted);
    if (!result.PrevKvs.empty()) out.Raw("prev_kvs", KeyValues(result.PrevKvs));
    return out.Done();
}

std::string TxnBody(const TOptions& options, uint64_t revision, const TTxnResult& result) {
    std::string responses = "[";
    for (const auto& item : result.Results) {
        if (responses.size() > 1) responses += ',';
        if (const auto* range = std::get_if<TRangeResult>(&item))
            responses += TObjectWriter().Raw("response_range", RangeBody(options, revision, *range)).Done();
        else if (const auto* put = std::get_if<TPutResult>(&item))
            responses += TObjectWriter().Raw("response_put", PutBody(options, revision, *put)).Done();
        else if (const auto* remove = std::get_if<TDeleteResult>(&item))
            responses += TObjectWriter().Raw("response_delete_range", DeleteBody(options, revision, *remove)).Done();
        else
            responses += TObjectWriter().Raw("response_txn",
                TxnBody(options, revision, *std::get<TTxnOpResult>(item).Result)).Done();
    }
    responses += "]";
    TObjectWriter out;
    out.Raw("header", Header(options, revision)).Bool("succeeded", result.Succeeded);
    if (result.Results.size()) out.Raw("responses", responses);
    return out.Done();
}

// ---- Failed calls.

TReply CallError(uint32_t errorCode, std::string_view data) {
    switch (errorCode) {
    case TCommandResponse::ApplicationRejected:
    case TCommandResponse::ApplicationReadFailed:
        if (!data.empty()) return Error(CodeForText(data), data);
        return Error(2, "etcdserver: unknown error");
    case TCommandResponse::Failed: return Error(14, "etcdserver: leader changed");
    case TCommandResponse::Overloaded: return Error(8, "etcdserver: too many requests");
    case TCommandResponse::TimedOut: return Error(14, "etcdserver: request timed out");
    case TCommandResponse::Unsupported: return Error(12, data.empty() ? "etcdserver: unsupported" : data);
    default: return Error(2, "etcdserver: unknown error");
    }
}

template<typename TBuild>
TCall MakeCall(TMessageHolder<TCommandRequest> request, TBuild build) {
    return TCall{.Request = std::move(request), .Answer = [build](uint32_t errorCode, uint64_t index,
            std::string_view data) {
        if (errorCode != TCommandResponse::Success) return CallError(errorCode, data);
        return TReply{200, build(index, data)};
    }};
}

// The header revision: the store's, which a result from an older node does
// not carry; the reply's index then.
uint64_t HeaderRevision(uint64_t resultRevision, uint64_t index) { return resultRevision ? resultRevision : index; }

TCall TxnCall(const TTxn& txn, std::function<std::string(uint64_t, const TTxnResult&)> body) {
    auto call = MakeCall(MakeTxnRequest(txn), [body](uint64_t index, std::string_view data) {
        const auto result = DecodeTxnResult(data);
        return body(HeaderRevision(result.Revision, index), result);
    });
    call.Write = true;
    return call;
}

// ---- Leases.

int64_t LeaseId(const TJson& body) {
    if (Field(body, "ID")) return Signed(body, "ID");
    return Signed(body, "id");
}

int64_t LeaseTtl(const TJson& body) {
    if (Field(body, "TTL")) return Signed(body, "TTL");
    return Signed(body, "ttl");
}

TCall LeaseCall(const TLeaseRequest& request, std::function<std::string(uint64_t, const TLeaseResult&)> body) {
    // Keep-alive and time to live are the leader's; a plain read is forwarded there.
    auto call = MakeCall(MakeLeaseRequest(request), [body](uint64_t index, std::string_view data) {
        const auto result = DecodeLeaseResult(data);
        return body(HeaderRevision(result.Revision, index), result);
    });
    call.Write = request.Kind == EKind::LeaseGrant || request.Kind == EKind::LeaseRevoke;
    return call;
}

TCall KeepAliveCall(const TJson& body, const TOptions& options) {
    return LeaseCall({.Kind = EKind::LeaseKeepAlive, .Id = LeaseId(body)},
        [options](uint64_t index, const TLeaseResult& result) {
            return TObjectWriter().Raw("header", Header(options, index))
                .SignedNumber("ID", result.Id).SignedNumber("TTL", result.Ttl).Done();
        });
}

TRouted RouteLease(std::string_view path, std::string_view text, const TJson& body,
                                                const TOptions& options) {
    if (path == "/lease/grant") {
        return LeaseCall({.Kind = EKind::LeaseGrant, .Id = LeaseId(body), .Ttl = LeaseTtl(body)},
            [options](uint64_t index, const TLeaseResult& result) {
                return TObjectWriter().Raw("header", Header(options, index))
                    .SignedNumber("ID", result.Id).SignedNumber("TTL", result.Ttl).Done();
            });
    }
    if (path == "/lease/revoke" || path == "/kv/lease/revoke") {
        return LeaseCall({.Kind = EKind::LeaseRevoke, .Id = LeaseId(body)}, [options](uint64_t index,
                const TLeaseResult&) {
            return TObjectWriter().Raw("header", Header(options, index)).Done();
        });
    }
    if (path == "/lease/timetolive" || path == "/kv/lease/timetolive") {
        return LeaseCall({.Kind = EKind::LeaseTimeToLive, .Id = LeaseId(body), .Keys = Flag(body, "keys")},
            [options](uint64_t index, const TLeaseResult& result) {
                TObjectWriter out;
                out.Raw("header", Header(options, index)).SignedNumber("ID", result.Id)
                    .SignedNumber("TTL", result.Ttl).SignedNumber("grantedTTL", result.GrantedTtl);
                if (!result.Keys.empty()) {
                    std::string keys = "[";
                    for (const auto& key : result.Keys) {
                        if (keys.size() > 1) keys += ',';
                        keys += NJson::Quote(NJson::Base64(key));
                    }
                    out.Raw("keys", keys + "]");
                }
                return out.Done();
            });
    }
    if (path == "/lease/leases" || path == "/kv/lease/leases") {
        return LeaseCall({.Kind = EKind::LeaseLeases}, [options](uint64_t index, const TLeaseResult& result) {
            TObjectWriter out;
            out.Raw("header", Header(options, index));
            if (!result.Leases.empty()) {
                std::string leases = "[";
                for (const auto id : result.Leases) {
                    if (leases.size() > 1) leases += ',';
                    leases += TObjectWriter().SignedNumber("ID", id).Done();
                }
                out.Raw("leases", leases + "]");
            }
            return out.Done();
        });
    }
    if (path == "/lease/keepalive") {
        // A stream in etcd: each JSON object of the body is one keep-alive,
        // and each gets a line.
        TStream stream;
        NJson::TJsonParser parser(text);
        while (!parser.AtEnd()) {
            if (stream.Items.size() >= MaxStreamItems) throw TBadRequest("too many keep-alives in one request");
            const auto item = parser.ParseNext();
            try {
                stream.Items.emplace_back(KeepAliveCall(item, options));
            } catch (const TMessageError& error) {
                stream.Items.emplace_back(Error(CodeForText(error.what()), error.what()));
            } catch (const std::exception& error) {
                stream.Items.emplace_back(Error(3, std::string("bad request: ") + error.what()));
            }
        }
        if (stream.Items.empty()) throw TBadRequest("a keep-alive needs an ID");
        return stream;
    }
    return Error(5, "Not Found");
}

// ---- The cluster and the node.

std::string UrlList(const std::map<uint32_t, std::string>& urls, uint32_t id) {
    const auto it = urls.find(id);
    return it == urls.end() ? "" : "[" + NJson::Quote(it->second) + "]";
}

// A member's peer URL: its address in the newest membership target, else
// its --node address.
std::string PeerUrlList(const TOptions& options, const TNodeInfo& node, uint32_t id) {
    if (const auto it = node.TargetAddresses.find(id); it != node.TargetAddresses.end())
        return "[" + NJson::Quote("http://" + it->second) + "]";
    return UrlList(options.PeerUrls, id);
}

TReply MemberList(const TOptions& options, const TNodeInfo& node) {
    std::vector<std::pair<uint32_t, bool>> members;
    for (const auto id : node.Voters) members.emplace_back(id, false);
    for (const auto id : node.Learners) members.emplace_back(id, true);
    std::sort(members.begin(), members.end());
    std::string list = "[";
    for (const auto& [id, learner] : members) {
        if (list.size() > 1) list += ',';
        TObjectWriter member;
        member.Number("ID", id).String("name", "node" + std::to_string(id));
        if (const auto peers = PeerUrlList(options, node, id); !peers.empty()) member.Raw("peerURLs", peers);
        if (const auto clients = UrlList(options.ClientUrls, id); !clients.empty()) member.Raw("clientURLs", clients);
        list += member.Bool("isLearner", learner).Done();
    }
    list += "]";
    return TReply{200, TObjectWriter().Raw("header", Header(options, node.Revision, node.Term))
                          .Raw("members", list).Done()};
}

// ---- Membership changes (POST /v3/cluster/member/add, remove, update,
// promote), through the node's membership targets as kv --admin makes them
// (docs/membership-admin-api-design.md).

std::vector<uint32_t> ParseIdList(std::string_view list) {
    std::vector<uint32_t> ids;
    while (!list.empty()) {
        const auto comma = list.find(',');
        const auto item = list.substr(0, comma);
        uint32_t id = 0;
        const auto parsed = std::from_chars(item.data(), item.data() + item.size(), id);
        if (parsed.ec != std::errc{} || parsed.ptr != item.data() + item.size())
            throw std::runtime_error("bad id in a membership status");
        ids.push_back(id);
        if (comma == std::string_view::npos) break;
        list.remove_prefix(comma + 1);
    }
    return ids;
}

} // namespace

TMembershipStatus ParseMembershipStatus(std::string_view report) {
    TMembershipStatus status;
    bool found = false;
    const auto fields = [](std::string_view line) {
        std::vector<std::string_view> out;
        while (!line.empty()) {
            const auto space = line.find(' ');
            if (space) out.push_back(line.substr(0, space));
            if (space == std::string_view::npos) break;
            line.remove_prefix(space + 1);
        }
        return out;
    };
    const auto number = [](std::string_view text) {
        uint64_t value = 0;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
            throw std::runtime_error("bad index in a membership status");
        return value;
    };
    while (!report.empty()) {
        const auto newline = report.find('\n');
        const auto line = report.substr(0, newline);
        report = newline == std::string_view::npos ? std::string_view() : report.substr(newline + 1);
        const auto parts = fields(line);
        if (parts.size() >= 3 && parts[0] == "configuration") {
            status.Index = number(parts[1]);
            const auto arrow = parts[2].find("->");
            status.Settled = arrow == std::string_view::npos && parts.size() == 3;
            status.Voters = ParseIdList(parts[2].substr(0, arrow));
            found = true;
        } else if (parts.size() >= 3 && parts[0] == "target") {
            status.TargetIndex = number(parts[1]);
            status.TargetVoters = ParseIdList(parts[2]);
        }
    }
    if (!found) throw std::runtime_error("status report without a configuration");
    return status;
}

TMessageHolder<TCommandRequest> MembershipRequest(uint32_t flag, std::string_view payload) {
    auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + payload.size());
    request->Flags = flag;
    if (!payload.empty()) memcpy(request->Data, payload.data(), payload.size());
    return request;
}

namespace {

bool Contains(const std::vector<uint32_t>& ids, uint32_t id) {
    return std::find(ids.begin(), ids.end(), id) != ids.end();
}

// The member a request names ("ID", etcd's uint64 as a string or number).
uint32_t MemberId(const TJson& body) {
    const auto id = Unsigned(body, "ID");
    if (!id || id > UINT32_MAX) throw TMessageError("etcdserver: member not found");
    return uint32_t(id);
}

// "ip:port" from etcd's peerURLs: one http or https URL, as kv nodes have
// one Raft address. Checked as kv --admin checks it.
std::string PeerAddress(const TJson& body) {
    const auto* urls = Field(body, "peerURLs");
    if (!urls || !urls->IsArray() || urls->Arr().size() != 1)
        throw TBadRequest("peerURLs needs exactly one URL");
    const auto& url = urls->Arr().front().Str();
    std::string_view address(url);
    for (const std::string_view scheme : {"http://", "https://"})
        if (address.starts_with(scheme)) address.remove_prefix(scheme.size());
    if (address.size() == url.size()) throw TBadRequest("a peer URL needs http:// or https://");
    if (!address.empty() && address.back() == '/') address.remove_suffix(1);
    try {
        (void)THost(std::string(address) + ":1");
    } catch (const std::exception& error) {
        throw TBadRequest("bad peer URL " + url + ": " + error.what());
    }
    return std::string(address);
}

// One member after a change; a peer URL the target gives wins over the
// configured one.
std::string MemberAfter(const TOptions& options, const TMembershipTarget& target, const TNodeInfo& node,
                        uint32_t id, bool learner) {
    TObjectWriter member;
    member.Number("ID", id).String("name", "node" + std::to_string(id));
    std::string peers;
    for (const auto& endpoint : target.Endpoints)
        if (endpoint.Id == id) peers = "[" + NJson::Quote("http://" + endpoint.Address) + "]";
    if (peers.empty()) peers = PeerUrlList(options, node, id);
    if (!peers.empty()) member.Raw("peerURLs", peers);
    if (const auto clients = UrlList(options.ClientUrls, id); !clients.empty()) member.Raw("clientURLs", clients);
    return member.Bool("isLearner", learner).Done();
}

// etcd's reply to a change: the member list as the target describes it, its
// voters and the learners this node knows that it neither promotes nor
// retires; for an add, the new member too.
TReply MemberChangeReply(const TOptions& options, const TMembershipTarget& target, uint64_t index,
                         const TNodeInfo& node, std::optional<uint32_t> added = std::nullopt) {
    std::map<uint32_t, bool> members;
    for (const auto id : node.Learners) members[id] = true;
    for (const auto& endpoint : target.Endpoints) members[endpoint.Id] = true;
    for (const auto id : target.Retire) members.erase(id);
    for (const auto id : target.Voters) members[id] = false;
    std::string list = "[";
    for (const auto& [id, learner] : members) {
        if (list.size() > 1) list += ',';
        list += MemberAfter(options, target, node, id, learner);
    }
    list += "]";
    TObjectWriter out;
    out.Raw("header", Header(options, index, node.Term));
    if (added) out.Raw("member", MemberAfter(options, target, node, *added, members[*added]));
    return TReply{200, out.Raw("members", list).Done()};
}

TRouted RouteMemberChange(std::string_view path, const TJson& body, const TOptions& options) {
    if (!options.Admin) return Error(7, "etcdserver: permission denied");
    if (path == "/cluster/member/add") {
        const auto address = PeerAddress(body);
        const bool learner = Flag(body, "isLearner");
        return TMemberChange{
            .Plan = [address, learner](const TMembershipStatus& status, const TNodeInfo& node)
                    -> std::variant<TReply, TMembershipTarget> {
                // kv nodes are started with their id: the next one free, which
                // the reply's member.ID tells the operator.
                uint32_t id = 0;
                for (const auto* ids : {&status.Voters, &status.TargetVoters, &node.Voters, &node.Learners})
                    for (const auto known : *ids) id = std::max(id, known);
                if (id == UINT32_MAX) return Error(8, "etcdserver: no member id is free");
                TMembershipTarget target{.Voters = status.Voters, .Endpoints = {{id + 1, address}}};
                if (!learner) {
                    target.Voters.push_back(id + 1);
                    std::sort(target.Voters.begin(), target.Voters.end());
                }
                return target;
            },
            .Answer = [options](const TMembershipTarget& target, uint64_t index, const TNodeInfo& node) {
                return MemberChangeReply(options, target, index, node, target.Endpoints.front().Id);
            }};
    }
    const auto id = MemberId(body);
    const auto answer = [options](const TMembershipTarget& target, uint64_t index, const TNodeInfo& node) {
        return MemberChangeReply(options, target, index, node);
    };
    if (path == "/cluster/member/remove") {
        // Removed for good, as in etcd: its endpoint is retired too (kv
        // --admin remove leaves a learner).
        return TMemberChange{
            .Plan = [id](const TMembershipStatus& status, const TNodeInfo& node)
                    -> std::variant<TReply, TMembershipTarget> {
                if (!Contains(status.Voters, id) && !Contains(node.Learners, id))
                    return Error(5, "etcdserver: member not found");
                TMembershipTarget target{.Voters = status.Voters, .Retire = {id}};
                std::erase(target.Voters, id);
                if (target.Voters.empty()) return Error(9, "etcdserver: cannot remove the last voter");
                return target;
            },
            .Answer = answer};
    }
    if (path == "/cluster/member/update") {
        // A new Raft address for the member, as kv --admin move.
        const auto address = PeerAddress(body);
        return TMemberChange{
            .Plan = [id, address](const TMembershipStatus& status, const TNodeInfo& node)
                    -> std::variant<TReply, TMembershipTarget> {
                if (!Contains(status.Voters, id) && !Contains(node.Learners, id))
                    return Error(5, "etcdserver: member not found");
                return TMembershipTarget{.Voters = status.Voters, .Endpoints = {{id, address}}};
            },
            .Answer = answer};
    }
    // promote: a learner this node knows becomes a voter.
    return TMemberChange{
        .Plan = [id](const TMembershipStatus& status, const TNodeInfo& node)
                -> std::variant<TReply, TMembershipTarget> {
            if (Contains(status.Voters, id)) return Error(9, "etcdserver: can only promote a learner member");
            if (!Contains(node.Learners, id)) return Error(5, "etcdserver: member not found");
            TMembershipTarget target{.Voters = status.Voters};
            target.Voters.push_back(id);
            std::sort(target.Voters.begin(), target.Voters.end());
            return target;
        },
        .Answer = answer};
}

TReply Status(const TOptions& options, const TNodeInfo& node) {
    const bool learner = std::find(node.Learners.begin(), node.Learners.end(), node.Id) != node.Learners.end();
    return TReply{200, TObjectWriter()
        .Raw("header", Header(options, node.Revision, node.Term))
        .String("version", "3.5.0")
        .Number("leader", node.LeaderId)
        .Number("raftIndex", node.CommitIndex)
        .Number("raftTerm", node.Term)
        .Number("raftAppliedIndex", node.AppliedIndex)
        .Bool("isLearner", learner)
        // Not etcd's: how long from when the leader answered no other node
        // can become leader (TRaft::IssueLeaderLease); 0 on other nodes.
        .Number("leaderLeaseRemainingMs", node.LeaseMs)
        .Done()};
}

// ---- Watches.

constexpr size_t MaxWatchesPerRequest = 64;

// The watch id: the one asked for, or the lowest one not used yet, as etcd
// picks them on a stream.
TWatchItem ParseWatchCreate(const TJson& create, std::set<int64_t>& used) {
    TWatchRequest request;
    request.Key = Bytes(create, "key");
    request.RangeEnd = Bytes(create, "range_end");
    request.StartRevision = Unsigned(create, "start_revision");
    request.PrevKv = Flag(create, "prev_kv");
    request.ProgressNotify = Flag(create, "progress_notify");
    if (const auto* filters = Field(create, "filters"); filters && filters->IsArray()) {
        for (const auto& filter : filters->Arr()) {
            const TJson holder{TJsonObject{{"filter", filter}}};
            (Enum(holder, "filter", {"NOPUT", "NODELETE"}) ? request.NoDelete : request.NoPut) = true;
        }
    }
    auto id = Signed(create, "watch_id");
    if (id < 0) throw TBadRequest("watch_id must not be negative");
    auto message = MakeWatchRequest(request);
    if (id && used.contains(id)) throw TMessageError("etcdserver: duplicate watch ID");
    if (!id) while (used.contains(id)) ++id;
    used.insert(id);
    return TWatchItem{std::move(message), id};
}

TWatches RouteWatch(std::string_view text) {
    TWatches watches;
    NJson::TJsonParser parser(text);
    std::set<int64_t> used;
    while (!parser.AtEnd()) {
        if (watches.Items.size() >= MaxWatchesPerRequest) throw TBadRequest("too many watch requests in one body");
        const auto item = parser.ParseNext();
        try {
            if (const auto* create = Field(item, "create_request")) {
                watches.Items.emplace_back(ParseWatchCreate(*create, used));
            } else if (Field(item, "cancel_request") || Field(item, "progress_request")) {
                // A request body is sent whole before the watches start, so
                // these have nothing to act on.
                watches.Items.emplace_back(Error(12, "etcdserver: cancel and progress requests are not supported "
                                                     "in a request body"));
            } else {
                throw TBadRequest("a watch request needs create_request");
            }
        } catch (const TMessageError& error) {
            watches.Items.emplace_back(Error(CodeForText(error.what()), error.what()));
        } catch (const std::exception& error) {
            watches.Items.emplace_back(Error(3, std::string("bad request: ") + error.what()));
        }
    }
    if (watches.Items.empty()) throw TBadRequest("a watch needs a create_request");
    return watches;
}

TRouted RouteV3(std::string_view path, std::string_view text,
                                                       const TJson& body, const TOptions& options) {
    if (path == "/watch") return RouteWatch(text);
    if (path == "/cluster/member/add" || path == "/cluster/member/remove" ||
            path == "/cluster/member/update" || path == "/cluster/member/promote")
        return RouteMemberChange(path, body, options);
    if (path == "/cluster/member/list") {
        return TInfoCall{[options](const TNodeInfo& node) { return MemberList(options, node); }};
    }
    if (path == "/maintenance/alarm") {
        // The kv store raises no alarms (no space quota, no corruption
        // check), so the list is always empty, as etcd's without alarms.
        // Deactivating one finds nothing; activating one, which in etcd makes
        // the cluster refuse writes, is not supported.
        const auto action = Enum(body, "action", {"GET", "ACTIVATE", "DEACTIVATE"});
        if (action == 1) return Error(12, "etcdserver: activating an alarm is not supported");
        return TInfoCall{[options](const TNodeInfo& node) {
            return TReply{200, TObjectWriter().Raw("header", Header(options, node.Revision, node.Term)).Done()};
        }};
    }
    if (path == "/maintenance/defragment") {
        // Nothing to defragment: the store is in memory and keeps no history.
        return TInfoCall{[options](const TNodeInfo& node) {
            return TReply{200, TObjectWriter().Raw("header", Header(options, node.Revision, node.Term)).Done()};
        }};
    }
    if (path == "/maintenance/status") {
        return TInfoCall{.Answer = [options](const TNodeInfo& node) { return Status(options, node); }, .Lease = true};
    }
    if (path == "/maintenance/hash") {
        // etcd's older whole-store Hash. The store keeps no history, so it is
        // HashKV's hash at the node's current revision. Not etcd's hash:
        // compare it between kv nodes only.
        return TInfoCall{.Answer = [options](const TNodeInfo& node) {
            return TReply{200, TObjectWriter()
                .Raw("header", Header(options, node.Revision, node.Term))
                .Number("hash", node.Hash)
                .Done()};
        }, .Hash = true};
    }
    if (path == "/maintenance/hashkv") {
        // The node's own keys, hashed at its current revision; no history is
        // kept, so only that revision (or 0) can be asked for. Not etcd's
        // hash: compare it between kv nodes only.
        const auto revision = Unsigned(body, "revision");
        return TInfoCall{.Answer = [options, revision](const TNodeInfo& node) {
            if (revision > node.Revision) return Error(11, "etcdserver: mvcc: required revision is a future revision");
            if (revision && revision < node.Revision)
                return Error(11, "etcdserver: mvcc: required revision has been compacted");
            return TReply{200, TObjectWriter()
                .Raw("header", Header(options, node.Revision, node.Term))
                .Number("hash", node.Hash)
                .Number("compact_revision", node.Revision)
                .Number("hash_revision", node.Revision)
                .Done()};
        }, .Hash = true};
    }
    if (path == "/maintenance/snapshot") {
        // etcd's Snapshot as its gateway streams it: one {"result":...} line
        // per piece of the blob, the last with remaining_bytes 0. The blob
        // is the node's kv image at its applied index followed, as etcd's,
        // by the image's SHA-256 (docs/kv-gateway.md, "Snapshots").
        return TInfoCall{.Answer = [options](const TNodeInfo& node) {
            if (node.Image.empty() && node.ImageBytes > MaxGatewaySnapshotBytes)
                return Error(8, "etcdserver: snapshot of " + std::to_string(node.ImageBytes) +
                    " bytes is larger than the gateway sends (" + std::to_string(MaxGatewaySnapshotBytes) + ")");
            if (node.Image.empty()) return Error(12, "etcdserver: this node has no kv store to snapshot");
            std::string blob = node.Image;
            unsigned char digest[SHA256_DIGEST_LENGTH];
            SHA256(reinterpret_cast<const unsigned char*>(blob.data()), blob.size(), digest);
            blob.append(reinterpret_cast<const char*>(digest), sizeof(digest));
            constexpr size_t Piece = 64 * 1024;
            std::string lines;
            for (size_t offset = 0; offset < blob.size() || offset == 0; offset += Piece) {
                const auto piece = std::string_view(blob).substr(offset, Piece);
                const auto remaining = blob.size() - std::min(blob.size(), offset + Piece);
                lines += StreamLine(TReply{200, TObjectWriter()
                    .Raw("header", Header(options, node.Revision, node.Term))
                    .Number("remaining_bytes", remaining)
                    .Raw("blob", NJson::Quote(NJson::Base64(std::string(piece))))
                    .Number("applied_index", node.AppliedIndex)
                    .Done()});
                lines += "\n";
                if (!remaining) break;
            }
            return TReply{200, std::move(lines)};
        }, .Image = true};
    }
    if (path == "/maintenance/transfer-leadership") {
        // etcd's MoveLeader: answered once the target leads, as kv --admin
        // transfer (TCommandRequest::ELeadershipTransfer).
        const auto target = Unsigned(body, "targetID");
        if (!target || target > UINT32_MAX) return Error(9, "etcdserver: bad leader transferee");
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(uint32_t));
        request->Flags = TCommandRequest::ELeadershipTransfer;
        const auto id = uint32_t(target);
        memcpy(request->Data, &id, sizeof(id));
        return TCall{.Request = std::move(request), .Answer = [options](uint32_t errorCode, uint64_t index,
                std::string_view data) {
            if (errorCode == TCommandResponse::Success)
                return TReply{200, TObjectWriter().Raw("header", Header(options, index)).Done()};
            if (errorCode == TCommandResponse::Unsupported)
                return Error(9, "etcdserver: bad leader transferee: " + std::string(data));
            if (errorCode == TCommandResponse::Failed && !data.empty())
                return Error(14, "etcdserver: request timed out, leader transfer took too long");
            return CallError(errorCode, data);
        }};
    }
    if (path == "/auth/authenticate") {
        // The kv store has no users: etcd's answer when auth is off, which
        // clients such as Patroni take as "go on without a token".
        return Error(9, "etcdserver: authentication is not enabled");
    }
    if (path.starts_with("/lease/") || path.starts_with("/kv/lease/")) return RouteLease(path, text, body, options);
    if (path == "/kv/range") {
        auto request = ParseRange(body);
        const bool countOnly = Flag(body, "count_only");
        const auto flags = request.Serializable ? uint32_t(TCommandRequest::EStale)
                                                : uint32_t(TCommandRequest::EConsistent);
        return MakeCall(MakeRangeRequest(request.Op, flags), [request, countOnly, options](uint64_t index,
                std::string_view data) {
            auto result = DecodeRangeResult(data);
            PostProcess(request, result, countOnly);
            return RangeBody(options, HeaderRevision(result.Revision, index), result);
        });
    }
    if (path == "/kv/compaction") {
        // No history is kept, so every revision up to the current one is
        // already compacted: accept those and do nothing (`physical` too),
        // refuse a future one. A linearizable count of one key gives the
        // current revision.
        const auto revision = Unsigned(body, "revision");
        return TCall{.Request = MakeRangeRequest(TRangeOp{.Key = std::string(1, '\0'), .CountOnly = true},
                                                 TCommandRequest::EConsistent),
            .Answer = [revision, options](uint32_t errorCode, uint64_t index, std::string_view data) {
                if (errorCode != TCommandResponse::Success) return CallError(errorCode, data);
                const auto current = HeaderRevision(DecodeRangeResult(data).Revision, index);
                if (revision > current)
                    return Error(11, "etcdserver: mvcc: required revision is a future revision");
                return TReply{200, TObjectWriter().Raw("header", Header(options, current)).Done()};
            }};
    }
    if (path == "/kv/put") {
        return TxnCall(TTxn{.Success = {ParsePut(body)}}, [options](uint64_t index, const TTxnResult& result) {
            return PutBody(options, index, std::get<TPutResult>(result.Results.at(0)));
        });
    }
    if (path == "/kv/deleterange") {
        return TxnCall(TTxn{.Success = {ParseDelete(body)}}, [options](uint64_t index, const TTxnResult& result) {
            return DeleteBody(options, index, std::get<TDeleteResult>(result.Results.at(0)));
        });
    }
    if (path == "/kv/txn") {
        auto post = std::make_shared<TTxnPost>();
        auto txn = ParseTxn(body, post.get());
        if (!post->Needed()) post.reset();
        return TxnCall(txn, [options, post](uint64_t index, const TTxnResult& stored) {
            TTxnResult processed;
            if (post) {
                processed = stored;
                PostProcessTxn(*post, processed);
            }
            const auto& result = post ? processed : stored;
            return TxnBody(options, index, result);
        });
    }
    return Error(5, "Not Found");
}

TCall HealthCall(bool serializable) {
    const TRangeOp probe{.Key = "health", .CountOnly = true};
    const auto flags = serializable ? uint32_t(TCommandRequest::EStale) : uint32_t(TCommandRequest::EConsistent);
    return TCall{.Request = MakeRangeRequest(probe, flags), .Answer = [](uint32_t errorCode, uint64_t,
            std::string_view) {
        if (errorCode == TCommandResponse::Success) return TReply{200, R"({"health":"true","reason":""})"};
        return TReply{503, R"({"health":"false","reason":"RAFT NO LEADER"})"};
    }};
}

} // namespace

const char* Reason(int status) {
    switch (status) {
    case 100: return "Continue";
    case 200: return "OK";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 411: return "Length Required";
    case 413: return "Payload Too Large";
    case 429: return "Too Many Requests";
    case 499: return "Client Closed Request";
    case 501: return "Not Implemented";
    case 503: return "Service Unavailable";
    case 504: return "Gateway Timeout";
    default: return "Internal Server Error";
    }
}

int CodeForText(std::string_view message) {
    if (message == "etcdserver: requested lease not found" || message == "etcdserver: member not found") return 5;
    if (message == "etcdserver: lease already exists") return 9;
    if (message.find("required revision") != std::string_view::npos) return 11;
    if (message.find("not supported") != std::string_view::npos) return 12;
    if (message == "etcdserver: not leader" || message == "etcdserver: no leader") return 14;
    return 3;
}

TReply Error(int grpcCode, std::string_view message) {
    static constexpr int Status[] = {200, 499, 500, 400, 504, 404, 409, 403, 429, 400, 409, 400, 501, 500, 503, 500, 401};
    const int status = grpcCode >= 0 && grpcCode <= 16 ? Status[grpcCode] : 500;
    const auto quoted = NJson::Quote(message);
    return TReply{status, "{\"error\":" + quoted + ",\"code\":" + std::to_string(grpcCode) +
                          ",\"message\":" + quoted + "}", grpcCode, std::string(message)};
}

std::string WatchLine(const TOptions& options, int64_t watchId, uint32_t errorCode, std::string_view data,
                      bool& last) {
    last = errorCode != TCommandResponse::Success;
    TWatchResponse response;
    if (errorCode == TCommandResponse::Success || errorCode == TCommandResponse::StreamEnded) {
        try {
            response = DecodeWatchResponse(data);
        } catch (const std::exception&) {
            last = true;
            return StreamLine(Error(13, "etcdserver: bad watch frame"));
        }
    } else {
        return StreamLine(CallError(errorCode, data));
    }
    if (response.Canceled) last = true;
    std::string events;
    if (!response.Events.empty()) {
        events = "[";
        for (const auto& event : response.Events) {
            if (events.size() > 1) events += ',';
            TObjectWriter out;
            if (event.Type == TWatchEvent::EType::Delete) out.Raw("type", "\"DELETE\"");
            out.Raw("kv", KeyValue(event.Kv));
            if (event.PrevKv) out.Raw("prev_kv", KeyValue(*event.PrevKv));
            events += out.Done();
        }
        events += "]";
    }
    TObjectWriter result;
    result.Raw("header", Header(options, response.Revision)).SignedNumber("watch_id", watchId)
        .Bool("created", response.Created).Bool("canceled", response.Canceled)
        .Number("compact_revision", response.CompactRevision).String("cancel_reason", response.CancelReason);
    if (!events.empty()) result.Raw("events", events);
    return "{\"result\":" + result.Done() + "}";
}

std::string StreamLine(const TReply& reply) {
    if (reply.Status == 200) return "{\"result\":" + reply.Body + "}";
    return "{\"error\":{\"grpc_code\":" + std::to_string(reply.Code) + ",\"http_code\":" +
           std::to_string(reply.Status) + ",\"message\":" + NJson::Quote(reply.Message) + ",\"http_status\":" +
           NJson::Quote(Reason(reply.Status)) + "}}";
}

TRouted Route(std::string_view method, std::string_view target, std::string_view body,
                                  const TOptions& options) {
    std::string_view path = target.substr(0, target.find('?'));
    const std::string_view query = target.size() > path.size() ? target.substr(path.size() + 1) : "";
    try {
        if (path == "/version") {
            if (method != "GET") return Error(5, "Not Found");
            return TReply{200, R"({"etcdserver":"3.5.0","etcdcluster":"3.5.0"})"};
        }
        if (path == "/health") {
            if (method != "GET") return Error(5, "Not Found");
            return HealthCall(query.find("serializable=true") != std::string_view::npos);
        }
        for (const std::string_view prefix : {"/v3beta/", "/v3alpha/", "/v3/"}) {
            if (path.substr(0, prefix.size()) != prefix) continue;
            if (method != "POST") return Error(5, "Not Found");
            const auto rest = path.substr(prefix.size() - 1);
            TJson json{TJsonObject{}};
            // Keep-alive and watch bodies may hold several objects; their routes read them.
            if (rest != "/lease/keepalive" && rest != "/watch" && body.find_first_not_of(" \t\r\n") != std::string_view::npos)
                json = NJson::TJsonParser(body).Parse();
            if (!json.IsObject()) throw TBadRequest("the body must be a JSON object");
            return RouteV3(rest, body, json, options);
        }
        return Error(5, "Not Found");
    } catch (const TMessageError& error) {
        return Error(CodeForText(error.what()), error.what());
    } catch (const std::exception& error) {
        return Error(3, std::string("bad request: ") + error.what());
    }
}

namespace NDetail {

namespace {
std::string Lower(std::string_view text) {
    std::string out(text);
    for (auto& c : out) c = char(tolower(static_cast<unsigned char>(c)));
    return out;
}

std::string_view Trim(std::string_view text) {
    while (!text.empty() && (text.front() == ' ' || text.front() == '\t')) text.remove_prefix(1);
    while (!text.empty() && (text.back() == ' ' || text.back() == '\t')) text.remove_suffix(1);
    return text;
}
}

EParse ParseHead(std::string_view buffer, const TOptions& options, TRequest& request) {
    const auto end = buffer.find("\r\n\r\n");
    if (end == std::string_view::npos) return buffer.size() > options.MaxHeaderBytes ? EParse::TooLarge : EParse::Incomplete;
    if (end > options.MaxHeaderBytes) return EParse::TooLarge;
    request.HeaderBytes = end + 4;
    auto head = buffer.substr(0, end);
    const auto lineEnd = head.find("\r\n");
    const auto line = head.substr(0, lineEnd);
    const auto first = line.find(' '), last = line.rfind(' ');
    if (first == std::string_view::npos || first == last) return EParse::Bad;
    request.Method = std::string(line.substr(0, first));
    request.Target = std::string(line.substr(first + 1, last - first - 1));
    const auto version = line.substr(last + 1);
    if (version != "HTTP/1.1" && version != "HTTP/1.0") return EParse::Bad;
    request.KeepAlive = version == "HTTP/1.1";
    bool chunked = false;
    std::optional<size_t> length;
    auto rest = lineEnd == std::string_view::npos ? std::string_view{} : head.substr(lineEnd + 2);
    while (!rest.empty()) {
        const auto next = rest.find("\r\n");
        const auto header = rest.substr(0, next);
        rest = next == std::string_view::npos ? std::string_view{} : rest.substr(next + 2);
        const auto colon = header.find(':');
        if (colon == std::string_view::npos) return EParse::Bad;
        const auto name = Lower(Trim(header.substr(0, colon)));
        const auto value = Trim(header.substr(colon + 1));
        if (name == "content-length") {
            size_t parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size()) return EParse::Bad;
            if (length && *length != parsed) return EParse::Bad;
            length = parsed;
        } else if (name == "transfer-encoding") {
            chunked = Lower(value) != "identity";
        } else if (name == "connection") {
            const auto lower = Lower(value);
            if (lower.find("close") != std::string::npos) request.KeepAlive = false;
            else if (lower.find("keep-alive") != std::string::npos) request.KeepAlive = true;
        } else if (name == "expect") {
            request.ExpectContinue = Lower(value) == "100-continue";
        }
    }
    if (chunked) return EParse::LengthRequired;
    request.BodyBytes = length.value_or(0);
    if (request.BodyBytes > options.MaxBodyBytes) return EParse::TooLarge;
    return EParse::Done;
}

std::string ChunkedHead(bool keepAlive) {
    std::string out = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n";
    if (!keepAlive) out += "Connection: close\r\n";
    return out + "\r\n";
}

std::string Chunk(std::string_view data) {
    static constexpr char Hex[] = "0123456789abcdef";
    std::string size;
    for (auto n = data.size(); n || size.empty(); n >>= 4) size.insert(size.begin(), Hex[n & 15]);
    std::string out = size + "\r\n";
    out += data;
    return out + "\r\n";
}

std::string Response(const TReply& reply, bool keepAlive) {
    std::string out = "HTTP/1.1 " + std::to_string(reply.Status) + " " + Reason(reply.Status) + "\r\n";
    out += "Content-Type: application/json\r\n";
    out += "Content-Length: " + std::to_string(reply.Body.size()) + "\r\n";
    if (!keepAlive) out += "Connection: close\r\n";
    out += "\r\n";
    out += reply.Body;
    return out;
}

} // namespace NDetail

} // namespace NKvGateway
