#include "kv_ops.h"

#include <algorithm>
#include <cstring>

namespace NKvOps {
namespace {

// The legacy headers in front of Magic: TKvEntry for writes (key and value
// sizes), TReadKv's key size for reads.
constexpr std::string_view WritePrefix("\0\0\0\0", 4);
constexpr std::string_view ReadPrefix("\0\0", 2);

class TWriter {
public:
    void Byte(uint8_t value) { Out.push_back(char(value)); }
    void Number(uint64_t value, unsigned width = 8) {
        for (unsigned i = 0; i < width; ++i) Out.push_back(char(value >> (8 * i)));
    }
    void String(std::string_view value) {
        if (value.size() > UINT32_MAX) throw TMessageError("kv field too large");
        Number(value.size(), 4);
        Out.append(value);
    }
    void Raw(std::string_view value) { Out.append(value); }
    std::string Out;
};

class TReader {
public:
    explicit TReader(std::string_view input) : Input(input) { }
    std::string_view Raw(size_t size) {
        if (size > Input.size()) throw TMessageError("Truncated kv operation");
        auto result = Input.substr(0, size);
        Input.remove_prefix(size);
        return result;
    }
    uint64_t Number(unsigned width = 8) {
        const auto bytes = Raw(width);
        uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i) value |= uint64_t(uint8_t(bytes[i])) << (8 * i);
        return value;
    }
    uint8_t Byte() { return uint8_t(Raw(1)[0]); }
    bool Flag() {
        const auto value = Byte();
        if (value > 1) throw TMessageError("Invalid kv operation flag");
        return value;
    }
    std::string String() { return std::string(Raw(size_t(Number(4)))); }
    // Bounds a count by the bytes left, each item taking at least minimum.
    uint64_t Count(size_t minimum) {
        const auto count = Number(4);
        if (count > Input.size() / minimum) throw TMessageError("Invalid kv operation count");
        return count;
    }
    void Finish() const {
        if (!Input.empty()) throw TMessageError("Trailing bytes in kv operation");
    }

private:
    std::string_view Input;
};

enum class EOpType : uint8_t { Range = 1, Put = 2, Delete = 3 };

void PutRange(TWriter& out, const TRangeOp& range) {
    out.String(range.Key);
    out.String(range.RangeEnd);
    out.Number(range.Limit);
    out.Number(range.Revision);
    out.Byte(range.KeysOnly);
    out.Byte(range.CountOnly);
}

TRangeOp TakeRange(TReader& in) {
    TRangeOp range;
    range.Key = in.String();
    range.RangeEnd = in.String();
    range.Limit = in.Number();
    range.Revision = in.Number();
    range.KeysOnly = in.Flag();
    range.CountOnly = in.Flag();
    return range;
}

void PutOp(TWriter& out, const TOp& op) {
    if (const auto* range = std::get_if<TRangeOp>(&op)) {
        out.Byte(uint8_t(EOpType::Range));
        PutRange(out, *range);
    } else if (const auto* put = std::get_if<TPutOp>(&op)) {
        out.Byte(uint8_t(EOpType::Put));
        out.String(put->Key);
        out.String(put->Value);
        out.Number(put->Lease);
        out.Byte(put->PrevKv);
        out.Byte(put->IgnoreValue);
        out.Byte(put->IgnoreLease);
    } else {
        const auto& remove = std::get<TDeleteOp>(op);
        out.Byte(uint8_t(EOpType::Delete));
        out.String(remove.Key);
        out.String(remove.RangeEnd);
        out.Byte(remove.PrevKv);
    }
}

TOp TakeOp(TReader& in) {
    switch (EOpType(in.Byte())) {
    case EOpType::Range:
        return TakeRange(in);
    case EOpType::Put: {
        TPutOp put;
        put.Key = in.String();
        put.Value = in.String();
        put.Lease = in.Number();
        put.PrevKv = in.Flag();
        put.IgnoreValue = in.Flag();
        put.IgnoreLease = in.Flag();
        return put;
    }
    case EOpType::Delete: {
        TDeleteOp remove;
        remove.Key = in.String();
        remove.RangeEnd = in.String();
        remove.PrevKv = in.Flag();
        return remove;
    }
    }
    throw TMessageError("Unknown kv operation type");
}

void PutKv(TWriter& out, const TKeyValue& kv) {
    out.String(kv.Key);
    out.String(kv.Value);
    out.Number(kv.CreateRevision);
    out.Number(kv.ModRevision);
    out.Number(kv.Version);
    out.Number(kv.Lease);
}

TKeyValue TakeKv(TReader& in) {
    TKeyValue kv;
    kv.Key = in.String();
    kv.Value = in.String();
    kv.CreateRevision = in.Number();
    kv.ModRevision = in.Number();
    kv.Version = in.Number();
    kv.Lease = in.Number();
    return kv;
}

constexpr size_t MinKvBytes = 4 + 4 + 4 * 8;

void PutRangeResult(TWriter& out, const TRangeResult& result) {
    out.Number(result.Count);
    out.Byte(result.More);
    out.Number(result.Kvs.size(), 4);
    for (const auto& kv : result.Kvs) PutKv(out, kv);
}

TRangeResult TakeRangeResult(TReader& in) {
    TRangeResult result;
    result.Count = in.Number();
    result.More = in.Flag();
    const auto count = in.Count(MinKvBytes);
    for (uint64_t i = 0; i < count; ++i) result.Kvs.push_back(TakeKv(in));
    return result;
}

void CheckKey(std::string_view key, const char* what) {
    if (key.empty()) throw TMessageError(std::string(what) + ": key is not provided");
    if (key.size() > MaxKeyBytes) throw TMessageError(std::string(what) + ": key is too large");
}

void CheckRangeEnd(std::string_view end) {
    if (end.size() > MaxKeyBytes) throw TMessageError("range end is too large");
}

void CheckBranch(const std::vector<TOp>& ops) {
    if (ops.size() > MaxTxnOps) throw TMessageError("etcdserver: too many operations in txn request");
    std::vector<std::string_view> puts;
    for (const auto& op : ops) {
        if (const auto* range = std::get_if<TRangeOp>(&op)) {
            ValidateRange(*range);
        } else if (const auto* put = std::get_if<TPutOp>(&op)) {
            CheckKey(put->Key, "put");
            if (put->Value.size() > MaxValueBytes) throw TMessageError("etcdserver: request is too large");
            if (put->IgnoreValue && !put->Value.empty())
                throw TMessageError("etcdserver: value is provided");
            if (put->IgnoreLease && put->Lease)
                throw TMessageError("etcdserver: lease is provided");
            if (int64_t(put->Lease) < 0) throw TMessageError("etcdserver: lease ID is invalid");
            puts.push_back(put->Key);
        } else {
            const auto& remove = std::get<TDeleteOp>(op);
            CheckKey(remove.Key, "delete");
            CheckRangeEnd(remove.RangeEnd);
        }
    }
    std::sort(puts.begin(), puts.end());
    if (std::adjacent_find(puts.begin(), puts.end()) != puts.end())
        throw TMessageError("etcdserver: duplicate key given in txn request");
    for (const auto& op : ops) {
        const auto* remove = std::get_if<TDeleteOp>(&op);
        if (!remove) continue;
        for (auto key : puts) {
            if (InRange(key, remove->Key, remove->RangeEnd))
                throw TMessageError("etcdserver: duplicate key given in txn request");
        }
    }
}

std::string Prefixed(std::string_view prefix, EKind kind, std::string body) {
    std::string payload;
    payload.reserve(prefix.size() + Magic.size() + 1 + body.size());
    payload.append(prefix);
    payload.append(Magic);
    payload.push_back(char(kind));
    payload.append(body);
    return payload;
}

std::string_view Body(std::string_view payload, std::string_view prefix, EKind kind) {
    const auto header = prefix.size() + Magic.size() + 1;
    if (payload.size() < header || payload.substr(0, prefix.size()) != prefix ||
        payload.substr(prefix.size(), Magic.size()) != Magic || uint8_t(payload[header - 1]) != uint8_t(kind))
        throw TMessageError("Not an extended kv operation");
    return payload.substr(header);
}

bool HasHeader(std::string_view payload, std::string_view prefix) {
    return payload.size() > prefix.size() + Magic.size() && payload.substr(0, prefix.size()) == prefix &&
        payload.substr(prefix.size(), Magic.size()) == Magic;
}

TMessageHolder<TCommandRequest> MakeRequest(std::string_view payload, uint32_t flags) {
    auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + payload.size());
    request->Flags = flags;
    std::memcpy(request->Data, payload.data(), payload.size());
    return request;
}

bool IsWriteKind(EKind kind) {
    return kind == EKind::Txn || kind == EKind::LeaseGrant || kind == EKind::LeaseRevoke;
}

bool IsLeaseKind(EKind kind) {
    return kind >= EKind::LeaseGrant && kind <= EKind::LeaseLeases;
}

} // namespace

bool IsExtendedWrite(std::string_view payload) { return HasHeader(payload, WritePrefix); }
bool IsExtendedRead(std::string_view payload) { return HasHeader(payload, ReadPrefix); }

void ValidateWatch(const TWatchRequest& request) {
    using EAction = TWatchRequest::EAction;
    if (request.Action != EAction::Create && request.Action != EAction::Cancel && request.Action != EAction::Progress)
        throw TMessageError("Unknown watch action");
    if (request.Action != EAction::Create) return;
    CheckKey(request.Key, "watch");
    CheckRangeEnd(request.RangeEnd);
    if (request.StartRevision > uint64_t(INT64_MAX)) throw TMessageError("watch: start revision is invalid");
}

std::string EncodeWatchPayload(const TWatchRequest& request) {
    TWriter out;
    out.Byte(uint8_t(request.Action));
    out.String(request.Key);
    out.String(request.RangeEnd);
    out.Number(request.StartRevision);
    out.Byte(request.PrevKv);
    out.Byte(request.ProgressNotify);
    out.Byte(request.NoPut);
    out.Byte(request.NoDelete);
    return Prefixed(ReadPrefix, EKind::Watch, std::move(out.Out));
}

TWatchRequest DecodeWatchPayload(std::string_view payload) {
    TReader in(Body(payload, ReadPrefix, EKind::Watch));
    TWatchRequest request;
    request.Action = TWatchRequest::EAction(in.Byte());
    request.Key = in.String();
    request.RangeEnd = in.String();
    request.StartRevision = in.Number();
    request.PrevKv = in.Flag();
    request.ProgressNotify = in.Flag();
    request.NoPut = in.Flag();
    request.NoDelete = in.Flag();
    in.Finish();
    ValidateWatch(request);
    return request;
}

size_t EncodedEventBytes(const TWatchEvent& event) {
    const auto kv = [](const TKeyValue& value) { return MinKvBytes + value.Key.size() + value.Value.size(); };
    return 2 + kv(event.Kv) + (event.PrevKv ? kv(*event.PrevKv) : 0);
}

std::string EncodeWatchResponse(const TWatchResponse& response) {
    TWriter out;
    out.Number(response.Revision);
    out.Byte(response.Created);
    out.Byte(response.Canceled);
    out.Number(response.CompactRevision);
    out.String(response.CancelReason);
    out.Number(response.Events.size(), 4);
    for (const auto& event : response.Events) {
        out.Byte(uint8_t(event.Type));
        PutKv(out, event.Kv);
        out.Byte(event.PrevKv.has_value());
        if (event.PrevKv) PutKv(out, *event.PrevKv);
    }
    return std::move(out.Out);
}

TWatchResponse DecodeWatchResponse(std::string_view data) {
    TReader in(data);
    TWatchResponse response;
    response.Revision = in.Number();
    response.Created = in.Flag();
    response.Canceled = in.Flag();
    response.CompactRevision = in.Number();
    response.CancelReason = in.String();
    const auto count = in.Count(2 + MinKvBytes);
    for (uint64_t i = 0; i < count; ++i) {
        TWatchEvent event;
        const auto type = in.Byte();
        if (type > 1) throw TMessageError("Unknown watch event type");
        event.Type = TWatchEvent::EType(type);
        event.Kv = TakeKv(in);
        if (in.Flag()) event.PrevKv = TakeKv(in);
        response.Events.push_back(std::move(event));
    }
    in.Finish();
    return response;
}

std::optional<EKind> ExtendedWriteKind(std::string_view payload) {
    if (!IsExtendedWrite(payload)) return std::nullopt;
    return EKind(uint8_t(payload[WritePrefix.size() + Magic.size()]));
}

std::optional<EKind> ExtendedReadKind(std::string_view payload) {
    if (!IsExtendedRead(payload)) return std::nullopt;
    return EKind(uint8_t(payload[ReadPrefix.size() + Magic.size()]));
}

void ValidateLease(const TLeaseRequest& request) {
    if (!IsLeaseKind(request.Kind)) throw TMessageError("Not a lease request");
    if (request.Kind == EKind::LeaseLeases) return;
    if (request.Id < 0 || (!request.Id && request.Kind != EKind::LeaseGrant))
        throw TMessageError("etcdserver: lease ID is invalid");
    if (request.Kind == EKind::LeaseGrant) {
        if (request.Ttl > MaxLeaseTtl) throw TMessageError("etcdserver: too large lease TTL");
        if (request.Ttl <= 0) throw TMessageError("etcdserver: lease TTL must be positive");
    }
}

std::string EncodeLeasePayload(const TLeaseRequest& request) {
    TWriter out;
    out.Number(uint64_t(request.Id));
    out.Number(uint64_t(request.Ttl));
    out.Byte(request.Keys);
    return Prefixed(IsWriteKind(request.Kind) ? WritePrefix : ReadPrefix, request.Kind, std::move(out.Out));
}

TLeaseRequest DecodeLeasePayload(std::string_view payload) {
    const auto kind = IsExtendedWrite(payload) ? ExtendedWriteKind(payload) : ExtendedReadKind(payload);
    if (!kind || !IsLeaseKind(*kind) || IsWriteKind(*kind) != IsExtendedWrite(payload))
        throw TMessageError("Not a lease request");
    TReader in(Body(payload, IsWriteKind(*kind) ? WritePrefix : ReadPrefix, *kind));
    TLeaseRequest request;
    request.Kind = *kind;
    request.Id = int64_t(in.Number());
    request.Ttl = int64_t(in.Number());
    request.Keys = in.Flag();
    in.Finish();
    ValidateLease(request);
    return request;
}

std::string EncodeLeaseResult(const TLeaseResult& result) {
    TWriter out;
    out.Number(uint64_t(result.Id));
    out.Number(uint64_t(result.Ttl));
    out.Number(uint64_t(result.GrantedTtl));
    out.Number(result.Keys.size(), 4);
    for (const auto& key : result.Keys) out.String(key);
    out.Number(result.Leases.size(), 4);
    for (const auto id : result.Leases) out.Number(uint64_t(id));
    return std::move(out.Out);
}

TLeaseResult DecodeLeaseResult(std::string_view data) {
    TReader in(data);
    TLeaseResult result;
    result.Id = int64_t(in.Number());
    result.Ttl = int64_t(in.Number());
    result.GrantedTtl = int64_t(in.Number());
    const auto keys = in.Count(4);
    for (uint64_t i = 0; i < keys; ++i) result.Keys.push_back(in.String());
    const auto leases = in.Count(8);
    for (uint64_t i = 0; i < leases; ++i) result.Leases.push_back(int64_t(in.Number()));
    in.Finish();
    return result;
}

bool InRange(std::string_view key, std::string_view begin, std::string_view end) {
    if (end.empty()) return key == begin;
    if (end == std::string_view("\0", 1)) return begin == std::string_view("\0", 1) || key >= begin;
    return key >= begin && key < end;
}

void ValidateRange(const TRangeOp& range) {
    CheckKey(range.Key, "range");
    CheckRangeEnd(range.RangeEnd);
    if (range.KeysOnly && range.CountOnly) throw TMessageError("range: keys_only and count_only together");
}

void ValidateTxn(const TTxn& txn) {
    if (txn.Compares.size() > MaxTxnOps) throw TMessageError("etcdserver: too many operations in txn request");
    for (const auto& compare : txn.Compares) {
        CheckKey(compare.Key, "compare");
        CheckRangeEnd(compare.RangeEnd);
        if (uint8_t(compare.Target) > uint8_t(ECompareTarget::Lease) ||
            uint8_t(compare.Result) > uint8_t(ECompareResult::NotEqual))
            throw TMessageError("compare: unknown target or result");
        if (compare.Value.size() > MaxValueBytes) throw TMessageError("etcdserver: request is too large");
    }
    CheckBranch(txn.Success);
    CheckBranch(txn.Failure);
}

std::string EncodeTxnPayload(const TTxn& txn) {
    TWriter out;
    out.Number(txn.Compares.size(), 4);
    for (const auto& compare : txn.Compares) {
        out.Byte(uint8_t(compare.Target));
        out.Byte(uint8_t(compare.Result));
        out.String(compare.Key);
        out.String(compare.RangeEnd);
        if (compare.Target == ECompareTarget::Value) out.String(compare.Value);
        else out.Number(compare.Number);
    }
    for (const auto* branch : {&txn.Success, &txn.Failure}) {
        out.Number(branch->size(), 4);
        for (const auto& op : *branch) PutOp(out, op);
    }
    return Prefixed(WritePrefix, EKind::Txn, std::move(out.Out));
}

TTxn DecodeTxnPayload(std::string_view payload) {
    TReader in(Body(payload, WritePrefix, EKind::Txn));
    TTxn txn;
    const auto compares = in.Count(2 + 4 + 4 + 4);
    for (uint64_t i = 0; i < compares; ++i) {
        TCompare compare;
        compare.Target = ECompareTarget(in.Byte());
        compare.Result = ECompareResult(in.Byte());
        if (uint8_t(compare.Target) > uint8_t(ECompareTarget::Lease) ||
            uint8_t(compare.Result) > uint8_t(ECompareResult::NotEqual))
            throw TMessageError("compare: unknown target or result");
        compare.Key = in.String();
        compare.RangeEnd = in.String();
        if (compare.Target == ECompareTarget::Value) compare.Value = in.String();
        else compare.Number = in.Number();
        txn.Compares.push_back(std::move(compare));
    }
    for (auto* branch : {&txn.Success, &txn.Failure}) {
        const auto count = in.Count(1 + 4 + 4 + 1);
        for (uint64_t i = 0; i < count; ++i) branch->push_back(TakeOp(in));
    }
    in.Finish();
    ValidateTxn(txn);
    return txn;
}

std::string EncodeRangePayload(const TRangeOp& range) {
    TWriter out;
    PutRange(out, range);
    return Prefixed(ReadPrefix, EKind::Range, std::move(out.Out));
}

TRangeOp DecodeRangePayload(std::string_view payload) {
    TReader in(Body(payload, ReadPrefix, EKind::Range));
    auto range = TakeRange(in);
    in.Finish();
    ValidateRange(range);
    return range;
}

std::string EncodeTxnResult(const TTxnResult& result) {
    TWriter out;
    out.Byte(result.Succeeded);
    out.Number(result.Results.size(), 4);
    for (const auto& item : result.Results) {
        if (const auto* range = std::get_if<TRangeResult>(&item)) {
            out.Byte(uint8_t(EOpType::Range));
            PutRangeResult(out, *range);
        } else if (const auto* put = std::get_if<TPutResult>(&item)) {
            out.Byte(uint8_t(EOpType::Put));
            out.Byte(put->PrevKv.has_value());
            if (put->PrevKv) PutKv(out, *put->PrevKv);
        } else {
            const auto& remove = std::get<TDeleteResult>(item);
            out.Byte(uint8_t(EOpType::Delete));
            out.Number(remove.Deleted);
            out.Number(remove.PrevKvs.size(), 4);
            for (const auto& kv : remove.PrevKvs) PutKv(out, kv);
        }
    }
    return std::move(out.Out);
}

TTxnResult DecodeTxnResult(std::string_view data) {
    TReader in(data);
    TTxnResult result;
    result.Succeeded = in.Flag();
    const auto count = in.Count(2);
    for (uint64_t i = 0; i < count; ++i) {
        switch (EOpType(in.Byte())) {
        case EOpType::Range:
            result.Results.emplace_back(TakeRangeResult(in));
            break;
        case EOpType::Put: {
            TPutResult put;
            if (in.Flag()) put.PrevKv = TakeKv(in);
            result.Results.emplace_back(std::move(put));
            break;
        }
        case EOpType::Delete: {
            TDeleteResult remove;
            remove.Deleted = in.Number();
            const auto kvs = in.Count(MinKvBytes);
            for (uint64_t j = 0; j < kvs; ++j) remove.PrevKvs.push_back(TakeKv(in));
            result.Results.emplace_back(std::move(remove));
            break;
        }
        default:
            throw TMessageError("Unknown kv operation result type");
        }
    }
    in.Finish();
    return result;
}

std::string EncodeRangeResult(const TRangeResult& result) {
    TWriter out;
    PutRangeResult(out, result);
    return std::move(out.Out);
}

TRangeResult DecodeRangeResult(std::string_view data) {
    TReader in(data);
    auto result = TakeRangeResult(in);
    in.Finish();
    return result;
}

TMessageHolder<TCommandRequest> MakeTxnRequest(const TTxn& txn) {
    ValidateTxn(txn);
    return MakeRequest(EncodeTxnPayload(txn), TCommandRequest::EWrite);
}

TMessageHolder<TCommandRequest> MakeLeaseRequest(const TLeaseRequest& request, uint32_t flags) {
    ValidateLease(request);
    return MakeRequest(EncodeLeasePayload(request), IsWriteKind(request.Kind)
        ? uint32_t(TCommandRequest::EWrite) : flags & ~uint32_t(TCommandRequest::EWrite));
}

TMessageHolder<TCommandRequest> MakeWatchRequest(const TWatchRequest& request) {
    ValidateWatch(request);
    return MakeRequest(EncodeWatchPayload(request), TCommandRequest::EStream);
}

TMessageHolder<TCommandRequest> MakeRangeRequest(const TRangeOp& range, uint32_t flags) {
    ValidateRange(range);
    return MakeRequest(EncodeRangePayload(range), flags & ~uint32_t(TCommandRequest::EWrite));
}

} // namespace NKvOps
