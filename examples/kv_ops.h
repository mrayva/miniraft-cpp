#pragma once

// Extended kv operations: etcd v3 style ranges and transactions over keys
// that carry revisions (docs/kv-revisions.md).
//
// An extended command is a kv command whose legacy header has zero sizes,
// followed by Magic and a kind byte:
//   write (TCommandRequest with EWrite, and its log entry):
//       uint16 0, uint16 0, "KVX1", kind Txn, transaction
//   read (TCommandRequest without EWrite):
//       uint16 0, "KVX1", kind Range, range
// A legacy kv node reads such a write as a delete of the empty key, so every
// replica must run a version that knows them before a client sends one.
//
// Integers are little endian; strings are a uint32 length and the bytes.
// Revisions are the Raft log index of the entry that made the change.

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <miniraft/messages.h>

namespace NKvOps {

inline constexpr std::string_view Magic = "KVX1";
inline constexpr size_t MaxKeyBytes = 65535;
inline constexpr size_t MaxValueBytes = 1 << 20;
// Per branch, and for the compares; etcd's default --max-txn-ops.
inline constexpr size_t MaxTxnOps = 128;
// A txn may hold txns as operations, this many levels in all.
inline constexpr size_t MaxTxnDepth = 8;

// Writes: Txn, LeaseGrant, LeaseRevoke. Reads: Range and the lease reads,
// which the leader answers from its own lease deadlines.
enum class EKind : uint8_t {
    Txn = 1, Range = 2, LeaseGrant = 3, LeaseRevoke = 4, LeaseKeepAlive = 5, LeaseTimeToLive = 6, LeaseLeases = 7,
    // A stream request (TCommandRequest::EStream), docs/kv-watches.md.
    Watch = 8,
};
// etcd's limit on a lease's time to live, in seconds.
inline constexpr int64_t MaxLeaseTtl = 9'000'000'000;

enum class ECompareTarget : uint8_t { Value = 0, Version = 1, Create = 2, Mod = 3, Lease = 4 };
enum class ECompareResult : uint8_t { Equal = 0, Greater = 1, Less = 2, NotEqual = 3 };

// Holds for every key in [Key, RangeEnd) (RangeEnd as in TRangeOp). With no
// such key, Value compares are false and the others compare against zero, as
// in etcd.
struct TCompare {
    ECompareTarget Target = ECompareTarget::Value;
    ECompareResult Result = ECompareResult::Equal;
    std::string Key;
    std::string RangeEnd;
    std::string Value;     // Target Value.
    uint64_t Number = 0;   // Other targets.
};

// RangeEnd: empty for Key alone, "\0" for every key from Key on, otherwise
// the keys in [Key, RangeEnd). Key "\0" with RangeEnd "\0" is every key.
struct TRangeOp {
    std::string Key;
    std::string RangeEnd;
    uint64_t Limit = 0;     // 0: no limit.
    uint64_t Revision = 0;  // 0: current; no history is kept, so others are refused.
    bool KeysOnly = false;
    bool CountOnly = false;
};

struct TPutOp {
    std::string Key;
    std::string Value;
    uint64_t Lease = 0;
    bool PrevKv = false;
    bool IgnoreValue = false;  // Keep the current value; the key must exist.
    bool IgnoreLease = false;  // Keep the current lease; the key must exist.
};

struct TDeleteOp {
    std::string Key;
    std::string RangeEnd;
    bool PrevKv = false;
};

struct TTxn;

// A txn as an operation of another (etcd's request_txn): its compares are
// checked against the state the earlier operations left, and its result is
// one entry in the outer result.
struct TTxnOp {
    std::shared_ptr<const TTxn> Txn;
};

using TOp = std::variant<TRangeOp, TPutOp, TDeleteOp, TTxnOp>;

struct TTxn {
    std::vector<TCompare> Compares;
    std::vector<TOp> Success;
    std::vector<TOp> Failure;
};

struct TKeyValue {
    std::string Key;
    std::string Value;
    uint64_t CreateRevision = 0;
    uint64_t ModRevision = 0;
    uint64_t Version = 0;
    uint64_t Lease = 0;
    bool operator==(const TKeyValue&) const = default;
};

// Revision in the results below: the store's revision when it answered,
// the index of the last entry that changed a key (docs/kv-revisions.md), as
// etcd's header revision. Set on a top-level result only, encoded after it,
// and 0 when decoded from a node that does not send it.
struct TRangeResult {
    std::vector<TKeyValue> Kvs;
    bool More = false;
    uint64_t Count = 0;
    uint64_t Revision = 0;
};

struct TPutResult {
    std::optional<TKeyValue> PrevKv;
};

struct TDeleteResult {
    uint64_t Deleted = 0;
    std::vector<TKeyValue> PrevKvs;
};

struct TTxnResult;

struct TTxnOpResult {
    std::shared_ptr<const TTxnResult> Result;
};

using TOpResult = std::variant<TRangeResult, TPutResult, TDeleteResult, TTxnOpResult>;

struct TTxnResult {
    bool Succeeded = false;
    std::vector<TOpResult> Results;
    uint64_t Revision = 0;
};

// A lease request. Grant: Id (0: the leader picks one) and Ttl in seconds.
// Revoke, KeepAlive: Id. TimeToLive: Id, and Keys to list the lease's keys.
// Leases: nothing.
struct TLeaseRequest {
    EKind Kind = EKind::LeaseGrant;
    int64_t Id = 0;
    int64_t Ttl = 0;
    bool Keys = false;
};

// Grant: Id and Ttl granted. KeepAlive: Id and Ttl, the time to live it was
// renewed for. TimeToLive: Id, Ttl the seconds left (-1 when there is no
// such lease), GrantedTtl and, if asked, Keys. Leases: the lease ids.
struct TLeaseResult {
    int64_t Id = 0;
    int64_t Ttl = 0;
    int64_t GrantedTtl = 0;
    std::vector<std::string> Keys;
    std::vector<int64_t> Leases;
    uint64_t Revision = 0;
    bool operator==(const TLeaseResult&) const = default;
};

// A watch: the payload of an EStream request. Create opens a watch of a
// key, or of [Key, RangeEnd) by range conventions, from StartRevision (0:
// changes after the current revision); the request's cookie names it.
// Cancel and Progress go to an open watch's cookie: Cancel ends it, Progress
// asks for a frame with the current revision.
struct TWatchRequest {
    enum class EAction : uint8_t { Create = 1, Cancel = 2, Progress = 3 };
    EAction Action = EAction::Create;
    std::string Key;
    std::string RangeEnd;
    uint64_t StartRevision = 0;
    bool PrevKv = false;
    bool ProgressNotify = false;  // Idle watches get progress frames.
    bool NoPut = false;
    bool NoDelete = false;
};

struct TWatchEvent {
    enum class EType : uint8_t { Put = 0, Delete = 1 };
    EType Type = EType::Put;
    // A delete carries the key and its mod revision, the deletion's.
    TKeyValue Kv;
    std::optional<TKeyValue> PrevKv;
    bool operator==(const TWatchEvent&) const = default;
};

// One frame of a watch. Revision: the node's applied revision when sent.
// Created: the first frame. Canceled: the last, with CancelReason; a start
// revision lost from history gives CompactRevision, the oldest one it can
// resume from minus one.
struct TWatchResponse {
    uint64_t Revision = 0;
    bool Created = false;
    bool Canceled = false;
    uint64_t CompactRevision = 0;
    std::string CancelReason;
    std::vector<TWatchEvent> Events;
    bool operator==(const TWatchResponse&) const = default;
};

// The kind of an extended write or read payload, or nullopt for a legacy one.
std::optional<EKind> ExtendedWriteKind(std::string_view payload);
std::optional<EKind> ExtendedReadKind(std::string_view payload);

// True when a command payload (the bytes after TCommandRequest, or after
// TLogEntry) is an extended one of this kind.
bool IsExtendedWrite(std::string_view payload);
bool IsExtendedRead(std::string_view payload);

// Payloads, as they follow TCommandRequest.
std::string EncodeTxnPayload(const TTxn& txn);
std::string EncodeRangePayload(const TRangeOp& range);
// Decoding checks the encoding and the limits (ValidateTxn) and throws
// TMessageError with the reason.
TTxn DecodeTxnPayload(std::string_view payload);
TRangeOp DecodeRangePayload(std::string_view payload);

// Limits and etcd's request checks: at most MaxTxnOps compares and ops per
// branch, MaxTxnDepth levels, key and value sizes, no empty key, and in each
// branch no key put twice and no put inside a deleted range, nested txns
// included as etcd counts them (a key may be put in both branches of one
// nested txn, as only one runs).
void ValidateTxn(const TTxn& txn);
void ValidateRange(const TRangeOp& range);

// Whether key lies in [begin, end) with the RangeEnd conventions above.
bool InRange(std::string_view key, std::string_view begin, std::string_view end);

// Response data.
std::string EncodeTxnResult(const TTxnResult& result);
TTxnResult DecodeTxnResult(std::string_view data);
std::string EncodeRangeResult(const TRangeResult& result);
TRangeResult DecodeRangeResult(std::string_view data);

std::string EncodeLeasePayload(const TLeaseRequest& request);
// Checks the kind against the payload's and the fields: an id of 0 only for a
// grant, a positive Ttl of at most MaxLeaseTtl.
TLeaseRequest DecodeLeasePayload(std::string_view payload);
void ValidateLease(const TLeaseRequest& request);
std::string EncodeLeaseResult(const TLeaseResult& result);
TLeaseResult DecodeLeaseResult(std::string_view data);

std::string EncodeWatchPayload(const TWatchRequest& request);
TWatchRequest DecodeWatchPayload(std::string_view payload);
void ValidateWatch(const TWatchRequest& request);
std::string EncodeWatchResponse(const TWatchResponse& response);
TWatchResponse DecodeWatchResponse(std::string_view data);
// Bytes an event adds to an encoded response.
size_t EncodedEventBytes(const TWatchEvent& event);

// Requests ready to send.
TMessageHolder<TCommandRequest> MakeTxnRequest(const TTxn& txn);
TMessageHolder<TCommandRequest> MakeRangeRequest(const TRangeOp& range, uint32_t flags = 0);
// Grant and Revoke are writes; the others are reads, sent with flags
// (keep-alives and time-to-live queries are answered by the leader).
TMessageHolder<TCommandRequest> MakeLeaseRequest(const TLeaseRequest& request, uint32_t flags = 0);
// An EStream request; send Create with a new cookie, the others with the watch's.
TMessageHolder<TCommandRequest> MakeWatchRequest(const TWatchRequest& request);

} // namespace NKvOps
