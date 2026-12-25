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

enum class EKind : uint8_t { Txn = 1, Range = 2 };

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

using TOp = std::variant<TRangeOp, TPutOp, TDeleteOp>;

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

struct TRangeResult {
    std::vector<TKeyValue> Kvs;
    bool More = false;
    uint64_t Count = 0;
};

struct TPutResult {
    std::optional<TKeyValue> PrevKv;
};

struct TDeleteResult {
    uint64_t Deleted = 0;
    std::vector<TKeyValue> PrevKvs;
};

using TOpResult = std::variant<TRangeResult, TPutResult, TDeleteResult>;

struct TTxnResult {
    bool Succeeded = false;
    std::vector<TOpResult> Results;
};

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
// branch, key and value sizes, no empty key, and in each branch no key put
// twice and no put inside a deleted range.
void ValidateTxn(const TTxn& txn);
void ValidateRange(const TRangeOp& range);

// Whether key lies in [begin, end) with the RangeEnd conventions above.
bool InRange(std::string_view key, std::string_view begin, std::string_view end);

// Response data.
std::string EncodeTxnResult(const TTxnResult& result);
TTxnResult DecodeTxnResult(std::string_view data);
std::string EncodeRangeResult(const TRangeResult& result);
TRangeResult DecodeRangeResult(std::string_view data);

// Requests ready to send.
TMessageHolder<TCommandRequest> MakeTxnRequest(const TTxn& txn);
TMessageHolder<TCommandRequest> MakeRangeRequest(const TRangeOp& range, uint32_t flags = 0);

} // namespace NKvOps
