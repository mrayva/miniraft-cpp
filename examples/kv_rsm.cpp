#include "kv.h"
#include "kv_messages.h"
#include "payload_validation.h"
#include <string_view>
#include <algorithm>
#include <array>
#include <climits>
#include <cstring>
#include <optional>
#include <vector>
#include <miniraft/snapshot_codec.h>

namespace {
class TSnapshotSourceReader {
public:
    explicit TSnapshotSourceReader(const TSnapshotDataSource& source) : Source(source) { }

    uint64_t Take(unsigned width) {
        if (!width || width > sizeof(uint64_t))
            throw std::invalid_argument("Invalid KV snapshot integer width");
        std::array<char, sizeof(uint64_t)> bytes{};
        Read(std::span<char>(bytes.data(), width));
        uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i)
            value |= uint64_t(static_cast<unsigned char>(bytes[i])) << (8 * i);
        return value;
    }

    std::string ReadString(size_t size) {
        std::string result(size, '\0');
        Read(std::span<char>(result.data(), result.size()));
        return result;
    }

    uint64_t Offset() const { return Position; }
    uint64_t Size() const { return Source.Size(); }

private:
    void Read(std::span<char> destination) {
        if (Position > Source.Size() || destination.size() > Source.Size() - Position)
            throw std::runtime_error("Truncated KV snapshot source");
        size_t copied = 0;
        while (copied < destination.size()) {
            const auto count = Source.Read(Position + copied, destination.subspan(copied));
            if (!count || count > destination.size() - copied)
                throw std::runtime_error("KV snapshot source returned an invalid read length");
            copied += count;
        }
        Position += destination.size();
    }

    const TSnapshotDataSource& Source;
    uint64_t Position = 0;
};

// Snapshot formats. MRKV0001 records are a key length and a value length
// (uint32 each), the key and the value; values are not empty. MRKV0002 puts
// the key's create and mod revisions, version and lease (uint64 each) after
// the two lengths and allows empty values; every lease is 0. MRKV0003 is
// MRKV0002 followed by the leases: a count (uint64), then each lease's id
// and granted time to live (uint64 each) in increasing id order. Records are
// in strictly increasing key order in all three. An image is written as
// MRKV0002 while there are no leases, so nodes without lease support can
// still read it.
constexpr std::string_view LegacyMagic = "MRKV0001";
constexpr std::string_view RevisionsMagic = "MRKV0002";
constexpr std::string_view LeasesMagic = "MRKV0003";
// MRKV0004: as MRKV0003, then after the records the store's revision
// (uint64) and a lease count that may be 0. Written only when that revision
// is past every record's mod revision (the last change deleted keys), which
// is what the other formats imply on restore.
constexpr std::string_view RevisionTrailerMagic = "MRKV0004";
constexpr uint64_t LeaseRecordBytes = 16;
constexpr uint64_t HeaderBytes = 16;  // Magic and record count.
constexpr uint64_t LegacyRecordHeaderBytes = 8;
constexpr uint64_t RecordHeaderBytes = 8 + 4 * 8;

std::array<char, RecordHeaderBytes> RecordHeader(size_t keySize, const TKv::TRecord& record) {
    std::array<char, RecordHeaderBytes> header{};
    const auto put = [&](size_t offset, uint64_t value, unsigned width) {
        for (unsigned i = 0; i < width; ++i) header[offset + i] = char(value >> (8 * i));
    };
    put(0, keySize, 4);
    put(4, record.Value->size(), 4);
    put(8, record.CreateRevision, 8);
    put(16, record.ModRevision, 8);
    put(24, record.Version, 8);
    put(32, record.Lease, 8);
    return header;
}

void CheckRecordLimits(std::string_view key, const TKv::TRecord& record) {
    if (key.size() > NKvOps::MaxKeyBytes || record.Value->size() > NKvOps::MaxValueBytes)
        throw std::runtime_error("KV snapshot field too large");
}

template<class TRange>
uint64_t MaxModRevision(const TRange& entries) {
    uint64_t revision = 0;
    for (const auto& [_, record] : entries) revision = std::max(revision, record.ModRevision);
    return revision;
}

// What the encoding needs beyond the records.
struct TTrailerShape {
    bool Revision = false;  // MRKV0004.
    bool Leases = false;
};

template<class TRange>
TTrailerShape TrailerShape(const TRange& entries, const TKv::TLeases& leases, uint64_t revision) {
    return {.Revision = revision > MaxModRevision(entries), .Leases = !leases.empty()};
}

std::string_view MagicFor(TTrailerShape shape) {
    return shape.Revision ? RevisionTrailerMagic : shape.Leases ? LeasesMagic : RevisionsMagic;
}

// The bytes after the records: nothing without leases or a revision.
std::string Trailer(TTrailerShape shape, const TKv::TLeases& leases, uint64_t revision) {
    std::string out;
    if (shape.Revision) NSnapshotCodec::Put(out, revision, 8);
    if (!shape.Revision && leases.empty()) return out;
    NSnapshotCodec::Put(out, leases.size(), 8);
    for (const auto& [id, lease] : leases) {
        NSnapshotCodec::Put(out, uint64_t(id), 8);
        NSnapshotCodec::Put(out, uint64_t(lease.Ttl), 8);
    }
    return out;
}

uint64_t TrailerBytes(TTrailerShape shape, const TKv::TLeases& leases) {
    return (shape.Revision ? 16 : leases.empty() ? 0 : 8) + LeaseRecordBytes * leases.size();
}

class TStringSnapshotReader {
public:
    explicit TStringSnapshotReader(std::string_view bytes) : Reader{bytes} { }
    uint64_t Take(unsigned width) { return Reader.Take(width); }
    std::string ReadString(size_t size) { return std::string(Reader.Read(size)); }
    uint64_t Remaining() const { return Reader.Input.size(); }

private:
    NSnapshotCodec::TReader Reader;
};

// Records restored from MRKV0001, which has no revisions, get the image's
// index for both and version 1: every replica restoring it does the same.
template<class TReaderType>
TKv::TImage DecodeKvSnapshot(TReaderType& reader, uint64_t size, uint64_t index) {
    const auto magic = reader.ReadString(8);
    const bool legacy = magic == LegacyMagic;
    const bool withRevision = magic == RevisionTrailerMagic;
    const bool withLeases = magic == LeasesMagic || withRevision;
    if (!legacy && !withLeases && magic != RevisionsMagic) throw std::runtime_error("Unknown KV snapshot format");
    const auto count = reader.Take(8);
    if (count > (size - HeaderBytes) / (legacy ? LegacyRecordHeaderBytes : RecordHeaderBytes))
        throw std::runtime_error("Invalid KV snapshot count");
    TKv::TEntries candidate;
    std::string previous;
    for (uint64_t i = 0; i < count; ++i) {
        const auto keyLength = reader.Take(4), valueLength = reader.Take(4);
        TKv::TRecord record;
        if (legacy) {
            if (keyLength > UINT16_MAX || valueLength > UINT16_MAX)
                throw std::runtime_error("KV snapshot field exceeds application limits");
            record.CreateRevision = record.ModRevision = index;
            record.Version = 1;
        } else {
            if (keyLength > NKvOps::MaxKeyBytes || valueLength > NKvOps::MaxValueBytes)
                throw std::runtime_error("KV snapshot field exceeds application limits");
            record.CreateRevision = reader.Take(8);
            record.ModRevision = reader.Take(8);
            record.Version = reader.Take(8);
            record.Lease = reader.Take(8);
            if (!record.CreateRevision || record.CreateRevision > record.ModRevision ||
                record.ModRevision > index || !record.Version)
                throw std::runtime_error("Invalid KV snapshot revisions");
        }
        auto key = reader.ReadString(size_t(keyLength));
        record.Value = std::make_shared<const std::string>(reader.ReadString(size_t(valueLength)));
        if ((legacy && !valueLength) || (i && key <= previous))
            throw std::runtime_error("Invalid KV snapshot order/value");
        if (record.Lease && !withLeases) throw std::runtime_error("KV snapshot lease without a lease table");
        previous = key;
        candidate.emplace_hint(candidate.end(), std::move(key), std::move(record));
    }
    // The other formats imply the newest mod revision.
    auto revision = MaxModRevision(candidate);
    if (withRevision) {
        const auto stored = reader.Take(8);
        if (stored <= revision || stored > index) throw std::runtime_error("Invalid KV snapshot revision");
        revision = stored;
    }
    TKv::TLeases leases;
    if (withLeases) {
        const auto leaseCount = reader.Take(8);
        if ((!leaseCount && !withRevision) || leaseCount > reader.Remaining() / LeaseRecordBytes)
            throw std::runtime_error("Invalid KV snapshot lease count");
        int64_t previousId = 0;
        for (uint64_t i = 0; i < leaseCount; ++i) {
            const auto id = reader.Take(8), ttl = reader.Take(8);
            if (!id || id > uint64_t(INT64_MAX) || int64_t(id) <= previousId || !ttl ||
                ttl > uint64_t(NKvOps::MaxLeaseTtl))
                throw std::runtime_error("Invalid KV snapshot lease");
            previousId = int64_t(id);
            leases.emplace_hint(leases.end(), int64_t(id), TKv::TLease{.Ttl = int64_t(ttl)});
        }
        for (const auto& [key, record] : candidate) {
            if (!record.Lease) continue;
            auto lease = record.Lease <= uint64_t(INT64_MAX) ? leases.find(int64_t(record.Lease)) : leases.end();
            if (lease == leases.end()) throw std::runtime_error("KV snapshot key on an unknown lease");
            lease->second.Keys.emplace_hint(lease->second.Keys.end(), key);
        }
    }
    if (reader.Remaining()) throw std::runtime_error("Trailing KV snapshot bytes");
    return TKv::TImage{std::move(candidate), std::move(leases), revision};
}

class TSourceSnapshotReader : public TSnapshotSourceReader {
public:
    using TSnapshotSourceReader::TSnapshotSourceReader;
    uint64_t Remaining() const { return Size() - Offset(); }
};

TKv::TImage DecodeKvSnapshotSource(const TSnapshotDataSource& source, uint64_t index, uint64_t currentIndex) {
    if (!index || index > uint64_t(INT64_MAX) || index < currentIndex ||
        source.Size() > TSnapshot::MaxLargeBytes || source.Size() < HeaderBytes)
        throw std::runtime_error("Invalid KV snapshot progress/size");
    TSourceSnapshotReader reader(source);
    return DecodeKvSnapshot(reader, source.Size(), index);
}

NKvOps::TKeyValue ToKeyValue(std::string_view key, const TKv::TRecord& record, bool keysOnly = false) {
    NKvOps::TKeyValue kv;
    kv.Key = key;
    if (!keysOnly) kv.Value = *record.Value;
    kv.CreateRevision = record.CreateRevision;
    kv.ModRevision = record.ModRevision;
    kv.Version = record.Version;
    kv.Lease = record.Lease;
    return kv;
}

// The keys of entries in [begin, end), with NKvOps::InRange's conventions.
template<class TMap>
std::pair<typename TMap::const_iterator, typename TMap::const_iterator> Bounds(
        const TMap& entries, std::string_view begin, std::string_view end) {
    if (end.empty()) {
        auto it = entries.find(begin);
        return {it, it == entries.end() ? it : std::next(it)};
    }
    const std::string_view zero("\0", 1);
    auto first = begin == zero && end == zero ? entries.begin() : entries.lower_bound(begin);
    if (first == entries.end()) return {first, first};
    auto last = end == zero ? entries.end() : entries.lower_bound(end);
    // An end at or before begin is an empty range.
    if (last != entries.end() && !(first->first < last->first)) last = first;
    return {first, last};
}

void CheckResponseSize(size_t dataBytes) {
    if (dataBytes > TMessageLimits{}.MaxFrameBytes - sizeof(TCommandResponse))
        throw TMessageError("etcdserver: response is too large");
}

std::string_view CommandPayload(const TMessageHolder<TCommandRequest>& message) {
    return {message->Data, message->Len - sizeof(TCommandRequest)};
}

std::string_view EntryPayload(const TMessageHolder<TLogEntry>& entry) {
    return {entry->Data, entry->Len - sizeof(TLogEntry)};
}
}

void TKv::Validate(TMessageHolder<TCommandRequest> message) const {
    if (!message || message->Len < sizeof(TCommandRequest)) throw TMessageError("Short KV command");
    const auto payload = CommandPayload(message);
    if (message->Flags & TCommandRequest::EWrite) {
        if (const auto kind = NKvOps::ExtendedWriteKind(payload)) {
            if (*kind == NKvOps::EKind::Txn) (void)NKvOps::DecodeTxnPayload(payload);
            else (void)NKvOps::DecodeLeasePayload(payload);
            return;
        }
        auto write = message.Cast<TWriteKv>();
        ValidatePayloadRange(message, write->TKvEntry::Data, uint64_t(write->KeySize) + write->ValSize);
    } else {
        if (const auto kind = NKvOps::ExtendedReadKind(payload)) {
            if (*kind == NKvOps::EKind::Range) (void)NKvOps::DecodeRangePayload(payload);
            else (void)NKvOps::DecodeLeasePayload(payload);
            return;
        }
        auto read = message.Cast<TReadKv>();
        ValidatePayloadRange(message, read->Data, read->KeySize);
    }
}

NKvOps::TRangeResult TKv::Range(const NKvOps::TRangeOp& range) const {
    if (range.Revision > Revision)
        throw TMessageError("etcdserver: mvcc: required revision is a future revision");
    if (range.Revision && range.Revision < Revision)
        throw TMessageError("etcdserver: mvcc: required revision has been compacted");
    NKvOps::TRangeResult result;
    const auto [first, last] = Bounds(H, range.Key, range.RangeEnd);
    size_t bytes = 16;
    for (auto it = first; it != last; ++it) {
        ++result.Count;
        if (range.CountOnly || (range.Limit && result.Kvs.size() >= range.Limit)) continue;
        result.Kvs.push_back(ToKeyValue(it->first, it->second, range.KeysOnly));
        bytes += 4 * 8 + 8 + result.Kvs.back().Key.size() + result.Kvs.back().Value.size();
        CheckResponseSize(bytes);
    }
    result.More = !range.CountOnly && range.Limit && result.Count > range.Limit;
    return result;
}

TMessageHolder<TMessage> TKv::Read(TMessageHolder<TCommandRequest> message, uint64_t index) {
    const auto kind = message->Len >= sizeof(TCommandRequest)
        ? NKvOps::ExtendedReadKind(CommandPayload(message)) : std::nullopt;
    if (kind) {
        const auto payload = CommandPayload(message);
        std::string data;
        if (*kind == NKvOps::EKind::Range) {
            auto result = Range(NKvOps::DecodeRangePayload(payload));
            result.Revision = Revision;
            data = NKvOps::EncodeRangeResult(result);
        } else {
            auto result = ReadLease(NKvOps::DecodeLeasePayload(payload));
            result.Revision = Revision;
            data = NKvOps::EncodeLeaseResult(result);
        }
        CheckResponseSize(data.size());
        auto res = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + data.size());
        memcpy(res->Data, data.data(), data.size());
        res->Index = index;
        return res;
    }
    auto readKv = message.Cast<TReadKv>();
    ValidatePayloadRange(message, readKv->Data, readKv->KeySize);
    if (readKv->KeySize == 0) {
        std::string data;
        for (auto& [k, record] : H) {
            const auto& v = *record.Value;
            if (k.size() + v.size() + 4 > TMessageLimits{}.MaxFrameBytes - sizeof(TCommandResponse) - data.size())
                throw TMessageError("KV list response exceeds frame limit");
            data += k + " = " + v + "\n";
        }
        auto res = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + data.size());
        memcpy(res->Data, data.data(), data.size());
        res->Index = index;
        return res;
    } else {
        std::string_view k(readKv->Data, readKv->KeySize);
        auto it = H.find(k);
        if (it == H.end()) {
            auto res = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse));
            res->Index = index;
            return res;
        } else {
            const auto& value = *it->second.Value;
            auto res = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse)+value.size());
            res->Index = index;
            memcpy(res->Data, value.data(), value.size());
            return res;
        }
    }
}

namespace {
// A transaction's view: the store with the transaction's own changes over
// it. A change is a record, or no record for a deleted key.
class TTxnView {
public:
    using TChanges = std::map<std::string, std::optional<TKv::TRecord>, std::less<>>;

    explicit TTxnView(const TKv::TEntries& entries) : Entries(entries) { }

    const TKv::TRecord* Find(std::string_view key) const {
        if (auto it = Changes.find(key); it != Changes.end()) return it->second ? &*it->second : nullptr;
        auto it = Entries.find(key);
        return it == Entries.end() ? nullptr : &it->second;
    }

    // Visits the live keys in [begin, end) in key order.
    template<class TVisit>
    void Scan(std::string_view begin, std::string_view end, TVisit&& visit) const {
        auto [entry, entriesEnd] = Bounds(Entries, begin, end);
        auto [change, changesEnd] = Bounds(Changes, begin, end);
        while (entry != entriesEnd || change != changesEnd) {
            if (change == changesEnd || (entry != entriesEnd && entry->first < change->first)) {
                visit(std::string_view(entry->first), entry->second);
                ++entry;
                continue;
            }
            if (entry != entriesEnd && entry->first == change->first) ++entry;
            if (change->second) visit(std::string_view(change->first), *change->second);
            ++change;
        }
    }

    void Set(std::string_view key, std::optional<TKv::TRecord> record) {
        Changes.insert_or_assign(std::string(key), std::move(record));
    }

    const TChanges& GetChanges() const { return Changes; }

private:
    const TKv::TEntries& Entries;
    TChanges Changes;
};

template<class T>
bool Compare(const T& actual, const T& expected, NKvOps::ECompareResult result) {
    switch (result) {
    case NKvOps::ECompareResult::Equal: return actual == expected;
    case NKvOps::ECompareResult::Greater: return actual > expected;
    case NKvOps::ECompareResult::Less: return actual < expected;
    case NKvOps::ECompareResult::NotEqual: return actual != expected;
    }
    return false;
}

bool Holds(const NKvOps::TCompare& compare, const TKv::TRecord* record) {
    using NKvOps::ECompareTarget;
    if (compare.Target == ECompareTarget::Value) {
        if (!record) return false;
        return Compare(std::string_view(*record->Value), std::string_view(compare.Value), compare.Result);
    }
    uint64_t actual = 0;
    if (record) {
        switch (compare.Target) {
        case ECompareTarget::Version: actual = record->Version; break;
        case ECompareTarget::Create: actual = record->CreateRevision; break;
        case ECompareTarget::Mod: actual = record->ModRevision; break;
        case ECompareTarget::Lease: actual = record->Lease; break;
        case ECompareTarget::Value: break;
        }
    }
    return Compare(actual, compare.Number, compare.Result);
}

// Runs txn on view: its compares, then the chosen branch's operations, nested
// txns seeing what the operations before them did.
void RunTxn(TTxnView& view, const TKv::TLeases& leases, const NKvOps::TTxn& txn, uint64_t index,
            NKvOps::TTxnResult& result) {
    result.Succeeded = true;
    for (const auto& compare : txn.Compares) {
        bool any = false, holds = true;
        view.Scan(compare.Key, compare.RangeEnd, [&](std::string_view, const TKv::TRecord& record) {
            any = true;
            holds = holds && Holds(compare, &record);
        });
        if (!(any ? holds : Holds(compare, nullptr))) { result.Succeeded = false; break; }
    }
    for (const auto& op : result.Succeeded ? txn.Success : txn.Failure) {
        if (const auto* range = std::get_if<NKvOps::TRangeOp>(&op)) {
            if (range->Revision) throw TMessageError("etcdserver: a range in a txn reads the current revision");
            NKvOps::TRangeResult item;
            view.Scan(range->Key, range->RangeEnd, [&](std::string_view key, const TKv::TRecord& record) {
                ++item.Count;
                if (range->CountOnly || (range->Limit && item.Kvs.size() >= range->Limit)) return;
                item.Kvs.push_back(ToKeyValue(key, record, range->KeysOnly));
            });
            item.More = !range->CountOnly && range->Limit && item.Count > range->Limit;
            result.Results.emplace_back(std::move(item));
        } else if (const auto* put = std::get_if<NKvOps::TPutOp>(&op)) {
            const auto* existing = view.Find(put->Key);
            if ((put->IgnoreValue || put->IgnoreLease) && !existing)
                throw TMessageError("etcdserver: key not found");
            if (!put->IgnoreLease && put->Lease && !leases.contains(int64_t(put->Lease)))
                throw TMessageError("etcdserver: requested lease not found");
            TKv::TRecord record;
            record.Value = put->IgnoreValue ? existing->Value : std::make_shared<const std::string>(put->Value);
            record.Lease = put->IgnoreLease ? existing->Lease : put->Lease;
            record.CreateRevision = existing ? existing->CreateRevision : index;
            record.ModRevision = index;
            record.Version = existing ? existing->Version + 1 : 1;
            NKvOps::TPutResult item;
            if (put->PrevKv && existing) item.PrevKv = ToKeyValue(put->Key, *existing);
            view.Set(put->Key, std::move(record));
            result.Results.emplace_back(std::move(item));
        } else if (const auto* remove = std::get_if<NKvOps::TDeleteOp>(&op)) {
            NKvOps::TDeleteResult item;
            std::vector<std::string> keys;
            view.Scan(remove->Key, remove->RangeEnd, [&](std::string_view key, const TKv::TRecord& record) {
                keys.emplace_back(key);
                if (remove->PrevKv) item.PrevKvs.push_back(ToKeyValue(key, record));
            });
            for (const auto& key : keys) view.Set(key, std::nullopt);
            item.Deleted = keys.size();
            result.Results.emplace_back(std::move(item));
        } else {
            auto nested = std::make_shared<NKvOps::TTxnResult>();
            RunTxn(view, leases, *std::get<NKvOps::TTxnOp>(op).Txn, index, *nested);
            result.Results.emplace_back(NKvOps::TTxnOpResult{std::move(nested)});
        }
    }
}
}

NKvOps::TTxnResult TKv::ApplyTxn(const NKvOps::TTxn& txn, uint64_t index, std::string* encoded) {
    TTxnView view(H);
    NKvOps::TTxnResult result;
    RunTxn(view, L, txn, index, result);
    // A txn that changes a key moves the revision to its index.
    const bool changes = std::any_of(view.GetChanges().begin(), view.GetChanges().end(),
        [&](const auto& change) { return change.second || H.contains(change.first); });
    result.Revision = changes ? index : Revision;
    auto data = NKvOps::EncodeTxnResult(result);
    CheckResponseSize(data.size());

    // Everything that allocates is done: the new keys' nodes are built in a
    // map of their own, then moved into H without allocating, so H changes
    // completely or not at all.
    TEntries added;
    for (const auto& [key, change] : view.GetChanges()) {
        if (change && !H.contains(key)) added.emplace_hint(added.end(), key, *change);
    }
    // Keys moving onto a lease: their set nodes are built here too.
    std::vector<std::pair<int64_t, std::set<std::string, std::less<>>::node_type>> attach;
    attach.reserve(view.GetChanges().size());
    for (const auto& [key, change] : view.GetChanges()) {
        const auto it = H.find(key);
        const uint64_t before = it == H.end() ? 0 : it->second.Lease, after = change ? change->Lease : 0;
        if (after && after != before) {
            std::set<std::string, std::less<>> one{key};
            attach.emplace_back(int64_t(after), one.extract(one.begin()));
        }
    }
    // The watch events, in key order.
    std::vector<TEvent> events;
    events.reserve(view.GetChanges().size());
    for (const auto& [key, change] : view.GetChanges()) {
        const auto it = H.find(key);
        if (!change && it == H.end()) continue;
        events.push_back({index, key, change, it == H.end() ? std::nullopt : std::optional<TRecord>(it->second)});
    }
    for (const auto& [key, change] : view.GetChanges()) {
        const auto it = H.find(key);
        const uint64_t before = it == H.end() ? 0 : it->second.Lease, after = change ? change->Lease : 0;
        if (before && before != after) L.at(int64_t(before)).Keys.erase(key);
    }
    for (auto& [lease, node] : attach) L.at(lease).Keys.insert(std::move(node));
    for (const auto& [key, change] : view.GetChanges()) {
        if (!change) {
            if (auto it = H.find(key); it != H.end()) H.erase(it);
        } else if (auto it = H.find(key); it != H.end()) {
            it->second = *change;
        } else {
            H.insert(added.extract(key));
        }
    }
    PublishEvents(index, std::move(events));
    if (encoded) *encoded = std::move(data);
    return result;
}

TMessageHolder<TMessage> TKv::Write(TMessageHolder<TLogEntry> message, uint64_t index) {
    if (LastAppliedIndex >= index) return {};
    const auto entry = ReadEntryHeader<TKvEntry>(message);
    if (const auto payload = EntryPayload(message); NKvOps::IsExtendedWrite(payload)) {
        std::string data;
        uint32_t error = TCommandResponse::Success;
        try {
            if (NKvOps::ExtendedWriteKind(payload) == NKvOps::EKind::Txn) {
                (void)ApplyTxn(NKvOps::DecodeTxnPayload(payload), index, &data);
            } else {
                auto lease = ApplyLease(NKvOps::DecodeLeasePayload(payload), index);
                lease.Revision = Revision;  // After a revoke deleted its keys.
                data = NKvOps::EncodeLeaseResult(lease);
            }
        } catch (const TMessageError& rejected) {
            // Deterministic on every replica, and nothing changed.
            error = TCommandResponse::ApplicationRejected;
            data = rejected.what();
        }
        auto res = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + data.size());
        memcpy(res->Data, data.data(), data.size());
        res->Index = index;
        res->ErrorCode = error;
        LastAppliedIndex = index;
        return res;
    }
    const char* data = message->Data + sizeof(TKvEntry);
    ValidatePayloadRange(message, data, uint64_t(entry.KeySize) + entry.ValSize);
    std::string_view k(data, entry.KeySize);
    // Changes nothing if it throws, which TIdempotentKvRsm relies on. The
    // record is built before the map is touched.
    std::vector<TEvent> events;
    if (auto it = H.find(k); entry.ValSize || it != H.end()) {
        events.push_back({index, std::string(k), std::nullopt,
                          it == H.end() ? std::nullopt : std::optional<TRecord>(it->second)});
    }
    if (entry.ValSize) {
        auto it = H.find(k);
        TRecord record;
        record.Value = std::make_shared<const std::string>(data + entry.KeySize, entry.ValSize);
        record.ModRevision = index;
        if (it != H.end()) {
            record.CreateRevision = it->second.CreateRevision;
            record.Version = it->second.Version + 1;
            record.Lease = it->second.Lease;
            events.back().Record = record;
            it->second = std::move(record);
        } else {
            record.CreateRevision = index;
            record.Version = 1;
            events.back().Record = record;
            H.emplace(std::string(k), std::move(record));
        }
    } else if (auto it = H.find(k); it != H.end()) {
        if (it->second.Lease) L.at(int64_t(it->second.Lease)).Keys.erase(it->first);
        H.erase(it);
    }
    LastAppliedIndex = index;
    PublishEvents(index, std::move(events));
    return {};
}

TMessageHolder<TLogEntry> TKv::Prepare(TMessageHolder<TCommandRequest> command) {
    if (command->Len >= sizeof(TCommandRequest) && NKvOps::IsExtendedWrite(CommandPayload(command))) {
        if (NKvOps::ExtendedWriteKind(CommandPayload(command)) == NKvOps::EKind::Txn)
            (void)NKvOps::DecodeTxnPayload(CommandPayload(command));
        else
            (void)NKvOps::DecodeLeasePayload(CommandPayload(command));
    } else {
        auto write = command.Cast<TWriteKv>();
        ValidatePayloadRange(command, write->TKvEntry::Data, uint64_t(write->KeySize) + write->ValSize);
    }
    auto dataSize = command->Len - sizeof(TCommandRequest);
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry)+dataSize);
    memcpy(entry->Data, command->Data, dataSize);
    return entry;
}

// Bounded by the image format; Raft checks the result against the node's own
// image limit, which in large-image mode exceeds TSnapshot::MaxBytes.
std::optional<uint64_t> TKv::SnapshotSizeUpperBound() const {
    uint64_t encodedSize = HeaderBytes;
    const auto account = [&](uint64_t amount) {
        if (amount > TSnapshot::MaxLargeBytes - encodedSize)
            throw std::runtime_error("KV snapshot exceeds size limit");
        encodedSize += amount;
    };
    for (const auto& [key, record] : H) {
        CheckRecordLimits(key, record);
        account(RecordHeaderBytes);
        account(key.size());
        account(record.Value->size());
    }
    account(TrailerBytes(TrailerShape(H, L, Revision), L));
    return encodedSize;
}

std::string TKv::SaveSnapshot() const {
    using namespace NSnapshotCodec;
    // A materialized image stays within the in-memory snapshot limit; larger
    // images go through WriteSnapshot.
    if (SnapshotSizeUpperBound().value() > TSnapshot::MaxBytes)
        throw std::runtime_error("KV snapshot exceeds size limit");
    const auto encodedSize = size_t(SnapshotSizeUpperBound().value());
    std::string bytes;
    bytes.reserve(encodedSize);
    const auto shape = TrailerShape(H, L, Revision);
    Append(bytes, MagicFor(shape));
    Put(bytes, H.size(), 8);
    for (const auto& [key, record] : H) {
        const auto header = RecordHeader(key.size(), record);
        Append(bytes, std::string_view(header.data(), header.size()));
        Append(bytes, key);
        Append(bytes, *record.Value);
    }
    Append(bytes, Trailer(shape, L, Revision));
    if (bytes.size() != encodedSize) throw std::logic_error("KV snapshot size calculation mismatch");
    return bytes;
}

void TKv::WriteSnapshot(uint64_t index, ISnapshotSink& sink) const {
    if (index != LastAppliedIndex) throw std::logic_error("KV snapshot writer index mismatch");
    (void)SnapshotSizeUpperBound();
    const auto shape = TrailerShape(H, L, Revision);
    std::string header(MagicFor(shape));
    NSnapshotCodec::Put(header, H.size(), 8);
    sink.Write(std::span<const char>(header.data(), header.size()));
    for (const auto& [key, record] : H) {
        sink.Write(RecordHeader(key.size(), record));
        sink.Write(std::span<const char>(key.data(), key.size()));
        sink.Write(std::span<const char>(record.Value->data(), record.Value->size()));
    }
    const auto trailer = Trailer(shape, L, Revision);
    if (!trailer.empty()) sink.Write(std::span<const char>(trailer.data(), trailer.size()));
}

namespace {
// A frozen KV image in the MRKV0002 or MRKV0003 encoding: the keys in order, with the
// records they had at capture. Values are shared with the live map and never
// change (a write replaces the map's pointer), so the image stays fixed while
// the map moves on.
class TFrozenKvSource final : public ISnapshotSource, public ISnapshotSourceHeapUsage,
        public ISnapshotSourceRetainable {
public:
    using TEntry = std::pair<std::string, TKv::TRecord>;

    TFrozenKvSource(std::vector<TEntry> entries, const TKv::TLeases& leases, uint64_t revision)
        : Entries(std::move(entries)) {
        const auto shape = TrailerShape(Entries, leases, revision);
        Trailer = ::Trailer(shape, leases, revision);
        Header = std::string(MagicFor(shape));
        NSnapshotCodec::Put(Header, Entries.size(), 8);
        Starts.reserve(Entries.size());
        uint64_t offset = Header.size();
        for (const auto& [key, record] : Entries) {
            Starts.push_back(offset);
            offset += RecordHeaderBytes + key.size() + record.Value->size();
        }
        Total = offset + Trailer.size();
    }

    uint64_t Size() const override { return Total; }
    // An upper bound for as long as the image lives: every value it shares
    // may be overwritten in the map, leaving the image its only holder.
    uint64_t HeapBytes() const override { return Total; }

    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Total || destination.empty()) return 0;
        size_t written = 0;
        const auto copy = [&](std::string_view part, uint64_t partStart) {
            const auto position = offset + written;
            if (written == destination.size() || position >= partStart + part.size()) return;
            const auto begin = size_t(position - partStart);
            const auto count = std::min(destination.size() - written, part.size() - begin);
            memcpy(destination.data() + written, part.data() + begin, count);
            written += count;
        };
        copy(Header, 0);
        // The entry holding the next byte to copy, then the ones after it.
        auto i = size_t(std::upper_bound(Starts.begin(), Starts.end(), offset + written) - Starts.begin());
        if (i) --i;
        for (; i < Entries.size() && written < destination.size(); ++i) {
            const auto& [key, record] = Entries[i];
            const auto header = RecordHeader(key.size(), record);
            copy(std::string_view(header.data(), header.size()), Starts[i]);
            copy(key, Starts[i] + RecordHeaderBytes);
            copy(*record.Value, Starts[i] + RecordHeaderBytes + key.size());
        }
        copy(Trailer, Total - Trailer.size());
        return written;
    }

private:
    std::vector<TEntry> Entries;
    std::vector<uint64_t> Starts;
    std::string Trailer;
    std::string Header;
    uint64_t Total = 0;
};
}

std::shared_ptr<const ISnapshotSource> TStreamingKv::OpenSnapshotSource(uint64_t index) const {
    if (!RetainedSnapshotSources) return {};
    if (index != LastAppliedIndex) throw std::logic_error("KV snapshot source index mismatch");
    (void)SnapshotSizeUpperBound();  // Checks the field limits.
    std::vector<TFrozenKvSource::TEntry> entries(Entries().begin(), Entries().end());
    return std::make_shared<TFrozenKvSource>(std::move(entries), Leases(), CurrentRevision());
}

void TKv::LoadSnapshot(std::string_view bytes, uint64_t index) {
    if (!index || index > uint64_t(INT64_MAX) || index < LastAppliedIndex || bytes.size() > TSnapshot::MaxBytes ||
        bytes.size() < HeaderBytes)
        throw std::runtime_error("Invalid KV snapshot progress/size");
    TStringSnapshotReader reader(bytes);
    InstallSnapshotImage(DecodeKvSnapshot(reader, bytes.size(), index), index);
}

void TKv::InstallSnapshotImage(TImage&& image, uint64_t index) {
    H.swap(image.Entries);
    L.swap(image.Leases);
    Revision = image.Revision;
    LastAppliedIndex = index;
    Revoking.clear();
    ResetLeaseDeadlines(Extension);
    // The changes the image skips are unknown: watches must start over.
    ResetHistory(index, "etcdserver: mvcc: required revision has been compacted");
}

struct TStreamingKv::TInstallation final : IStagedSnapshotInstallation {
    TStreamingKv& Application;
    TImage Image;
    uint64_t Index;
    uint64_t ExpectedCurrentIndex;

    TInstallation(TStreamingKv& application, TImage image, uint64_t index)
        : Application(application), Image(std::move(image)), Index(index),
          ExpectedCurrentIndex(application.LastAppliedIndex) { }

    void Install() override {
        if (Application.LastAppliedIndex != ExpectedCurrentIndex)
            throw std::logic_error("KV application advanced after snapshot preparation");
        Application.InstallSnapshotImage(std::move(Image), Index);
    }
};

std::unique_ptr<IStagedSnapshotInstallation> TStreamingKv::PrepareSnapshotInstallation(
        const TSnapshotDataSource& source, uint64_t index) {
    auto candidate = DecodeKvSnapshotSource(source, index, LastAppliedIndex);
    return std::make_unique<TInstallation>(*this, std::move(candidate), index);
}

void TKv::ValidateSnapshot(std::string_view bytes, uint64_t index) const {
    TKv candidate;
    candidate.LoadSnapshot(bytes, index);
}


namespace {
// now + seconds + extra, or the clock's end where that would overflow.
ITimeSource::Time Later(ITimeSource::Time now, int64_t ttl, ITimeSource::Time::duration extra) {
    const auto room = ITimeSource::Time::max() - now;
    if (extra >= room) return ITimeSource::Time::max();
    const auto left = std::chrono::duration_cast<std::chrono::seconds>(room - extra).count();
    return ttl >= left ? ITimeSource::Time::max() : now + extra + std::chrono::seconds(ttl);
}
}

TKv::TKv()
    : Clock(std::make_shared<TTimeSource>())
    , Extension(std::chrono::seconds(5))
{ }

void TKv::SetLeaseClock(std::shared_ptr<ITimeSource> clock, ITimeSource::Time::duration extension) {
    if (!clock || extension < ITimeSource::Time::duration::zero())
        throw std::invalid_argument("KV lease clock requires a time source and a non-negative extension");
    Clock = std::move(clock);
    Extension = extension;
    ResetLeaseDeadlines(Extension);
}

void TKv::ResetLeaseDeadlines(ITimeSource::Time::duration extra) {
    const auto now = Clock->Now();
    Deadlines.clear();
    for (const auto& [id, lease] : L) Deadlines.emplace_hint(Deadlines.end(), id, Later(now, lease.Ttl, extra));
}

NKvOps::TLeaseResult TKv::ApplyLease(const NKvOps::TLeaseRequest& request, uint64_t index) {
    NKvOps::ValidateLease(request);
    NKvOps::TLeaseResult result;
    if (request.Kind == NKvOps::EKind::LeaseGrant) {
        auto id = request.Id;
        if (id && L.contains(id)) throw TMessageError("etcdserver: lease already exists");
        if (!id) {
            // Every replica picks the same: the entry's index, or the next free id after it.
            id = int64_t(std::min<uint64_t>(index, INT64_MAX));
            while (L.contains(id)) {
                if (id == INT64_MAX) throw TMessageError("etcdserver: no lease ID is free");
                ++id;
            }
        }
        L.emplace(id, TLease{.Ttl = request.Ttl});
        Deadlines.insert_or_assign(id, Later(Clock->Now(), request.Ttl, {}));
        Revoking.erase(id);
        result.Id = id;
        result.Ttl = request.Ttl;
        return result;
    }
    if (request.Kind != NKvOps::EKind::LeaseRevoke) throw TMessageError("Not a lease write");
    auto lease = L.find(request.Id);
    if (lease == L.end()) throw TMessageError("etcdserver: requested lease not found");
    // Its keys are deleted at this index, with the lease.
    std::vector<TEvent> events;
    events.reserve(lease->second.Keys.size());
    for (const auto& key : lease->second.Keys) {
        if (auto it = H.find(key); it != H.end()) events.push_back({index, key, std::nullopt, it->second});
    }
    for (const auto& key : lease->second.Keys) {
        if (auto it = H.find(key); it != H.end()) H.erase(it);
    }
    L.erase(lease);
    Deadlines.erase(request.Id);
    Revoking.erase(request.Id);
    PublishEvents(index, std::move(events));
    result.Id = request.Id;
    return result;
}

NKvOps::TLeaseResult TKv::ReadLease(const NKvOps::TLeaseRequest& request) {
    NKvOps::ValidateLease(request);
    NKvOps::TLeaseResult result;
    if (request.Kind == NKvOps::EKind::LeaseLeases) {
        for (const auto& [id, lease] : L) result.Leases.push_back(id);
        CheckResponseSize(8 * result.Leases.size() + 32);
        return result;
    }
    if (request.Kind != NKvOps::EKind::LeaseKeepAlive && request.Kind != NKvOps::EKind::LeaseTimeToLive)
        throw TMessageError("Not a lease read");
    // Only the leader's deadlines decide expiry.
    if (!Leading) throw TMessageError("etcdserver: not leader");
    result.Id = request.Id;
    const auto lease = L.find(request.Id);
    // A lease whose revoke is under way is as good as gone.
    const bool live = lease != L.end() && !Revoking.contains(request.Id);
    const auto now = Clock->Now();
    if (request.Kind == NKvOps::EKind::LeaseKeepAlive) {
        // etcd answers a keep-alive of an unknown lease with time to live 0.
        if (!live) return result;
        Deadlines.insert_or_assign(request.Id, Later(now, lease->second.Ttl, {}));
        result.Ttl = lease->second.Ttl;
        return result;
    }
    if (lease == L.end()) { result.Ttl = -1; return result; }
    result.GrantedTtl = lease->second.Ttl;
    if (live) {
        const auto deadline = Deadlines.contains(request.Id) ? Deadlines.at(request.Id) : now;
        const auto left = deadline > now ? deadline - now : ITimeSource::Time::duration::zero();
        // Rounded up: a lease with any time left reports at least a second.
        result.Ttl = std::chrono::ceil<std::chrono::seconds>(left).count();
    }
    if (request.Keys) {
        size_t bytes = 64;
        for (const auto& key : lease->second.Keys) {
            bytes += 4 + key.size();
            CheckResponseSize(bytes);
            result.Keys.push_back(key);
        }
    }
    return result;
}

std::vector<int64_t> TKv::TakeExpiredLeases() {
    std::vector<int64_t> expired;
    if (!Leading) return expired;
    const auto now = Clock->Now();
    for (const auto& [id, deadline] : Deadlines) {
        if (deadline > now || !L.contains(id)) continue;
        if (auto offered = Revoking.find(id); offered != Revoking.end() && now - offered->second < Extension)
            continue;
        Revoking.insert_or_assign(id, now);
        expired.push_back(id);
    }
    return expired;
}

void TKv::OnLeadershipStarted(uint64_t) {
    // Every lease applied so far gets its full time to live and the
    // extension from now: keep-alives sent to the old leader are not known
    // here, and clients need time to find this node.
    Leading = true;
    Revoking.clear();
    ResetLeaseDeadlines(Extension);
}

void TKv::OnLeadershipStopped(uint64_t) {
    Leading = false;
    Revoking.clear();
}

namespace {
constexpr std::string_view CompactedReason = "etcdserver: mvcc: required revision has been compacted";
// Events per frame stop growing past this many encoded bytes; a frame holds
// at least one event.
constexpr size_t WatchFrameBytes = 1 << 20;

NKvOps::TKeyValue EventKv(const std::string& key, const TKv::TRecord& record) {
    return NKvOps::TKeyValue{key, *record.Value, record.CreateRevision, record.ModRevision, record.Version,
                             record.Lease};
}

size_t EventBytes(const std::string& key, const std::optional<TKv::TRecord>& record,
                  const std::optional<TKv::TRecord>& prev) {
    return 64 + 2 * key.size() + (record ? record->Value->size() : 0) + (prev ? prev->Value->size() : 0);
}
}

void TKv::SetWatchHistoryLimits(size_t maxEvents, uint64_t maxBytes) {
    if (!maxEvents) throw std::invalid_argument("KV watch history needs room for an event");
    MaxHistoryEvents = maxEvents;
    MaxHistoryBytes = maxBytes;
}

bool TKv::Deliver(TWatch& watch, uint64_t revision, THistoryIterator first, THistoryIterator last) {
    const auto& request = watch.Request;
    NKvOps::TWatchResponse response{.Revision = revision};
    size_t bytes = 0;
    const auto flush = [&] {
        if (response.Events.empty()) return true;
        watch.Sent = true;
        const auto data = NKvOps::EncodeWatchResponse(response);
        response.Events.clear();
        bytes = 0;
        return watch.Stream->Push(data, revision);
    };
    for (auto event = first; event != last; ++event) {
        if (event->Revision < request.StartRevision) continue;  // A start in the future.
        if (!NKvOps::InRange(event->Key, request.Key, request.RangeEnd)) continue;
        if (event->Record ? request.NoPut : request.NoDelete) continue;
        NKvOps::TWatchEvent item;
        if (event->Record) {
            item.Kv = EventKv(event->Key, *event->Record);
        } else {
            item.Type = NKvOps::TWatchEvent::EType::Delete;
            item.Kv.Key = event->Key;
            item.Kv.ModRevision = event->Revision;
        }
        if (request.PrevKv && event->Prev) item.PrevKv = EventKv(event->Key, *event->Prev);
        const auto size = NKvOps::EncodedEventBytes(item);
        if (bytes && bytes + size > WatchFrameBytes && !flush()) return false;
        bytes += size;
        response.Events.push_back(std::move(item));
    }
    return flush();
}

void TKv::PublishEvents(uint64_t index, std::vector<TEvent> events) {
    if (events.empty()) return;
    Revision = index;
    try {
        for (auto& event : events) {
            HistoryBytes += EventBytes(event.Key, event.Record, event.Prev);
            History.push_back(std::move(event));
        }
    } catch (const std::bad_alloc&) {
        ResetHistory(index, std::string(CompactedReason));
        return;
    }
    const auto fresh = History.cend() - THistoryIterator::difference_type(events.size());
    std::vector<const TPushStream*> failed;
    for (auto& [stream, watch] : Watches) {
        if (!Deliver(watch, index, fresh, History.cend())) failed.push_back(stream);
    }
    for (auto* stream : failed) Watches.erase(stream);
    // Whole revisions leave the history, oldest first.
    while (!History.empty() && (History.size() > MaxHistoryEvents || HistoryBytes > MaxHistoryBytes)) {
        const auto revision = History.front().Revision;
        while (!History.empty() && History.front().Revision == revision) {
            const auto& event = History.front();
            HistoryBytes -= EventBytes(event.Key, event.Record, event.Prev);
            History.pop_front();
        }
        CompactRevision = revision;
    }
}

void TKv::ResetHistory(uint64_t index, const std::string& reason) {
    History.clear();
    HistoryBytes = 0;
    CompactRevision = index;
    auto watches = std::move(Watches);
    Watches.clear();
    for (auto& [stream, watch] : watches) {
        watch.Stream->End(TCommandResponse::StreamEnded, NKvOps::EncodeWatchResponse({
            .Revision = index, .Canceled = true, .CompactRevision = index, .CancelReason = reason}), index);
    }
}

void TKv::OnStreamRequest(TMessageHolder<TCommandRequest> request, const std::shared_ptr<TPushStream>& stream,
        bool opened) {
    const std::string_view payload(request->Data, request->Len - sizeof(TCommandRequest));
    if (NKvOps::ExtendedReadKind(payload) != NKvOps::EKind::Watch) throw TMessageError("Not a watch request");
    auto watchRequest = NKvOps::DecodeWatchPayload(payload);
    using EAction = NKvOps::TWatchRequest::EAction;
    // Frames carry the store's revision; streams are ordered by the index.
    const auto current = Revision;
    const auto applied = LastAppliedIndex;
    auto watch = Watches.find(stream.get());
    if (watchRequest.Action != EAction::Create) {
        if (watch == Watches.end()) throw TMessageError("watch: no such watch");
        if (watchRequest.Action == EAction::Progress) {
            watch->second.Sent = true;
            stream->Push(NKvOps::EncodeWatchResponse({.Revision = current}), applied);
        } else {
            Watches.erase(watch);
            stream->End(TCommandResponse::StreamEnded,
                NKvOps::EncodeWatchResponse({.Revision = current, .Canceled = true}), applied);
        }
        return;
    }
    if (!opened) throw TMessageError("watch: the watch already exists");
    const auto start = watchRequest.StartRevision;
    if (start && start <= CompactRevision) {
        stream->End(TCommandResponse::StreamEnded, NKvOps::EncodeWatchResponse({
            .Revision = current, .Created = true, .Canceled = true, .CompactRevision = CompactRevision,
            .CancelReason = std::string(CompactedReason)}), applied);
        return;
    }
    if (!stream->Push(NKvOps::EncodeWatchResponse({.Revision = current, .Created = true}), applied)) return;
    TWatch fresh{std::move(watchRequest), stream};
    // Catch up from history, one revision at a time.
    if (start && start <= current) {
        auto it = std::lower_bound(History.cbegin(), History.cend(), start,
            [](const TEvent& event, uint64_t revision) { return event.Revision < revision; });
        while (it != History.cend()) {
            auto end = it;
            while (end != History.cend() && end->Revision == it->Revision) ++end;
            if (!Deliver(fresh, current, it, end)) return;
            it = end;
        }
    }
    Watches.insert_or_assign(stream.get(), std::move(fresh));
}

void TKv::OnStreamClosed(const std::shared_ptr<TPushStream>& stream) {
    Watches.erase(stream.get());
}

void TKv::NotifyWatchProgress() {
    std::vector<const TPushStream*> failed;
    for (auto& [stream, watch] : Watches) {
        if (watch.Request.ProgressNotify && !watch.Sent &&
                !watch.Stream->Push(NKvOps::EncodeWatchResponse({.Revision = Revision}), LastAppliedIndex))
            failed.push_back(stream);
        watch.Sent = false;
    }
    for (auto* stream : failed) Watches.erase(stream);
}

uint32_t TKv::HashKeys() const {
    // FNV-1a over length-prefixed fields, so no two stores share an input.
    uint32_t hash = 2166136261u;
    auto bytes = [&](const void* data, size_t size) {
        for (size_t i = 0; i < size; ++i) {
            hash ^= static_cast<const unsigned char*>(data)[i];
            hash *= 16777619u;
        }
    };
    auto number = [&](uint64_t value) {
        unsigned char little[8];
        for (int i = 0; i < 8; ++i) little[i] = static_cast<unsigned char>(value >> (8 * i));
        bytes(little, sizeof(little));
    };
    auto text = [&](std::string_view value) { number(value.size()); bytes(value.data(), value.size()); };
    for (const auto& [key, record] : H) {
        text(key);
        text(record.Value ? std::string_view(*record.Value) : std::string_view());
        number(record.CreateRevision);
        number(record.ModRevision);
        number(record.Version);
        number(record.Lease);
    }
    return hash;
}
