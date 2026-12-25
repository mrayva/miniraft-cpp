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
// (uint32 each), the key and the value; values are not empty. MRKV0002, the
// one written, puts the key's create and mod revisions, version and lease
// (uint64 each) after the two lengths and allows empty values. Records are
// in strictly increasing key order in both.
constexpr std::string_view LegacyMagic = "MRKV0001";
constexpr std::string_view Magic = "MRKV0002";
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
TKv::TEntries DecodeKvSnapshot(TReaderType& reader, uint64_t size, uint64_t index) {
    const auto magic = reader.ReadString(8);
    const bool legacy = magic == LegacyMagic;
    if (!legacy && magic != Magic) throw std::runtime_error("Unknown KV snapshot format");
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
        previous = key;
        candidate.emplace_hint(candidate.end(), std::move(key), std::move(record));
    }
    if (reader.Remaining()) throw std::runtime_error("Trailing KV snapshot bytes");
    return candidate;
}

class TSourceSnapshotReader : public TSnapshotSourceReader {
public:
    using TSnapshotSourceReader::TSnapshotSourceReader;
    uint64_t Remaining() const { return Size() - Offset(); }
};

TKv::TEntries DecodeKvSnapshotSource(const TSnapshotDataSource& source, uint64_t index, uint64_t currentIndex) {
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
        if (NKvOps::IsExtendedWrite(payload)) { (void)NKvOps::DecodeTxnPayload(payload); return; }
        auto write = message.Cast<TWriteKv>();
        ValidatePayloadRange(message, write->TKvEntry::Data, uint64_t(write->KeySize) + write->ValSize);
    } else {
        if (NKvOps::IsExtendedRead(payload)) { (void)NKvOps::DecodeRangePayload(payload); return; }
        auto read = message.Cast<TReadKv>();
        ValidatePayloadRange(message, read->Data, read->KeySize);
    }
}

NKvOps::TRangeResult TKv::Range(const NKvOps::TRangeOp& range) const {
    if (range.Revision > LastAppliedIndex)
        throw TMessageError("etcdserver: mvcc: required revision is a future revision");
    if (range.Revision && range.Revision < LastAppliedIndex)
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
    if (message->Len >= sizeof(TCommandRequest) && NKvOps::IsExtendedRead(CommandPayload(message))) {
        const auto data = NKvOps::EncodeRangeResult(Range(NKvOps::DecodeRangePayload(CommandPayload(message))));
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
}

NKvOps::TTxnResult TKv::ApplyTxn(const NKvOps::TTxn& txn, uint64_t index, std::string* encoded) {
    TTxnView view(H);
    NKvOps::TTxnResult result;
    result.Succeeded = true;
    for (const auto& compare : txn.Compares) {
        bool any = false, holds = true;
        view.Scan(compare.Key, compare.RangeEnd, [&](std::string_view, const TRecord& record) {
            any = true;
            holds = holds && Holds(compare, &record);
        });
        if (!(any ? holds : Holds(compare, nullptr))) { result.Succeeded = false; break; }
    }
    for (const auto& op : result.Succeeded ? txn.Success : txn.Failure) {
        if (const auto* range = std::get_if<NKvOps::TRangeOp>(&op)) {
            if (range->Revision) throw TMessageError("etcdserver: a range in a txn reads the current revision");
            NKvOps::TRangeResult item;
            view.Scan(range->Key, range->RangeEnd, [&](std::string_view key, const TRecord& record) {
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
            TRecord record;
            record.Value = put->IgnoreValue ? existing->Value : std::make_shared<const std::string>(put->Value);
            record.Lease = put->IgnoreLease ? existing->Lease : put->Lease;
            record.CreateRevision = existing ? existing->CreateRevision : index;
            record.ModRevision = index;
            record.Version = existing ? existing->Version + 1 : 1;
            NKvOps::TPutResult item;
            if (put->PrevKv && existing) item.PrevKv = ToKeyValue(put->Key, *existing);
            view.Set(put->Key, std::move(record));
            result.Results.emplace_back(std::move(item));
        } else {
            const auto& remove = std::get<NKvOps::TDeleteOp>(op);
            NKvOps::TDeleteResult item;
            std::vector<std::string> keys;
            view.Scan(remove.Key, remove.RangeEnd, [&](std::string_view key, const TRecord& record) {
                keys.emplace_back(key);
                if (remove.PrevKv) item.PrevKvs.push_back(ToKeyValue(key, record));
            });
            for (const auto& key : keys) view.Set(key, std::nullopt);
            item.Deleted = keys.size();
            result.Results.emplace_back(std::move(item));
        }
    }
    auto data = NKvOps::EncodeTxnResult(result);
    CheckResponseSize(data.size());

    // Everything that allocates is done: the new keys' nodes are built in a
    // map of their own, then moved into H without allocating, so H changes
    // completely or not at all.
    TEntries added;
    for (const auto& [key, change] : view.GetChanges()) {
        if (change && !H.contains(key)) added.emplace_hint(added.end(), key, *change);
    }
    for (const auto& [key, change] : view.GetChanges()) {
        if (!change) {
            if (auto it = H.find(key); it != H.end()) H.erase(it);
        } else if (auto it = H.find(key); it != H.end()) {
            it->second = *change;
        } else {
            H.insert(added.extract(key));
        }
    }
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
            (void)ApplyTxn(NKvOps::DecodeTxnPayload(payload), index, &data);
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
    if (entry.ValSize) {
        auto it = H.find(k);
        TRecord record;
        record.Value = std::make_shared<const std::string>(data + entry.KeySize, entry.ValSize);
        record.ModRevision = index;
        if (it != H.end()) {
            record.CreateRevision = it->second.CreateRevision;
            record.Version = it->second.Version + 1;
            record.Lease = it->second.Lease;
            it->second = std::move(record);
        } else {
            record.CreateRevision = index;
            record.Version = 1;
            H.emplace(std::string(k), std::move(record));
        }
    } else if (auto it = H.find(k); it != H.end()) {
        H.erase(it);
    }
    LastAppliedIndex = index;
    return {};
}

TMessageHolder<TLogEntry> TKv::Prepare(TMessageHolder<TCommandRequest> command) {
    if (command->Len >= sizeof(TCommandRequest) && NKvOps::IsExtendedWrite(CommandPayload(command))) {
        (void)NKvOps::DecodeTxnPayload(CommandPayload(command));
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
    Append(bytes, Magic);
    Put(bytes, H.size(), 8);
    for (const auto& [key, record] : H) {
        const auto header = RecordHeader(key.size(), record);
        Append(bytes, std::string_view(header.data(), header.size()));
        Append(bytes, key);
        Append(bytes, *record.Value);
    }
    if (bytes.size() != encodedSize) throw std::logic_error("KV snapshot size calculation mismatch");
    return bytes;
}

void TKv::WriteSnapshot(uint64_t index, ISnapshotSink& sink) const {
    if (index != LastAppliedIndex) throw std::logic_error("KV snapshot writer index mismatch");
    (void)SnapshotSizeUpperBound();
    std::string header(Magic);
    NSnapshotCodec::Put(header, H.size(), 8);
    sink.Write(std::span<const char>(header.data(), header.size()));
    for (const auto& [key, record] : H) {
        sink.Write(RecordHeader(key.size(), record));
        sink.Write(std::span<const char>(key.data(), key.size()));
        sink.Write(std::span<const char>(record.Value->data(), record.Value->size()));
    }
}

namespace {
// A frozen KV image in the MRKV0002 encoding: the keys in order, with the
// records they had at capture. Values are shared with the live map and never
// change (a write replaces the map's pointer), so the image stays fixed while
// the map moves on.
class TFrozenKvSource final : public ISnapshotSource, public ISnapshotSourceHeapUsage,
        public ISnapshotSourceRetainable {
public:
    using TEntry = std::pair<std::string, TKv::TRecord>;

    explicit TFrozenKvSource(std::vector<TEntry> entries)
        : Entries(std::move(entries)) {
        Header = std::string(Magic);
        NSnapshotCodec::Put(Header, Entries.size(), 8);
        Starts.reserve(Entries.size());
        uint64_t offset = Header.size();
        for (const auto& [key, record] : Entries) {
            Starts.push_back(offset);
            offset += RecordHeaderBytes + key.size() + record.Value->size();
        }
        Total = offset;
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
        return written;
    }

private:
    std::vector<TEntry> Entries;
    std::vector<uint64_t> Starts;
    std::string Header;
    uint64_t Total = 0;
};
}

std::shared_ptr<const ISnapshotSource> TStreamingKv::OpenSnapshotSource(uint64_t index) const {
    if (!RetainedSnapshotSources) return {};
    if (index != LastAppliedIndex) throw std::logic_error("KV snapshot source index mismatch");
    (void)SnapshotSizeUpperBound();  // Checks the field limits.
    std::vector<TFrozenKvSource::TEntry> entries(Entries().begin(), Entries().end());
    return std::make_shared<TFrozenKvSource>(std::move(entries));
}

void TKv::LoadSnapshot(std::string_view bytes, uint64_t index) {
    if (!index || index > uint64_t(INT64_MAX) || index < LastAppliedIndex || bytes.size() > TSnapshot::MaxBytes ||
        bytes.size() < HeaderBytes)
        throw std::runtime_error("Invalid KV snapshot progress/size");
    TStringSnapshotReader reader(bytes);
    auto candidate = DecodeKvSnapshot(reader, bytes.size(), index);
    H.swap(candidate);
    LastAppliedIndex = index;
}

void TKv::InstallSnapshotEntries(TEntries&& entries, uint64_t index) {
    H.swap(entries);
    LastAppliedIndex = index;
}

struct TStreamingKv::TInstallation final : IStagedSnapshotInstallation {
    TStreamingKv& Application;
    TEntries Entries;
    uint64_t Index;
    uint64_t ExpectedCurrentIndex;

    TInstallation(TStreamingKv& application, TEntries entries, uint64_t index)
        : Application(application), Entries(std::move(entries)), Index(index),
          ExpectedCurrentIndex(application.LastAppliedIndex) { }

    void Install() override {
        if (Application.LastAppliedIndex != ExpectedCurrentIndex)
            throw std::logic_error("KV application advanced after snapshot preparation");
        Application.InstallSnapshotEntries(std::move(Entries), Index);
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

