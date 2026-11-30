#include "compaction_certificate.h"

#include "snapshot.h"
#include "snapshot_codec.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

constexpr size_t HeaderBytes = 4 + 8 + 8 + 8 + 4;
constexpr size_t VoterBytes = 4 + 4 + 8;
constexpr size_t ChecksumBytes = 4;
constexpr uint32_t InstallSnapshotBit = 1u << 0;
constexpr uint32_t ApplicationSnapshotInstallBit = 1u << 1;
constexpr uint32_t IdempotentLogEntriesBit = 1u << 2;
constexpr uint32_t IdempotencyControlEntriesBit = 1u << 3;
constexpr uint32_t KnownVoterBits = InstallSnapshotBit | ApplicationSnapshotInstallBit |
    IdempotentLogEntriesBit | IdempotencyControlEntriesBit;

[[noreturn]] void Invalid(const char* message) {
    throw std::invalid_argument(message);
}

void Put(std::string& out, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) out.push_back(char((value >> (8 * i)) & 0xffu));
}

struct TReader {
    std::string_view Input;
    uint64_t Take(unsigned width) {
        if (Input.size() < width) Invalid("Truncated compaction certificate");
        uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i)
            value |= uint64_t(static_cast<unsigned char>(Input[i])) << (8 * i);
        Input.remove_prefix(width);
        return value;
    }
};

void Validate(const TCompactionCertificate& certificate, uint64_t term) {
    if ((certificate.ConfigurationIndex == 0) != (certificate.ConfigurationTerm == 0) ||
        !certificate.ObservedTerm || certificate.ObservedTerm > term ||
        certificate.ConfigurationTerm > certificate.ObservedTerm ||
        certificate.Voters.empty() || certificate.Voters.size() > TSnapshot::MaxVoters)
        Invalid("Invalid compaction certificate");
    uint32_t previous = 0;
    for (const auto& voter : certificate.Voters) {
        if (!voter.Id || voter.Id <= previous || voter.MaxSnapshotBytes > TSnapshot::MaxStreamedBytes ||
            (voter.IdempotencyControlEntries && !voter.IdempotentLogEntries))
            Invalid("Invalid compaction certificate voter");
        previous = voter.Id;
    }
}

} // namespace

const TCompactionCertificateVoter* TCompactionCertificate::Find(uint32_t id) const {
    const auto it = std::lower_bound(Voters.begin(), Voters.end(), id,
        [](const auto& voter, uint32_t value) { return voter.Id < value; });
    return it != Voters.end() && it->Id == id ? &*it : nullptr;
}

TMessageHolder<TLogEntry> EncodeCompactionCertificateLogEntry(
        const TCompactionCertificate& certificate, uint64_t term) {
    Validate(certificate, term);
    std::string bytes;
    bytes.reserve(HeaderBytes + certificate.Voters.size() * VoterBytes + ChecksumBytes);
    Put(bytes, TCompactionCertificate::Version, 4);
    Put(bytes, certificate.ConfigurationIndex, 8);
    Put(bytes, certificate.ConfigurationTerm, 8);
    Put(bytes, certificate.ObservedTerm, 8);
    Put(bytes, certificate.Voters.size(), 4);
    for (const auto& voter : certificate.Voters) {
        Put(bytes, voter.Id, 4);
        Put(bytes, (voter.InstallSnapshot ? InstallSnapshotBit : 0u) |
            (voter.ApplicationSnapshotInstall ? ApplicationSnapshotInstallBit : 0u) |
            (voter.IdempotentLogEntries ? IdempotentLogEntriesBit : 0u) |
            (voter.IdempotencyControlEntries ? IdempotencyControlEntriesBit : 0u), 4);
        Put(bytes, voter.MaxSnapshotBytes, 8);
    }
    Put(bytes, NSnapshotCodec::Checksum(bytes), 4);

    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + bytes.size());
    entry->Term = term;
    entry->Flags = TLogEntry::ECompactionCertificate;
    memcpy(entry->Data, bytes.data(), bytes.size());
    return entry;
}

TCompactionCertificate DecodeCompactionCertificateLogEntry(TMessageHolder<TLogEntry> entry) {
    if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
        entry->Len < sizeof(TLogEntry) + HeaderBytes + ChecksumBytes || entry.PayloadSize ||
        !entry->Term || entry->Flags != TLogEntry::ECompactionCertificate)
        Invalid("Invalid compaction certificate log entry");
    const std::string_view bytes(entry->Data, entry->Len - sizeof(TLogEntry));
    const auto body = bytes.substr(0, bytes.size() - ChecksumBytes);
    TReader checksum{bytes.substr(body.size())};
    if (NSnapshotCodec::Checksum(body) != checksum.Take(4))
        Invalid("Compaction certificate checksum mismatch");

    TReader reader{body};
    if (reader.Take(4) != TCompactionCertificate::Version)
        Invalid("Unknown compaction certificate version");
    TCompactionCertificate certificate;
    certificate.ConfigurationIndex = reader.Take(8);
    certificate.ConfigurationTerm = reader.Take(8);
    certificate.ObservedTerm = reader.Take(8);
    const auto count = reader.Take(4);
    if (!count || count > TSnapshot::MaxVoters || reader.Input.size() != count * VoterBytes)
        Invalid("Invalid compaction certificate voter count");
    certificate.Voters.reserve(size_t(count));
    for (uint64_t i = 0; i < count; ++i) {
        TCompactionCertificateVoter voter;
        voter.Id = uint32_t(reader.Take(4));
        const auto flags = reader.Take(4);
        if (flags & ~uint64_t(KnownVoterBits))
            Invalid("Unknown compaction certificate voter flags");
        voter.InstallSnapshot = flags & InstallSnapshotBit;
        voter.ApplicationSnapshotInstall = flags & ApplicationSnapshotInstallBit;
        voter.IdempotentLogEntries = flags & IdempotentLogEntriesBit;
        voter.IdempotencyControlEntries = flags & IdempotencyControlEntriesBit;
        voter.MaxSnapshotBytes = reader.Take(8);
        certificate.Voters.push_back(voter);
    }
    Validate(certificate, entry->Term);
    return certificate;
}

static_assert(MaxSnapshotCompactionCertificateBytes ==
    4 + 8 + 8 + 4 + HeaderBytes + TSnapshot::MaxVoters * VoterBytes + ChecksumBytes);

void ValidateSnapshotCompactionCertificate(const TSnapshotCompactionCertificate& certificate,
        uint64_t snapshotIndex, uint64_t snapshotTerm) {
    if (!certificate.Index || certificate.Index > snapshotIndex || !certificate.Entry.HasValidExtent() ||
        certificate.Entry->Term > snapshotTerm)
        Invalid("Invalid snapshot compaction certificate");
    (void)DecodeCompactionCertificateLogEntry(certificate.Entry);
}

void AppendSnapshotCompactionCertificate(std::string& out,
        const std::optional<TSnapshotCompactionCertificate>& certificate) {
    Put(out, certificate.has_value(), 4);
    if (!certificate) return;
    const auto& entry = certificate->Entry;
    const auto payload = entry->Len - sizeof(TLogEntry);
    Put(out, certificate->Index, 8);
    Put(out, entry->Term, 8);
    Put(out, payload, 4);
    out.append(entry->Data, payload);
}

std::optional<TSnapshotCompactionCertificate> TakeSnapshotCompactionCertificate(std::string_view& input) {
    try {
        TReader reader{input};
        const auto present = reader.Take(4);
        if (present > 1) Invalid("Invalid snapshot compaction certificate marker");
        std::optional<TSnapshotCompactionCertificate> certificate;
        if (present) {
            certificate.emplace();
            certificate->Index = reader.Take(8);
            const auto term = reader.Take(8);
            const auto payload = reader.Take(4);
            if (payload > reader.Input.size() || payload > TSnapshot::MaxVoters * VoterBytes + HeaderBytes + ChecksumBytes)
                Invalid("Truncated snapshot compaction certificate");
            certificate->Entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + size_t(payload));
            certificate->Entry->Term = term;
            certificate->Entry->Flags = TLogEntry::ECompactionCertificate;
            memcpy(certificate->Entry->Data, reader.Input.data(), size_t(payload));
            reader.Input.remove_prefix(size_t(payload));
            (void)DecodeCompactionCertificateLogEntry(certificate->Entry);
        }
        input = reader.Input;
        return certificate;
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error(error.what());
    }
}
