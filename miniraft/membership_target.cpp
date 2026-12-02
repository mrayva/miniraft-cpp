#include "membership_target.h"
#include "snapshot_codec.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <string_view>

namespace {

[[noreturn]] void Invalid(const char* what) { throw std::invalid_argument(what); }

constexpr size_t ChecksumBytes = 4;

bool SortedDistinctIds(const std::vector<uint32_t>& ids) {
    for (size_t i = 0; i < ids.size(); ++i)
        if (!ids[i] || (i && ids[i - 1] >= ids[i])) return false;
    return true;
}

struct TReader {
    std::string_view Input;
    uint64_t Take(unsigned width) {
        if (Input.size() < width) Invalid("Truncated membership target");
        uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i)
            value |= uint64_t(static_cast<unsigned char>(Input[i])) << (8 * i);
        Input.remove_prefix(width);
        return value;
    }
    std::vector<uint32_t> Ids() {
        const auto count = Take(4);
        if (count > TMembershipTarget::MaxMembers) Invalid("Too many ids in membership target");
        std::vector<uint32_t> ids;
        ids.reserve(count);
        for (uint64_t i = 0; i < count; ++i) ids.push_back(uint32_t(Take(4)));
        return ids;
    }
};

void PutIds(std::string& bytes, const std::vector<uint32_t>& ids) {
    NSnapshotCodec::Put(bytes, ids.size(), 4);
    for (auto id : ids) NSnapshotCodec::Put(bytes, id, 4);
}

} // namespace

void ValidateMembershipTarget(const TMembershipTarget& target) {
    if (target.Voters.empty() || target.Voters.size() > TMembershipTarget::MaxMembers ||
        !SortedDistinctIds(target.Voters))
        Invalid("Membership target voters must be sorted, distinct, nonzero and nonempty");
    if (target.Endpoints.size() > TMembershipTarget::MaxMembers)
        Invalid("Too many endpoints in membership target");
    for (size_t i = 0; i < target.Endpoints.size(); ++i) {
        const auto& endpoint = target.Endpoints[i];
        if (!endpoint.Id || (i && target.Endpoints[i - 1].Id >= endpoint.Id) || endpoint.Address.empty() ||
            endpoint.Address.size() > TMembershipTarget::MaxAddressBytes)
            Invalid("Membership target endpoints must be sorted by distinct ids with nonempty bounded addresses");
    }
    if (target.Retire.size() > TMembershipTarget::MaxMembers || !SortedDistinctIds(target.Retire))
        Invalid("Membership target retired ids must be sorted, distinct and nonzero");
    for (auto id : target.Retire)
        if (std::binary_search(target.Voters.begin(), target.Voters.end(), id))
            Invalid("A membership target cannot retire one of its voters");
}

std::string EncodeMembershipTarget(const TMembershipTarget& target) {
    ValidateMembershipTarget(target);
    std::string bytes;
    NSnapshotCodec::Put(bytes, target.ExpectedConfigurationIndex
        ? TMembershipTarget::VersionWithExpectation : TMembershipTarget::Version, 4);
    if (target.ExpectedConfigurationIndex) NSnapshotCodec::Put(bytes, *target.ExpectedConfigurationIndex, 8);
    PutIds(bytes, target.Voters);
    NSnapshotCodec::Put(bytes, target.Endpoints.size(), 4);
    for (const auto& endpoint : target.Endpoints) {
        NSnapshotCodec::Put(bytes, endpoint.Id, 4);
        NSnapshotCodec::Put(bytes, endpoint.Address.size(), 4);
        bytes += endpoint.Address;
    }
    PutIds(bytes, target.Retire);
    NSnapshotCodec::Put(bytes, NSnapshotCodec::Checksum(bytes), 4);
    return bytes;
}

TMembershipTarget DecodeMembershipTarget(std::string_view bytes) {
    if (bytes.size() < 4 + ChecksumBytes) Invalid("Truncated membership target");
    const auto body = bytes.substr(0, bytes.size() - ChecksumBytes);
    TReader checksum{bytes.substr(body.size())};
    if (NSnapshotCodec::Checksum(body) != checksum.Take(4)) Invalid("Membership target checksum mismatch");

    TReader reader{body};
    const auto version = reader.Take(4);
    if (version != TMembershipTarget::Version && version != TMembershipTarget::VersionWithExpectation)
        Invalid("Unknown membership target version");
    TMembershipTarget target;
    if (version == TMembershipTarget::VersionWithExpectation) target.ExpectedConfigurationIndex = reader.Take(8);
    target.Voters = reader.Ids();
    const auto endpoints = reader.Take(4);
    if (endpoints > TMembershipTarget::MaxMembers) Invalid("Too many endpoints in membership target");
    for (uint64_t i = 0; i < endpoints; ++i) {
        TMembershipEndpoint endpoint;
        endpoint.Id = uint32_t(reader.Take(4));
        const auto size = reader.Take(4);
        if (size > TMembershipTarget::MaxAddressBytes || reader.Input.size() < size)
            Invalid("Invalid membership target address");
        endpoint.Address.assign(reader.Input.substr(0, size));
        reader.Input.remove_prefix(size);
        target.Endpoints.push_back(std::move(endpoint));
    }
    target.Retire = reader.Ids();
    if (!reader.Input.empty()) Invalid("Trailing bytes in membership target");
    ValidateMembershipTarget(target);
    return target;
}

TMessageHolder<TLogEntry> EncodeMembershipTargetLogEntry(const TMembershipTarget& target, uint64_t term) {
    if (!term) Invalid("Membership target entry needs a term");
    const auto bytes = EncodeMembershipTarget(target);
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + bytes.size());
    entry->Term = term;
    entry->Flags = TLogEntry::EMembershipTarget;
    memcpy(entry->Data, bytes.data(), bytes.size());
    return entry;
}

TMembershipTarget DecodeMembershipTargetLogEntry(TMessageHolder<TLogEntry> entry) {
    if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
        entry->Len < sizeof(TLogEntry) + 4 + ChecksumBytes || entry.PayloadSize ||
        !entry->Term || entry->Flags != TLogEntry::EMembershipTarget)
        Invalid("Invalid membership target log entry");
    return DecodeMembershipTarget(std::string_view(entry->Data, entry->Len - sizeof(TLogEntry)));
}

namespace {
constexpr std::string_view CommittedMagic = "MRFTMT01";
}

std::string EncodeCommittedMembershipTarget(uint64_t index, const TMembershipTarget& target) {
    if (!index) Invalid("A committed membership target needs an index");
    std::string bytes(CommittedMagic);
    NSnapshotCodec::Put(bytes, index, 8);
    return bytes + EncodeMembershipTarget(target);
}

std::pair<uint64_t, TMembershipTarget> DecodeCommittedMembershipTarget(std::string_view bytes) {
    if (bytes.size() < CommittedMagic.size() + 8 || bytes.substr(0, CommittedMagic.size()) != CommittedMagic)
        Invalid("Not a saved membership target");
    TReader reader{bytes.substr(CommittedMagic.size(), 8)};
    const auto index = reader.Take(8);
    if (!index) Invalid("Saved membership target without an index");
    return {index, DecodeMembershipTarget(bytes.substr(CommittedMagic.size() + 8))};
}
