#pragma once

// A replicated membership target (docs/membership-admin-api-design.md): the
// voter set the cluster should converge to, endpoints for nodes it adds, and
// ids whose endpoints replicas drop once a stable configuration without them
// commits. It is Raft metadata in a control log entry, never reaches the
// application, and changes no quorum by itself: the leader reconciles towards
// the newest committed target through the ordinary joint-consensus calls.

#include "messages.h"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

struct TMembershipEndpoint {
    uint32_t Id = 0;
    std::string Address;  // Opaque to Raft; the server's endpoint factory reads it.
    bool operator==(const TMembershipEndpoint&) const = default;
};

struct TMembershipTarget {
    static constexpr uint32_t Version = 1;
    // Written only with ExpectedConfigurationIndex, so other targets keep
    // their version 1 bytes.
    static constexpr uint32_t VersionWithExpectation = 2;
    static constexpr size_t MaxMembers = 1024;
    static constexpr size_t MaxAddressBytes = 256;
    std::vector<uint32_t> Voters;               // Sorted, distinct, nonzero, nonempty.
    std::vector<TMembershipEndpoint> Endpoints; // Sorted by id, distinct.
    std::vector<uint32_t> Retire;               // Sorted, distinct, disjoint from Voters.
    // Compare-and-set for admin requests: the leader refuses the target
    // unless its committed configuration entry has this index (0 for the
    // bootstrap configuration). Not kept in the log entry.
    std::optional<uint64_t> ExpectedConfigurationIndex;
    bool operator==(const TMembershipTarget&) const = default;
};

// Throws std::invalid_argument for a target that breaks the rules above.
void ValidateMembershipTarget(const TMembershipTarget& target);
// The checksummed payload alone, as membership admin requests carry it.
std::string EncodeMembershipTarget(const TMembershipTarget& target);
TMembershipTarget DecodeMembershipTarget(std::string_view bytes);
TMessageHolder<TLogEntry> EncodeMembershipTargetLogEntry(const TMembershipTarget& target, uint64_t term);
// A committed target with its log index, as a server saves it across restarts.
std::string EncodeCommittedMembershipTarget(uint64_t index, const TMembershipTarget& target);
std::pair<uint64_t, TMembershipTarget> DecodeCommittedMembershipTarget(std::string_view bytes);
// Throws std::invalid_argument for a malformed or corrupted entry.
TMembershipTarget DecodeMembershipTargetLogEntry(TMessageHolder<TLogEntry> entry);
