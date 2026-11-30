#pragma once

#include "messages.h"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

// Snapshot-install and idempotent-entry capabilities that a leader observed
// directly from every voter of one committed stable configuration in one term.
// Committed to the log so that later leaders can compact, and append idempotent
// entries, while such a voter is unreachable; see
// docs/compaction-certificate-design.md.
struct TCompactionCertificateVoter {
    uint32_t Id = 0;
    bool InstallSnapshot = false;
    bool ApplicationSnapshotInstall = false;
    uint64_t MaxSnapshotBytes = 0;
    // Older certificates carry neither bit, which reads as "not observed".
    bool IdempotentLogEntries = false;
    bool IdempotencyControlEntries = false;
    bool operator==(const TCompactionCertificateVoter&) const = default;
};

struct TCompactionCertificate {
    static constexpr uint32_t Version = 1;
    // The committed stable configuration it describes; zero for the initial
    // voter set.
    uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
    // The leader term in which the facts were observed. Copies carried forward
    // keep it, so they do not extend the certificate's life.
    uint64_t ObservedTerm = 0;
    // Strictly increasing by Id.
    std::vector<TCompactionCertificateVoter> Voters;

    const TCompactionCertificateVoter* Find(uint32_t id) const;
    bool operator==(const TCompactionCertificate&) const = default;
};

// Throws std::invalid_argument for a certificate which is not well formed, or
// whose ObservedTerm is later than the entry term.
TMessageHolder<TLogEntry> EncodeCompactionCertificateLogEntry(
    const TCompactionCertificate& certificate, uint64_t term);
TCompactionCertificate DecodeCompactionCertificateLogEntry(TMessageHolder<TLogEntry> entry);

// The newest committed certificate entry at or below a snapshot's index. Storage
// persists it atomically with the snapshot boundary, so that a node which
// compacted past it still has it after a restart.
struct TSnapshotCompactionCertificate {
    uint64_t Index = 0;
    TMessageHolder<TLogEntry> Entry;
};

// Throws std::invalid_argument unless the entry is a well-formed certificate
// at an index and term no later than the snapshot boundary.
void ValidateSnapshotCompactionCertificate(const TSnapshotCompactionCertificate& certificate,
    uint64_t snapshotIndex, uint64_t snapshotTerm);
// Storage encoding: a presence marker (4 bytes), then index (8), entry term (8),
// payload length (4) and payload. Little-endian. Decoding consumes its bytes
// from the front of input and throws std::runtime_error when malformed.
inline constexpr size_t MaxSnapshotCompactionCertificateBytes =
    4 + 8 + 8 + 4 + (4 + 8 + 8 + 8 + 4) + 4096 * (4 + 4 + 8) + 4;
void AppendSnapshotCompactionCertificate(std::string& out,
    const std::optional<TSnapshotCompactionCertificate>& certificate);
std::optional<TSnapshotCompactionCertificate> TakeSnapshotCompactionCertificate(std::string_view& input);
