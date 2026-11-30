#pragma once

#include "messages.h"

#include <cstdint>
#include <vector>

// Snapshot-install capabilities that a leader observed directly from every
// voter of one committed stable configuration in one term. Committed to the
// log so that later leaders can compact while such a voter is unreachable;
// see docs/compaction-certificate-design.md.
struct TCompactionCertificateVoter {
    uint32_t Id = 0;
    bool InstallSnapshot = false;
    bool ApplicationSnapshotInstall = false;
    uint64_t MaxSnapshotBytes = 0;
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
