#include "snapshot.h"
#include <mutex>
#include "snapshot_codec.h"
#include "raft.h"
#include <algorithm>
#include <climits>
#include <cstring>
#include <exception>
#include <filesystem>
#include <system_error>
#ifdef __linux__
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace {
using namespace NSnapshotCodec;
constexpr std::string_view Magic = "MRFTS001";
constexpr std::string_view JointMagic = "MRFTS002";
constexpr std::string_view StableMagic = "MRFTS003";
constexpr std::string_view StableLineageMagic = "MRFTS004";
constexpr std::string_view JointLineageMagic = "MRFTS005";
constexpr std::string_view StableHistoryMagic = "MRFTS006";
constexpr std::string_view JointHistoryMagic = "MRFTS007";
constexpr std::string_view StableExtendedHistoryMagic = "MRFTS008";
constexpr std::string_view JointExtendedHistoryMagic = "MRFTS009";
constexpr std::string_view StableLargeHistoryMagic = "MRFTS010";
constexpr std::string_view JointLargeHistoryMagic = "MRFTS011";
constexpr std::string_view StreamedMagic = "MRFTS012";
constexpr std::string_view StreamedJointMagic = "MRFTS013";
constexpr std::string_view StreamedStableMagic = "MRFTS014";
constexpr std::string_view StreamedStableLineageMagic = "MRFTS015";
constexpr std::string_view StreamedJointLineageMagic = "MRFTS016";
constexpr std::string_view StreamedStableHistoryMagic = "MRFTS017";
constexpr std::string_view StreamedJointHistoryMagic = "MRFTS018";
constexpr std::string_view StreamedStableExtendedHistoryMagic = "MRFTS019";
constexpr std::string_view StreamedJointExtendedHistoryMagic = "MRFTS020";
constexpr std::string_view StreamedStableLargeHistoryMagic = "MRFTS021";
constexpr std::string_view StreamedJointLargeHistoryMagic = "MRFTS022";
constexpr std::string_view StreamedMagicFor(std::string_view magic) {
    if (magic == Magic) return StreamedMagic;
    if (magic == JointMagic) return StreamedJointMagic;
    if (magic == StableMagic) return StreamedStableMagic;
    if (magic == StableLineageMagic) return StreamedStableLineageMagic;
    if (magic == JointLineageMagic) return StreamedJointLineageMagic;
    if (magic == StableHistoryMagic) return StreamedStableHistoryMagic;
    if (magic == JointHistoryMagic) return StreamedJointHistoryMagic;
    if (magic == StableExtendedHistoryMagic) return StreamedStableExtendedHistoryMagic;
    if (magic == JointExtendedHistoryMagic) return StreamedJointExtendedHistoryMagic;
    if (magic == StableLargeHistoryMagic) return StreamedStableLargeHistoryMagic;
    if (magic == JointLargeHistoryMagic) return StreamedJointLargeHistoryMagic;
    return {};
}
constexpr std::string_view BaseMagicFor(std::string_view magic) {
    if (magic == StreamedMagic) return Magic;
    if (magic == StreamedJointMagic) return JointMagic;
    if (magic == StreamedStableMagic) return StableMagic;
    if (magic == StreamedStableLineageMagic) return StableLineageMagic;
    if (magic == StreamedJointLineageMagic) return JointLineageMagic;
    if (magic == StreamedStableHistoryMagic) return StableHistoryMagic;
    if (magic == StreamedJointHistoryMagic) return JointHistoryMagic;
    if (magic == StreamedStableExtendedHistoryMagic) return StableExtendedHistoryMagic;
    if (magic == StreamedJointExtendedHistoryMagic) return JointExtendedHistoryMagic;
    if (magic == StreamedStableLargeHistoryMagic) return StableLargeHistoryMagic;
    if (magic == StreamedJointLargeHistoryMagic) return JointLargeHistoryMagic;
    return magic;
}
constexpr bool IsStreamedMagic(std::string_view magic) {
    return magic.size() == 8 && BaseMagicFor(magic) != magic;
}
void Validate(const TSnapshot& snapshot, size_t dataSize) {
    size_t historyBytes = snapshot.ConfigurationTransitions.empty() ? 0 : 4;
    for (const auto& transition : snapshot.ConfigurationTransitions) {
        if (transition.OldVoters.size() > TSnapshot::MaxVoters ||
            transition.NewVoters.size() > TSnapshot::MaxVoters ||
            historyBytes > TSnapshot::MaxLargeBytes - 56 -
                4 * (transition.OldVoters.size() + transition.NewVoters.size()))
            throw std::runtime_error("Invalid snapshot configuration history size");
        historyBytes += 56 + 4 * (transition.OldVoters.size() + transition.NewVoters.size());
    }
    const size_t baseBytes = snapshot.HasStablePredecessor() ? 92 :
        snapshot.HasConfigurationLineage() ? 96 :
        snapshot.StableConfiguration ? 56 : snapshot.IsJoint() ? 60 : 40;
    const size_t voterBytes = 4 * (snapshot.Voters.size() + snapshot.JointVoters.size() +
        snapshot.PreviousVoters.size());
    if (!snapshot.Index || snapshot.Index > uint64_t(INT64_MAX) || !snapshot.Term ||
        snapshot.Voters.empty() || snapshot.Voters.size() > TSnapshot::MaxVoters ||
        snapshot.JointVoters.size() > TSnapshot::MaxVoters ||
        snapshot.PreviousVoters.size() > TSnapshot::MaxVoters ||
        snapshot.ConfigurationTransitions.size() > TSnapshot::MaxConfigurationTransitions ||
        baseBytes > TSnapshot::MaxLargeBytes || voterBytes > TSnapshot::MaxLargeBytes - baseBytes ||
        historyBytes > TSnapshot::MaxLargeBytes - baseBytes - voterBytes ||
        dataSize > TSnapshot::MaxLargeBytes - baseBytes - voterBytes - historyBytes)
        throw std::runtime_error("Invalid snapshot metadata/size");
    const auto validateVoters = [](const auto& voters) {
        uint32_t previous = 0;
        for (auto voter : voters) {
            if (voter <= previous) throw std::runtime_error("Snapshot voters must be positive, sorted and unique");
            previous = voter;
        }
    };
    validateVoters(snapshot.Voters);
    validateVoters(snapshot.PreviousVoters);
    bool hasIncompleteTransition = false;
    for (size_t i = 0; i < snapshot.ConfigurationTransitions.size(); ++i) {
        const auto& transition = snapshot.ConfigurationTransitions[i];
        validateVoters(transition.OldVoters);
        validateVoters(transition.NewVoters);
        if (transition.OldVoters.empty() || transition.NewVoters.empty() ||
            transition.OldVoters == transition.NewVoters ||
            ((transition.PreviousConfigurationIndex == 0) != (transition.PreviousConfigurationTerm == 0)) ||
            !transition.JointIndex || !transition.JointTerm ||
            transition.JointIndex <= transition.PreviousConfigurationIndex ||
            transition.JointTerm < transition.PreviousConfigurationTerm ||
            ((transition.StableIndex == 0) != (transition.StableTerm == 0)) ||
            (transition.StableIndex && (transition.StableIndex <= transition.JointIndex ||
                transition.StableTerm < transition.JointTerm)))
            throw std::runtime_error("Invalid snapshot configuration transition");
        if (i) {
            const auto& previous = snapshot.ConfigurationTransitions[i - 1];
            if (!previous.StableIndex || previous.NewVoters != transition.OldVoters ||
                previous.StableIndex != transition.PreviousConfigurationIndex ||
                previous.StableTerm != transition.PreviousConfigurationTerm ||
                transition.JointIndex <= previous.StableIndex || transition.JointTerm < previous.StableTerm)
                throw std::runtime_error("Discontinuous snapshot configuration history");
        }
        if (!transition.StableIndex) {
            if (i + 1 != snapshot.ConfigurationTransitions.size())
                throw std::runtime_error("Incomplete snapshot configuration transition is not the tail");
            hasIncompleteTransition = true;
        }
    }
    if (!snapshot.ConfigurationTransitions.empty()) {
        const auto& tail = snapshot.ConfigurationTransitions.back();
        const bool tailMatches = snapshot.StableConfiguration
            ? tail.StableIndex == snapshot.ConfigurationIndex && tail.StableTerm == snapshot.ConfigurationTerm &&
                tail.NewVoters == snapshot.Voters
            : snapshot.IsJoint() && !tail.StableIndex && tail.JointIndex == snapshot.ConfigurationIndex &&
                tail.JointTerm == snapshot.ConfigurationTerm && tail.OldVoters == snapshot.Voters &&
                tail.NewVoters == snapshot.JointVoters;
        if (!tailMatches || hasIncompleteTransition == snapshot.StableConfiguration)
            throw std::runtime_error("Snapshot configuration history does not match its active configuration");
    }
    if (snapshot.HasConfigurationLineage()) {
        const bool invalidStableLineage = snapshot.StableConfiguration &&
            (snapshot.PreviousVoters == snapshot.Voters ||
             snapshot.PreviousJointIndex <= snapshot.PreviousConfigurationIndex ||
             snapshot.ConfigurationIndex <= snapshot.PreviousJointIndex ||
             snapshot.PreviousJointTerm > snapshot.ConfigurationTerm);
        const bool invalidJointLineage = snapshot.IsJoint() &&
            (snapshot.PreviousVoters != snapshot.Voters ||
             snapshot.PreviousJointIndex != snapshot.ConfigurationIndex ||
             snapshot.PreviousJointTerm != snapshot.ConfigurationTerm);
        if (!snapshot.HasConfigurationMetadata() || invalidStableLineage || invalidJointLineage ||
            !snapshot.PreviousJointIndex || snapshot.PreviousJointIndex <= snapshot.PreviousConfigurationIndex ||
            ((snapshot.PreviousConfigurationIndex == 0) != (snapshot.PreviousConfigurationTerm == 0)) ||
            snapshot.PreviousJointTerm < snapshot.PreviousConfigurationTerm ||
            snapshot.PreviousJointIndex > snapshot.Index || !snapshot.PreviousJointTerm)
            throw std::runtime_error("Invalid snapshot configuration lineage");
        if (!snapshot.ConfigurationTransitions.empty()) {
            const auto& tail = snapshot.ConfigurationTransitions.back();
            if (tail.OldVoters != snapshot.PreviousVoters ||
                tail.PreviousConfigurationIndex != snapshot.PreviousConfigurationIndex ||
                tail.PreviousConfigurationTerm != snapshot.PreviousConfigurationTerm ||
                tail.JointIndex != snapshot.PreviousJointIndex ||
                tail.JointTerm != snapshot.PreviousJointTerm)
                throw std::runtime_error("Snapshot configuration history tail disagrees with lineage");
        }
    } else if (!snapshot.PreviousVoters.empty() || snapshot.PreviousConfigurationIndex ||
        snapshot.PreviousConfigurationTerm || snapshot.PreviousJointIndex || snapshot.PreviousJointTerm) {
        throw std::runtime_error("Incomplete snapshot configuration lineage");
    }
    if (snapshot.HasConfigurationMetadata()) {
        if ((snapshot.StableConfiguration ? !snapshot.JointVoters.empty() : snapshot.JointVoters.empty()) || !snapshot.ConfigurationIndex ||
            snapshot.ConfigurationIndex > snapshot.Index || !snapshot.ConfigurationTerm ||
            snapshot.ConfigurationTerm > snapshot.Term ||
            (snapshot.ConfigurationIndex == snapshot.Index && snapshot.ConfigurationTerm != snapshot.Term))
            throw std::runtime_error("Invalid joint snapshot configuration boundary");
        validateVoters(snapshot.JointVoters);
    }
}
void Validate(const TSnapshot& snapshot) { Validate(snapshot, snapshot.DataSize()); }
void CheckSnapshotConfigurationContinuity(const TSnapshot* current, const TSnapshot& incoming) {
    if (!current || !current->HasConfigurationMetadata()) return;
    if (!incoming.ConfigurationTransitions.empty() && !current->ConfigurationTransitions.empty()) {
        bool sameTail = true;
        const auto count = std::min(incoming.ConfigurationTransitions.size(), current->ConfigurationTransitions.size());
        for (size_t i = 0; i < count; ++i) {
            if (incoming.ConfigurationTransitions[incoming.ConfigurationTransitions.size() - count + i] !=
                current->ConfigurationTransitions[current->ConfigurationTransitions.size() - count + i]) {
                sameTail = false;
                break;
            }
        }
        if (!sameTail) {
            bool completesKnownJoint = incoming.ConfigurationTransitions.size() == current->ConfigurationTransitions.size();
            for (size_t i = 0; completesKnownJoint && i + 1 < count; ++i) {
                if (incoming.ConfigurationTransitions[incoming.ConfigurationTransitions.size() - count + i] !=
                    current->ConfigurationTransitions[current->ConfigurationTransitions.size() - count + i])
                    completesKnownJoint = false;
            }
            if (completesKnownJoint) {
                const auto& knownJoint = current->ConfigurationTransitions.back();
                const auto& stableSuccessor = incoming.ConfigurationTransitions.back();
                completesKnownJoint = !knownJoint.StableIndex && !knownJoint.StableTerm &&
                    stableSuccessor.StableIndex > knownJoint.JointIndex &&
                    stableSuccessor.StableTerm >= knownJoint.JointTerm &&
                    stableSuccessor.OldVoters == knownJoint.OldVoters &&
                    stableSuccessor.NewVoters == knownJoint.NewVoters &&
                    stableSuccessor.PreviousConfigurationIndex == knownJoint.PreviousConfigurationIndex &&
                    stableSuccessor.PreviousConfigurationTerm == knownJoint.PreviousConfigurationTerm &&
                    stableSuccessor.JointIndex == knownJoint.JointIndex &&
                    stableSuccessor.JointTerm == knownJoint.JointTerm;
            }
            if (!completesKnownJoint)
                throw std::invalid_argument("Snapshot configuration history changed");
        }
    }
    if (current->StableConfiguration) {
        if (incoming.StableConfiguration) {
            if (incoming.ConfigurationIndex != current->ConfigurationIndex ||
                incoming.ConfigurationTerm != current->ConfigurationTerm)
                throw std::invalid_argument("Stable snapshot configuration identity changed");
            if (incoming.Voters != current->Voters)
                throw std::invalid_argument("Stable snapshot voters changed without a new configuration identity");
            if (incoming.HasStablePredecessor() &&
                (!current->HasStablePredecessor() ||
                 incoming.PreviousVoters != current->PreviousVoters ||
                 incoming.PreviousConfigurationIndex != current->PreviousConfigurationIndex ||
                 incoming.PreviousConfigurationTerm != current->PreviousConfigurationTerm ||
                 incoming.PreviousJointIndex != current->PreviousJointIndex ||
                 incoming.PreviousJointTerm != current->PreviousJointTerm))
                throw std::invalid_argument("Stable snapshot predecessor lineage changed");
            return;
        }
        if (incoming.IsJoint()) {
            if (incoming.Voters != current->Voters ||
                incoming.ConfigurationIndex <= current->Index ||
                incoming.ConfigurationTerm < current->Term)
                throw std::invalid_argument("Joint snapshot does not extend the stable configuration");
            if (incoming.HasConfigurationLineage() &&
                (incoming.PreviousVoters != current->Voters ||
                 incoming.PreviousConfigurationIndex != current->ConfigurationIndex ||
                 incoming.PreviousConfigurationTerm != current->ConfigurationTerm))
                throw std::invalid_argument("Joint snapshot predecessor lineage is not continuous");
            return;
        }
        if (incoming.Voters != current->Voters)
            throw std::invalid_argument("Legacy snapshot would change the active voter set");
        return;
    }

    if (incoming.IsJoint()) {
        if (incoming.Voters != current->Voters || incoming.JointVoters != current->JointVoters ||
            incoming.ConfigurationIndex != current->ConfigurationIndex ||
            incoming.ConfigurationTerm != current->ConfigurationTerm)
            throw std::invalid_argument("Joint snapshot configuration changed without a stable successor");
        if (incoming.HasConfigurationLineage() &&
            (incoming.PreviousVoters != current->Voters ||
             incoming.PreviousJointIndex != current->ConfigurationIndex ||
             incoming.PreviousJointTerm != current->ConfigurationTerm ||
             (current->HasConfigurationLineage() &&
                (incoming.PreviousConfigurationIndex != current->PreviousConfigurationIndex ||
                 incoming.PreviousConfigurationTerm != current->PreviousConfigurationTerm))))
            throw std::invalid_argument("Joint snapshot predecessor lineage changed");
        return;
    }
    if (incoming.StableConfiguration) {
        if (incoming.Voters != current->JointVoters ||
            incoming.ConfigurationIndex <= current->Index ||
            incoming.ConfigurationTerm < current->Term)
            throw std::invalid_argument("Stable snapshot does not extend the joint configuration");
        if (incoming.HasStablePredecessor() &&
            (incoming.PreviousVoters != current->Voters ||
             incoming.PreviousJointIndex != current->ConfigurationIndex ||
             incoming.PreviousJointTerm != current->ConfigurationTerm ||
             (current->HasConfigurationLineage() &&
                (incoming.PreviousConfigurationIndex != current->PreviousConfigurationIndex ||
                 incoming.PreviousConfigurationTerm != current->PreviousConfigurationTerm))))
            throw std::invalid_argument("Stable snapshot predecessor lineage is not continuous");
        return;
    }
    throw std::invalid_argument("Legacy snapshot cannot discard joint configuration metadata");
}
bool MatchesConfiguration(const TSnapshot& snapshot, const TConfigurationHistory& committed) {
    if (!snapshot.ConfigurationTransitions.empty() && !committed.ConfigurationTransitions().empty()) {
        const auto count = std::min(snapshot.ConfigurationTransitions.size(),
            committed.ConfigurationTransitions().size());
        for (size_t i = 0; i < count; ++i) {
            if (snapshot.ConfigurationTransitions[snapshot.ConfigurationTransitions.size() - count + i] !=
                committed.ConfigurationTransitions()[committed.ConfigurationTransitions().size() - count + i])
                return false;
        }
    }
    if (committed.IsJoint()) {
        return snapshot.IsJoint() && !snapshot.StableConfiguration &&
            snapshot.Voters == committed.OldVoters() && snapshot.JointVoters == committed.NewVoters() &&
            snapshot.ConfigurationIndex == committed.ConfigurationIndex() &&
            snapshot.ConfigurationTerm == committed.ConfigurationTerm();
    }
    if (snapshot.IsJoint() || snapshot.Voters != committed.OldVoters()) return false;
    if (snapshot.StableConfiguration)
        return snapshot.ConfigurationIndex == committed.ConfigurationIndex() &&
            snapshot.ConfigurationTerm == committed.ConfigurationTerm();
    return snapshot.Index >= committed.ConfigurationIndex();
}

// Whether a configuration-bearing snapshot carries exactly the configuration
// the committed log implies at its boundary: identity, both voter sets, the
// predecessor lineage and the whole transition history. Such a snapshot needs
// no one-step continuity with the stored snapshot, which may predate several
// committed changes.
bool MatchesCommittedConfigurationExactly(const TSnapshot& snapshot,
        const TConfigurationHistory& committed) {
    if (!snapshot.HasConfigurationMetadata() || !committed.ConfigurationIndex()) return false;
    const std::vector<uint32_t> noVoters;
    return snapshot.StableConfiguration == !committed.IsJoint() &&
        snapshot.Voters == committed.OldVoters() &&
        snapshot.JointVoters == (committed.IsJoint() ? committed.NewVoters() : noVoters) &&
        snapshot.ConfigurationIndex == committed.ConfigurationIndex() &&
        snapshot.ConfigurationTerm == committed.ConfigurationTerm() &&
        snapshot.PreviousVoters == committed.PreviousVoters() &&
        snapshot.PreviousConfigurationIndex == committed.PreviousConfigurationIndex() &&
        snapshot.PreviousConfigurationTerm == committed.PreviousConfigurationTerm() &&
        snapshot.PreviousJointIndex == committed.PreviousJointIndex() &&
        snapshot.PreviousJointTerm == committed.PreviousJointTerm() &&
        snapshot.ConfigurationTransitions == committed.ConfigurationTransitions();
}

void CheckLocalLog(const TSnapshot& snapshot, const TRaft& raft,
        const TConfigurationHistory& configurationAtBoundary) {
    Validate(snapshot);
    if (!MatchesConfiguration(snapshot, configurationAtBoundary) ||
        snapshot.Index > raft.GetLastIndex() ||
        snapshot.Term > raft.GetState()->CurrentTerm ||
        raft.GetState()->LogTerm(snapshot.Index) != snapshot.Term)
        throw std::runtime_error("Snapshot does not match retained log and active configuration");
}

std::string EncodeSnapshotMetadata(const TSnapshot& snapshot, size_t maxConfigurationTransitions,
        bool includeMembershipHistory) {
    const auto transitionCount = includeMembershipHistory
        ? std::min(snapshot.ConfigurationTransitions.size(), maxConfigurationTransitions) : 0;
    const auto firstTransition = snapshot.ConfigurationTransitions.size() - transitionCount;
    const bool hasLineage = includeMembershipHistory && snapshot.HasConfigurationLineage();
    // Every history format carries the lineage fields, so an image with
    // transitions but no lineage writes them as zeros.
    const bool writesLineage = hasLineage || transitionCount;
    const bool hasStablePredecessor = includeMembershipHistory && snapshot.HasStablePredecessor();
    const bool extendedHistory = transitionCount >
        TSnapshot::MaxLegacyConfigurationTransitions;
    const bool largeHistory = transitionCount >
        TSnapshot::MaxExtendedConfigurationTransitions;
    const std::string_view baseMagic = transitionCount
        ? (snapshot.StableConfiguration
            ? (largeHistory ? StableLargeHistoryMagic : extendedHistory ? StableExtendedHistoryMagic : StableHistoryMagic)
            : (largeHistory ? JointLargeHistoryMagic : extendedHistory ? JointExtendedHistoryMagic : JointHistoryMagic))
        : hasStablePredecessor ? StableLineageMagic :
        hasLineage ? JointLineageMagic :
        snapshot.StableConfiguration ? StableMagic : snapshot.IsJoint() ? JointMagic : Magic;
    size_t metadataSize = baseMagic.size();
    const auto addSize = [&](size_t bytes) {
        if (bytes > SIZE_MAX - metadataSize)
            throw std::overflow_error("Snapshot metadata size overflow");
        metadataSize += bytes;
    };
    const auto addArraySize = [&](size_t count, size_t width) {
        if (width && count > (SIZE_MAX - metadataSize) / width)
            throw std::overflow_error("Snapshot metadata size overflow");
        addSize(count * width);
    };
    addSize(8 + 8 + 4 + 8);
    if (snapshot.HasConfigurationMetadata()) {
        addSize(8 + 8);
        if (!snapshot.StableConfiguration) addSize(4);
        if (writesLineage) addSize(8 + 8 + 8 + 8 + 4);
    }
    addArraySize(snapshot.Voters.size(), 4);
    addArraySize(snapshot.JointVoters.size(), 4);
    if (writesLineage) addArraySize(snapshot.PreviousVoters.size(), 4);
    if (transitionCount) {
        addSize(4);
        for (size_t i = firstTransition; i < snapshot.ConfigurationTransitions.size(); ++i) {
            const auto& transition = snapshot.ConfigurationTransitions[i];
            addSize(8 * 6 + 4 + 4);
            addArraySize(transition.OldVoters.size(), 4);
            addArraySize(transition.NewVoters.size(), 4);
        }
    }
    if (metadataSize > TSnapshot::MaxBytes)
        throw std::runtime_error("Snapshot metadata exceeds size limit");
    const auto payloadBytes = snapshot.DataSize();
    if (payloadBytes > TSnapshot::MaxLargeBytes - 4 - metadataSize)
        throw std::runtime_error("Snapshot exceeds size limit");
    const auto magic = metadataSize + payloadBytes + 4 > TSnapshot::MaxBytes
        ? StreamedMagicFor(baseMagic) : baseMagic;
    if (magic.empty()) throw std::logic_error("Snapshot has no streamed format mapping");
    std::string out;
    out.reserve(metadataSize);
    out.append(magic);
    Put(out, snapshot.Index, 8);
    Put(out, snapshot.Term, 8);
    Put(out, snapshot.Voters.size(), 4);
    Put(out, snapshot.DataSize(), 8);
    if (snapshot.HasConfigurationMetadata()) {
        Put(out, snapshot.ConfigurationIndex, 8);
        Put(out, snapshot.ConfigurationTerm, 8);
        if (!snapshot.StableConfiguration) Put(out, snapshot.JointVoters.size(), 4);
        if (writesLineage) {
            Put(out, snapshot.PreviousConfigurationIndex, 8);
            Put(out, snapshot.PreviousConfigurationTerm, 8);
            Put(out, snapshot.PreviousJointIndex, 8);
            Put(out, snapshot.PreviousJointTerm, 8);
            Put(out, snapshot.PreviousVoters.size(), 4);
        }
    }
    for (auto voter : snapshot.Voters) Put(out, voter, 4);
    for (auto voter : snapshot.JointVoters) Put(out, voter, 4);
    if (writesLineage)
        for (auto voter : snapshot.PreviousVoters) Put(out, voter, 4);
    if (transitionCount) {
        Put(out, transitionCount, 4);
        for (size_t i = firstTransition; i < snapshot.ConfigurationTransitions.size(); ++i) {
            const auto& transition = snapshot.ConfigurationTransitions[i];
            Put(out, transition.PreviousConfigurationIndex, 8);
            Put(out, transition.PreviousConfigurationTerm, 8);
            Put(out, transition.JointIndex, 8);
            Put(out, transition.JointTerm, 8);
            Put(out, transition.StableIndex, 8);
            Put(out, transition.StableTerm, 8);
            Put(out, transition.OldVoters.size(), 4);
            Put(out, transition.NewVoters.size(), 4);
            for (auto voter : transition.OldVoters) Put(out, voter, 4);
            for (auto voter : transition.NewVoters) Put(out, voter, 4);
        }
    }
    if (out.size() != metadataSize)
        throw std::logic_error("Snapshot metadata size calculation mismatch");
    return out;
}
#ifdef __linux__
struct TFd {
    int Value = -1;
    explicit TFd(int fd = -1) : Value(fd) {}
    ~TFd() { if (Value >= 0) close(Value); }
    TFd(const TFd&) = delete;
    TFd& operator=(const TFd&) = delete;
};
void Require(bool ok, const char* message) {
    if (!ok) throw std::system_error(errno, std::generic_category(), message);
}
void Sync(int fd) {
    int rc;
    do { rc = fsync(fd); } while (rc < 0 && errno == EINTR);
    Require(rc == 0, "sync snapshot");
}
class TSnapshotImageMap final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    explicit TSnapshotImageMap(int fd) {
        struct stat info{};
        Require(fstat(fd, &info) == 0, "stat snapshot image");
        if (!S_ISREG(info.st_mode) || info.st_size < 44 ||
            uint64_t(info.st_size) > TSnapshot::MaxLargeBytes)
            throw std::runtime_error("Invalid snapshot file type/size");
        SizeBytes = size_t(info.st_size);
        Mapping = mmap(nullptr, SizeBytes, PROT_READ, MAP_PRIVATE, fd, 0);
        if (Mapping == MAP_FAILED) Require(false, "map snapshot image");
        if (!Mapping) {
            munmap(Mapping, SizeBytes);
            Mapping = MAP_FAILED;
            throw std::runtime_error("Invalid snapshot mapping address");
        }
    }
    ~TSnapshotImageMap() override {
        if (Mapping != MAP_FAILED) munmap(Mapping, SizeBytes);
    }
    TSnapshotImageMap(const TSnapshotImageMap&) = delete;
    TSnapshotImageMap& operator=(const TSnapshotImageMap&) = delete;

    std::string_view Bytes() const {
        return {static_cast<const char*>(Mapping), SizeBytes};
    }
    uint64_t Size() const override { return SizeBytes; }
    uint64_t HeapBytes() const override { return 0; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        memcpy(destination.data(), static_cast<const char*>(Mapping) + size_t(offset), count);
        return count;
    }

private:
    void* Mapping = MAP_FAILED;
    size_t SizeBytes = 0;
};
#endif
class TApplicationSnapshotSource : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    TApplicationSnapshotSource(std::shared_ptr<const ISnapshotSource> source, uint64_t size)
        : Source(std::move(source)), SizeBytes(size) {
        if (!Source) throw std::invalid_argument("Missing application snapshot source");
        if (SizeBytes > TSnapshot::MaxLargeBytes || SizeBytes > SIZE_MAX)
            throw std::runtime_error("Application snapshot source exceeds the size limit");
        if (Source->Size() != SizeBytes)
            throw std::logic_error("Application snapshot source changed size during capture");
    }

    uint64_t Size() const override { return SizeBytes; }
    uint64_t HeapBytes() const override {
        const auto accounted = dynamic_cast<const ISnapshotSourceHeapUsage*>(Source.get());
        return accounted ? accounted->HeapBytes() : SizeBytes;
    }

    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        return Source->Read(offset, destination.first(count));
    }

private:
    std::shared_ptr<const ISnapshotSource> Source;
    uint64_t SizeBytes = 0;
};

// A retainable application source that capture kept in memory rather than
// staging (ISnapshotSourceRetainable).
// The CRC-32 is remembered once known: recorded by the durable store that
// copied the payload, or computed on first use.
class THeldApplicationSnapshotSource final : public TApplicationSnapshotSource,
        public ISnapshotDataHeldCapture, public ISnapshotDataChecksum {
public:
    using TApplicationSnapshotSource::TApplicationSnapshotSource;

    std::optional<uint32_t> KnownPayloadChecksum() const override {
        std::lock_guard lock(ChecksumMutex);
        return Checksum;
    }

    void RecordPayloadChecksum(uint32_t checksum) const override {
        std::lock_guard lock(ChecksumMutex);
        if (Checksum && *Checksum != checksum)
            throw std::runtime_error("Held snapshot payload changed its checksum");
        Checksum = checksum;
    }

    uint32_t PayloadChecksum() const override {
        if (const auto known = KnownPayloadChecksum()) return *known;
        const auto computed = [this] {
            NSnapshotCodec::TChecksum checksum;
            std::vector<char> buffer(size_t(1) << 20);
            for (uint64_t offset = 0; offset < Size();) {
                const auto count = size_t(std::min<uint64_t>(buffer.size(), Size() - offset));
                size_t copied = 0;
                while (copied < count) {
                    const auto read = Read(offset + copied,
                        std::span<char>(buffer.data() + copied, count - copied));
                    if (!read || read > count - copied)
                        throw std::runtime_error("Application snapshot source returned an invalid read length");
                    copied += read;
                }
                checksum.Update(reinterpret_cast<const uint8_t*>(buffer.data()), count);
                offset += count;
            }
            return checksum.Finish();
        }();
        RecordPayloadChecksum(computed);
        return computed;
    }

private:
    mutable std::mutex ChecksumMutex;
    mutable std::optional<uint32_t> Checksum;
};

class TSnapshotCaptureFile final : public TSnapshotDataSource, public ISnapshotDataHeapUsage,
        public ISnapshotDataChecksum, public ISnapshotDataFile {
public:
    explicit TSnapshotCaptureFile(const std::string& directory)
#ifdef __linux__
        : File(open(directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600))
#endif
    {
#ifdef __linux__
        Require(File.Value >= 0, "create snapshot capture staging file");
        struct stat info{};
        Require(fstat(File.Value, &info) == 0, "stat snapshot capture staging file");
        if (!S_ISREG(info.st_mode)) throw std::runtime_error("Invalid snapshot capture staging file type");
#else
        (void)directory;
        throw std::runtime_error("Snapshot capture staging requires Linux");
#endif
    }

    uint64_t Size() const override { return WrittenBytes; }
    uint64_t HeapBytes() const override { return 0; }
    // Computed as the capture appends, so compaction, durable publication
    // and checkpoint export need not read a large image back to checksum it.
    uint32_t PayloadChecksum() const override { return Crc.Finish(); }
    // Complete once capture returns; the snapshot never appends again.
    int FileDescriptor() const override {
#ifdef __linux__
        return File.Value;
#else
        return -1;
#endif
    }

    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= WrittenBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), WrittenBytes - offset));
#ifdef __linux__
        size_t copied = 0;
        while (copied < count) {
            const auto read = pread(File.Value, destination.data() + copied, count - copied,
                off_t(offset + copied));
            if (read < 0 && errno == EINTR) continue;
            if (read < 0) throw std::system_error(errno, std::generic_category(), "read snapshot capture staging file");
            if (!read) throw std::runtime_error("Snapshot capture staging file ended early");
            copied += size_t(read);
        }
        return copied;
#else
        (void)offset;
        (void)destination;
        return 0;
#endif
    }

    void Append(std::span<const char> bytes,
            const std::shared_ptr<TSnapshotInstallBudget>& budget) {
        if (bytes.empty()) return;
        if (bytes.size() > UINT64_MAX - WrittenBytes)
            throw std::length_error("Snapshot capture staging size overflow");
        const auto nextBytes = WrittenBytes + bytes.size();
        if (budget) {
            if (!Lease) {
                Lease = budget->TryReserveLease(nextBytes);
                if (!Lease) throw std::runtime_error("Snapshot capture exceeds the staging budget");
            } else if (!budget->TryResize(Lease, nextBytes)) {
                throw std::runtime_error("Snapshot capture exceeds the staging budget");
            }
        }
#ifdef __linux__
        size_t written = 0;
        while (written < bytes.size()) {
            const auto count = pwrite(File.Value, bytes.data() + written, bytes.size() - written,
                off_t(WrittenBytes + written));
            if (count < 0 && errno == EINTR) continue;
            if (count < 0) throw std::system_error(errno, std::generic_category(), "write snapshot capture staging file");
            if (!count) throw std::runtime_error("Cannot write snapshot capture staging file");
            written += size_t(count);
        }
        Crc.Update(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
        WrittenBytes = nextBytes;
        // Start writing completed ranges back without waiting, so storage's
        // fsync when it adopts the payload waits only for the tail. Advisory:
        // that fsync reports any error.
        if (WrittenBytes - WritebackStarted >= WritebackBatchBytes) {
            (void)sync_file_range(File.Value, off_t(WritebackStarted), off_t(WrittenBytes - WritebackStarted),
                SYNC_FILE_RANGE_WRITE);
            WritebackStarted = WrittenBytes;
        }
#else
        (void)bytes;
        throw std::runtime_error("Snapshot capture staging requires Linux");
#endif
    }

private:
#ifdef __linux__
    TFd File;
#endif
    uint64_t WrittenBytes = 0;
    static constexpr uint64_t WritebackBatchBytes = 8 << 20;
    uint64_t WritebackStarted = 0;
    TChecksum Crc;
    std::shared_ptr<TSnapshotInstallBudget::TReservation> Lease;
};
}

struct TSnapshotEncoding {
    std::string Metadata;
    uint32_t Checksum = 0;
    uint64_t TotalBytes = 0;
};

size_t TSnapshot::DataSize() const {
    if (!DataSource) return Data.size();
    if (!Data.empty()) throw std::logic_error("Snapshot cannot own and source the payload at once");
    const auto size = DataSource->Size();
    if (size > TSnapshot::MaxLargeBytes || size > SIZE_MAX)
        throw std::runtime_error("Snapshot payload source exceeds the size limit");
    return size_t(size);
}

uint64_t TSnapshot::HeapBytes() const {
    if (!DataSource) return Data.empty() ? 0 : Data.capacity();
    if (!Data.empty()) throw std::logic_error("Snapshot cannot own and source the payload at once");
    const auto accounted = dynamic_cast<const ISnapshotDataHeapUsage*>(DataSource.get());
    return accounted ? accounted->HeapBytes() : DataSource->Size();
}

size_t TSnapshot::ReadDataRange(uint64_t offset, std::span<char> destination) const {
    const auto size = DataSize();
    if (offset >= size || destination.empty()) return 0;
    const auto requested = size_t(std::min<uint64_t>(destination.size(), size - offset));
    if (!DataSource) {
        memcpy(destination.data(), Data.data() + size_t(offset), requested);
        return requested;
    }
    const auto copied = DataSource->Read(offset, destination.first(requested));
    if (!copied || copied > requested)
        throw std::runtime_error("Snapshot payload source returned an invalid range");
    return copied;
}

void ValidateApplicationSnapshotGenerationReference(
        const TApplicationSnapshotGenerationReference& reference, const TSnapshot& snapshot) {
    ValidateApplicationSnapshotGenerationReference(reference, snapshot.Index);
    const auto dataBytes = snapshot.DataSize();
    if (reference.DataBytes != dataBytes)
        throw std::invalid_argument("Application snapshot generation size does not match its image");
    TSha256DigestBuilder digest;
    std::array<char, 64 * 1024> chunk{};
    for (uint64_t offset = 0; offset < dataBytes;) {
        const auto count = size_t(std::min<uint64_t>(chunk.size(), dataBytes - offset));
        size_t copied = 0;
        while (copied < count) {
            const auto read = snapshot.ReadDataRange(offset + copied,
                std::span<char>(chunk.data() + copied, count - copied));
            if (!read || read > count - copied)
                throw std::runtime_error("Cannot verify application snapshot generation image");
            copied += read;
        }
        digest.Update(std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(chunk.data()), count));
        offset += count;
    }
    if (digest.Finish() != reference.DataSha256)
        throw std::invalid_argument("Application snapshot generation digest does not match its image");
}

std::string TSnapshot::MaterializeData() const {
    std::string result(DataSize(), '\0');
    size_t copied = 0;
    while (copied < result.size()) {
        const auto count = ReadDataRange(copied,
            std::span<char>(result.data() + copied, result.size() - copied));
        if (!count || count > result.size() - copied)
            throw std::runtime_error("Cannot materialize snapshot payload source");
        copied += count;
    }
    return result;
}

TSnapshot SnapshotMetadataOnly(const TSnapshot& source) {
    TSnapshot result;
    result.Index = source.Index;
    result.Term = source.Term;
    result.Voters = source.Voters;
    result.JointVoters = source.JointVoters;
    result.ConfigurationIndex = source.ConfigurationIndex;
    result.ConfigurationTerm = source.ConfigurationTerm;
    result.StableConfiguration = source.StableConfiguration;
    result.PreviousVoters = source.PreviousVoters;
    result.PreviousConfigurationIndex = source.PreviousConfigurationIndex;
    result.PreviousConfigurationTerm = source.PreviousConfigurationTerm;
    result.PreviousJointIndex = source.PreviousJointIndex;
    result.PreviousJointTerm = source.PreviousJointTerm;
    result.ConfigurationTransitions = source.ConfigurationTransitions;
    return result;
}

bool TSnapshot::operator==(const TSnapshot& other) const {
    if (Index != other.Index || Term != other.Term || Voters != other.Voters ||
        JointVoters != other.JointVoters || ConfigurationIndex != other.ConfigurationIndex ||
        ConfigurationTerm != other.ConfigurationTerm || StableConfiguration != other.StableConfiguration ||
        PreviousVoters != other.PreviousVoters ||
        PreviousConfigurationIndex != other.PreviousConfigurationIndex ||
        PreviousConfigurationTerm != other.PreviousConfigurationTerm ||
        PreviousJointIndex != other.PreviousJointIndex || PreviousJointTerm != other.PreviousJointTerm ||
        ConfigurationTransitions != other.ConfigurationTransitions || DataSize() != other.DataSize())
        return false;
    std::array<char, 4096> left{}, right{};
    const auto size = DataSize();
    for (size_t offset = 0; offset < size;) {
        const auto count = std::min(left.size(), size - offset);
        size_t leftRead = 0, rightRead = 0;
        while (leftRead < count) {
            const auto read = ReadDataRange(offset + leftRead,
                std::span<char>(left.data() + leftRead, count - leftRead));
            if (!read || read > count - leftRead) return false;
            leftRead += read;
        }
        while (rightRead < count) {
            const auto read = other.ReadDataRange(offset + rightRead,
                std::span<char>(right.data() + rightRead, count - rightRead));
            if (!read || read > count - rightRead) return false;
            rightRead += read;
        }
        if (memcmp(left.data(), right.data(), count) != 0) return false;
        offset += count;
    }
    return true;
}

void ValidateSnapshot(const TSnapshot& snapshot) { Validate(snapshot); }

void PreserveStableSnapshotIdentity(const TSnapshot* current, TSnapshot& incoming) {
    if (current && current->StableConfiguration && !incoming.HasConfigurationMetadata()) {
        // Legacy images carry no membership claim, so retain the known stable
        // identity after confirming their active voters are unchanged.
        if (incoming.Voters != current->Voters)
            throw std::invalid_argument("Legacy snapshot would change the active voter set");
        incoming.StableConfiguration = true;
        incoming.ConfigurationIndex = current->ConfigurationIndex;
        incoming.ConfigurationTerm = current->ConfigurationTerm;
        incoming.PreviousVoters = current->PreviousVoters;
        incoming.PreviousConfigurationIndex = current->PreviousConfigurationIndex;
        incoming.PreviousConfigurationTerm = current->PreviousConfigurationTerm;
        incoming.PreviousJointIndex = current->PreviousJointIndex;
        incoming.PreviousJointTerm = current->PreviousJointTerm;
        incoming.ConfigurationTransitions = current->ConfigurationTransitions;
    } else if (current && current->StableConfiguration && incoming.StableConfiguration &&
        incoming.Voters == current->Voters &&
        incoming.ConfigurationIndex == current->ConfigurationIndex &&
        incoming.ConfigurationTerm == current->ConfigurationTerm &&
        !incoming.HasStablePredecessor() && current->HasStablePredecessor()) {
        // An older peer may send MRFTS003 after this node learned the bounded
        // predecessor from its own committed history. Keep the local lineage.
        incoming.PreviousVoters = current->PreviousVoters;
        incoming.PreviousConfigurationIndex = current->PreviousConfigurationIndex;
        incoming.PreviousConfigurationTerm = current->PreviousConfigurationTerm;
        incoming.PreviousJointIndex = current->PreviousJointIndex;
        incoming.PreviousJointTerm = current->PreviousJointTerm;
        incoming.ConfigurationTransitions = current->ConfigurationTransitions;
    } else if (current && current->StableConfiguration && incoming.StableConfiguration &&
        incoming.Voters == current->Voters &&
        incoming.ConfigurationIndex == current->ConfigurationIndex &&
        incoming.ConfigurationTerm == current->ConfigurationTerm &&
        incoming.ConfigurationTransitions.empty() && !current->ConfigurationTransitions.empty() &&
        incoming.HasStablePredecessor() &&
        incoming.PreviousVoters == current->PreviousVoters &&
        incoming.PreviousConfigurationIndex == current->PreviousConfigurationIndex &&
        incoming.PreviousConfigurationTerm == current->PreviousConfigurationTerm &&
        incoming.PreviousJointIndex == current->PreviousJointIndex &&
        incoming.PreviousJointTerm == current->PreviousJointTerm) {
        // Older peers can carry the bounded tail but not the complete history.
        // Retain the already validated chain when both snapshots share its tail.
        incoming.ConfigurationTransitions = current->ConfigurationTransitions;
    }
    CheckSnapshotConfigurationContinuity(current, incoming);
}

std::string EncodeSnapshot(const TSnapshot& snapshot) {
    if (snapshot.DataSize() > TSnapshot::MaxBytes)
        throw std::runtime_error("Snapshot exceeds complete-image size limit");
    const auto encoding = PrepareSnapshotEncoding(snapshot);
    if (SnapshotEncodingSize(*encoding) > TSnapshot::MaxBytes)
        throw std::runtime_error("Snapshot exceeds complete-image size limit");
    std::string out(size_t(SnapshotEncodingSize(*encoding)), '\0');
    CopySnapshotEncodingRange(snapshot, *encoding, 0, out.data(), out.size());
    return out;
}

std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(const TSnapshot& snapshot) {
    return PrepareSnapshotEncoding(snapshot, TSnapshot::MaxConfigurationTransitions);
}

std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
        const TSnapshot& snapshot, size_t maxConfigurationTransitions) {
    return PrepareSnapshotEncoding(snapshot, maxConfigurationTransitions, true);
}

namespace {
std::shared_ptr<TSnapshotEncoding> PrepareSnapshotMetadataEncoding(
        const TSnapshot& snapshot, size_t maxConfigurationTransitions, bool includeMembershipHistory) {
    if (maxConfigurationTransitions > TSnapshot::MaxConfigurationTransitions)
        throw std::invalid_argument("Snapshot history encoding limit exceeds the supported maximum");
    Validate(snapshot);
    auto encoding = std::make_shared<TSnapshotEncoding>();
    encoding->Metadata = EncodeSnapshotMetadata(snapshot, maxConfigurationTransitions, includeMembershipHistory);
    const auto dataSize = snapshot.DataSize();
    if (dataSize > TSnapshot::MaxLargeBytes - 4 - encoding->Metadata.size())
        throw std::runtime_error("Snapshot exceeds size limit");
    encoding->TotalBytes = encoding->Metadata.size() + dataSize + 4;
    return encoding;
}
}

uint32_t SnapshotPayloadChecksum(const TSnapshot& snapshot) {
    const auto dataSize = snapshot.DataSize();
    if (const auto* known = dynamic_cast<const ISnapshotDataChecksum*>(snapshot.DataSource.get()))
        return known->PayloadChecksum();
    TChecksum checksum;
    std::array<char, 64 * 1024> buffer{};
    for (size_t offset = 0; offset < dataSize;) {
        const auto count = std::min(buffer.size(), dataSize - offset);
        size_t copied = 0;
        while (copied < count) {
            const auto read = snapshot.ReadDataRange(offset + copied,
                std::span<char>(buffer.data() + copied, count - copied));
            if (!read || read > count - copied)
                throw std::runtime_error("Cannot checksum snapshot payload source");
            copied += read;
        }
        checksum.Update(reinterpret_cast<const uint8_t*>(buffer.data()), count);
        offset += count;
    }
    return checksum.Finish();
}

std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
        const TSnapshot& snapshot, size_t maxConfigurationTransitions, bool includeMembershipHistory) {
    // Reject invalid or oversized images before reading the payload.
    auto encoding = PrepareSnapshotMetadataEncoding(snapshot, maxConfigurationTransitions,
        includeMembershipHistory);
    encoding->Checksum = Crc32Combine(Checksum(encoding->Metadata), SnapshotPayloadChecksum(snapshot),
        snapshot.DataSize());
    return encoding;
}

std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
        const TSnapshot& snapshot, size_t maxConfigurationTransitions, bool includeMembershipHistory,
        uint32_t payloadChecksum) {
    auto encoding = PrepareSnapshotMetadataEncoding(snapshot, maxConfigurationTransitions,
        includeMembershipHistory);
    encoding->Checksum = Crc32Combine(Checksum(encoding->Metadata), payloadChecksum,
        snapshot.DataSize());
    return encoding;
}

TSnapshotTransferManifest PrepareSnapshotTransferManifest(const TSnapshot& snapshot,
        size_t maxConfigurationTransitions, bool includeMembershipHistory) {
    const auto encoding = PrepareSnapshotEncoding(
        snapshot, maxConfigurationTransitions, includeMembershipHistory);
    return PrepareSnapshotTransferManifest(snapshot, *encoding);
}

TSnapshotTransferManifest PrepareSnapshotTransferManifest(
        const TSnapshot& snapshot, const TSnapshotEncoding& encoding) {
    const auto payloadBytes = snapshot.DataSize();
    if (encoding.TotalBytes != encoding.Metadata.size() + payloadBytes + 4 ||
        encoding.TotalBytes > TSnapshot::MaxLargeBytes)
        throw std::invalid_argument("Snapshot encoding does not match its transfer manifest");
    TSnapshotTransferManifest manifest;
    manifest.Metadata = encoding.Metadata;
    manifest.PayloadBytes = payloadBytes;
    manifest.Checksum = encoding.Checksum;
    return manifest;
}

uint64_t SnapshotEncodingSize(const TSnapshotEncoding& encoding) {
    return encoding.TotalBytes;
}

void CopySnapshotEncodingRange(const TSnapshot& snapshot, const TSnapshotEncoding& encoding,
        uint64_t offset, char* destination, size_t length) {
    if (encoding.TotalBytes > TSnapshot::MaxLargeBytes ||
        offset > encoding.TotalBytes || length > encoding.TotalBytes - offset ||
        (length && !destination) || encoding.TotalBytes != encoding.Metadata.size() + snapshot.DataSize() + 4)
        throw std::invalid_argument("Invalid snapshot encoding range");
    char checksumBytes[4];
    for (unsigned i = 0; i < 4; ++i) checksumBytes[i] = char(encoding.Checksum >> (8 * i));
    const std::string_view checksum(checksumBytes, sizeof(checksumBytes));
    size_t written = 0;
    auto copyPart = [&](std::string_view part, uint64_t partOffset) {
        if (written == length || offset >= partOffset + part.size()) return;
        const auto begin = offset > partOffset ? size_t(offset - partOffset) : 0;
        const auto count = std::min(length - written, part.size() - begin);
        if (count) memcpy(destination + written, part.data() + begin, count);
        written += count;
        offset += count;
    };
    copyPart(encoding.Metadata, 0);
    const auto dataSize = snapshot.DataSize();
    const auto dataStart = uint64_t(encoding.Metadata.size());
    if (written < length && offset < dataStart + dataSize) {
        const auto begin = offset > dataStart ? offset - dataStart : 0;
        const auto count = size_t(std::min<uint64_t>(length - written, dataSize - begin));
        size_t copied = 0;
        while (copied < count) {
            const auto read = snapshot.ReadDataRange(begin + copied,
                std::span<char>(destination + written + copied, count - copied));
            if (!read || read > count - copied)
                throw std::runtime_error("Cannot copy snapshot payload source range");
            copied += read;
        }
        written += count;
        offset += count;
    }
    copyPart(checksum, dataStart + dataSize);
    if (written != length) throw std::logic_error("Incomplete snapshot encoding range");
}

namespace {
class TSnapshotDataSlice final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    TSnapshotDataSlice(std::shared_ptr<const TSnapshotDataSource> image,
            uint64_t offset, uint64_t length)
        : Image(std::move(image)), Offset(offset), Length(length) { }
    uint64_t Size() const override { return Length; }
    uint64_t HeapBytes() const override {
        const auto accounted = dynamic_cast<const ISnapshotDataHeapUsage*>(Image.get());
        return accounted ? accounted->HeapBytes() : Image->Size();
    }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Length || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), Length - offset));
        size_t copied = 0;
        while (copied < count) {
            const auto read = Image->Read(Offset + offset + copied,
                destination.subspan(copied, count - copied));
            if (!read || read > count - copied)
                throw std::runtime_error("Cannot read staged snapshot image range");
            copied += read;
        }
        return copied;
    }
private:
    std::shared_ptr<const TSnapshotDataSource> Image;
    uint64_t Offset, Length;
};

TSnapshot DecodeSnapshotImpl(std::string_view bytes, std::string* reusableStorage,
        std::shared_ptr<const TSnapshotDataSource> image,
        const TSnapshotTransferManifest* manifest = nullptr) {
    if (manifest) {
        if (manifest->Version != TSnapshotTransferManifest::CurrentVersion)
            throw std::runtime_error("Unsupported snapshot transfer manifest version");
        if (bytes.size() > TSnapshot::MaxBytes - 4 ||
            manifest->PayloadBytes > TSnapshot::MaxLargeBytes - 4 - bytes.size() ||
            bytes.size() + manifest->PayloadBytes + 4 < 44 ||
            manifest->PayloadBytes > SIZE_MAX)
            throw std::runtime_error("Invalid snapshot transfer manifest size");
        if (manifest->PayloadBytes && !image)
            throw std::invalid_argument("Missing snapshot transfer payload source");
        if (image && image->Size() != manifest->PayloadBytes)
            throw std::invalid_argument("Snapshot transfer payload size does not match its manifest");

        TChecksum checksum;
        checksum.Update(bytes);
        std::array<char, 64 * 1024> buffer{};
        for (uint64_t offset = 0; offset < manifest->PayloadBytes;) {
            const auto count = size_t(std::min<uint64_t>(buffer.size(), manifest->PayloadBytes - offset));
            size_t copied = 0;
            while (copied < count) {
                const auto read = image->Read(offset + copied,
                    std::span<char>(buffer.data() + copied, count - copied));
                if (!read || read > count - copied)
                    throw std::runtime_error("Cannot verify snapshot transfer payload range");
                copied += read;
            }
            checksum.Update(reinterpret_cast<const uint8_t*>(buffer.data()), count);
            offset += count;
        }
        if (checksum.Finish() != manifest->Checksum)
            throw std::runtime_error("Snapshot transfer checksum mismatch");
    } else {
        if (bytes.size() < 44 || bytes.size() > TSnapshot::MaxLargeBytes ||
            (bytes.size() > TSnapshot::MaxBytes && !reusableStorage && !image))
            throw std::runtime_error("Invalid snapshot size");
        if (reusableStorage && bytes.data() != reusableStorage->data())
            throw std::invalid_argument("Snapshot decode buffer does not match its input");
        TReader trailer{bytes.substr(bytes.size() - 4)};
        if (Checksum(bytes.substr(0, bytes.size() - 4)) != trailer.Take(4))
            throw std::runtime_error("Snapshot checksum mismatch");
    }
    TReader reader{manifest ? bytes : bytes.substr(0, bytes.size() - 4)};
    const auto magic = reader.Read(Magic.size());
    const auto baseMagic = BaseMagicFor(magic);
    const bool streamedFormat = IsStreamedMagic(magic);
    const auto totalBytes = manifest
        ? uint64_t(bytes.size()) + manifest->PayloadBytes + 4 : uint64_t(bytes.size());
    if (streamedFormat != (totalBytes > TSnapshot::MaxBytes))
        throw std::runtime_error("Snapshot format does not match its image size");
    const bool jointHistory = baseMagic == JointHistoryMagic || baseMagic == JointExtendedHistoryMagic ||
        baseMagic == JointLargeHistoryMagic;
    const bool stableHistory = baseMagic == StableHistoryMagic || baseMagic == StableExtendedHistoryMagic ||
        baseMagic == StableLargeHistoryMagic;
    const bool extendedHistory = baseMagic == StableExtendedHistoryMagic || baseMagic == JointExtendedHistoryMagic;
    const bool largeHistory = baseMagic == StableLargeHistoryMagic || baseMagic == JointLargeHistoryMagic;
    const bool jointLineage = baseMagic == JointLineageMagic || jointHistory;
    const bool joint = baseMagic == JointMagic || jointLineage;
    const bool stableLineage = baseMagic == StableLineageMagic || stableHistory;
    const bool stable = baseMagic == StableMagic || stableLineage;
    const bool configurationHistory = stableHistory || jointHistory;
    if (!joint && !stable && baseMagic != Magic) throw std::runtime_error("Unknown snapshot format");
    TSnapshot snapshot;
    snapshot.StableConfiguration = stable;
    snapshot.Index = reader.Take(8);
    snapshot.Term = reader.Take(8);
    const auto count = reader.Take(4);
    const auto length = reader.Take(8);
    uint64_t newCount = 0, previousCount = 0;
    if (joint || stable) {
        snapshot.ConfigurationIndex = reader.Take(8);
        snapshot.ConfigurationTerm = reader.Take(8);
        if (joint) newCount = reader.Take(4);
        if (stableLineage || jointLineage) {
            snapshot.PreviousConfigurationIndex = reader.Take(8);
            snapshot.PreviousConfigurationTerm = reader.Take(8);
            snapshot.PreviousJointIndex = reader.Take(8);
            snapshot.PreviousJointTerm = reader.Take(8);
            previousCount = reader.Take(4);
        }
    }
    if (count > TSnapshot::MaxVoters || newCount > TSnapshot::MaxVoters ||
        previousCount > TSnapshot::MaxVoters ||
        count + newCount + previousCount > reader.Input.size() / 4)
        throw std::runtime_error("Invalid snapshot voter count");
    snapshot.Voters.reserve(size_t(count));
    snapshot.JointVoters.reserve(size_t(newCount));
    snapshot.PreviousVoters.reserve(size_t(previousCount));
    for (uint32_t i = 0; i < count; ++i) snapshot.Voters.push_back(reader.Take(4));
    for (uint32_t i = 0; i < newCount; ++i) snapshot.JointVoters.push_back(reader.Take(4));
    for (uint32_t i = 0; i < previousCount; ++i) snapshot.PreviousVoters.push_back(reader.Take(4));
    if (configurationHistory) {
        const auto transitions = reader.Take(4);
        const auto transitionLimit = largeHistory ? TSnapshot::MaxConfigurationTransitions :
            extendedHistory ? TSnapshot::MaxExtendedConfigurationTransitions :
            TSnapshot::MaxLegacyConfigurationTransitions;
        if (!transitions || transitions > transitionLimit)
            throw std::runtime_error("Invalid snapshot configuration history count");
        snapshot.ConfigurationTransitions.reserve(size_t(transitions));
        for (uint32_t i = 0; i < transitions; ++i) {
            TSnapshotConfigurationTransition transition;
            transition.PreviousConfigurationIndex = reader.Take(8);
            transition.PreviousConfigurationTerm = reader.Take(8);
            transition.JointIndex = reader.Take(8);
            transition.JointTerm = reader.Take(8);
            transition.StableIndex = reader.Take(8);
            transition.StableTerm = reader.Take(8);
            const auto oldCount = reader.Take(4), newCount = reader.Take(4);
            if (oldCount > TSnapshot::MaxVoters || newCount > TSnapshot::MaxVoters ||
                oldCount + newCount > reader.Input.size() / 4)
                throw std::runtime_error("Invalid snapshot configuration history voter count");
            transition.OldVoters.reserve(size_t(oldCount));
            transition.NewVoters.reserve(size_t(newCount));
            for (uint32_t j = 0; j < oldCount; ++j) transition.OldVoters.push_back(reader.Take(4));
            for (uint32_t j = 0; j < newCount; ++j) transition.NewVoters.push_back(reader.Take(4));
            snapshot.ConfigurationTransitions.push_back(std::move(transition));
        }
    }
    if (joint && !snapshot.IsJoint()) throw std::runtime_error("Empty joint snapshot configuration");
    std::string_view data;
    size_t dataOffset = 0;
    if (manifest) {
        if (length != manifest->PayloadBytes)
            throw std::runtime_error("Snapshot transfer payload length does not match metadata");
        if (!reader.Input.empty()) throw std::runtime_error("Trailing snapshot transfer metadata");
        if (length) snapshot.DataSource = std::move(image);
    } else {
        if (length > reader.Input.size()) throw std::runtime_error("Invalid snapshot data length");
        dataOffset = bytes.size() - 4 - reader.Input.size();
        data = reader.Read(size_t(length));
        if (!reader.Input.empty()) throw std::runtime_error("Trailing snapshot data");
        if (image) {
            if (image->Size() != bytes.size())
                throw std::invalid_argument("Snapshot image source size does not match its view");
            snapshot.DataSource = std::make_shared<TSnapshotDataSlice>(
                std::move(image), dataOffset, length);
        }
    }
    Validate(snapshot, size_t(length));
    if (reusableStorage) {
        reusableStorage->erase(0, dataOffset);
        reusableStorage->resize(size_t(length));
        snapshot.Data = std::move(*reusableStorage);
    } else if (!snapshot.DataSource) {
        snapshot.Data = data;
    }
    return snapshot;
}
}

TSnapshot DecodeSnapshot(std::string_view bytes) {
    return DecodeSnapshotImpl(bytes, nullptr, {});
}

TSnapshot DecodeSnapshotOwned(std::string&& bytes) {
    return DecodeSnapshotImpl(bytes, &bytes, {});
}

TSnapshot DecodeSnapshotTransferManifest(const TSnapshotTransferManifest& manifest,
        std::shared_ptr<const TSnapshotDataSource> payload) {
    return DecodeSnapshotImpl(manifest.Metadata, nullptr, std::move(payload), &manifest);
}

TSnapshot DecodeSnapshotBacked(std::string_view bytes,
        std::shared_ptr<const TSnapshotDataSource> image) {
    if (!image) throw std::invalid_argument("Missing snapshot image source");
    if (bytes.size() < 44 || bytes.size() > TSnapshot::MaxLargeBytes)
        throw std::runtime_error("Invalid snapshot size");
    if (image->Size() != bytes.size())
        throw std::invalid_argument("Snapshot image source size does not match its view");
    std::array<char, 64 * 1024> buffer{};
    for (size_t offset = 0; offset < bytes.size();) {
        const auto count = std::min(buffer.size(), bytes.size() - offset);
        size_t copied = 0;
        while (copied < count) {
            const auto read = image->Read(offset + copied,
                std::span<char>(buffer.data() + copied, count - copied));
            if (!read || read > count - copied)
                throw std::runtime_error("Cannot verify snapshot image source range");
            copied += read;
        }
        if (memcmp(buffer.data(), bytes.data() + offset, count) != 0)
            throw std::invalid_argument("Snapshot image source does not match its view");
        offset += count;
    }
    return DecodeSnapshotImpl(bytes, nullptr, std::move(image));
}

TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm) {
    return CaptureSnapshot(raft, rsm, {});
}

TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm,
        std::shared_ptr<TSnapshotInstallBudget> heapBudget) {
    return CaptureSnapshot(raft, rsm, std::move(heapBudget), {}, {});
}

TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm,
        std::shared_ptr<TSnapshotInstallBudget> heapBudget,
        std::shared_ptr<TSnapshotInstallBudget> stagingBudget,
        std::string_view stagingDirectory, uint64_t maxImageBytes) {
    if (!maxImageBytes || maxImageBytes > TSnapshot::MaxLargeBytes)
        throw std::invalid_argument("Snapshot capture limit must be positive and within the format maximum");
    // Above MaxStreamedBytes only large-image mode captures, and its images
    // are written to staging files rather than held in memory.
    if (maxImageBytes > TSnapshot::MaxStreamedBytes && stagingDirectory.empty())
        throw std::invalid_argument("Snapshot capture above the streamed maximum requires a staging directory");
    const auto index = rsm.LastAppliedIndex;
    if (!index || index > raft.GetVolatileState()->CommitIndex || index > raft.GetLastIndex())
        throw std::runtime_error("Snapshot requires applied committed progress");
    if (!raft.Configuration)
        throw std::logic_error("Snapshot capture requires validated configuration history");
    if (raft.Configuration->HasUncommittedConfiguration() &&
        index >= raft.Configuration->Latest.ConfigurationIndex())
        throw std::logic_error("Snapshot boundary cannot cover an uncommitted configuration");
    const auto& committed = raft.Configuration->Committed;
    if (committed.ConfigurationIndex() > index)
        throw std::logic_error("Application progress precedes the committed configuration");
    TSnapshot snapshot{index, raft.GetState()->LogTerm(index), committed.OldVoters(), {}};
    snapshot.ConfigurationTransitions = committed.ConfigurationTransitions();
    if (committed.IsJoint()) {
        snapshot.JointVoters = committed.NewVoters();
        snapshot.ConfigurationIndex = committed.ConfigurationIndex();
        snapshot.ConfigurationTerm = committed.ConfigurationTerm();
        snapshot.PreviousVoters = committed.PreviousVoters();
        snapshot.PreviousConfigurationIndex = committed.PreviousConfigurationIndex();
        snapshot.PreviousConfigurationTerm = committed.PreviousConfigurationTerm();
        snapshot.PreviousJointIndex = committed.PreviousJointIndex();
        snapshot.PreviousJointTerm = committed.PreviousJointTerm();
    } else if (committed.ConfigurationIndex()) {
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = committed.ConfigurationIndex();
        snapshot.ConfigurationTerm = committed.ConfigurationTerm();
        snapshot.PreviousVoters = committed.PreviousVoters();
        snapshot.PreviousConfigurationIndex = committed.PreviousConfigurationIndex();
        snapshot.PreviousConfigurationTerm = committed.PreviousConfigurationTerm();
        snapshot.PreviousJointIndex = committed.PreviousJointIndex();
        snapshot.PreviousJointTerm = committed.PreviousJointTerm();
    }
    // Without a configuration entry in the retained history, keep the
    // previous snapshot's stable identity. A committed joint configuration
    // already describes itself and must not be overlaid.
    if (!snapshot.StableConfiguration && !snapshot.IsJoint()) {
        const auto previous = raft.GetState()->GetSnapshot();
        if (previous && previous->StableConfiguration) {
            snapshot.StableConfiguration = true;
            snapshot.ConfigurationIndex = previous->ConfigurationIndex;
            snapshot.ConfigurationTerm = previous->ConfigurationTerm;
            snapshot.PreviousVoters = previous->PreviousVoters;
            snapshot.PreviousConfigurationIndex = previous->PreviousConfigurationIndex;
            snapshot.PreviousConfigurationTerm = previous->PreviousConfigurationTerm;
            snapshot.PreviousJointIndex = previous->PreviousJointIndex;
            snapshot.PreviousJointTerm = previous->PreviousJointTerm;
            snapshot.ConfigurationTransitions = previous->ConfigurationTransitions;
        }
    }
    CheckLocalLog(snapshot, raft, raft.Configuration->Committed);
    const auto metadataEncoding = PrepareSnapshotEncoding(snapshot);
    const auto metadataBytes = SnapshotEncodingSize(*metadataEncoding);
    if (metadataBytes > maxImageBytes)
        throw std::runtime_error("Snapshot configuration metadata exceeds the Raft snapshot limit");
    const auto upperBound = rsm.SnapshotSizeUpperBound();
    if (upperBound && *upperBound > maxImageBytes - metadataBytes)
        throw std::runtime_error("Application snapshot size bound exceeds the Raft snapshot limit");
    std::shared_ptr<TSnapshotInstallBudget::TReservation> reservation;
    auto reserveCaptureBytes = [&](uint64_t bytes) {
        if (!heapBudget || !bytes) return;
        reservation = heapBudget->TryReserveLease(bytes);
        if (!reservation)
            throw std::runtime_error("Snapshot capture exceeds the available heap budget");
    };
    class TCaptureSink final : public ISnapshotSink {
    public:
        TCaptureSink(std::shared_ptr<TSnapshotInstallBudget> budget,
                std::shared_ptr<TSnapshotInstallBudget> stagingBudget,
                std::string_view stagingDirectory,
                uint64_t maxBytes, std::optional<uint64_t> upperBound)
            : Budget(std::move(budget)), StagingBudget(std::move(stagingBudget)),
              MaxBytes(maxBytes), UpperBound(upperBound) {
            if (!stagingDirectory.empty())
                File = std::make_shared<TSnapshotCaptureFile>(std::string(stagingDirectory));
        }

        void Write(std::span<const char> bytes) override {
            try {
                WriteImpl(bytes);
            } catch (...) {
                if (!Failure) Failure = std::current_exception();
                throw;
            }
        }

        void RethrowFailure() const {
            if (Failure) std::rethrow_exception(Failure);
        }

        std::string TakeData() { return std::move(Data); }
        std::shared_ptr<const TSnapshotDataSource> TakeSource() { return std::move(File); }
        std::shared_ptr<TSnapshotInstallBudget::TReservation> TakeReservation() {
            return std::move(Lease);
        }

    private:
        void WriteImpl(std::span<const char> bytes) {
            const auto currentBytes = File ? File->Size() : uint64_t(Data.size());
            if (bytes.size() > MaxBytes - currentBytes)
                throw std::runtime_error("Application snapshot exceeds the Raft snapshot limit");
            const auto nextBytes = currentBytes + bytes.size();
            if (UpperBound && nextBytes > *UpperBound)
                throw std::logic_error("Application snapshot exceeded its declared size bound");
            if (File) {
                File->Append(bytes, StagingBudget);
            } else if (Budget && nextBytes > ReservedBytes) {
                if (!Lease) Lease = Budget->TryReserveLease(nextBytes);
                else if (!Budget->TryResize(Lease, nextBytes))
                    throw std::runtime_error("Snapshot capture exceeds the available heap budget");
                if (!Lease)
                    throw std::runtime_error("Snapshot capture exceeds the available heap budget");
                ReservedBytes = nextBytes;
            }
            if (!File && !bytes.empty()) {
                Data.append(bytes.data(), bytes.size());
                if (Budget) {
                    const auto retainedBytes = uint64_t(Data.capacity());
                    if (retainedBytes != ReservedBytes) {
                        if (!Lease) Lease = Budget->TryReserveLease(retainedBytes);
                        else if (!Budget->TryResize(Lease, retainedBytes))
                            throw std::runtime_error("Snapshot capture exceeds the available heap budget");
                        if (!Lease)
                            throw std::runtime_error("Snapshot capture exceeds the available heap budget");
                        ReservedBytes = retainedBytes;
                    }
                }
            }
        }

        std::shared_ptr<TSnapshotInstallBudget> Budget;
        std::shared_ptr<TSnapshotInstallBudget> StagingBudget;
        uint64_t MaxBytes;
        std::optional<uint64_t> UpperBound;
        std::string Data;
        std::shared_ptr<TSnapshotInstallBudget::TReservation> Lease;
        uint64_t ReservedBytes = 0;
        std::shared_ptr<TSnapshotCaptureFile> File;
        std::exception_ptr Failure;
    };
    const auto streamingRsm = dynamic_cast<const IStreamingSnapshotRsm*>(&rsm);
    const auto writerRsm = dynamic_cast<const IStreamingSnapshotWriterRsm*>(&rsm);
    const auto idempotentRsm = dynamic_cast<const IIdempotentRsm*>(&rsm);
    if (auto source = streamingRsm ? streamingRsm->OpenSnapshotSource(index) : nullptr) {
        const auto dataBytes = source->Size();
        if (dataBytes > maxImageBytes - metadataBytes)
            throw std::runtime_error("Application snapshot source exceeds the Raft snapshot limit");
        if (upperBound && dataBytes > *upperBound)
            throw std::logic_error("Application snapshot source exceeded its declared size bound");
        std::shared_ptr<TSnapshotCaptureFile> stagedSource;
        std::shared_ptr<TApplicationSnapshotSource> retainedSource;
        // A source that declares no heap use (for example, an immutable file
        // the application keeps for this index) is retained as is: copying it
        // into staging would only cost a full read, a full write and staging
        // quota. Sources that may hold heap are still moved to disk.
        const auto heapUsage = dynamic_cast<const ISnapshotSourceHeapUsage*>(source.get());
        const bool unmetered = heapUsage && heapUsage->HeapBytes() == 0;
        // A retainable source the heap budget can cover stays in memory: the
        // staging copy would put a full write on the Raft worker, and a
        // durable store writes the payload in the background instead.
        std::shared_ptr<THeldApplicationSnapshotSource> heldSource;
        if (!stagingDirectory.empty() && !unmetered && heapBudget &&
                dynamic_cast<const ISnapshotSourceRetainable*>(source.get())) {
            heldSource = std::make_shared<THeldApplicationSnapshotSource>(source, dataBytes);
            const auto heldBytes = heldSource->HeapBytes();
            if (heldBytes) reservation = heapBudget->TryReserveLease(heldBytes);
            if (heldBytes && !reservation) heldSource.reset();
        }
        if (heldSource) {
            // Read when the payload is written or sent.
        } else if (!stagingDirectory.empty() && !unmetered) {
            if (!stagingBudget)
                stagingBudget = TSnapshotInstallBudget::DefaultStagingBudget();
            stagedSource = std::make_shared<TSnapshotCaptureFile>(std::string(stagingDirectory));
        } else {
            retainedSource = std::make_shared<TApplicationSnapshotSource>(source, dataBytes);
            reserveCaptureBytes(retainedSource->HeapBytes());
        }
        std::array<char, 64 * 1024> buffer{};
        for (uint64_t offset = 0; !heldSource && offset < dataBytes;) {
            const auto count = size_t(std::min<uint64_t>(buffer.size(), dataBytes - offset));
            size_t copied = 0;
            while (copied < count) {
                const auto remaining = count - copied;
                const auto read = source->Read(offset + copied,
                    std::span<char>(buffer.data() + copied, remaining));
                if (!read || read > remaining)
                    throw std::runtime_error("Application snapshot source returned an invalid read length");
                copied += read;
            }
            if (stagedSource)
                stagedSource->Append(std::span<const char>(buffer.data(), count), stagingBudget);
            offset += count;
        }
        if (source->Size() != dataBytes)
            throw std::logic_error("Application snapshot source changed size during capture");
        if (heldSource) snapshot.DataSource = std::move(heldSource);
        else if (stagedSource) snapshot.DataSource = std::move(stagedSource);
        else snapshot.DataSource = std::move(retainedSource);
    } else if (writerRsm || (!stagingDirectory.empty() && idempotentRsm)) {
        if (!stagingDirectory.empty() && !stagingBudget)
            stagingBudget = TSnapshotInstallBudget::DefaultStagingBudget();
        TCaptureSink sink(heapBudget, stagingBudget, stagingDirectory,
            maxImageBytes - metadataBytes, upperBound);
        if (writerRsm) writerRsm->WriteSnapshot(index, sink);
        else idempotentRsm->WriteSnapshot(index, sink);
        sink.RethrowFailure();
        if (stagingDirectory.empty()) snapshot.Data = sink.TakeData();
        else snapshot.DataSource = sink.TakeSource();
        reservation = sink.TakeReservation();
    } else {
        // Legacy SaveSnapshot returns one opaque string, so its allocation
        // cannot be charged incrementally. Reserve the declared bound when
        // available; otherwise reserve the largest payload this image may
        // retain before entering application code, then shrink to capacity.
        reserveCaptureBytes(upperBound.value_or(maxImageBytes - metadataBytes));
        auto data = rsm.SaveSnapshot();
        if (data.size() > maxImageBytes - metadataBytes)
            throw std::runtime_error("Application snapshot exceeds the Raft snapshot limit");
        if (upperBound && data.size() > *upperBound)
            throw std::logic_error("Application snapshot exceeded its declared size bound");
        if (heapBudget && !reservation) reserveCaptureBytes(data.size());
        if (stagingDirectory.empty()) {
            snapshot.Data = std::move(data);
        } else {
            const auto retainedBytes = data.empty() ? uint64_t(0) : uint64_t(data.capacity());
            if (reservation && !heapBudget->TryResize(reservation, retainedBytes))
                throw std::runtime_error("Captured snapshot exceeds the available heap budget");
            if (!stagingBudget)
                stagingBudget = TSnapshotInstallBudget::DefaultStagingBudget();
            auto stagedSource = std::make_shared<TSnapshotCaptureFile>(std::string(stagingDirectory));
            stagedSource->Append(std::span<const char>(data.data(), data.size()), stagingBudget);
            snapshot.DataSource = std::move(stagedSource);
            std::string().swap(data);
            reservation.reset();
        }
    }
    if (reservation && !heapBudget->TryResize(reservation, snapshot.HeapBytes()))
        throw std::runtime_error("Captured snapshot exceeds the available heap budget");
    Validate(snapshot);
    if (reservation) snapshot.HeapReservation = std::move(reservation);
    snapshot.HeapReservationBudget = std::move(heapBudget);
    return snapshot;
}

void RestoreSnapshot(const TSnapshot& snapshot, const TRaft& raft, IRsm& rsm) {
    const auto knownSnapshot = raft.GetState()->GetSnapshot();
    ValidateSnapshot(snapshot);
    if (snapshot.Index < raft.GetState()->SnapshotIndex ||
        snapshot.Index > raft.GetVolatileState()->CommitIndex || !raft.ConfigurationBaseline)
        throw std::runtime_error("Snapshot is outside the committed retained configuration history");
    const auto configurationAtBoundary = ScanConfigurationHistoryPrefix(*raft.GetState(),
        *raft.ConfigurationBaseline, snapshot.Index);
    CheckLocalLog(snapshot, raft, configurationAtBoundary);
    // A checkpoint exported after whole membership changes that the stored
    // snapshot predates is vouched for by the committed log between them
    // (tools/faults/kv_linearizability.py --membership --seed 11). Otherwise
    // it must extend the stored snapshot's configuration by at most one step.
    if (!MatchesCommittedConfigurationExactly(snapshot, configurationAtBoundary))
        CheckSnapshotConfigurationContinuity(knownSnapshot.get(), snapshot);
    if (rsm.LastAppliedIndex >= snapshot.Index)
        throw std::runtime_error("Application is not behind the snapshot");
    auto installation = PrepareApplicationSnapshotInstallation(rsm, snapshot);
    InstallApplicationSnapshot(rsm, snapshot, std::move(installation));
    if (rsm.LastAppliedIndex != snapshot.Index) throw std::runtime_error("Application failed to restore snapshot progress");
}

struct TSnapshotStore::TImpl {
    THook Hook;
    std::string File, Temp;
#ifdef __linux__
    TFd Directory, Lock;
#endif
    void Stage(EStage stage) { if (Hook) Hook(stage); }
};

TSnapshotStore::TSnapshotStore(const std::string& name, uint32_t id, THook hook)
    : Impl(std::make_unique<TImpl>())
{
#ifndef __linux__
    throw std::runtime_error("Snapshot store currently requires Linux");
#else
    if (!id) throw std::invalid_argument("Snapshot store requires a positive node ID");
    const auto base = std::filesystem::path(name);
    auto directory = base.parent_path();
    if (directory.empty()) directory = ".";
    Impl->File = base.filename().string() + ".snapshot." + std::to_string(id);
    Impl->Temp = Impl->File + ".tmp";
    Impl->Hook = std::move(hook);
    Impl->Directory.Value = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    Require(Impl->Directory.Value >= 0, "open snapshot directory");
    const auto lock = Impl->File + ".lock";
    Impl->Lock.Value = openat(Impl->Directory.Value, lock.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    Require(Impl->Lock.Value >= 0, "open snapshot lock");
    struct stat lockInfo;
    Require(fstat(Impl->Lock.Value, &lockInfo) == 0, "stat snapshot lock");
    if (!S_ISREG(lockInfo.st_mode)) throw std::runtime_error("Invalid snapshot lock file type");
    Require(flock(Impl->Lock.Value, LOCK_EX | LOCK_NB) == 0, "lock snapshot store");
#endif
}

TSnapshotStore::~TSnapshotStore() = default;

std::optional<TSnapshot> TSnapshotStore::Load() {
#ifndef __linux__
    throw std::runtime_error("Snapshot store currently requires Linux");
#else
    TFd file(openat(Impl->Directory.Value, Impl->File.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
    if (file.Value < 0 && errno == ENOENT) return {};
    Require(file.Value >= 0, "open snapshot");
    auto image = std::make_shared<TSnapshotImageMap>(file.Value);
    auto snapshot = DecodeSnapshotBacked(image->Bytes(), image);
    Sync(file.Value);
    Sync(Impl->Directory.Value);
    return snapshot;
#endif
}

void TSnapshotStore::Save(const TSnapshot& snapshot) {
#ifndef __linux__
    throw std::runtime_error("Snapshot store currently requires Linux");
#else
    const auto encoding = PrepareSnapshotEncoding(snapshot);
    const auto totalBytes = SnapshotEncodingSize(*encoding);
    TFd file(openat(Impl->Directory.Value, Impl->Temp.c_str(),
        O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600));
    Require(file.Value >= 0, "create snapshot temporary image");
    struct stat info;
    Require(fstat(file.Value, &info) == 0, "stat snapshot temporary image");
    if (!S_ISREG(info.st_mode)) throw std::runtime_error("Invalid snapshot temporary image type");
    Impl->Stage(EStage::TempCreated);
    std::string buffer(size_t(std::min<uint64_t>(64 * 1024, totalBytes)), '\0');
    uint64_t offset = 0;
    while (offset < totalBytes) {
        const auto count = size_t(std::min<uint64_t>(buffer.size(), totalBytes - offset));
        CopySnapshotEncodingRange(snapshot, *encoding, offset, buffer.data(), count);
        size_t written = 0;
        while (written < count) {
            const auto n = write(file.Value, buffer.data() + written, count - written);
            if (n < 0 && errno == EINTR) continue;
            Require(n > 0, "write snapshot");
            written += size_t(n);
        }
        offset += count;
    }
    Impl->Stage(EStage::Written);
    Sync(file.Value);
    Impl->Stage(EStage::FileSynced);
    Require(renameat(Impl->Directory.Value, Impl->Temp.c_str(), Impl->Directory.Value, Impl->File.c_str()) == 0,
        "publish snapshot");
    Impl->Stage(EStage::Renamed);
    Sync(Impl->Directory.Value);
    Impl->Stage(EStage::DirectorySynced);
#endif
}
