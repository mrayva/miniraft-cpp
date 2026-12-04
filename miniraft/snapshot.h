#pragma once
#include <cstdint>
#include <cstddef>
#include <array>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <string>
#include <string_view>
#include <vector>

#include <miniraft/memory_budget.h>

class TRaft;
class TSnapshotInstallBudget;
struct IRsm;
struct TSnapshot;

// Immutable, range-readable snapshot payload. Sources must remain stable while
// a snapshot retains them. Reads may be partial but cannot return zero before
// the requested range reaches the end of the source.
struct TSnapshotDataSource {
    virtual ~TSnapshotDataSource() = default;
    virtual uint64_t Size() const = 0;
    virtual size_t Read(uint64_t offset, std::span<char> destination) const = 0;
};

// Optional accounting contract that does not change TSnapshotDataSource's
// virtual interface. Unmarked sources are conservatively charged by Size().
struct ISnapshotDataHeapUsage {
    virtual ~ISnapshotDataHeapUsage() = default;
    // Upper bound for payload bytes retained in heap memory.
    virtual uint64_t HeapBytes() const = 0;
};

// Optional contract for a source that knows the CRC-32 of its whole payload,
// as SnapshotPayloadChecksum would compute it, typically because it was
// computed while the source was written. Encoding then need not read the
// payload back.
struct ISnapshotDataChecksum {
    virtual ~ISnapshotDataChecksum() = default;
    virtual uint32_t PayloadChecksum() const = 0;
};

// Optional contract for a source whose payload is the whole content of an
// immutable regular file: Size() bytes from offset 0, never written again.
// A durable store may then link that file into place instead of copying it
// (TDurableState::TOptions::AdoptSnapshotPayload). The descriptor stays open
// while the source lives.
struct ISnapshotDataFile {
    virtual ~ISnapshotDataFile() = default;
    virtual int FileDescriptor() const = 0;
};

// Marks a captured payload that capture kept in memory, under a heap
// reservation, instead of writing it to a staging file
// (ISnapshotSourceRetainable). Its checksum is not known in advance. A durable
// store adopting payloads writes it to a payload file of its own, off the Raft
// worker with asynchronous compaction, computing the checksum as it copies,
// and then reads the snapshot from that file, which releases the memory.
// ISnapshotDataChecksum::PayloadChecksum() reads the whole source unless the
// checksum is already known.
struct ISnapshotDataHeldCapture {
    virtual ~ISnapshotDataHeldCapture() = default;
    virtual std::optional<uint32_t> KnownPayloadChecksum() const = 0;
    // A checksum computed by whoever read the whole source. The first one
    // recorded stands; a different later one throws.
    virtual void RecordPayloadChecksum(uint32_t checksum) const = 0;
};

// Application-owned immutable snapshot object. The ID is opaque to Raft and
// must remain resolvable until Raft retires the referencing snapshot. Its
// index, size and digest bind the object to one exact application checkpoint.
struct TApplicationSnapshotGenerationReference {
    static constexpr size_t MaxIdBytes = 128;
    std::string Id;
    uint64_t SnapshotIndex = 0;
    uint64_t DataBytes = 0;
    std::array<uint8_t, 32> DataSha256{};

    bool IsValid() const {
        if (Id.empty() || Id.size() > MaxIdBytes || Id == "." || Id == ".." || !SnapshotIndex)
            return false;
        for (const unsigned char ch : Id) {
            if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                    (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.'))
                return false;
        }
        return true;
    }
    bool operator==(const TApplicationSnapshotGenerationReference&) const = default;
};

using TApplicationSnapshotGenerationResolver = std::function<
    std::shared_ptr<const TSnapshotDataSource>(const TApplicationSnapshotGenerationReference&)>;

inline void ValidateApplicationSnapshotGenerationReference(
        const TApplicationSnapshotGenerationReference& reference, uint64_t snapshotIndex) {
    if (!reference.IsValid() || reference.SnapshotIndex != snapshotIndex)
        throw std::invalid_argument("Invalid application snapshot generation reference");
}
void ValidateApplicationSnapshotGenerationReference(
    const TApplicationSnapshotGenerationReference& reference, const TSnapshot& snapshot);

// One committed stable -> joint -> stable voter transition. A zero stable
// successor identifies the final, currently active joint phase.
struct TSnapshotConfigurationTransition {
    static constexpr size_t MaxVoters = 4096;
    std::vector<uint32_t> OldVoters, NewVoters;
    uint64_t PreviousConfigurationIndex = 0, PreviousConfigurationTerm = 0;
    uint64_t JointIndex = 0, JointTerm = 0;
    uint64_t StableIndex = 0, StableTerm = 0;
    bool operator==(const TSnapshotConfigurationTransition&) const = default;
};

// Versioned application snapshot, shared by local compaction and state transfer.
struct TSnapshot {
    // Legacy formats, EncodeSnapshot, and non-owning DecodeSnapshot retain this cap.
    static constexpr size_t LegacyMaxBytes = 64 * 1024 * 1024;
    static constexpr size_t MaxBytes = 128 * 1024 * 1024;
    // Versioned large-image formats are accepted only by bounded/source-backed
    // paths; the configured per-node limit may lower this hard ceiling.
    static constexpr size_t MaxStreamedBytes = 256 * 1024 * 1024;
    // Hard ceiling for the large-image mode (docs/large-snapshot-design.md,
    // phase 4), within what AppendEntries padding can advertise (just under
    // 256 GiB). It is the image format's limit: the encode, decode and range
    // checks in snapshot.cpp use it. Each node admits less where an image
    // enters (capture limit, receive limit, persistence), and outside
    // large-image mode that is still at most MaxStreamedBytes.
    static constexpr uint64_t MaxLargeBytes = uint64_t(255) << 30;
    static constexpr uint32_t MaxVoters = 4096;
    static constexpr size_t MaxLegacyConfigurationTransitions = 32;
    static constexpr size_t MaxExtendedConfigurationTransitions = 256;
    static constexpr size_t MaxConfigurationTransitions = 1024;
    uint64_t Index = 0, Term = 0;
    std::vector<uint32_t> Voters;
    std::string Data;
    // Optional file-backed payload used by disk-staged InstallSnapshot,
    // durable sidecar recovery, and snapshot-store loading. When set, Data is
    // empty; consumers should use DataSize/ReadDataRange or MaterializeData.
    // Ordinary captures and legacy embedded restores keep using Data.
    std::shared_ptr<const TSnapshotDataSource> DataSource;
    // Optional joint configuration effective at this snapshot boundary.
    std::vector<uint32_t> JointVoters;
    uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
    // Stable-configuration identity. Offline storage retains the original
    // persisted voter binding while this field records the active voter set.
    bool StableConfiguration = false;
    // Optional bounded membership lineage. For a stable snapshot these identify
    // its preceding stable voter set and joint entry. For a joint snapshot they
    // preserve that predecessor and identify the current joint entry.
    std::vector<uint32_t> PreviousVoters;
    uint64_t PreviousConfigurationIndex = 0, PreviousConfigurationTerm = 0;
    uint64_t PreviousJointIndex = 0, PreviousJointTerm = 0;
    // Bounded, contiguous committed history for online recovery of stores that
    // missed more than one compaction. Legacy snapshots retain only the tail.
    std::vector<TSnapshotConfigurationTransition> ConfigurationTransitions;
    // Runtime-only quota lease for the retained application image. These
    // fields are neither serialized nor part of snapshot identity.
    mutable std::shared_ptr<void> HeapReservation;
    mutable std::shared_ptr<TSnapshotInstallBudget> HeapReservationBudget;
    size_t DataSize() const;
    uint64_t HeapBytes() const;
    size_t ReadDataRange(uint64_t offset, std::span<char> destination) const;
    std::string MaterializeData() const;
    bool HasConfigurationLineage() const { return !PreviousVoters.empty(); }
    bool HasStablePredecessor() const { return StableConfiguration && !PreviousVoters.empty(); }
    bool IsJoint() const { return !JointVoters.empty() || (!StableConfiguration && (ConfigurationIndex || ConfigurationTerm)); }
    bool HasConfigurationMetadata() const { return StableConfiguration || IsJoint(); }
    bool operator==(const TSnapshot& other) const;
};

// Copies the snapshot boundary and membership metadata without copying or
// retaining its application payload.
TSnapshot SnapshotMetadataOnly(const TSnapshot& snapshot);

// Shares an aggregate heap limit across snapshot transfers and retained images.
// Temporary file staging uses a separate budget. Callers can supply shared
// custom budgets through Raft limits.
class TSnapshotInstallBudget : public std::enable_shared_from_this<TSnapshotInstallBudget> {
public:
    class TReservation {
    public:
        ~TReservation() { Budget->Release(Bytes); }
    private:
        friend class TSnapshotInstallBudget;
        TReservation(std::shared_ptr<TSnapshotInstallBudget> budget, uint64_t bytes)
            : Budget(std::move(budget)), Bytes(bytes) { }
        std::shared_ptr<TSnapshotInstallBudget> Budget;
        uint64_t Bytes;
    };

    static constexpr uint64_t DefaultMaxBytes = 256ULL * 1024 * 1024;

    explicit TSnapshotInstallBudget(uint64_t maxBytes = DefaultMaxBytes,
            std::shared_ptr<TProcessMemoryBudget> processBudget = {})
        : MaxBytes(maxBytes)
        , ProcessBudget(std::move(processBudget)) {
        if (!MaxBytes) throw std::invalid_argument("Snapshot install budget must be positive");
    }

    static std::shared_ptr<TSnapshotInstallBudget> DefaultProcessBudget() {
        static auto budget = std::make_shared<TSnapshotInstallBudget>(DefaultMaxBytes,
            TProcessMemoryBudget::DefaultProcessBudget());
        return budget;
    }

    // Disk staging has its own quota and does not consume the process heap cap.
    static std::shared_ptr<TSnapshotInstallBudget> DefaultStagingBudget() {
        static auto budget = std::make_shared<TSnapshotInstallBudget>();
        return budget;
    }

    std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget() const {
        std::lock_guard lock(Mutex);
        return ProcessBudget;
    }

    // Attach legacy standalone budgets to the process root before they are
    // published to Raft. Existing reservations are imported atomically.
    bool BindProcessMemoryBudget(std::shared_ptr<TProcessMemoryBudget> processBudget) {
        if (!processBudget) return false;
        std::lock_guard lock(Mutex);
        if (ProcessBudget) return ProcessBudget == processBudget;
        if (!processBudget->TryReplace(EProcessMemoryCategory::SnapshotHeap,
                0, 0, 0, Used))
            return false;
        ProcessBudget = std::move(processBudget);
        return true;
    }

    std::shared_ptr<TReservation> TryReserveLease(uint64_t bytes) {
        if (!bytes) return {};
        {
            std::lock_guard lock(Mutex);
            if (Used > MaxBytes || bytes > MaxBytes - Used) return {};
            if (ProcessBudget && !ProcessBudget->TryReplace(
                    EProcessMemoryCategory::SnapshotHeap, 0, 0, 0, bytes))
                return {};
            Used += bytes;
        }
        TReservation* lease = nullptr;
        try {
            lease = new TReservation(shared_from_this(), bytes);
        } catch (...) {
            Release(bytes);
            throw;
        }
        // If allocating the shared_ptr control block throws, its constructor
        // deletes lease, which releases the charge exactly once.
        return std::shared_ptr<TReservation>(lease);
    }

    std::shared_ptr<void> TryReserve(uint64_t bytes) { return TryReserveLease(bytes); }

    // Adjust a lease created by TryReserveLease. Shrinking never fails; growing
    // atomically checks the shared limit before changing the charged byte count.
    bool TryResize(const std::shared_ptr<TReservation>& reservation, uint64_t bytes) {
        if (!reservation) return bytes == 0;
        if (reservation->Budget.get() != this)
            throw std::invalid_argument("Snapshot reservation belongs to a different budget");
        std::lock_guard lock(Mutex);
        const auto previous = reservation->Bytes;
        if (bytes > previous) {
            const auto additional = bytes - previous;
            if (Used > MaxBytes || additional > MaxBytes - Used) return false;
        }
        if (ProcessBudget && !ProcessBudget->TryReplace(
                EProcessMemoryCategory::SnapshotHeap, 0, previous, 0, bytes))
            return false;
        if (bytes > previous) {
            const auto additional = bytes - previous;
            Used += additional;
        } else {
            Used -= previous - bytes;
        }
        reservation->Bytes = bytes;
        return true;
    }

    uint64_t UsedBytes() const {
        std::lock_guard lock(Mutex);
        return Used;
    }

    uint64_t LimitBytes() const { return MaxBytes; }

private:
    void Release(uint64_t bytes) noexcept {
        std::lock_guard lock(Mutex);
        if (bytes > Used) std::terminate();
        if (ProcessBudget)
            ProcessBudget->Release(EProcessMemoryCategory::SnapshotHeap, 0, bytes);
        Used -= bytes;
    }

    const uint64_t MaxBytes;
    std::shared_ptr<TProcessMemoryBudget> ProcessBudget;
    mutable std::mutex Mutex;
    uint64_t Used = 0;
};

std::string EncodeSnapshot(const TSnapshot& snapshot);
TSnapshot DecodeSnapshot(std::string_view bytes);
// Decodes metadata from a complete range-readable image while retaining its
// application-payload range instead of allocating another full image buffer.
TSnapshot DecodeSnapshotBacked(std::string_view bytes,
    std::shared_ptr<const TSnapshotDataSource> image);
// Reuses the input allocation for application data after the image checksum
// and metadata validate, avoiding another full-size copy during installation.
TSnapshot DecodeSnapshotOwned(std::string&& bytes);
struct TSnapshotEncoding;
// Keeps only serialized metadata and the image checksum. The snapshot must
// remain immutable while ranges are copied from this prepared encoding.
std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(const TSnapshot& snapshot);
std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
    const TSnapshot& snapshot, size_t maxConfigurationTransitions);
// Omitting membership history emits only the active stable/joint identity.
std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
    const TSnapshot& snapshot, size_t maxConfigurationTransitions, bool includeMembershipHistory);
// CRC-32 of the application payload alone. Passing it to
// PrepareSnapshotEncoding derives the image checksum for any metadata format
// without reading the payload again; it must have been computed from this
// snapshot's payload.
uint32_t SnapshotPayloadChecksum(const TSnapshot& snapshot);
std::shared_ptr<const TSnapshotEncoding> PrepareSnapshotEncoding(
    const TSnapshot& snapshot, size_t maxConfigurationTransitions, bool includeMembershipHistory,
    uint32_t payloadChecksum);
uint64_t SnapshotEncodingSize(const TSnapshotEncoding& encoding);
void CopySnapshotEncodingRange(const TSnapshot& snapshot, const TSnapshotEncoding& encoding,
    uint64_t offset, char* destination, size_t length);

// Versioned transfer manifest separates bounded Raft metadata from the
// immutable application payload source. Checksum retains the complete-image
// CRC semantics used by the existing snapshot codec.
struct TSnapshotTransferManifest {
    static constexpr uint32_t CurrentVersion = 1;
    uint32_t Version = CurrentVersion;
    std::string Metadata;
    uint64_t PayloadBytes = 0;
    uint32_t Checksum = 0;
};
TSnapshotTransferManifest PrepareSnapshotTransferManifest(const TSnapshot& snapshot,
    size_t maxConfigurationTransitions = TSnapshot::MaxConfigurationTransitions,
    bool includeMembershipHistory = true);
TSnapshotTransferManifest PrepareSnapshotTransferManifest(
    const TSnapshot& snapshot, const TSnapshotEncoding& encoding);
// Validates the manifest and payload ranges without joining them into a
// complete encoded image. The returned snapshot retains the supplied source.
TSnapshot DecodeSnapshotTransferManifest(const TSnapshotTransferManifest& manifest,
    std::shared_ptr<const TSnapshotDataSource> payload);

// Validate metadata and size without copying the application image.
void ValidateSnapshot(const TSnapshot& snapshot);
// Preserve a trusted stable identity on legacy refresh and validate snapshot
// configuration continuity: stable -> joint -> stable, with voter-set checks.
void PreserveStableSnapshotIdentity(const TSnapshot* current, TSnapshot& incoming);
TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm);
TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm,
    std::shared_ptr<TSnapshotInstallBudget> heapBudget);
// When a staging directory is supplied, incremental application writers emit
// into an anonymous file and retain its quota lease with the range-backed image.
TSnapshot CaptureSnapshot(const TRaft& raft, const IRsm& rsm,
    std::shared_ptr<TSnapshotInstallBudget> heapBudget,
    std::shared_ptr<TSnapshotInstallBudget> stagingBudget,
    std::string_view stagingDirectory,
    uint64_t maxImageBytes = TSnapshot::MaxBytes);
// Startup only, with an application behind the snapshot and
// a matching local boundary/log. This can recover an app left behind by a crash
// after durable Raft snapshot publication.
void RestoreSnapshot(const TSnapshot& snapshot, const TRaft& raft, IRsm& rsm);

class TSnapshotStore {
public:
    enum class EStage { TempCreated, Written, FileSynced, Renamed, DirectorySynced };
    using THook = std::function<void(EStage)>;
    // Linux atomic publication, exclusive writer lock, bounded reads and CRC32.
    TSnapshotStore(const std::string& name, uint32_t id, THook hook = {});
    ~TSnapshotStore();
    TSnapshotStore(const TSnapshotStore&) = delete;
    TSnapshotStore& operator=(const TSnapshotStore&) = delete;
    std::optional<TSnapshot> Load();
    // Standalone checkpoint export, not the compaction commit point. Failure is
    // catchable when the authoritative snapshot/log remains in the Raft state.
    void Save(const TSnapshot& snapshot);
private:
    struct TImpl;
    std::unique_ptr<TImpl> Impl;
};
