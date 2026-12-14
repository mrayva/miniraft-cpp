#pragma once
#include "state.h"
#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

class TConfigurationHistory;

struct TLegacyDiskStateMigrationInfo {
    uint64_t CurrentTerm = 0;
    uint32_t VotedFor = 0;
    uint64_t LastLogIndex = 0;
    uint64_t LastLogTerm = 0;
    uint64_t CommitIndex = 0;
    uint64_t SnapshotIndex = 0;
    uint64_t SnapshotTerm = 0;
};

// Check or migrate an offline TDiskState store. The caller must supply the
// independently verified original voter set and commit boundary. Retained
// configuration entries and compacted snapshot history are validated from
// that voter-set baseline.
//
// A snapshot whose payload lives in an application generation needs that
// application's resolver to be read. Migration keeps the generation reference,
// and with a resolver writes the same metadata-only image a live store would.
TLegacyDiskStateMigrationInfo CheckLegacyDiskStateMigration(
    const std::string& legacyBase, uint32_t nodeId,
    const std::vector<uint32_t>& trustedVoters, uint64_t commitIndex,
    TApplicationSnapshotGenerationResolver generationResolver = {});
TLegacyDiskStateMigrationInfo MigrateLegacyDiskState(
    const std::string& legacyBase, const std::string& durableBase, uint32_t nodeId,
    const std::vector<uint32_t>& trustedVoters, uint64_t commitIndex,
    TApplicationSnapshotGenerationResolver generationResolver = {});

// Linux: atomic hard-state + snapshot + suffix replacement, with file/directory
// fsync. Snapshot sidecars are immutable between snapshots, so ordinary
// updates append to the selected log generation and publish a small manifest.
class TDurableState : public IState, public ILargeSnapshotState {
public:
    // Sidecars and generations are files, mapped rather than read into memory.
    bool SupportsLargeSnapshots() const override { return true; }
    enum class EStage {
        TempCreated, PayloadStarted, Written, FileSynced, Renamed, DirectorySynced,
        SnapshotTempCreated, SnapshotWritten, SnapshotFileSynced, SnapshotRenamed,
        SnapshotDirectorySynced,
        LogTempCreated, LogWritten, LogFileSynced, LogRenamed, LogDirectorySynced,
        LogAppendStarted, LogAppendWritten, LogAppendFileSynced,
        // An adopted snapshot payload (TOptions::AdoptSnapshotPayload): its
        // data is on disk, then its final name is visible. Both precede the
        // metadata sidecar, which records no payload.
        PayloadFileSynced, PayloadRenamed
    };
    // Diagnostics: where the last snapshot publication spent its time. Each
    // stage's entry is the time since the stage before it (the first, since
    // the publication began), so PayloadFileSynced is the payload's fsync
    // and link, SnapshotDirectorySynced the directory sync after the
    // sidecar and log renames, and DirectorySynced the manifest's. Read it
    // on the thread that installs snapshots.
    struct TSnapshotPublicationTimings {
        uint64_t Index = 0;
        std::array<std::chrono::nanoseconds, size_t(EStage::PayloadRenamed) + 1> Stages{};
        // Waiting for queued publications to finish first (asynchronous
        // publication only), and removing the files it replaced, after it.
        std::chrono::nanoseconds QueueDrain{}, RemoveReplaced{};
        std::chrono::nanoseconds Total() const {
            auto total = QueueDrain + RemoveReplaced;
            for (auto stage : Stages) total += stage;
            return total;
        }
    };
    const TSnapshotPublicationTimings& LastSnapshotPublicationTimings() const;
    // Diagnostics/fault injection. Throwing from this hook during a live
    // operation is fatal, just like an I/O failure.
    using THook = std::function<void(EStage)>;
    // Supplying a generation resolver enables metadata-only snapshot sidecars
    // when a published application generation is referenced. The resolver is
    // called before publication and during recovery, and must return an
    // immutable range-readable source matching the reference.
    TDurableState(const std::string& name, uint32_t id, THook hook = {},
        TApplicationSnapshotGenerationResolver generationResolver = {});
    // What to do about a store that does not exist yet. A voter whose
    // storage is lost must not come back under its old ID with an empty
    // store: it no longer knows whom it voted for or which entries it
    // acknowledged, and its votes can elect a leader that lacks committed
    // entries. Servers should open with OpenExisting and use CreateNew only
    // when a node runs for the first time (docs/durable-state.md, "Lost
    // storage").
    enum class EOpen {
        CreateIfMissing,  // Create an absent store, open an existing one.
        OpenExisting,     // Throw if the store is absent; change nothing.
        CreateNew,        // Throw if any file of the store exists.
    };
    // Whether any file of node id's store exists beside name: the manifest,
    // its lock or temporary image, a snapshot sidecar, payload or log
    // generation, or a legacy TDiskState file of the same base name.
    static bool StoreExists(const std::string& name, uint32_t id);
    struct TOptions {
        // Publish on a dedicated I/O thread (docs/storage-off-event-loop-design.md,
        // phase 3): a mutation returns once its publication is prepared, and
        // DurableTicket(), DurableIndex() and the completion callback report
        // when it is on disk. Snapshot images are still written synchronously,
        // after the queue drains. Recovery always runs synchronously.
        bool AsyncPublication = false;
        // A mutation blocks while the queue holds this much (backpressure).
        size_t MaxQueuedBytes = size_t(64) << 20;
        size_t MaxQueuedPublications = 4096;
        // Tests and simulations: no I/O thread. Publications queue until
        // ExecuteQueuedPublication() runs one on the caller's thread, so the
        // caller decides when each becomes durable. The queue never blocks;
        // a drain (before a snapshot image or a new log generation) runs what
        // is queued inline; destroying the store discards the queue, as a
        // crash would.
        bool ManualExecution = false;
        // Keep a snapshot's payload in a file of its own, bound in the
        // manifest by length and CRC-32, beside a metadata-only sidecar
        // (docs/large-snapshot-design.md). A payload whose source is an
        // immutable file with a known checksum (ISnapshotDataFile and
        // ISnapshotDataChecksum, such as a staged capture) is linked into
        // place rather than copied and hashed. Other payloads are written
        // into the sidecar as before. Stores using it need this version or
        // later to open; reading them never depends on this option.
        bool AdoptSnapshotPayload = false;
        // Copy an adoptable payload instead of linking it: for tests, and
        // forced anyway when the source is on another filesystem.
        bool CopySnapshotPayload = false;
        // With AsyncPublication: publish local compactions in two phases
        // (docs/large-snapshot-design.md). The payload and sidecar are
        // written in the background with no ticket while manifests keep
        // naming the previous snapshot; the next publication after they are
        // ready switches to the new one. Compactions with an application
        // generation reference, and received snapshots, stay synchronous.
        bool AsyncCompaction = false;
        EOpen Open = EOpen::CreateIfMissing;
        // Bind these voters (the node's initial voter set, sorted) in a new
        // store's first publication, so the store is never on disk without its
        // binding. Raft binds a fresh store itself, but with AsyncPublication
        // that write can trail by seconds on a loaded disk, and a node stopped
        // in between could not restart without voter proof
        // (docs/legacy-voter-proof-startup.md). An existing store ignores them;
        // Raft checks any binding against its configured voters.
        std::vector<uint32_t> InitialVoters;
    };
    TDurableState(const std::string& name, uint32_t id, TOptions options, THook hook = {},
        TApplicationSnapshotGenerationResolver generationResolver = {});
    uint64_t MutationTicket() const override;
    uint64_t DurableTicket() const override;
    bool PublishesAsynchronously() const override;
    // Called on the I/O thread after each write, with the newest ticket it
    // made durable (one write can cover several coalesced publications).
    void SetCompletionCallback(std::function<void(uint64_t ticket)> callback) override;
    uint64_t PreparedIndex() const override;
    // Blocks until every queued publication is durable.
    void WaitDurable();
    // A local compaction (TOptions::AsyncCompaction): the current view takes
    // the snapshot at once, and its files are written in the background.
    // Without the option, the same as installing it. Raft calls it for a
    // permit marked LocalCompaction().
    void InstallLocalCompaction(std::shared_ptr<const TSnapshot> snapshot,
        std::optional<TSnapshotCompactionCertificate> certificate = {});
    // A compaction whose switch is not yet prepared.
    bool HasPendingCompaction() const;
    void PublishPendingSnapshot() override;
    // TOptions::ManualExecution: write a pending compaction's files on the
    // caller's thread. False when there is none, or they are written.
    bool ExecutePendingCompactionFiles();
    // Publications queued or being written (for tests and diagnostics).
    size_t PendingPublications() const;
    // Writes the I/O thread has made; consecutive queued publications that
    // only append to the same log generation share one (for tests).
    uint64_t PublicationWrites() const;
    // TOptions::ManualExecution: write the oldest queued publication, with
    // those coalesced into it. Returns false if none was queued.
    bool ExecuteQueuedPublication();
    ~TDurableState() override;
    TDurableState(const TDurableState&) = delete;
    TDurableState& operator=(const TDurableState&) = delete;
    void RemoveLast() override;
    void Append(TMessageHolder<TLogEntry> entry) override;
    void AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries) override;
    void AppendBatchAndCommit(
        const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override;
    void ReplaceSuffixAndAppendBatch(uint64_t firstIndex,
        const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override;
    TMessageHolder<TLogEntry> Get(int64_t index) const override;
    uint64_t RetainedLogTerm(int64_t index) const override;
    uint64_t RetainedLogFlags(int64_t index) const override;
    void Commit() override;
    bool SupportsDeferredSync() const override { return true; }
    void AppendDeferred(TMessageHolder<TLogEntry> entry) override;
    uint64_t DurableIndex() const override;
    void Flush() override;
    bool SupportsCommitIndexPersistence() const override { return true; }
    bool SupportsSnapshots() const override { return true; }
    bool SupportsInstallSnapshot() const override { return true; }
    std::shared_ptr<const TSnapshot> GetSnapshot() const override;
    std::optional<TApplicationSnapshotGenerationReference>
    GetApplicationSnapshotGenerationReference() const override;
    void InstallSnapshot(const TSnapshot& snapshot) override;
    void InstallRaftSnapshot(const TSnapshot& snapshot,
        const TRaftInstallSnapshotPermit& permit) override;
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit) override;
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation) override;
    void InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) override;
    std::optional<TSnapshotCompactionCertificate> GetSnapshotCompactionCertificate() const override;
    bool SupportsVoterBinding() const override { return true; }
    bool HasUnboundRecoveredState() const override;
    std::vector<uint32_t> GetBoundVoters() const override;
    void BindVoters(const std::vector<uint32_t>& voters) override;
    void MarkRaftStarted() override;
    // Explicit legacy migration. Call before constructing TRaft. The caller
    // asserts that voters is the complete original fixed set, verified outside
    // this store.
    // The dry run reports on-disk consistency only; it cannot prove the
    // operator-supplied voter set is complete. It returns false with a
    // diagnostic in reason on failure, clears reason on success, and never
    // publishes state.
    bool CanBindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters,
        std::string* reason = nullptr) const;
    void BindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters);
    // Migrates a recovered unbound image when its snapshot carries complete
    // membership lineage from the trusted original set. commitIndex must come
    // from an independent application/deployment record.
    bool CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, std::string* reason = nullptr) const;
    void BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex);
    // Variant for a compacted snapshot whose bounded embedded history no longer
    // reaches the original voter set. The caller supplies independently
    // verified complete history through the snapshot boundary.
    bool CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory& history,
        std::string* reason = nullptr) const;
    void BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory& history);
private:
    TDurableState(const std::string& name, uint32_t id, EOpen openMode, THook hook,
        TApplicationSnapshotGenerationResolver generationResolver,
        const std::vector<uint32_t>& initialVoters = {});
    friend TLegacyDiskStateMigrationInfo MigrateLegacyDiskState(
        const std::string&, const std::string&, uint32_t,
        const std::vector<uint32_t>&, uint64_t, TApplicationSnapshotGenerationResolver);
    void ValidateTrustedLegacyVoterBaseline(const std::vector<uint32_t>& voters) const;
    void ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) const;
    void ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory* history) const;
    void InstallSnapshotImpl(const TSnapshot& snapshot, bool configurationHistoryValidated);
    void InstallSnapshotImpl(std::shared_ptr<const TSnapshot> snapshot,
        std::optional<TApplicationSnapshotGenerationReference> generation = {});
    void InstallValidatedSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        std::optional<TApplicationSnapshotGenerationReference> generation = {},
        std::optional<TSnapshotCompactionCertificate> certificate = {});
    struct TImpl;
    std::unique_ptr<TImpl> Impl;
    void Publish();
    // Publish() in three steps (docs/storage-off-event-loop-design.md, phase
    // 3): Prepare reads and validates the state and decides every byte and
    // name; Execute only performs the file operations, with the stage hooks
    // in their usual order; Apply records what was published.
    struct TPublication;
    TPublication PreparePublication() const;
    void ExecutePublication(TPublication& publication) const;
    // ExecutePublication's first part for a snapshot publication: the
    // payload and sidecar, written, synced and renamed. They depend on no
    // queued publication, so asynchronous mode writes them before draining
    // the queue; the directory sync before the manifest covers them.
    void WriteSnapshotFiles(TPublication& publication) const;
    // Wait until a pending compaction's files are written (or write them,
    // with ManualExecution), then prepare its switch.
    void WaitPendingCompactionFiles();
    void CompletePendingCompaction();
    void ApplyValidatedSnapshot(std::shared_ptr<const TSnapshot> saved,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate);
    void BeginSnapshotTimings(const TPublication& publication) const;
    void WriteSnapshotPayload(TPublication& publication) const;
    void ServeHeldCaptureFromPayloadFile(const TPublication& files);
    void ApplyPublication(const TPublication& publication);
    // ApplyPublication's two halves: the published counters, which advance as
    // soon as a publication is prepared in asynchronous mode, and removing the
    // files it replaced, once it is on disk.
    void ApplyCounters(const TPublication& publication);
    void RemoveReplacedFiles(const TPublication& publication) const;
    void PublisherLoop();
    bool RunQueuedPublication(bool wait);
    void Stage(TMessageHolder<TLogEntry> entry);
};
