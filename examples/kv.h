#pragma once

#include <map>
#include <memory>
#include <string>

#include <miniraft/raft.h>

#include "kv_ops.h"

class TKv: public IRsm, public IStreamingSnapshotWriterRsm {
public:
    void Validate(TMessageHolder<TCommandRequest> message) const override;
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest> message, uint64_t index) override;
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> message, uint64_t index) override;
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> message) override;
    std::string SaveSnapshot() const override;
    void WriteSnapshot(uint64_t index, ISnapshotSink& sink) const override;
    std::optional<uint64_t> SnapshotSizeUpperBound() const override;
    void ValidateSnapshot(std::string_view bytes, uint64_t index) const override;
    void LoadSnapshot(std::string_view bytes, uint64_t index) override;
    bool SupportsApplicationSnapshotInstall() const override { return true; }

    // Values are immutable and shared: a write replaces the pointer, so a
    // frozen snapshot image keeps the values it was captured with.
    using TValue = std::shared_ptr<const std::string>;
    // A key's revisions are Raft log indexes (docs/kv-revisions.md).
    struct TRecord {
        TValue Value;
        uint64_t CreateRevision = 0;
        uint64_t ModRevision = 0;
        uint64_t Version = 0;
        uint64_t Lease = 0;
    };
    // Ordered, for range reads and for snapshots in key order.
    using TEntries = std::map<std::string, TRecord, std::less<>>;

    // An extended range read, as Read answers it.
    NKvOps::TRangeResult Range(const NKvOps::TRangeOp& range) const;
    // Applies a transaction at index, all or nothing: an error (the key of
    // an IgnoreValue put missing, a result too large to send) changes nothing
    // and throws TMessageError.
    // encoded, when given, receives the result in its response encoding.
    NKvOps::TTxnResult ApplyTxn(const NKvOps::TTxn& txn, uint64_t index, std::string* encoded = nullptr);

protected:
    void InstallSnapshotEntries(TEntries&& entries, uint64_t index);
    const TEntries& Entries() const { return H; }

private:
    TEntries H;
};

// Range-based installer variant for deployments that enable disk-staged
// InstallSnapshot. It validates into a temporary map, then swaps it in after
// Raft has durably published the snapshot.
class TStreamingKv final : public TKv, public IStreamingSnapshotInstallRsm, public IStreamingSnapshotRsm {
public:
    std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
        const TSnapshotDataSource& source, uint64_t index) override;
    // With retained snapshot sources on, a capture gets a frozen image that
    // shares the map's immutable values: capture then costs a sort of the
    // keys, not a write of the image (ISnapshotSourceRetainable). Off, it
    // returns null and capture uses WriteSnapshot.
    std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t index) const override;
    void EnableRetainedSnapshotSources() { RetainedSnapshotSources = true; }

private:
    struct TInstallation;
    bool RetainedSnapshotSources = false;
};
