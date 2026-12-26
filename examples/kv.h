#pragma once

#include <deque>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <miniraft/raft.h>

#include "kv_ops.h"

class TKv: public IRsm, public IStreamingSnapshotWriterRsm, public ILeadershipObserver, public IStreamingRsm {
public:
    TKv();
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
    // A lease: the time to live it was granted, in seconds, and its keys
    // (derived from the records, kept for revocation).
    struct TLease {
        int64_t Ttl = 0;
        std::set<std::string, std::less<>> Keys;
    };
    using TLeases = std::map<int64_t, TLease>;
    // Everything a snapshot holds.
    struct TImage {
        TEntries Entries;
        TLeases Leases;
        uint64_t Revision = 0;
    };

    // An extended range read, as Read answers it.
    NKvOps::TRangeResult Range(const NKvOps::TRangeOp& range) const;
    // Applies a transaction at index, all or nothing: an error (the key of
    // an IgnoreValue put missing, a result too large to send) changes nothing
    // and throws TMessageError.
    // encoded, when given, receives the result in its response encoding.
    NKvOps::TTxnResult ApplyTxn(const NKvOps::TTxn& txn, uint64_t index, std::string* encoded = nullptr);
    // Applies a lease grant or revoke at index, or throws TMessageError and
    // changes nothing (docs/kv-leases.md).
    NKvOps::TLeaseResult ApplyLease(const NKvOps::TLeaseRequest& request, uint64_t index);
    // Answers a keep-alive, time-to-live or list read. Keep-alives and
    // time-to-live need this node to lead.
    NKvOps::TLeaseResult ReadLease(const NKvOps::TLeaseRequest& request);

    // Lease expiry is decided by the leader alone, on its own monotonic
    // clock: each lease has a deadline here that a grant or keep-alive moves
    // to now + its time to live, and that taking over leadership moves to
    // now + its time to live + extension. Nothing of it is replicated.
    void SetLeaseClock(std::shared_ptr<ITimeSource> clock, ITimeSource::Time::duration extension);
    // While leading: the leases whose deadline has passed, for the caller
    // to revoke through the log. Each is offered once, then again only if
    // its revoke has not applied within the extension.
    std::vector<int64_t> TakeExpiredLeases();
    bool IsLeading() const { return Leading; }
    void OnLeadershipStarted(uint64_t term) override;
    void OnLeadershipStopped(uint64_t term) override;

    const TLeases& Leases() const { return L; }

    // Watches (docs/kv-watches.md). Each node serves its own from what it
    // applies, keeping a bounded history of recent changes so a watch can
    // start at a past revision.
    void OnStreamRequest(TMessageHolder<TCommandRequest> request, const std::shared_ptr<TPushStream>& stream,
                         bool opened) override;
    void OnStreamClosed(const std::shared_ptr<TPushStream>& stream) override;
    // Sends a progress frame to each watch that asked for them and had no
    // frame since the last call.
    void NotifyWatchProgress();
    void SetWatchHistoryLimits(size_t maxEvents, uint64_t maxBytes);
    // Every change after this revision is in the history.
    uint64_t WatchCompactRevision() const { return CompactRevision; }
    // The store's revision: the index of the last entry that changed a key,
    // 0 before any. Unlike the applied index it does not move on entries that
    // change no key (a new leader's, a configuration's, a lease grant), so,
    // as etcd's, it moves only when the keys do (docs/kv-revisions.md).
    uint64_t CurrentRevision() const { return Revision; }
    // A hash of every key with its value, revisions, version and lease, in key
    // order: equal on replicas at the same revision (the gateway's HashKV).
    // Not etcd's hash, so compare it only between kv nodes. Walks the store.
    uint32_t HashKeys() const;
    size_t WatchCount() const { return Watches.size(); }

protected:
    void InstallSnapshotImage(TImage&& image, uint64_t index);
    const TEntries& Entries() const { return H; }

private:
    void ResetLeaseDeadlines(ITimeSource::Time::duration extra);

    struct TEvent {
        uint64_t Revision = 0;
        std::string Key;
        std::optional<TRecord> Record;  // None: deleted.
        std::optional<TRecord> Prev;
    };
    struct TWatch {
        NKvOps::TWatchRequest Request;
        std::shared_ptr<TPushStream> Stream;
        bool Sent = false;  // A frame went out since the last progress round.
    };
    // Adds the events of the entry at index to the history and sends them.
    void PublishEvents(uint64_t index, std::vector<TEvent> events);
    // Sends events of one revision to a watch; false if its stream failed.
    using THistoryIterator = std::deque<TEvent>::const_iterator;
    bool Deliver(TWatch& watch, uint64_t revision, THistoryIterator first, THistoryIterator last);
    void ResetHistory(uint64_t index, const std::string& reason);

    TEntries H;
    TLeases L;
    // Leader-local lease timing.
    std::shared_ptr<ITimeSource> Clock;
    ITimeSource::Time::duration Extension;
    bool Leading = false;
    std::map<int64_t, ITimeSource::Time> Deadlines;
    std::map<int64_t, ITimeSource::Time> Revoking;  // Offered for revocation at.
    // Watch history and the open watches.
    std::deque<TEvent> History;
    uint64_t HistoryBytes = 0;
    uint64_t CompactRevision = 0;
    uint64_t Revision = 0;
    size_t MaxHistoryEvents = 10000;
    uint64_t MaxHistoryBytes = 16 << 20;
    std::map<const TPushStream*, TWatch> Watches;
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
    using TKv::InstallSnapshotImage;
    bool RetainedSnapshotSources = false;
};
