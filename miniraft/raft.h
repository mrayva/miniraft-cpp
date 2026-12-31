#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <queue>
#include <set>
#include <deque>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "messages.h"
#include "timesource.h"
#include "state.h"
#include "quorum.h"
#include "configuration.h"
#include "idempotency.h"
#include "compaction_certificate.h"
#include "membership_target.h"

struct INode {
    virtual ~INode() = default;
    virtual void Send(TMessageHolder<TMessage> message) = 0;
    // Bounded transports may reject best-effort protocol work without
    // throwing. Existing transports remain source compatible by default.
    virtual bool TrySend(TMessageHolder<TMessage> message) {
        Send(std::move(message));
        return true;
    }
    virtual void Drain() = 0;
    // False until the transport has positively negotiated the extended route.
    virtual bool SupportsExtendedForwarding() const { return false; }
    virtual bool SupportsSessionizedForwarding() const { return false; }
    virtual bool SupportsSnapshotTransferManifest() const { return false; }
};

// Optional transport contract for peers that report retained partial-snapshot
// progress when a sender restarts its volatile transfer cursor.
struct ISnapshotTransferResumeNode {
    virtual ~ISnapshotTransferResumeNode() = default;
    virtual bool SupportsSnapshotTransferResume() const = 0;
    virtual bool SupportsDurableSnapshotTransferResume() const { return false; }
    virtual bool SupportsSnapshotTransferWindow() const { return false; }
    // The peer runs in large-image mode and accepts manifest transfers above
    // TSnapshot::MaxStreamedBytes.
    virtual bool SupportsSnapshotTransferLarge() const { return false; }
    // True while the transport does not yet know which snapshot formats the
    // peer supports: it is disconnected or still probing its capabilities.
    // A leader then sends no snapshot data instead of falling back to the
    // legacy format (or judging a large image too big for that format).
    virtual bool SnapshotTransferCapabilitiesPending() const { return false; }
};

// Immutable, range-readable application snapshot data. A source must remain
// stable until released and represent the requested applied index. Read returns
// the number of bytes copied; zero before Size() is reached is an error.
struct ISnapshotSource {
    virtual ~ISnapshotSource() = default;
    virtual uint64_t Size() const = 0;
    virtual size_t Read(uint64_t offset, std::span<char> destination) const = 0;
};

// Optional accounting contract for application snapshot sources. Implement
// this when the payload is not retained in heap memory (for example, when
// reads are served from a file). The returned value must remain a valid upper
// bound while the source is retained. Unmarked sources are charged by Size().
struct ISnapshotSourceHeapUsage {
    virtual ~ISnapshotSourceHeapUsage() = default;
    virtual uint64_t HeapBytes() const = 0;
};

// Optional contract for an immutable source that is cheap to keep alive, for
// example one that shares immutable values with the live application state.
// When capture would otherwise copy it into a staging file (large-image mode),
// it keeps the source in memory instead, charged to the snapshot heap budget
// for HeapBytes() (Size() if unmarked), provided the budget admits it. A
// durable store adopting payloads then writes it to a payload file off the
// Raft worker (TDurableState::TOptions::AsyncCompaction) and releases it.
struct ISnapshotSourceRetainable {
    virtual ~ISnapshotSourceRetainable() = default;
};

// Optional application contract for range-readable snapshot capture. Keeping
// this separate from IRsm preserves the existing application's virtual ABI.
struct IStreamingSnapshotRsm {
    virtual ~IStreamingSnapshotRsm() = default;
    virtual std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t index) const = 0;
};

// Optional incremental capture contract. When present, Raft prefers this writer
// over SaveSnapshot(); an available range-readable source takes precedence.
// Writes are consumed synchronously; the sink applies the Raft image limit and
// charges each growth before it allocates the corresponding bytes. Implementors
// should propagate Write failures and emit one immutable image for the requested
// applied index.
struct ISnapshotSink {
    virtual ~ISnapshotSink() = default;
    virtual void Write(std::span<const char> bytes) = 0;
};

struct IStreamingSnapshotWriterRsm {
    virtual ~IStreamingSnapshotWriterRsm() = default;
    virtual void WriteSnapshot(uint64_t index, ISnapshotSink& sink) const = 0;
};

// Optional two-phase application snapshot installation. Preparation validates
// and stages an image without changing application state. Install publishes
// that same staged image after Raft has durably published its snapshot. The
// installer must be installed or destroyed before its RSM is destroyed.
struct IStagedSnapshotInstallation {
    virtual ~IStagedSnapshotInstallation() = default;
    virtual void Install() = 0;
};

struct IStagedSnapshotRsm {
    virtual ~IStagedSnapshotRsm() = default;
    virtual std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
        std::string_view bytes, uint64_t index) = 0;
};

// Optional range-based counterpart for RSMs that can validate and stage a
// snapshot without first materializing its application payload in memory.
struct IStreamingSnapshotInstallRsm {
    virtual ~IStreamingSnapshotInstallRsm() = default;
    virtual std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
        const TSnapshotDataSource& source, uint64_t index) = 0;
};

// CommandRequest -> Write? -> LogEntry -> Append -> Committed As Index -> Applied As Index (Same) -> Index -> CommandResponse
// CommandRequest -> Read? -> CurrentIndex (fixate) >= CommittedIndex -> CommandResponse
struct IRsm {
    virtual ~IRsm() = default;
    // Check application wire shape before queueing/forwarding; must not mutate state.
    virtual void Validate(TMessageHolder<TCommandRequest>) const {}
    virtual TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest> message, uint64_t index) = 0;
    // Applies a committed entry and advances LastAppliedIndex to index. If it
    // throws it must leave the entry unapplied, LastAppliedIndex included:
    // TRequestProcessor::ProcessCommitted then throws TApplicationWriteError
    // and applies the entry again on its next call.
    virtual TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> message, uint64_t index) = 0;
    virtual TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> message) = 0;
    virtual std::string SaveSnapshot() const { throw std::logic_error("Application snapshots are unsupported"); }
    // Optional upper bound for SaveSnapshot(), IStreamingSnapshotRsm source data,
    // or IStreamingSnapshotWriterRsm output. Raft checks it against the
    // metadata-adjusted image limit. The writer sink can charge output
    // incrementally when no bound is available; legacy SaveSnapshot() capture
    // without a bound reserves the maximum accepted payload before the callback.
    virtual std::optional<uint64_t> SnapshotSizeUpperBound() const { return std::nullopt; }
    virtual void ValidateSnapshot(std::string_view, uint64_t) const { throw std::logic_error("Application snapshots are unsupported"); }
    // Implementations must validate completely before atomically replacing state
    // and LastAppliedIndex. Invoked at startup or during serialized installation;
    // a failure after durable installation is fatal and requires restart.
    virtual void LoadSnapshot(std::string_view, uint64_t) { throw std::logic_error("Application snapshots are unsupported"); }
    // True only when this application can validate and atomically restore the
    // snapshots it emits. Storage install support alone is not sufficient for a
    // peer that may receive a compacted prefix.
    virtual bool SupportsApplicationSnapshotInstall() const { return false; }

    // Durable RSMs restore this atomically with application data before constructing
    // TRequestProcessor. It must identify committed progress in the same Raft log.
    uint64_t LastAppliedIndex = 0;
};

// One server-pushed stream: frames sent to the connection that opened it,
// each a TCommandResponse with the opening request's cookie
// (docs/streams.md). Use it on the thread that applies entries.
class TPushStream {
public:
    uint32_t Cookie() const { return StreamCookie; }
    bool IsOpen() const { return Open; }
    // Sends a frame with ErrorCode Success. False once the stream is closed.
    // A frame the connection cannot queue ends the stream with Overloaded
    // (or, past the connection's reply bound, closes the connection) and
    // returns false. data must fit a frame.
    bool Push(std::string_view data, uint64_t index = 0);
    // Sends the last frame and closes the stream. Does nothing once closed.
    void End(uint32_t errorCode = TCommandResponse::StreamEnded, std::string_view data = {}, uint64_t index = 0);

private:
    friend class TRequestProcessor;
    TPushStream(std::shared_ptr<INode> client, uint32_t cookie, std::function<void(TPushStream&)> detach)
        : Client(std::move(client)), StreamCookie(cookie), Detach(std::move(detach)) { }
    void Close();

    std::shared_ptr<INode> Client;
    uint32_t StreamCookie = 0;
    bool Open = true;
    std::function<void(TPushStream&)> Detach;
};

// Optional: an application that also derives from this serves streams.
// TRequestProcessor gives it every EStream request; other applications
// answer them Unsupported.
struct IStreamingRsm {
    virtual ~IStreamingRsm() = default;
    // opened: the request's cookie opened this stream. Otherwise the cookie
    // names a stream still open on the connection (a cancel, say). Push to
    // the stream now or later; End it when done. A TMessageError ends it
    // with ApplicationRejected and the error text.
    virtual void OnStreamRequest(TMessageHolder<TCommandRequest> request,
                                 const std::shared_ptr<TPushStream>& stream, bool opened) = 0;
    // The stream's connection closed while it was open. Not called for a
    // stream closed by End or by a failed Push.
    virtual void OnStreamClosed(const std::shared_ptr<TPushStream>& stream) = 0;
};

// Optional: an application that also derives from this is told when its node
// starts and stops leading. OnLeadershipStarted(term) comes once the node
// leads term and has applied an entry of that term, its first, so the
// application has applied every entry committed before the term began.
// OnLeadershipStopped(term) comes once the node no longer leads that term: it
// stepped down, saw a later term, or lost leadership to expiration. A node
// can lead several terms; each start is followed by its stop before the next
// start. Both are called by TRequestProcessor on the thread that applies
// entries (ProcessCommitted and CheckStateChange), never during a Write.
// Leadership is a belief: another node may lead a later term before this one
// hears of it, so an application acting on it must still go through the log
// or confirm with a quorum.
struct ILeadershipObserver {
    virtual ~ILeadershipObserver() = default;
    virtual void OnLeadershipStarted(uint64_t term) = 0;
    virtual void OnLeadershipStopped(uint64_t term) = 0;
};

// Keeps a validated source-backed image alive when an RSM does not provide a
// staged installer. The retained lease prevents a second allocation and
// budget reservation after Raft has published the snapshot.
class TMaterializedSnapshotInstallation final : public IStagedSnapshotInstallation {
public:
    TMaterializedSnapshotInstallation(IRsm& application, std::string bytes, uint64_t index,
            std::shared_ptr<TSnapshotInstallBudget::TReservation> reservation)
        : Application(application)
        , Bytes(std::move(bytes))
        , Index(index)
        , Reservation(std::move(reservation)) { }

    void Install() override { Application.LoadSnapshot(Bytes, Index); }

private:
    IRsm& Application;
    std::string Bytes;
    uint64_t Index;
    std::shared_ptr<TSnapshotInstallBudget::TReservation> Reservation;
};

// Optional durable application snapshot-generation lifecycle. Preparation
// validates/stages an immutable generation without changing active state.
// Publish must make the generation durable before Raft publishes a reference;
// Activate switches the application to it after that Raft publication. A crash
// between the two publications leaves an unreferenced generation, which the
// application may collect. The generation ID is local to one replica and is
// never used as a peer's identifier.
struct IStagedApplicationSnapshotGeneration {
    virtual ~IStagedApplicationSnapshotGeneration() = default;
    virtual const TApplicationSnapshotGenerationReference& Reference() const = 0;
    virtual void Publish() = 0;
    virtual void Activate() = 0;
};

struct IApplicationSnapshotGenerationRsm {
    virtual ~IApplicationSnapshotGenerationRsm() = default;
    virtual std::unique_ptr<IStagedApplicationSnapshotGeneration>
        PrepareSnapshotGeneration(const TSnapshot& snapshot) = 0;
    virtual void ValidateSnapshotGeneration(
        const TApplicationSnapshotGenerationReference& reference, uint64_t index) const = 0;
    virtual void RestoreSnapshotGeneration(
        const TApplicationSnapshotGenerationReference& reference, uint64_t index) = 0;
};

inline std::unique_ptr<IStagedApplicationSnapshotGeneration> PrepareApplicationSnapshotGeneration(
        IRsm& rsm, const TSnapshot& snapshot) {
    auto* generations = dynamic_cast<IApplicationSnapshotGenerationRsm*>(&rsm);
    if (!generations) return {};
    auto staged = generations->PrepareSnapshotGeneration(snapshot);
    if (!staged) throw std::logic_error("Application snapshot generation preparation returned no generation");
    ValidateApplicationSnapshotGenerationReference(staged->Reference(), snapshot);
    return staged;
}

inline std::unique_ptr<IStagedSnapshotInstallation> PrepareApplicationSnapshotInstallation(
        IRsm& rsm, std::string_view bytes, uint64_t index) {
    if (auto* staged = dynamic_cast<IStagedSnapshotRsm*>(&rsm)) {
        auto installation = staged->PrepareSnapshotInstallation(bytes, index);
        if (!installation) throw std::logic_error("Staged snapshot preparation returned no installation");
        return installation;
    }
    rsm.ValidateSnapshot(bytes, index);
    return {};
}

inline void InstallApplicationSnapshot(IRsm& rsm, std::string_view bytes, uint64_t index,
        std::unique_ptr<IStagedSnapshotInstallation> installation) {
    if (installation) installation->Install();
    else rsm.LoadSnapshot(bytes, index);
}

inline void InstallApplicationSnapshot(IRsm& rsm, const TSnapshot& snapshot,
        std::unique_ptr<IStagedSnapshotInstallation> installation) {
    if (installation) {
        installation->Install();
    } else if (snapshot.DataSource) {
        const auto budget = snapshot.HeapReservationBudget;
        std::shared_ptr<TSnapshotInstallBudget::TReservation> materializationReservation;
        const auto materializedBytes = snapshot.DataSize();
        if (budget && materializedBytes) {
            materializationReservation = budget->TryReserveLease(materializedBytes);
            if (!materializationReservation)
                throw std::runtime_error("Snapshot materialization exceeds the available heap budget");
        }
        const auto bytes = snapshot.MaterializeData();
        rsm.LoadSnapshot(bytes, snapshot.Index);
    } else {
        rsm.LoadSnapshot(snapshot.Data, snapshot.Index);
    }
}

struct TIdempotentWriteResult {
    uint64_t Index = 0;
    uint32_t ErrorCode = TCommandResponse::Success;
    std::string Data;
};

// Optional application contract for durable write deduplication. Implementors
// must apply a new operation and update its session record atomically. On log
// replay, an exact latest-operation duplicate returns the stored result without
// reapplying; identity reuse with another digest and invalid sequence/epoch
// transitions return deterministic error results without mutating application
// state. Snapshot capture and restore cover application data, epoch, all active
// sessions/tombstones, cached results and LastAppliedIndex as one state image.
struct IIdempotentRsm : IRsm {
    explicit IIdempotentRsm(TIdempotencySnapshotLimits limits = {})
        : SnapshotLimits(std::move(limits)) {
        ValidateIdempotencySnapshotLimits(SnapshotLimits);
    }

    // Checks the request itself. Any replica calls this, possibly behind, before
    // forwarding or appending, and a throw closes the client's connection without
    // a reply. Leave decisions which depend on session state to WriteIdempotent.
    virtual void ValidateIdempotent(TMessageHolder<TIdempotentCommandRequest>) const = 0;
    // Bound for cached response data, excluding the fixed response frame.
    virtual uint64_t CachedResponseDataUpperBound(
        TMessageHolder<TIdempotentCommandRequest>) const = 0;
    uint64_t IdempotentResponseSizeUpperBound(
            TMessageHolder<TIdempotentCommandRequest> request) const {
        const auto bound = CachedResponseDataUpperBound(std::move(request));
        if (bound > SnapshotLimits.MaxResponseBytes)
            throw TMessageError("Idempotent response bound exceeds the configured limit");
        return bound;
    }
    virtual TMessageHolder<TLogEntry> PrepareIdempotent(
        TMessageHolder<TIdempotentCommandRequest>) = 0;
    // Atomically apply/deduplicate the command, update its session record, and
    // advance inherited LastAppliedIndex to index before returning.
    virtual TIdempotentWriteResult WriteIdempotent(
        TMessageHolder<TLogEntry>, uint64_t index,
        const TIdempotentOperationIdentity& identity) = 0;
    TIdempotentWriteResult ApplyIdempotentLogRecord(TMessageHolder<TLogEntry> entry, uint64_t index) {
        if (!index) throw std::invalid_argument("Idempotent log application requires a positive index");
        auto decoded = DecodeIdempotentLogEntry(std::move(entry));
        auto result = WriteIdempotent(std::move(decoded.ApplicationEntry), index, decoded.Identity);
        if (LastAppliedIndex != index || result.ErrorCode > TCommandResponse::AlreadyCompleted || result.Index > index ||
            (result.ErrorCode == TCommandResponse::Success && !result.Index) ||
            result.Data.size() > SnapshotLimits.MaxResponseBytes)
            throw std::logic_error("Idempotent RSM violated its atomic apply/result contract");
        return result;
    }
    // Validation is read-only and checks the operation against the state
    // preceding its log index. It throws std::invalid_argument, identically on
    // every replica, when the operation does not apply: a committed entry is then
    // skipped, and any other exception is fatal. Preparation returns a
    // deterministic command without publishing application or session state
    // before commit.
    virtual void ValidateIdempotencyControl(
        const TIdempotencyControlOperation&) const = 0;
    virtual TMessageHolder<TLogEntry> PrepareIdempotencyControl(
        const TIdempotencyControlOperation&) = 0;
    // Committed replay validates the operation again, then atomically applies
    // both the prepared entry and session-control transition and advances
    // inherited LastAppliedIndex to index.
    virtual void ApplyIdempotencyControl(
        const TIdempotencyControlOperation&, TMessageHolder<TLogEntry>, uint64_t index) = 0;

    // Capture returns application data and dedup state together. Validation must
    // not mutate state; restore must publish the whole image and LastAppliedIndex
    // only after the complete image has passed validation.
    virtual TIdempotencySnapshot CaptureIdempotencySnapshot() const = 0;
    virtual void ValidateIdempotencySnapshot(
        const TIdempotencySnapshot&, uint64_t index) const = 0;
    virtual void RestoreIdempotencySnapshot(
        TIdempotencySnapshot, uint64_t index) = 0;
    bool SupportsApplicationSnapshotInstall() const final { return true; }
    // Upper bound for the complete encoded wrapper returned by SaveSnapshot or
    // emitted by the disk-staged writer path.
    virtual std::optional<uint64_t> IdempotencySnapshotSizeUpperBound() const {
        return std::nullopt;
    }

    std::string SaveSnapshot() const final {
        auto snapshot = CaptureIdempotencySnapshot();
        if (snapshot.LastAppliedIndex != LastAppliedIndex)
            throw std::logic_error("Idempotency snapshot progress does not match the RSM");
        auto bytes = EncodeIdempotencySnapshot(snapshot, SnapshotLimits);
        const auto bound = IdempotencySnapshotSizeUpperBound();
        if (bound && bytes.size() > *bound)
            throw std::logic_error("Idempotency snapshot exceeded its declared size bound");
        return bytes;
    }
    // Disk-staged capture can emit the wrapper directly without constructing a
    // second full encoded string. This is deliberately non-virtual so the
    // existing IIdempotentRsm vtable and application ABI remain unchanged.
    void WriteSnapshot(uint64_t index, ISnapshotSink& sink) const {
        auto snapshot = CaptureIdempotencySnapshot();
        if (index != LastAppliedIndex || snapshot.LastAppliedIndex != LastAppliedIndex)
            throw std::logic_error("Idempotency snapshot progress does not match the RSM");
        const auto bytes = ::WriteIdempotencySnapshot(snapshot, SnapshotLimits, sink);
        const auto bound = IdempotencySnapshotSizeUpperBound();
        if (bound && bytes > *bound)
            throw std::logic_error("Idempotency snapshot exceeded its declared size bound");
    }
    std::optional<uint64_t> SnapshotSizeUpperBound() const final {
        auto bound = IdempotencySnapshotSizeUpperBound();
        if (bound && *bound > SnapshotLimits.MaxEncodedBytes)
            throw std::runtime_error("Idempotency snapshot size bound exceeds its configured limit");
        return bound;
    }
    void ValidateSnapshot(std::string_view bytes, uint64_t index) const final {
        auto snapshot = DecodeIdempotencySnapshot(bytes, SnapshotLimits);
        if (snapshot.LastAppliedIndex != index)
            throw std::runtime_error("Idempotency snapshot progress does not match its Raft boundary");
        ValidateIdempotencySnapshot(snapshot, index);
    }
    void LoadSnapshot(std::string_view bytes, uint64_t index) final {
        auto snapshot = DecodeIdempotencySnapshot(bytes, SnapshotLimits);
        if (snapshot.LastAppliedIndex != index)
            throw std::runtime_error("Idempotency snapshot progress does not match its Raft boundary");
        ValidateIdempotencySnapshot(snapshot, index);
        RestoreIdempotencySnapshot(std::move(snapshot), index);
        if (LastAppliedIndex != index)
            throw std::runtime_error("Idempotent RSM failed to restore snapshot progress");
    }

    // Non-virtual source-backed restore keeps the existing IIdempotentRsm
    // virtual ABI while avoiding a full encoded-image materialization.
    std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
            const TSnapshotDataSource& source, uint64_t index) {
        const auto expectedCurrentIndex = LastAppliedIndex;
        if (!index || expectedCurrentIndex > index)
            throw std::runtime_error("Idempotency snapshot would regress application progress");
        auto snapshot = DecodeIdempotencySnapshot(source, SnapshotLimits);
        if (snapshot.LastAppliedIndex != index)
            throw std::runtime_error("Idempotency snapshot progress does not match its Raft boundary");
        ValidateIdempotencySnapshot(snapshot, index);
        if (LastAppliedIndex != expectedCurrentIndex)
            throw std::logic_error("Idempotent RSM advanced during snapshot preparation");
        return std::make_unique<TStreamingSnapshotInstallation>(
            *this, std::move(snapshot), index, expectedCurrentIndex);
    }

private:
    struct TStreamingSnapshotInstallation final : IStagedSnapshotInstallation {
        IIdempotentRsm& Application;
        TIdempotencySnapshot Snapshot;
        uint64_t Index;
        uint64_t ExpectedCurrentIndex;

        TStreamingSnapshotInstallation(IIdempotentRsm& application,
                TIdempotencySnapshot snapshot, uint64_t index, uint64_t expectedCurrentIndex)
            : Application(application), Snapshot(std::move(snapshot)), Index(index),
              ExpectedCurrentIndex(expectedCurrentIndex) { }

        void Install() override {
            if (Application.LastAppliedIndex != ExpectedCurrentIndex)
                throw std::logic_error("Idempotent RSM advanced after snapshot preparation");
            Application.RestoreIdempotencySnapshot(std::move(Snapshot), Index);
            if (Application.LastAppliedIndex != Index)
                throw std::runtime_error("Idempotent RSM failed to restore snapshot progress");
        }
    };

protected:
    const TIdempotencySnapshotLimits SnapshotLimits;
};

inline std::unique_ptr<IStagedSnapshotInstallation> PrepareApplicationSnapshotInstallation(
        IRsm& rsm, const TSnapshot& snapshot) {
    if (snapshot.DataSource) {
        if (auto* streaming = dynamic_cast<IStreamingSnapshotInstallRsm*>(&rsm)) {
            auto installation = streaming->PrepareSnapshotInstallation(*snapshot.DataSource, snapshot.Index);
            if (!installation) throw std::logic_error("Streaming snapshot preparation returned no installation");
            return installation;
        }
        if (auto* idempotent = dynamic_cast<IIdempotentRsm*>(&rsm))
            return idempotent->PrepareSnapshotInstallation(*snapshot.DataSource, snapshot.Index);
        const auto budget = snapshot.HeapReservationBudget;
        std::shared_ptr<TSnapshotInstallBudget::TReservation> materializationReservation;
        const auto materializedBytes = snapshot.DataSize();
        if (budget && materializedBytes) {
            materializationReservation = budget->TryReserveLease(materializedBytes);
            if (!materializationReservation)
                throw std::runtime_error("Snapshot materialization exceeds the available heap budget");
        }
        auto bytes = snapshot.MaterializeData();
        auto installation = PrepareApplicationSnapshotInstallation(rsm, bytes, snapshot.Index);
        if (installation) return installation;
        return std::make_unique<TMaterializedSnapshotInstallation>(rsm,
            std::move(bytes), snapshot.Index, std::move(materializationReservation));
    }
    return PrepareApplicationSnapshotInstallation(rsm, snapshot.Data, snapshot.Index);
}

struct TDummyRsm: public IRsm {
    void Validate(TMessageHolder<TCommandRequest> message) const override;
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest> message, uint64_t index) override;
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> message, uint64_t index) override;
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> message) override;

private:
    std::vector<TMessageHolder<TLogEntry>> Log;
};

using TNodeDict = std::unordered_map<uint32_t, std::shared_ptr<INode>>;

struct TJointConfigurationReadiness {
    bool IsLeader = false;
    bool HasDurableMembershipStorage = false;
    bool HasStableConfiguration = false;
    bool HasCommittedCurrentTermEntry = false;
    bool ChangesVoterSet = false;
    // The joint entry, its stable successor and reserved control entries fit.
    bool HasLogCapacity = false;
    // Replication targets for both the old and proposed quorum sets are needed
    // until the stable successor commits.
    std::vector<uint32_t> MissingPeerTargets;
    std::vector<uint32_t> AddedVotersWithoutCommitAck;
    // Missing/unknown peer capability advertisements fail closed before promotion.
    std::vector<uint32_t> AddedVotersWithoutSnapshotInstallSupport;
    // Every voter in the proposed stable set must be able to restore application
    // data from an installed Raft snapshot.
    std::vector<uint32_t> ProposedVotersWithoutApplicationSnapshotInstallSupport;
    // Every voter in the proposed stable set must understand joint consensus
    // and fence vote requests from older binaries. Removed voters need not be
    // reachable when fence-capable voters still form a strict old-side majority.
    std::vector<uint32_t> VotersWithoutJointConsensusSupport;
    // Fence-capable voters must form a strict majority of the old set, so every
    // old-side election quorum intersects a voter that rejects legacy requests.
    bool HasOldSideJointElectionFenceQuorum = false;
    // Diagnostic only: an individual old voter may lack the fence if the
    // remaining capable old voters still form a strict majority.
    std::vector<uint32_t> OldVotersWithoutJointElectionFence;
    // When this RSM enables idempotent writes, continuing voters and learners
    // must understand tagged idempotent log records before membership changes.
    std::vector<uint32_t> MembersWithoutIdempotentLogSupport;
    // Session controls have a separate capability bit for safe mixed-version
    // operation, even when the peer supports idempotent command records.
    std::vector<uint32_t> MembersWithoutIdempotencyControlSupport;

    bool Ready() const {
        return IsLeader && HasDurableMembershipStorage && HasStableConfiguration &&
            HasCommittedCurrentTermEntry && ChangesVoterSet && HasLogCapacity && MissingPeerTargets.empty() &&
            AddedVotersWithoutCommitAck.empty() && AddedVotersWithoutSnapshotInstallSupport.empty() &&
            ProposedVotersWithoutApplicationSnapshotInstallSupport.empty() &&
            VotersWithoutJointConsensusSupport.empty() && HasOldSideJointElectionFenceQuorum &&
            MembersWithoutIdempotentLogSupport.empty() &&
            MembersWithoutIdempotencyControlSupport.empty();
    }
};

// Reports the membership and remote-install capability barriers used by
// CompactShared. A ready result does not guarantee that storage or the
// application can create and validate a snapshot.
struct TCompactionMembershipReadiness {
    // Zero identifies the fixed initial voter set; followers still require an
    // explicit capability barrier for that baseline.
    uint64_t ConfigurationIndex = 0;
    bool IsLeader = false;
    bool IsActiveVoter = false;
    bool RequiresLeaderAcknowledgementBarrier = false;
    bool HasLeaderAcknowledgementBarrier = false;
    bool LocalApplicationSnapshotInstallSupported = false;
    // Populated on leaders with active voters still behind the committed config.
    std::vector<uint32_t> ActiveVotersWithoutConfigurationAck;
    // Remote active voters whose InstallSnapshot support is not positively known.
    std::vector<uint32_t> ActiveVotersWithoutSnapshotInstallSupport;
    // Remote active voters whose RSM cannot restore an installed snapshot.
    std::vector<uint32_t> ActiveVotersWithoutApplicationSnapshotInstallSupport;

    bool Ready() const {
        return LocalApplicationSnapshotInstallSupported &&
            ActiveVotersWithoutConfigurationAck.empty() &&
            ActiveVotersWithoutSnapshotInstallSupport.empty() &&
            ActiveVotersWithoutApplicationSnapshotInstallSupport.empty() &&
            (!RequiresLeaderAcknowledgementBarrier || HasLeaderAcknowledgementBarrier);
    }
};

// The local active configuration names voters that have no replication
// target. Ids lists them, so an embedding application can supply endpoints, or
// placeholders, and construct again: TRaft writes no state before this check.
class TMissingReplicationTargets : public std::invalid_argument {
public:
    explicit TMissingReplicationTargets(std::vector<uint32_t> ids)
        : std::invalid_argument("Active configuration has no replication target for a voter")
        , Ids(std::move(ids)) {}
    std::vector<uint32_t> Ids;
};

// Compaction cannot run yet, for example while snapshot transfers pin older
// generations; retry later.
class TCompactionDeferred : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class TRaftLogCapacityExceeded : public std::runtime_error {
public:
    TRaftLogCapacityExceeded() : std::runtime_error("Uncommitted Raft log capacity exceeded") {}
};
// A leader waiting for a transfer target to catch up refuses client writes;
// request processors answer them as overloaded, so clients retry.
class TLeadershipTransferInProgress : public TRaftLogCapacityExceeded {
public:
    TLeadershipTransferInProgress() = default;
    const char* what() const noexcept override { return "Leadership transfer in progress"; }
};
// A membership target refused only because a member's capabilities are
// being re-probed after it rejected a snapshot: transient, so request
// processors answer it as failed and admin clients retry.
class TMembershipTargetSupportRefreshing : public std::logic_error {
public:
    TMembershipTargetSupportRefreshing() : std::logic_error(
        "Membership target support is being re-probed after a rejected snapshot") {}
};

struct TVolatileState {
    struct TAppendRpc {
        uint64_t Seqno, PrevIndex, LastIndex, LeaderCommit, Bytes = 0;
        // No later than when it was sent: the Raft time it was built at.
        ITimeSource::Time SentAt{};
    };
    static constexpr size_t MaxPendingAppendRpcs = 256;
    // Reads stop adding probes to a peer's window at this size. The rest of the
    // window is left to replication and heartbeats, so that reads cannot evict
    // requests which the peer is still going to answer.
    static constexpr size_t MaxReadProbeWindow = MaxPendingAppendRpcs / 2;
    // Distinct snapshot images retained by active peer transfers. New
    // compaction is deferred when this many generations are already pinned.
    static constexpr size_t MaxPinnedSnapshotGenerations = 2;
    uint64_t CommitIndex = 0;
    // Successful current-term RPC acknowledgements, separately from log indices.
    std::unordered_map<uint32_t, uint64_t> ReadAckSeqno;
    std::unordered_map<uint32_t, uint64_t> LastSentSeqno;
    // The highest commit index each follower has been sent. A leader whose
    // commit index moves past it tells an idle follower at once, instead of
    // at the next heartbeat, so the follower applies the entry (and answers a
    // client waiting on it there) about one round trip after the commit.
    std::unordered_map<uint32_t, uint64_t> CommitSent;
    // Newest read barrier. A peer whose probe was deferred because its window
    // was full gets one as soon as it answers.
    uint64_t ReadBarrierSeqno = 0;
    std::unordered_map<uint32_t, std::deque<TAppendRpc>> PendingAppendRpcs;
    // Peers in the Replicate state: their last reply was a success, so the
    // leader sends batches back to back (up to TLogLimits::MaxInflightAppends)
    // and NextIndex runs ahead of MatchIndex. A peer not listed is probed one
    // batch per round trip; any rejection returns it there.
    std::unordered_set<uint32_t> Replicating;
    // When the last pipelined batch went to each peer (TLogLimits::PipelineHold).
    std::unordered_map<uint32_t, ITimeSource::Time> LastPipelinedBatch;
    // The newest request sent to each peer when a rejection last backed off;
    // rejections of requests up to it are stale and back off no further.
    std::unordered_map<uint32_t, uint64_t> BackOffSeqno;
    struct TSnapshotRpc {
        // Pinned for this transfer even if the local store compacts again.
        std::shared_ptr<const TSnapshot> Snapshot;
        std::shared_ptr<const TSnapshotEncoding> Encoding;
        TSnapshotTransferManifest Manifest;
        // Seqno identifies the outstanding chunk across retries; zero means
        // its reply was consumed and the next send needs a fresh identity.
        uint64_t Offset = 0, Seqno = 0, SentEnd = 0;
        // Windowed transfers: Offset is the receiver's acknowledged offset,
        // SentEnd the end of the newest range sent, and each range in flight
        // has its own Seqno.
        struct TWindowRange { uint64_t Seqno = 0, Offset = 0, End = 0; };
        bool Windowed = false;
        // Set once a range went out. The transfer then waits rather than
        // continue in the legacy format over a connection without ranges.
        bool ManifestProtocol = false;
        std::deque<TWindowRange> InFlight;
        ITimeSource::Time LastSend{};
        // Lack of forward progress releases this pin so stalled peers cannot
        // retain old snapshot generations indefinitely.
        std::optional<ITimeSource::Time> LastProgress;
    };
    std::unordered_map<uint32_t, TSnapshotRpc> SnapshotRpcs;
    // Snapshot index whose image the peer's advertised limit could not take on
    // the last attempt. The leader probes such a peer instead, so it still has
    // leader contact and can report a raised limit.
    std::unordered_map<uint32_t, uint64_t> OversizedSnapshotIndex;
    struct TConfigurationBarrierRpc {
        uint64_t Seqno = 0, ConfigurationIndex = 0, ConfigurationTerm = 0;
        ITimeSource::Time Due{};
    };
    std::unordered_map<uint32_t, TConfigurationBarrierRpc> ConfigurationBarrierRpcs;
    std::unordered_map<uint32_t, uint64_t> ConfigurationBarrierAckIndex;
    std::unordered_map<uint32_t, ITimeSource::Time> ConfigurationBarrierAckDue;
    struct TPeerCapabilities {
        uint64_t AppendAckSeqno = 0, Term = 0;
        uint64_t MaxSnapshotBytes = TSnapshot::LegacyMaxBytes;
        bool ConfigurationBarrier = false, SnapshotLineage = false;
        bool SnapshotHistory32 = false, SnapshotHistory256 = false;
        bool SnapshotHistory1024 = false;
        bool InstallSnapshot = false;
        bool ApplicationSnapshotInstall = false;
        bool JointConsensus = false, JointElectionFence = false;
        bool IdempotentLogEntries = false;
        bool IdempotencyControlEntries = false;
        bool MembershipTargets = false;
        // Reset after a rejected snapshot until the next AppendEntries
        // response re-advertises the peer's capabilities.
        bool Refreshing = false;
    };
    std::unordered_map<uint32_t, TPeerCapabilities> PeerCapabilities;
    struct TLeadershipTransfer {
        uint32_t TargetId = 0;
        uint64_t LastLogIndex = 0, LastLogTerm = 0;
        uint64_t CommitIndex = 0, CommitTerm = 0;
        uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
        ITimeSource::Time RetryDue{};
    };
    std::optional<TLeadershipTransfer> LeadershipTransfer;
    // A transfer waiting for its target to catch up (Raft dissertation 3.10):
    // the leader accepts no client writes until it hands over or gives up.
    struct TDrainingTransfer {
        uint32_t TargetId = 0;
        ITimeSource::Time Deadline{};
    };
    std::optional<TDrainingTransfer> DrainingTransfer;
    // When this leader may next yield to a higher-priority voter.
    std::optional<ITimeSource::Time> PriorityYieldDue;
    // A follower may compact only after the current leader certifies that all
    // active voters support snapshot installation. The zero-index baseline
    // needs a separate marker because its configuration index cannot encode it.
    uint64_t CompactionSafeConfigurationIndex = 0;
    // Index of a compaction certificate this leader appended and is waiting
    // to commit; another is not appended before then.
    uint64_t PendingCompactionCertificateIndex = 0;
    // A certificate expires for readiness purposes when the Raft term changes.
    uint64_t CompactionSafeConfigurationTerm = 0;
    // Minimum image size accepted by all active voters, certified by the leader.
    uint64_t CompactionSafeMaxSnapshotBytes = TSnapshot::LegacyMaxBytes;
    bool HasCompactionSafeInitialConfigurationBarrier = false;
    uint32_t LeaderId = 0;
    std::unordered_map<uint32_t, uint64_t> NextIndex;
    std::unordered_map<uint32_t, uint64_t> MatchIndex;
    // Highest leader commit boundary confirmed by a correlated replication ACK.
    std::unordered_map<uint32_t, uint64_t> CommitAckIndex;
    std::unordered_set<uint32_t> Votes;
    // Pre-votes use the same distinct-voter set as real votes, but never
    // persist a term or vote until a joint-aware quorum has granted them.
    bool PreVoting = false;
    uint64_t PreVoteTerm = 0;
    // The store's ticket for this election's term and self-vote. A candidate
    // wins only once it is durable: a sole voter needs no vote requests (which
    // wait for it), and leading before its term is on disk would let it crash,
    // recover the previous term and lead the same term again with a
    // different log.
    uint64_t ElectionTicket = 0;
    uint64_t PreVoteSeqno = 0;
    std::unordered_map<uint32_t, ITimeSource::Time> HeartbeatDue;
    std::unordered_map<uint32_t, ITimeSource::Time> RpcDue;
    std::unordered_map<uint32_t, int> BatchSize;
    std::unordered_map<uint32_t, int> BackOff;
    ITimeSource::Time ElectionDue;
    // Tracks only valid leader contact. Campaign and vote retry timers must
    // not make a voter appear to have recently heard from a leader. Pre-votes
    // are refused until it: one election timeout after the contact.
    ITimeSource::Time LeaderContactDue{};
    ITimeSource::Time LeadershipExpiryDue = ITimeSource::Max;
    // When this node started leading its term (set only on a leader).
    ITimeSource::Time LeaderSince{};
    // On a follower: the highest index it acknowledged to Leader in Term,
    // and since when that leader has kept sending AppendEntries from below
    // it, as it does when it misses the acknowledgements (Max: it does not).
    struct TAnswerWatch {
        uint64_t Term = 0;
        uint32_t Leader = 0;
        uint64_t AnsweredIndex = 0;
        ITimeSource::Time BehindSince = ITimeSource::Max;
    } AnswerWatch;
    std::unordered_map<uint32_t, ITimeSource::Time> QuorumResponseTime;
    // TLogLimits::LeaderLease: per voter, when the newest AppendEntries it
    // answered in this term was sent; and the end of the latest lease
    // IssueLeaderLease reported.
    std::unordered_map<uint32_t, ITimeSource::Time> LeaseAckSent;
    ITimeSource::Time LeaseIssuedUntil{};
    // When each peer, voter or learner, last answered AppendEntries successfully.
    std::unordered_map<uint32_t, ITimeSource::Time> AppendSuccessTime;

    std::vector<uint64_t> Indices;

    TVolatileState& Vote(uint32_t id);
    // Compatibility helper for all-voter fixtures; mixed roles require IDs below.
    TVolatileState& CommitAdvance(const std::vector<uint32_t>& voters, uint32_t self, const IState& state);
    TVolatileState& CommitAdvance(const TQuorum& quorum, uint32_t self, const IState& state);
    TVolatileState& SetCommitIndex(uint64_t index);
    TVolatileState& SetElectionDue(ITimeSource::Time);
    TVolatileState& SetNextIndex(uint32_t id, uint64_t nextIndex);
    TVolatileState& SetMatchIndex(uint32_t id, uint64_t matchIndex);
    TVolatileState& SetHearbeatDue(uint32_t id, ITimeSource::Time heartbeatDue);
    TVolatileState& SetRpcDue(uint32_t id, ITimeSource::Time rpcDue);
    TVolatileState& SetBatchSize(uint32_t id, int size);
    TVolatileState& SetBackOff(uint32_t id, int size);
    TVolatileState& SetLeaderId(uint32_t id);

    bool operator==(const TVolatileState& other) const {
        return CommitIndex == other.CommitIndex &&
            NextIndex == other.NextIndex &&
            MatchIndex == other.MatchIndex;
    }
};

enum class EState: int {
    NONE = 0,
    CANDIDATE = 1,
    FOLLOWER = 2,
    LEADER = 3,
};

class TRaft {
public:
    // Per-node proposal and failure-detection settings. The log limits reserve
    // room for a current-term leader no-op and, during joint membership, its
    // stable successor. Repeated uncommitted terms may consume the finite
    // control reserve and require operator recovery to restore progress.
    struct TLogLimits {
        // Why a snapshot staging directory cannot be used, or empty if it
        // can: it must be a directory in which this process can create an
        // unnamed file (O_TMPFILE), where captures and received images are
        // staged. FUSE filesystems such as LazyFS, and some network
        // filesystems, do not support that.
        static std::string SnapshotStagingDirectoryProblem(const std::string& directory);
        static bool IsValidSnapshotStagingNamespace(std::string_view nameSpace) noexcept {
            if (nameSpace.empty() || nameSpace.size() > 64) return false;
            for (unsigned char c : nameSpace) {
                if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                    (c >= '0' && c <= '9') || c == '_' || c == '-'))
                    return false;
            }
            return true;
        }
        enum class ESnapshotTransferStage {
            PayloadSynced,
            CursorTempCreated,
            CursorTempWritten,
            CursorTempSynced,
            CursorRenamed,
            CursorDirectorySynced,
        };
        enum class ESnapshotTransferIoOperation {
            PayloadWrite,
            PayloadSync,
            CursorTempCreate,
            CursorHeaderWrite,
            CursorPrefixWrite,
            CursorFileSync,
            CursorRename,
            CursorDirectoryOpen,
            CursorDirectorySync,
        };
        uint64_t MaxUncommittedBytes = 256ull * 1024 * 1024;
        size_t MaxUncommittedEntries = 65536;
        // Keep one entry's worth of room for a leader's current-term no-op.
        // Repeated failed terms can still consume this finite reserve.
        uint64_t ReservedControlBytes = sizeof(TLogEntry);
        size_t ReservedControlEntries = 1;
        // Yield leadership after this long without a fresh voter quorum.
        std::chrono::milliseconds LeadershipExpiration = TTimeout::LeadershipExpiration;
        // Timing. Use the same election timeout and heartbeat interval on every
        // replica. A follower campaigns after a randomized delay between
        // ElectionTimeout and twice that without leader contact.
        std::chrono::milliseconds ElectionTimeout = TTimeout::Election;
        std::chrono::milliseconds HeartbeatInterval = TTimeout::Heartbeat;
        // Retry an unanswered vote, replication or barrier request.
        std::chrono::milliseconds RpcTimeout = TTimeout::Rpc;
        std::chrono::milliseconds LeadershipTransferRetry = TTimeout::LeadershipTransferRetry;
        // Release a snapshot transfer which has made no progress for this long.
        std::chrono::milliseconds SnapshotTransferIdle = TTimeout::SnapshotTransferIdle;
        std::chrono::milliseconds ConfigurationBarrierRefresh = TTimeout::ConfigurationBarrierRefresh;
        // A leader commits the snapshot-install capabilities it observed from
        // every voter, and later leaders may compact on them while such a voter
        // is unreachable, for this many terms after they were observed. Zero
        // disables certificates. See docs/compaction-certificate-design.md.
        uint64_t CompactionCertificateMaxTermAge = 8;
        // Throws std::invalid_argument for unusable timing settings. The TRaft
        // constructor calls this.
        void ValidateTiming() const;
        // Leader group commit: Append() stages client entries and FlushLog()
        // makes them durable together. Needs storage which supports deferred
        // sync. Unset means off when driving TRaft directly, and on under
        // TRaftServer. A caller enabling it must call FlushLog().
        std::optional<bool> GroupCommit;
        // Election priority by node id, as in NuRaft; a node absent here has
        // priority 1, and every node must be given the same map. A follower
        // waits longer before campaigning the further its priority is below
        // the highest among the voters, and a leader yields to a reachable,
        // higher-priority voter of a committed stable configuration through
        // TransferLeadership. Priorities must be positive.
        std::map<uint32_t, uint32_t> ElectionPriority;
        // Keep the leases IssueLeaderLease reports valid. A node refuses
        // pre-votes for one election timeout after it starts, as it would
        // after leader contact, and a leader hands leadership over only once
        // every lease it reported has expired: up to one election timeout
        // more, with writes refused meanwhile. Every replica must enable it
        // and use the same election timeout.
        bool LeaderLease = false;
        // The default budget is shared by Raft instances in this process.
        // A custom budget sets the Raft snapshot-local limit; process-root
        // category limits still apply to its reservations. The advertised
        // receive limit uses this budget and any staging quota according to
        // whether the application can install from a source-backed snapshot.
        std::shared_ptr<TSnapshotInstallBudget> SnapshotInstallBudget;
        // On Linux, stage streamed captures, legacy captures, complete legacy
        // snapshot images, and negotiated snapshot payloads in files in this
        // directory. Partial negotiated transfers are synced with an atomic
        // cursor record so they can resume after receiver restart. Use a stable,
        // unique namespace for each Raft group sharing this directory. Durable
        // manifest staging takes an exclusive per-node lock on first use; the
        // lock file remains after transfer cleanup for safe restart/reacquisition.
        // Without a directory, negotiated transfers use separately budgeted heap buffers.
        std::string SnapshotStagingDirectory;
        // Stable group identity used to isolate resumable transfer files. It is
        // required with SnapshotStagingDirectory and accepts 1-64 ASCII letters,
        // digits, underscores, or hyphens. Do not run concurrent Raft instances
        // with the same group namespace and local node ID against one directory.
        std::string SnapshotStagingNamespace;
        // Share this separately from SnapshotInstallBudget to limit staged
        // file bytes. Defaults to a separate 256 MiB process-wide budget.
        std::shared_ptr<TSnapshotInstallBudget> SnapshotStagingBudget;
        // Compaction normally decodes the image the local application just
        // wrote, through its range-based installer, before publishing it:
        // that catches an encoder bug before a follower or a restart meets
        // the image. Applications that trust their own encoder may skip it
        // (about 120 ms per 300 MiB for the example KV). Followers and
        // restarts still validate whatever they install.
        bool TrustLocalSnapshotImages = false;
        // Resumable manifest receives sync the staged payload and cursor once
        // per this many payload bytes, and at the end of the payload, instead
        // of after every range. Ranges are acknowledged as received, so after
        // a crash the transfer resumes from the last synced batch. 0 syncs
        // every range.
        uint64_t SnapshotStagingSyncBytes = 4 << 20;
        // Manifest ranges (64 KiB each) a leader keeps in flight to a peer that
        // advertises SnapshotTransferWindow; 1 sends one range per round trip.
        // 128 (8 MiB, charged to the snapshot heap budget) keeps a 50 ms link
        // at the receiver's processing rate. TNode queues up to
        // MaxQueuedWindowMessages (256) ranges per peer; a larger window
        // loses the excess of each burst and recovers it by resending.
        uint32_t SnapshotTransferWindow = 128;
        // AppendEntries batches a leader keeps in flight to a peer in the
        // Replicate state, and their total entry bytes (at least one batch is
        // always allowed). 1 sends one batch per round trip, as before
        // pipelining. TNode queues up to MaxQueuedWindowMessages (256)
        // batches per peer.
        uint32_t MaxInflightAppends = 16;
        uint64_t MaxInflightAppendBytes = 8 << 20;
        // While batches are in flight to a peer, a batch with fewer entries
        // than the peer's batch size goes at most once per this interval;
        // later entries wait for it, or for the next tick after it. The
        // server ticks on every inbound message, so the hold sets the batch
        // cadence under load. Without it each client write is its own batch:
        // with a saturated disk (or replicas sharing one) followers then
        // queue requests behind a running publication, and at 400 writes/s
        // on one machine p50 rose 7-70 ms. 10 ms keeps the gain over a
        // 100 ms round trip (docs/replication-pipeline-design.md). Zero
        // sends every write at once; capped at HeartbeatInterval.
        std::chrono::milliseconds PipelineHold = std::chrono::milliseconds(10);
        // Optional process root for accounted transport buffers and snapshot
        // heap. Without one, Raft reuses the snapshot budget's root or the
        // process default. Pass this same root to TRaftServer when overriding
        // the default; configure its category limit to raise the snapshot cap.
        std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget;
        // Per-node snapshot image ceiling. A value above MaxBytes enables the
        // versioned streamed-image formats up to MaxStreamedBytes.
        uint64_t MaxSnapshotImageBytes = TSnapshot::MaxBytes;
        // Large-image mode (docs/large-snapshot-design.md, phase 4). 0 turns it
        // off. Otherwise it must exceed MaxStreamedBytes, stay within
        // TSnapshot::MaxLargeBytes, and needs a staging directory, a state
        // backend with ILargeSnapshotState (TDurableState), and an application
        // with file-backed capture (IStreamingSnapshotRsm, or
        // IStreamingSnapshotWriterRsm writing to staging) and source-backed
        // install (IStreamingSnapshotInstallRsm or snapshot generations).
        // TRaft and TRequestProcessor reject anything else. A node in this mode
        // captures, receives, installs and reopens images up to this limit;
        // compaction still waits until every voter advertises room for the
        // image. Not yet run under the fault harness.
        uint64_t MaxLargeSnapshotImageBytes = 0;
        // Optional deterministic crash-test hook for durable manifest cursor
        // publication. Leave empty in normal deployments.
        std::function<void(ESnapshotTransferStage)> SnapshotTransferStageHook;
        // Optional I/O failure injector. Returning true makes the selected
        // operation fail as if its syscall had returned an error.
        std::function<bool(ESnapshotTransferIoOperation)> SnapshotTransferIoFailureHook;
    };

    // Nodes contains every configured replication peer; learners may include
    // the local ID. Retained validated configuration history determines active
    // voter roles and joint quorum arithmetic.
    TRaft(std::shared_ptr<IState> state, int node, const TNodeDict& nodes, std::vector<uint32_t> learners = {});
    TRaft(std::shared_ptr<IState> state, int node, const TNodeDict& nodes,
          std::vector<uint32_t> learners, TLogLimits logLimits);
    // Node IDs are uint32_t on the wire and in membership records. Keep the int
    // overload for source compatibility while allowing the full voter ID range.
    TRaft(std::shared_ptr<IState> state, uint32_t node, const TNodeDict& nodes, std::vector<uint32_t> learners = {});
    TRaft(std::shared_ptr<IState> state, uint32_t node, const TNodeDict& nodes,
          std::vector<uint32_t> learners, TLogLimits logLimits);

    void Process(ITimeSource::Time now, TMessageHolder<TMessage> message, const std::shared_ptr<INode>& replyTo = {});
    void ProcessTimeout(ITimeSource::Time now);
    bool SupportsDurableSnapshotTransferResume() const noexcept;
    // Large-image mode is configured (TLogLimits::MaxLargeSnapshotImageBytes).
    bool SupportsLargeSnapshots() const noexcept { return LogLimits.MaxLargeSnapshotImageBytes != 0; }
    std::chrono::milliseconds ElectionTimeout() const noexcept { return LogLimits.ElectionTimeout; }
    // The largest manifest-transferred image this node handles: the
    // large-image limit in large-image mode, otherwise MaxStreamedBytes.
    // The largest image this node captures: MaxSnapshotImageBytes, raised to
    // the large-image limit in large-image mode.
    uint64_t LocalSnapshotImageLimit() const noexcept {
        return std::max(LogLimits.MaxSnapshotImageBytes, LogLimits.MaxLargeSnapshotImageBytes);
    }
    uint64_t SnapshotImageCeiling() const noexcept {
        return LogLimits.MaxLargeSnapshotImageBytes
            ? LogLimits.MaxLargeSnapshotImageBytes : uint64_t(TSnapshot::MaxStreamedBytes);
    }

    // Local proposals require leader state. Role rejection leaves storage and
    // the supplied entry unchanged; followers receive entries through Process.
    uint64_t Append(TMessageHolder<TLogEntry> entry);
    // Monotonically raise the hard uncommitted-log caps. If this node is a
    // leader without a current-term entry, the new bounds must fit the retained
    // suffix plus a no-op; the leader appends that no-op to resume progress.
    // Apply compatible bounds on every replica before it receives the entry.
    // Serialize this operation with Raft work.
    void RaiseUncommittedLogLimits(uint64_t maxBytes, size_t maxEntries);
    // Set from the request processor's actual RSM contract before serving
    // traffic. Peers advertise the capability only when their RSM can apply it.
    void SetLocalIdempotentLogSupport(bool supported) noexcept {
        LocalIdempotentLogSupport = supported;
    }
    // Set from the request processor's actual application contract before the
    // node serves traffic; peers advertise this independently of storage support.
    void SetLocalApplicationSnapshotInstallSupport(bool supported) noexcept {
        LocalApplicationSnapshotInstallSupport = supported;
    }
    bool CanAppendIdempotentLogEntries() const;
    // No current member answered this term without membership target support.
    bool CanAppendMembershipTargets() const;
    // Refused only by members being re-probed after a rejected snapshot.
    bool MembershipTargetSupportRefreshing() const;
    // Leader only: append a membership target entry (membership_target.h).
    // Every target voter must be a known peer, this node, or listed in the
    // target's endpoints. Returns the entry's index.
    uint64_t ProposeMembershipTarget(const TMembershipTarget& target);
    // The newest committed membership target, with its index. It is found in
    // the retained log and then remembered by this object, also after
    // compaction; a restart from a snapshot that covers it loses it until
    // snapshots carry targets.
    std::optional<std::pair<uint64_t, TMembershipTarget>> GetCommittedMembershipTarget() const;
    // Restore a committed target saved before a restart (TRaftServer keeps it
    // in a local file). Ignored unless newer than the one already known.
    void SeedCommittedMembershipTarget(uint64_t index, const TMembershipTarget& target);
    bool CanAppendIdempotencyControlEntries() const;
    // Start a joint-consensus transition. Every newly added voter must already
    // be staged as a learner and have acknowledged this leader's committed
    // boundary. A transition may exclude the leader; transfer leadership to a
    // caught-up voter in the new set after the joint entry commits.
    // Readiness is local to this replica: collect reports from every replica
    // before proposing to verify the configured target set is complete.
    TJointConfigurationReadiness CheckJointConfigurationReadiness(
        const std::vector<uint32_t>& newVoters) const;
    uint64_t ProposeJointConfiguration(std::vector<uint32_t> newVoters);
    // Append the stable successor after the joint entry has committed.
    uint64_t FinalizeConfiguration();
    // Step down and ask a caught-up voter to campaign immediately: any other
    // voter of a committed stable configuration, or, while a committed joint
    // configuration removes this leader, a voter in its new set. If that
    // election fails, this node can campaign again after its election timeout.
    // Hands leadership to target at once if it has acknowledged this
    // leader's complete log and commit index. Otherwise the leader stops
    // accepting client writes and hands over once the target catches up,
    // giving up after one election timeout; calling again for the same target
    // while it waits changes nothing.
    void TransferLeadership(uint32_t target, ITimeSource::Time now);
    // True while a transfer waits for its target and writes are refused.
    bool IsDrainingForTransfer() const;
    // On a leader: the voters that have answered nothing in this term for at
    // least `silence`, counted from when it started leading. Empty on other
    // nodes. A connection that silently stopped delivering this leader's
    // messages, or their answers, looks like this
    // (TRaftServer::SetPeerSilenceTimeout).
    std::vector<uint32_t> SilentVoters(ITimeSource::Time now, ITimeSource::Time::duration silence) const;
    // On a follower: its leader, when for at least `silence` every
    // AppendEntries from it started below an index this follower had
    // already acknowledged. The leader falls back there when the answers do
    // not reach it, so the follower's connection to it has gone silent.
    std::optional<uint32_t> LeaderMissingAnswers(ITimeSource::Time now, ITimeSource::Time::duration silence) const;
    // With TLogLimits::LeaderLease: how long from now, on this node's steady
    // clock, no other node can become leader. Measured from when this leader
    // sent the newest AppendEntries each of a quorum of voters answered, plus
    // the election timeout for which each of them then refuses pre-votes.
    // Zero on a follower, during a leadership transfer and without the
    // option. A transfer waits until the lease reported here expires.
    std::chrono::milliseconds IssueLeaderLease(ITimeSource::Time now);
    // Send messages held until the state they report is durable (vote grants
    // and requests, AppendEntries successes, snapshot acknowledgements).
    // Process and ProcessTimeout call it; a store that completes publications
    // asynchronously calls it after DurableTicket() advances.
    void ReleaseDurableMessages();
    size_t PendingDurableMessages() const { return DurableOutbox.size(); }
    uint32_t GetLeaderId() const;
    void EnableGroupCommitByDefault() noexcept {
        if (!LogLimits.GroupCommit) LogLimits.GroupCommit = true;
    }
    // Entries not yet handed to the store; an asynchronous store's entries in
    // flight need no flush, only their completion.
    bool HasStagedEntries() const { return State->PreparedIndex() < State->LastLogIndex; }
    // Make staged entries durable and advance the leader's commit index.
    void FlushLog();
    // Callers of ProcessTimeout should tick more often than this.
    std::chrono::milliseconds HeartbeatInterval() const noexcept {
        return LogLimits.HeartbeatInterval;
    }
    uint64_t GetLastIndex() const;
    std::vector<uint32_t> GetVoterIds() const;
    // Snapshot of validated committed and latest log configurations. This
    // distinguishes the active joint quorum from an uncommitted transition.
    TConfigurationScan GetConfigurationState() const;
    // Point-in-time report of the membership-specific compaction barrier.
    // Serialize this call with Raft work, like CompactShared().
    TCompactionMembershipReadiness CheckCompactionMembershipReadiness() const;
    // Newest committed compaction certificate and its log index, whether or
    // not it is currently usable.
    std::optional<std::pair<uint64_t, TCompactionCertificate>> GetNewestCompactionCertificate() const;
    std::vector<uint32_t> GetLearnerIds() const { return Learners; }
    bool IsVoter(uint32_t id) const;
    // Leader-only, point-in-time log catch-up; not permission to promote.
    bool IsLearnerCaughtUp(uint32_t id) const;
    // True when the learner has acknowledged, to this leader, the log through
    // LearnerPromotionBoundary() and learned that it is committed, and has
    // answered AppendEntries successfully within the leadership expiration.
    // This does not attest to application progress or authorize promotion.
    bool IsLearnerCommitAcknowledged(uint32_t id) const;
    // The log index a learner must have acknowledged as committed before it
    // can be added as a voter; 0 when there is none yet.
    uint64_t LearnerPromotionBoundary() const;
    // Register or remove a local peer endpoint on any Raft role. This changes
    // only this instance's transport targets; it does not change voter
    // membership or persist/distribute the endpoint. A registered nonvoter
    // is treated as a learner locally. Calls must be serialized with Raft work.
    void RegisterPeerTarget(uint32_t id, std::shared_ptr<INode> node);
    // Replace a configured endpoint without changing its local voter role.
    // All replication and capability evidence for that peer is discarded.
    void ReplacePeerTarget(uint32_t id, std::shared_ptr<INode> node);
    std::shared_ptr<INode> UnregisterPeerTarget(uint32_t id);
    // Leader-local replication staging; requires bound voter storage. Caller
    // owns endpoint lifecycle and reconciles targets after failover/restart.
    void AddLearnerTarget(uint32_t id, std::shared_ptr<INode> node);
    std::shared_ptr<INode> RemoveLearnerTarget(uint32_t id);
    // Capture applied state and atomically replace its prefix with a snapshot.
    // Membership-bearing voter snapshots require an all-voter commit ACK
    // proof: leaders derive it locally, followers receive a retryable barrier.
    // Throws without mutation while two distinct generations remain pinned by
    // outgoing peer transfers; callers may retry after a transfer completes.
    TSnapshot Compact();
    // Shared variant for callers that can consume the immutable image by
    // reference. Backends that support shared snapshot installation can keep
    // one application-data image; legacy backends may copy it.
    std::shared_ptr<const TSnapshot> CompactShared();
    // Where the last successful compaction spent its time, all of it on the
    // Raft worker: the application's size bound, capturing the image,
    // encoding (checksumming) it, validating it through the application's
    // installer, and installing it into storage.
    struct TCompactionTimings {
        uint64_t Index = 0;
        uint64_t ImageBytes = 0;
        std::chrono::nanoseconds Bound{}, Capture{}, Encode{}, Validate{}, Install{};
        std::chrono::nanoseconds Total() const { return Bound + Capture + Encode + Validate + Install; }
    };
    const TCompactionTimings& LastCompactionTimings() const { return CompactionTimings; }
    uint64_t ApproveRead();
    // Highest barrier confirmed by a fresh majority in this leadership term.
    // Zero means no confirmation (including before a current-term commit).
    uint64_t CommitSeqno() const;
    // Effective process root also used by the snapshot heap budget. Servers
    // must use this root so tracked transport and snapshot allocations share
    // one cap.
    std::shared_ptr<TProcessMemoryBudget> ProcessMemoryBudget() const {
        return LogLimits.ProcessMemoryBudget;
    }

// ut
    const auto& GetState() const {
        return State;
    }

    EState CurrentStateName() const {
        return StateName;
    }

    void Become(EState newStateName);

    const TVolatileState* GetVolatileState() const {
        return VolatileState.get();
    }

    const uint32_t GetId() const {
        return Id;
    }

    int GetMinVotes() const {
        // Stable configurations return their strict-majority threshold. Joint
        // configurations return the larger of the two thresholds; callers
        // must use protocol outcomes, not this scalar, to decide a quorum.
        return MinVotes;
    }

    int GetNpeers() const {
        return Npeers;
    }

    int GetNservers() const {
        // Voting members only; GetNpeers counts all remote replication targets.
        return Nservers;
    }

private:
    friend class TRequestProcessor;
    friend TSnapshot CaptureSnapshot(const TRaft&, const IRsm&);
    friend TSnapshot CaptureSnapshot(const TRaft&, const IRsm&,
        std::shared_ptr<TSnapshotInstallBudget>);
    friend TSnapshot CaptureSnapshot(const TRaft&, const IRsm&,
        std::shared_ptr<TSnapshotInstallBudget>,
        std::shared_ptr<TSnapshotInstallBudget>, std::string_view, uint64_t);
    friend void RestoreSnapshot(const TSnapshot&, const TRaft&, IRsm&);
    struct TSnapshotTransferIdentity {
        uint32_t Version = TSnapshotTransferManifest::CurrentVersion;
        uint64_t MetadataBytes = 0;
        uint64_t PayloadBytes = 0;
        uint32_t Checksum = 0;
        bool operator==(const TSnapshotTransferIdentity&) const = default;
    };
    void RestoreAppliedIndex(uint64_t index);
    void AdvanceCommitIndex(uint64_t index);
    void AdvanceLeaderCommit();
    void OnInstallSnapshot(ITimeSource::Time now, TMessageHolder<TInstallSnapshotRequest> message,
        std::optional<TSnapshotTransferIdentity> transfer = std::nullopt);
    uint64_t LocalSnapshotSizeLimit() const;
    uint64_t LocalSnapshotReceiveLimit(bool splitManifest) const;
    // The largest image this node's route to a peer can carry, for capping
    // the peer's advertised or certified limit. A route still negotiating,
    // or down, is unknown: the peer's own limit then stands, since a peer
    // advertises more than MaxBytes only when it can receive manifests, and
    // a sender waits for negotiation rather than fall back to legacy chunks.
    uint64_t PeerRouteSnapshotLimit(uint32_t peer) const;
    // Whether this node's route to a leader negotiated manifests, for its
    // AppendEntries responses: kept while the route renegotiates.
    bool ManifestRouteTo(uint32_t leader);
    void OnInstallSnapshot(ITimeSource::Time now, TMessageHolder<TInstallSnapshotResponse> message);
    void OnTimeoutNow(ITimeSource::Time now, TMessageHolder<TTimeoutNowRequest> message);
    void OnConfigurationBarrier(TMessageHolder<TConfigurationBarrierRequest> message);
    void OnConfigurationBarrier(ITimeSource::Time now, TMessageHolder<TConfigurationBarrierResponse> message);
    void MaybeDistributeConfigurationBarrier(ITimeSource::Time now);
    TMessageHolder<TMessage> CreateInstallSnapshot(uint32_t nodeId);
    bool SnapshotTransferAwaitsFormat(uint32_t nodeId) const;
    void Candidate(ITimeSource::Time now, TMessageHolder<TMessage> message);
    void Follower(ITimeSource::Time now, TMessageHolder<TMessage> message);
    void Leader(ITimeSource::Time now, TMessageHolder<TMessage> message);

    bool FollowsLeader(uint64_t term, uint32_t leaderId) const;
    void OnRequestVote(ITimeSource::Time now, TMessageHolder<TRequestVoteRequest> message);
    void OnRequestVote(TMessageHolder<TRequestVoteResponse> message);
    void OnPreVote(ITimeSource::Time now, TMessageHolder<TPreVoteRequest> message);
    void OnPreVote(TMessageHolder<TPreVoteResponse> message);
    void OnAppendEntries(ITimeSource::Time now, TMessageHolder<TAppendEntriesRequest> message);
    void OnAppendEntries(ITimeSource::Time now, TMessageHolder<TAppendEntriesResponse> message);

    void LeaderTimeout(ITimeSource::Time now);
    // Throws unless a transfer to target is allowed now; returns whether the
    // target has acknowledged this leader's complete log and commit index.
    bool CheckTransferTarget(uint32_t target) const;
    void HandOverLeadership(uint32_t target, ITimeSource::Time now);
    void ProgressDrainingTransfer(ITimeSource::Time now);
    void ProcessImpl(ITimeSource::Time now, TMessageHolder<TMessage> message, const std::shared_ptr<INode>& replyTo);
    void ProcessTimeoutImpl(ITimeSource::Time now);
    // Send at once if the newest mutation is durable, otherwise queue in order
    // until it is.
    void SendWhenDurable(uint32_t to, TMessageHolder<TMessage> message);
    // Send at once unless messages are held, otherwise queue behind them:
    // for replies that need nothing durable but must keep their order.
    void SendAfterHeld(uint32_t to, TMessageHolder<TMessage> message);
    struct TDurableMessage { uint64_t Ticket; uint32_t To; TMessageHolder<TMessage> Message; };
    uint64_t LastReleasedDurableTicket = 0;
    std::deque<TDurableMessage> DurableOutbox;
    // Committed entries never change: scan only past what was scanned.
    mutable uint64_t MembershipTargetScannedThrough = 0;
    mutable std::optional<std::pair<uint64_t, TMembershipTarget>> CommittedMembershipTarget;
    uint32_t PriorityOf(uint32_t id) const;
    void MaybeYieldToHigherPriority(ITimeSource::Time now);
    // Keep a copy of the committed membership target in the leader's retained
    // log, so a follower that catches up from a snapshot still receives one.
    void ReanchorMembershipTarget();
    void CandidateTimeout(ITimeSource::Time now);
    void FollowerTimeout(ITimeSource::Time now);
    std::optional<ITimeSource::Time> LatestLeadershipQuorumResponse(ITimeSource::Time now) const;
    bool HasRecentLeadershipQuorum(ITimeSource::Time now) const;
    void RecordLeadershipResponse(ITimeSource::Time now, uint32_t nodeId);
    ITimeSource::Time LeadershipExpirationDeadline(ITimeSource::Time latestResponse) const;
    void ExpireLeadership(ITimeSource::Time now);

    TMessageHolder<TRequestVoteRequest> CreateVote(uint32_t nodeId);
    TMessageHolder<TPreVoteRequest> CreatePreVote(uint32_t nodeId);
    void StartPreVote(ITimeSource::Time now);
    void StartElection(ITimeSource::Time now);
    bool AppendLeaderNoopIfNeeded();
    struct TOutgoingAppend {
        TMessageHolder<TAppendEntriesRequest> Message;
        TVolatileState::TAppendRpc Rpc;
    };
    // Builds a request without recording it; SendAppendEntries records it.
    TOutgoingAppend CreateAppendEntries(uint32_t nodeId, bool snapshotBoundaryProbe = false,
        bool pipelineBatch = false);
    // Sends an AppendEntries request to `node`. Its pending record and
    // LastSentSeqno are kept only if the transport accepts it: a refused
    // request never reaches the peer, so no reply can match it. For a peer in
    // the Replicate state an accepted batch also moves NextIndex past it.
    // Returns whether it was accepted.
    bool SendAppendEntries(uint32_t nodeId, INode& node, bool snapshotBoundaryProbe = false,
        bool pipelineBatch = false);
    bool AppendBatchesInFlight(uint32_t nodeId) const;
    // Whether another batch fits in the peer's Replicate window.
    bool AppendWindowOpen(uint32_t nodeId) const;
    ITimeSource::Time MakeElection(ITimeSource::Time now);
    ITimeSource::Time LeaderContactDeadline(ITimeSource::Time now) const;
    uint64_t NextSeqno();
    // A stable one-voter configuration naming this replica.
    bool IsSoleVoter() const;
    // Whether this term's responses show that the peer can install a snapshot.
    bool PeerAcceptsSnapshot(uint32_t nodeId) const;
    // What compaction may assume about a remote voter: this term's response
    // when there is one, otherwise the usable certificate's entry.
    struct TVoterCompactionFacts {
        bool Known = false, Fresh = false;
        bool InstallSnapshot = false, ApplicationSnapshotInstall = false;
        bool AcknowledgedConfiguration = false;
        uint64_t MaxSnapshotBytes = 0;
    };
    TVoterCompactionFacts VoterCompactionFacts(
        uint32_t voter, const TCompactionCertificate* certificate) const;
    // The newest committed certificate, if it describes the current committed
    // stable configuration and its voters and has not expired.
    const TCompactionCertificate* UsableCompactionCertificate() const;
    bool MembersSupportIdempotentEntries(bool control) const;
    bool MembersSupportMembershipTargets(bool assumeRefreshed) const;
    void RefreshCompactionCertificate() const;
    // Leader, after compacting past its newest certificate: append one from
    // this term's responses, or carry the usable one forward.
    void MaybeAppendCompactionCertificate();
    void SendReadProbe(uint32_t nodeId, INode& node);
    // Replication for a peer below the snapshot boundary: the next snapshot
    // chunk, or a boundary probe when the peer cannot install the image.
    void SendSnapshotOrProbe(uint32_t nodeId, INode& node);
    void AdvanceTerm(ITimeSource::Time now, uint64_t term, bool preserveIncomingSnapshot = false);
    bool ValidateRpc(TMessageHolder<TMessage> message, bool manifestTransfer = false) const;
    bool ValidateAppendConfiguration(TMessageHolder<TAppendEntriesRequest> message) const;
    void RequireLiveConfigurationStorage() const;
    void RefreshConfiguration(uint64_t commitIndex);
    void RebuildUncommittedLogUsage();
    void PruneCommittedLogUsage(uint64_t commitIndex);
    void RemoveUncommittedLogSuffix(uint64_t firstIndex);
    void RecordUncommittedLogEntry(uint64_t index, uint32_t bytes);
    bool FitsUncommittedLog(uint64_t bytes, size_t entries) const;
    bool FitsProposalLog(uint64_t bytes, size_t entries,
        bool preserveStableSuccessor = true) const;
    void EnsureProposalLogCapacity(uint64_t bytes, size_t entries,
        bool preserveStableSuccessor = true) const;

    uint32_t Id;
    TNodeDict Nodes;
    // InitialVoters is the immutable storage binding. Voters is the active
    // voting union (the union of both sets while a joint configuration is in
    // force); Learners is derived from that active membership.
    std::vector<uint32_t> InitialVoters, Voters, Learners;
    bool LocalIdempotentLogSupport = false;
    bool LocalApplicationSnapshotInstallSupport = false;
    // Cache of the newest committed certificate. Committed entries never
    // change, so the scan only moves forward.
    mutable std::optional<TCompactionCertificate> NewestCompactionCertificate;
    mutable uint64_t NewestCompactionCertificateIndex = 0;
    mutable uint64_t CompactionCertificateScanIndex = 0;
    mutable TMessageHolder<TLogEntry> NewestCompactionCertificateEntry;
    mutable bool CompactionCertificateSeeded = false;
    std::optional<TSnapshotCompactionCertificate> SnapshotCompactionCertificate(uint64_t snapshotIndex) const;
    std::optional<TConfigurationHistory> ConfigurationBaseline;
    std::optional<TConfigurationScan> Configuration;
    bool ConfigurationScanRequired = false;
    std::optional<TQuorum> VotingQuorum;
    int MinVotes;
    int Npeers;
    int Nservers;
    std::shared_ptr<IState> State;
    TLogLimits LogLimits;
    std::shared_ptr<TSnapshotInstallBudget> SnapshotInstallBudget;
    // Keeps this node's durable staging files exclusive across Raft instances
    // and processes that share a staging directory.
    std::shared_ptr<void> SnapshotStagingNamespaceLease;
    struct TUncommittedLogEntry { uint64_t Index; uint32_t Bytes; };
    std::deque<TUncommittedLogEntry> UncommittedLog;
    uint64_t UncommittedLogBytes = 0;
    std::unique_ptr<TVolatileState> VolatileState;
    uint64_t Seqno = 1; // zero is reserved for an unconfirmed read
    std::weak_ptr<IRsm> SnapshotApplication;
    TCompactionTimings CompactionTimings;
    // Last negotiated manifest support of this node's route to each peer.
    std::unordered_map<uint32_t, bool> NegotiatedManifestRoutes;
    class TIncomingSnapshotFile;
    class TIncomingSnapshotMemoryPayload;
    class TVerifiedIncomingPayload;
    struct TIncomingSnapshot {
        struct TMetadataContext {
            bool AllowFreshLearnerBootstrap;
            bool AllowStaleStoreRecovery;
            bool operator==(const TMetadataContext&) const = default;
        };
        uint64_t Term, Index, BoundaryTerm, Total;
        uint32_t Leader;
        ITimeSource::Time LastProgress;
        std::string Bytes;
        uint64_t ReceivedBytes = 0;
        bool Preallocated = false;
        std::shared_ptr<void> ReceiveReservation;
        std::unique_ptr<char[]> CoveredPrefix;
        size_t CoveredPrefixCapacity = 0;
        std::shared_ptr<TIncomingSnapshotFile> File;
        std::optional<TMetadataContext> ValidatedMetadata;
        std::optional<TSnapshotTransferIdentity> Transfer;
        std::shared_ptr<void> PayloadReservation;
        // Retain the first chunk's wire fence so later chunks cannot reveal a
        // joint snapshot after its magic was split across transport messages.
        bool JointElectionFenceLeader = false;
        std::string Payload;
        std::shared_ptr<TSnapshotInstallBudget::TReservation> HeapReceiveReservation;
        bool DurableStaging = false;
        // Received bytes covered by the last synced cursor record.
        uint64_t DurableReceivedBytes = 0;
    };
    std::optional<TIncomingSnapshot> IncomingSnapshot;
    std::optional<ITimeSource::Time> DurableStageLastProgress;
    std::shared_ptr<void> DormantSnapshotStageReservation;
    uint64_t DormantSnapshotStageReservationBytes = 0;
    enum class EIncomingSnapshotRestore { Missing, Invalid, OverBudget, Restored };
    // keepStagedPayload leaves a persistent staged payload's name in place
    // (the stage record is still removed) until a later call: storage may
    // link that file while installing it, which needs a name.
    void DiscardIncomingSnapshot(bool keepStagedPayload = false) noexcept;
    void AccountDormantSnapshotStage(ITimeSource::Time now) noexcept;
    bool PersistIncomingSnapshot(bool force = false) noexcept;
    EIncomingSnapshotRestore RestoreIncomingSnapshot(ITimeSource::Time now,
        const TInstallSnapshotRequest& request, const TSnapshotTransferIdentity& transfer,
        bool jointElectionFenceLeader);
    // Encodes the local snapshot for a peer format, reading the payload at
    // most once per snapshot object: every format's checksum derives from
    // the cached payload CRC.
    std::shared_ptr<const TSnapshotEncoding> EncodeLocalSnapshot(
        const std::shared_ptr<const TSnapshot>& snapshot,
        size_t maxConfigurationTransitions = TSnapshot::MaxConfigurationTransitions,
        bool includeMembershipHistory = true);
    std::weak_ptr<const TSnapshot> PayloadChecksumSnapshot;
    uint32_t PayloadChecksum = 0;
    std::shared_ptr<const TSnapshotEncoding> EncodedSnapshot;
    uint64_t EncodedSnapshotIndex = 0;
    std::shared_ptr<const TSnapshotEncoding> EncodedSnapshotExtendedHistory;
    uint64_t EncodedSnapshotExtendedHistoryIndex = 0;
    std::shared_ptr<const TSnapshotEncoding> EncodedSnapshotLegacyHistory;
    uint64_t EncodedSnapshotLegacyHistoryIndex = 0;
    std::shared_ptr<const TSnapshotEncoding> EncodedSnapshotLineage;
    uint64_t EncodedSnapshotLineageIndex = 0;
    std::shared_ptr<const TSnapshotEncoding> EncodedSnapshotBaseFormat;
    uint64_t EncodedSnapshotBaseFormatIndex = 0;
    ITimeSource::Time LastRaftTime{};
    // TLogLimits::LeaderLease: the start-up pre-vote refusal is armed.
    bool LeaderLeaseStarted = false;
    void StartLeaderLease(ITimeSource::Time now);
    std::optional<ITimeSource::Time> LeaderLeaseQuorumSent(ITimeSource::Time now) const;

    EState StateName;
    uint32_t Seed = 31337;
};

// The application threw while applying the committed entry at Index and left
// it unapplied. TRequestProcessor::ProcessCommitted retries it on its next call;
// TRaftServer logs the failure and retries on each tick. An application that
// throws after advancing LastAppliedIndex terminates the process instead, since
// the entry may be half applied.
struct TApplicationWriteError : std::runtime_error {
    TApplicationWriteError(uint64_t index, const std::string& reason)
        : std::runtime_error("Application write at index " + std::to_string(index) + " failed: " + reason)
        , Index(index) { }
    uint64_t Index;
};

struct TRequestProcessorTestAccess;

class TRequestProcessor {
public:
    struct TAdmissionLimits {
        size_t MaxPendingRequests = 1024;
        uint64_t MaxPendingRequestBytes = 64 * 1024 * 1024;
        uint64_t MaxPendingReplyBytes = 64 * 1024 * 1024;
        // End-to-end lifetime from admission, including leader discovery and forwarding.
        ITimeSource::Time::duration RequestTimeout = std::chrono::seconds(30);
        // How long a request may wait on a node that knows no leader (a
        // candidate, or a follower before it hears from one) before it is
        // answered Failed, which a client retries. Zero waits until
        // RequestTimeout. A node cut off from a majority never learns a
        // leader, so without a bound its clients wait out RequestTimeout.
        ITimeSource::Time::duration LeaderWaitTimeout = ITimeSource::Time::duration::zero();
        // Streams open at once, over every connection; another is refused
        // with Overloaded. Streams do not count as pending requests.
        size_t MaxStreams = 4096;
    };

    // Construct after restoring the RSM and before accepting network traffic.
    TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm, const TNodeDict& nodes);
    TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm,
                      const TNodeDict& nodes, TAdmissionLimits admissionLimits);
    TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm,
                      const TNodeDict& nodes, TAdmissionLimits admissionLimits,
                      std::shared_ptr<ITimeSource> timeSource);

    ~TRequestProcessor();
    TRequestProcessor(const TRequestProcessor&) = delete;
    TRequestProcessor& operator=(const TRequestProcessor&) = delete;

    void CheckStateChange();
    // Streams open now, over every connection.
    size_t OpenStreams() const { return StreamCount; }
    // Tells an ILeadershipObserver application of a start or stop of
    // leadership since the last call. CheckStateChange and ProcessCommitted
    // call it; a caller that changes Raft state otherwise can call it too.
    void NotifyLeadership();
    void OnCommandRequest(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo);
    // Idempotent writes are forwarded from followers only over a negotiated
    // sessionized route; the leader also gates on RSM and replica support.
    void OnIdempotentCommandRequest(TMessageHolder<TIdempotentCommandRequest> message,
                                    const std::shared_ptr<INode>& replyTo);
    enum class EIdempotencyControlOutcome {
        Applied,
        // Committed, but an earlier entry made it inapplicable on every replica;
        // Reason carries the validation error.
        Skipped,
        // This leader lost its term first. The record may still commit under
        // the next leader, so the outcome is unknown, as for a pending write.
        LeadershipLost,
    };
    struct TIdempotencyControlResult {
        uint64_t Index = 0;
        EIdempotencyControlOutcome Outcome = EIdempotencyControlOutcome::Applied;
        std::string Reason;
    };
    using TIdempotencyControlCallback = std::function<void(const TIdempotencyControlResult&)>;
    // Replicate a session close or epoch advance. The returned index identifies
    // the control record; application state changes only when it is applied.
    // onDone, when given, runs once with the outcome, from ProcessCommitted or
    // when request pruning sees the term end. It must not throw: like a failed
    // apply, an exception from it terminates the process.
    uint64_t ProposeIdempotencyControl(TIdempotencyControlOperation operation,
        TIdempotencyControlCallback onDone = {});
    void OnForwardedCommandRequest(TMessageHolder<TForwardedCommandRequest> message,
                                   const std::shared_ptr<INode>& peer);
    void OnSessionForwardedCommandRequest(TMessageHolder<TSessionForwardedCommandRequest> message,
                                          const std::shared_ptr<INode>& peer);
    // Unattributed responses are ignored; pass the configured outbound peer.
    void OnCommandResponse(TMessageHolder<TCommandResponse> message, const std::shared_ptr<INode>& peer = {});
    void OnForwardedCommandResponse(TMessageHolder<TForwardedCommandResponse> message,
                                    const std::shared_ptr<INode>& peer);
    void OnSessionForwardedCommandResponse(TMessageHolder<TSessionForwardedCommandResponse> message,
                                          const std::shared_ptr<INode>& peer);
    void OnPeerDisconnected(const std::shared_ptr<INode>& peer);
    // Keep command forwarding aligned with runtime peer endpoint changes.
    void AddPeerEndpoint(uint32_t id, std::shared_ptr<INode> peer);
    // The endpoint requests for peer id are routed to, or null.
    std::shared_ptr<INode> PeerEndpoint(uint32_t id) const;
    bool ReplacePeerEndpoint(uint32_t id, const std::shared_ptr<INode>& oldPeer,
                             const std::shared_ptr<INode>& newPeer) noexcept;
    void RemovePeerEndpoint(uint32_t id, const std::shared_ptr<INode>& peer) noexcept;
    void ProcessCommitted();
    void ProcessWaiting();
    void CleanUp(const std::shared_ptr<INode>& replyTo);

private:
    // Test seam for exercising the wire-cookie boundary without billions of requests.
    friend struct TRequestProcessorTestAccess;
    bool TryAdmit(const TMessageHolder<TCommandRequest>& message, const std::shared_ptr<INode>& replyTo,
                  uint64_t& admissionId);
    bool TryAdmit(uint64_t bytes, const std::shared_ptr<INode>& replyTo, uint64_t& admissionId);
    bool AdmissionExpired(uint64_t admissionId, ITimeSource::Time now) const;
    void ReleaseAdmission(uint64_t admissionId) noexcept;
    void ReleaseIdempotentPending(uint64_t index) noexcept;
    void EraseWriteAnswer(uint64_t index) noexcept;
    void DispatchCommandRequest(TMessageHolder<TCommandRequest> message,
                                const std::shared_ptr<INode>& replyTo, uint64_t admissionId);
    void Forward(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
                 uint64_t admissionId);
    void ForwardIdempotent(TMessageHolder<TIdempotentCommandRequest> message,
                           const TIdempotentOperationIdentity& identity,
                           const std::shared_ptr<INode>& replyTo, uint64_t admissionId,
                           uint64_t& reservedReplyBytes);
    void OnReadRequest(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
                       uint64_t admissionId);
    void OnMembershipRequest(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
        uint64_t admissionId);
    void OnMembershipStatus(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
        uint64_t admissionId);
    void OnLeadershipTransfer(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
        uint64_t admissionId);
    // Answers leadership transfers whose target now leads or whose time ran out.
    void ProcessLeadershipTransfers();
    void OnWriteRequest(TMessageHolder<TCommandRequest> message, const std::shared_ptr<INode>& replyTo,
                        uint64_t admissionId);
    void OnIdempotentCommandRequestInternal(TMessageHolder<TIdempotentCommandRequest> message,
                                            const std::shared_ptr<INode>& replyTo, bool forwarded);
    void ExpireLeaderWaits(ITimeSource::Time now);
    void PruneRequests(const std::shared_ptr<INode>& disconnected = {});
    void ForcePruneRequests();
    void ExpireRequests(ITimeSource::Time now, const std::shared_ptr<INode>& disconnected = {});
    void CancelForwarded(const std::shared_ptr<INode>& disconnected = {}, bool peerFailure = false);

    std::shared_ptr<TRaft> Raft;
    std::shared_ptr<IRsm> Rsm;
    TNodeDict Nodes;
    TAdmissionLimits AdmissionLimits;
    std::shared_ptr<ITimeSource> TimeSource;
    struct TAdmission { uint64_t Bytes; ITimeSource::Time Deadline; };
    std::unordered_map<uint64_t, TAdmission> Admissions;
    // The same admissions ordered by deadline, so that expiry need not scan
    // every pending request each time requests are pruned.
    std::set<std::pair<ITimeSource::Time, uint64_t>> AdmissionDeadlines;
    uint64_t PendingRequestBytes = 0;
    uint64_t PendingReplyBytes = 0;
    uint64_t NextAdmissionId = 1;

    struct TWaiting {
        uint64_t Index;
        uint64_t Seqno = 0;
        TMessageHolder<TCommandRequest> Command;
        std::shared_ptr<INode> ReplyTo;
        // Zero is reserved for requests not owned by a leadership term.
        uint64_t Term = 0;
        uint64_t AdmissionId = 0;
        // WaitingStateChange only: when the request began waiting for a leader.
        ITimeSource::Time WaitingSince{};
    };
    std::queue<TWaiting> Waiting;
    std::queue<TWaiting> StrongWaiting;
    std::queue<TWaiting> WaitingStateChange;
    // A leadership transfer's client, answered once. A follower forwards the
    // request but also answers it itself once it sees the target lead: the
    // leader change cancels the forwarded copy (CancelForwarded).
    struct TTransferAnswer {
        uint64_t Cookie = 0;
        std::shared_ptr<INode> ReplyTo;
        uint64_t AdmissionId = 0;
        bool Answered = false;
    };
    struct TTransferWaiter {
        uint32_t Target = 0;
        ITimeSource::Time Deadline;
        std::shared_ptr<TTransferAnswer> Answer;
    };
    std::vector<TTransferWaiter> TransferWaiters;
    void AnswerTransfer(TTransferAnswer& answer, uint32_t code, std::string_view text);

    struct TAnswer {
        uint64_t Term;
        TMessageHolder<TMessage> Reply;
    };
    // Retain application replies only for live local writes, matched by index
    // and term. An overwritten index must never redeem an older request.
    std::unordered_map<uint64_t, uint64_t> PendingWriteTerms;
    std::unordered_map<uint64_t, TAnswer> WriteAnswers;
    struct TIdempotentPending {
        uint64_t Term = 0;
        TIdempotentOperationIdentity Identity;
        uint32_t Cookie = 0;
        std::shared_ptr<INode> ReplyTo;
        uint64_t AdmissionId = 0;
        uint64_t ReservedReplyBytes = 0;
    };
    std::unordered_map<uint64_t, TIdempotentPending> PendingIdempotentWrites;
    struct TIdempotencyControlPending {
        uint64_t Term = 0;
        TIdempotencyControlCallback OnDone;
    };
    std::unordered_map<uint64_t, TIdempotencyControlPending> PendingIdempotencyControls;
    uint64_t RequestsTerm = 0;
    EState RequestsState = EState::NONE;
    uint32_t RequestsLeaderId = 0;
    struct TForwarded {
        std::shared_ptr<INode> Client, Peer;
        uint32_t OriginalCookie, LeaderId;
        uint64_t Term;
        uint64_t AdmissionId;
        bool Sessionized;
        bool Idempotent = false;
        TIdempotentOperationIdentity IdempotentIdentity;
        uint64_t ReservedReplyBytes = 0;
    };
    // Never reuse a wire correlation ID within this processor, including after
    // failure. IDs above uint32 use the extended forwarded-command envelope.
    uint64_t NextForwardId = 1;
    // The application, if it observes leadership; the term it was told it
    // leads (0: none); the term of the last entry ProcessCommitted visited.
    ILeadershipObserver* LeadershipObserver = nullptr;
    // Open streams by connection and cookie.
    IStreamingRsm* StreamingRsm = nullptr;
    std::map<const INode*, std::map<uint32_t, std::shared_ptr<TPushStream>>> Streams;
    size_t StreamCount = 0;
    void OnStreamRequest(TMessageHolder<TCommandRequest> command, const std::shared_ptr<INode>& replyTo);
    void CloseStreams(const INode* client, bool notify);
    uint64_t ObservedLeaderTerm = 0;
    uint64_t LastAppliedTerm = 0;
    uint64_t ForwardingSession = 0;
    std::unordered_map<uint64_t, TForwarded> Forwarded;
};

