#pragma once
#include <algorithm>
#include <chrono>
#include <concepts>
#include <memory>
#include <vector>

#include <assert.h>
#include <stdint.h>
#include <string.h>
#include <typeinfo>
#include <stdexcept>

struct TMessageLimits {
    uint32_t MaxFrameBytes = 16 * 1024 * 1024;
    uint64_t MaxBatchBytes = 64 * 1024 * 1024;
    uint32_t MaxEntries = 4096;
};

struct TMessageError : std::runtime_error { using std::runtime_error::runtime_error; };
void ValidateMessageLimits(const TMessageLimits& limits);
void ValidateMessageHeader(uint32_t type, uint32_t length, const TMessageLimits& limits = {});

enum class EMessageType : uint32_t {
    NONE = 0,
    LOG_ENTRY = 1,
    REQUEST_VOTE_REQUEST = 2,
    REQUEST_VOTE_RESPONSE = 3,
    APPEND_ENTRIES_REQUEST = 4,
    APPEND_ENTRIES_RESPONSE = 5,
    INSTALL_SNAPSHOT_REQUEST = 6,
    INSTALL_SNAPSHOT_RESPONSE = 7,
    COMMAND_REQUEST = 8,
    COMMAND_RESPONSE = 9,
    TIMEOUT_NOW_REQUEST = 10,
    CONFIGURATION_BARRIER_REQUEST = 11,
    CONFIGURATION_BARRIER_RESPONSE = 12,
    PRE_VOTE_REQUEST = 13,
    PRE_VOTE_RESPONSE = 14,
    FORWARDED_COMMAND_REQUEST = 15,
    FORWARDED_COMMAND_RESPONSE = 16,
    PEER_CAPABILITIES_REQUEST = 17,
    PEER_CAPABILITIES_RESPONSE = 18,
    SESSION_FORWARDED_COMMAND_REQUEST = 19,
    SESSION_FORWARDED_COMMAND_RESPONSE = 20,
    IDEMPOTENT_COMMAND_REQUEST = 21,
    IDEMPOTENT_COMMAND_RESPONSE = 22,
    INSTALL_SNAPSHOT_RANGE_REQUEST = 23,
};

struct TMessage {
    static constexpr EMessageType MessageType = EMessageType::NONE;
    uint32_t Type;
    uint32_t Len;
    char Value[0];
};

static_assert(sizeof(TMessage) == 8);

struct TLogEntry: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::LOG_ENTRY;
    enum EFlags : uint64_t {
        ENone = 0,
        EStub = 1,
        // Reserved for versioned idempotent-operation log records.
        EIdempotent = uint64_t(1) << 1,
        // Reserved for versioned idempotency session control records.
        EIdempotencyControl = uint64_t(1) << 2,
        // Raft metadata recording voters' snapshot-install capabilities; never
        // reaches the application. See compaction_certificate.h.
        ECompactionCertificate = uint64_t(1) << 3,
        // Raft metadata: a replicated membership target with peer endpoints;
        // never reaches the application. See membership_target.h.
        EMembershipTarget = uint64_t(1) << 4,
        // Marks entries consumed by the guarded live membership protocol.
        EConfiguration = uint64_t(1) << 63,
    };
    uint64_t Term = 1;
    uint64_t Flags = 0;
    char Data[0];
};

struct TMessageEx: public TMessage {
    uint32_t Src = 0;
    uint32_t Dst = 0;
    uint64_t Term = 0;
    uint64_t Seqno = 0;
};

static_assert(sizeof(TMessageEx) == sizeof(TMessage)+24);

struct TRequestVoteRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::REQUEST_VOTE_REQUEST;
    static constexpr uint32_t JointConsensusCapable = 1u << 0;
    uint64_t LastLogIndex;
    uint64_t LastLogTerm;
    uint32_t CandidateId;
    uint32_t Padding = 0;
};

static_assert(sizeof(TRequestVoteRequest) == sizeof(TMessageEx)+24);

struct TRequestVoteResponse: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::REQUEST_VOTE_RESPONSE;
    uint32_t VoteGranted;
    uint32_t Padding = 0;
};

static_assert(sizeof(TRequestVoteResponse) == sizeof(TMessageEx)+8);

struct TPreVoteRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::PRE_VOTE_REQUEST;
    static constexpr uint32_t JointConsensusCapable = 1u << 0;
    uint64_t ProspectiveTerm;
    uint64_t LastLogIndex;
    uint64_t LastLogTerm;
    uint32_t CandidateId;
    uint32_t Padding = 0;
};

static_assert(sizeof(TPreVoteRequest) == sizeof(TMessageEx)+32);

struct TPreVoteResponse: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::PRE_VOTE_RESPONSE;
    uint64_t ProspectiveTerm;
    uint32_t VoteGranted;
    uint32_t Padding = 0;
};

static_assert(sizeof(TPreVoteResponse) == sizeof(TMessageEx)+16);

struct TAppendEntriesRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::APPEND_ENTRIES_REQUEST;
    // Set in LeaderCommit on configuration-bearing AppendEntries. Receivers
    // that predate the joint election fence reject the reserved out-of-range bit.
    static constexpr uint64_t JointElectionFenceLeader = uint64_t(1) << 63;
    uint64_t PrevLogIndex = 0;
    uint64_t PrevLogTerm = 0;
    uint64_t LeaderCommit = 0;
    uint32_t LeaderId = 0;
    uint32_t Nentries = 0;
};

static_assert(sizeof(TAppendEntriesRequest) == sizeof(TMessageEx) + 32);

struct TAppendEntriesResponse: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::APPEND_ENTRIES_RESPONSE;
    static constexpr uint32_t SupportsConfigurationBarrier = 1u << 0;
    static constexpr uint32_t SupportsSnapshotHistory1024 = 1u << 1;
    static constexpr uint32_t SupportsSnapshotHistory256 = 1u << 2;
    static constexpr uint32_t SupportsInstallSnapshot = 1u << 3;
    static constexpr uint32_t SupportsSnapshotHistory32 = 1u << 4;
    static constexpr uint32_t SupportsSnapshotLineage = 1u << 5;
    static constexpr uint32_t SupportsJointConsensus = 1u << 6;
    static constexpr uint32_t SupportsIdempotentLogEntries = 1u << 7;
    // Separate from the older idempotent-command bit so mixed-version peers
    // never apply session-control entries as ordinary application commands.
    static constexpr uint32_t SupportsIdempotencyControlEntries = 1u << 8;
    // Padding's upper bits carry the receiver's maximum snapshot image size in
    // 64 KiB units. A missing bit identifies a legacy peer with the 64 MiB cap;
    // a present bit with a zero size advertises that no image can be accepted.
    static constexpr uint32_t SupportsSnapshotSizeNegotiation = 1u << 9;
    // Marks peers that reject old-format vote requests while a joint
    // configuration is active. Old readers may decode it as a larger limit,
    // still capped by their local snapshot maximum.
    static constexpr uint32_t SupportsJointElectionFence = 1u << 30;
    // Membership target control entries (membership_target.h). Like the bit
    // above, it lies above any encoded snapshot size, and older readers decode
    // it as a larger limit, still capped by their local maximum.
    static constexpr uint32_t SupportsMembershipTargets = 1u << 29;
    // Application snapshot restore is a separate requirement from the storage
    // backend's ability to adopt the Raft snapshot. This high bit was outside
    // the range emitted by the uint32_t size encoder and is ignored by older
    // peers, which may decode it as a larger maximum that is still capped by
    // their own TSnapshot::MaxBytes.
    static constexpr uint32_t SupportsApplicationSnapshotInstall = 1u << 31;
    // The size field (bits 10-27) counts 1 MiB units instead of 64 KiB. Set
    // only for limits of 16 GiB and more, which 64 KiB units cannot express;
    // earlier encoders never reached this bit (they sent at most 4096 units).
    // An older decoder reads it as part of the size, so it sees at least
    // 16 GiB, still capped by its own maximum: never more than this node
    // accepts.
    static constexpr uint32_t SupportsLargeSnapshotUnits = 1u << 28;
    static constexpr uint32_t SnapshotSizeUnitBytes = 64u * 1024;
    static constexpr uint32_t LargeSnapshotSizeUnitBytes = 1024u * 1024;
    static constexpr uint32_t SnapshotSizeShift = 10;
    static constexpr uint32_t SnapshotSizeUnits = (SupportsLargeSnapshotUnits >> SnapshotSizeShift) - 1;
    // Largest encodable limit: just under 256 GiB. Larger limits saturate,
    // and every limit rounds down to its unit, so a sender never overestimates.
    static constexpr uint64_t MaxEncodedSnapshotBytes =
        uint64_t(SnapshotSizeUnits) * LargeSnapshotSizeUnitBytes;
    static constexpr uint32_t EncodeSnapshotMaxBytes(uint64_t bytes) {
        const auto units = bytes / SnapshotSizeUnitBytes;
        if (units <= SnapshotSizeUnits)
            return SupportsSnapshotSizeNegotiation | (uint32_t(units) << SnapshotSizeShift);
        const auto largeUnits = std::min<uint64_t>(bytes / LargeSnapshotSizeUnitBytes, SnapshotSizeUnits);
        return SupportsSnapshotSizeNegotiation | SupportsLargeSnapshotUnits |
            (uint32_t(largeUnits) << SnapshotSizeShift);
    }
    static constexpr uint64_t DecodeSnapshotMaxBytes(uint32_t padding) {
        const uint64_t units = (padding & ~(SupportsApplicationSnapshotInstall |
            SupportsJointElectionFence | SupportsMembershipTargets | SupportsLargeSnapshotUnits)) >>
            SnapshotSizeShift;
        return units * ((padding & SupportsLargeSnapshotUnits)
            ? LargeSnapshotSizeUnitBytes : SnapshotSizeUnitBytes);
    }
    static constexpr uint64_t DecodeSnapshotMaxBytesOrLegacy(
            uint32_t padding, uint64_t legacyMaxBytes) {
        const auto decoded = DecodeSnapshotMaxBytes(padding);
        return (padding & SupportsSnapshotSizeNegotiation) ? decoded : legacyMaxBytes;
    }
    // The configuration barrier carries its limit in 64 KiB units below bit 31.
    static constexpr uint64_t MaxBarrierSnapshotBytes =
        uint64_t(SupportsApplicationSnapshotInstall - 1) * SnapshotSizeUnitBytes;
    static constexpr uint32_t EncodeConfigurationBarrierSnapshotLimit(
            uint64_t maxBytes, uint64_t legacyMaxBytes,
            bool certifiesApplicationSnapshotInstall = false) {
        // Preserve a zero size field for the legacy 64 MiB limit; a separate
        // capability marker can still certify application restore support.
        const auto limit = maxBytes == legacyMaxBytes
            ? 0u : uint32_t(maxBytes / SnapshotSizeUnitBytes);
        return limit | (certifiesApplicationSnapshotInstall
            ? SupportsApplicationSnapshotInstall : 0u);
    }
    // Success: matched index. Failure: zero or a compacted-boundary probe hint;
    // a hint never advances MatchIndex or confirms a read.
    uint64_t MatchIndex;
    uint32_t Success;
    // Feature advertisement bits. Older binaries leave reserved bits zero;
    // receivers ignore feature bits they do not recognize.
    uint32_t Padding = 0;
};

static_assert(sizeof(TAppendEntriesResponse) == sizeof(TMessageEx) + 16);

struct TInstallSnapshotRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::INSTALL_SNAPSHOT_REQUEST;
    static constexpr uint32_t MaxChunkBytes = 64 * 1024;
    static constexpr uint32_t JointElectionFenceLeader = 1u << 31;
    static constexpr uint32_t DoneFlag = 1u;
    static constexpr uint32_t Windowed = 1u << 1;
    uint64_t SnapshotIndex = 0, SnapshotTerm = 0, TotalBytes = 0, Offset = 0;
    uint32_t LeaderId = 0, Done = 0;
    char Data[0];
};
static_assert(sizeof(TInstallSnapshotRequest) == sizeof(TMessageEx) + 40);
// Negotiated snapshot transfer protocol. Each request carries a bounded range
// from exactly one manifest, payload, or checksum phase. Offset is local to the
// selected phase; receivers map it into the legacy encoded-image stream after
// validating the manifest fields.
struct TInstallSnapshotRangeRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST;
    static constexpr uint32_t MaxChunkBytes = TInstallSnapshotRequest::MaxChunkBytes;
    static constexpr uint32_t JointElectionFenceLeader = TInstallSnapshotRequest::JointElectionFenceLeader;
    // Sent by a leader with several ranges in flight; see SnapshotTransferWindow.
    static constexpr uint32_t Windowed = TInstallSnapshotRequest::Windowed;
    enum class EPhase : uint32_t { Metadata = 1, Payload = 2, Checksum = 3 };
    uint64_t SnapshotIndex = 0, SnapshotTerm = 0;
    uint64_t MetadataBytes = 0, PayloadBytes = 0, Offset = 0;
    uint32_t LeaderId = 0, Phase = 0, ManifestVersion = 0, Flags = 0, Checksum = 0, Reserved = 0;
    char Data[0];
};
static_assert(sizeof(TInstallSnapshotRangeRequest) == sizeof(TMessageEx) + 64);
struct TInstallSnapshotResponse: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::INSTALL_SNAPSHOT_RESPONSE;
    uint64_t SnapshotIndex = 0, NextOffset = 0;
    uint32_t Success = 0, Installed = 0;
};
static_assert(sizeof(TInstallSnapshotResponse) == sizeof(TMessageEx) + 24);

// Ask a caught-up voter in the committed new set of a joint configuration to
// start an election immediately so a leader excluded from that set can step
// down before the stable successor is proposed.
struct TTimeoutNowRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::TIMEOUT_NOW_REQUEST;
    uint32_t LeaderId = 0, TargetId = 0;
    uint64_t LastLogIndex = 0, LastLogTerm = 0;
    uint64_t CommitIndex = 0, CommitTerm = 0;
    uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
};
static_assert(sizeof(TTimeoutNowRequest) == sizeof(TMessageEx) + 56);

// Leader certificate that every active voter acknowledged a committed
// configuration boundary. Followers use it to compact safely without
// inferring peer progress from their own local commit index.
struct TConfigurationBarrierRequest: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::CONFIGURATION_BARRIER_REQUEST;
    uint32_t LeaderId = 0;
    // Maximum snapshot size accepted by every active voter, in 64 KiB units.
    // Zero is the legacy 64 MiB certificate. The high bit certifies that every
    // voter can restore the application image as well as install it in storage.
    uint32_t Padding = 0;
    uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
};
static_assert(sizeof(TConfigurationBarrierRequest) == sizeof(TMessageEx) + 24);

struct TConfigurationBarrierResponse: public TMessageEx {
    static constexpr EMessageType MessageType = EMessageType::CONFIGURATION_BARRIER_RESPONSE;
    uint64_t ConfigurationIndex = 0, ConfigurationTerm = 0;
    uint32_t Accepted = 0, Padding = 0;
};
static_assert(sizeof(TConfigurationBarrierResponse) == sizeof(TMessageEx) + 24);

struct TCommandRequest: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::COMMAND_REQUEST;
    enum EFlags {
        ENone = 0,
        EWrite = 1, //

        // Read semantics. The default (no flag) reads on the node that believes it
        // leads, without confirming that belief: a deposed leader that has not yet
        // heard of its successor answers from its older state, so default reads
        // are not linearizable (test_default_leader_read_is_stale_on_a_deposed_leader).
        EStale = 2, // stale read, can read from follower
        EConsistent = 4, // linearizable read: a quorum confirms leadership after the read arrives
        EForwarded = 8, // internal one-hop marker, independent of client cookies
        // Membership admin requests (membership_target.h), never seen by the
        // application. EMembership carries an encoded target in Data; the
        // leader proposes it and answers with its index once it commits.
        // EMembershipStatus is answered by any node with a text report of
        // its committed target and active configuration.
        EMembership = 16,
        EMembershipStatus = 32,
        // Opens a server-pushed stream on this connection, or, with the
        // cookie of a stream still open on it, sends that stream a request
        // (docs/streams.md). Alone: never with another flag. Answered by
        // the node it reaches, never forwarded.
        EStream = 64,
        // An admin request (authorized as EMembership) to hand leadership to
        // the voter whose id is the 4-byte Data. Forwarded to the leader,
        // which answers once the target leads, or with an error if it does
        // not within two election timeouts.
        ELeadershipTransfer = 128,
    };
    uint32_t Flags = ENone;
    uint32_t Cookie = 0;
    char Data[0];
};

static_assert(sizeof(TCommandRequest) == sizeof(TMessage) + 8);

// Opt-in request envelope for durable write deduplication. It remains separate
// from TCommandRequest so legacy payloads and at-least-once semantics do not
// change. Until a node has the durable RSM contract, it must reject this type.
struct TIdempotentCommandRequest: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::IDEMPOTENT_COMMAND_REQUEST;
    static constexpr uint32_t CurrentVersion = 1;
    uint32_t Version = CurrentVersion, Reserved = 0;
    uint64_t Epoch = 0;
    uint64_t SessionIdHigh = 0, SessionIdLow = 0;
    uint64_t Sequence = 0;
    uint32_t Flags = TCommandRequest::EWrite;
    uint32_t Cookie = 0;
    char Data[0];
};
static_assert(sizeof(TIdempotentCommandRequest) == sizeof(TMessage) + 48);

struct TCommandResponse: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::COMMAND_RESPONSE;
    enum EErrorCode : uint32_t {
        Success = 0,
        Failed = 1,
        // Data may carry the application's reason (a TMessageError's text).
        ApplicationReadFailed = 2,
        Overloaded = 3,
        TimedOut = 4,
        Unsupported = 5,
        // Deterministic idempotent-write protocol outcomes.
        IdempotencyConflict = 6,
        SequenceGap = 7,
        StaleEpoch = 8,
        SessionClosed = 9,
        AlreadyCompleted = 10,
        // The write committed and its index was consumed, but the application
        // rejected it without effects; Data may carry the reason.
        ApplicationRejected = 11,
        // The last frame of a stream that ended normally; Data may carry a
        // reason. Every frame before it has Success, and a stream that
        // fails ends with another error code instead.
        StreamEnded = 12,
    };
    uint64_t Index = 0;
    uint32_t Cookie = 0;
    uint32_t ErrorCode = 0;
    char Data[0];
};

static_assert(sizeof(TCommandResponse) == sizeof(TMessage) + 16);

struct TIdempotentCommandResponse: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::IDEMPOTENT_COMMAND_RESPONSE;
    uint32_t Version = TIdempotentCommandRequest::CurrentVersion, Reserved = 0;
    uint64_t Index = 0;
    uint64_t Epoch = 0;
    uint64_t SessionIdHigh = 0, SessionIdLow = 0;
    uint64_t Sequence = 0;
    uint32_t Cookie = 0;
    uint32_t ErrorCode = 0;
    char Data[0];
};
static_assert(sizeof(TIdempotentCommandResponse) == sizeof(TMessage) + 56);

// Internal forwarding envelope used after the legacy 32-bit command cookie
// range is exhausted. Its opaque payload is the original TCommandRequest data.
struct TForwardedCommandRequest: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::FORWARDED_COMMAND_REQUEST;
    uint64_t ForwardCookie = 0;
    uint32_t Flags = TCommandRequest::ENone;
    uint32_t ClientCookie = 0;
    char Data[0];
};
static_assert(sizeof(TForwardedCommandRequest) == sizeof(TMessage) + 16);

// Response fields are carried directly, replacing the 32-bit client cookie
// slot with the 64-bit forwarding correlation while preserving the response
// index, application error and data.
struct TForwardedCommandResponse: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::FORWARDED_COMMAND_RESPONSE;
    uint64_t ForwardCookie = 0;
    uint64_t Index = 0;
    uint32_t ClientCookie = 0;
    uint32_t ErrorCode = 0;
    char Data[0];
};
static_assert(sizeof(TForwardedCommandResponse) == sizeof(TMessage) + 24);

// Sessionized forwarding prevents a delayed reply from an earlier processor
// instance matching a reused 64-bit correlation ID on a live peer connection.
struct TSessionForwardedCommandRequest: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::SESSION_FORWARDED_COMMAND_REQUEST;
    // The opaque payload is a complete TIdempotentCommandRequest when set.
    static constexpr uint32_t EIdempotent = 1u << 31;
    uint64_t SessionId = 0;
    uint64_t ForwardCookie = 0;
    uint32_t Flags = TCommandRequest::ENone;
    uint32_t ClientCookie = 0;
    char Data[0];
};
static_assert(sizeof(TSessionForwardedCommandRequest) == sizeof(TMessage) + 24);

struct TSessionForwardedCommandResponse: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::SESSION_FORWARDED_COMMAND_RESPONSE;
    uint64_t SessionId = 0;
    uint64_t ForwardCookie = 0;
    uint64_t Index = 0;
    uint32_t ClientCookie = 0;
    uint32_t ErrorCode = 0;
    char Data[0];
};
static_assert(sizeof(TSessionForwardedCommandResponse) == sizeof(TMessage) + 32);

// Connection-level compatibility probe. Unknown message types are rejected by
// older nodes, which close the probe connection and allow a legacy reconnect.
struct TPeerCapabilitiesRequest: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::PEER_CAPABILITIES_REQUEST;
    static constexpr uint32_t CurrentVersion = 1;
    static constexpr uint64_t ExtendedForwarding = uint64_t(1) << 0;
    static constexpr uint64_t SessionizedForwarding = uint64_t(1) << 1;
    static constexpr uint64_t SnapshotTransferManifest = uint64_t(1) << 2;
    // Allows a sender to accept a receiver's retained prefix offset when a
    // transfer is restarted from byte zero after losing its volatile cursor.
    static constexpr uint64_t SnapshotTransferResume = uint64_t(1) << 3;
    // Receiver has a configured Linux staging directory and persists partial
    // manifest transfers across its own process restart.
    static constexpr uint64_t SnapshotTransferDurableResume = uint64_t(1) << 4;
    // Receiver accepts several manifest ranges in flight: it answers a range
    // beyond its received offset (one lost in transit) with that offset
    // instead of rejecting the transfer, when the range is marked Windowed.
    static constexpr uint64_t SnapshotTransferWindow = uint64_t(1) << 5;
    // The responder runs in large-image mode (TLogLimits::
    // MaxLargeSnapshotImageBytes) and accepts manifest transfers above
    // TSnapshot::MaxStreamedBytes. Only a server in that mode answers it.
    static constexpr uint64_t SnapshotTransferLarge = uint64_t(1) << 6;
    uint32_t MinVersion = CurrentVersion;
    uint32_t MaxVersion = CurrentVersion;
    uint64_t Features = 0;
    uint64_t ConnectionId = 0;
};
static_assert(sizeof(TPeerCapabilitiesRequest) == sizeof(TMessage) + 24);

struct TPeerCapabilitiesResponse: public TMessage {
    static constexpr EMessageType MessageType = EMessageType::PEER_CAPABILITIES_RESPONSE;
    uint32_t Version = TPeerCapabilitiesRequest::CurrentVersion;
    uint32_t Reserved = 0;
    uint64_t Features = 0;
    uint64_t ConnectionId = 0;
};
static_assert(sizeof(TPeerCapabilitiesResponse) == sizeof(TMessage) + 24);

// Default Raft timing. TRaft::TLogLimits overrides it per instance.
struct TTimeout {
    static constexpr std::chrono::milliseconds Election = std::chrono::milliseconds(5000);
    static constexpr std::chrono::milliseconds Heartbeat = Election / 2;
    // Yield stale leaders after this long without a fresh quorum of voter
    // responses: four heartbeat rounds (docs/leadership-expiration.md).
    static constexpr std::chrono::milliseconds LeadershipExpiration = Election * 2;
    static constexpr std::chrono::milliseconds LeadershipTransferRetry = std::chrono::milliseconds(1000);
    static constexpr std::chrono::milliseconds Rpc = std::chrono::milliseconds(10000);
    // Keep snapshot transfers across normal RPC retries, but expire sender pins
    // and receiver buffers after this much time without forward progress.
    static constexpr std::chrono::milliseconds SnapshotTransferIdle = std::chrono::seconds(30);
    // Re-advertise configuration-compaction certificates so a restarted
    // follower can reconstruct its volatile certificate without a new term.
    static constexpr std::chrono::milliseconds ConfigurationBarrierRefresh = std::chrono::seconds(30);
};

template<typename T>
requires std::derived_from<T, TMessage>
struct TMessageHolder {
    T* Mes;
    std::shared_ptr<char[]> RawData;
    size_t Capacity = 0; // Allocated bytes accessible starting at Mes.

    uint32_t PayloadSize = 0;
    std::shared_ptr<TMessageHolder<TMessage>[]> Payload;
    size_t PayloadCapacity = 0;

    TMessageHolder()
        : Mes(nullptr)
    { }

    template<typename U>
    requires std::derived_from<U, T>
    TMessageHolder(U* u,
        const std::shared_ptr<char[]>& rawData,
        uint32_t payloadSize = 0,
        const std::shared_ptr<TMessageHolder<TMessage>[]>& payload = {}, size_t capacity = 0,
        size_t payloadCapacity = 0)
        : Mes(u)
        , RawData(rawData)
        , Capacity(capacity)
        , PayloadSize(payloadSize)
        , Payload(payload)
        , PayloadCapacity(payloadCapacity)
    { }

    template<typename U>
    requires std::derived_from<U, T>
    TMessageHolder(const TMessageHolder<U>& other)
        : Mes(other.Mes)
        , RawData(other.RawData)
        , Capacity(other.Capacity)
        , PayloadSize(other.PayloadSize)
        , Payload(other.Payload)
        , PayloadCapacity(other.PayloadCapacity)
    { }

    void InitPayload(uint32_t size) {
        InitPayload(size, {});
    }

    void InitPayload(uint32_t size, std::shared_ptr<void> lifetime) {
        PayloadSize = size;
        auto* payload = new TMessageHolder<TMessage>[size];
        if (lifetime) {
            Payload = std::shared_ptr<TMessageHolder<TMessage>[]>(payload,
                [lifetime = std::move(lifetime)](TMessageHolder<TMessage>* value) {
                    (void)lifetime;
                    delete[] value;
                });
        } else {
            Payload = std::shared_ptr<TMessageHolder<TMessage>[]>(payload);
        }
        PayloadCapacity = size;
    }

    T* operator->() {
        return Mes;
    }

    const T* operator->() const {
        return Mes;
    }

    operator bool() const {
        return !!Mes;
    }

    bool HasValidExtent() const {
        return Mes && RawData && Capacity >= sizeof(TMessage) &&
            Mes->Len >= sizeof(TMessage) && Mes->Len <= Capacity;
    }

    bool IsEx() const {
        return HasValidExtent() && Mes->Len >= sizeof(TMessageEx) &&
            ((2 <= Mes->Type && Mes->Type <= 7) ||
             (10 <= Mes->Type && Mes->Type <= 14) ||
             Mes->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST));
    }

    template<typename U>
    requires std::derived_from<U, T>
    TMessageHolder<U> Cast() {
        if (!HasValidExtent() || Mes->Len < sizeof(U) ||
            (U::MessageType != EMessageType::NONE && Mes->Type != uint32_t(U::MessageType)))
            throw std::bad_cast();
        return TMessageHolder<U>(static_cast<U*>(Mes), RawData, PayloadSize, Payload, Capacity, PayloadCapacity);
    }

    template<typename U>
    requires std::derived_from<U, T>
    auto Maybe() {
        struct Maybe {
            TMessageHolder<TMessage> Mes;

            operator bool() const {
                return Mes;
            }

            TMessageHolder<U> Cast() {
                if (*this) {
                    return Mes.Cast<U>();
                }
                throw std::bad_cast();
            }
        };

        return HasValidExtent() && Mes->Len >= sizeof(U) && Mes->Type == static_cast<uint32_t>(U::MessageType)
            ? Maybe { *this }
            : Maybe { };
    }
};

// Validate the complete frame/batch before emitting any bytes.
void ValidateMessageTree(const TMessageHolder<TMessage>& message, const TMessageLimits& limits = {});
void ValidateIdempotentCommandRequest(
    const TMessageHolder<TIdempotentCommandRequest>& message,
    const TMessageLimits& limits = {});
void ValidateIdempotentCommandResponse(
    const TMessageHolder<TIdempotentCommandResponse>& message,
    const TMessageLimits& limits = {});

template<typename T>
requires std::derived_from<T, TMessage>
T* NewMessage(uint32_t type, size_t len) {
    if (len < sizeof(T) || len > UINT32_MAX) throw std::invalid_argument("Invalid message allocation size");
    char* data = new char[len];
    T* mes =  new (data) T;
    mes->Type = type;
    mes->Len = len;
    return mes;
}

template<typename T>
requires std::derived_from<T, TMessage>
TMessageHolder<T> NewHoldedMessage(uint32_t type, size_t len)
{
    T* mes = NewMessage<T>(type, len);
    return TMessageHolder<T>(mes, std::shared_ptr<char[]>(reinterpret_cast<char*>(mes)), 0, {}, len);
}

template<typename T>
TMessageHolder<T> NewHoldedMessage() {
    return NewHoldedMessage<T>(static_cast<uint32_t>(T::MessageType), sizeof(T));
}

template<typename T>
TMessageHolder<T> NewHoldedMessage(size_t size) {
    return NewHoldedMessage<T>(static_cast<uint32_t>(T::MessageType), size);
}

template<typename T>
TMessageHolder<T> NewHoldedMessage(T t) {
    auto m = NewHoldedMessage<T>();
    memcpy((char*)m.Mes + sizeof(TMessage), (char*)&t + sizeof(TMessage), sizeof(T) - sizeof(TMessage));
    return m;
}

template<typename T>
requires std::derived_from<T, TMessageEx>
TMessageHolder<T> NewHoldedMessage(TMessageEx h, T t) {
    auto m = NewHoldedMessage<T>();
    memcpy((char*)m.Mes + sizeof(TMessage), (char*)&h + sizeof(TMessage), sizeof(h) - sizeof(TMessage));
    memcpy((char*)m.Mes + sizeof(TMessageEx), (char*)&t + sizeof(TMessageEx), sizeof(T) - sizeof(TMessageEx));
    return m;
}
