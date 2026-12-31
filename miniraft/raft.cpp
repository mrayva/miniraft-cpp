#include <chrono>
#include <climits>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <iostream>
#include <algorithm>
#include <iterator>
#include <atomic>
#include <system_error>

#ifdef __linux__
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <string.h>
#include <cstring>
#include <assert.h>

#include "raft.h"
#include "messages.h"
#include "timesource.h"
#include "configuration.h"
#include "snapshot_codec.h"

static_assert(TSnapshot::MaxLargeBytes <= TAppendEntriesResponse::MaxEncodedSnapshotBytes,
    "A receiver must be able to advertise the large-image ceiling");
static_assert(TSnapshot::MaxLargeBytes <= TAppendEntriesResponse::MaxBarrierSnapshotBytes,
    "A configuration barrier must be able to certify the large-image ceiling");

namespace {

uint32_t LocalAppendCapabilityBits(const IState& state, bool idempotentLogSupport,
        bool applicationSnapshotInstallSupport, uint64_t maxSnapshotBytes) {
    return TAppendEntriesResponse::EncodeSnapshotMaxBytes(maxSnapshotBytes) |
        TAppendEntriesResponse::SupportsConfigurationBarrier |
        TAppendEntriesResponse::SupportsSnapshotHistory256 |
        TAppendEntriesResponse::SupportsSnapshotHistory1024 |
        (state.SupportsInstallSnapshot() ? TAppendEntriesResponse::SupportsInstallSnapshot : 0u) |
        TAppendEntriesResponse::SupportsSnapshotHistory32 |
        TAppendEntriesResponse::SupportsSnapshotLineage |
        TAppendEntriesResponse::SupportsJointConsensus |
        TAppendEntriesResponse::SupportsJointElectionFence |
        (idempotentLogSupport ? TAppendEntriesResponse::SupportsIdempotentLogEntries : 0u) |
        (idempotentLogSupport ? TAppendEntriesResponse::SupportsIdempotencyControlEntries : 0u) |
        TAppendEntriesResponse::SupportsMembershipTargets |
        (applicationSnapshotInstallSupport
            ? TAppendEntriesResponse::SupportsApplicationSnapshotInstall : 0u);
}

bool JointConsensusActive(const TConfigurationScan* configuration) {
    return configuration &&
        (configuration->Committed.IsJoint() || configuration->Latest.IsJoint() ||
            configuration->HasUncommittedConfiguration());
}

uint64_t AppendLeaderCommitIndex(uint64_t leaderCommit) {
    return leaderCommit & ~TAppendEntriesRequest::JointElectionFenceLeader;
}

bool SnapshotNeedsJointElectionFence(std::string_view prefix) {
    if (prefix.size() < 8) return false;
    const auto magic = prefix.substr(0, 8);
    return magic == "MRFTS002" || magic == "MRFTS004" || magic == "MRFTS005" ||
        magic == "MRFTS006" || magic == "MRFTS007" || magic == "MRFTS008" ||
        magic == "MRFTS009" || magic == "MRFTS010" || magic == "MRFTS011" ||
        magic == "MRFTS013" || magic == "MRFTS016" || magic == "MRFTS018" ||
        magic == "MRFTS020" || magic == "MRFTS022";
}

uint64_t AllocateForwardingSession() {
    static std::atomic<uint64_t> next{1};
    auto current = next.load(std::memory_order_relaxed);
    while (current && current != UINT64_MAX) {
        if (next.compare_exchange_weak(current, current + 1,
                std::memory_order_relaxed, std::memory_order_relaxed))
            return current;
    }
    throw std::overflow_error("Forwarding session IDs exhausted");
}

#ifdef __linux__
struct TSnapshotStagingNamespaceLease {
    explicit TSnapshotStagingNamespaceLease(int fd) : Fd(fd) { }
    ~TSnapshotStagingNamespaceLease() { if (Fd >= 0) close(Fd); }
    TSnapshotStagingNamespaceLease(const TSnapshotStagingNamespaceLease&) = delete;
    TSnapshotStagingNamespaceLease& operator=(const TSnapshotStagingNamespaceLease&) = delete;
    int Fd;
};

std::shared_ptr<void> AcquireSnapshotStagingNamespace(
        const std::string& directory, std::string_view nameSpace, uint32_t nodeId) {
    const int directoryFd = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directoryFd < 0)
        throw std::system_error(errno, std::generic_category(), "open snapshot staging directory");

    const auto lockName = "miniraft-incoming-v2-" + std::string(nameSpace) + "-" +
        std::to_string(nodeId) + ".lock";
    const int lockFd = openat(directoryFd, lockName.c_str(),
        O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    const int openError = errno;
    close(directoryFd);
    if (lockFd < 0)
        throw std::system_error(openError, std::generic_category(), "open snapshot staging namespace lock");

    struct stat info{};
    if (fstat(lockFd, &info) != 0) {
        const int error = errno;
        close(lockFd);
        throw std::system_error(error, std::generic_category(), "stat snapshot staging namespace lock");
    }
    if (!S_ISREG(info.st_mode) || info.st_uid != geteuid() || info.st_nlink != 1 ||
        (info.st_mode & 0077)) {
        close(lockFd);
        throw std::runtime_error("Invalid snapshot staging namespace lock file");
    }
    if (flock(lockFd, LOCK_EX | LOCK_NB) != 0) {
        const int error = errno;
        close(lockFd);
        if (error == EWOULDBLOCK || error == EAGAIN)
            throw std::invalid_argument("Snapshot staging namespace is already in use for this node");
        throw std::system_error(error, std::generic_category(), "lock snapshot staging namespace");
    }
    try {
        return std::make_shared<TSnapshotStagingNamespaceLease>(lockFd);
    } catch (...) {
        close(lockFd);
        throw;
    }
}
#endif

// Called from a catch block around an application write of the entry at
// index. A write that left LastAppliedIndex unchanged is reported for a retry;
// one that moved it may be half applied, which is not recoverable.
[[noreturn]] void ReportApplicationWriteFailure(const IRsm& rsm, uint64_t index) {
    if (rsm.LastAppliedIndex != index - 1) std::terminate();
    try {
        throw;
    } catch (const std::exception& error) {
        throw TApplicationWriteError(index, error.what());
    } catch (...) {
        throw TApplicationWriteError(index, "unknown exception");
    }
}

// A read the application refused: ApplicationReadFailed, with the text of a
// TMessageError (the application's own message) as Data.
TMessageHolder<TCommandResponse> ReadFailedReply(uint64_t index, const std::exception& error) {
    std::string_view text;
    if (dynamic_cast<const TMessageError*>(&error)) text = error.what();
    text = text.substr(0, 4096);
    auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + text.size());
    reply->Index = index;
    reply->ErrorCode = TCommandResponse::ApplicationReadFailed;
    if (!text.empty()) memcpy(reply->Data, text.data(), text.size());
    return reply;
}

// The transport refuses a reply that fails ValidateMessageTree, for example one
// larger than a frame, and the refusal would leave its client unanswered. Send
// a small failure with the same index and cookie instead.
TMessageHolder<TCommandResponse> SendableCommandReply(TMessageHolder<TCommandResponse> reply) {
    try {
        ValidateMessageTree(reply);
        return reply;
    } catch (const TMessageError&) {
    }
    return NewHoldedMessage(TCommandResponse{
        .Index = reply->Index, .Cookie = reply->Cookie, .ErrorCode = TCommandResponse::Failed});
}

TMessageHolder<TIdempotentCommandResponse> MakeIdempotentResponse(
        const TIdempotentOperationIdentity& identity, uint32_t cookie, uint64_t index,
        uint32_t errorCode, std::string_view data = {}) {
    const auto maxDataBytes = std::min<uint64_t>(TMessageLimits{}.MaxFrameBytes,
        UINT32_MAX) - sizeof(TIdempotentCommandResponse);
    if (data.size() > maxDataBytes)
        throw TMessageError("Idempotent response exceeds the frame limit");
    auto response = NewHoldedMessage<TIdempotentCommandResponse>(
        sizeof(TIdempotentCommandResponse) + data.size());
    response->Index = index;
    response->Epoch = identity.Epoch;
    response->SessionIdHigh = identity.SessionIdHigh;
    response->SessionIdLow = identity.SessionIdLow;
    response->Sequence = identity.Sequence;
    response->Cookie = cookie;
    response->ErrorCode = errorCode;
    if (!data.empty()) memcpy(response->Data, data.data(), data.size());
    return response;
}

class TForwardedCommandReplyNode final : public INode {
public:
    TForwardedCommandReplyNode(std::shared_ptr<INode> peer, uint64_t forwardCookie,
            uint64_t sessionId = 0)
        : Peer(std::move(peer)), ForwardCookie(forwardCookie), SessionId(sessionId) { }

    void Send(TMessageHolder<TMessage> message) override {
        Peer->Send(Wrap(std::move(message)));
    }

    bool TrySend(TMessageHolder<TMessage> message) override {
        return Peer->TrySend(Wrap(std::move(message)));
    }

    void Drain() override { Peer->Drain(); }

private:
    TMessageHolder<TMessage> Wrap(TMessageHolder<TMessage> message) const {
        if (message && message->Type == uint32_t(EMessageType::IDEMPOTENT_COMMAND_RESPONSE)) {
            if (!SessionId)
                throw TMessageError("Idempotent forwarded replies require a sessionized route");
            ValidateIdempotentCommandResponse(message.Cast<TIdempotentCommandResponse>());
            auto response = message.Cast<TIdempotentCommandResponse>();
            const auto dataBytes = response->Len - sizeof(TIdempotentCommandResponse);
            constexpr size_t ResponseOverhead =
                sizeof(TSessionForwardedCommandResponse) - sizeof(TIdempotentCommandResponse);
            const bool responseTooLarge = response->Len >
                TMessageLimits{}.MaxFrameBytes - ResponseOverhead;
            auto forwarded = NewHoldedMessage<TSessionForwardedCommandResponse>(
                responseTooLarge ? sizeof(TSessionForwardedCommandResponse) :
                    sizeof(TSessionForwardedCommandResponse) + dataBytes);
            forwarded->SessionId = SessionId;
            forwarded->ForwardCookie = ForwardCookie;
            forwarded->Index = response->Index;
            forwarded->ClientCookie = response->Cookie;
            forwarded->ErrorCode = responseTooLarge ? TCommandResponse::Failed : response->ErrorCode;
            if (!responseTooLarge && dataBytes) memcpy(forwarded->Data, response->Data, dataBytes);
            ValidateMessageTree(forwarded);
            return forwarded;
        }
        if (!message || message->Type != uint32_t(EMessageType::COMMAND_RESPONSE))
            throw TMessageError("Forwarded command produced a non-response message");
        ValidateMessageTree(message);
        auto response = message.Cast<TCommandResponse>();
        const auto dataBytes = response->Len - sizeof(TCommandResponse);
        constexpr size_t V1ResponseOverhead =
            sizeof(TForwardedCommandResponse) - sizeof(TCommandResponse);
        constexpr size_t SessionResponseOverhead =
            sizeof(TSessionForwardedCommandResponse) - sizeof(TCommandResponse);
        const auto responseOverhead = SessionId ? SessionResponseOverhead : V1ResponseOverhead;
        const bool responseTooLarge = response->Len >
            TMessageLimits{}.MaxFrameBytes - responseOverhead;
        if (SessionId) {
            auto forwarded = NewHoldedMessage<TSessionForwardedCommandResponse>(
                responseTooLarge ? sizeof(TSessionForwardedCommandResponse) :
                    sizeof(TSessionForwardedCommandResponse) + dataBytes);
            forwarded->SessionId = SessionId;
            forwarded->ForwardCookie = ForwardCookie;
            forwarded->Index = response->Index;
            forwarded->ClientCookie = response->Cookie;
            forwarded->ErrorCode = responseTooLarge ? TCommandResponse::Failed : response->ErrorCode;
            if (!responseTooLarge && dataBytes) memcpy(forwarded->Data, response->Data, dataBytes);
            ValidateMessageTree(forwarded);
            return forwarded;
        }
        auto forwarded = NewHoldedMessage<TForwardedCommandResponse>(
            responseTooLarge ? sizeof(TForwardedCommandResponse) :
                sizeof(TForwardedCommandResponse) + dataBytes);
        forwarded->ForwardCookie = ForwardCookie;
        forwarded->Index = response->Index;
        forwarded->ClientCookie = response->Cookie;
        forwarded->ErrorCode = responseTooLarge ? TCommandResponse::Failed : response->ErrorCode;
        if (!responseTooLarge && dataBytes) memcpy(forwarded->Data, response->Data, dataBytes);
        ValidateMessageTree(forwarded);
        return forwarded;
    }

    std::shared_ptr<INode> Peer;
    uint64_t ForwardCookie;
    uint64_t SessionId;
};

static uint32_t rand_(uint32_t* seed) {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 17;
    *seed ^= *seed << 5;
    return *seed;
}

struct TSnapshotMetadataProbe {
    bool Complete = false;
    bool Supported = false;
    size_t Need = 8;
    bool FreshLearnerBootstrap = false;
    // True once the available base voter list authenticates the sender, even
    // when a bounded configuration-history suffix still spans later chunks.
    bool TermValidated = false;
};

bool IsSupportedSnapshotMagicPrefix(std::string_view prefix) {
    constexpr std::string_view legacy = "MRFTS001";
    constexpr std::string_view joint = "MRFTS002";
    constexpr std::string_view stable = "MRFTS003";
    constexpr std::string_view stableLineage = "MRFTS004";
    constexpr std::string_view jointLineage = "MRFTS005";
    constexpr std::string_view stableHistory = "MRFTS006";
    constexpr std::string_view jointHistory = "MRFTS007";
    constexpr std::string_view stableExtendedHistory = "MRFTS008";
    constexpr std::string_view jointExtendedHistory = "MRFTS009";
    constexpr std::string_view stableLargeHistory = "MRFTS010";
    constexpr std::string_view jointLargeHistory = "MRFTS011";
    constexpr std::string_view streamed = "MRFTS012";
    constexpr std::string_view streamedJoint = "MRFTS013";
    constexpr std::string_view streamedStable = "MRFTS014";
    constexpr std::string_view streamedStableLineage = "MRFTS015";
    constexpr std::string_view streamedJointLineage = "MRFTS016";
    constexpr std::string_view streamedStableHistory = "MRFTS017";
    constexpr std::string_view streamedJointHistory = "MRFTS018";
    constexpr std::string_view streamedStableExtendedHistory = "MRFTS019";
    constexpr std::string_view streamedJointExtendedHistory = "MRFTS020";
    constexpr std::string_view streamedStableLargeHistory = "MRFTS021";
    constexpr std::string_view streamedJointLargeHistory = "MRFTS022";
    const auto bytes = prefix.substr(0, std::min(prefix.size(), legacy.size()));
    return legacy.substr(0, bytes.size()) == bytes || joint.substr(0, bytes.size()) == bytes ||
        stable.substr(0, bytes.size()) == bytes || stableLineage.substr(0, bytes.size()) == bytes ||
        jointLineage.substr(0, bytes.size()) == bytes ||
        stableHistory.substr(0, bytes.size()) == bytes || jointHistory.substr(0, bytes.size()) == bytes ||
        stableExtendedHistory.substr(0, bytes.size()) == bytes ||
        jointExtendedHistory.substr(0, bytes.size()) == bytes ||
        stableLargeHistory.substr(0, bytes.size()) == bytes || jointLargeHistory.substr(0, bytes.size()) == bytes ||
        streamed.substr(0, bytes.size()) == bytes || streamedJoint.substr(0, bytes.size()) == bytes ||
        streamedStable.substr(0, bytes.size()) == bytes || streamedStableLineage.substr(0, bytes.size()) == bytes ||
        streamedJointLineage.substr(0, bytes.size()) == bytes ||
        streamedStableHistory.substr(0, bytes.size()) == bytes ||
        streamedJointHistory.substr(0, bytes.size()) == bytes ||
        streamedStableExtendedHistory.substr(0, bytes.size()) == bytes ||
        streamedJointExtendedHistory.substr(0, bytes.size()) == bytes ||
        streamedStableLargeHistory.substr(0, bytes.size()) == bytes ||
        streamedJointLargeHistory.substr(0, bytes.size()) == bytes;
}

bool ReadSnapshotInteger(std::string_view bytes, size_t offset, unsigned width, uint64_t& value) {
    if (offset > bytes.size() || width > bytes.size() - offset) return false;
    value = 0;
    for (unsigned i = 0; i < width; ++i)
        value |= uint64_t(uint8_t(bytes[offset + i])) << (8 * i);
    return true;
}

bool SnapshotHistorySharesKnownTail(const std::vector<TSnapshotConfigurationTransition>& incoming,
        const std::vector<TSnapshotConfigurationTransition>& known) {
    if (incoming.empty() || known.empty()) return true;
    const auto count = std::min(incoming.size(), known.size());
    for (size_t i = 0; i < count; ++i) {
        if (incoming[incoming.size() - count + i] != known[known.size() - count + i]) return false;
    }
    return true;
}

bool SnapshotHistoryCompletesKnownJoint(const std::vector<TSnapshotConfigurationTransition>& incoming,
        const std::vector<TSnapshotConfigurationTransition>& known) {
    if (incoming.empty() || known.empty()) return true;
    const auto& joint = known.back();
    const auto& stable = incoming.back();
    if (joint.StableIndex || joint.StableTerm ||
        stable.StableIndex <= joint.JointIndex || stable.StableTerm < joint.JointTerm ||
        stable.OldVoters != joint.OldVoters || stable.NewVoters != joint.NewVoters ||
        stable.PreviousConfigurationIndex != joint.PreviousConfigurationIndex ||
        stable.PreviousConfigurationTerm != joint.PreviousConfigurationTerm ||
        stable.JointIndex != joint.JointIndex || stable.JointTerm != joint.JointTerm)
        return false;
    // Compare the completed prefix as a suffix: the receiver may know more
    // history than the incoming image, while the image may retain an older
    // prefix beyond the receiver's bounded window.
    const size_t incomingCompleted = incoming.size() - 1;
    const size_t knownCompleted = known.size() - 1;
    const size_t count = std::min(incomingCompleted, knownCompleted);
    for (size_t i = 0; i < count; ++i) {
        if (incoming[incomingCompleted - count + i] != known[knownCompleted - count + i])
            return false;
    }
    return true;
}

bool SnapshotMatchesCommittedConfiguration(const TSnapshot& snapshot,
        const TConfigurationHistory& committed) {
    if (committed.IsJoint()) {
        return snapshot.IsJoint() && !snapshot.StableConfiguration &&
            snapshot.Voters == committed.OldVoters() && snapshot.JointVoters == committed.NewVoters() &&
            snapshot.ConfigurationIndex == committed.ConfigurationIndex() &&
            snapshot.ConfigurationTerm == committed.ConfigurationTerm() &&
            SnapshotHistorySharesKnownTail(snapshot.ConfigurationTransitions,
                committed.ConfigurationTransitions()) &&
            (!snapshot.HasConfigurationLineage() ||
                (snapshot.PreviousVoters == committed.PreviousVoters() &&
                 snapshot.PreviousConfigurationIndex == committed.PreviousConfigurationIndex() &&
                 snapshot.PreviousConfigurationTerm == committed.PreviousConfigurationTerm() &&
                 snapshot.PreviousJointIndex == committed.PreviousJointIndex() &&
                 snapshot.PreviousJointTerm == committed.PreviousJointTerm()));
    }
    if (snapshot.IsJoint() || snapshot.Voters != committed.OldVoters()) return false;
    if (snapshot.StableConfiguration)
        return snapshot.ConfigurationIndex == committed.ConfigurationIndex() &&
            snapshot.ConfigurationTerm == committed.ConfigurationTerm() &&
            SnapshotHistorySharesKnownTail(snapshot.ConfigurationTransitions,
                committed.ConfigurationTransitions()) &&
            (!snapshot.HasStablePredecessor() ||
                (snapshot.PreviousVoters == committed.PreviousVoters() &&
                 snapshot.PreviousConfigurationIndex == committed.PreviousConfigurationIndex() &&
                 snapshot.PreviousConfigurationTerm == committed.PreviousConfigurationTerm() &&
                 snapshot.PreviousJointIndex == committed.PreviousJointIndex() &&
                 snapshot.PreviousJointTerm == committed.PreviousJointTerm()));
    return snapshot.Index >= committed.ConfigurationIndex();
}

std::vector<uint32_t> ConfigurationVoterUnion(const TConfigurationHistory& configuration) {
    auto voters = configuration.OldVoters();
    voters.insert(voters.end(), configuration.NewVoters().begin(), configuration.NewVoters().end());
    std::sort(voters.begin(), voters.end());
    voters.erase(std::unique(voters.begin(), voters.end()), voters.end());
    return voters;
}

bool ConfigurationHistoryContainsVoter(const TConfigurationHistory& configuration, uint32_t id) {
    auto contains = [id](const std::vector<uint32_t>& voters) {
        return std::binary_search(voters.begin(), voters.end(), id);
    };
    if (contains(configuration.OldVoters()) || contains(configuration.NewVoters()) ||
        contains(configuration.PreviousVoters())) return true;
    for (const auto& transition : configuration.ConfigurationTransitions())
        if (contains(transition.OldVoters) || contains(transition.NewVoters)) return true;
    return false;
}

bool MayForwardPriorTermJointRecord(const TConfigurationRecord& record, uint64_t requestTerm,
        uint32_t leaderId, const TConfigurationScan* configuration) {
    if (record.Phase != EConfigurationPhase::Joint || record.Term >= requestTerm ||
        !std::binary_search(record.NewVoters.begin(), record.NewVoters.end(), leaderId) ||
        !configuration || configuration->Committed.IsJoint())
        return false;
    // The receiver's uncommitted suffix may be replaced by the elected
    // leader. Only the committed stable configuration anchors this exception.
    const auto& committed = configuration->Committed;
    return record.OldVoters == committed.OldVoters() &&
        record.PreviousIndex == committed.ConfigurationIndex() &&
        record.PreviousTerm == committed.ConfigurationTerm();
}

const TConfigurationHistory& SnapshotLeaderConfiguration(
        const TConfigurationHistory& committed, const TConfigurationHistory& pending) {
    // An uncommitted joint transition already uses both sets for elections and
    // commitment. During an uncommitted stable successor, the committed joint
    // configuration remains authoritative until that successor commits.
    if (committed.IsJoint()) return committed;
    if (pending.IsJoint()) return pending;
    return committed;
}

bool HasPendingStableSuccessor(const TConfigurationScan& configuration) {
    return configuration.HasUncommittedConfiguration() && configuration.Committed.IsJoint() &&
        !configuration.Latest.IsJoint() &&
        configuration.Latest.ConfigurationIndex() > configuration.Committed.ConfigurationIndex();
}

bool SnapshotMatchesPendingConfiguration(const TSnapshot& snapshot,
        const TConfigurationHistory& committed, const TConfigurationHistory& pending,
        uint32_t leaderId, bool followedLeader) {
    if (!snapshot.HasConfigurationMetadata() || snapshot.Index < pending.ConfigurationIndex() ||
        snapshot.ConfigurationIndex != pending.ConfigurationIndex() ||
        snapshot.ConfigurationTerm != pending.ConfigurationTerm() ||
        !SnapshotHistorySharesKnownTail(snapshot.ConfigurationTransitions,
            pending.ConfigurationTransitions()))
        return false;
    if (pending.IsJoint()) {
        if (!snapshot.IsJoint() || snapshot.StableConfiguration ||
            snapshot.Voters != pending.OldVoters() || snapshot.JointVoters != pending.NewVoters())
            return false;
    } else if (snapshot.IsJoint() || !snapshot.StableConfiguration ||
        snapshot.Voters != pending.OldVoters()) {
        return false;
    }
    if (snapshot.HasConfigurationLineage() &&
        (snapshot.PreviousVoters != pending.PreviousVoters() ||
         snapshot.PreviousConfigurationIndex != pending.PreviousConfigurationIndex() ||
         snapshot.PreviousConfigurationTerm != pending.PreviousConfigurationTerm() ||
         snapshot.PreviousJointIndex != pending.PreviousJointIndex() ||
         snapshot.PreviousJointTerm != pending.PreviousJointTerm()))
        return false;
    // The term's leader is trusted outside the voters this node knows.
    if (followedLeader) return true;
    const auto activeVoters = ConfigurationVoterUnion(SnapshotLeaderConfiguration(committed, pending));
    return std::binary_search(activeVoters.begin(), activeVoters.end(), leaderId);
}

bool SnapshotMetadataContinuesKnown(const TSnapshot* known, bool joint, bool stable,
        const std::vector<uint32_t>& oldVoters,
        const std::vector<uint32_t>& newVoters, uint64_t configurationIndex,
        uint64_t configurationTerm) {
    if (!known || !known->HasConfigurationMetadata()) return true;
    // The caller (ProbeSnapshotMetadata, for an image that names the committed
    // configuration's voters) passes a local snapshot only if it covers the
    // committed configuration's entry, so the snapshot holds that
    // configuration and the image must hold the same one. A joint image after
    // a stable snapshot, or a stable one after a joint snapshot, is a
    // different configuration: such branches here accepted it, but no test,
    // simulation or harness run reached them (tools/coverage.sh).
    if (known->StableConfiguration) {
        if (joint) return false;
        if (stable) return oldVoters == known->Voters &&
            configurationIndex == known->ConfigurationIndex && configurationTerm == known->ConfigurationTerm;
        return oldVoters == known->Voters;
    }
    return joint && oldVoters == known->Voters && newVoters == known->JointVoters &&
        configurationIndex == known->ConfigurationIndex && configurationTerm == known->ConfigurationTerm;
}

bool SnapshotMetadataCompletesKnownJoint(const TSnapshot* known,
        const TConfigurationHistory* committed, bool stable, bool stableLineage,
        const std::vector<uint32_t>& oldVoters, const std::vector<uint32_t>& newVoters,
        const std::vector<uint32_t>& previousVoters, uint64_t previousConfigurationIndex,
        uint64_t previousConfigurationTerm, uint64_t previousJointIndex,
        uint64_t previousJointTerm,
        uint64_t configurationIndex, uint64_t configurationTerm, uint32_t leaderId,
        bool senderLeadsTerm = false) {
    if (!committed || !committed->IsJoint() || !stable ||
        !newVoters.empty() || oldVoters != committed->NewVoters() ||
        configurationIndex <= committed->ThroughIndex() ||
        configurationTerm < committed->ThroughTerm())
        return false;
    // A local snapshot from before the joint entry cannot describe it; the
    // committed log history is then the proof, as without a snapshot.
    if (known && known->Index < committed->ConfigurationIndex()) known = nullptr;
    if (known && (!known->IsJoint() || known->StableConfiguration ||
        known->Voters != committed->OldVoters() ||
        known->JointVoters != committed->NewVoters() ||
        known->ConfigurationIndex != committed->ConfigurationIndex() ||
        known->ConfigurationTerm != committed->ConfigurationTerm() ||
        configurationIndex <= known->Index || configurationTerm < known->Term))
        return false;
    // Without a local joint snapshot, the committed log history is the proof
    // of the joint boundary. Require the stable image to carry that exact
    // predecessor identity so it cannot skip an unknown transition.
    if (!known && !stableLineage) return false;
    if (stableLineage && (previousVoters != committed->OldVoters() ||
        previousConfigurationIndex != committed->PreviousConfigurationIndex() ||
        previousConfigurationTerm != committed->PreviousConfigurationTerm() ||
        previousJointIndex != committed->ConfigurationIndex() ||
        previousJointTerm != committed->ConfigurationTerm() ||
        (known && known->HasConfigurationLineage() &&
            (previousVoters != known->PreviousVoters ||
             previousConfigurationIndex != known->PreviousConfigurationIndex ||
             previousConfigurationTerm != known->PreviousConfigurationTerm ||
             previousJointIndex != known->PreviousJointIndex ||
             previousJointTerm != known->PreviousJointTerm))))
        return false;
    // The image claims the stable successor has committed, so any other
    // sender must still be a voter after the transition. The leader of the request's term is trusted for its committed history
    // (see SnapshotHistoryExtendsKnownStable): it may have joined after the
    // image or left in this transition and rejoined later (randomized
    // simulation, seeds 23007, 32421, 35455, 41793).
    if (senderLeadsTerm) return true;
    return std::binary_search(committed->NewVoters().begin(), committed->NewVoters().end(), leaderId);
}

bool HasPersistedRecoveryState(const IState& state) {
    return state.LastLogIndex || state.SnapshotIndex || state.CommitIndex || state.VotedFor || state.GetSnapshot();
}

// An empty store whose persisted binding names the configured bootstrap
// voters can anchor a snapshot's membership history at those voters. This
// holds for a bootstrap learner as for a voter: TRaft binds the same set on
// either's first start, and the history must still continue from it.
// Without it a learner that received nothing before the voters changed and
// the cluster compacted could never catch up (randomized simulation, seed
// 475).
bool HasTrustedEmptyVoterBaseline(uint32_t receiverId, const IState& state,
        const std::vector<uint32_t>& localVoters, const TConfigurationHistory* committed) {
    (void)receiverId;
    return state.SupportsVoterBinding() && state.SupportsCommitIndexPersistence() &&
        state.GetBoundVoters() == localVoters &&
        !state.LastLogIndex && !state.LastLogTerm && !state.CommitIndex && !state.VotedFor &&
        !state.SnapshotIndex && !state.SnapshotTerm && !state.GetSnapshot() &&
        committed && !committed->IsJoint() && committed->OldVoters() == localVoters &&
        !committed->ConfigurationIndex() && !committed->ConfigurationTerm() && !committed->ThroughIndex();
}

bool MayRecoverMembershipFromSnapshot(uint32_t receiverId, const IState& state,
        const std::vector<uint32_t>& localVoters, const TConfigurationHistory* committed) {
    return HasPersistedRecoveryState(state) ||
        HasTrustedEmptyVoterBaseline(receiverId, state, localVoters, committed);
}

// A pending configuration as of its own entry. Its history scan runs to the
// end of the local log, but entries after a pending entry that an image proves
// committed may be a divergent suffix the image replaces (randomized
// simulation, seed 3817).
std::optional<TConfigurationHistory> AtConfigurationEntry(const TConfigurationHistory& pending) {
    TSnapshot boundary{pending.ConfigurationIndex(), pending.ConfigurationTerm(), pending.OldVoters(), {}};
    boundary.ConfigurationIndex = pending.ConfigurationIndex();
    boundary.ConfigurationTerm = pending.ConfigurationTerm();
    boundary.PreviousVoters = pending.PreviousVoters();
    boundary.PreviousConfigurationIndex = pending.PreviousConfigurationIndex();
    boundary.PreviousConfigurationTerm = pending.PreviousConfigurationTerm();
    boundary.PreviousJointIndex = pending.PreviousJointIndex();
    boundary.PreviousJointTerm = pending.PreviousJointTerm();
    boundary.ConfigurationTransitions = pending.ConfigurationTransitions();
    try {
        if (pending.IsJoint()) {
            boundary.JointVoters = pending.NewVoters();
            return TConfigurationHistory::FromJointSnapshot(boundary);
        }
        boundary.StableConfiguration = true;
        return TConfigurationHistory::FromStableSnapshot(boundary);
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

// A committed joint configuration whose finalization an image's history
// reports, advanced through that stable entry. Later transitions in the
// history can then be checked as continuing from it (randomized simulation,
// seed 6517).
std::optional<TConfigurationHistory> CompleteJointFromHistory(const TConfigurationHistory& committed,
        const std::vector<TSnapshotConfigurationTransition>& transitions) {
    if (!committed.IsJoint()) return std::nullopt;
    for (size_t i = 0; i < transitions.size(); ++i) {
        const auto& transition = transitions[i];
        if (transition.JointIndex != committed.ConfigurationIndex() ||
            transition.JointTerm != committed.ConfigurationTerm() ||
            transition.OldVoters != committed.OldVoters() || transition.NewVoters != committed.NewVoters() ||
            !transition.StableIndex || transition.StableIndex <= committed.ThroughIndex())
            continue;
        TSnapshot stable{transition.StableIndex, transition.StableTerm, transition.NewVoters, {}};
        stable.StableConfiguration = true;
        stable.ConfigurationIndex = transition.StableIndex;
        stable.ConfigurationTerm = transition.StableTerm;
        stable.PreviousVoters = transition.OldVoters;
        stable.PreviousConfigurationIndex = committed.PreviousConfigurationIndex();
        stable.PreviousConfigurationTerm = committed.PreviousConfigurationTerm();
        stable.PreviousJointIndex = transition.JointIndex;
        stable.PreviousJointTerm = transition.JointTerm;
        stable.ConfigurationTransitions.assign(transitions.begin(), transitions.begin() + i + 1);
        try {
            return TConfigurationHistory::FromStableSnapshot(stable);
        } catch (const std::exception&) {
            return std::nullopt;
        }
    }
    return std::nullopt;
}


bool SnapshotMetadataExtendsKnownStable(const TConfigurationHistory* committed,
        bool stableLineage, bool staleState, const std::vector<uint32_t>& incomingVoters,
        const std::vector<uint32_t>& previousVoters, uint64_t previousConfigurationIndex,
        uint64_t previousConfigurationTerm, uint64_t previousJointIndex,
        uint64_t previousJointTerm, uint64_t configurationIndex, uint64_t configurationTerm,
        uint32_t leaderId, bool senderLeadsTerm = false) {
    if (!stableLineage || !staleState || !committed || committed->IsJoint() ||
        incomingVoters == committed->OldVoters() || previousVoters != committed->OldVoters() ||
        previousConfigurationIndex != committed->ConfigurationIndex() ||
        previousConfigurationTerm != committed->ConfigurationTerm() ||
        previousJointIndex <= committed->ThroughIndex() ||
        previousJointTerm < committed->ThroughTerm() ||
        configurationIndex <= previousJointIndex || configurationTerm < previousJointTerm)
        return false;
    // The leader of the request's term needs to be only one of the image's
    // voters: it may have joined in the transition it reports (see
    // FollowsLeader; randomized simulation, seed 2967).
    if (senderLeadsTerm) return true;  // See SnapshotHistoryExtendsKnownStable.
    return std::binary_search(previousVoters.begin(), previousVoters.end(), leaderId) &&
        std::binary_search(incomingVoters.begin(), incomingVoters.end(), leaderId);
}

// The transitions an image reports before the one that leaves this node's
// committed configuration are history this node has committed too: a leader's
// log holds every committed entry (Leader Completeness), so wherever both
// histories retain a transition it must be the same one. Compare them as tails,
// since either side may have dropped an older prefix from its bounded window.
// A store that recovers its membership from the image (stale-store recovery)
// keeps its own prefix on install (ExtendTrustedTransitionHistory), but an image
// that contradicts it comes from a log that differs from this node's committed
// one and is refused.
bool SnapshotHistoryPrefixMatchesCommitted(const std::vector<TSnapshotConfigurationTransition>& transitions,
        size_t anchor, const TConfigurationHistory& committed) {
    const std::vector<TSnapshotConfigurationTransition> prefix(transitions.begin(), transitions.begin() + anchor);
    return SnapshotHistorySharesKnownTail(prefix, committed.ConfigurationTransitions());
}

bool SnapshotHistoryExtendsKnownStable(const TConfigurationHistory* committed,
        bool staleState, const std::vector<TSnapshotConfigurationTransition>& transitions,
        const std::vector<uint32_t>& incomingVoters, uint64_t configurationIndex,
        uint64_t configurationTerm, uint32_t leaderId, size_t* anchorIndex = nullptr,
        bool senderLeadsTerm = false) {
    if (!staleState || !committed || committed->IsJoint() || transitions.empty() ||
        transitions.size() > TSnapshot::MaxConfigurationTransitions)
        return false;
    size_t anchor = transitions.size();
    for (size_t i = 0; i < transitions.size(); ++i) {
        const auto& transition = transitions[i];
        if (transition.OldVoters == committed->OldVoters() &&
            transition.PreviousConfigurationIndex == committed->ConfigurationIndex() &&
            transition.PreviousConfigurationTerm == committed->ConfigurationTerm() &&
            transition.JointIndex > committed->ThroughIndex() &&
            transition.JointTerm >= committed->ThroughTerm()) {
            anchor = i;
            break;
        }
    }
    if (anchor == transitions.size())
        return false;
    if (!SnapshotHistoryPrefixMatchesCommitted(transitions, anchor, *committed))
        return false;
    // Any other sender must have been a voter through every reported
    // transition. The leader of the request's term is trusted for its
    // committed history (Raft dissertation, section 4.1): it may have joined
    // during it, after it, or left and rejoined (randomized simulation, seeds
    // 2967, 5188, 21036), so only the anchor above is required.
    const bool absentLeader = senderLeadsTerm;
    for (size_t i = anchor; !absentLeader && i < transitions.size(); ++i) {
        const auto& transition = transitions[i];
        if ((!senderLeadsTerm &&
             !std::binary_search(transition.OldVoters.begin(), transition.OldVoters.end(), leaderId)) ||
            !std::binary_search(transition.NewVoters.begin(), transition.NewVoters.end(), leaderId))
            return false;
    }
    const auto& last = transitions.back();
    if (last.StableIndex != configurationIndex || last.StableTerm != configurationTerm ||
        last.NewVoters != incomingVoters ||
        (!absentLeader && !std::binary_search(incomingVoters.begin(), incomingVoters.end(), leaderId)))
        return false;
    if (anchorIndex) *anchorIndex = anchor;
    return true;
}

bool SnapshotHistoryExtendsKnownStableToJoint(const TConfigurationHistory* committed,
        bool staleState, const std::vector<TSnapshotConfigurationTransition>& transitions,
        const std::vector<uint32_t>& incomingOld, const std::vector<uint32_t>& incomingNew,
        uint64_t configurationIndex, uint64_t configurationTerm, uint32_t leaderId,
        size_t* anchorIndex = nullptr, bool senderLeadsTerm = false) {
    if (!staleState || !committed || committed->IsJoint() || transitions.empty() ||
        transitions.size() > TSnapshot::MaxConfigurationTransitions)
        return false;
    size_t anchor = transitions.size();
    for (size_t i = 0; i < transitions.size(); ++i) {
        const auto& transition = transitions[i];
        if (transition.OldVoters == committed->OldVoters() &&
            transition.PreviousConfigurationIndex == committed->ConfigurationIndex() &&
            transition.PreviousConfigurationTerm == committed->ConfigurationTerm() &&
            transition.JointIndex > committed->ThroughIndex() &&
            transition.JointTerm >= committed->ThroughTerm()) {
            anchor = i;
            break;
        }
    }
    if (anchor == transitions.size()) return false;
    if (!SnapshotHistoryPrefixMatchesCommitted(transitions, anchor, *committed)) return false;
    const bool absentLeader = senderLeadsTerm;  // See SnapshotHistoryExtendsKnownStable.
    for (size_t i = anchor; !absentLeader && i + 1 < transitions.size(); ++i) {
        const auto& transition = transitions[i];
        if ((!senderLeadsTerm &&
             !std::binary_search(transition.OldVoters.begin(), transition.OldVoters.end(), leaderId)) ||
            !std::binary_search(transition.NewVoters.begin(), transition.NewVoters.end(), leaderId))
            return false;
    }
    const auto& activeJoint = transitions.back();
    const bool extends = !activeJoint.StableIndex && !activeJoint.StableTerm &&
        activeJoint.JointIndex == configurationIndex && activeJoint.JointTerm == configurationTerm &&
        activeJoint.OldVoters == incomingOld && activeJoint.NewVoters == incomingNew &&
        (absentLeader || std::binary_search(incomingOld.begin(), incomingOld.end(), leaderId) ||
         std::binary_search(incomingNew.begin(), incomingNew.end(), leaderId));
    if (extends && anchorIndex) *anchorIndex = anchor;
    return extends;
}

std::vector<TSnapshotConfigurationTransition> ExtendTrustedTransitionHistory(
        const std::vector<TSnapshotConfigurationTransition>& trusted,
        const std::vector<TSnapshotConfigurationTransition>& incoming, size_t anchor) {
    if (anchor >= incoming.size()) throw std::logic_error("Missing anchored snapshot transition");
    auto transitions = trusted;
    const auto& first = incoming[anchor];
    if (!transitions.empty()) {
        const auto& previous = transitions.back();
        if (!previous.StableIndex || previous.StableIndex != first.PreviousConfigurationIndex ||
            previous.StableTerm != first.PreviousConfigurationTerm || previous.NewVoters != first.OldVoters)
            throw std::logic_error("Snapshot transition does not extend trusted local history");
    }
    transitions.insert(transitions.end(), incoming.begin() + anchor, incoming.end());
    if (transitions.size() > TSnapshot::MaxConfigurationTransitions)
        transitions.erase(transitions.begin(), transitions.begin() +
            (transitions.size() - TSnapshot::MaxConfigurationTransitions));
    return transitions;
}

bool CanBootstrapFreshLearnerSnapshot(uint32_t receiverId, const IState& state,
        const std::vector<uint32_t>& localVoters, const IRsm* application,
        const TConfigurationHistory* committedConfiguration, bool configurationBoundaryKnown) {
    return application && application->LastAppliedIndex == 0 &&
        !std::binary_search(localVoters.begin(), localVoters.end(), receiverId) &&
        state.VotedFor == 0 && state.LastLogIndex == 0 && state.LastLogTerm == 0 &&
        state.CommitIndex == 0 && state.SnapshotIndex == 0 && state.SnapshotTerm == 0 &&
        !state.GetSnapshot() && configurationBoundaryKnown && committedConfiguration &&
        !committedConfiguration->IsJoint() && committedConfiguration->ConfigurationIndex() == 0 &&
        committedConfiguration->ConfigurationTerm() == 0 && committedConfiguration->ThroughIndex() == 0 &&
        committedConfiguration->OldVoters() == localVoters;
}

bool SnapshotMatchesFreshLearnerBootstrap(const TSnapshot& snapshot,
        const std::vector<uint32_t>& localVoters, const TConfigurationHistory& committedConfiguration,
        uint32_t leaderId, uint32_t receiverId) {
    if (!snapshot.HasConfigurationMetadata() ||
        snapshot.ConfigurationIndex <= committedConfiguration.ConfigurationIndex() ||
        snapshot.ConfigurationTerm < committedConfiguration.ConfigurationTerm())
        return false;

    std::vector<uint32_t> activeVoters = snapshot.Voters;
    if (snapshot.IsJoint()) {
        if (snapshot.StableConfiguration || snapshot.Voters == snapshot.JointVoters) return false;
        activeVoters.insert(activeVoters.end(), snapshot.JointVoters.begin(), snapshot.JointVoters.end());
        std::sort(activeVoters.begin(), activeVoters.end());
        activeVoters.erase(std::unique(activeVoters.begin(), activeVoters.end()), activeVoters.end());
    }
    return activeVoters == localVoters &&
        std::binary_search(activeVoters.begin(), activeVoters.end(), leaderId) &&
        !std::binary_search(activeVoters.begin(), activeVoters.end(), receiverId);
}

TSnapshotMetadataProbe ProbeSnapshotMetadata(std::string_view prefix, uint64_t totalBytes,
        uint64_t index, uint64_t term, const std::vector<uint32_t>& voters,
        const TSnapshot* knownSnapshot, const TConfigurationHistory* committedConfiguration,
        const TConfigurationHistory* pendingConfiguration, bool allowFreshLearnerBootstrap,
        bool allowStaleStoreMembershipRecovery, uint32_t leaderId, uint32_t receiverId,
        bool followedLeader = false, const TConfigurationHistory* discardedPending = nullptr) {
    // A snapshot past a locally pending joint entry may be that joint's stable
    // successor. Its lineage then names the entry by index and term, which
    // proves the entry is in the sender's committed log: validate the image
    // with the entry treated as committed. Every acceptance in that probe is
    // anchored to the entry's identity, and it allows neither fresh-learner
    // bootstrap nor stale-store recovery.
    //
    // A pending stable entry works the same way when the image's history
    // continues from it (randomized simulation, seed 2631): the history paths
    // then require the image's transitions to start at the entry's identity.
    //
    // An image that ends at the pending entry itself, with its term, holds
    // that entry, so it is committed in the sender's log too (randomized
    // simulation, seed 957892: a leader outside the entry's voters otherwise
    // never caught the receiver up).
    if (pendingConfiguration && committedConfiguration &&
        pendingConfiguration->ConfigurationIndex() > committedConfiguration->ConfigurationIndex() &&
        (index > pendingConfiguration->ConfigurationIndex() ||
         (index == pendingConfiguration->ConfigurationIndex() && term == pendingConfiguration->ConfigurationTerm()))) {
        // Its history may also report the pending joint entry finalized and
        // later changes (randomized simulation, seed 7933); the history paths
        // then anchor at the entry's identity too (see CompleteJointFromHistory).
        if (const auto atEntry = AtConfigurationEntry(*pendingConfiguration)) {
            const auto asCommitted = ProbeSnapshotMetadata(prefix, totalBytes, index, term,
                ConfigurationVoterUnion(*atEntry), nullptr, &*atEntry, nullptr,
                false, allowStaleStoreMembershipRecovery, leaderId, receiverId, followedLeader);
            if (!asCommitted.Complete || asCommitted.Supported) return asCommitted;
        }
    }
    // A newer image whose membership history continues from the committed
    // configuration lists every configuration entry committed since. If the
    // pending entry is not among them it was never committed, and the image
    // replaces it (randomized simulation, seed 18736). Validate without it;
    // the retry rejects a history that names it or does not reach past it.
    if (pendingConfiguration && committedConfiguration && allowStaleStoreMembershipRecovery &&
        pendingConfiguration->ConfigurationIndex() > committedConfiguration->ConfigurationIndex() &&
        index > pendingConfiguration->ConfigurationIndex() && term > pendingConfiguration->ConfigurationTerm()) {
        const auto withoutPending = ProbeSnapshotMetadata(prefix, totalBytes, index, term, voters, knownSnapshot,
            committedConfiguration, nullptr, false, true, leaderId, receiverId, followedLeader,
            pendingConfiguration);
        if (!withoutPending.Complete || withoutPending.Supported) return withoutPending;
    }
    // An image that ends before the pending entry with a newer term: a
    // snapshot holds only committed entries, and terms never decrease along
    // the one committed log, so an entry after (index, term) with an older
    // term was never committed. The image replaces it like a newer history
    // would; validate without it (randomized simulation, seed 37778 with
    // SIM_PIPELINE=4: a removed voter holding such an entry refused every
    // snapshot).
    if (pendingConfiguration && committedConfiguration &&
        pendingConfiguration->ConfigurationIndex() > committedConfiguration->ConfigurationIndex() &&
        index < pendingConfiguration->ConfigurationIndex() && term > pendingConfiguration->ConfigurationTerm()) {
        const auto withoutPending = ProbeSnapshotMetadata(prefix, totalBytes, index, term, voters, knownSnapshot,
            committedConfiguration, nullptr, false, allowStaleStoreMembershipRecovery, leaderId, receiverId,
            followedLeader);
        if (!withoutPending.Complete || withoutPending.Supported) return withoutPending;
    }
    if (prefix.size() < 8) return {false, false, 8};
    const auto magic = prefix.substr(0, 8);
    const bool stable = magic == "MRFTS003" || magic == "MRFTS014";
    const bool stableHistory = magic == "MRFTS006" || magic == "MRFTS008" || magic == "MRFTS010" ||
        magic == "MRFTS017" || magic == "MRFTS019" || magic == "MRFTS021";
    const bool stableLineage = magic == "MRFTS004" || magic == "MRFTS015" || stableHistory;
    const bool stableImage = stable || stableLineage;
    const bool jointHistory = magic == "MRFTS007" || magic == "MRFTS009" || magic == "MRFTS011" ||
        magic == "MRFTS018" || magic == "MRFTS020" || magic == "MRFTS022";
    const bool jointLineage = magic == "MRFTS005" || magic == "MRFTS016" || jointHistory;
    const bool joint = magic == "MRFTS002" || magic == "MRFTS013" || jointLineage;
    const bool configurationHistory = stableHistory || jointHistory;
    const bool extendedHistory = magic == "MRFTS008" || magic == "MRFTS009" ||
        magic == "MRFTS019" || magic == "MRFTS020";
    const bool largeHistory = magic == "MRFTS010" || magic == "MRFTS011" ||
        magic == "MRFTS021" || magic == "MRFTS022";
    if (!stableImage && !joint && magic != "MRFTS001" && magic != "MRFTS012")
        return {true, false, 0};
    const bool freshLearnerBootstrap = allowFreshLearnerBootstrap && (stableImage || joint);
    bool pendingConfigurationBoundary = pendingConfiguration && committedConfiguration &&
        pendingConfiguration->ConfigurationIndex() > committedConfiguration->ConfigurationIndex() &&
        index >= pendingConfiguration->ConfigurationIndex();
    const bool committedConfigurationBoundary = committedConfiguration &&
        (!pendingConfiguration || index < pendingConfiguration->ConfigurationIndex());
    const bool knownJointStableSuccessor = stableImage && committedConfiguration &&
        committedConfiguration->IsJoint() && !pendingConfiguration &&
        (knownSnapshot || stableLineage);
    const bool staleJointHistoryCandidate = jointHistory && allowStaleStoreMembershipRecovery &&
        committedConfiguration && !committedConfiguration->IsJoint() && !pendingConfiguration;
    // A committed joint configuration may be behind an image whose history
    // reports that joint finalized and later changes. That can be judged only
    // after the history is parsed (see CompleteJointFromHistory).
    const bool jointCompletionCandidate = configurationHistory && allowStaleStoreMembershipRecovery &&
        committedConfiguration && committedConfiguration->IsJoint() && !pendingConfiguration;
    // The active configuration phase is already trusted from local committed
    // history. A boundary that reaches a locally pending entry must identify
    // that exact validated entry; all other unknown boundaries are rejected.
    if ((!committedConfigurationBoundary && !pendingConfigurationBoundary) || !committedConfiguration ||
        (joint != committedConfiguration->IsJoint() && !freshLearnerBootstrap &&
            !pendingConfigurationBoundary && !knownJointStableSuccessor && !staleJointHistoryCandidate))
        return {true, false, 0};

    // Inspect only the bounded format header and voter list. Callers use this
    // before granting replication progress or accepting a higher term; payload
    // bytes and CRC are validated by the full install path when needed.
    const size_t fixedHeaderBytes = stableLineage ? 88 : stable ? 52 : jointLineage ? 92 : joint ? 56 : 36;
    if (totalBytes < fixedHeaderBytes + 4) return {true, false, 0};
    if (prefix.size() < fixedHeaderBytes) return {false, false, fixedHeaderBytes};
    uint64_t embeddedIndex = 0, embeddedTerm = 0, voterCount = 0, dataBytes = 0;
    if (!ReadSnapshotInteger(prefix, 8, 8, embeddedIndex) ||
        !ReadSnapshotInteger(prefix, 16, 8, embeddedTerm) ||
        !ReadSnapshotInteger(prefix, 24, 4, voterCount) ||
        !ReadSnapshotInteger(prefix, 28, 8, dataBytes) ||
        embeddedIndex != index || embeddedTerm != term || voterCount > TSnapshot::MaxVoters ||
        dataBytes > totalBytes - fixedHeaderBytes - 4)
        return {true, false, 0};
    const auto metadataBytes = totalBytes - dataBytes - 4; // Exclude payload and checksum.
    uint64_t configurationIndex = 0, configurationTerm = 0, newCount = 0;
    uint64_t previousConfigurationIndex = 0, previousConfigurationTerm = 0;
    uint64_t previousJointIndex = 0, previousJointTerm = 0, previousVoterCount = 0;
    if ((stableImage || joint) && (!ReadSnapshotInteger(prefix, 36, 8, configurationIndex) ||
        !ReadSnapshotInteger(prefix, 44, 8, configurationTerm) || !configurationIndex ||
        configurationIndex > embeddedIndex || !configurationTerm || configurationTerm > embeddedTerm ||
        (configurationIndex == embeddedIndex && configurationTerm != embeddedTerm)))
        return {true, false, 0};
    if (joint && (!ReadSnapshotInteger(prefix, 52, 4, newCount) || newCount > TSnapshot::MaxVoters))
        return {true, false, 0};
    const size_t lineageOffset = jointLineage ? 56 : 52;
    if ((stableLineage || jointLineage) &&
        (!ReadSnapshotInteger(prefix, lineageOffset, 8, previousConfigurationIndex) ||
        !ReadSnapshotInteger(prefix, lineageOffset + 8, 8, previousConfigurationTerm) ||
        !ReadSnapshotInteger(prefix, lineageOffset + 16, 8, previousJointIndex) ||
        !ReadSnapshotInteger(prefix, lineageOffset + 24, 8, previousJointTerm) ||
        !ReadSnapshotInteger(prefix, lineageOffset + 32, 4, previousVoterCount) ||
        previousVoterCount > TSnapshot::MaxVoters || !previousJointIndex ||
        previousJointIndex <= previousConfigurationIndex ||
        (jointLineage ? configurationIndex != previousJointIndex : configurationIndex <= previousJointIndex) ||
        !previousJointTerm || previousJointTerm < previousConfigurationTerm ||
        (jointLineage ? configurationTerm != previousJointTerm : configurationTerm < previousJointTerm) ||
        ((previousConfigurationIndex == 0) != (previousConfigurationTerm == 0))))
        return {true, false, 0};
    // A snapshot newer than the pending entry's term that covers the entry's
    // index but names an earlier configuration proves that the committed entry
    // at that index is not this configuration entry. The entry came from a
    // deposed leader and is discarded with the conflicting log on install, so
    // validate the snapshot against the committed configuration instead.
    // A snapshot without configuration metadata proves the same: Raft writes
    // that format only when no configuration entry has committed up to its
    // index (randomized simulation, seed 233).
    const bool discardsPendingConfiguration = pendingConfigurationBoundary &&
        ((stableImage || joint) ? configurationIndex < pendingConfiguration->ConfigurationIndex() : true) &&
        embeddedTerm > pendingConfiguration->ConfigurationTerm();
    if (discardsPendingConfiguration) pendingConfigurationBoundary = false;
    if (pendingConfigurationBoundary && !stableImage && !joint) return {true, false, 0};
    if (pendingConfigurationBoundary &&
        ((joint != pendingConfiguration->IsJoint()) ||
         configurationIndex != pendingConfiguration->ConfigurationIndex() ||
         configurationTerm != pendingConfiguration->ConfigurationTerm() ||
         voterCount != pendingConfiguration->OldVoters().size() ||
         newCount != (joint ? pendingConfiguration->NewVoters().size() : 0)))
        return {true, false, 0};
    const bool stableSuccessorLineage = stableLineage &&
        previousVoterCount == committedConfiguration->OldVoters().size() &&
        previousConfigurationIndex == committedConfiguration->PreviousConfigurationIndex() &&
        previousConfigurationTerm == committedConfiguration->PreviousConfigurationTerm() &&
        previousJointIndex == committedConfiguration->ConfigurationIndex() &&
        previousJointTerm == committedConfiguration->ConfigurationTerm();
    const bool stableSuccessorMetadata = !pendingConfiguration && !pendingConfigurationBoundary && stableImage &&
        committedConfiguration->IsJoint() &&
        configurationIndex > committedConfiguration->ThroughIndex() &&
        configurationTerm >= committedConfiguration->ThroughTerm() &&
        (knownSnapshot
            ? configurationIndex > knownSnapshot->Index && configurationTerm >= knownSnapshot->Term
            : stableSuccessorLineage) &&
        voterCount == committedConfiguration->NewVoters().size() && newCount == 0;
    const bool staleStableLineageMetadata = !pendingConfiguration && !pendingConfigurationBoundary &&
        stableLineage && allowStaleStoreMembershipRecovery && !committedConfiguration->IsJoint() &&
        newCount == 0 && (configurationHistory ||
            (previousVoterCount == committedConfiguration->OldVoters().size() &&
             previousConfigurationIndex == committedConfiguration->ConfigurationIndex() &&
             previousConfigurationTerm == committedConfiguration->ConfigurationTerm() &&
             previousJointIndex > committedConfiguration->ThroughIndex() &&
             previousJointTerm >= committedConfiguration->ThroughTerm() &&
             configurationIndex > previousJointIndex && configurationTerm >= previousJointTerm));
    const bool staleJointHistoryMetadata = staleJointHistoryCandidate && configurationHistory &&
        jointHistory;
    if (freshLearnerBootstrap) {
        if (configurationIndex <= committedConfiguration->ConfigurationIndex() ||
            configurationTerm < committedConfiguration->ConfigurationTerm())
            return {true, false, 0};
    } else if (!pendingConfigurationBoundary && !stableSuccessorMetadata && !staleStableLineageMetadata &&
        !staleJointHistoryMetadata && !jointCompletionCandidate) {
        std::vector<uint32_t> activeVoters = committedConfiguration->OldVoters();
        if (committedConfiguration->IsJoint()) {
            activeVoters.insert(activeVoters.end(), committedConfiguration->NewVoters().begin(),
                committedConfiguration->NewVoters().end());
            std::sort(activeVoters.begin(), activeVoters.end());
            activeVoters.erase(std::unique(activeVoters.begin(), activeVoters.end()), activeVoters.end());
        }
        if (voters != activeVoters || voterCount != committedConfiguration->OldVoters().size() ||
            newCount != (joint ? committedConfiguration->NewVoters().size() : 0))
            return {true, false, 0};
        if (joint) {
            if (!committedConfiguration->IsJoint() ||
                configurationIndex != committedConfiguration->ConfigurationIndex() ||
                configurationTerm != committedConfiguration->ConfigurationTerm())
                return {true, false, 0};
        } else {
            if (committedConfiguration->IsJoint() || embeddedIndex < committedConfiguration->ConfigurationIndex())
                return {true, false, 0};
            if (stableImage && (configurationIndex != committedConfiguration->ConfigurationIndex() ||
                configurationTerm != committedConfiguration->ConfigurationTerm()))
                return {true, false, 0};
        }
    }
    const uint64_t voterBytes = voterCount * 4;
    uint64_t headerBytes = fixedHeaderBytes + voterBytes + newCount * 4 + previousVoterCount * 4;
    constexpr uint64_t transitionHeaderBytes = 56;
    constexpr uint64_t minTransitionBytes = transitionHeaderBytes + 8; // Two nonempty voter lists.
    if (configurationHistory ? headerBytes + 4 + minTransitionBytes > metadataBytes :
            headerBytes != metadataBytes)
        return {true, false, 0};
    if (headerBytes > prefix.size()) return {false, false, size_t(headerBytes)};
    std::vector<uint32_t> incomingOld, incomingNew, incomingPrevious;
    incomingOld.reserve(size_t(voterCount));
    incomingNew.reserve(size_t(newCount));
    incomingPrevious.reserve(size_t(previousVoterCount));
    auto readVoterList = [&](size_t offset, uint64_t count, std::vector<uint32_t>& result) {
        uint32_t previous = 0;
        for (uint64_t i = 0; i < count; ++i) {
            uint64_t voter = 0;
            if (!ReadSnapshotInteger(prefix, offset + i * 4, 4, voter) || !voter || voter <= previous)
                return false;
            previous = uint32_t(voter);
            result.push_back(previous);
        }
        return true;
    };
    if (!readVoterList(fixedHeaderBytes, voterCount, incomingOld) ||
        !readVoterList(fixedHeaderBytes + voterBytes, newCount, incomingNew) ||
        !readVoterList(fixedHeaderBytes + voterBytes + newCount * 4, previousVoterCount, incomingPrevious) ||
        (joint && incomingOld == incomingNew) || (jointLineage && incomingPrevious != incomingOld))
        return {true, false, 0};

    const bool senderInSnapshotVoters =
        std::binary_search(incomingOld.begin(), incomingOld.end(), leaderId) ||
        std::binary_search(incomingNew.begin(), incomingNew.end(), leaderId);
    bool termValidated = false;
    if (senderInSnapshotVoters && freshLearnerBootstrap) {
        termValidated = !std::binary_search(incomingOld.begin(), incomingOld.end(), receiverId) &&
            !std::binary_search(incomingNew.begin(), incomingNew.end(), receiverId);
    } else if (senderInSnapshotVoters && pendingConfigurationBoundary) {
        termValidated = incomingOld == pendingConfiguration->OldVoters() &&
            (pendingConfiguration->IsJoint()
                ? incomingNew == pendingConfiguration->NewVoters() : incomingNew.empty());
    } else if (senderInSnapshotVoters && stableSuccessorMetadata) {
        termValidated = incomingOld == committedConfiguration->NewVoters() && incomingNew.empty();
    } else if (senderInSnapshotVoters && (staleStableLineageMetadata || staleJointHistoryMetadata)) {
        const auto trustedVoters = ConfigurationVoterUnion(*committedConfiguration);
        termValidated = std::binary_search(trustedVoters.begin(), trustedVoters.end(), leaderId);
    } else if (senderInSnapshotVoters && !staleStableLineageMetadata && !staleJointHistoryMetadata) {
        termValidated = incomingOld == committedConfiguration->OldVoters() &&
            incomingNew == committedConfiguration->NewVoters();
    }

    std::vector<TSnapshotConfigurationTransition> transitions;
    if (configurationHistory) {
        uint64_t transitionCount = 0;
        if (!ReadSnapshotInteger(prefix, size_t(headerBytes), 4, transitionCount))
            return {false, false, size_t(headerBytes + 4), false, termValidated};
        const auto transitionLimit = largeHistory ? TSnapshot::MaxConfigurationTransitions :
            extendedHistory ? TSnapshot::MaxExtendedConfigurationTransitions :
            TSnapshot::MaxLegacyConfigurationTransitions;
        if (!transitionCount || transitionCount > transitionLimit ||
            transitionCount > (metadataBytes - headerBytes - 4) / minTransitionBytes)
            return {true, false, 0};
        transitions.reserve(size_t(transitionCount));
        headerBytes += 4;
        for (uint64_t i = 0; i < transitionCount; ++i) {
            if (headerBytes + transitionHeaderBytes > metadataBytes) return {true, false, 0};
            if (headerBytes + transitionHeaderBytes > prefix.size())
                return {false, false, size_t(headerBytes + transitionHeaderBytes), false, termValidated};
            TSnapshotConfigurationTransition transition;
            const size_t offset = size_t(headerBytes);
            uint64_t oldCount = 0, nextCount = 0;
            if (!ReadSnapshotInteger(prefix, offset, 8, transition.PreviousConfigurationIndex) ||
                !ReadSnapshotInteger(prefix, offset + 8, 8, transition.PreviousConfigurationTerm) ||
                !ReadSnapshotInteger(prefix, offset + 16, 8, transition.JointIndex) ||
                !ReadSnapshotInteger(prefix, offset + 24, 8, transition.JointTerm) ||
                !ReadSnapshotInteger(prefix, offset + 32, 8, transition.StableIndex) ||
                !ReadSnapshotInteger(prefix, offset + 40, 8, transition.StableTerm) ||
                !ReadSnapshotInteger(prefix, offset + 48, 4, oldCount) ||
                !ReadSnapshotInteger(prefix, offset + 52, 4, nextCount) ||
                oldCount > TSnapshot::MaxVoters || nextCount > TSnapshot::MaxVoters)
                return {true, false, 0};
            const uint64_t transitionBytes = transitionHeaderBytes + 4 * (oldCount + nextCount);
            if (transitionBytes + (transitionCount - i - 1) * minTransitionBytes > metadataBytes - headerBytes)
                return {true, false, 0};
            if (headerBytes + transitionBytes > prefix.size())
                return {false, false, size_t(headerBytes + transitionBytes), false, termValidated};
            transition.OldVoters.reserve(size_t(oldCount));
            transition.NewVoters.reserve(size_t(nextCount));
            auto readTransitionVoters = [&](size_t listOffset, uint64_t count,
                    std::vector<uint32_t>& output) {
                uint32_t previous = 0;
                for (uint64_t j = 0; j < count; ++j) {
                    uint64_t voter = 0;
                    if (!ReadSnapshotInteger(prefix, listOffset + j * 4, 4, voter) || !voter || voter <= previous)
                        return false;
                    previous = uint32_t(voter);
                    output.push_back(previous);
                }
                return true;
            };
            if (!readTransitionVoters(offset + transitionHeaderBytes, oldCount, transition.OldVoters) ||
                !readTransitionVoters(offset + transitionHeaderBytes + oldCount * 4, nextCount, transition.NewVoters) ||
                transition.OldVoters.empty() || transition.NewVoters.empty() ||
                transition.OldVoters == transition.NewVoters || !transition.JointIndex || !transition.JointTerm ||
                ((transition.PreviousConfigurationIndex == 0) != (transition.PreviousConfigurationTerm == 0)) ||
                transition.JointIndex <= transition.PreviousConfigurationIndex ||
                transition.JointTerm < transition.PreviousConfigurationTerm ||
                ((transition.StableIndex == 0) != (transition.StableTerm == 0)) ||
                (transition.StableIndex && (transition.StableIndex <= transition.JointIndex ||
                    transition.StableTerm < transition.JointTerm)))
                return {true, false, 0};
            if (!transitions.empty()) {
                const auto& previous = transitions.back();
                if (!previous.StableIndex || previous.NewVoters != transition.OldVoters ||
                    previous.StableIndex != transition.PreviousConfigurationIndex ||
                    previous.StableTerm != transition.PreviousConfigurationTerm ||
                    transition.JointIndex <= previous.StableIndex || transition.JointTerm < previous.StableTerm)
                    return {true, false, 0};
            }
            transitions.push_back(std::move(transition));
            headerBytes += transitionBytes;
        }
        const auto& tail = transitions.back();
        if (tail.OldVoters != incomingPrevious ||
            tail.PreviousConfigurationIndex != previousConfigurationIndex ||
            tail.PreviousConfigurationTerm != previousConfigurationTerm ||
            tail.JointIndex != previousJointIndex || tail.JointTerm != previousJointTerm ||
            (stableImage && (tail.StableIndex != configurationIndex || tail.StableTerm != configurationTerm ||
                tail.NewVoters != incomingOld)) ||
            (joint && (tail.StableIndex || tail.JointIndex != configurationIndex ||
                tail.JointTerm != configurationTerm || tail.OldVoters != incomingOld ||
                tail.NewVoters != incomingNew)))
            return {true, false, 0};
    }
    if (headerBytes != metadataBytes) return {true, false, 0};
    if (discardedPending) {
        // Only a history may prove the pending entry absent here; it must not
        // name the entry. Its configuration may be before the entry, as long
        // as the image covers it (randomized simulation, seed 37778).
        if (!configurationHistory ||
            (configurationIndex == discardedPending->ConfigurationIndex() &&
             configurationTerm == discardedPending->ConfigurationTerm()))
            return {true, false, 0};
        for (const auto& transition : transitions)
            if ((transition.JointIndex == discardedPending->ConfigurationIndex() &&
                 transition.JointTerm == discardedPending->ConfigurationTerm()) ||
                (transition.StableIndex == discardedPending->ConfigurationIndex() &&
                 transition.StableTerm == discardedPending->ConfigurationTerm()))
                return {true, false, 0};
    }
    if (jointCompletionCandidate) {
        if (const auto completed = CompleteJointFromHistory(*committedConfiguration, transitions)) {
            if ((stableImage && SnapshotHistoryExtendsKnownStable(&*completed, true, transitions,
                    incomingOld, configurationIndex, configurationTerm, leaderId, nullptr, followedLeader)) ||
                (joint && SnapshotHistoryExtendsKnownStableToJoint(&*completed, true, transitions,
                    incomingOld, incomingNew, configurationIndex, configurationTerm, leaderId, nullptr,
                    followedLeader)))
                return {true, true, size_t(headerBytes)};
        }
    }
    if (configurationHistory && !knownJointStableSuccessor && !staleStableLineageMetadata &&
        !staleJointHistoryMetadata) {
        // An image that ends before the pending entry continues the committed
        // history, which has not reached that entry yet (randomized
        // simulation, seed 544).
        const auto& trustedTransitions = pendingConfiguration && !discardsPendingConfiguration &&
                index >= pendingConfiguration->ConfigurationIndex()
            ? pendingConfiguration->ConfigurationTransitions()
            : committedConfiguration->ConfigurationTransitions();
        if (!SnapshotHistorySharesKnownTail(transitions, trustedTransitions))
            return {true, false, 0};
    }
    if (configurationHistory && knownJointStableSuccessor &&
        !SnapshotHistoryCompletesKnownJoint(transitions, committedConfiguration->ConfigurationTransitions()))
        return {true, false, 0};

    if (freshLearnerBootstrap) {
        std::vector<uint32_t> activeVoters = incomingOld;
        if (joint) {
            activeVoters.insert(activeVoters.end(), incomingNew.begin(), incomingNew.end());
            std::sort(activeVoters.begin(), activeVoters.end());
            activeVoters.erase(std::unique(activeVoters.begin(), activeVoters.end()), activeVoters.end());
        }
        const bool freshMatches = activeVoters == voters &&
            std::binary_search(activeVoters.begin(), activeVoters.end(), leaderId) &&
            !std::binary_search(activeVoters.begin(), activeVoters.end(), receiverId) &&
            configurationIndex > committedConfiguration->ConfigurationIndex() &&
            configurationTerm >= committedConfiguration->ConfigurationTerm();
        if (freshMatches) return {true, true, size_t(headerBytes), true};
        // An empty learner configured with the bootstrap voters can still
        // follow a history that starts from its bound voters (below).
        if (!staleStableLineageMetadata && !staleJointHistoryMetadata) return {true, false, 0};
    }

    if (!pendingConfiguration && !pendingConfigurationBoundary && stableImage && committedConfiguration->IsJoint() &&
        SnapshotMetadataCompletesKnownJoint(knownSnapshot, committedConfiguration, stableImage,
            stableLineage, incomingOld, incomingNew, incomingPrevious,
            previousConfigurationIndex, previousConfigurationTerm, previousJointIndex,
            previousJointTerm, configurationIndex, configurationTerm, leaderId, followedLeader))
        return {true, true, size_t(headerBytes)};

    if (!configurationHistory && SnapshotMetadataExtendsKnownStable(committedConfiguration, stableLineage,
            allowStaleStoreMembershipRecovery, incomingOld, incomingPrevious,
            previousConfigurationIndex, previousConfigurationTerm, previousJointIndex,
            previousJointTerm, configurationIndex, configurationTerm, leaderId, followedLeader))
        return {true, true, size_t(headerBytes)};

    if (stableImage && configurationHistory && SnapshotHistoryExtendsKnownStable(
            committedConfiguration, allowStaleStoreMembershipRecovery, transitions,
            incomingOld, configurationIndex, configurationTerm, leaderId, nullptr, followedLeader))
        return {true, true, size_t(headerBytes)};

    if (joint && configurationHistory && SnapshotHistoryExtendsKnownStableToJoint(
            committedConfiguration, allowStaleStoreMembershipRecovery, transitions,
            incomingOld, incomingNew, configurationIndex, configurationTerm, leaderId, nullptr,
            followedLeader))
        return {true, true, size_t(headerBytes)};

    // An image that names the pending entry (checked above) was first probed
    // with that entry treated as committed, at the top of this function: its
    // configuration is at the entry, so it reaches index and term of the entry.
    // That probe accepts what this node can trust there, including the term's
    // leader outside the voters it knows (randomized simulation, seed 5465).
    // It refused this image. A fallback here that accepted it from any voter
    // of the committed joint let a node that does not lead the term, and that
    // the pending change removes, install it
    // (Configuration.image_at_pending_entry_is_accepted_only_as_committed).
    if (pendingConfigurationBoundary) return {true, false, 0};

    const auto& expectedOld = committedConfiguration->OldVoters();
    const auto& expectedNew = committedConfiguration->NewVoters();
    if (incomingOld != expectedOld || incomingNew != expectedNew) return {true, false, 0};
    if ((stableLineage || jointLineage) &&
        (incomingPrevious != committedConfiguration->PreviousVoters() ||
         previousConfigurationIndex != committedConfiguration->PreviousConfigurationIndex() ||
         previousConfigurationTerm != committedConfiguration->PreviousConfigurationTerm() ||
         previousJointIndex != committedConfiguration->PreviousJointIndex() ||
         previousJointTerm != committedConfiguration->PreviousJointTerm()))
        return {true, false, 0};
    // The leader of the request's term may send a snapshot older than its own
    // promotion, whose voters do not include it (see FollowsLeader). Any
    // other sender must be one of the snapshot's voters.
    const auto activeVoters = ConfigurationVoterUnion(*committedConfiguration);
    if (!followedLeader && !std::binary_search(activeVoters.begin(), activeVoters.end(), leaderId))
        return {true, false, 0};
    // The image matches the committed configuration, which the retained log
    // validated as continuing from the local snapshot. A local snapshot from
    // before that configuration cannot describe it (randomized simulation,
    // seed 525).
    const auto* continuedSnapshot = knownSnapshot &&
        knownSnapshot->Index < committedConfiguration->ConfigurationIndex() ? nullptr : knownSnapshot;
    if (!SnapshotMetadataContinuesKnown(continuedSnapshot, joint, stableImage,
        expectedOld, expectedNew, configurationIndex, configurationTerm))
        return {true, false, 0};
    return {true, true, size_t(headerBytes)};
}

} // namespace

namespace {
using ESnapshotTransferIoOperation = TRaft::TLogLimits::ESnapshotTransferIoOperation;

bool FailSnapshotTransferIo(
        const std::function<bool(ESnapshotTransferIoOperation)>& hook,
        ESnapshotTransferIoOperation operation) {
    return hook && hook(operation);
}
} // namespace

#ifdef __linux__
namespace {
struct TIncomingSnapshotStageRecord {
    uint32_t ReceiverId = 0, LeaderId = 0, Version = 0, Checksum = 0;
    uint64_t Term = 0, Index = 0, BoundaryTerm = 0, Total = 0;
    uint64_t MetadataBytes = 0, PayloadBytes = 0, ReceivedBytes = 0;
    uint64_t MetadataPrefixBytes = 0;
    bool JointElectionFenceLeader = false;
    std::string_view MetadataPrefix;
};

constexpr size_t IncomingSnapshotStageHeaderBytes = 92;

std::string IncomingSnapshotStagePath(const std::string& directory, std::string_view nameSpace,
        uint32_t id, std::string_view suffix) {
    return directory + (directory.ends_with('/') ? "" : "/") +
        "miniraft-incoming-v2-" + std::string(nameSpace) + "-" +
        std::to_string(id) + std::string(suffix);
}

void AppendStageU32(std::string& bytes, uint32_t value) {
    for (unsigned i = 0; i < 4; ++i) bytes.push_back(char(value >> (8 * i)));
}

void AppendStageU64(std::string& bytes, uint64_t value) {
    for (unsigned i = 0; i < 8; ++i) bytes.push_back(char(value >> (8 * i)));
}

bool ReadStageU32(std::string_view bytes, size_t& offset, uint32_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 4) return false;
    value = 0;
    for (unsigned i = 0; i < 4; ++i)
        value |= uint32_t(uint8_t(bytes[offset++])) << (8 * i);
    return true;
}

bool ReadStageU64(std::string_view bytes, size_t& offset, uint64_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 8) return false;
    value = 0;
    for (unsigned i = 0; i < 8; ++i)
        value |= uint64_t(uint8_t(bytes[offset++])) << (8 * i);
    return true;
}

bool WriteStageAll(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto written = write(fd, bytes.data(), bytes.size());
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) return false;
        bytes.remove_prefix(size_t(written));
    }
    return true;
}

bool SyncStage(int fd) {
    int result;
    do { result = fsync(fd); } while (result < 0 && errno == EINTR);
    return result == 0;
}

using ESnapshotTransferStage = TRaft::TLogLimits::ESnapshotTransferStage;

void NotifySnapshotTransferStage(
        const std::function<void(ESnapshotTransferStage)>& hook, ESnapshotTransferStage stage) {
    if (hook) hook(stage);
}

bool WriteIncomingSnapshotStageRecord(const std::string& directory, std::string_view nameSpace,
        uint32_t id,
        const TIncomingSnapshotStageRecord& record,
        const std::function<void(ESnapshotTransferStage)>& hook,
        const std::function<bool(ESnapshotTransferIoOperation)>& failIo) {
    if (record.MetadataPrefix.size() != record.MetadataPrefixBytes ||
        record.MetadataPrefixBytes > record.MetadataBytes ||
        record.ReceivedBytes > record.Total)
        return false;
    std::string bytes("MRFSTG01", 8);
    AppendStageU32(bytes, record.ReceiverId);
    AppendStageU32(bytes, record.LeaderId);
    AppendStageU32(bytes, record.Version);
    AppendStageU32(bytes, record.Checksum);
    AppendStageU64(bytes, record.Term);
    AppendStageU64(bytes, record.Index);
    AppendStageU64(bytes, record.BoundaryTerm);
    AppendStageU64(bytes, record.Total);
    AppendStageU64(bytes, record.MetadataBytes);
    AppendStageU64(bytes, record.PayloadBytes);
    AppendStageU64(bytes, record.ReceivedBytes);
    AppendStageU32(bytes, record.JointElectionFenceLeader ? 1u : 0u);
    AppendStageU64(bytes, record.MetadataPrefixBytes);

    const auto statePath = IncomingSnapshotStagePath(directory, nameSpace, id, ".state");
    const auto tempPath = IncomingSnapshotStagePath(directory, nameSpace, id, ".state.tmp");
    if (FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorTempCreate))
        return false;
    const auto tempFd = open(tempPath.c_str(), O_WRONLY | O_CREAT | O_TRUNC |
        O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    if (tempFd < 0) return false;
    struct TFdGuard {
        int Fd;
        ~TFdGuard() { if (Fd >= 0) close(Fd); }
    } temp{tempFd};
    struct stat info;
    if (fstat(temp.Fd, &info) != 0 || !S_ISREG(info.st_mode)) {
        unlink(tempPath.c_str());
        return false;
    }
    NotifySnapshotTransferStage(hook, ESnapshotTransferStage::CursorTempCreated);
    if (FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorHeaderWrite) ||
        !WriteStageAll(temp.Fd, bytes) ||
        FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorPrefixWrite) ||
        !WriteStageAll(temp.Fd, record.MetadataPrefix)) {
        unlink(tempPath.c_str());
        return false;
    }
    NotifySnapshotTransferStage(hook, ESnapshotTransferStage::CursorTempWritten);
    if (FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorFileSync) ||
        !SyncStage(temp.Fd)) {
        unlink(tempPath.c_str());
        return false;
    }
    NotifySnapshotTransferStage(hook, ESnapshotTransferStage::CursorTempSynced);
    if (FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorRename) ||
        rename(tempPath.c_str(), statePath.c_str()) != 0) {
        unlink(tempPath.c_str());
        return false;
    }
    NotifySnapshotTransferStage(hook, ESnapshotTransferStage::CursorRenamed);
    if (FailSnapshotTransferIo(failIo, ESnapshotTransferIoOperation::CursorDirectoryOpen))
        return false;
    const auto directoryFd = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directoryFd < 0) return false;
    const bool synced = !FailSnapshotTransferIo(
        failIo, ESnapshotTransferIoOperation::CursorDirectorySync) && SyncStage(directoryFd);
    close(directoryFd);
    if (synced) NotifySnapshotTransferStage(hook, ESnapshotTransferStage::CursorDirectorySynced);
    return synced;
}

std::optional<TIncomingSnapshotStageRecord> ReadIncomingSnapshotStageRecord(
        const std::string& directory, std::string_view nameSpace, uint32_t id, uint64_t maxImageBytes) {
    const auto path = IncomingSnapshotStagePath(directory, nameSpace, id, ".state");
    const auto fd = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return {};
    struct TFdGuard {
        int Fd;
        ~TFdGuard() { if (Fd >= 0) close(Fd); }
    } file{fd};
    struct stat info;
    if (fstat(file.Fd, &info) != 0 || !S_ISREG(info.st_mode) ||
        info.st_size < off_t(IncomingSnapshotStageHeaderBytes) ||
        uint64_t(info.st_size) > TSnapshot::MaxStreamedBytes + 128)
        return {};
    char header[IncomingSnapshotStageHeaderBytes];
    size_t readBytes = 0;
    while (readBytes < sizeof(header)) {
        const auto count = read(file.Fd, header + readBytes, sizeof(header) - readBytes);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return {};
        readBytes += size_t(count);
    }
    const std::string_view bytes(header, sizeof(header));
    if (bytes.substr(0, 8) != "MRFSTG01") return {};
    size_t offset = 8;
    TIncomingSnapshotStageRecord record;
    uint32_t jointFence = 0;
    if (!ReadStageU32(bytes, offset, record.ReceiverId) ||
        !ReadStageU32(bytes, offset, record.LeaderId) ||
        !ReadStageU32(bytes, offset, record.Version) ||
        !ReadStageU32(bytes, offset, record.Checksum) ||
        !ReadStageU64(bytes, offset, record.Term) ||
        !ReadStageU64(bytes, offset, record.Index) ||
        !ReadStageU64(bytes, offset, record.BoundaryTerm) ||
        !ReadStageU64(bytes, offset, record.Total) ||
        !ReadStageU64(bytes, offset, record.MetadataBytes) ||
        !ReadStageU64(bytes, offset, record.PayloadBytes) ||
        !ReadStageU64(bytes, offset, record.ReceivedBytes) ||
        !ReadStageU32(bytes, offset, jointFence) ||
        !ReadStageU64(bytes, offset, record.MetadataPrefixBytes) ||
        jointFence > 1 || record.MetadataPrefixBytes > record.MetadataBytes ||
        offset != IncomingSnapshotStageHeaderBytes ||
        uint64_t(info.st_size) != IncomingSnapshotStageHeaderBytes + record.MetadataPrefixBytes)
        return {};
    record.JointElectionFenceLeader = jointFence != 0;
    if (record.MetadataBytes > maxImageBytes ||
        record.PayloadBytes > maxImageBytes - record.MetadataBytes ||
        record.Total != record.MetadataBytes + record.PayloadBytes + 4 ||
        record.ReceivedBytes > record.Total ||
        record.MetadataPrefixBytes != std::min(record.ReceivedBytes, record.MetadataBytes))
        return {};
    return record;
}

bool ReadIncomingSnapshotMetadataPrefix(const std::string& directory, std::string_view nameSpace,
        uint32_t id, std::span<char> destination) {
    if (destination.empty()) return true;
    const auto path = IncomingSnapshotStagePath(directory, nameSpace, id, ".state");
    const auto fd = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return false;
    struct TFdGuard {
        int Fd;
        ~TFdGuard() { if (Fd >= 0) close(Fd); }
    } file{fd};
    struct stat info;
    if (fstat(file.Fd, &info) != 0 || !S_ISREG(info.st_mode) ||
        uint64_t(info.st_size) != IncomingSnapshotStageHeaderBytes + destination.size())
        return false;
    size_t readBytes = 0;
    while (readBytes < destination.size()) {
        const auto count = pread(file.Fd, destination.data() + readBytes,
            destination.size() - readBytes, off_t(IncomingSnapshotStageHeaderBytes + readBytes));
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return false;
        readBytes += size_t(count);
    }
    return true;
}

bool IncomingSnapshotPayloadHasSize(const std::string& directory, std::string_view nameSpace,
        uint32_t id, uint64_t size) {
    if (!size) return true;
    const auto path = IncomingSnapshotStagePath(directory, nameSpace, id, ".payload");
    const auto fd = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return false;
    struct TFdGuard {
        int Fd;
        ~TFdGuard() { if (Fd >= 0) close(Fd); }
    } file{fd};
    struct stat info;
    return fstat(file.Fd, &info) == 0 && S_ISREG(info.st_mode) &&
        info.st_size >= 0 && uint64_t(info.st_size) == size;
}

void RemoveIncomingSnapshotStage(const std::string& directory, std::string_view nameSpace,
        uint32_t id, bool keepPayload = false) noexcept {
    bool removed = false;
    for (const auto suffix : {".state.tmp", ".state", ".payload"}) {
        if (keepPayload && std::string_view(suffix) == ".payload") continue;
        removed |= unlink(IncomingSnapshotStagePath(directory, nameSpace, id, suffix).c_str()) == 0;
    }
    // Nothing removed, nothing to publish: callers probe on every tick (a
    // leader has no stage at all), and a directory sync each time cost two
    // fsyncs per transferred range. A stage that reappears after a crash is
    // still checked against the transfer identity before it is reused.
    if (!removed) return;
    const auto fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd >= 0) {
        (void)SyncStage(fd);
        close(fd);
    }
}
} // namespace
#endif

std::string TRaft::TLogLimits::SnapshotStagingDirectoryProblem(const std::string& directory) {
#ifdef __linux__
    struct stat info;
    if (stat(directory.c_str(), &info) != 0)
        return "cannot access " + directory + ": " + std::strerror(errno);
    if (!S_ISDIR(info.st_mode)) return directory + " is not a directory";
    const int fd = open(directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
    if (fd < 0) {
        const auto code = errno;
        return "cannot create an unnamed staging file (O_TMPFILE) in " + directory + ": " +
            std::strerror(code) + (code == EOPNOTSUPP || code == EISDIR
                ? "; its filesystem does not support O_TMPFILE (use ext4, xfs, btrfs or tmpfs)" : "");
    }
    close(fd);
    return {};
#else
    (void)directory;
    return "snapshot staging requires Linux";
#endif
}

class TRaft::TIncomingSnapshotFile final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    TIncomingSnapshotFile(const std::string& directory, size_t size)
        : SizeBytes(size) {
#ifdef __linux__
        Fd = open(directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
        if (Fd < 0) throw std::runtime_error("Cannot open anonymous snapshot staging file");
        if (ftruncate(Fd, off_t(SizeBytes)) == 0) {
            void* mapped = mmap(nullptr, SizeBytes, PROT_READ, MAP_SHARED, Fd, 0);
            if (mapped != MAP_FAILED && mapped) {
                Mapping = static_cast<const char*>(mapped);
                return;
            }
            if (!mapped) munmap(mapped, SizeBytes);
        }
        close(Fd);
        throw std::runtime_error("Cannot size or map snapshot staging file");
#else
        (void)directory;
        throw std::logic_error("Snapshot file staging requires Linux");
#endif
    }

#ifdef __linux__
    TIncomingSnapshotFile(const std::string& path, size_t size, bool existing)
        : SizeBytes(size) {
        Fd = open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK |
            (existing ? 0 : O_CREAT | O_EXCL), 0600);
        if (Fd < 0) throw std::runtime_error("Cannot open persistent snapshot staging file");
        struct stat info;
        if (fstat(Fd, &info) != 0 || !S_ISREG(info.st_mode) ||
            (existing ? uint64_t(info.st_size) != SizeBytes : ftruncate(Fd, off_t(SizeBytes)) != 0)) {
            close(Fd);
            Fd = -1;
            if (!existing) unlink(path.c_str());
            throw std::runtime_error("Invalid persistent snapshot staging file");
        }
        if (SizeBytes) {
            void* mapped = mmap(nullptr, SizeBytes, PROT_READ, MAP_SHARED, Fd, 0);
            if (mapped == MAP_FAILED || !mapped) {
                if (mapped && mapped != MAP_FAILED) munmap(mapped, SizeBytes);
                close(Fd);
                Fd = -1;
                if (!existing) unlink(path.c_str());
                throw std::runtime_error("Cannot map persistent snapshot staging file");
            }
            Mapping = static_cast<const char*>(mapped);
        }
    }
#endif

    ~TIncomingSnapshotFile() {
#ifdef __linux__
        if (Mapping) munmap(const_cast<char*>(Mapping), SizeBytes);
        close(Fd);
#endif
    }
    TIncomingSnapshotFile(const TIncomingSnapshotFile&) = delete;
    TIncomingSnapshotFile& operator=(const TIncomingSnapshotFile&) = delete;

    uint64_t Size() const override { return SizeBytes; }
    uint64_t HeapBytes() const override { return 0; }

    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        memcpy(destination.data(), Mapping + size_t(offset), count);
        return count;
    }

    const char* Data() const { return Mapping; }
#ifdef __linux__
    int FileDescriptor() const { return Fd; }
#endif

    void RetainStagingReservation(std::shared_ptr<void> reservation) noexcept {
        StagingReservation = std::move(reservation);
    }

    bool Write(size_t offset, std::string_view bytes) {
#ifdef __linux__
        while (!bytes.empty()) {
            const auto written = pwrite(Fd, bytes.data(), bytes.size(), off_t(offset));
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) return false;
            offset += size_t(written);
            bytes.remove_prefix(size_t(written));
        }
        return true;
#else
        (void)offset;
        (void)bytes;
        return false;
#endif
    }

    bool Sync() const {
#ifdef __linux__
        int result;
        do { result = fdatasync(Fd); } while (result < 0 && errno == EINTR);
        return result == 0;
#else
        return false;
#endif
    }

private:
    size_t SizeBytes;
    const char* Mapping = nullptr;
    // A source-backed installed snapshot keeps this staged file alive. Keep
    // its disk quota lease for the same lifetime, including outstanding pins.
    std::shared_ptr<void> StagingReservation;
#ifdef __linux__
    int Fd = -1;
#endif
};

// A received manifest-transfer payload after its image checksum verified:
// the staged file is the whole payload, never written again, and its CRC is
// known (ISnapshotDataChecksum, ISnapshotDataFile), so storage can link it
// rather than copy and hash it, and encoding need not read it back.
class TRaft::TVerifiedIncomingPayload final : public TSnapshotDataSource, public ISnapshotDataHeapUsage,
        public ISnapshotDataChecksum, public ISnapshotDataFile {
public:
    TVerifiedIncomingPayload(std::shared_ptr<const TIncomingSnapshotFile> file, uint32_t checksum)
        : File(std::move(file)), Crc(checksum) { }
    uint64_t Size() const override { return File->Size(); }
    uint64_t HeapBytes() const override { return File->HeapBytes(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        return File->Read(offset, destination);
    }
    uint32_t PayloadChecksum() const override { return Crc; }
    int FileDescriptor() const override {
#ifdef __linux__
        return File->FileDescriptor();
#else
        return -1;
#endif
    }
private:
    std::shared_ptr<const TIncomingSnapshotFile> File;
    uint32_t Crc;
};

class TRaft::TIncomingSnapshotMemoryPayload final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    explicit TIncomingSnapshotMemoryPayload(std::string bytes)
        : Bytes(std::move(bytes)) { }

    uint64_t Size() const override { return Bytes.size(); }
    uint64_t HeapBytes() const override { return Bytes.capacity(); }

    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes.size() || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes.size() - offset));
        memcpy(destination.data(), Bytes.data() + size_t(offset), count);
        return count;
    }

private:
    std::string Bytes;
};

void TDummyRsm::Validate(TMessageHolder<TCommandRequest> message) const {
    if (!message || message->Len < sizeof(TCommandRequest) ||
        (!(message->Flags & TCommandRequest::EWrite) && message->Len < sizeof(TCommandRequest) + sizeof(int64_t)))
        throw TMessageError("Invalid dummy RSM request");
}

TMessageHolder<TMessage> TDummyRsm::Read(TMessageHolder<TCommandRequest> message, uint64_t index)
{
    if (!message || message->Len < sizeof(TCommandRequest) + sizeof(int64_t))
        throw TMessageError("Missing log read index");
    int64_t readIndex;
    memcpy(&readIndex, message->Data, sizeof(readIndex));
    if (readIndex > 0 && readIndex <= Log.size()) {
        auto log = Log[readIndex-1];
        auto size = log->Len - sizeof(TLogEntry);
        auto mes = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + size);
        mes->Index = index;
        memcpy(mes->Data, log->Data, size);
        return mes;
    } else {
        return NewHoldedMessage<TCommandResponse>(TCommandResponse {.Index = index});
    }
}

TMessageHolder<TMessage> TDummyRsm::Write(TMessageHolder<TLogEntry> message, uint64_t index)
{
    if (LastAppliedIndex < index) {
        Log.emplace_back(std::move(message));
        LastAppliedIndex = index;
    }
    return {};
}

TMessageHolder<TLogEntry> TDummyRsm::Prepare(TMessageHolder<TCommandRequest> command)
{
    if (!command || command->Len < sizeof(TCommandRequest)) throw TMessageError("Short command");
    auto dataSize = command->Len - sizeof(TCommandRequest);
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry)+dataSize);
    memcpy(entry->Data, command->Data, dataSize);
    return entry;
}

TVolatileState& TVolatileState::SetElectionDue(ITimeSource::Time due) {
    ElectionDue = due;
    return *this;
}

TVolatileState& TVolatileState::Vote(uint32_t nodeId)
{
    Votes.insert(nodeId);
    return *this;
}

TVolatileState& TVolatileState::CommitAdvance(const std::vector<uint32_t>& voters, uint32_t self, const IState& state) {
    return CommitAdvance(TQuorum(voters), self, state);
}

TVolatileState& TVolatileState::CommitAdvance(const TQuorum& quorum, uint32_t self, const IState& state) {
    const auto quorumIndex = quorum.Value([&](uint32_t id) {
        auto match = MatchIndex.find(id);
        // The leader counts its own copy only once it would survive a crash.
        return id == self ? state.DurableIndex() : match == MatchIndex.end() ? uint64_t(0) : match->second;
    }, &Indices);
    const auto index = std::max(CommitIndex, quorumIndex);
    if (state.LogTerm(index) == state.CurrentTerm) CommitIndex = index;
    return *this;
}

TVolatileState& TVolatileState::SetNextIndex(uint32_t id, uint64_t nextIndex)
{
    NextIndex[id] = nextIndex;
    return *this;
}

TVolatileState& TVolatileState::SetMatchIndex(uint32_t id, uint64_t matchIndex)
{
    MatchIndex[id] = matchIndex;
    return *this;
}

TVolatileState& TVolatileState::SetHearbeatDue(uint32_t id, ITimeSource::Time heartbeatDue)
{
    HeartbeatDue[id] = heartbeatDue;
    return *this;
}

TVolatileState& TVolatileState::SetRpcDue(uint32_t id, ITimeSource::Time rpcDue)
{
    RpcDue[id] = rpcDue;
    return *this;
}

TVolatileState& TVolatileState::SetBatchSize(uint32_t id, int size)
{
    BatchSize[id] = size;
    return *this;
}

TVolatileState& TVolatileState::SetBackOff(uint32_t id, int size) {
    BackOff[id] = size;
    return *this;
}

TVolatileState& TVolatileState::SetLeaderId(uint32_t id) {
    LeaderId = id;
    return *this;
}

TVolatileState& TVolatileState::SetCommitIndex(uint64_t index)
{
    CommitIndex = index;
    return *this;
}

void TRaft::TLogLimits::ValidateTiming() const {
    // The upper bound keeps deadlines well inside the clock's range.
    constexpr std::chrono::milliseconds maximum = std::chrono::hours(24);
    for (const auto value : {ElectionTimeout, HeartbeatInterval, RpcTimeout,
            LeadershipTransferRetry, SnapshotTransferIdle, ConfigurationBarrierRefresh}) {
        if (value <= std::chrono::milliseconds::zero() || value > maximum)
            throw std::invalid_argument("Raft timing settings must be positive and at most 24 hours");
    }
    if (HeartbeatInterval >= ElectionTimeout)
        throw std::invalid_argument("Heartbeat interval must be shorter than the election timeout");
    if (PipelineHold < std::chrono::milliseconds::zero() || PipelineHold > maximum)
        throw std::invalid_argument("Pipeline hold must be between zero and 24 hours");
    if (SnapshotTransferIdle <= HeartbeatInterval)
        throw std::invalid_argument("Snapshot transfer idle limit must exceed the heartbeat interval");
    if (LeadershipExpiration <= HeartbeatInterval ||
        LeadershipExpiration > std::chrono::duration_cast<std::chrono::milliseconds>(
            ITimeSource::Time::duration::max()))
        throw std::invalid_argument("Leadership expiration must exceed the heartbeat interval");
    for (const auto& [id, priority] : ElectionPriority)
        if (!id || !priority || priority > 1000)
            throw std::invalid_argument("Election priorities must be between 1 and 1000");
}

TRaft::TRaft(std::shared_ptr<IState> state, int node, const TNodeDict& nodes,
        std::vector<uint32_t> learners)
    : TRaft(std::move(state), node, nodes, std::move(learners), TLogLimits{})
{}

TRaft::TRaft(std::shared_ptr<IState> state, int node, const TNodeDict& nodes,
        std::vector<uint32_t> learners, TLogLimits logLimits)
    : TRaft(std::move(state), node > 0 ? static_cast<uint32_t>(node) : uint32_t{0},
        nodes, std::move(learners), logLimits)
{}

TRaft::TRaft(std::shared_ptr<IState> state, uint32_t node, const TNodeDict& nodes,
        std::vector<uint32_t> learners)
    : TRaft(std::move(state), node, nodes, std::move(learners), TLogLimits{})
{}

TRaft::TRaft(std::shared_ptr<IState> state, uint32_t node, const TNodeDict& nodes,
        std::vector<uint32_t> learners, TLogLimits logLimits)
    : Id(node)
    , Nodes(nodes)
    , MinVotes(0) // derived from voting IDs after role validation
    , Npeers(nodes.size())
    , Nservers(0)
    , State(std::move(state))
    , LogLimits(logLimits)
    , SnapshotInstallBudget(LogLimits.SnapshotInstallBudget
        ? LogLimits.SnapshotInstallBudget
        : LogLimits.ProcessMemoryBudget
            ? std::make_shared<TSnapshotInstallBudget>(TSnapshotInstallBudget::DefaultMaxBytes,
                LogLimits.ProcessMemoryBudget)
            : TSnapshotInstallBudget::DefaultProcessBudget())
    , VolatileState(std::make_unique<TVolatileState>())
    , StateName(EState::FOLLOWER)
{
    auto processMemoryBudget = LogLimits.ProcessMemoryBudget;
    if (!processMemoryBudget)
        processMemoryBudget = SnapshotInstallBudget->ProcessMemoryBudget();
    if (!processMemoryBudget)
        processMemoryBudget = TProcessMemoryBudget::DefaultProcessBudget();
    if (auto snapshotRoot = SnapshotInstallBudget->ProcessMemoryBudget();
        snapshotRoot && snapshotRoot != processMemoryBudget)
        throw std::invalid_argument("Raft snapshot and transport budgets must share the process memory budget");
    if (!SnapshotInstallBudget->BindProcessMemoryBudget(processMemoryBudget))
        throw std::runtime_error("Existing snapshot reservations exceed the process memory budget");
    LogLimits.ProcessMemoryBudget = std::move(processMemoryBudget);
    if (!node || !State) throw std::invalid_argument("Raft requires a positive ID and state");
#ifndef __linux__
    if (!LogLimits.SnapshotStagingDirectory.empty())
        throw std::invalid_argument("Snapshot file staging requires Linux");
#endif
    if (LogLimits.SnapshotStagingDirectory.empty()) {
        if (!LogLimits.SnapshotStagingNamespace.empty())
            throw std::invalid_argument("Snapshot staging namespace requires a staging directory");
        if (LogLimits.SnapshotStagingBudget)
            throw std::invalid_argument("Snapshot staging budget requires a staging directory");
    } else {
        const auto& nameSpace = LogLimits.SnapshotStagingNamespace;
        if (!TLogLimits::IsValidSnapshotStagingNamespace(nameSpace))
            throw std::invalid_argument("Snapshot staging requires a stable 1-64 character namespace");
        if (!LogLimits.SnapshotStagingBudget) {
            LogLimits.SnapshotStagingBudget = TSnapshotInstallBudget::DefaultStagingBudget();
        } else if (LogLimits.SnapshotStagingBudget == SnapshotInstallBudget) {
            throw std::invalid_argument("Snapshot staging and heap budgets must be separate");
        }
    }
    if (!LogLimits.MaxSnapshotImageBytes ||
        LogLimits.MaxSnapshotImageBytes > TSnapshot::MaxStreamedBytes)
        throw std::invalid_argument("Raft snapshot image limit must be positive and within the format maximum");
    if (LogLimits.MaxLargeSnapshotImageBytes) {
        if (LogLimits.MaxLargeSnapshotImageBytes <= TSnapshot::MaxStreamedBytes ||
            LogLimits.MaxLargeSnapshotImageBytes > TSnapshot::MaxLargeBytes)
            throw std::invalid_argument(
                "Large snapshot image limit must exceed the streamed maximum and stay within the large maximum");
        if (LogLimits.SnapshotStagingDirectory.empty())
            throw std::invalid_argument("Large snapshot images require a snapshot staging directory");
        const auto* largeState = dynamic_cast<const ILargeSnapshotState*>(State.get());
        if (!largeState || !largeState->SupportsLargeSnapshots())
            throw std::invalid_argument("Large snapshot images require a file-backed state (TDurableState)");
    }
    if (!LogLimits.MaxUncommittedBytes || !LogLimits.MaxUncommittedEntries ||
        LogLimits.ReservedControlBytes < sizeof(TLogEntry) || !LogLimits.ReservedControlEntries ||
        LogLimits.ReservedControlBytes > LogLimits.MaxUncommittedBytes ||
        LogLimits.ReservedControlEntries > LogLimits.MaxUncommittedEntries)
        throw std::invalid_argument("Raft uncommitted-log limits must be positive");
    // Half the pending-request record, so heartbeats and read probes still fit.
    if (!LogLimits.MaxInflightAppends || !LogLimits.MaxInflightAppendBytes ||
        LogLimits.MaxInflightAppends > TVolatileState::MaxPendingAppendRpcs / 2)
        throw std::invalid_argument("Raft in-flight AppendEntries limits must be between 1 and 128");
    LogLimits.ValidateTiming();
    // Equal seeds make simultaneously started voters campaign in lockstep.
    // An odd multiplier gives every nonzero node ID a distinct stream.
    Seed = Id * 0x9e3779b9u;
    for (const auto& [id, peer] : Nodes) {
        if (id == 0 || id == Id || !peer)
            throw std::invalid_argument("Invalid Raft peer configuration");
        VolatileState->NextIndex[id] = 1;
    }
    Learners = std::move(learners);
    std::sort(Learners.begin(), Learners.end());
    uint32_t previous = 0;
    for (auto id : Learners) {
        if (id <= previous || (id != Id && !Nodes.contains(id)))
            throw std::invalid_argument("Invalid or duplicate learner ID");
        previous = id;
    }
    if (!std::binary_search(Learners.begin(), Learners.end(), Id)) InitialVoters.push_back(Id);
    for (const auto& [id, _] : Nodes)
        if (!std::binary_search(Learners.begin(), Learners.end(), id)) InitialVoters.push_back(id);
    std::sort(InitialVoters.begin(), InitialVoters.end());
    if (!State->CurrentTerm) throw std::invalid_argument("Stored Raft term must be positive");
    if (!Learners.empty() && !State->SupportsVoterBinding())
        throw std::invalid_argument("Learners require voter-binding-capable storage");
    const auto bound = State->GetBoundVoters();
    if (State->SnapshotIndex > State->LastLogIndex || State->LastLogIndex > uint64_t(INT64_MAX) ||
        State->CommitIndex > State->LastLogIndex)
        throw std::invalid_argument("Invalid retained log bounds");
    const bool commitFloorAdded = State->CommitIndex < State->SnapshotIndex;
    const auto snapshot = State->GetSnapshot();
    if (snapshot) {
        ValidateSnapshot(*snapshot);
        if (snapshot->HeapReservation) {
            if (snapshot->HeapReservationBudget != SnapshotInstallBudget)
                throw std::invalid_argument("Stored snapshot is charged to a different heap budget");
        } else {
            const auto heapBytes = snapshot->HeapBytes();
            auto reservation = SnapshotInstallBudget->TryReserve(heapBytes);
            if (heapBytes && !reservation)
                throw std::runtime_error("Stored snapshot exceeds the available heap budget");
            snapshot->HeapReservation = std::move(reservation);
        }
        snapshot->HeapReservationBudget = SnapshotInstallBudget;
    }
    bool hasConfigurationHistory = snapshot && snapshot->HasConfigurationMetadata();
    const bool durableBinding = State->SupportsVoterBinding() && State->SupportsCommitIndexPersistence();
    if (durableBinding && !bound.empty() && !hasConfigurationHistory) {
        for (uint64_t index = State->SnapshotIndex + 1; index <= State->LastLogIndex; ++index) {
            if (State->RetainedLogFlags(index) & TLogEntry::EConfiguration) {
                hasConfigurationHistory = true;
                break;
            }
        }
    }
    if (durableBinding && !bound.empty() && hasConfigurationHistory) {
        // The durable binding is the trusted original voter set. After a
        // committed membership change, removed original voters need not remain
        // configured as replication endpoints on restart.
        ValidateFixedVoters(bound);
        InitialVoters = bound;
    }
    ValidateFixedVoters(InitialVoters);
    Voters = InitialVoters;
    VotingQuorum.emplace(Voters);
    Nservers = Voters.size(); MinVotes = Nservers / 2 + 1;
    if (snapshot) {
        if (snapshot->HasConfigurationMetadata() && bound != InitialVoters)
            throw std::invalid_argument("Configuration snapshot requires the existing voter binding");
        if (snapshot->Index != State->SnapshotIndex || snapshot->Term != State->SnapshotTerm ||
            snapshot->Term > State->CurrentTerm ||
            (snapshot->Voters != InitialVoters && !snapshot->HasConfigurationMetadata()) ||
            State->LastLogTerm < State->SnapshotTerm || State->LastLogTerm > State->CurrentTerm ||
            (State->LastLogIndex == State->SnapshotIndex && State->LastLogTerm != State->SnapshotTerm))
            throw std::invalid_argument("Compacted state snapshot boundary mismatch");
    } else if (State->SnapshotIndex || State->SnapshotTerm) {
        throw std::invalid_argument("Compacted state is missing its snapshot");
    }
    if (State->HasUnboundRecoveredState() && !snapshot)
        throw std::invalid_argument("Recovered durable state requires voter proof before Raft startup");
    auto previousTerm = State->SnapshotTerm;
    for (uint64_t index = State->SnapshotIndex + 1; index <= State->LastLogIndex; ++index) {
        const auto term = State->RetainedLogTerm(index);
        if (!term || term < previousTerm || term > State->CurrentTerm)
            throw std::invalid_argument("Invalid retained log term sequence");
        previousTerm = term;
    }
    if (previousTerm != State->LastLogTerm)
        throw std::invalid_argument("Retained log last term mismatch");
    const bool fresh = State->CurrentTerm == 1 && !State->VotedFor && !State->LastLogIndex;
    if (!bound.empty()) {
        if (bound != InitialVoters)
            throw std::invalid_argument("Persisted voter configuration differs from the configured peers");
    }
    const bool bindInitialVoters = bound.empty() && State->SupportsVoterBinding() &&
        (fresh || snapshot || !Learners.empty());
    const auto baseline = snapshot && snapshot->StableConfiguration
        ? TConfigurationHistory::FromStableSnapshot(*snapshot)
        : snapshot && snapshot->IsJoint()
            ? TConfigurationHistory::FromJointSnapshot(*snapshot)
            : TConfigurationHistory::Stable(InitialVoters, 0, 0, State->SnapshotIndex, State->SnapshotTerm);
    ConfigurationBaseline = baseline;
    RefreshConfiguration(std::max(State->CommitIndex, State->SnapshotIndex));
    const bool hasRetainedConfiguration = Configuration->Latest.ConfigurationIndex() > baseline.ConfigurationIndex();
    if (hasRetainedConfiguration && (!State->SupportsVoterBinding() || bound.empty() ||
        !State->SupportsCommitIndexPersistence()))
        throw std::invalid_argument("Retained membership changes require bound voters and a persisted commit index");
    // A node votes for any up-to-date candidate (see OnRequestVote), which may
    // be a voter only in a configuration this node has not received yet
    // (randomized simulation, seeds 439 and 1757). The vote must still name
    // this node, a configured peer, or a voter the retained history names.
    // Learners vote too, so a learner store may hold a vote.
    const bool voteWasCastForKnownNode = State->VotedFor &&
        (State->VotedFor == Id || Nodes.contains(State->VotedFor) ||
            std::binary_search(InitialVoters.begin(), InitialVoters.end(), State->VotedFor) ||
            ConfigurationHistoryContainsVoter(Configuration->Committed, State->VotedFor) ||
            ConfigurationHistoryContainsVoter(Configuration->Latest, State->VotedFor));
    if (State->VotedFor && !voteWasCastForKnownNode)
        throw std::invalid_argument("Stored vote is outside the validated membership history");
    if (bindInitialVoters) State->BindVoters(InitialVoters);
    if (commitFloorAdded) {
        State->CommitIndex = State->SnapshotIndex;
        State->Commit();
    }
    VolatileState->CommitIndex = State->CommitIndex;
    RebuildUncommittedLogUsage();
    State->MarkRaftStarted();
}

void TRaft::RefreshConfiguration(uint64_t commitIndex) {
    if (!ConfigurationBaseline)
        throw std::logic_error("Missing trusted configuration baseline");
    auto scan = ScanConfigurationHistory(*State, *ConfigurationBaseline, commitIndex);

    // Elections and commits use the latest configuration in the log,
    // committed or not (Raft paper, section 6). A stable successor of a
    // committed joint entry therefore takes effect once it is appended:
    // keeping the joint quorum until it commits could leave the remaining
    // voters needing a removed node's vote, which a longer log lets it
    // refuse (randomized simulation, seed 1164). Truncating an uncommitted
    // entry restores the quorum of the surviving log.
    const TConfigurationHistory* quorumConfiguration = &scan.Latest;

    std::vector<uint32_t> voters = quorumConfiguration->OldVoters();
    std::optional<TQuorum> quorum;
    int minVotes = 0;
    if (quorumConfiguration->IsJoint()) {
        voters.insert(voters.end(), quorumConfiguration->NewVoters().begin(),
            quorumConfiguration->NewVoters().end());
        std::sort(voters.begin(), voters.end());
        voters.erase(std::unique(voters.begin(), voters.end()), voters.end());
        quorum.emplace(quorumConfiguration->OldVoters(), quorumConfiguration->NewVoters());
        minVotes = std::max(int(quorumConfiguration->OldVoters().size() / 2 + 1),
            int(quorumConfiguration->NewVoters().size() / 2 + 1));
    } else {
        quorum.emplace(quorumConfiguration->OldVoters());
        minVotes = int(quorumConfiguration->OldVoters().size() / 2 + 1);
    }
    std::vector<uint32_t> missingTargets;
    for (auto id : voters)
        if (id != Id && !Nodes.contains(id)) missingTargets.push_back(id);
    if (!missingTargets.empty()) throw TMissingReplicationTargets(std::move(missingTargets));

    std::vector<uint32_t> learners;
    if (!std::binary_search(voters.begin(), voters.end(), Id)) learners.push_back(Id);
    for (const auto& [id, _] : Nodes)
        if (!std::binary_search(voters.begin(), voters.end(), id)) learners.push_back(id);
    std::sort(learners.begin(), learners.end());

    Voters.swap(voters);
    Learners.swap(learners);
    VotingQuorum.swap(quorum);
    MinVotes = minVotes;
    Nservers = int(Voters.size());
    for (auto it = VolatileState->QuorumResponseTime.begin(); it != VolatileState->QuorumResponseTime.end();) {
        if (!std::binary_search(Voters.begin(), Voters.end(), it->first))
            it = VolatileState->QuorumResponseTime.erase(it);
        else
            ++it;
    }
    if (IncomingSnapshot) IncomingSnapshot->ValidatedMetadata.reset();
    Configuration = std::move(scan);
    const auto& baseline = *ConfigurationBaseline;
    const auto& latest = Configuration->Latest;
    ConfigurationScanRequired = baseline.ConfigurationIndex() != latest.ConfigurationIndex() ||
        baseline.ConfigurationTerm() != latest.ConfigurationTerm() || baseline.IsJoint() != latest.IsJoint() ||
        baseline.OldVoters() != latest.OldVoters() || baseline.NewVoters() != latest.NewVoters();

    if (!IsVoter(Id)) {
        VolatileState->Votes.clear();
        VolatileState->PreVoting = false;
        VolatileState->PreVoteTerm = 0;
        if (StateName == EState::CANDIDATE || StateName == EState::LEADER) {
            // A leader keeps no leader-contact deadline. Like the other
            // step-downs, start without one so this node can answer the
            // remaining voters' elections (see OnRequestVote).
            if (StateName == EState::LEADER) VolatileState->LeaderContactDue = LastRaftTime;
            StateName = EState::FOLLOWER;
            VolatileState->LeaderId = 0;
        }
    }
}

// Any node votes for an up-to-date candidate, whatever its own role
// (Raft dissertation, section 4.1). Its configuration may be stale: a voter
// removed by a stable entry the others have not yet committed is still needed
// by their joint-quorum elections (randomized simulation, seed 81), and a
// voter added by a joint entry it has not yet received is needed by
// candidates that have it (seed 443). Safety does not rest on the voter's
// role: a candidate counts only the votes of its own configuration's voters,
// each node grants at most one vote per term and only to a log at least as
// up to date as its own, and learners never campaign.
void TRaft::OnRequestVote(ITimeSource::Time now, TMessageHolder<TRequestVoteRequest> message) {
    if (message->Term < State->CurrentTerm) {
        auto reply = NewHoldedMessage(
            TMessageEx {.Src = Id, .Dst = message->Src, .Term = State->CurrentTerm},
            TRequestVoteResponse {.VoteGranted = false});
        (void)Nodes[reply->Dst]->TrySend(std::move(reply));
    } else if (message->Term == State->CurrentTerm) {
        bool accept = false;
        if (State->VotedFor == 0 || State->VotedFor == message->CandidateId) {
            if (message->LastLogTerm > State->LogTerm()) {
                accept = true;
            } else if (message->LastLogTerm == State->LogTerm() && message->LastLogIndex >= State->LastLogIndex) {
                accept = true;
            }
        }

        auto reply = NewHoldedMessage(
            TMessageEx {.Src = Id, .Dst = message->Src, .Term = State->CurrentTerm},
            TRequestVoteResponse {.VoteGranted = accept});

        if (accept) {
            VolatileState->ElectionDue = MakeElection(now);
            State->VotedFor = message->CandidateId;
            State->Commit();
            // A grant promises this vote: only once it survives a crash.
            SendWhenDurable(reply->Dst, std::move(reply));
            return;
        }

        (void)Nodes[reply->Dst]->TrySend(std::move(reply));
    }
}

void TRaft::OnRequestVote(TMessageHolder<TRequestVoteResponse> message) {
    if (!VolatileState->PreVoting && message->VoteGranted && message->Term == State->CurrentTerm) {
        (*VolatileState)
            .Vote(message->Src)
            .SetRpcDue(message->Src, ITimeSource::Max);
    }
}

void TRaft::OnPreVote(ITimeSource::Time now, TMessageHolder<TPreVoteRequest> message) {
    bool accept = false;
    if (State->CurrentTerm != UINT64_MAX &&
        message->ProspectiveTerm > State->CurrentTerm && VolatileState->LeaderContactDue <= now) {
        accept = message->LastLogTerm > State->LogTerm();
        if (message->LastLogTerm == State->LogTerm())
            accept = message->LastLogIndex >= State->LastLogIndex;
    }
    (void)Nodes.at(message->Src)->TrySend(NewHoldedMessage(
        TMessageEx{.Src = Id, .Dst = message->Src, .Term = State->CurrentTerm, .Seqno = message->Seqno},
        TPreVoteResponse{.ProspectiveTerm = message->ProspectiveTerm, .VoteGranted = uint32_t(accept)}));
}

void TRaft::OnPreVote(TMessageHolder<TPreVoteResponse> message) {
    if (VolatileState->PreVoting && message->VoteGranted &&
        message->ProspectiveTerm == VolatileState->PreVoteTerm &&
        message->Seqno == VolatileState->PreVoteSeqno) {
        (*VolatileState)
            .Vote(message->Src)
            .SetRpcDue(message->Src, ITimeSource::Max);
    }
}

uint64_t TRaft::LocalSnapshotSizeLimit() const {
    // In large-image mode images are staged in files, so the manifest
    // receive limit (bounded by the staging budget) is what this node can
    // install. Barriers certifying more than MaxStreamedBytes rely on it.
    if (LogLimits.MaxLargeSnapshotImageBytes) return LocalSnapshotReceiveLimit(true);
    auto heapLimit = SnapshotInstallBudget->LimitBytes();
    if (const auto processBudget = SnapshotInstallBudget->ProcessMemoryBudget())
        heapLimit = std::min(heapLimit,
            processBudget->LimitBytes(EProcessMemoryCategory::SnapshotHeap));
    auto limit = std::min<uint64_t>(LogLimits.MaxSnapshotImageBytes, heapLimit);
    if (!LogLimits.SnapshotStagingDirectory.empty()) {
        const auto stagingLimit = LogLimits.SnapshotStagingBudget
            ? LogLimits.SnapshotStagingBudget->LimitBytes() : heapLimit;
        limit = std::min(limit, stagingLimit);
    }
    return limit;
}

uint64_t TRaft::LocalSnapshotReceiveLimit(bool splitManifest) const {
    auto heapLimit = SnapshotInstallBudget->LimitBytes();
    if (const auto processBudget = SnapshotInstallBudget->ProcessMemoryBudget())
        heapLimit = std::min(heapLimit,
            processBudget->LimitBytes(EProcessMemoryCategory::SnapshotHeap));
    const auto application = SnapshotApplication.lock();
    const bool sourceBackedInstall = application &&
        (dynamic_cast<IStreamingSnapshotInstallRsm*>(application.get()) ||
         dynamic_cast<IIdempotentRsm*>(application.get()));
    const auto formatLimit = splitManifest ? SnapshotImageCeiling() : uint64_t(TSnapshot::MaxBytes);
    // Large-image mode raises the limit for manifest transfers only; a
    // whole-image transfer is held in memory.
    const auto imageLimit = std::min<uint64_t>(splitManifest
        ? std::max(LogLimits.MaxSnapshotImageBytes, LogLimits.MaxLargeSnapshotImageBytes)
        : LogLimits.MaxSnapshotImageBytes, formatLimit);
    if (LogLimits.SnapshotStagingDirectory.empty()) {
        auto limit = std::min<uint64_t>(imageLimit, heapLimit);
        // A split transfer keeps its received payload alive while a legacy RSM
        // validates or loads a materialized copy. Reserve room for both at
        // admission, otherwise the final range can be accepted but can never
        // complete under the same heap budget.
        if (splitManifest && !sourceBackedInstall)
            limit = std::min(limit, heapLimit / 2);
        return limit;
    }

    const auto stagingLimit = LogLimits.SnapshotStagingBudget
        ? LogLimits.SnapshotStagingBudget->LimitBytes() : heapLimit;
    if (!sourceBackedInstall)
        return std::min<uint64_t>(imageLimit, std::min(heapLimit, stagingLimit));
    if (!splitManifest)
        return std::min<uint64_t>(imageLimit, stagingLimit);
    const auto combinedLimit = stagingLimit >= imageLimit - std::min(heapLimit, imageLimit)
        ? imageLimit : heapLimit + stagingLimit;
    return std::min<uint64_t>(imageLimit, combinedLimit);
}

uint64_t TRaft::PeerRouteSnapshotLimit(uint32_t peer) const {
    const auto node = Nodes.find(peer);
    if (node == Nodes.end() || !node->second) return TSnapshot::MaxBytes;
    const auto* transfer = dynamic_cast<const ISnapshotTransferResumeNode*>(node->second.get());
    if (transfer && transfer->SnapshotTransferCapabilitiesPending()) return TSnapshot::MaxLargeBytes;
    if (!node->second->SupportsSnapshotTransferManifest()) return TSnapshot::MaxBytes;
    return transfer && transfer->SupportsSnapshotTransferLarge()
        ? TSnapshot::MaxLargeBytes : uint64_t(TSnapshot::MaxStreamedBytes);
}

bool TRaft::ManifestRouteTo(uint32_t leader) {
    const auto node = Nodes.find(leader);
    if (node == Nodes.end() || !node->second) return false;
    const auto* transfer = dynamic_cast<const ISnapshotTransferResumeNode*>(node->second.get());
    if (transfer && transfer->SnapshotTransferCapabilitiesPending()) {
        // Renegotiating, typically after a reconnect: advertise what the
        // route last negotiated, not the legacy limit. A follower that went
        // down mid-negotiation would otherwise leave the legacy limit in the
        // leader's compaction certificate.
        const auto known = NegotiatedManifestRoutes.find(leader);
        return known != NegotiatedManifestRoutes.end() && known->second;
    }
    const bool manifest = node->second->SupportsSnapshotTransferManifest();
    NegotiatedManifestRoutes[leader] = manifest;
    return manifest;
}

void TRaft::OnAppendEntries(ITimeSource::Time now, TMessageHolder<TAppendEntriesRequest> message) {
    if (message->Term < State->CurrentTerm) {
        // Seqno restarts with the sender, so the answer to an older term
        // carries only the term: its Seqno could match an RPC of the sender's
        // next run, in this node's term (upstream 6d3e69c).
        auto reply = NewHoldedMessage(
            TMessageEx {
                .Src = Id,
                .Dst = message->Src,
                .Term = State->CurrentTerm,
            },
            TAppendEntriesResponse {
                .MatchIndex = 0,
                .Success = false,
                .Padding = LocalAppendCapabilityBits(*State, LocalIdempotentLogSupport,
                    LocalApplicationSnapshotInstallSupport, LocalSnapshotSizeLimit()),
            });
        (void)Nodes[reply->Dst]->TrySend(std::move(reply));
        return;
    }

    assert(message->Term == State->CurrentTerm);
    auto& watch = VolatileState->AnswerWatch;
    if (watch.Term != message->Term || watch.Leader != message->LeaderId)
        watch = {.Term = message->Term, .Leader = message->LeaderId};
    // A leader that heard the acknowledgement sends from at or past it. One
    // that resends from below for long is not hearing this node. Until the
    // acknowledged entries are durable the answer is still held here
    // (SendWhenDurable), so a slow disk does not count.
    if (message->PrevLogIndex >= watch.AnsweredIndex) watch.BehindSince = ITimeSource::Max;
    else if (watch.BehindSince == ITimeSource::Max && State->DurableIndex() >= watch.AnsweredIndex)
        watch.BehindSince = now;
    VolatileState->LeadershipTransfer.reset();

    uint64_t matchIndex = 0;
    uint64_t commitIndex = VolatileState->CommitIndex;
    bool success = false;
    bool configurationTouched = false;
    bool supportsIncomingEntries = true;
    for (uint32_t i = 0; i < message.PayloadSize; ++i) {
        auto entry = message.Payload[i].Cast<TLogEntry>();
        if (entry->Flags == TLogEntry::EIdempotent) {
            (void)DecodeIdempotentLogEntry(entry);
            if (!LocalIdempotentLogSupport) supportsIncomingEntries = false;
        } else if (entry->Flags == TLogEntry::EIdempotencyControl) {
            (void)DecodeIdempotencyControlLogEntry(entry);
            if (!LocalIdempotentLogSupport) supportsIncomingEntries = false;
        }
    }
    if (message->PrevLogIndex >= State->SnapshotIndex && (message->PrevLogIndex == 0 ||
        (message->PrevLogIndex <= State->LastLogIndex
            && State->LogTerm(message->PrevLogIndex) == message->PrevLogTerm)))
    {
        uint64_t conflictIndex = 0;
        auto index = message->PrevLogIndex;
        for (uint32_t i = 0; i < message.PayloadSize; ++i) {
            ++index;
            const auto entry = message.Payload[i].Cast<TLogEntry>();
            if (State->LogTerm(index) != entry->Term) {
                conflictIndex = index;
                break;
            }
        }

        const auto requestLastIndex = message->PrevLogIndex + message.PayloadSize;
        const auto commitFloor = std::max(State->CommitIndex, VolatileState->CommitIndex);
        const auto batchCommitIndex = std::max(commitFloor,
            std::min(AppendLeaderCommitIndex(message->LeaderCommit), requestLastIndex));
        bool fits = supportsIncomingEntries;
        bool overCapacity = false;
        if (conflictIndex) {
            // Refuse a conflicting leader suffix at or below a commit boundary
            // before touching storage. Storage removal methods also guard this,
            // but a protocol rejection is the correct response to stale input.
            if (conflictIndex <= commitFloor) {
                fits = false;
            } else {
                auto retainedBytes = UncommittedLogBytes;
                auto retainedEntries = UncommittedLog.size();
                for (auto it = UncommittedLog.rbegin(); it != UncommittedLog.rend() &&
                        it->Index >= conflictIndex; ++it) {
                    retainedBytes -= it->Bytes;
                    --retainedEntries;
                }
                // Count only entries that will still be uncommitted after this
                // batch publishes its replacement suffix and commit boundary.
                for (const auto& entry : UncommittedLog) {
                    if (entry.Index >= conflictIndex || entry.Index > batchCommitIndex) break;
                    retainedBytes -= entry.Bytes;
                    --retainedEntries;
                }
                const auto firstUncommittedOffset =
                    std::max(batchCommitIndex, conflictIndex - 1) - message->PrevLogIndex;
                uint64_t incomingBytes = 0;
                for (auto i = firstUncommittedOffset; i < message.PayloadSize; ++i)
                    incomingBytes += message.Payload[i].Cast<TLogEntry>()->Len;
                const auto incomingEntries = size_t(message.PayloadSize - firstUncommittedOffset);
                fits = supportsIncomingEntries && retainedBytes <= LogLimits.MaxUncommittedBytes &&
                    incomingBytes <= LogLimits.MaxUncommittedBytes - retainedBytes &&
                    retainedEntries <= LogLimits.MaxUncommittedEntries &&
                    incomingEntries <= LogLimits.MaxUncommittedEntries - retainedEntries;
                overCapacity = supportsIncomingEntries && !fits;
            }
        }

        // The log matched, so name the last matching entry. Without it the
        // leader would treat a full follower as diverged and back up.
        if (overCapacity) matchIndex = conflictIndex - 1;
        // Any other refusal also names the matching prefix, so a failure
        // reporting 0 always means the log did not match at PrevLogIndex. The
        // leader reads that as lost entries when it had already matched there.
        if (!fits && !matchIndex) matchIndex = message->PrevLogIndex;

        if (fits) {
            success = true;
            index = message->PrevLogIndex;
            std::vector<TMessageHolder<TLogEntry>> appendBatch;
            for (uint32_t i = 0; i < message.PayloadSize; ++i) {
                auto& data = message.Payload[i];
                auto entry = data.Cast<TLogEntry>();
                ++index;
                // Once the first term mismatch is found, the entire remaining
                // leader suffix replaces the local suffix, even where later
                // terms happen to match old entries.
                if (conflictIndex && index >= conflictIndex) {
                    if (Configuration && index <= Configuration->Latest.ConfigurationIndex())
                        configurationTouched = true;
                    appendBatch.push_back(entry);
                    if (entry->Flags & TLogEntry::EConfiguration) configurationTouched = true;
                }
            }

            if (!appendBatch.empty()) {
                State->ReplaceSuffixAndAppendBatch(conflictIndex, appendBatch, batchCommitIndex);
                RemoveUncommittedLogSuffix(conflictIndex);
                PruneCommittedLogUsage(batchCommitIndex);
                const auto firstAppendedIndex = State->LastLogIndex - appendBatch.size() + 1;
                for (size_t i = 0; i < appendBatch.size(); ++i) {
                    const auto appendedIndex = firstAppendedIndex + i;
                    if (appendedIndex > batchCommitIndex)
                        RecordUncommittedLogEntry(appendedIndex, appendBatch[i]->Len);
                }
            }

            matchIndex = index;
            watch.AnsweredIndex = std::max(watch.AnsweredIndex, matchIndex);
            // Never acknowledge entries which are only staged, for example by
            // this replica's earlier leadership.
            if (State->DurableIndex() < matchIndex) State->Flush();
            commitIndex = std::max(commitIndex,
                std::min(AppendLeaderCommitIndex(message->LeaderCommit), matchIndex));
        }
    }

    if (!success && message->PrevLogIndex < State->SnapshotIndex) matchIndex = State->SnapshotIndex;
    const bool supportsSnapshotManifest = ManifestRouteTo(message->Src);
    auto reply = NewHoldedMessage(
        TMessageEx {.Src = Id, .Dst = message->Src, .Term = State->CurrentTerm, .Seqno = message->Seqno},
        TAppendEntriesResponse {
            .MatchIndex = matchIndex,
            .Success = success,
            .Padding = LocalAppendCapabilityBits(*State, LocalIdempotentLogSupport,
                LocalApplicationSnapshotInstallSupport, LocalSnapshotReceiveLimit(supportsSnapshotManifest)),
        });

    AdvanceCommitIndex(commitIndex);
    if (configurationTouched) RefreshConfiguration(VolatileState->CommitIndex);
    (*VolatileState)
        .SetLeaderId(message->LeaderId)
        .SetElectionDue(MakeElection(now));
    VolatileState->LeaderContactDue = LeaderContactDeadline(now);

    VolatileState->PreVoting = false;
    VolatileState->PreVoteTerm = 0;
    VolatileState->Votes.clear();
    Become(EState::FOLLOWER);
    // A success counts toward the leader's commit quorum: only once the
    // entries survive a crash. A failure promises nothing, but it must not
    // overtake held successes: the leader would rewind for it, then drop
    // those successes as stale and resend what they acknowledged.
    if (success) SendWhenDurable(reply->Dst, std::move(reply));
    else SendAfterHeld(reply->Dst, std::move(reply));
}

void TRaft::OnAppendEntries(ITimeSource::Time now, TMessageHolder<TAppendEntriesResponse> message) {
    if (message->Term != State->CurrentTerm) {
        return;
    }

    auto nodeId = message->Src;
    if (!Nodes.contains(nodeId)) return;
    auto pending = VolatileState->PendingAppendRpcs.find(nodeId);
    if (pending == VolatileState->PendingAppendRpcs.end()) return;
    auto& requests = pending->second;
    auto request = std::find_if(requests.begin(), requests.end(), [&](const auto& rpc) {
        return rpc.Seqno == message->Seqno;
    });
    if (request == requests.end() ||
        (message->Success && message->MatchIndex != request->LastIndex)) return;
    RecordLeadershipResponse(now, nodeId);
    // Any answer in this term, success or not, comes after the follower took
    // the request as leader contact (OnAppendEntries), so it refuses
    // pre-votes until one election timeout after it received it.
    if (LogLimits.LeaderLease && IsVoter(nodeId)) {
        auto& sent = VolatileState->LeaseAckSent[nodeId];
        sent = std::max(sent, request->SentAt);
    }
    auto& capabilities = VolatileState->PeerCapabilities[nodeId];
    if (message->Seqno >= capabilities.AppendAckSeqno) {
        capabilities.AppendAckSeqno = message->Seqno;
        capabilities.Term = message->Term;
        capabilities.MaxSnapshotBytes = TAppendEntriesResponse::DecodeSnapshotMaxBytesOrLegacy(
            message->Padding, TSnapshot::LegacyMaxBytes);
        capabilities.ConfigurationBarrier =
            message->Padding & TAppendEntriesResponse::SupportsConfigurationBarrier;
        capabilities.SnapshotLineage =
            message->Padding & TAppendEntriesResponse::SupportsSnapshotLineage;
        capabilities.SnapshotHistory256 =
            message->Padding & TAppendEntriesResponse::SupportsSnapshotHistory256;
        capabilities.SnapshotHistory1024 =
            message->Padding & TAppendEntriesResponse::SupportsSnapshotHistory1024;
        capabilities.SnapshotHistory32 =
            message->Padding & TAppendEntriesResponse::SupportsSnapshotHistory32;
        capabilities.InstallSnapshot =
            message->Padding & TAppendEntriesResponse::SupportsInstallSnapshot;
        capabilities.ApplicationSnapshotInstall =
            message->Padding & TAppendEntriesResponse::SupportsApplicationSnapshotInstall;
        capabilities.JointConsensus =
            message->Padding & TAppendEntriesResponse::SupportsJointConsensus;
        capabilities.JointElectionFence =
            message->Padding & TAppendEntriesResponse::SupportsJointElectionFence;
        capabilities.IdempotentLogEntries =
            message->Padding & TAppendEntriesResponse::SupportsIdempotentLogEntries;
        capabilities.IdempotencyControlEntries =
            message->Padding & TAppendEntriesResponse::SupportsIdempotencyControlEntries;
        capabilities.MembershipTargets =
            message->Padding & TAppendEntriesResponse::SupportsMembershipTargets;
        capabilities.Refreshing = false;
    }
    const auto acknowledgedLeaderCommit = request->LeaderCommit;
    const auto requestPrevIndex = request->PrevIndex;
    // A follower keeps what it acknowledged (stable storage), so a failed log
    // check at or below MatchIndex answers its log from before that
    // acknowledgement, reordered behind it: it changes nothing (upstream
    // 6d3e69c). A node that lost its storage must not rejoin under its ID
    // (docs/durable-state.md, "Lost storage").
    if (!message->Success && !message->MatchIndex && VolatileState->MatchIndex[nodeId] &&
        requestPrevIndex <= VolatileState->MatchIndex[nodeId]) return;
    // A newer response supersedes older RPCs. Reordered/duplicate failures
    // must not undo progress or repeatedly increase backoff.
    requests.erase(requests.begin(), std::next(request));
    if (message->Success) {
        if (message->Seqno > 0 && message->Seqno <= VolatileState->LastSentSeqno[nodeId]) {
            auto& acknowledged = VolatileState->ReadAckSeqno[nodeId];
            acknowledged = std::max(acknowledged, message->Seqno);
        }
        auto matchIndex = std::max(VolatileState->MatchIndex[nodeId], message->MatchIndex);
        auto commitAckIndex = std::max(VolatileState->CommitAckIndex[nodeId],
            std::min(acknowledgedLeaderCommit, message->MatchIndex));
        // In the Replicate state NextIndex is past the batches still in
        // flight; a success for an earlier one must not rewind it.
        const bool replicating = VolatileState->Replicating.contains(nodeId);
        (*VolatileState)
            .SetMatchIndex(nodeId, matchIndex)
            .SetNextIndex(nodeId, replicating
                ? std::max(VolatileState->NextIndex[nodeId], matchIndex + 1) : matchIndex + 1)
            // Probe: send the next batch at once. Replicate: the next reply
            // is due within an RPC timeout (see LeaderTimeout).
            .SetRpcDue(nodeId, ITimeSource::Time{})
            .SetBatchSize(nodeId, 1024)
            .SetBackOff(nodeId, 1);
        VolatileState->CommitAckIndex[nodeId] = commitAckIndex;
        VolatileState->AppendSuccessTime[nodeId] = now;
        if (LogLimits.MaxInflightAppends > 1) {
            VolatileState->Replicating.insert(nodeId);
            VolatileState->RpcDue[nodeId] = now + LogLimits.RpcTimeout;
        }
        AdvanceLeaderCommit();
    } else if (message->MatchIndex > 0) {
        VolatileState->Replicating.erase(nodeId);
        // A compacted-prefix hint is not replication evidence. Probe its boundary
        // with AppendEntries before advancing MatchIndex or confirming reads.
        (*VolatileState).SetNextIndex(nodeId, std::max(VolatileState->MatchIndex[nodeId] + 1, message->MatchIndex + 1))
            .SetRpcDue(nodeId, ITimeSource::Time{}).SetBatchSize(nodeId, 1).SetBackOff(nodeId, 1);
    } else if (!VolatileState->Replicating.contains(nodeId) &&
        message->Seqno <= VolatileState->BackOffSeqno[nodeId])
    {
        // Stale: sent before the last backoff, so built on what that
        // rejection already corrected; a window of batches backs off once.
        // (By send order, not position: a snapshot boundary probe starts at
        // the snapshot, wherever NextIndex is.)
    } else {
        VolatileState->BackOffSeqno[nodeId] = VolatileState->LastSentSeqno[nodeId];
        // Back off from this request's position, not from the end of the
        // window still in flight.
        if (VolatileState->Replicating.erase(nodeId))
            VolatileState->NextIndex[nodeId] = std::min(VolatileState->NextIndex[nodeId], requestPrevIndex + 1);
        auto backOff = std::max(VolatileState->BackOff[nodeId], 1);
        auto nextIndex = VolatileState->NextIndex[nodeId] > backOff
            ? VolatileState->NextIndex[nodeId] - backOff
            : 0;
        (*VolatileState)
            .SetNextIndex(nodeId, std::max(VolatileState->MatchIndex[nodeId] + 1, nextIndex))
            .SetRpcDue(nodeId, ITimeSource::Time{})
            .SetBatchSize(nodeId, 1)
            .SetBackOff(nodeId, std::min(32768, backOff << 1));
    }
    // Probe again for reads which arrived while this peer's window was full.
    // A peer behind the snapshot boundary is left to the timer-driven transfer.
    if (StateName == EState::LEADER &&
        VolatileState->LastSentSeqno[nodeId] < VolatileState->ReadBarrierSeqno &&
        VolatileState->NextIndex[nodeId] > State->SnapshotIndex)
        SendReadProbe(nodeId, *Nodes.at(nodeId));
    MaybeDistributeConfigurationBarrier(now);
}

TMessageHolder<TRequestVoteRequest> TRaft::CreateVote(uint32_t nodeId) {
    auto mes = NewHoldedMessage(
        TMessageEx {.Src = Id, .Dst = nodeId, .Term = State->CurrentTerm},
        TRequestVoteRequest {
            .LastLogIndex = State->LastLogIndex,
            .LastLogTerm = State->LastLogTerm,
            .CandidateId = Id,
            // Always: a voter still in a joint configuration drops unmarked
            // requests as coming from a binary that ignores configuration
            // entries, even from a candidate that has already committed the
            // stable successor (randomized simulation, seed 546). Older
            // binaries ignore this field.
            .Padding = TRequestVoteRequest::JointConsensusCapable,
        });
    return mes;
}

TMessageHolder<TPreVoteRequest> TRaft::CreatePreVote(uint32_t nodeId) {
    return NewHoldedMessage(
        TMessageEx{.Src = Id, .Dst = nodeId, .Term = State->CurrentTerm, .Seqno = VolatileState->PreVoteSeqno},
        TPreVoteRequest{
            .ProspectiveTerm = VolatileState->PreVoteTerm,
            .LastLogIndex = State->LastLogIndex,
            .LastLogTerm = State->LastLogTerm,
            .CandidateId = Id,
            .Padding = TPreVoteRequest::JointConsensusCapable,  // See CreateVote.
        });
}

TRaft::TOutgoingAppend TRaft::CreateAppendEntries(uint32_t nodeId, bool snapshotBoundaryProbe,
    bool pipelineBatch)
{
    int batchSize = std::max(1, VolatileState->BatchSize[nodeId]);
    // A capability probe uses the local boundary and carries no entries; the
    // leader no longer has storage for indexes below its snapshot.
    auto prevIndex = snapshotBoundaryProbe ? State->SnapshotIndex : VolatileState->NextIndex[nodeId] - 1;
    auto lastIndex = snapshotBoundaryProbe ? prevIndex :
        std::min<uint64_t>(prevIndex + batchSize, State->LastLogIndex);
    // With a batch in flight, only a pipelined batch carries entries; a
    // heartbeat or read probe follows the batches without repeating them.
    if (!snapshotBoundaryProbe && !pipelineBatch &&
        VolatileState->MatchIndex[nodeId] + 1 < VolatileState->NextIndex[nodeId]) {
        lastIndex = prevIndex;
    }

    const TMessageLimits limits;
    uint64_t bytes = sizeof(TAppendEntriesRequest);
    std::vector<TMessageHolder<TLogEntry>> entries;
    for (auto i = prevIndex + 1; i <= lastIndex && entries.size() < limits.MaxEntries; ++i) {
        auto entry = State->Get(i);
        // A configuration entry leaves the leader only once it is durable
        // there. Otherwise a leader that crashed and lost it could leave
        // followers holding it: their longer logs refuse the restarted
        // leader's vote requests, and a stable successor that removes them
        // stops them campaigning (the simulation's asynchronous storage,
        // seed 1443). Other entries may go ahead of the leader's own write.
        if (entry->Flags == TLogEntry::EConfiguration && i > State->DurableIndex()) break;
        ValidateMessageHeader(entry->Type, entry->Len, limits);
        if (entry->Len > limits.MaxBatchBytes - bytes) break;
        bytes += entry->Len;
        entries.push_back(std::move(entry));
    }
    lastIndex = prevIndex + entries.size();

    const auto leaderCommit = std::min(VolatileState->CommitIndex, lastIndex);
    const bool carriesConfigurationEntry = std::any_of(entries.begin(), entries.end(), [](const auto& entry) {
        return entry->Flags == TLogEntry::EConfiguration;
    });
    const auto wireLeaderCommit = leaderCommit | (carriesConfigurationEntry
        ? TAppendEntriesRequest::JointElectionFenceLeader : uint64_t(0));
    auto mes = NewHoldedMessage(
        TMessageEx {.Src = Id, .Dst = nodeId, .Term = State->CurrentTerm, .Seqno = NextSeqno()},
        TAppendEntriesRequest {
            .PrevLogIndex = prevIndex,
            .PrevLogTerm = State->LogTerm(prevIndex),
            .LeaderCommit = wireLeaderCommit,
            .LeaderId = Id,
            .Nentries = static_cast<uint32_t>(lastIndex - prevIndex),
        });

    if (!entries.empty()) {
        mes.InitPayload(entries.size());
        for (uint32_t i = 0; i < entries.size(); ++i) mes.Payload[i] = entries[i];
    }
    const TVolatileState::TAppendRpc rpc{mes->Seqno, prevIndex, lastIndex, leaderCommit,
        entries.empty() ? 0 : bytes, LastRaftTime};
    return {std::move(mes), rpc};
}

bool TRaft::AppendBatchesInFlight(uint32_t nodeId) const {
    const auto pending = VolatileState->PendingAppendRpcs.find(nodeId);
    return pending != VolatileState->PendingAppendRpcs.end() &&
        std::any_of(pending->second.begin(), pending->second.end(),
            [](const auto& rpc) { return rpc.LastIndex > rpc.PrevIndex; });
}

bool TRaft::AppendWindowOpen(uint32_t nodeId) const {
    const auto pending = VolatileState->PendingAppendRpcs.find(nodeId);
    if (pending == VolatileState->PendingAppendRpcs.end()) return true;
    size_t batches = 0;
    uint64_t bytes = 0;
    for (const auto& rpc : pending->second) {
        if (rpc.LastIndex == rpc.PrevIndex) continue;
        ++batches;
        bytes += rpc.Bytes;
    }
    return batches == 0 ||
        (batches < LogLimits.MaxInflightAppends && bytes < LogLimits.MaxInflightAppendBytes);
}

bool TRaft::SendAppendEntries(uint32_t nodeId, INode& node, bool snapshotBoundaryProbe,
    bool pipelineBatch)
{
    auto [message, rpc] = CreateAppendEntries(nodeId, snapshotBoundaryProbe, pipelineBatch);
    // A batch to a peer in the Replicate state moves NextIndex past it; the
    // next batch follows without waiting for this one's reply.
    const auto previousNext = VolatileState->NextIndex[nodeId];
    const bool advance = rpc.LastIndex > rpc.PrevIndex && !snapshotBoundaryProbe &&
        VolatileState->Replicating.contains(nodeId);
    if (advance) VolatileState->NextIndex[nodeId] = rpc.LastIndex + 1;
    // Recorded before sending: an in-process transport may answer before
    // TrySend returns, and the reply must find its request.
    const auto previousLastSent = VolatileState->LastSentSeqno[nodeId];
    VolatileState->LastSentSeqno[nodeId] = rpc.Seqno;
    std::optional<TVolatileState::TAppendRpc> evicted;
    {
        auto& pending = VolatileState->PendingAppendRpcs[nodeId];
        pending.push_back(rpc);
        if (pending.size() > TVolatileState::MaxPendingAppendRpcs) {
            evicted = pending.front();
            pending.pop_front();
        }
    }
    if (node.TrySend(std::move(message))) {
        auto& commitSent = VolatileState->CommitSent[nodeId];
        commitSent = std::max(commitSent, rpc.LeaderCommit);
        return true;
    }
    // Refused: undo, looking the peer up again in case the transport changed it.
    auto pending = VolatileState->PendingAppendRpcs.find(nodeId);
    if (pending != VolatileState->PendingAppendRpcs.end()) {
        auto& requests = pending->second;
        auto request = std::find_if(requests.begin(), requests.end(),
            [&](const auto& queued) { return queued.Seqno == rpc.Seqno; });
        if (request != requests.end()) {
            requests.erase(request);
            if (evicted) requests.push_front(*evicted);
        }
    }
    auto lastSent = VolatileState->LastSentSeqno.find(nodeId);
    if (lastSent != VolatileState->LastSentSeqno.end() && lastSent->second == rpc.Seqno)
        lastSent->second = previousLastSent;
    auto next = VolatileState->NextIndex.find(nodeId);
    if (advance && next != VolatileState->NextIndex.end() && next->second == rpc.LastIndex + 1)
        next->second = previousNext;
    return false;
}

void TRaft::Follower(ITimeSource::Time now, TMessageHolder<TMessage> message) {
    if (auto maybePreVote = message.Maybe<TPreVoteRequest>()) {
        OnPreVote(now, std::move(maybePreVote.Cast()));
    } else if (auto maybeRequestVote = message.Maybe<TRequestVoteRequest>()) {
        OnRequestVote(now, std::move(maybeRequestVote.Cast()));
    } else if (auto maybeAppendEntries = message.Maybe<TAppendEntriesRequest>()) {
        OnAppendEntries(now, std::move(maybeAppendEntries.Cast()));
    } else if (auto snapshot = message.Maybe<TInstallSnapshotRequest>()) {
        OnInstallSnapshot(now, snapshot.Cast());
    } else if (auto transfer = message.Maybe<TTimeoutNowRequest>()) {
        OnTimeoutNow(now, transfer.Cast());
    } else if (auto barrier = message.Maybe<TConfigurationBarrierRequest>()) {
        OnConfigurationBarrier(barrier.Cast());
    }
}

void TRaft::Candidate(ITimeSource::Time now, TMessageHolder<TMessage> message) {
    if (auto maybePreVoteResponse = message.Maybe<TPreVoteResponse>()) {
        OnPreVote(std::move(maybePreVoteResponse.Cast()));
    } else if (auto maybePreVoteRequest = message.Maybe<TPreVoteRequest>()) {
        OnPreVote(now, std::move(maybePreVoteRequest.Cast()));
    } else if (auto maybeResponseVote = message.Maybe<TRequestVoteResponse>()) {
        OnRequestVote(std::move(maybeResponseVote.Cast()));
    } else if (auto maybeRequestVote = message.Maybe<TRequestVoteRequest>()) {
        OnRequestVote(now, std::move(maybeRequestVote.Cast()));
    } else if (auto maybeAppendEntries = message.Maybe<TAppendEntriesRequest>()) {
        OnAppendEntries(now, std::move(maybeAppendEntries.Cast()));
    } else if (auto snapshot = message.Maybe<TInstallSnapshotRequest>()) {
        OnInstallSnapshot(now, snapshot.Cast());
    } else if (auto barrier = message.Maybe<TConfigurationBarrierRequest>()) {
        OnConfigurationBarrier(barrier.Cast());
    }
}

void TRaft::Leader(ITimeSource::Time now, TMessageHolder<TMessage> message) {
    if (auto maybePreVote = message.Maybe<TPreVoteRequest>()) {
        OnPreVote(now, std::move(maybePreVote.Cast()));
    } else if (auto snapshot = message.Maybe<TInstallSnapshotResponse>()) {
        OnInstallSnapshot(now, snapshot.Cast());
    } else if (auto maybeAppendEntries = message.Maybe<TAppendEntriesResponse>()) {
        OnAppendEntries(now, std::move(maybeAppendEntries.Cast()));
    } else if (auto maybeVoteRequest = message.Maybe<TRequestVoteRequest>()) {
        OnRequestVote(now, std::move(maybeVoteRequest.Cast()));
    } else if (auto maybeAppendEntries = message.Maybe<TAppendEntriesRequest>()) {
        OnAppendEntries(now, std::move(maybeAppendEntries.Cast()));
    } else if (auto snapshot = message.Maybe<TInstallSnapshotRequest>()) {
        OnInstallSnapshot(now, snapshot.Cast());
    } else if (auto barrier = message.Maybe<TConfigurationBarrierRequest>()) {
        OnConfigurationBarrier(barrier.Cast());
    } else if (auto barrier = message.Maybe<TConfigurationBarrierResponse>()) {
        OnConfigurationBarrier(now, barrier.Cast());
    }
}

void TRaft::Become(EState newStateName) {
    if (!IsVoter(Id) && (newStateName == EState::CANDIDATE || newStateName == EState::LEADER))
        throw std::logic_error("A learner cannot campaign or lead");
    if (StateName != newStateName) {
        StateName = newStateName;
    }
}

bool TRaft::SupportsDurableSnapshotTransferResume() const noexcept {
#ifdef __linux__
    if (LogLimits.SnapshotStagingDirectory.empty()) return false;
    const auto fd = open(LogLimits.SnapshotStagingDirectory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return false;
    close(fd);
    return true;
#else
    return false;
#endif
}

void TRaft::DiscardIncomingSnapshot(bool keepStagedPayload) noexcept {
#ifdef __linux__
    if (!LogLimits.SnapshotStagingDirectory.empty())
        RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id, keepStagedPayload);
#endif
    IncomingSnapshot.reset();
    DurableStageLastProgress.reset();
    DormantSnapshotStageReservation.reset();
    DormantSnapshotStageReservationBytes = 0;
}

void TRaft::AccountDormantSnapshotStage(ITimeSource::Time now) noexcept {
#ifdef __linux__
    if (IncomingSnapshot || DurableStageLastProgress ||
        !SupportsDurableSnapshotTransferResume()) return;
    try {
        auto record = ReadIncomingSnapshotStageRecord(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id, SnapshotImageCeiling());
        if (!record || record->ReceiverId != Id || !record->ReceivedBytes ||
            record->ReceivedBytes >= record->Total ||
            !IncomingSnapshotPayloadHasSize(LogLimits.SnapshotStagingDirectory,
                LogLimits.SnapshotStagingNamespace, Id,
                record->PayloadBytes)) {
            RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
                LogLimits.SnapshotStagingNamespace, Id);
            return;
        }
        const auto& receiveBudget = LogLimits.SnapshotStagingBudget
            ? LogLimits.SnapshotStagingBudget : SnapshotInstallBudget;
        std::shared_ptr<void> reservation;
        if (record->PayloadBytes) {
            reservation = receiveBudget->TryReserve(record->PayloadBytes);
            if (!reservation) {
                // Do not retain an unaccounted persistent payload when this
                // Raft instance cannot reacquire its staging quota.
                RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
                    LogLimits.SnapshotStagingNamespace, Id);
                return;
            }
        }
        DormantSnapshotStageReservation = std::move(reservation);
        DormantSnapshotStageReservationBytes = record->PayloadBytes;
        DurableStageLastProgress = now;
    } catch (...) {
        RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id);
        DormantSnapshotStageReservation.reset();
        DormantSnapshotStageReservationBytes = 0;
        DurableStageLastProgress.reset();
    }
#else
    (void)now;
#endif
}

bool TRaft::PersistIncomingSnapshot(bool force) noexcept {
    if (!IncomingSnapshot || !IncomingSnapshot->DurableStaging || !IncomingSnapshot->Transfer)
        return true;
#ifdef __linux__
    try {
        const auto& incoming = *IncomingSnapshot;
        const auto& transfer = *incoming.Transfer;
        // Inside the payload, sync once per batch: a per-range payload sync,
        // cursor file sync and directory sync limited LAN transfers to about
        // 6 MB/s. Metadata ranges and the end of the payload always sync.
        const auto payloadEnd = transfer.MetadataBytes + transfer.PayloadBytes;
        if (!force && LogLimits.SnapshotStagingSyncBytes &&
            incoming.ReceivedBytes > transfer.MetadataBytes && incoming.ReceivedBytes < payloadEnd &&
            incoming.ReceivedBytes - incoming.DurableReceivedBytes < LogLimits.SnapshotStagingSyncBytes)
            return true;
        if (incoming.File) {
            if (FailSnapshotTransferIo(LogLimits.SnapshotTransferIoFailureHook,
                    ESnapshotTransferIoOperation::PayloadSync) || !incoming.File->Sync()) return false;
            NotifySnapshotTransferStage(LogLimits.SnapshotTransferStageHook,
                ESnapshotTransferStage::PayloadSynced);
        }
        const auto prefixBytes = size_t(std::min<uint64_t>(incoming.ReceivedBytes,
            transfer.MetadataBytes));
        if (prefixBytes > incoming.Bytes.size()) return false;
        TIncomingSnapshotStageRecord record{
            .ReceiverId = Id,
            .LeaderId = incoming.Leader,
            .Version = transfer.Version,
            .Checksum = transfer.Checksum,
            .Term = incoming.Term,
            .Index = incoming.Index,
            .BoundaryTerm = incoming.BoundaryTerm,
            .Total = incoming.Total,
            .MetadataBytes = transfer.MetadataBytes,
            .PayloadBytes = transfer.PayloadBytes,
            .ReceivedBytes = incoming.ReceivedBytes,
            .MetadataPrefixBytes = prefixBytes,
            .JointElectionFenceLeader = incoming.JointElectionFenceLeader,
            .MetadataPrefix = std::string_view(incoming.Bytes.data(), prefixBytes),
        };
        if (!WriteIncomingSnapshotStageRecord(
                LogLimits.SnapshotStagingDirectory, LogLimits.SnapshotStagingNamespace, Id, record,
                LogLimits.SnapshotTransferStageHook,
                LogLimits.SnapshotTransferIoFailureHook)) return false;
        DurableStageLastProgress = incoming.LastProgress;
        IncomingSnapshot->DurableReceivedBytes = incoming.ReceivedBytes;
        return true;
    } catch (...) {
        return false;
    }
#else
    return false;
#endif
}

TRaft::EIncomingSnapshotRestore TRaft::RestoreIncomingSnapshot(ITimeSource::Time now,
        const TInstallSnapshotRequest& request, const TSnapshotTransferIdentity& transfer,
        bool jointElectionFenceLeader) {
#ifdef __linux__
    if (LogLimits.SnapshotStagingDirectory.empty() || request.Offset != 0)
        return EIncomingSnapshotRestore::Missing;
    auto metadataReservation = SnapshotInstallBudget->TryReserve(transfer.MetadataBytes);
    if (!metadataReservation) return EIncomingSnapshotRestore::OverBudget;
    auto record = ReadIncomingSnapshotStageRecord(LogLimits.SnapshotStagingDirectory,
        LogLimits.SnapshotStagingNamespace, Id, SnapshotImageCeiling());
    if (!record) {
        RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id);
        return EIncomingSnapshotRestore::Missing;
    }
    if (record->ReceiverId != Id || record->LeaderId != request.LeaderId ||
        record->Term > request.Term || record->Index != request.SnapshotIndex ||
        record->BoundaryTerm != request.SnapshotTerm || record->Total != request.TotalBytes ||
        record->Version != transfer.Version || record->MetadataBytes != transfer.MetadataBytes ||
        record->PayloadBytes != transfer.PayloadBytes || record->Checksum != transfer.Checksum ||
        record->ReceivedBytes == 0 || record->ReceivedBytes >= record->Total ||
        jointElectionFenceLeader != record->JointElectionFenceLeader) {
        RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id);
        return EIncomingSnapshotRestore::Invalid;
    }

    const auto& receiveBudget = LogLimits.SnapshotStagingBudget
        ? LogLimits.SnapshotStagingBudget : SnapshotInstallBudget;
    std::shared_ptr<void> payloadReservation;
    if (DormantSnapshotStageReservation &&
        DormantSnapshotStageReservationBytes == transfer.PayloadBytes) {
        payloadReservation = DormantSnapshotStageReservation;
    } else {
        DormantSnapshotStageReservation.reset();
        DormantSnapshotStageReservationBytes = 0;
    }
    if (transfer.PayloadBytes) {
        if (!payloadReservation) payloadReservation = receiveBudget->TryReserve(transfer.PayloadBytes);
        if (!payloadReservation) return EIncomingSnapshotRestore::OverBudget;
    }

    std::string metadata;
    std::shared_ptr<TIncomingSnapshotFile> file;
    try {
        metadata.resize(size_t(transfer.MetadataBytes));
        if (record->MetadataPrefixBytes && !ReadIncomingSnapshotMetadataPrefix(
                LogLimits.SnapshotStagingDirectory, LogLimits.SnapshotStagingNamespace, Id,
                std::span<char>(metadata.data(), size_t(record->MetadataPrefixBytes))))
            throw std::runtime_error("Cannot read persistent snapshot metadata prefix");
        if (transfer.PayloadBytes) {
            const auto path = IncomingSnapshotStagePath(
                LogLimits.SnapshotStagingDirectory, LogLimits.SnapshotStagingNamespace, Id, ".payload");
            file = std::make_shared<TIncomingSnapshotFile>(path,
                size_t(transfer.PayloadBytes), true);
        }
    } catch (const std::bad_alloc&) {
        return EIncomingSnapshotRestore::OverBudget;
    } catch (...) {
        RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
            LogLimits.SnapshotStagingNamespace, Id);
        return EIncomingSnapshotRestore::Invalid;
    }

    TIncomingSnapshot incoming{request.Term, request.SnapshotIndex, request.SnapshotTerm,
        request.TotalBytes, request.LeaderId, now, std::move(metadata), record->ReceivedBytes,
        true, std::move(metadataReservation), {}, 0, std::move(file)};
    incoming.Transfer = transfer;
    incoming.PayloadReservation = std::move(payloadReservation);
    incoming.JointElectionFenceLeader = record->JointElectionFenceLeader;
    incoming.DurableStaging = true;
    incoming.DurableReceivedBytes = record->ReceivedBytes;
    IncomingSnapshot = std::move(incoming);
    DurableStageLastProgress = now;
    DormantSnapshotStageReservation.reset();
    DormantSnapshotStageReservationBytes = 0;
    return EIncomingSnapshotRestore::Restored;
#else
    (void)now;
    (void)request;
    (void)transfer;
    (void)jointElectionFenceLeader;
    return EIncomingSnapshotRestore::Missing;
#endif
}

void TRaft::AdvanceTerm(ITimeSource::Time now, uint64_t term, bool preserveIncomingSnapshot) {
    if (term <= State->CurrentTerm) return;
    State->CurrentTerm = term;
    State->VotedFor = 0;
    State->Commit();
    if (VolatileState->LeaderContactDue == ITimeSource::Max)
        VolatileState->LeaderContactDue = now;
    StateName = EState::FOLLOWER;
    VolatileState->PreVoting = false;
    VolatileState->PreVoteTerm = 0;
    VolatileState->Votes.clear();
    VolatileState->LeadershipTransfer.reset();
    if (!preserveIncomingSnapshot) DiscardIncomingSnapshot();
    VolatileState->SnapshotRpcs.clear();
    EncodedSnapshot.reset();
    EncodedSnapshotIndex = 0;
    EncodedSnapshotExtendedHistory.reset();
    EncodedSnapshotExtendedHistoryIndex = 0;
    EncodedSnapshotLegacyHistory.reset();
    EncodedSnapshotLegacyHistoryIndex = 0;
    EncodedSnapshotLineage.reset();
    EncodedSnapshotLineageIndex = 0;
    EncodedSnapshotBaseFormat.reset();
    EncodedSnapshotBaseFormatIndex = 0;
    VolatileState->LeaderId = 0;
    if (VolatileState->ElectionDue <= now || VolatileState->ElectionDue == ITimeSource::Max)
        VolatileState->ElectionDue = MakeElection(now);
}

namespace {
TMessageHolder<TMessage> NormalizeSnapshotTransferRange(TMessageHolder<TMessage> message,
        uint64_t maxImageBytes) {
    if (!message || !message.HasValidExtent()) return {};
    try {
        ValidateMessageTree(message);
    } catch (const TMessageError&) {
        return {};
    }
    TInstallSnapshotRangeRequest* range = nullptr;
    try {
        range = message.Cast<TInstallSnapshotRangeRequest>().Mes;
    } catch (const std::bad_cast&) {
        return {};
    }
    const auto count = uint64_t(range->Len - sizeof(TInstallSnapshotRangeRequest));
    if (range->ManifestVersion != TSnapshotTransferManifest::CurrentVersion ||
        range->Reserved != 0 ||
        (range->Flags & ~(TInstallSnapshotRangeRequest::JointElectionFenceLeader |
            TInstallSnapshotRangeRequest::Windowed)) ||
        range->MetadataBytes == 0 || range->PayloadBytes > maxImageBytes - 4 ||
        range->MetadataBytes > maxImageBytes - 4 - range->PayloadBytes)
        return {};
    const auto totalBytes = range->MetadataBytes + range->PayloadBytes + 4;
    if (totalBytes < 44 || totalBytes > maxImageBytes) return {};

    uint64_t imageOffset = 0;
    switch (TInstallSnapshotRangeRequest::EPhase(range->Phase)) {
    case TInstallSnapshotRangeRequest::EPhase::Metadata:
        if (range->Offset >= range->MetadataBytes ||
            count > range->MetadataBytes - range->Offset)
            return {};
        imageOffset = range->Offset;
        break;
    case TInstallSnapshotRangeRequest::EPhase::Payload:
        if (range->Offset >= range->PayloadBytes ||
            count > range->PayloadBytes - range->Offset)
            return {};
        imageOffset = range->MetadataBytes + range->Offset;
        break;
    case TInstallSnapshotRangeRequest::EPhase::Checksum: {
        if (range->Offset != 0 || count != 4) return {};
        uint32_t transmittedChecksum = 0;
        for (unsigned i = 0; i < 4; ++i)
            transmittedChecksum |= uint32_t(uint8_t(range->Data[i])) << (8 * i);
        if (transmittedChecksum != range->Checksum) return {};
        imageOffset = range->MetadataBytes + range->PayloadBytes;
        break;
    }
    default:
        return {};
    }

    auto request = NewHoldedMessage<TInstallSnapshotRequest>(
        sizeof(TInstallSnapshotRequest) + size_t(count));
    request->Src = range->Src;
    request->Dst = range->Dst;
    request->Term = range->Term;
    request->Seqno = range->Seqno;
    request->SnapshotIndex = range->SnapshotIndex;
    request->SnapshotTerm = range->SnapshotTerm;
    request->TotalBytes = totalBytes;
    request->Offset = imageOffset;
    request->LeaderId = range->LeaderId;
    request->Done = range->Flags;
    if (TInstallSnapshotRangeRequest::EPhase(range->Phase) ==
            TInstallSnapshotRangeRequest::EPhase::Checksum)
        request->Done |= TInstallSnapshotRequest::DoneFlag;
    memcpy(request->Data, range->Data, size_t(count));
    return TMessageHolder<TMessage>(request);
}
}

void TRaft::Process(ITimeSource::Time now, TMessageHolder<TMessage> message, const std::shared_ptr<INode>& replyTo) {
    ProcessImpl(now, std::move(message), replyTo);
    ReleaseDurableMessages();
}

void TRaft::ProcessImpl(ITimeSource::Time now, TMessageHolder<TMessage> message, const std::shared_ptr<INode>& replyTo) {
    LastRaftTime = now;
    StartLeaderLease(now);
    std::optional<TSnapshotTransferIdentity> snapshotTransfer;
    if (message && message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST)) {
        auto original = message;
        message = NormalizeSnapshotTransferRange(std::move(message), SnapshotImageCeiling());
        if (!message) return;
        const auto range = original.Cast<TInstallSnapshotRangeRequest>();
        snapshotTransfer = TSnapshotTransferIdentity{
            range->ManifestVersion, range->MetadataBytes, range->PayloadBytes, range->Checksum};
    }
    if (!ValidateRpc(message, snapshotTransfer.has_value())) return;
    if (message.IsEx()) {
        auto messageEx = message.Cast<TMessageEx>();
        const auto type = EMessageType(message->Type);
        const bool preVote = type == EMessageType::PRE_VOTE_REQUEST || type == EMessageType::PRE_VOTE_RESPONSE;
        const bool snapshotRequest = type == EMessageType::INSTALL_SNAPSHOT_REQUEST;
        if (!preVote && !snapshotRequest && messageEx->Term > State->CurrentTerm)
            AdvanceTerm(now, messageEx->Term);
        // A pre-vote refused by a node in a newer term carries that term.
        // Adopt it, or a candidate whose prospective term is not newer than
        // the others' stays behind forever (randomized simulation, seed
        // 1870). A granted pre-vote changes nothing, as before.
        if (type == EMessageType::PRE_VOTE_RESPONSE && messageEx->Term > State->CurrentTerm &&
            !message.Cast<TPreVoteResponse>()->VoteGranted)
            AdvanceTerm(now, messageEx->Term);
    }

    if (snapshotTransfer) {
        OnInstallSnapshot(now, message.Cast<TInstallSnapshotRequest>(), snapshotTransfer);
        return;
    }

    switch (StateName) {
    case EState::FOLLOWER:
        Follower(now, std::move(message));
        break;
    case EState::CANDIDATE:
        Candidate(now, std::move(message));
        break;
    case EState::LEADER:
        Leader(now, std::move(message));
        break;
    default:
        throw std::logic_error("Unknown state");
    }
}

// A snapshot request comes from the leader of its term, like AppendEntries
// (Raft dissertation, section 4.1): the receiver may not have learned yet
// that the sender became a voter, so the snapshot's voters need not include
// it. That holds for a higher term, or for this term unless another node is
// already known to lead it or this node does (randomized simulation, seeds 271
// and 525).
bool TRaft::FollowsLeader(uint64_t term, uint32_t leaderId) const {
    if (term > State->CurrentTerm) return true;
    return term == State->CurrentTerm && StateName != EState::LEADER &&
        (VolatileState->LeaderId == leaderId || VolatileState->LeaderId == 0);
}

bool TRaft::ValidateRpc(TMessageHolder<TMessage> message, bool manifestTransfer) const {
    if (!message || !message.IsEx()) return false;
    try { ValidateMessageTree(message); } catch (const TMessageError&) { return false; }
    auto header = message.Cast<TMessageEx>();
    if (header->Dst != Id || !Nodes.contains(header->Src)) return false;
    // Requests are processed without consulting this node's own, possibly
    // stale, configuration (Raft dissertation, section 4.1): a follower whose
    // configuration predates the leader's promotion must still accept its
    // entries, and a voter that has not yet received the entry adding it must
    // still vote. Candidates and leaders count votes and acknowledgements
    // against their own configuration, and learners never campaign.
    constexpr uint64_t maxIndex = INT64_MAX;
    switch (EMessageType(message->Type)) {
    case EMessageType::REQUEST_VOTE_REQUEST: {
        auto vote = message.Cast<TRequestVoteRequest>();
        const bool jointElectionCapable = !JointConsensusActive(Configuration ? &*Configuration : nullptr) ||
            (vote->Padding & TRequestVoteRequest::JointConsensusCapable);
        return jointElectionCapable && vote->CandidateId == header->Src && vote->LastLogIndex <= maxIndex &&
            vote->LastLogTerm <= header->Term &&
            ((vote->LastLogIndex == 0) == (vote->LastLogTerm == 0));
    }
    case EMessageType::REQUEST_VOTE_RESPONSE:
        return message.Cast<TRequestVoteResponse>()->VoteGranted <= 1;
    case EMessageType::PRE_VOTE_REQUEST: {
        auto vote = message.Cast<TPreVoteRequest>();
        const bool jointElectionCapable = !JointConsensusActive(Configuration ? &*Configuration : nullptr) ||
            (vote->Padding & TPreVoteRequest::JointConsensusCapable);
        return jointElectionCapable && header->Term != UINT64_MAX && header->Seqno != 0 &&
            vote->ProspectiveTerm == header->Term + 1 &&
            vote->CandidateId == header->Src && vote->LastLogIndex <= maxIndex &&
            vote->LastLogTerm <= header->Term &&
            ((vote->LastLogIndex == 0) == (vote->LastLogTerm == 0));
    }
    case EMessageType::PRE_VOTE_RESPONSE: {
        auto vote = message.Cast<TPreVoteResponse>();
        return header->Seqno != 0 && vote->ProspectiveTerm > 0 && vote->VoteGranted <= 1;
    }
    case EMessageType::APPEND_ENTRIES_RESPONSE: {
        auto reply = message.Cast<TAppendEntriesResponse>();
        return reply->Success <= 1 && reply->MatchIndex <= maxIndex &&
            reply->MatchIndex <= State->LastLogIndex;
    }
    case EMessageType::INSTALL_SNAPSHOT_REQUEST: {
        auto request = message.Cast<TInstallSnapshotRequest>();
        const auto length = request->Len - sizeof(TInstallSnapshotRequest);
        const auto done = request->Done & TInstallSnapshotRequest::DoneFlag;
        const bool jointElectionFenceLeader = request->Done &
            TInstallSnapshotRequest::JointElectionFenceLeader;
        const bool incomingJointImage = request->Offset == 0 &&
            SnapshotNeedsJointElectionFence(std::string_view(request->Data, length));
        if ((JointConsensusActive(Configuration ? &*Configuration : nullptr) || incomingJointImage) &&
            !jointElectionFenceLeader)
            return false;
        const bool matchingIncomingSnapshot = IncomingSnapshot &&
            IncomingSnapshot->Term == header->Term && IncomingSnapshot->Leader == request->LeaderId &&
            IncomingSnapshot->Index == request->SnapshotIndex &&
            IncomingSnapshot->BoundaryTerm == request->SnapshotTerm &&
            IncomingSnapshot->Total == request->TotalBytes &&
            request->Offset <= IncomingSnapshot->ReceivedBytes;
        // A later boundary cannot have an older term than the committed prefix.
        // For an already committed, retained boundary, the terms must match;
        // an older compacted boundary cannot have a newer term than the snapshot.
        const bool valid = header->Seqno != 0 && request->LeaderId == header->Src &&
            request->SnapshotIndex > 0 && request->SnapshotIndex <= maxIndex &&
            request->SnapshotTerm > 0 && request->SnapshotTerm <= header->Term &&
            !(request->Done & ~(TInstallSnapshotRequest::DoneFlag |
                TInstallSnapshotRequest::JointElectionFenceLeader |
                (manifestTransfer ? TInstallSnapshotRequest::Windowed : 0u))) &&
            (request->SnapshotIndex <= VolatileState->CommitIndex ||
                request->SnapshotTerm >= State->LogTerm(VolatileState->CommitIndex)) &&
            (request->SnapshotIndex > VolatileState->CommitIndex || request->SnapshotIndex < State->SnapshotIndex ||
                request->SnapshotTerm == State->LogTerm(request->SnapshotIndex)) &&
            (request->SnapshotIndex >= State->SnapshotIndex || request->SnapshotTerm <= State->SnapshotTerm) &&
            request->TotalBytes >= 44 && request->TotalBytes <=
                (manifestTransfer ? SnapshotImageCeiling() : uint64_t(TSnapshot::MaxBytes)) &&
            request->Offset <= request->TotalBytes && length > 0 && length <= TInstallSnapshotRequest::MaxChunkBytes &&
            length <= request->TotalBytes - request->Offset &&
            bool(done) == (request->Offset + length == request->TotalBytes);
        if (!valid) return false;
        const auto application = SnapshotApplication.lock();
        if (!application || !application->SupportsApplicationSnapshotInstall()) return false;
        // An image the committed log already covers changes nothing here; the
        // install path answers it, so the leader learns where this node is.
        // Dropping it left a leader resending an older image forever
        // (randomized simulation, seed 5021).
        if (header->Term == State->CurrentTerm && request->SnapshotIndex <= VolatileState->CommitIndex)
            return true;
        if (header->Term > State->CurrentTerm || !IsVoter(header->Src)) {
            // Do not persist a higher term based on an InstallSnapshot request
            // whose format cannot be accepted by this runtime. A continuation
            // cannot be valid across a term change because term changes discard
            // the partial transfer; an initial chunk must identify a supported
            // fixed/stable format and complete metadata prefix before it can
            // establish leader contact.
            if (header->Term > State->CurrentTerm && request->Offset != 0 && !matchingIncomingSnapshot)
                return false;
            // A continuation carries no metadata of its own: probing a payload
            // or checksum range's bytes as an image header rejected it, and
            // the dropped, unanswered range was resent forever while this node
            // never caught up from a leader outside its stale configuration
            // (kv fault harness, membership, seed 700651). The install path
            // joins it to an assembly whose complete metadata it probed, and
            // answers one with no such assembly so the leader restarts.
            if (request->Offset != 0) return true;
            const auto knownSnapshot = State->GetSnapshot();
            const auto* committedConfiguration = Configuration ? &Configuration->Committed : nullptr;
            const auto* pendingConfiguration = Configuration && Configuration->HasUncommittedConfiguration()
                ? &Configuration->Latest : nullptr;
            const auto snapshotVoters = committedConfiguration
                ? ConfigurationVoterUnion(*committedConfiguration) : std::vector<uint32_t>{};
            const auto probe = ProbeSnapshotMetadata(std::string_view(request->Data, length),
                request->TotalBytes, request->SnapshotIndex, request->SnapshotTerm,
                snapshotVoters, knownSnapshot.get(), committedConfiguration,
                pendingConfiguration,
                CanBootstrapFreshLearnerSnapshot(Id, *State, GetVoterIds(), application.get(),
                    committedConfiguration, !pendingConfiguration),
                MayRecoverMembershipFromSnapshot(Id, *State, GetVoterIds(), committedConfiguration),
                request->LeaderId, Id, FollowsLeader(request->Term, request->LeaderId));
            if (!probe.Complete) {
                // Large, valid membership histories can exceed one transport
                // chunk. Let a recognized voter start buffering a supported
                // initial snapshot chunk so the sender can continue; the full
                // bounded metadata is still checked before leader contact or
                // snapshot installation.
                const bool supportedInitialChunk = header->Term > State->CurrentTerm &&
                    IsVoter(header->Src) && request->Offset == 0 && length >= 8 &&
                    IsSupportedSnapshotMagicPrefix(std::string_view(request->Data, length));
                return header->Term == State->CurrentTerm || supportedInitialChunk;
            }
            if (!probe.Supported) return false;
        }
        return true;
    }
    case EMessageType::INSTALL_SNAPSHOT_RESPONSE: {
        auto response = message.Cast<TInstallSnapshotResponse>();
        return response->SnapshotIndex > 0 && response->SnapshotIndex <= maxIndex &&
            response->NextOffset <= SnapshotImageCeiling() && response->Success <= 1 && response->Installed <= 1 &&
            (!response->Installed || response->Success) && (response->Success || response->NextOffset == 0);
    }
    case EMessageType::TIMEOUT_NOW_REQUEST: {
        auto transfer = message.Cast<TTimeoutNowRequest>();
        const bool pendingStableSuccessor = Configuration && HasPendingStableSuccessor(*Configuration);
        if (StateName != EState::FOLLOWER || header->Term != State->CurrentTerm ||
            State->CurrentTerm == UINT64_MAX || !Configuration)
            return false;
        const auto& joint = Configuration->Committed;
        // Either a leader leaving in a committed joint configuration, or any
        // transfer between voters of a committed stable one.
        bool members = false;
        if (joint.IsJoint()) {
            members = (!Configuration->HasUncommittedConfiguration() || pendingStableSuccessor) &&
                std::binary_search(joint.OldVoters().begin(), joint.OldVoters().end(), header->Src) &&
                !std::binary_search(joint.NewVoters().begin(), joint.NewVoters().end(), header->Src) &&
                std::binary_search(joint.NewVoters().begin(), joint.NewVoters().end(), Id);
        } else {
            members = !Configuration->HasUncommittedConfiguration() && header->Src != Id &&
                std::binary_search(joint.OldVoters().begin(), joint.OldVoters().end(), header->Src) &&
                std::binary_search(joint.OldVoters().begin(), joint.OldVoters().end(), Id);
        }
        return members && transfer->LeaderId == header->Src && transfer->TargetId == Id &&
            VolatileState->LeaderId == header->Src &&
            transfer->ConfigurationIndex == joint.ConfigurationIndex() &&
            transfer->ConfigurationTerm == joint.ConfigurationTerm() &&
            transfer->LastLogIndex == State->LastLogIndex && transfer->LastLogTerm == State->LastLogTerm &&
            transfer->CommitIndex >= joint.ConfigurationIndex() &&
            transfer->CommitIndex <= VolatileState->CommitIndex && transfer->CommitIndex <= State->CommitIndex &&
            transfer->CommitTerm > 0 && State->LogTerm(transfer->CommitIndex) == transfer->CommitTerm;
    }
    case EMessageType::CONFIGURATION_BARRIER_REQUEST: {
        auto request = message.Cast<TConfigurationBarrierRequest>();
        const auto encodedSnapshotLimit = request->Padding &
            ~TAppendEntriesResponse::SupportsApplicationSnapshotInstall;
        const auto certifiedSnapshotLimit = encodedSnapshotLimit
            ? uint64_t(encodedSnapshotLimit) * TAppendEntriesResponse::SnapshotSizeUnitBytes
            : uint64_t(TSnapshot::LegacyMaxBytes);
        const auto sourceNode = Nodes.find(header->Src);
        const bool sourceSupportsManifest = sourceNode != Nodes.end() && sourceNode->second &&
            sourceNode->second->SupportsSnapshotTransferManifest();
        return header->Term == State->CurrentTerm && request->LeaderId == header->Src &&
            certifiedSnapshotLimit <= LocalSnapshotReceiveLimit(sourceSupportsManifest) &&
            request->ConfigurationIndex <= maxIndex &&
            request->ConfigurationTerm <= header->Term &&
            ((request->ConfigurationIndex == 0) == (request->ConfigurationTerm == 0));
    }
    case EMessageType::CONFIGURATION_BARRIER_RESPONSE: {
        auto response = message.Cast<TConfigurationBarrierResponse>();
        return response->ConfigurationIndex <= maxIndex && response->ConfigurationTerm <= header->Term &&
            ((response->ConfigurationIndex == 0) == (response->ConfigurationTerm == 0)) &&
            response->Accepted <= 1 && response->Padding == 0;
    }
    case EMessageType::APPEND_ENTRIES_REQUEST: {
        auto append = message.Cast<TAppendEntriesRequest>();
        if (append->LeaderId != header->Src || append->PrevLogIndex > maxIndex ||
            AppendLeaderCommitIndex(append->LeaderCommit) > maxIndex ||
            append->Nentries > maxIndex - append->PrevLogIndex ||
            append->PrevLogTerm > header->Term ||
            ((append->PrevLogIndex == 0) != (append->PrevLogTerm == 0))) return false;
        auto previousTerm = append->PrevLogTerm;
        for (uint32_t i = 0; i < message.PayloadSize; ++i) {
            auto entry = message.Payload[i].Cast<TLogEntry>();
            if (!entry->Term || entry->Term < previousTerm || entry->Term > header->Term) return false;
            previousTerm = entry->Term;
            const auto index = append->PrevLogIndex + i + 1;
            if (index >= State->SnapshotIndex && index <= VolatileState->CommitIndex && State->LogTerm(index) != entry->Term) return false;
        }
        return ValidateAppendConfiguration(append);
    }
    default: return false;
    }
}

bool TRaft::ValidateAppendConfiguration(TMessageHolder<TAppendEntriesRequest> message) const {
    if (message->Nentries != message.PayloadSize) return false;
    bool hasConfigurationEntry = false;
    for (uint32_t i = 0; i < message.PayloadSize; ++i) {
        auto entry = message.Payload[i].Cast<TLogEntry>();
        if (entry->Flags == TLogEntry::EIdempotent) {
            try { (void)DecodeIdempotentLogEntry(entry); }
            catch (const std::exception&) { return false; }
            continue;
        }
        if (entry->Flags == TLogEntry::EIdempotencyControl) {
            try { (void)DecodeIdempotencyControlLogEntry(entry); }
            catch (const std::exception&) { return false; }
            continue;
        }
        if (entry->Flags == TLogEntry::ECompactionCertificate) {
            try { (void)DecodeCompactionCertificateLogEntry(entry); }
            catch (const std::exception&) { return false; }
            continue;
        }
        if (entry->Flags == TLogEntry::EMembershipTarget) {
            try { (void)DecodeMembershipTargetLogEntry(entry); }
            catch (const std::exception&) { return false; }
            continue;
        }
        if (entry->Flags != TLogEntry::ENone && entry->Flags != TLogEntry::EStub &&
            entry->Flags != TLogEntry::EConfiguration)
            return false;
        if (entry->Flags != TLogEntry::EConfiguration) continue;
        try {
            const auto record = DecodeConfigurationEntry(entry);
            const bool leaderInOld = std::binary_search(record.OldVoters.begin(), record.OldVoters.end(), message->LeaderId);
            const bool leaderInNew = std::binary_search(record.NewVoters.begin(), record.NewVoters.end(), message->LeaderId);
            // An old-set leader originates a joint entry. A new-set leader can
            // forward that prior-term entry after election under the joint
            // quorum; it cannot introduce one in its own term.
            const bool forwardingJoint = record.Phase == EConfigurationPhase::Joint &&
                leaderInNew && entry->Term < message->Term &&
                (IsVoter(message->LeaderId) || MayForwardPriorTermJointRecord(record, message->Term,
                    message->LeaderId, Configuration ? &*Configuration : nullptr));
            // A new-set leader originates the stable successor. An old-set
            // leader elected under the still-active joint quorum may forward
            // that prior-term entry so a new-set target can catch up before
            // leadership transfer.
            const bool forwardingStable = record.Phase == EConfigurationPhase::Stable &&
                leaderInOld && entry->Term < message->Term;
            // An entry from an earlier term was written by that term's leader;
            // any later leader replicates its whole log, even one outside the
            // entry's voter sets (Raft dissertation, section 4.1; randomized
            // simulation, seed 5188). Only the leader's own entries must be
            // ones it could originate.
            const bool priorTerm = entry->Term < message->Term;
            if (!priorTerm &&
                ((record.Phase == EConfigurationPhase::Joint && !leaderInOld && !forwardingJoint) ||
                 (record.Phase == EConfigurationPhase::Stable && !leaderInNew && !forwardingStable)))
                return false;
        } catch (const std::exception&) {
            return false;
        }
        hasConfigurationEntry = true;
    }
    const bool jointElectionFenceLeader =
        message->LeaderCommit & TAppendEntriesRequest::JointElectionFenceLeader;
    if (hasConfigurationEntry != jointElectionFenceLeader)
        return false;
    if (hasConfigurationEntry && (!ConfigurationBaseline || !State->SupportsVoterBinding() ||
        !State->SupportsCommitIndexPersistence() || State->GetBoundVoters() != InitialVoters))
        return false;

    // A mismatched previous boundary cannot change this log, so after checking
    // the entry frames we can safely return the normal AppendEntries conflict.
    if (message->Term < State->CurrentTerm || message->PrevLogIndex < State->SnapshotIndex ||
        (message->PrevLogIndex && (message->PrevLogIndex > State->LastLogIndex ||
            State->LogTerm(message->PrevLogIndex) != message->PrevLogTerm)))
        return true;

    bool scanRequired = hasConfigurationEntry;
    for (uint32_t i = 0; i < message.PayloadSize; ++i) {
        const auto index = message->PrevLogIndex + i + 1;
        auto incoming = message.Payload[i].Cast<TLogEntry>();
        const auto localTerm = State->LogTerm(index);
        const bool incomingConfiguration = incoming->Flags & TLogEntry::EConfiguration;
        const bool localConfiguration = index <= State->LastLogIndex &&
            (State->RetainedLogFlags(index) & TLogEntry::EConfiguration);
        if (localTerm == incoming->Term && (incomingConfiguration || localConfiguration)) {
            auto local = State->Get(index);
            if (!local || local->Flags != incoming->Flags || local->Len != incoming->Len ||
                memcmp(local.Mes, incoming.Mes, incoming->Len) != 0)
                return false;
        }
        if (localTerm != incoming->Term && Configuration &&
            index <= Configuration->Latest.ConfigurationIndex())
            scanRequired = true;
    }
    if (!scanRequired) return true;
    if (!ConfigurationBaseline || !State->SupportsVoterBinding() ||
        !State->SupportsCommitIndexPersistence() || State->GetBoundVoters() != InitialVoters)
        return false;

    try {
        TState shadow;
        static_cast<TStateFields&>(shadow) = static_cast<const TStateFields&>(*State);
        shadow.Snapshot = State->GetSnapshot();
        shadow.BoundVoters = State->GetBoundVoters();
        shadow.LastLogIndex = State->SnapshotIndex;
        shadow.LastLogTerm = State->SnapshotTerm;
        for (uint64_t index = State->SnapshotIndex + 1; index <= State->LastLogIndex; ++index) {
            auto entry = State->Get(index);
            if (!entry) return false;
            shadow.Append(std::move(entry));
        }
        shadow.CurrentTerm = message->Term;
        auto index = message->PrevLogIndex;
        for (uint32_t i = 0; i < message.PayloadSize; ++i) {
            auto entry = message.Payload[i].Cast<TLogEntry>();
            ++index;
            if (shadow.LogTerm(index) == entry->Term) continue;
            while (shadow.LastLogIndex > index - 1) shadow.RemoveLast();
            shadow.Append(std::move(entry));
        }
        const auto commitIndex = std::max(VolatileState->CommitIndex,
            std::min(AppendLeaderCommitIndex(message->LeaderCommit), index));
        const auto scan = ScanConfigurationHistory(shadow, *ConfigurationBaseline, commitIndex);
        const auto* active = scan.Committed.IsJoint() ? &scan.Committed :
            scan.Latest.IsJoint() ? &scan.Latest : &scan.Committed;
        for (auto id : active->OldVoters())
            if (id != Id && !Nodes.contains(id)) return false;
        for (auto id : active->NewVoters())
            if (id != Id && !Nodes.contains(id)) return false;
    } catch (const std::exception&) {
        return false;
    }
    return true;
}

void TRaft::FollowerTimeout(ITimeSource::Time now) {
    if (VolatileState->LeadershipTransfer && now >= VolatileState->LeadershipTransfer->RetryDue &&
        now < VolatileState->ElectionDue) {
        auto& transfer = *VolatileState->LeadershipTransfer;
        transfer.RetryDue = now + LogLimits.LeadershipTransferRetry;
        (void)Nodes.at(transfer.TargetId)->TrySend(NewHoldedMessage(
            TMessageEx{.Src = Id, .Dst = transfer.TargetId, .Term = State->CurrentTerm},
            TTimeoutNowRequest{
                .LeaderId = Id, .TargetId = transfer.TargetId,
                .LastLogIndex = transfer.LastLogIndex, .LastLogTerm = transfer.LastLogTerm,
                .CommitIndex = transfer.CommitIndex, .CommitTerm = transfer.CommitTerm,
                .ConfigurationIndex = transfer.ConfigurationIndex,
                .ConfigurationTerm = transfer.ConfigurationTerm,
            }));
    }
    // An expired election deadline never reaches here: ProcessTimeoutImpl
    // starts a pre-vote first, which makes this node a candidate. Becoming
    // one here skipped the pre-vote and its state; it never ran
    // (tools/coverage.sh).
}

void TRaft::CandidateTimeout(ITimeSource::Time now) {
    for (auto& [id, node] : Nodes) {
        if (!IsVoter(id)) continue;
        if (VolatileState->RpcDue[id] <= now) {
            VolatileState->RpcDue[id] = now + LogLimits.RpcTimeout;
            if (VolatileState->PreVoting) (void)node->TrySend(CreatePreVote(id));
            // Asking for votes needs the new term and the self-vote durable.
            else SendWhenDurable(id, CreateVote(id));
        }
    }
}

void TRaft::StartPreVote(ITimeSource::Time now) {
    if (State->CurrentTerm == UINT64_MAX) throw std::overflow_error("Raft term exhausted");
    if (IncomingSnapshot && IncomingSnapshot->DurableStaging && DurableStageLastProgress) {
        // Publish any unsynced batch so the retained cursor is current.
        (void)PersistIncomingSnapshot(true);
        DormantSnapshotStageReservation = std::move(IncomingSnapshot->PayloadReservation);
        DormantSnapshotStageReservationBytes = IncomingSnapshot->Transfer
            ? IncomingSnapshot->Transfer->PayloadBytes : 0;
        IncomingSnapshot.reset(); // Keep the synced cursor for a subsequent leader retry.
    } else if (!DurableStageLastProgress) {
        DiscardIncomingSnapshot();
    }
    auto next = std::make_unique<TVolatileState>();
    next->CommitIndex = VolatileState->CommitIndex;
    next->LeaderContactDue = VolatileState->LeaderContactDue;
    next->ElectionDue = MakeElection(now);
    next->PreVoting = true;
    next->PreVoteTerm = State->CurrentTerm + 1;
    next->PreVoteSeqno = NextSeqno();
    for (const auto& [id, _] : Nodes) {
        next->NextIndex[id] = 1;
        if (IsVoter(id)) next->RpcDue[id] = ITimeSource::Time{};
    }
    VolatileState = std::move(next);
    VolatileState->LeaderId = 0;
    Become(EState::CANDIDATE);
}

void TRaft::StartElection(ITimeSource::Time now) {
    if (!VolatileState->PreVoting || State->CurrentTerm == UINT64_MAX)
        throw std::logic_error("Invalid pre-vote to election transition");
    State->CurrentTerm++;
    State->VotedFor = Id;
    State->Commit();
    VolatileState->ElectionTicket = State->MutationTicket();
    VolatileState->PreVoting = false;
    VolatileState->PreVoteTerm = 0;
    VolatileState->Votes.clear();
    VolatileState->ElectionDue = MakeElection(now);
    for (const auto& [id, _] : Nodes)
        if (IsVoter(id)) VolatileState->RpcDue[id] = ITimeSource::Time{};
}

void TRaft::LeaderTimeout(ITimeSource::Time now) {
    MaybeAppendCompactionCertificate();
    for (auto& [id, node] : Nodes) {
        if (VolatileState->Replicating.contains(id) && AppendBatchesInFlight(id) &&
            VolatileState->RpcDue[id] <= now)
        {
            // No reply for a whole RPC timeout: the batches or their replies
            // were lost. Probe again from the last acknowledged entry.
            VolatileState->Replicating.erase(id);
            VolatileState->NextIndex[id] = VolatileState->MatchIndex[id] + 1;
        }
        if (VolatileState->Replicating.contains(id) && VolatileState->NextIndex[id] > State->SnapshotIndex) {
            // Replicate state: fill the window, then a heartbeat if none went.
            // RpcDue is the deadline for a reply while batches are in flight.
            bool idle = !AppendBatchesInFlight(id);
            const bool wasIdle = idle;
            bool sent = false;
            while (VolatileState->NextIndex[id] <= State->LastLogIndex && AppendWindowOpen(id)) {
                // A partial batch behind others in flight waits out the hold.
                const auto waiting = State->LastLogIndex - VolatileState->NextIndex[id] + 1;
                const auto last = VolatileState->LastPipelinedBatch.find(id);
                if (!idle && LogLimits.PipelineHold.count() && last != VolatileState->LastPipelinedBatch.end() &&
                    waiting < uint64_t(std::max(1, VolatileState->BatchSize[id])) &&
                    now < last->second + std::min(LogLimits.PipelineHold, LogLimits.HeartbeatInterval))
                    break;
                const auto before = VolatileState->NextIndex[id];
                if (!SendAppendEntries(id, *node, false, true)) break;
                VolatileState->LastPipelinedBatch[id] = now;
                idle = false;
                sent = true;
                // Nothing to carry (a configuration entry not yet durable
                // here), or an in-process reply ended the Replicate state.
                if (VolatileState->NextIndex[id] == before || !VolatileState->Replicating.contains(id)) break;
            }
            if (sent && wasIdle) VolatileState->RpcDue[id] = now + LogLimits.RpcTimeout;
            if (sent || VolatileState->HeartbeatDue[id] <= now) {
                if (!sent) (void)SendAppendEntries(id, *node);
                VolatileState->HeartbeatDue[id] = now + LogLimits.HeartbeatInterval;
            } else if (std::min(VolatileState->CommitIndex, VolatileState->NextIndex[id] - 1) >
                           VolatileState->CommitSent[id]) {
                // A heartbeat carries the commit index up to the entries the
                // follower has been sent: tell it now that this moved past
                // what it last heard, not at the next heartbeat. The
                // heartbeat schedule stays as it was.
                (void)SendAppendEntries(id, *node);
            }
            continue;
        }
        if (VolatileState->HeartbeatDue[id] <= now
            || (VolatileState->NextIndex[id] <= State->LastLogIndex &&
            VolatileState->RpcDue[id] <= now))
        {
            VolatileState->HeartbeatDue[id] = now + LogLimits.HeartbeatInterval;
            VolatileState->RpcDue[id] = now + LogLimits.RpcTimeout;
            if (VolatileState->NextIndex[id] <= State->SnapshotIndex) {
                SendSnapshotOrProbe(id, *node);
            } else {
                (void)SendAppendEntries(id, *node);
            }
        }
    }

    if (Nservers == 1) {
        AdvanceLeaderCommit();
    }
    MaybeDistributeConfigurationBarrier(now);
    // Do this after due replication work. A response delivered synchronously
    // by an in-memory transport at this tick is valid fresh quorum activity.
    ExpireLeadership(now);
    ProgressDrainingTransfer(now);
    MaybeYieldToHigherPriority(now);
    ReanchorMembershipTarget();
}

bool TRaft::HasRecentLeadershipQuorum(ITimeSource::Time now) const {
    const auto latestQuorumResponse = LatestLeadershipQuorumResponse(now);
    return latestQuorumResponse && now >= *latestQuorumResponse &&
        now - *latestQuorumResponse < LogLimits.LeadershipExpiration;
}

std::optional<ITimeSource::Time> TRaft::LatestLeadershipQuorumResponse(ITimeSource::Time now) const {
    return VotingQuorum->Threshold([&](uint32_t id) -> std::optional<ITimeSource::Time> {
        if (id == Id) return now;
        const auto it = VolatileState->QuorumResponseTime.find(id);
        if (it == VolatileState->QuorumResponseTime.end() || now < it->second) return std::nullopt;
        return it->second;
    });
}

void TRaft::RecordLeadershipResponse(ITimeSource::Time now, uint32_t nodeId) {
    if (StateName != EState::LEADER || nodeId == Id || !IsVoter(nodeId)) return;
    VolatileState->QuorumResponseTime[nodeId] = now;
    if (const auto latest = LatestLeadershipQuorumResponse(now))
        VolatileState->LeadershipExpiryDue = LeadershipExpirationDeadline(*latest);
}

ITimeSource::Time TRaft::LeadershipExpirationDeadline(ITimeSource::Time latestResponse) const {
    const auto timeout = std::chrono::duration_cast<ITimeSource::Time::duration>(
        LogLimits.LeadershipExpiration);
    if (latestResponse > ITimeSource::Time::max() - timeout)
        return ITimeSource::Time::max();
    return latestResponse + timeout;
}

void TRaft::ExpireLeadership(ITimeSource::Time now) {
    if (StateName != EState::LEADER || now < VolatileState->LeadershipExpiryDue) return;
    if (HasRecentLeadershipQuorum(now)) {
        if (const auto latest = LatestLeadershipQuorumResponse(now))
            VolatileState->LeadershipExpiryDue = LeadershipExpirationDeadline(*latest);
        return;
    }

    // Leadership expiry only changes volatile role state; the next ordinary
    // election timeout starts a new term if this replica can reach a quorum.
    Become(EState::FOLLOWER);
    VolatileState->LeaderId = 0;
    VolatileState->ElectionDue = MakeElection(now);
    // A lease this leader reported counted on it refusing pre-votes.
    VolatileState->LeaderContactDue = std::max(now, VolatileState->LeaseIssuedUntil);
    VolatileState->LeadershipExpiryDue = ITimeSource::Max;
    VolatileState->QuorumResponseTime.clear();
    VolatileState->LeadershipTransfer.reset();
    VolatileState->SnapshotRpcs.clear();
    VolatileState->PendingAppendRpcs.clear();
    VolatileState->Replicating.clear();
    VolatileState->ConfigurationBarrierRpcs.clear();
    EncodedSnapshot.reset();
    EncodedSnapshotIndex = 0;
}

uint64_t TRaft::ApproveRead() {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can approve a read");
    // Reserve a unique barrier even for a single-node cluster. Every request
    // emitted below is newer than this barrier; old replies cannot satisfy it.
    const uint64_t seqno = NextSeqno();
    VolatileState->ReadBarrierSeqno = seqno;
    for (auto& [id, node] : Nodes) SendReadProbe(id, *node);
    return seqno;
}

bool TRaft::PeerAcceptsSnapshot(uint32_t nodeId) const {
    const auto capability = VolatileState->PeerCapabilities.find(nodeId);
    return capability != VolatileState->PeerCapabilities.end() &&
        capability->second.Term == State->CurrentTerm && capability->second.InstallSnapshot &&
        capability->second.ApplicationSnapshotInstall;
}

std::optional<std::pair<uint64_t, TCompactionCertificate>> TRaft::GetNewestCompactionCertificate() const {
    RefreshCompactionCertificate();
    if (!NewestCompactionCertificate) return std::nullopt;
    return std::make_pair(NewestCompactionCertificateIndex, *NewestCompactionCertificate);
}

void TRaft::RefreshCompactionCertificate() const {
    if (!CompactionCertificateSeeded) {
        // A certificate that the snapshot covers was stored with it.
        CompactionCertificateSeeded = true;
        if (auto stored = State->GetSnapshotCompactionCertificate()) {
            NewestCompactionCertificate = DecodeCompactionCertificateLogEntry(stored->Entry);
            NewestCompactionCertificateIndex = stored->Index;
            NewestCompactionCertificateEntry = std::move(stored->Entry);
        }
    }
    const auto commit = std::min(VolatileState->CommitIndex, State->LastLogIndex);
    for (auto index = std::max(CompactionCertificateScanIndex, State->SnapshotIndex) + 1; index <= commit; ++index) {
        if (State->RetainedLogFlags(int64_t(index)) != TLogEntry::ECompactionCertificate) continue;
        auto entry = State->Get(int64_t(index));
        NewestCompactionCertificate = DecodeCompactionCertificateLogEntry(entry);
        NewestCompactionCertificateIndex = index;
        NewestCompactionCertificateEntry = std::move(entry);
    }
    CompactionCertificateScanIndex = std::max(CompactionCertificateScanIndex, commit);
}

std::optional<TSnapshotCompactionCertificate> TRaft::SnapshotCompactionCertificate(uint64_t snapshotIndex) const {
    RefreshCompactionCertificate();
    if (!NewestCompactionCertificate || NewestCompactionCertificateIndex > snapshotIndex) return {};
    return TSnapshotCompactionCertificate{NewestCompactionCertificateIndex, NewestCompactionCertificateEntry};
}

const TCompactionCertificate* TRaft::UsableCompactionCertificate() const {
    if (!LogLimits.CompactionCertificateMaxTermAge || !Configuration ||
        Configuration->Committed.IsJoint() || Configuration->HasUncommittedConfiguration()) return nullptr;
    RefreshCompactionCertificate();
    if (!NewestCompactionCertificate) return nullptr;
    const auto& certificate = *NewestCompactionCertificate;
    if (certificate.ConfigurationIndex != Configuration->Committed.ConfigurationIndex() ||
        certificate.ConfigurationTerm != Configuration->Committed.ConfigurationTerm() ||
        certificate.ObservedTerm > State->CurrentTerm ||
        State->CurrentTerm - certificate.ObservedTerm > LogLimits.CompactionCertificateMaxTermAge ||
        certificate.Voters.size() != Voters.size()) return nullptr;
    for (size_t i = 0; i < Voters.size(); ++i)
        if (certificate.Voters[i].Id != Voters[i]) return nullptr;
    return &certificate;
}

TRaft::TVoterCompactionFacts TRaft::VoterCompactionFacts(
        uint32_t voter, const TCompactionCertificate* certificate) const {
    TVoterCompactionFacts facts;
    const auto* certified = certificate ? certificate->Find(voter) : nullptr;
    const auto capability = VolatileState->PeerCapabilities.find(voter);
    if (capability != VolatileState->PeerCapabilities.end() &&
            capability->second.Term == State->CurrentTerm) {
        // A response this term is authoritative, even when it reports less.
        facts.Known = facts.Fresh = true;
        facts.InstallSnapshot = capability->second.InstallSnapshot;
        facts.ApplicationSnapshotInstall = capability->second.ApplicationSnapshotInstall;
        facts.MaxSnapshotBytes = capability->second.MaxSnapshotBytes;
    } else if (certified) {
        facts.Known = true;
        facts.InstallSnapshot = certified->InstallSnapshot;
        facts.ApplicationSnapshotInstall = certified->ApplicationSnapshotInstall;
        facts.MaxSnapshotBytes = certified->MaxSnapshotBytes;
    }
    const auto configurationIndex = Configuration ? Configuration->Committed.ConfigurationIndex() : 0;
    const auto ack = VolatileState->CommitAckIndex.find(voter);
    // A certificate is issued only once every voter acknowledged its
    // configuration, which a usable certificate still matches.
    facts.AcknowledgedConfiguration = !configurationIndex || certified ||
        (ack != VolatileState->CommitAckIndex.end() && ack->second >= configurationIndex);
    return facts;
}

void TRaft::MaybeAppendCompactionCertificate() {
    if (StateName != EState::LEADER || !LogLimits.CompactionCertificateMaxTermAge || !Configuration ||
        Configuration->Committed.IsJoint() || Configuration->HasUncommittedConfiguration() ||
        !IsVoter(Id) || Voters.size() < 2 ||
        VolatileState->PendingCompactionCertificateIndex > VolatileState->CommitIndex ||
        State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm) return;
    // Only compaction needs a certificate. Write one when this node has
    // compacted past its newest certificate, which compaction removes, or when
    // storage can compact and no certificate covers the committed configuration
    // yet, so that a voter which goes down before the first compaction does not
    // block it.
    RefreshCompactionCertificate();
    const bool compactedPast = State->SnapshotIndex && (!NewestCompactionCertificate ||
        NewestCompactionCertificateIndex <= State->SnapshotIndex);
    const auto* usable = UsableCompactionCertificate();
    if (!compactedPast && (usable || !State->SupportsSnapshots())) return;
    const auto configurationIndex = Configuration->Committed.ConfigurationIndex();
    TCompactionCertificate observed{
        .ConfigurationIndex = configurationIndex,
        .ConfigurationTerm = Configuration->Committed.ConfigurationTerm(),
        .ObservedTerm = State->CurrentTerm,
    };
    bool complete = State->SupportsInstallSnapshot() && LocalApplicationSnapshotInstallSupport;
    for (auto voter : Voters) {
        if (voter == Id) {
            // A later leader caps this entry by its own route to this node,
            // as it does every voter's.
            observed.Voters.push_back({Id, State->SupportsInstallSnapshot(),
                LocalApplicationSnapshotInstallSupport, LocalSnapshotReceiveLimit(true),
                LocalIdempotentLogSupport, LocalIdempotentLogSupport});
            continue;
        }
        const auto capability = VolatileState->PeerCapabilities.find(voter);
        const auto ack = VolatileState->CommitAckIndex.find(voter);
        if (capability == VolatileState->PeerCapabilities.end() ||
            capability->second.Term != State->CurrentTerm || !capability->second.InstallSnapshot ||
            !capability->second.ApplicationSnapshotInstall ||
            (configurationIndex && (ack == VolatileState->CommitAckIndex.end() ||
                ack->second < configurationIndex))) {
            complete = false;
            break;
        }
        observed.Voters.push_back({voter, true, true, capability->second.MaxSnapshotBytes,
            capability->second.IdempotentLogEntries,
            capability->second.IdempotentLogEntries && capability->second.IdempotencyControlEntries});
    }

    // Facts observed this term restart the age; otherwise carry the usable
    // certificate forward unchanged.
    std::optional<TCompactionCertificate> append;
    if (complete) append = std::move(observed);
    else if (compactedPast && usable) append = *usable;
    if (!append) return;
    try {
        VolatileState->PendingCompactionCertificateIndex =
            Append(EncodeCompactionCertificateLogEntry(*append, State->CurrentTerm));
    } catch (const TRaftLogCapacityExceeded&) {
        // Retried on a later tick; the log is full of client work for now.
    }
}

void TRaft::SendReadProbe(uint32_t nodeId, INode& node) {
    const auto pending = VolatileState->PendingAppendRpcs.find(nodeId);
    if (pending != VolatileState->PendingAppendRpcs.end() &&
        pending->second.size() >= TVolatileState::MaxReadProbeWindow) return;
    if (VolatileState->NextIndex[nodeId] <= State->SnapshotIndex) {
        // Snapshot replies never confirm reads, so resending the current chunk
        // for every read only repeats up to a chunk of traffic. The transfer is
        // left to the timer; a boundary probe is small and its success confirms.
        const auto oversized = VolatileState->OversizedSnapshotIndex.find(nodeId);
        if (PeerAcceptsSnapshot(nodeId) && (oversized == VolatileState->OversizedSnapshotIndex.end() ||
                oversized->second != State->SnapshotIndex)) return;
        (void)SendAppendEntries(nodeId, node, true);
    } else {
        (void)SendAppendEntries(nodeId, node);
    }
}

void TRaft::SendSnapshotOrProbe(uint32_t nodeId, INode& node) {
    if (PeerAcceptsSnapshot(nodeId)) {
        if (auto snapshot = CreateInstallSnapshot(nodeId)) {
            // Fill the window. A transport that refuses a range loses it like
            // the network would; the receiver's gap reply recovers it. Only a
            // windowed range advances the send offset: anything else would be
            // the same chunk again.
            auto windowedRange = [](TMessageHolder<TMessage> message) {
                return message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST) &&
                    (message.Cast<TInstallSnapshotRangeRequest>()->Flags & TInstallSnapshotRangeRequest::Windowed);
            };
            bool more = windowedRange(snapshot);
            (void)node.TrySend(std::move(snapshot));
            while (more) {
                auto next = CreateInstallSnapshot(nodeId);
                if (!next) break;
                more = windowedRange(next);
                (void)node.TrySend(std::move(next));
            }
            return;
        }
        // Nothing to send this round: the budget is exhausted or a chunk awaits
        // its reply. Only a peer that cannot take the image, or whose
        // connection cannot carry its transfer's format yet, needs a probe.
        const auto oversized = VolatileState->OversizedSnapshotIndex.find(nodeId);
        if ((oversized == VolatileState->OversizedSnapshotIndex.end() ||
                oversized->second != State->SnapshotIndex) && !SnapshotTransferAwaitsFormat(nodeId)) return;
    }
    // Without leader contact the peer would start elections it cannot win, and
    // its response is how the leader learns about a raised limit.
    (void)SendAppendEntries(nodeId, node, true);
}

uint64_t TRaft::CommitSeqno() const {
    if (StateName != EState::LEADER || VolatileState->CommitIndex == 0 ||
        State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm) return 0;
    return VotingQuorum->Value([&](uint32_t id) -> uint64_t {
        if (id == Id) return Seqno - 1; // leader's own confirmation
        auto it = VolatileState->ReadAckSeqno.find(id);
        return it == VolatileState->ReadAckSeqno.end() ? 0 : it->second;
    });
}

uint64_t TRaft::NextSeqno() {
    if (Seqno == UINT64_MAX) throw std::overflow_error("Raft RPC sequence exhausted");
    return Seqno++;
}

void TRaft::ProcessTimeout(ITimeSource::Time now) {
    ProcessTimeoutImpl(now);
    ReleaseDurableMessages();
}

void TRaft::ProcessTimeoutImpl(ITimeSource::Time now) {
    LastRaftTime = now;
    StartLeaderLease(now);
    // Learners do not campaign, so their election timeout cannot be used to
    // reclaim an interrupted InstallSnapshot transfer. Expire partial images
    // independently of role and ordinary heartbeat activity.
    if (IncomingSnapshot && now >= IncomingSnapshot->LastProgress &&
        now - IncomingSnapshot->LastProgress >= LogLimits.SnapshotTransferIdle)
        DiscardIncomingSnapshot();
    if (!IncomingSnapshot) {
        AccountDormantSnapshotStage(now);
        if (DurableStageLastProgress && now >= *DurableStageLastProgress &&
            now - *DurableStageLastProgress >= LogLimits.SnapshotTransferIdle)
            DiscardIncomingSnapshot();
    }
    if (!IsVoter(Id)) return;
    if (StateName == EState::CANDIDATE && VolatileState->PreVoting &&
        VotingQuorum->HasQuorum(VolatileState->Votes, Id))
        StartElection(now);

    if (StateName == EState::CANDIDATE || StateName == EState::FOLLOWER) {
        if (VolatileState->ElectionDue <= now) {
            StartPreVote(now);
        }
    }

    if (StateName == EState::CANDIDATE) {
        if (VolatileState->PreVoting && VotingQuorum->HasQuorum(VolatileState->Votes, Id))
            StartElection(now);

        if (!VolatileState->PreVoting && VotingQuorum->HasQuorum(VolatileState->Votes, Id) &&
                State->DurableTicket() >= VolatileState->ElectionTicket) {
            if (State->LastLogIndex >= uint64_t(INT64_MAX))
                throw std::overflow_error("Raft log index exhausted");
            auto value = State->LastLogIndex+1;
            const std::vector<uint32_t>* previousVoters = nullptr;
            uint64_t transitionJointIndex = 0;
            if (Configuration) {
                const TConfigurationHistory* transition = nullptr;
                if (Configuration->Latest.IsJoint()) transition = &Configuration->Latest;
                else if (Configuration->Committed.IsJoint()) transition = &Configuration->Committed;
                if (transition) {
                    previousVoters = &transition->OldVoters();
                    transitionJointIndex = transition->ConfigurationIndex();
                } else if (Configuration->Committed.PreviousJointIndex()) {
                    previousVoters = &Configuration->Committed.PreviousVoters();
                    transitionJointIndex = Configuration->Committed.PreviousJointIndex();
                }
            }
            // A new-side-only leader is unknown to peers that have not yet
            // learned the transition. Start replication at the retained joint
            // entry so its first AppendEntries can establish that membership.
            if (previousVoters && transitionJointIndex > State->SnapshotIndex &&
                !std::binary_search(previousVoters->begin(), previousVoters->end(), Id))
                value = std::min(value, transitionJointIndex);
            decltype(VolatileState->NextIndex) nextIndex;
            decltype(VolatileState->RpcDue) rpcDue;
            for (auto [id, _] : Nodes) {
                nextIndex.emplace(id, value);
                rpcDue.emplace(id, ITimeSource::Max);
            }

            auto nextVolatileState = std::make_unique<TVolatileState>(TVolatileState {
                .CommitIndex = VolatileState->CommitIndex,
                .LeaderId = Id,
                .NextIndex = nextIndex,
                .RpcDue = rpcDue,
                .ElectionDue = ITimeSource::Max,
                .LeaderContactDue = ITimeSource::Max,
                .LeadershipExpiryDue = LeadershipExpirationDeadline(now),
            });

            VolatileState = std::move(nextVolatileState);
            VolatileState->LeaderSince = now;
            StateName = EState::LEADER;
            // Election itself must succeed even if the hard log cap prevents
            // this entry. An operator can raise capacity later to resume commit.
            (void)AppendLeaderNoopIfNeeded();
        }
    }

    switch (StateName) {
    case EState::FOLLOWER:
        FollowerTimeout(now); break;
    case EState::CANDIDATE:
        CandidateTimeout(now); break;
    case EState::LEADER:
        LeaderTimeout(now); break;
    default:
        throw std::logic_error("Unknown state");
    }

    // Bound outgoing snapshot retention when a peer stops acknowledging chunks.
    // Run after this tick's replication sends so a synchronously delivered ACK
    // can refresh progress before its transfer is considered idle.
    if (StateName == EState::LEADER) {
        for (auto it = VolatileState->SnapshotRpcs.begin(); it != VolatileState->SnapshotRpcs.end();) {
            auto& rpc = it->second;
            if (!rpc.LastProgress) {
                rpc.LastProgress = now;
                ++it;
            } else if (now >= *rpc.LastProgress &&
                    now - *rpc.LastProgress >= LogLimits.SnapshotTransferIdle) {
                it = VolatileState->SnapshotRpcs.erase(it);
            } else {
                ++it;
            }
        }
    }
}

// Until when a follower that heard from its leader at now refuses pre-votes:
// one fixed election timeout, as etcd's check-quorum lease. Its own
// randomized election deadline (one to two timeouts) would make a failover
// wait for the later of the survivors' deadlines, not the earlier.
ITimeSource::Time TRaft::LeaderContactDeadline(ITimeSource::Time now) const {
    return now + LogLimits.ElectionTimeout;
}

ITimeSource::Time TRaft::MakeElection(ITimeSource::Time now) {
    uint64_t delta = (uint64_t)((1.0 + (double)rand_(&Seed) / (double)UINT_MAX) * LogLimits.ElectionTimeout.count());
    if (!LogLimits.ElectionPriority.empty()) {
        // A lower-priority node waits up to one more election timeout, so the
        // highest-priority reachable voter usually campaigns first.
        uint32_t highest = PriorityOf(Id);
        for (auto voter : Voters) highest = std::max(highest, PriorityOf(voter));
        delta += uint64_t(LogLimits.ElectionTimeout.count()) * (highest - PriorityOf(Id)) / highest;
    }
    return now + std::chrono::milliseconds(delta);
}

uint32_t TRaft::PriorityOf(uint32_t id) const {
    const auto found = LogLimits.ElectionPriority.find(id);
    return found == LogLimits.ElectionPriority.end() ? 1 : found->second;
}

void TRaft::MaybeYieldToHigherPriority(ITimeSource::Time now) {
    if (LogLimits.ElectionPriority.empty() || StateName != EState::LEADER ||
        VolatileState->DrainingTransfer || VolatileState->LeadershipTransfer)
        return;
    // Settle for one election timeout after winning, then try at most once
    // per election timeout: each attempt may pause writes while it drains.
    if (!VolatileState->PriorityYieldDue) {
        VolatileState->PriorityYieldDue = now + LogLimits.ElectionTimeout;
        return;
    }
    if (now < *VolatileState->PriorityYieldDue) return;
    VolatileState->PriorityYieldDue = now + LogLimits.ElectionTimeout;
    if (!Configuration || Configuration->Committed.IsJoint() || Configuration->HasUncommittedConfiguration())
        return;
    // The highest-priority voter that answered within an election timeout
    // (it answers every heartbeat while reachable); ties go to the lower id.
    // Only a strictly higher priority, so leadership cannot bounce. A drain
    // toward an unreachable voter would pause writes for nothing.
    uint32_t best = 0;
    for (auto voter : Configuration->Committed.OldVoters()) {
        if (voter == Id || PriorityOf(voter) <= PriorityOf(Id)) continue;
        const auto answered = VolatileState->AppendSuccessTime.find(voter);
        if (answered == VolatileState->AppendSuccessTime.end() ||
            (now > answered->second && now - answered->second >= LogLimits.ElectionTimeout))
            continue;
        if (!best || PriorityOf(voter) > PriorityOf(best)) best = voter;
    }
    if (!best) return;
    try {
        TransferLeadership(best, now);
    } catch (const std::exception&) {
        // Not allowed yet (for example nothing committed in this term).
    }
}

bool TRaft::AppendLeaderNoopIfNeeded() {
    if (StateName != EState::LEADER || State->LastLogTerm == State->CurrentTerm) return false;
    if (State->LastLogIndex >= uint64_t(INT64_MAX))
        throw std::overflow_error("Raft log index exhausted");
    auto empty = NewHoldedMessage<TLogEntry>();
    empty->Term = State->CurrentTerm;
    empty->Flags = TLogEntry::EStub;
    if (!FitsUncommittedLog(empty->Len, 1)) return false;
    const auto bytes = empty->Len;
    State->Append(std::move(empty));
    RecordUncommittedLogEntry(State->LastLogIndex, bytes);
    return true;
}

void TRaft::RaiseUncommittedLogLimits(uint64_t maxBytes, size_t maxEntries) {
    if (maxBytes < LogLimits.MaxUncommittedBytes || maxEntries < LogLimits.MaxUncommittedEntries)
        throw std::invalid_argument("Uncommitted Raft log limits can only be raised");
    if (StateName == EState::LEADER && State->LastLogTerm != State->CurrentTerm &&
        State->LastLogIndex >= uint64_t(INT64_MAX))
        throw std::overflow_error("Raft log index exhausted");

    const auto previousBytes = LogLimits.MaxUncommittedBytes;
    const auto previousEntries = LogLimits.MaxUncommittedEntries;
    LogLimits.MaxUncommittedBytes = maxBytes;
    LogLimits.MaxUncommittedEntries = maxEntries;

    const auto probe = NewHoldedMessage<TLogEntry>();
    if (!FitsUncommittedLog(probe->Len, 1)) {
        LogLimits.MaxUncommittedBytes = previousBytes;
        LogLimits.MaxUncommittedEntries = previousEntries;
        throw TRaftLogCapacityExceeded();
    }
    if (StateName == EState::LEADER && State->LastLogTerm != State->CurrentTerm) {
        (void)AppendLeaderNoopIfNeeded();
    }
    if (StateName == EState::LEADER) AdvanceLeaderCommit();
}

uint64_t TRaft::Append(TMessageHolder<TLogEntry> entry) {
    if (!IsVoter(Id)) throw std::logic_error("A learner cannot propose log entries");
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can propose log entries");
    if (VolatileState->DrainingTransfer) throw TLeadershipTransferInProgress();
    if (State->LastLogIndex >= uint64_t(INT64_MAX)) throw std::overflow_error("Raft log index exhausted");
    if (Configuration && Configuration->Latest.IsJoint()) {
        const auto remainingIndexes = uint64_t(INT64_MAX) - State->LastLogIndex;
        if (LogLimits.ReservedControlEntries > remainingIndexes ||
            remainingIndexes - LogLimits.ReservedControlEntries < 2)
            throw TRaftLogCapacityExceeded(); // Keep one index for finalization and control progress.
    }
    if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY))
        throw TMessageError("Invalid proposed log entry");
    ValidateMessageTree(entry);
    if (entry->Flags == TLogEntry::EIdempotent) {
        if (!CanAppendIdempotentLogEntries())
            throw std::logic_error("Idempotent log entries require support from every replication target");
        (void)DecodeIdempotentLogEntry(entry);
    } else if (entry->Flags == TLogEntry::EIdempotencyControl) {
        if (!CanAppendIdempotencyControlEntries())
            throw std::logic_error("Idempotency control entries require support from every replication target");
        (void)DecodeIdempotencyControlLogEntry(entry);
    } else if (entry->Flags == TLogEntry::ECompactionCertificate) {
        // Validated against the term it is about to receive.
        (void)DecodeCompactionCertificateLogEntry(entry);
    } else if (entry->Flags == TLogEntry::EMembershipTarget) {
        if (!CanAppendMembershipTargets()) {
            if (MembershipTargetSupportRefreshing()) throw TMembershipTargetSupportRefreshing();
            throw std::logic_error("Membership targets require support from every member");
        }
        (void)DecodeMembershipTargetLogEntry(entry);
    } else if (entry->Flags != TLogEntry::ENone) {
        throw TMessageError("Proposed log entry has unsupported flags");
    }
    EnsureProposalLogCapacity(entry->Len, 1);
    entry->Term = State->CurrentTerm;
    const auto bytes = entry->Len;
    if (LogLimits.GroupCommit.value_or(false) && State->SupportsDeferredSync()) {
        State->AppendDeferred(std::move(entry));
        RecordUncommittedLogEntry(State->LastLogIndex, bytes);
    } else if (IsSoleVoter()) {
        // A stable one-voter quorum is satisfied locally. Publish the entry and
        // its commit boundary together so durable backends need only one update.
        const auto index = State->LastLogIndex + 1;
        std::vector<TMessageHolder<TLogEntry>> entries;
        entries.push_back(std::move(entry));
        if (State->PublishesAsynchronously()) {
            // The only copy commits once it is durable: append without
            // raising the stored commit index, which AdvanceCommitIndex would
            // adopt, and let completions commit it (the simulation's
            // asynchronous storage, seed 75).
            State->AppendBatchAndCommit(entries, State->CommitIndex);
            RecordUncommittedLogEntry(State->LastLogIndex, bytes);
            AdvanceLeaderCommit();
        } else {
            State->AppendBatchAndCommit(entries, index);
            AdvanceCommitIndex(index);
        }
    } else {
        State->Append(std::move(entry));
        RecordUncommittedLogEntry(State->LastLogIndex, bytes);
    }
    return State->LastLogIndex;
}

bool TRaft::IsSoleVoter() const {
    return Configuration && !Configuration->HasUncommittedConfiguration() &&
        !Configuration->Committed.IsJoint() &&
        Configuration->Committed.OldVoters().size() == 1 &&
        Configuration->Committed.OldVoters().front() == Id;
}

void TRaft::FlushLog() {
    if (HasStagedEntries()) {
        // As in Append, one publication covers both for a single voter.
        if (StateName == EState::LEADER && IsSoleVoter() && !State->PublishesAsynchronously())
            State->CommitIndex = State->LastLogIndex;
        State->Flush();
    }
    if (StateName == EState::LEADER) AdvanceLeaderCommit();
}

// Every member must store idempotent entries. A member that answered in this
// term is judged by that answer. A voter that has not, for example one that is
// down across an election, may instead be vouched for by the usable committed
// compaction certificate, as compaction readiness is. Learners always need a
// current answer: certificates describe voters only.
bool TRaft::MembersSupportIdempotentEntries(bool control) const {
    if (!LocalIdempotentLogSupport) return false;
    std::vector<uint32_t> members = Voters;
    members.insert(members.end(), Learners.begin(), Learners.end());
    std::sort(members.begin(), members.end());
    members.erase(std::unique(members.begin(), members.end()), members.end());
    const TCompactionCertificate* certificate = nullptr;
    bool certificateLoaded = false;
    for (auto id : members) {
        if (id == Id) continue;
        const auto capability = VolatileState->PeerCapabilities.find(id);
        if (capability != VolatileState->PeerCapabilities.end() &&
                capability->second.Term == State->CurrentTerm) {
            if (!capability->second.IdempotentLogEntries ||
                (control && !capability->second.IdempotencyControlEntries))
                return false;
            continue;
        }
        if (!IsVoter(id)) return false;
        if (!certificateLoaded) {
            certificate = UsableCompactionCertificate();
            certificateLoaded = true;
        }
        const auto* certified = certificate ? certificate->Find(id) : nullptr;
        if (!certified || !certified->IdempotentLogEntries ||
            (control && !certified->IdempotencyControlEntries))
            return false;
    }
    return true;
}

// Refuse only when a member answered this term without support. A member not
// heard from yet, typically a crashed node a target may be removing, must not
// block the request; should it run an older binary, it rejects the unknown
// entry flag in AppendEntries validation instead of applying the entry, and
// only it stops making progress (randomized KV harness, seed 1500004).
bool TRaft::MembersSupportMembershipTargets(bool assumeRefreshed) const {
    if (StateName != EState::LEADER) return false;
    std::vector<uint32_t> members = Voters;
    members.insert(members.end(), Learners.begin(), Learners.end());
    for (auto id : members) {
        if (id == Id) continue;
        const auto capability = VolatileState->PeerCapabilities.find(id);
        if (capability != VolatileState->PeerCapabilities.end() &&
            capability->second.Term == State->CurrentTerm && !capability->second.MembershipTargets &&
            !(assumeRefreshed && capability->second.Refreshing))
            return false;
    }
    return true;
}

bool TRaft::CanAppendMembershipTargets() const {
    return MembersSupportMembershipTargets(false);
}

bool TRaft::MembershipTargetSupportRefreshing() const {
    return !MembersSupportMembershipTargets(false) && MembersSupportMembershipTargets(true);
}

uint64_t TRaft::ProposeMembershipTarget(const TMembershipTarget& target) {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can propose a membership target");
    ValidateMembershipTarget(target);
    for (auto voter : target.Voters) {
        const bool listed = std::any_of(target.Endpoints.begin(), target.Endpoints.end(),
            [&](const TMembershipEndpoint& endpoint) { return endpoint.Id == voter; });
        if (voter != Id && !Nodes.contains(voter) && !listed)
            throw std::invalid_argument("Membership target voter " + std::to_string(voter) +
                " is neither a known peer nor listed with an endpoint");
    }
    if (target.ExpectedConfigurationIndex && (!Configuration ||
            Configuration->Committed.ConfigurationIndex() != *target.ExpectedConfigurationIndex))
        throw std::invalid_argument("Committed configuration entry is at index " +
            std::to_string(Configuration ? Configuration->Committed.ConfigurationIndex() : 0) +
            ", not the expected " + std::to_string(*target.ExpectedConfigurationIndex));
    // The newest target entry still in the log, found at most once per proposal.
    std::optional<std::pair<uint64_t, TMembershipTarget>> loggedTarget;
    bool scanned = false;
    const auto newestLogged = [&]() -> const std::optional<std::pair<uint64_t, TMembershipTarget>>& {
        if (scanned) return loggedTarget;
        scanned = true;
        for (auto index = State->LastLogIndex; index > State->SnapshotIndex; --index) {
            if (State->RetainedLogFlags(int64_t(index)) != TLogEntry::EMembershipTarget) continue;
            loggedTarget.emplace(index, DecodeMembershipTargetLogEntry(State->Get(index)));
            break;
        }
        return loggedTarget;
    };
    if (target.ExpectedConfigurationIndex) {
        // An accepted target changes the configuration only once its joint
        // entry commits, so two requests built from the same configuration
        // would both pass the index check and the second would silently
        // replace the first. Refuse while a change is in flight: an
        // uncommitted configuration entry, or a target in this log that the
        // committed configuration has not reached.
        const auto& committed = Configuration->Committed;
        bool inFlight = Configuration->HasUncommittedConfiguration() || committed.IsJoint();
        std::optional<TMembershipTarget> newest;
        if (!inFlight) {
            if (const auto& entry = newestLogged()) {
                newest = entry->second;
                // A target that has not committed yet is in flight even when it
                // keeps the voters (a move of an endpoint), which no configuration
                // entry will ever follow.
                if (entry->first > VolatileState->CommitIndex) inFlight = true;
            }
        }
        if (!newest) {
            if (const auto known = GetCommittedMembershipTarget()) newest = known->second;
        }
        if (newest && newest->Voters != committed.OldVoters()) inFlight = true;
        if (inFlight) throw std::invalid_argument("A membership change is in progress");
    }
    // The expectation belongs to the request; the log keeps the target.
    auto logged = target;
    logged.ExpectedConfigurationIndex.reset();
    // Only the newest target is kept (a restarted node and a log compaction see
    // nothing older), so a target carries forward the endpoints of the one it
    // replaces for members it still lists as voters and for peers that are still
    // known, unless it names that member itself or retires it.
    std::optional<TMembershipTarget> previous;
    if (const auto& entry = newestLogged()) previous = entry->second;
    if (!previous) {
        if (const auto known = GetCommittedMembershipTarget()) previous = known->second;
    }
    if (previous) {
        // A retirement is carried while this node still has the peer, which is
        // when it has not yet been applied; it never retires one of the voters.
        // An endpoint the new target names for the id is a re-add, which cancels it.
        for (auto id : previous->Retire) {
            const bool readded = std::any_of(logged.Endpoints.begin(), logged.Endpoints.end(),
                [&](const TMembershipEndpoint& own) { return own.Id == id; });
            if (!readded && Nodes.contains(id) && !std::binary_search(logged.Voters.begin(), logged.Voters.end(), id) &&
                !std::binary_search(logged.Retire.begin(), logged.Retire.end(), id) &&
                logged.Retire.size() < TMembershipTarget::MaxMembers) {
                logged.Retire.insert(std::lower_bound(logged.Retire.begin(), logged.Retire.end(), id), id);
            }
        }
        for (const auto& endpoint : previous->Endpoints) {
            const bool named = std::any_of(logged.Endpoints.begin(), logged.Endpoints.end(),
                [&](const TMembershipEndpoint& own) { return own.Id == endpoint.Id; });
            const bool retired = std::binary_search(logged.Retire.begin(), logged.Retire.end(), endpoint.Id);
            const bool member = std::binary_search(logged.Voters.begin(), logged.Voters.end(), endpoint.Id) ||
                (!retired && Nodes.contains(endpoint.Id));
            if (!named && member && logged.Endpoints.size() < TMembershipTarget::MaxMembers)
                logged.Endpoints.push_back(endpoint);
        }
        std::sort(logged.Endpoints.begin(), logged.Endpoints.end(),
            [](const TMembershipEndpoint& left, const TMembershipEndpoint& right) { return left.Id < right.Id; });
    }
    return Append(EncodeMembershipTargetLogEntry(logged, State->CurrentTerm));
}

std::optional<std::pair<uint64_t, TMembershipTarget>> TRaft::GetCommittedMembershipTarget() const {
    const auto commit = std::min(VolatileState->CommitIndex, State->LastLogIndex);
    for (auto index = std::max(MembershipTargetScannedThrough, State->SnapshotIndex) + 1; index <= commit; ++index) {
        // A target seeded at restart may be newer than entries scanned later.
        if (State->RetainedLogFlags(int64_t(index)) == TLogEntry::EMembershipTarget &&
            (!CommittedMembershipTarget || CommittedMembershipTarget->first < index))
            CommittedMembershipTarget = std::make_pair(index, DecodeMembershipTargetLogEntry(State->Get(index)));
    }
    MembershipTargetScannedThrough = std::max(MembershipTargetScannedThrough, commit);
    return CommittedMembershipTarget;
}

void TRaft::SeedCommittedMembershipTarget(uint64_t index, const TMembershipTarget& target) {
    ValidateMembershipTarget(target);
    if (!index) throw std::invalid_argument("A committed membership target needs an index");
    (void)GetCommittedMembershipTarget();
    if (CommittedMembershipTarget && CommittedMembershipTarget->first >= index) return;
    CommittedMembershipTarget = std::make_pair(index, target);
}

// Snapshots do not carry membership targets. A follower that catches up from
// a leader's snapshot therefore relies on the leader's retained log holding a
// copy: when the newest committed target's entry is at or below the snapshot,
// the leader appends the same target again. Not while any target entry is
// uncommitted: a copy appended after a newer request would supersede it.
void TRaft::ReanchorMembershipTarget() {
    if (StateName != EState::LEADER || VolatileState->DrainingTransfer) return;
    const auto target = GetCommittedMembershipTarget();
    if (!target || target->first > State->SnapshotIndex) return;
    for (auto index = std::max(VolatileState->CommitIndex, State->SnapshotIndex) + 1;
            index <= State->LastLogIndex; ++index)
        if (State->RetainedLogFlags(int64_t(index)) == TLogEntry::EMembershipTarget) return;
    if (!CanAppendMembershipTargets()) return;
    try {
        (void)Append(EncodeMembershipTargetLogEntry(target->second, State->CurrentTerm));
    } catch (const TRaftLogCapacityExceeded&) {
        // Retried on a later tick.
    }
}

bool TRaft::CanAppendIdempotentLogEntries() const {
    return MembersSupportIdempotentEntries(false);
}

bool TRaft::CanAppendIdempotencyControlEntries() const {
    return MembersSupportIdempotentEntries(true);
}

void TRaft::RequireLiveConfigurationStorage() const {
    if (!State->SupportsVoterBinding() || !State->SupportsCommitIndexPersistence() ||
        InitialVoters.empty() || State->GetBoundVoters() != InitialVoters)
        throw std::logic_error("Live membership changes require persisted commit and voter metadata");
}

TJointConfigurationReadiness TRaft::CheckJointConfigurationReadiness(
        const std::vector<uint32_t>& newVoters) const {
    ValidateFixedVoters(newVoters);
    TJointConfigurationReadiness readiness;
    readiness.IsLeader = StateName == EState::LEADER;
    readiness.HasDurableMembershipStorage = State->SupportsVoterBinding() &&
        State->SupportsCommitIndexPersistence() && !InitialVoters.empty() &&
        State->GetBoundVoters() == InitialVoters;
    readiness.HasStableConfiguration = Configuration &&
        !Configuration->HasUncommittedConfiguration() && !Configuration->Latest.IsJoint() &&
        !Configuration->Committed.IsJoint();
    readiness.HasCommittedCurrentTermEntry = VolatileState->CommitIndex &&
        State->LogTerm(VolatileState->CommitIndex) == State->CurrentTerm;
    constexpr uint64_t maxIndex = uint64_t(INT64_MAX);
    readiness.HasLogCapacity = State->LastLogIndex <= maxIndex - 2 &&
        LogLimits.ReservedControlEntries <= maxIndex - State->LastLogIndex - 2;

    if (readiness.HasStableConfiguration) {
        const auto& oldVoters = Configuration->Committed.OldVoters();
        readiness.ChangesVoterSet = newVoters != oldVoters;
        if (readiness.HasLogCapacity && readiness.ChangesVoterSet) {
            const auto& latest = Configuration->Latest;
            auto proposed = EncodeConfigurationEntry(TConfigurationRecord{
                EConfigurationPhase::Joint, State->CurrentTerm,
                latest.ConfigurationIndex(), latest.ConfigurationTerm(), oldVoters, newVoters});
            // The joint and stable records have identical fixed-width layouts.
            // Reserve both records and leave the configured control budget.
            readiness.HasLogCapacity = FitsProposalLog(uint64_t(proposed->Len) * 2, 2);
        }
        if (readiness.IsLeader) {
            for (auto id : newVoters) {
                const bool added = !std::binary_search(oldVoters.begin(), oldVoters.end(), id);
                if (!added) continue;
                if (!IsLearnerCommitAcknowledged(id))
                    readiness.AddedVotersWithoutCommitAck.push_back(id);
                const auto capability = VolatileState->PeerCapabilities.find(id);
                const bool supportsSnapshotInstall = id == Id
                    ? State->SupportsInstallSnapshot()
                    : capability != VolatileState->PeerCapabilities.end() &&
                        capability->second.Term == State->CurrentTerm && capability->second.InstallSnapshot;
                if (!supportsSnapshotInstall)
                    readiness.AddedVotersWithoutSnapshotInstallSupport.push_back(id);
            }
        }
    }

    // Keep targets for both quorum sets: the old-set majority still governs
    // joint commitment. Capability gates apply to voters that remain after the
    // transition. A removed voter may be offline or on an older binary; its
    // missing ACK can affect quorum availability, but cannot waive either
    // majority.
    std::vector<uint32_t> requiredVoters = Voters;
    requiredVoters.insert(requiredVoters.end(), newVoters.begin(), newVoters.end());
    std::sort(requiredVoters.begin(), requiredVoters.end());
    requiredVoters.erase(std::unique(requiredVoters.begin(), requiredVoters.end()), requiredVoters.end());
    for (auto id : requiredVoters)
        if (id != Id && !Nodes.contains(id)) readiness.MissingPeerTargets.push_back(id);

    for (auto id : newVoters)
        if (id != Id) {
            const auto capability = VolatileState->PeerCapabilities.find(id);
            if (capability == VolatileState->PeerCapabilities.end() ||
                capability->second.Term != State->CurrentTerm || !capability->second.JointConsensus ||
                !capability->second.JointElectionFence)
                readiness.VotersWithoutJointConsensusSupport.push_back(id);
        }
    if (readiness.HasStableConfiguration && readiness.ChangesVoterSet) {
        const auto& oldVoters = Configuration->Committed.OldVoters();
        size_t fenceCapableOldVoters = 0;
        for (auto id : oldVoters) {
            bool supportsFence = id == Id;
            if (id != Id) {
                const auto capability = VolatileState->PeerCapabilities.find(id);
                supportsFence = capability != VolatileState->PeerCapabilities.end() &&
                    capability->second.Term == State->CurrentTerm && capability->second.JointConsensus &&
                    capability->second.JointElectionFence;
            }
            if (supportsFence) {
                ++fenceCapableOldVoters;
            } else {
                readiness.OldVotersWithoutJointElectionFence.push_back(id);
            }
        }
        readiness.HasOldSideJointElectionFenceQuorum =
            fenceCapableOldVoters > oldVoters.size() / 2;
    }
    for (auto id : newVoters) {
        if (id == Id) {
            if (!LocalApplicationSnapshotInstallSupport)
                readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport.push_back(id);
            continue;
        }
        const auto capability = VolatileState->PeerCapabilities.find(id);
        if (capability == VolatileState->PeerCapabilities.end() ||
            capability->second.Term != State->CurrentTerm ||
            !capability->second.ApplicationSnapshotInstall)
            readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport.push_back(id);
    }
    if (LocalIdempotentLogSupport) {
        std::vector<uint32_t> requiredMembers = newVoters;
        requiredMembers.insert(requiredMembers.end(), Learners.begin(), Learners.end());
        std::sort(requiredMembers.begin(), requiredMembers.end());
        requiredMembers.erase(std::unique(requiredMembers.begin(), requiredMembers.end()), requiredMembers.end());
        for (auto id : requiredMembers) {
            if (id == Id) continue;
            const auto capability = VolatileState->PeerCapabilities.find(id);
            if (capability == VolatileState->PeerCapabilities.end() ||
                capability->second.Term != State->CurrentTerm || !capability->second.IdempotentLogEntries)
                readiness.MembersWithoutIdempotentLogSupport.push_back(id);
            if (capability == VolatileState->PeerCapabilities.end() ||
                capability->second.Term != State->CurrentTerm ||
                !capability->second.IdempotentLogEntries ||
                !capability->second.IdempotencyControlEntries)
                readiness.MembersWithoutIdempotencyControlSupport.push_back(id);
        }
    }
    return readiness;
}

uint64_t TRaft::ProposeJointConfiguration(std::vector<uint32_t> newVoters) {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can change membership");
    RequireLiveConfigurationStorage();
    ValidateFixedVoters(newVoters);
    if (!Configuration || Configuration->HasUncommittedConfiguration() || Configuration->Latest.IsJoint())
        throw std::logic_error("A stable committed configuration is required to start a transition");
    if (State->LastLogIndex >= uint64_t(INT64_MAX)) throw std::overflow_error("Raft log index exhausted");
    if (!VolatileState->CommitIndex || State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm)
        throw std::logic_error("A current-term entry must be committed before changing membership");

    const auto& oldVoters = Configuration->Committed.OldVoters();
    const auto readiness = CheckJointConfigurationReadiness(newVoters);
    if (!readiness.ChangesVoterSet)
        throw std::invalid_argument("The new voter set must change membership");
    if (!readiness.HasLogCapacity) throw TRaftLogCapacityExceeded();
    if (!readiness.MissingPeerTargets.empty())
        throw std::invalid_argument("Every active and proposed voter must have a configured replication target");
    if (!readiness.AddedVotersWithoutCommitAck.empty())
        throw std::logic_error("Every added voter must be a staged learner with a committed catch-up ACK");
    if (!readiness.AddedVotersWithoutSnapshotInstallSupport.empty())
        throw std::logic_error("Every added voter must support InstallSnapshot before promotion");
    if (!readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport.empty())
        throw std::logic_error("Every proposed voter must support application snapshot installation");
    if (!readiness.VotersWithoutJointConsensusSupport.empty())
        throw std::logic_error("Every proposed voter must advertise joint-consensus and election-fence support in this term");
    if (!readiness.HasOldSideJointElectionFenceQuorum)
        throw std::logic_error("A strict majority of old voters must advertise joint-election fence support in this term");
    if (!readiness.MembersWithoutIdempotentLogSupport.empty())
        throw std::logic_error("Every retained voter and learner must support idempotent log entries before membership can change");
    if (!readiness.MembersWithoutIdempotencyControlSupport.empty())
        throw std::logic_error("Every retained voter and learner must support idempotency control entries before membership can change");

    const auto& latest = Configuration->Latest;
    TConfigurationRecord record{EConfigurationPhase::Joint, State->CurrentTerm,
        latest.ConfigurationIndex(), latest.ConfigurationTerm(), oldVoters, std::move(newVoters)};
    auto entry = EncodeConfigurationEntry(record);
    EnsureProposalLogCapacity(entry->Len, 1);
    const auto bytes = entry->Len;
    State->Append(std::move(entry));
    RecordUncommittedLogEntry(State->LastLogIndex, bytes);
    RefreshConfiguration(VolatileState->CommitIndex);
    return State->LastLogIndex;
}

uint64_t TRaft::FinalizeConfiguration() {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can change membership");
    RequireLiveConfigurationStorage();
    if (!Configuration || Configuration->HasUncommittedConfiguration() || !Configuration->Committed.IsJoint())
        throw std::logic_error("The joint configuration must commit before finalization");
    if (State->LastLogIndex >= uint64_t(INT64_MAX)) throw std::overflow_error("Raft log index exhausted");
    if (!VolatileState->CommitIndex || State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm)
        throw std::logic_error("A current-term entry must be committed before finalizing membership");

    const auto& joint = Configuration->Committed;
    if (!std::binary_search(joint.NewVoters().begin(), joint.NewVoters().end(), Id))
        throw std::logic_error("Leadership must transfer to a voter in the new set before finalization");
    TConfigurationRecord record{EConfigurationPhase::Stable, State->CurrentTerm,
        joint.ConfigurationIndex(), joint.ConfigurationTerm(), joint.OldVoters(), joint.NewVoters()};
    auto entry = EncodeConfigurationEntry(record);
    EnsureProposalLogCapacity(entry->Len, 1, false);
    const auto bytes = entry->Len;
    State->Append(std::move(entry));
    RecordUncommittedLogEntry(State->LastLogIndex, bytes);
    RefreshConfiguration(VolatileState->CommitIndex);
    return State->LastLogIndex;
}

bool TRaft::CheckTransferTarget(uint32_t target) const {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can transfer leadership");
    RequireLiveConfigurationStorage();
    if (State->CurrentTerm == UINT64_MAX) throw std::overflow_error("Raft term exhausted");
    const bool pendingStableSuccessor = Configuration && HasPendingStableSuccessor(*Configuration);
    if (!Configuration)
        throw std::logic_error("Leadership transfer requires a configuration");
    const auto& joint = Configuration->Committed;
    if (joint.IsJoint()) {
        // A leader leaving the committed joint configuration's new set.
        if (Configuration->HasUncommittedConfiguration() && !pendingStableSuccessor)
            throw std::logic_error("Leadership transfer requires a committed configuration");
        if (std::binary_search(joint.NewVoters().begin(), joint.NewVoters().end(), Id) ||
            !std::binary_search(joint.NewVoters().begin(), joint.NewVoters().end(), target) ||
            target == Id || !Nodes.contains(target))
            throw std::invalid_argument("Transfer target must be a different voter in the joint configuration's new set");
    } else {
        // Any voter of a committed stable configuration.
        if (Configuration->HasUncommittedConfiguration())
            throw std::logic_error("Leadership transfer requires a committed configuration");
        if (!std::binary_search(joint.OldVoters().begin(), joint.OldVoters().end(), target) ||
            target == Id || !Nodes.contains(target))
            throw std::invalid_argument("Transfer target must be a different voter in the configuration");
    }
    if (!VolatileState->CommitIndex || (!pendingStableSuccessor &&
        State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm))
        throw std::logic_error("A current-term entry must be committed before transferring leadership");
    const auto match = VolatileState->MatchIndex.find(target);
    const auto commitAck = VolatileState->CommitAckIndex.find(target);
    return match != VolatileState->MatchIndex.end() && match->second >= State->LastLogIndex &&
        commitAck != VolatileState->CommitAckIndex.end() && commitAck->second >= VolatileState->CommitIndex;
}

void TRaft::SendWhenDurable(uint32_t to, TMessageHolder<TMessage> message) {
    const auto ticket = State->MutationTicket();
    if (DurableOutbox.empty() && State->DurableTicket() >= ticket) {
        if (const auto node = Nodes.find(to); node != Nodes.end()) (void)node->second->TrySend(std::move(message));
        return;
    }
    DurableOutbox.push_back({ticket, to, std::move(message)});
}

void TRaft::SendAfterHeld(uint32_t to, TMessageHolder<TMessage> message) {
    if (DurableOutbox.empty()) {
        if (const auto node = Nodes.find(to); node != Nodes.end()) (void)node->second->TrySend(std::move(message));
        return;
    }
    // Released right after the newest held message, without waiting for
    // anything newer to become durable.
    DurableOutbox.push_back({DurableOutbox.back().Ticket, to, std::move(message)});
}

void TRaft::ReleaseDurableMessages() {
    const auto durable = State->DurableTicket();
    // A leader's own copy counts toward commit only once durable, so a
    // completion can commit entries.
    if (durable != LastReleasedDurableTicket) {
        LastReleasedDurableTicket = durable;
        if (StateName == EState::LEADER) AdvanceLeaderCommit();
    }
    while (!DurableOutbox.empty() && DurableOutbox.front().Ticket <= durable) {
        auto message = std::move(DurableOutbox.front());
        DurableOutbox.pop_front();
        if (const auto node = Nodes.find(message.To); node != Nodes.end())
            (void)node->second->TrySend(std::move(message.Message));
    }
}

std::vector<uint32_t> TRaft::SilentVoters(ITimeSource::Time now, ITimeSource::Time::duration silence) const {
    std::vector<uint32_t> silent;
    if (StateName != EState::LEADER) return silent;
    for (const auto id : Voters) {
        if (id == Id || !Nodes.contains(id)) continue;
        auto since = VolatileState->LeaderSince;
        if (const auto it = VolatileState->QuorumResponseTime.find(id); it != VolatileState->QuorumResponseTime.end())
            since = std::max(since, it->second);
        if (now >= since && now - since >= silence) silent.push_back(id);
    }
    return silent;
}

std::optional<uint32_t> TRaft::LeaderMissingAnswers(ITimeSource::Time now, ITimeSource::Time::duration silence) const {
    const auto& watch = VolatileState->AnswerWatch;
    if (StateName != EState::FOLLOWER || watch.Term != State->CurrentTerm || !watch.Leader ||
        watch.Leader != VolatileState->LeaderId || watch.BehindSince == ITimeSource::Max ||
        now < watch.BehindSince || now - watch.BehindSince < silence)
        return std::nullopt;
    return watch.Leader;
}

bool TRaft::IsDrainingForTransfer() const {
    return StateName == EState::LEADER && VolatileState->DrainingTransfer.has_value();
}

void TRaft::StartLeaderLease(ITimeSource::Time now) {
    if (!LogLimits.LeaderLease || LeaderLeaseStarted) return;
    LeaderLeaseStarted = true;
    // This node may have answered a leader before it restarted, and that
    // leader may have reported a lease which counts on it refusing
    // pre-votes. It no longer knows when, so it refuses for one election
    // timeout from now.
    if (VolatileState->LeaderContactDue != ITimeSource::Max)
        VolatileState->LeaderContactDue = std::max(VolatileState->LeaderContactDue, LeaderContactDeadline(now));
}

std::optional<ITimeSource::Time> TRaft::LeaderLeaseQuorumSent(ITimeSource::Time now) const {
    // The leader itself refuses pre-votes while it leads, and after
    // ExpireLeadership until the lease it reported ends.
    return VotingQuorum->Threshold([&](uint32_t id) -> std::optional<ITimeSource::Time> {
        if (id == Id) return now;
        const auto it = VolatileState->LeaseAckSent.find(id);
        if (it == VolatileState->LeaseAckSent.end() || now < it->second) return std::nullopt;
        return it->second;
    });
}

std::chrono::milliseconds TRaft::IssueLeaderLease(ITimeSource::Time now) {
    using std::chrono::milliseconds;
    if (!LogLimits.LeaderLease || StateName != EState::LEADER || !IsVoter(Id) ||
        VolatileState->DrainingTransfer || VolatileState->LeadershipTransfer)
        return milliseconds::zero();
    const auto sent = LeaderLeaseQuorumSent(now);
    if (!sent) return milliseconds::zero();
    const auto end = LeaderContactDeadline(*sent);
    if (end <= now) return milliseconds::zero();
    // Round down, so the reported lease never outlasts the one counted here.
    const auto remaining = std::chrono::duration_cast<milliseconds>(end - now);
    if (remaining <= milliseconds::zero()) return milliseconds::zero();
    VolatileState->LeaseIssuedUntil = std::max(VolatileState->LeaseIssuedUntil, now + remaining);
    return remaining;
}

void TRaft::TransferLeadership(uint32_t target, ITimeSource::Time now) {
    if (StateName == EState::LEADER && VolatileState->DrainingTransfer &&
        VolatileState->DrainingTransfer->TargetId == target)
        return;
    const auto leaseEnd = std::max(now, VolatileState->LeaseIssuedUntil);
    if (CheckTransferTarget(target) && now >= leaseEnd) {
        HandOverLeadership(target, now);
        return;
    }
    // Under steady writes the target never holds the complete log, since
    // each write moves it on (randomized simulation, isolated transfers).
    // Stop accepting writes and hand over once it catches up, and once the
    // leases this leader reported have expired: the target campaigns at
    // once, without the pre-votes those leases rely on.
    VolatileState->DrainingTransfer = TVolatileState::TDrainingTransfer{
        .TargetId = target,
        .Deadline = leaseEnd + LogLimits.ElectionTimeout,
    };
}

void TRaft::ProgressDrainingTransfer(ITimeSource::Time now) {
    if (StateName != EState::LEADER || !VolatileState->DrainingTransfer) return;
    const auto target = VolatileState->DrainingTransfer->TargetId;
    bool caughtUp = false;
    try {
        caughtUp = CheckTransferTarget(target);
    } catch (const std::exception&) {
        // The configuration no longer allows this transfer: resume writes.
        VolatileState->DrainingTransfer.reset();
        return;
    }
    if (caughtUp && now >= VolatileState->LeaseIssuedUntil) {
        VolatileState->DrainingTransfer.reset();
        HandOverLeadership(target, now);
    } else if (now >= VolatileState->DrainingTransfer->Deadline) {
        VolatileState->DrainingTransfer.reset();
    } else {
        // A target that holds the whole log learns the commit index only from
        // the next AppendEntries; send it now rather than at the heartbeat.
        const auto match = VolatileState->MatchIndex.find(target);
        const auto node = Nodes.find(target);
        if (match != VolatileState->MatchIndex.end() && match->second >= State->LastLogIndex &&
            node != Nodes.end() && VolatileState->NextIndex[target] > State->SnapshotIndex &&
            VolatileState->HeartbeatDue[target] > now) {
            VolatileState->HeartbeatDue[target] = now + LogLimits.HeartbeatInterval;
            VolatileState->RpcDue[target] = now + LogLimits.RpcTimeout;
            (void)SendAppendEntries(target, *node->second);
        }
    }
}

void TRaft::HandOverLeadership(uint32_t target, ITimeSource::Time now) {
    const auto& joint = Configuration->Committed;
    auto request = NewHoldedMessage(
        TMessageEx{.Src = Id, .Dst = target, .Term = State->CurrentTerm},
        TTimeoutNowRequest{
            .LeaderId = Id, .TargetId = target,
            .LastLogIndex = State->LastLogIndex, .LastLogTerm = State->LastLogTerm,
            .CommitIndex = VolatileState->CommitIndex, .CommitTerm = State->LogTerm(VolatileState->CommitIndex),
            .ConfigurationIndex = joint.ConfigurationIndex(), .ConfigurationTerm = joint.ConfigurationTerm(),
        });

    // Stop issuing writes before asking the target to campaign. Retry while
    // this node remains a follower; the ordinary election timeout is fallback.
    Become(EState::FOLLOWER);
    VolatileState->LeaderId = 0;
    VolatileState->ElectionDue = MakeElection(now);
    VolatileState->LeaderContactDue = now;
    VolatileState->LeadershipTransfer = TVolatileState::TLeadershipTransfer{
        .TargetId = target,
        .LastLogIndex = State->LastLogIndex,
        .LastLogTerm = State->LastLogTerm,
        .CommitIndex = VolatileState->CommitIndex,
        .CommitTerm = State->LogTerm(VolatileState->CommitIndex),
        .ConfigurationIndex = joint.ConfigurationIndex(),
        .ConfigurationTerm = joint.ConfigurationTerm(),
        .RetryDue = now + LogLimits.LeadershipTransferRetry,
    };
    VolatileState->SnapshotRpcs.clear();
    VolatileState->PendingAppendRpcs.clear();
    VolatileState->Replicating.clear();
    VolatileState->ConfigurationBarrierRpcs.clear();
    DiscardIncomingSnapshot();
    EncodedSnapshot.reset();
    EncodedSnapshotIndex = 0;
    (void)Nodes.at(target)->TrySend(std::move(request));
}

void TRaft::OnTimeoutNow(ITimeSource::Time now, TMessageHolder<TTimeoutNowRequest>) {
    // ValidateRpc has established that the recognized old leader is excluded
    // from the committed new set and that this node has the exact transfer
    // boundary. Reuse the normal election path so term persistence, vote
    // clearing and joint-quorum arithmetic stay identical to timeout elections.
    StartPreVote(now);
    // The validated, committed transfer instruction authorizes skipping only
    // the pre-vote probe. Real RequestVote grants still need the active quorum.
    StartElection(now);
    ProcessTimeout(now);
}

void TRaft::OnConfigurationBarrier(TMessageHolder<TConfigurationBarrierRequest> request) {
    const auto encodedSnapshotLimit = request->Padding &
        ~TAppendEntriesResponse::SupportsApplicationSnapshotInstall;
    const auto certifiedSnapshotLimit = encodedSnapshotLimit
        ? uint64_t(encodedSnapshotLimit) * TAppendEntriesResponse::SnapshotSizeUnitBytes
        : uint64_t(TSnapshot::LegacyMaxBytes);
    // A request of an older term certifies nothing for this one; its answer
    // carries only the term, as for AppendEntries.
    const bool currentTerm = request->Term == State->CurrentTerm;
    const bool accepted = currentTerm &&
        (request->Padding & TAppendEntriesResponse::SupportsApplicationSnapshotInstall) &&
        LocalApplicationSnapshotInstallSupport && certifiedSnapshotLimit <= LocalSnapshotSizeLimit() &&
        StateName == EState::FOLLOWER && IsVoter(request->LeaderId) &&
        VolatileState->LeaderId == request->LeaderId && Configuration &&
        !Configuration->HasUncommittedConfiguration() &&
        Configuration->Committed.ConfigurationIndex() == request->ConfigurationIndex &&
        Configuration->Committed.ConfigurationTerm() == request->ConfigurationTerm;
    if (accepted) {
        VolatileState->CompactionSafeConfigurationTerm = request->Term;
        VolatileState->CompactionSafeMaxSnapshotBytes = certifiedSnapshotLimit;
        if (!request->ConfigurationIndex) {
            VolatileState->HasCompactionSafeInitialConfigurationBarrier = true;
        } else {
            VolatileState->CompactionSafeConfigurationIndex = std::max(
                VolatileState->CompactionSafeConfigurationIndex, request->ConfigurationIndex);
        }
    }
    auto reply = NewHoldedMessage(
        TMessageEx{.Src = Id, .Dst = request->Src, .Term = State->CurrentTerm,
            .Seqno = currentTerm ? request->Seqno : 0},
        TConfigurationBarrierResponse{
            .ConfigurationIndex = request->ConfigurationIndex,
            .ConfigurationTerm = request->ConfigurationTerm,
            .Accepted = uint32_t(accepted),
        });
    (void)Nodes.at(reply->Dst)->TrySend(std::move(reply));
}

void TRaft::OnConfigurationBarrier(ITimeSource::Time now,
        TMessageHolder<TConfigurationBarrierResponse> response) {
    auto found = VolatileState->ConfigurationBarrierRpcs.find(response->Src);
    if (found == VolatileState->ConfigurationBarrierRpcs.end()) return;
    const auto pending = found->second;
    if (pending.Seqno != response->Seqno ||
        pending.ConfigurationIndex != response->ConfigurationIndex ||
        pending.ConfigurationTerm != response->ConfigurationTerm) return;
    RecordLeadershipResponse(now, response->Src);
    VolatileState->ConfigurationBarrierRpcs.erase(found);
    if (response->Accepted) {
        VolatileState->ConfigurationBarrierAckIndex[response->Src] = std::max(
            VolatileState->ConfigurationBarrierAckIndex[response->Src], response->ConfigurationIndex);
        VolatileState->ConfigurationBarrierAckDue[response->Src] =
            now + LogLimits.ConfigurationBarrierRefresh;
    } else {
        VolatileState->ConfigurationBarrierAckIndex.erase(response->Src);
        VolatileState->ConfigurationBarrierAckDue.erase(response->Src);
    }
}

void TRaft::MaybeDistributeConfigurationBarrier(ITimeSource::Time now) {
    if (StateName != EState::LEADER || !LocalApplicationSnapshotInstallSupport || !Configuration ||
        Configuration->HasUncommittedConfiguration()) return;
    const auto index = Configuration->Committed.ConfigurationIndex();
    const auto term = Configuration->Committed.ConfigurationTerm();
    uint64_t maxSnapshotBytes = LocalSnapshotImageLimit();
    const auto* certificate = UsableCompactionCertificate();
    for (auto voter : Voters) {
        if (voter == Id) continue;
        const auto capability = VolatileState->PeerCapabilities.find(voter);
        // A peer advertises what it can receive; this leader's own route to
        // it bounds what it can send. A route that is down or negotiating is
        // unknown and leaves the peer's limit standing.
        const auto formatLimit = PeerRouteSnapshotLimit(voter);
        if (capability == VolatileState->PeerCapabilities.end() ||
                capability->second.Term != State->CurrentTerm) {
            // Not heard from this term: only a usable certificate can vouch.
            const auto* certified = certificate ? certificate->Find(voter) : nullptr;
            if (!certified || !certified->InstallSnapshot || !certified->ApplicationSnapshotInstall) return;
            maxSnapshotBytes = std::min(maxSnapshotBytes, std::min(certified->MaxSnapshotBytes, formatLimit));
            continue;
        }
        const auto ack = VolatileState->CommitAckIndex.find(voter);
        if (ack == VolatileState->CommitAckIndex.end() || ack->second < index) return;
        const auto lastSent = VolatileState->LastSentSeqno.find(voter);
        if (lastSent == VolatileState->LastSentSeqno.end() ||
            capability->second.Term != State->CurrentTerm ||
            !capability->second.ConfigurationBarrier ||
            !capability->second.InstallSnapshot ||
            !capability->second.ApplicationSnapshotInstall ||
            capability->second.AppendAckSeqno != lastSent->second) return;
        maxSnapshotBytes = std::min(maxSnapshotBytes,
            std::min(capability->second.MaxSnapshotBytes, formatLimit));
    }

    if (VolatileState->CompactionSafeMaxSnapshotBytes != maxSnapshotBytes) {
        VolatileState->CompactionSafeMaxSnapshotBytes = maxSnapshotBytes;
        VolatileState->ConfigurationBarrierRpcs.clear();
        VolatileState->ConfigurationBarrierAckIndex.clear();
        VolatileState->ConfigurationBarrierAckDue.clear();
    }
    if (maxSnapshotBytes < TAppendEntriesResponse::SnapshotSizeUnitBytes) return;

    VolatileState->CompactionSafeConfigurationIndex = std::max(
        VolatileState->CompactionSafeConfigurationIndex, index);
    for (auto voter : Voters) {
        if (voter == Id || !Nodes.contains(voter)) continue;
        const auto acked = VolatileState->ConfigurationBarrierAckIndex.find(voter);
        const auto ackDue = VolatileState->ConfigurationBarrierAckDue.find(voter);
        if (acked != VolatileState->ConfigurationBarrierAckIndex.end() && acked->second >= index &&
            ackDue != VolatileState->ConfigurationBarrierAckDue.end() && now < ackDue->second) continue;
        const auto pending = VolatileState->ConfigurationBarrierRpcs.find(voter);
        if (pending != VolatileState->ConfigurationBarrierRpcs.end() &&
            pending->second.ConfigurationIndex == index && pending->second.ConfigurationTerm == term &&
            now < pending->second.Due) continue;

        const auto seqno = NextSeqno();
        auto request = NewHoldedMessage(
            TMessageEx{.Src = Id, .Dst = voter, .Term = State->CurrentTerm, .Seqno = seqno},
            TConfigurationBarrierRequest{
                .LeaderId = Id,
                .Padding = TAppendEntriesResponse::EncodeConfigurationBarrierSnapshotLimit(
                    maxSnapshotBytes, TSnapshot::LegacyMaxBytes, true),
                .ConfigurationIndex = index,
                .ConfigurationTerm = term,
            });
        VolatileState->ConfigurationBarrierRpcs[voter] = {
            seqno, index, term, now + LogLimits.RpcTimeout};
        (void)Nodes.at(voter)->TrySend(std::move(request));
    }
}

uint32_t TRaft::GetLeaderId() const {
    return VolatileState->LeaderId;
}

uint64_t TRaft::GetLastIndex() const {
    return State->LastLogIndex;
}

std::vector<uint32_t> TRaft::GetVoterIds() const { return Voters; }

TConfigurationScan TRaft::GetConfigurationState() const {
    if (!Configuration) throw std::logic_error("Missing validated configuration state");
    return *Configuration;
}

TCompactionMembershipReadiness TRaft::CheckCompactionMembershipReadiness() const {
    TCompactionMembershipReadiness readiness;
    readiness.IsLeader = StateName == EState::LEADER;
    readiness.IsActiveVoter = IsVoter(Id);
    readiness.LocalApplicationSnapshotInstallSupported = LocalApplicationSnapshotInstallSupport;
    if (!Configuration || !readiness.IsActiveVoter) return readiness;

    readiness.ConfigurationIndex = Configuration->Committed.ConfigurationIndex();
    if (readiness.IsLeader) {
        const auto* certificate = UsableCompactionCertificate();
        for (auto voter : Voters) {
            if (voter == Id) continue;
            const auto facts = VoterCompactionFacts(voter, certificate);
            if (!facts.Known || !facts.InstallSnapshot)
                readiness.ActiveVotersWithoutSnapshotInstallSupport.push_back(voter);
            if (!facts.Known || !facts.ApplicationSnapshotInstall)
                readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport.push_back(voter);
            if (readiness.ConfigurationIndex && !facts.AcknowledgedConfiguration)
                readiness.ActiveVotersWithoutConfigurationAck.push_back(voter);
        }
    } else if (Voters.size() > 1) {
        readiness.RequiresLeaderAcknowledgementBarrier = true;
        const bool currentTermCertificate =
            VolatileState->CompactionSafeConfigurationTerm == State->CurrentTerm;
        readiness.HasLeaderAcknowledgementBarrier = currentTermCertificate && (readiness.ConfigurationIndex
            ? VolatileState->CompactionSafeConfigurationIndex >= readiness.ConfigurationIndex
            : VolatileState->HasCompactionSafeInitialConfigurationBarrier);
    } else {
        readiness.HasLeaderAcknowledgementBarrier = true;
    }
    return readiness;
}

bool TRaft::IsVoter(uint32_t id) const { return std::binary_search(Voters.begin(), Voters.end(), id); }

void TRaft::AddLearnerTarget(uint32_t id, std::shared_ptr<INode> node) {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can stage a learner");
    if (!State->SupportsVoterBinding() || State->GetBoundVoters() != InitialVoters)
        throw std::logic_error("Learner staging requires a bound voter configuration");
    RegisterPeerTarget(id, std::move(node));
}

void TRaft::RegisterPeerTarget(uint32_t id, std::shared_ptr<INode> node) {
    if (!id || id == Id || !node || Nodes.contains(id) || IsVoter(id) ||
        std::binary_search(Learners.begin(), Learners.end(), id))
        throw std::invalid_argument("Invalid or duplicate peer target");
    if (Nodes.size() >= size_t(INT_MAX)) throw std::overflow_error("Too many replication targets");
    // Build all allocating changes before publishing any part of the target.
    auto nodes = Nodes;
    auto learners = Learners;
    auto nextIndex = VolatileState->NextIndex;
    nodes.emplace(id, std::move(node));
    learners.insert(std::lower_bound(learners.begin(), learners.end(), id), id);
    nextIndex.emplace(id, State->LastLogIndex + 1);
    Nodes.swap(nodes); Learners.swap(learners); VolatileState->NextIndex.swap(nextIndex);
    Npeers = int(Nodes.size());
}

void TRaft::ReplacePeerTarget(uint32_t id, std::shared_ptr<INode> node) {
    if (!id || id == Id || !node)
        throw std::invalid_argument("Invalid replacement peer target");
    auto peer = Nodes.find(id);
    if (peer == Nodes.end() || peer->second == node)
        throw std::invalid_argument("Unknown or unchanged peer target");
    const bool replacingVoter = IsVoter(id);
    auto nextIndex = VolatileState->NextIndex.find(id);
    if (nextIndex == VolatileState->NextIndex.end())
        throw std::logic_error("Peer target has no replication progress");

    // Allocate timer entries before publishing the endpoint. A failed
    // allocation cannot publish the new endpoint or discard peer evidence.
    auto heartbeatDue = VolatileState->HeartbeatDue.try_emplace(id).first;
    auto rpcDue = VolatileState->RpcDue.try_emplace(id).first;
    auto batchSize = VolatileState->BatchSize.try_emplace(id, 1).first;
    auto backOff = VolatileState->BackOff.try_emplace(id, 1).first;

    peer->second = std::move(node);
    nextIndex->second = State->LastLogIndex + 1;
    heartbeatDue->second = ITimeSource::Time{};
    rpcDue->second = ITimeSource::Time{};
    batchSize->second = 1;
    backOff->second = 1;
    VolatileState->MatchIndex.erase(id);
    VolatileState->CommitAckIndex.erase(id);
    VolatileState->ReadAckSeqno.erase(id);
    VolatileState->LastSentSeqno.erase(id);
    VolatileState->PendingAppendRpcs.erase(id);
    VolatileState->Replicating.erase(id);
    VolatileState->LastPipelinedBatch.erase(id);
    VolatileState->BackOffSeqno.erase(id);
    VolatileState->SnapshotRpcs.erase(id);
    VolatileState->ConfigurationBarrierRpcs.erase(id);
    VolatileState->ConfigurationBarrierAckIndex.erase(id);
    VolatileState->ConfigurationBarrierAckDue.erase(id);
    VolatileState->PeerCapabilities.erase(id);
    VolatileState->QuorumResponseTime.erase(id);
    VolatileState->Votes.erase(id);
    if (VolatileState->LeadershipTransfer && VolatileState->LeadershipTransfer->TargetId == id)
        VolatileState->LeadershipTransfer.reset();

    if (replacingVoter) {
        // The snapshot safety proof included every active voter's capabilities
        // and acknowledgements. A learner is outside that proof, so replacing
        // one must not expire an otherwise valid all-voter certificate.
        VolatileState->CompactionSafeConfigurationIndex = 0;
        VolatileState->CompactionSafeConfigurationTerm = 0;
        VolatileState->HasCompactionSafeInitialConfigurationBarrier = false;
    }
}

std::shared_ptr<INode> TRaft::RemoveLearnerTarget(uint32_t id) {
    if (StateName != EState::LEADER) throw std::logic_error("Only a leader can remove a learner target");
    return UnregisterPeerTarget(id);
}

std::shared_ptr<INode> TRaft::UnregisterPeerTarget(uint32_t id) {
    auto learner = std::lower_bound(Learners.begin(), Learners.end(), id);
    auto peer = Nodes.find(id);
    if (id == Id || learner == Learners.end() || *learner != id || peer == Nodes.end() || IsVoter(id))
        throw std::invalid_argument("Unknown or active-voter peer target");
    auto node = peer->second;
    Nodes.erase(peer); Learners.erase(learner);
    VolatileState->NextIndex.erase(id); VolatileState->MatchIndex.erase(id);
    VolatileState->CommitAckIndex.erase(id);
    VolatileState->ReadAckSeqno.erase(id); VolatileState->LastSentSeqno.erase(id);
    VolatileState->QuorumResponseTime.erase(id);
    VolatileState->PendingAppendRpcs.erase(id); VolatileState->SnapshotRpcs.erase(id);
    VolatileState->Replicating.erase(id); VolatileState->LastPipelinedBatch.erase(id);
    VolatileState->BackOffSeqno.erase(id);
    VolatileState->ConfigurationBarrierRpcs.erase(id);
    VolatileState->ConfigurationBarrierAckIndex.erase(id);
    VolatileState->ConfigurationBarrierAckDue.erase(id);
    VolatileState->PeerCapabilities.erase(id);
    VolatileState->HeartbeatDue.erase(id); VolatileState->RpcDue.erase(id);
    VolatileState->BatchSize.erase(id); VolatileState->BackOff.erase(id);
    VolatileState->Votes.erase(id);
    Npeers = int(Nodes.size());
    return node;
}

bool TRaft::IsLearnerCaughtUp(uint32_t id) const {
    if (StateName != EState::LEADER || !std::binary_search(Learners.begin(), Learners.end(), id) ||
        VolatileState->CommitIndex == 0 || State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm) return false;
    auto match = VolatileState->MatchIndex.find(id);
    return match != VolatileState->MatchIndex.end() && match->second >= State->LastLogIndex;
}

uint64_t TRaft::LearnerPromotionBoundary() const {
    if (StateName != EState::LEADER || State->LastLogTerm != State->CurrentTerm) return 0;
    // Terms never decrease along the log: find this term's first entry. When
    // the snapshot already ends in this term, that entry lies inside it and
    // the snapshot boundary, which is committed, stands in for it.
    uint64_t termStart = 0;
    if (State->SnapshotIndex && State->SnapshotTerm == State->CurrentTerm) {
        termStart = State->SnapshotIndex;
    } else {
        uint64_t low = State->SnapshotIndex + 1, high = State->LastLogIndex;
        while (low < high) {
            const auto middle = low + (high - low) / 2;
            if (State->LogTerm(middle) == State->CurrentTerm) high = middle;
            else low = middle + 1;
        }
        if (low <= State->LastLogIndex && State->LogTerm(low) == State->CurrentTerm) termStart = low;
    }
    if (!termStart) return 0;
    const auto configurationIndex = Configuration ? Configuration->Committed.ConfigurationIndex() : 0;
    return std::max(termStart, configurationIndex);
}

// The learner has acknowledged, to this leader (whose volatile progress starts
// empty in each term), the log through a boundary that client writes do not
// move and learned that it is committed: the later of the committed
// configuration entry, which the joint entry will name as its predecessor, and
// this leader's first entry, which keeps the proof from an earlier leader out.
// Requiring the current commit index instead would never be met under steady
// writes, since a new commit index travels with the next entry. The learner
// must also still be answering: a successful AppendEntries reply within the
// leadership expiration, so that an unreachable learner is not promoted.
bool TRaft::IsLearnerCommitAcknowledged(uint32_t id) const {
    if (StateName != EState::LEADER || !std::binary_search(Learners.begin(), Learners.end(), id) ||
        VolatileState->CommitIndex == 0 || State->LogTerm(VolatileState->CommitIndex) != State->CurrentTerm)
        return false;
    const auto boundary = LearnerPromotionBoundary();
    if (!boundary || boundary > VolatileState->CommitIndex) return false;
    const auto answered = VolatileState->AppendSuccessTime.find(id);
    if (answered == VolatileState->AppendSuccessTime.end() || (LastRaftTime > answered->second &&
            LastRaftTime - answered->second >= LogLimits.LeadershipExpiration))
        return false;
    const auto match = VolatileState->MatchIndex.find(id);
    const auto commitAck = VolatileState->CommitAckIndex.find(id);
    return match != VolatileState->MatchIndex.end() && match->second >= boundary &&
        commitAck != VolatileState->CommitAckIndex.end() && commitAck->second >= boundary;
}

TSnapshot TRaft::Compact() {
    return *CompactShared();
}

std::shared_ptr<const TSnapshot> TRaft::CompactShared() {
    if (!State->SupportsSnapshots()) throw std::logic_error("Storage cannot compact snapshots");
    // Remember the newest committed membership target before compaction
    // drops its entry (the scan never looks below the snapshot); a KV leader
    // compacting between two scans missed one (randomized KV harness, seed
    // 1500008).
    (void)GetCommittedMembershipTarget();
    const auto membershipReadiness = CheckCompactionMembershipReadiness();
    if (!membershipReadiness.ActiveVotersWithoutSnapshotInstallSupport.empty())
        throw std::logic_error("Compaction requires every active voter to advertise InstallSnapshot support");
    if (!membershipReadiness.ActiveVotersWithoutApplicationSnapshotInstallSupport.empty())
        throw std::logic_error("Compaction requires every active voter to support application snapshot installation");
    if (!membershipReadiness.LocalApplicationSnapshotInstallSupported)
        throw std::logic_error("Compaction requires the local application to support snapshot installation");
    if (!membershipReadiness.ActiveVotersWithoutConfigurationAck.empty())
        throw std::logic_error("Compaction requires every active voter to acknowledge the committed configuration");
    if (membershipReadiness.RequiresLeaderAcknowledgementBarrier &&
        !membershipReadiness.HasLeaderAcknowledgementBarrier)
        throw std::logic_error("Compaction requires the leader's all-voter configuration acknowledgement barrier");
    auto application = SnapshotApplication.lock();
    if (!application) throw std::logic_error("Compaction requires a bound application");
    if (!application->SupportsApplicationSnapshotInstall())
        throw std::logic_error("Compaction requires the local application to support snapshot installation");
    if (application->LastAppliedIndex == State->SnapshotIndex && State->GetSnapshot()) return State->GetSnapshot();
    std::unordered_set<uint64_t> pinnedGenerations;
    for (const auto& [_, rpc] : VolatileState->SnapshotRpcs)
        if (rpc.Snapshot) pinnedGenerations.insert(rpc.Snapshot->Index);
    if (pinnedGenerations.size() >= TVolatileState::MaxPinnedSnapshotGenerations)
        throw TCompactionDeferred("Compaction deferred while snapshot transfers pin multiple generations");
    uint64_t maxSnapshotBytes = LocalSnapshotImageLimit();
    // Which limit applies, for the deferral message.
    std::string limitSource = "this node's image limit";
    if (membershipReadiness.IsLeader) {
        const auto* certificate = UsableCompactionCertificate();
        for (auto voter : Voters) {
            if (voter == Id) continue;
            const auto facts = VoterCompactionFacts(voter, certificate);
            const auto limit = facts.Known
                ? std::min(facts.MaxSnapshotBytes, PeerRouteSnapshotLimit(voter))
                : uint64_t(TSnapshot::LegacyMaxBytes);
            if (limit < maxSnapshotBytes) {
                maxSnapshotBytes = limit;
                limitSource = "voter " + std::to_string(voter) + (!facts.Known ? " (unknown, legacy limit)"
                    : facts.Fresh ? " (this term)" : " (compaction certificate)");
            }
        }
    } else if (membershipReadiness.RequiresLeaderAcknowledgementBarrier) {
        maxSnapshotBytes = VolatileState->CompactionSafeMaxSnapshotBytes;
        limitSource = "the leader's configuration barrier";
    } else if (!membershipReadiness.IsActiveVoter) {
        // Learners have no all-voter certificate. Keep their locally compacted
        // image consumable by legacy voters if this node is later promoted.
        maxSnapshotBytes = TSnapshot::LegacyMaxBytes;
        limitSource = "the learner legacy limit";
    }
    const auto tooLarge = [&](uint64_t bytes) {
        return TCompactionDeferred("Snapshot exceeds the maximum size accepted by an active voter: " +
            std::to_string(bytes) + " bytes, limit " + std::to_string(maxSnapshotBytes) + " from " + limitSource);
    };
    TCompactionTimings timings;
    auto phase = std::chrono::steady_clock::now();
    const auto lap = [&](std::chrono::nanoseconds& slot) {
        const auto now = std::chrono::steady_clock::now();
        slot = now - phase;
        phase = now;
    };
    // The image is at least its payload, so a payload bound above the voters'
    // limit defers before capture rather than after writing the whole image.
    if (const auto bound = application->SnapshotSizeUpperBound(); bound && *bound > maxSnapshotBytes)
        throw tooLarge(*bound);
    lap(timings.Bound);
    auto captured = CaptureSnapshot(*this, *application, SnapshotInstallBudget,
        LogLimits.SnapshotStagingBudget ? LogLimits.SnapshotStagingBudget : SnapshotInstallBudget,
        LogLimits.SnapshotStagingDirectory, LocalSnapshotImageLimit());
    lap(timings.Capture);
    auto snapshot = std::make_shared<const TSnapshot>(std::move(captured));
    // A capture held in memory has no checksum yet: durable storage computes
    // it as it writes the payload, off this worker with asynchronous
    // compaction. Its size does not depend on the checksum, so a placeholder
    // serves the limit check, and a transfer encodes the image when it starts.
    const auto* held = dynamic_cast<const ISnapshotDataHeldCapture*>(snapshot->DataSource.get());
    const bool deferChecksum = held && !held->KnownPayloadChecksum();
    const auto encoding = deferChecksum
        ? PrepareSnapshotEncoding(*snapshot, TSnapshot::MaxConfigurationTransitions, true, 0)
        : EncodeLocalSnapshot(snapshot);
    lap(timings.Encode);
    // A wait, not an error: voters' limits rise again once they reconnect and
    // renegotiate (a peer briefly without manifest support certifies only
    // MaxBytes), or a voter with a smaller limit leaves the voter set.
    if (SnapshotEncodingSize(*encoding) > maxSnapshotBytes)
        throw tooLarge(SnapshotEncodingSize(*encoding));
    if (snapshot->DataSource && LogLimits.TrustLocalSnapshotImages) {
        // The application's own image, trusted by configuration.
    } else if (snapshot->DataSource) {
        // Validate through the range-based installer when available. Legacy
        // application validators still receive a materialized payload.
        auto validation = PrepareApplicationSnapshotInstallation(*application, *snapshot);
        (void)validation;
    } else {
        application->ValidateSnapshot(snapshot->Data, snapshot->Index);
    }
    lap(timings.Validate);
    auto stagedApplicationGeneration = PrepareApplicationSnapshotGeneration(*application, *snapshot);
    std::optional<TApplicationSnapshotGenerationReference> generationReference;
    // PrepareApplicationSnapshotGeneration checked this reference's digest
    // against *snapshot; storage need not hash the image again.
    std::optional<TApplicationSnapshotGenerationReference> verifiedReference;
    if (stagedApplicationGeneration) {
        verifiedReference = stagedApplicationGeneration->Reference();
        generationReference = stagedApplicationGeneration->Reference();
        stagedApplicationGeneration->Publish();
    }
    AdvanceCommitIndex(VolatileState->CommitIndex);
    // The snapshot hides the prefix, so remember a certificate in it first
    // and store it with the boundary.
    auto certificate = SnapshotCompactionCertificate(snapshot->Index);
    TRaftInstallSnapshotPermit permit;
    permit.VerifiedSnapshot = snapshot.get();
    permit.VerifiedReference = std::move(verifiedReference);
    permit.Local = true;
    State->InstallRaftSnapshot(snapshot, permit, std::move(generationReference), std::move(certificate));
    if (stagedApplicationGeneration) stagedApplicationGeneration->Activate();
    RebuildUncommittedLogUsage();
    ConfigurationBaseline = snapshot->StableConfiguration
        ? TConfigurationHistory::FromStableSnapshot(*snapshot)
        : snapshot->IsJoint()
            ? TConfigurationHistory::FromJointSnapshot(*snapshot)
            // A snapshot without configuration metadata names the committed
            // voters. Voters also includes a pending joint entry's new set.
            : TConfigurationHistory::Stable(snapshot->Voters, 0, 0, snapshot->Index, snapshot->Term);
    RefreshConfiguration(VolatileState->CommitIndex);
    // Outstanding transfers own their immutable encoding metadata; discard any
    // otherwise-retained metadata for the old local snapshot, and keep the
    // default encoding just computed so a transfer can start without
    // reading the image again.
    if (deferChecksum) EncodedSnapshot.reset();
    else EncodedSnapshot = encoding;
    EncodedSnapshotExtendedHistory.reset();
    EncodedSnapshotLegacyHistory.reset();
    EncodedSnapshotLineage.reset();
    EncodedSnapshotBaseFormat.reset();
    EncodedSnapshotIndex = deferChecksum ? 0 : snapshot->Index;
    EncodedSnapshotExtendedHistoryIndex = 0;
    EncodedSnapshotLegacyHistoryIndex = 0;
    EncodedSnapshotLineageIndex = 0;
    EncodedSnapshotBaseFormatIndex = 0;
    lap(timings.Install);
    timings.Index = snapshot->Index;
    timings.ImageBytes = SnapshotEncodingSize(*encoding);
    CompactionTimings = timings;
    return snapshot;
}

std::shared_ptr<const TSnapshotEncoding> TRaft::EncodeLocalSnapshot(
        const std::shared_ptr<const TSnapshot>& snapshot, size_t maxConfigurationTransitions,
        bool includeMembershipHistory) {
    // The weak pointer only matches the live object the CRC was computed
    // from; a replaced snapshot, even at the same index, is read again.
    if (PayloadChecksumSnapshot.lock() != snapshot) {
        PayloadChecksum = SnapshotPayloadChecksum(*snapshot);
        PayloadChecksumSnapshot = snapshot;
    }
    return PrepareSnapshotEncoding(*snapshot, maxConfigurationTransitions,
        includeMembershipHistory, PayloadChecksum);
}

bool TRaft::SnapshotTransferAwaitsFormat(uint32_t nodeId) const {
    const auto peer = Nodes.find(nodeId);
    if (peer == Nodes.end() || !peer->second) return false;
    // Until the transport knows the peer's formats, a chunk would go out in
    // the legacy format (and an image above its limit would count as too big).
    if (const auto* resume = dynamic_cast<const ISnapshotTransferResumeNode*>(peer->second.get());
            resume && resume->SnapshotTransferCapabilitiesPending())
        return true;
    // A transfer that sent ranges keeps them: a connection that fell back to
    // the legacy format after a failed probe is reprobed within seconds, and
    // idle expiry ends the wait if the peer really lost range support.
    const auto rpc = VolatileState->SnapshotRpcs.find(nodeId);
    return rpc != VolatileState->SnapshotRpcs.end() && rpc->second.ManifestProtocol &&
        !peer->second->SupportsSnapshotTransferManifest();
}

TMessageHolder<TMessage> TRaft::CreateInstallSnapshot(uint32_t nodeId) {
    if (SnapshotTransferAwaitsFormat(nodeId)) return {};
    const auto capability = VolatileState->PeerCapabilities.find(nodeId);
    const auto maxSnapshotBytes = capability == VolatileState->PeerCapabilities.end()
        ? uint64_t(TSnapshot::LegacyMaxBytes) : capability->second.MaxSnapshotBytes;
    auto& rpc = VolatileState->SnapshotRpcs[nodeId];
    if (!rpc.Snapshot) {
        auto snapshot = State->GetSnapshot();
        if (!snapshot) throw std::logic_error("Missing snapshot for compacted log");
        const auto capability = VolatileState->PeerCapabilities.find(nodeId);
        const bool supportsFullHistory = capability != VolatileState->PeerCapabilities.end() &&
            capability->second.SnapshotHistory1024;
        const bool supportsExtendedHistory = supportsFullHistory ||
            (capability != VolatileState->PeerCapabilities.end() &&
                capability->second.SnapshotHistory256);
        const bool supportsLegacyHistory = supportsExtendedHistory ||
            (capability != VolatileState->PeerCapabilities.end() &&
                capability->second.SnapshotHistory32);
        const bool supportsLineage = supportsLegacyHistory ||
            (capability != VolatileState->PeerCapabilities.end() &&
                capability->second.SnapshotLineage);
        std::shared_ptr<const TSnapshotEncoding> encoding;
        if (!supportsFullHistory && supportsExtendedHistory && snapshot->ConfigurationTransitions.size() >
                TSnapshot::MaxExtendedConfigurationTransitions) {
            // Peers with the 256-history feature receive its newest suffix in
            // the compatible MRFTS008/MRFTS009 format.
            if (EncodedSnapshotExtendedHistoryIndex != snapshot->Index) {
                EncodedSnapshotExtendedHistory = EncodeLocalSnapshot(
                    snapshot, TSnapshot::MaxExtendedConfigurationTransitions);
                EncodedSnapshotExtendedHistoryIndex = snapshot->Index;
            }
            encoding = EncodedSnapshotExtendedHistory;
        } else if (!supportsExtendedHistory && supportsLegacyHistory &&
                snapshot->ConfigurationTransitions.size() >
                TSnapshot::MaxLegacyConfigurationTransitions) {
            // Peers with only the original history capability get its bounded
            // MRFTS006/MRFTS007 suffix rather than a newer version.
            if (EncodedSnapshotLegacyHistoryIndex != snapshot->Index) {
                EncodedSnapshotLegacyHistory = EncodeLocalSnapshot(
                    snapshot, TSnapshot::MaxLegacyConfigurationTransitions);
                EncodedSnapshotLegacyHistoryIndex = snapshot->Index;
            }
            encoding = EncodedSnapshotLegacyHistory;
        } else if (!supportsLineage && (!snapshot->ConfigurationTransitions.empty() ||
                snapshot->HasConfigurationLineage())) {
            // Base-format peers get the active configuration identity without
            // predecessor lineage. Receivers need a matching stable identity,
            // the exact joint predecessor for a stable successor, or fresh
            // learner bootstrap; this format cannot bridge unknown transitions.
            if (EncodedSnapshotBaseFormatIndex != snapshot->Index) {
                EncodedSnapshotBaseFormat = EncodeLocalSnapshot(snapshot, 0, false);
                EncodedSnapshotBaseFormatIndex = snapshot->Index;
            }
            encoding = EncodedSnapshotBaseFormat;
        } else if (!supportsLegacyHistory && !snapshot->ConfigurationTransitions.empty()) {
            // Pre-history peers receive only immediate predecessor lineage in
            // MRFTS004/MRFTS005.
            if (EncodedSnapshotLineageIndex != snapshot->Index) {
                EncodedSnapshotLineage = EncodeLocalSnapshot(snapshot, 0);
                EncodedSnapshotLineageIndex = snapshot->Index;
            }
            encoding = EncodedSnapshotLineage;
        } else {
            if (EncodedSnapshotIndex != snapshot->Index) {
                EncodedSnapshot = EncodeLocalSnapshot(snapshot);
                EncodedSnapshotIndex = snapshot->Index;
            }
            encoding = EncodedSnapshot;
        }
        rpc = TVolatileState::TSnapshotRpc{snapshot, std::move(encoding)};
        rpc.Manifest = PrepareSnapshotTransferManifest(*snapshot, *rpc.Encoding);
        rpc.LastProgress = LastRaftTime;
        VolatileState->PendingAppendRpcs[nodeId].clear();
        VolatileState->Replicating.erase(nodeId);
    }
    // Pin one immutable image until this peer finishes. Periodic compaction
    // must not restart every chunk; after completion a still-lagging peer can
    // start a separate transfer of the newest image.
    const auto& snapshot = rpc.Snapshot;
    const auto totalBytes = SnapshotEncodingSize(*rpc.Encoding);
    const auto node = Nodes.find(nodeId);
    const bool useManifestProtocol = node != Nodes.end() && node->second &&
        node->second->SupportsSnapshotTransferManifest();
    if (totalBytes > maxSnapshotBytes ||
        (totalBytes > TSnapshot::MaxBytes && !useManifestProtocol)) {
        const auto [reported, first] = VolatileState->OversizedSnapshotIndex.try_emplace(nodeId, snapshot->Index);
        if (first || reported->second != snapshot->Index) {
            reported->second = snapshot->Index;
            std::cerr << "Snapshot at index " << snapshot->Index << " is " << totalBytes
                << " bytes, more than peer " << nodeId << " accepts ("
                << (useManifestProtocol ? maxSnapshotBytes
                    : std::min<uint64_t>(maxSnapshotBytes, TSnapshot::MaxBytes))
                << " bytes); sending it heartbeats until its limit rises\n";
        }
        VolatileState->SnapshotRpcs.erase(nodeId);
        return {};
    }
    VolatileState->OversizedSnapshotIndex.erase(nodeId);
    if (rpc.Offset >= totalBytes) return {};
    if (useManifestProtocol && !rpc.ManifestProtocol) {
        // The first range, or a legacy transfer whose peer now takes ranges.
        const auto* windowPeer = dynamic_cast<const ISnapshotTransferResumeNode*>(node->second.get());
        rpc.ManifestProtocol = true;
        rpc.Windowed = LogLimits.SnapshotTransferWindow > 1 && windowPeer &&
            windowPeer->SupportsSnapshotTransferWindow();
        // Ranges start at the acknowledged offset; a legacy chunk still in
        // flight is resent as a range, and its late reply no longer matches.
        rpc.SentEnd = rpc.Offset;
        rpc.Seqno = 0;
    }
    const bool windowed = rpc.Windowed && useManifestProtocol;
    uint64_t sendOffset = rpc.Offset;
    if (windowed) {
        // No acknowledgement for a whole RPC timeout: ranges were lost or the
        // receiver restarted. Resend from the acknowledged offset; replies to
        // the abandoned ranges no longer match and are ignored.
        if (!rpc.InFlight.empty() && LastRaftTime >= rpc.LastSend &&
                LastRaftTime - rpc.LastSend >= LogLimits.RpcTimeout) {
            rpc.InFlight.clear();
            rpc.SentEnd = rpc.Offset;
        }
        if (rpc.InFlight.size() >= LogLimits.SnapshotTransferWindow) return {};
        sendOffset = std::max(rpc.SentEnd, rpc.Offset);
        if (sendOffset >= totalBytes) return {};
    }
    const auto metadataBytes = uint64_t(rpc.Manifest.Metadata.size());
    const auto payloadEnd = metadataBytes + rpc.Manifest.PayloadBytes;
    auto phase = TInstallSnapshotRangeRequest::EPhase::Metadata;
    uint64_t phaseOffset = sendOffset;
    uint64_t count = 0;
    if (useManifestProtocol) {
        if (sendOffset < metadataBytes) {
            phase = TInstallSnapshotRangeRequest::EPhase::Metadata;
            phaseOffset = sendOffset;
            count = std::min<uint64_t>(TInstallSnapshotRangeRequest::MaxChunkBytes,
                metadataBytes - phaseOffset);
        } else if (sendOffset < payloadEnd) {
            phase = TInstallSnapshotRangeRequest::EPhase::Payload;
            phaseOffset = sendOffset - metadataBytes;
            count = std::min<uint64_t>(TInstallSnapshotRangeRequest::MaxChunkBytes,
                rpc.Manifest.PayloadBytes - phaseOffset);
        } else {
            phase = TInstallSnapshotRangeRequest::EPhase::Checksum;
            phaseOffset = sendOffset - payloadEnd;
            count = std::min<uint64_t>(TInstallSnapshotRangeRequest::MaxChunkBytes, 4 - phaseOffset);
        }
    } else {
        count = std::min<uint64_t>(TInstallSnapshotRequest::MaxChunkBytes, totalBytes - rpc.Offset);
    }
    if (!count) return {};
    const auto headerBytes = useManifestProtocol
        ? sizeof(TInstallSnapshotRangeRequest) : sizeof(TInstallSnapshotRequest);
    const auto requestBytes = headerBytes + size_t(count);
    auto requestReservation = SnapshotInstallBudget->TryReserveLease(requestBytes);
    if (!requestReservation) return {};
    if (capability != VolatileState->PeerCapabilities.end())
        capability->second.AppendAckSeqno = 0; // Require a fresh AppendEntries capability ACK afterward.
    // A retry sends the same immutable chunk. Keep its identity until a reply
    // consumes it, otherwise traffic faster than the RTT invalidates every ACK.
    // Snapshot ACKs never confirm read barriers, so reuse cannot confirm a read
    // that arrived after the first transmission.
    uint64_t seqno = 0;
    if (windowed) {
        seqno = NextSeqno();
        rpc.SentEnd = sendOffset + count;
        rpc.InFlight.push_back({seqno, sendOffset, rpc.SentEnd});
        rpc.LastSend = LastRaftTime;
    } else {
        if (!rpc.Seqno) rpc.Seqno = NextSeqno();
        seqno = rpc.Seqno;
        rpc.SentEnd = rpc.Offset + count;
    }
    // A receiver that still has a joint entry pending accepts snapshots only
    // from fence-marked leaders, even after this leader has finalized it and
    // compacted to an image from before it (randomized simulation, seed 880).
    // Mark every request once the committed configuration came from a
    // configuration entry: joint proposals require joint-consensus-capable
    // voters, so the cluster is past mixed-version operation.
    // Also mark requests to a peer that advertised fence support: it may hold
    // a deposed leader's joint entry as pending even when this cluster never
    // committed a membership change (randomized simulation, seed 3354).
    // Older binaries never advertise it, so they still get unmarked images.
    const auto peerCapability = VolatileState->PeerCapabilities.find(nodeId);
    const bool peerFenceCapable = peerCapability != VolatileState->PeerCapabilities.end() &&
        peerCapability->second.JointElectionFence;
    const bool jointElectionFenceLeader = JointConsensusActive(Configuration ? &*Configuration : nullptr) ||
        peerFenceCapable ||
        (Configuration && Configuration->Committed.ConfigurationIndex() != 0) ||
        snapshot->IsJoint() || snapshot->HasConfigurationLineage() ||
        !snapshot->ConfigurationTransitions.empty();
    if (useManifestProtocol) {
        auto request = NewHoldedMessage<TInstallSnapshotRangeRequest>(requestBytes);
        // Keep the request's byte budget alive through custom transports and
        // built-in outbound queues alike.
        auto requestStorage = request.RawData;
        auto* requestData = requestStorage.get();
        request.RawData = std::shared_ptr<char[]>(requestData,
            [requestStorage = std::move(requestStorage),
             requestReservation = std::move(requestReservation)](char*) {
                (void)requestStorage;
                (void)requestReservation;
            });
        request->Src = Id; request->Dst = nodeId; request->Term = State->CurrentTerm;
        request->Seqno = seqno;
        request->SnapshotIndex = snapshot->Index; request->SnapshotTerm = snapshot->Term;
        request->MetadataBytes = metadataBytes; request->PayloadBytes = rpc.Manifest.PayloadBytes;
        request->Offset = phaseOffset; request->LeaderId = Id;
        request->Phase = uint32_t(phase);
        request->ManifestVersion = rpc.Manifest.Version;
        request->Flags = (jointElectionFenceLeader
            ? TInstallSnapshotRangeRequest::JointElectionFenceLeader : 0u) |
            (windowed ? TInstallSnapshotRangeRequest::Windowed : 0u);
        request->Checksum = rpc.Manifest.Checksum;
        if (phase == TInstallSnapshotRangeRequest::EPhase::Metadata) {
            memcpy(request->Data, rpc.Manifest.Metadata.data() + size_t(phaseOffset), size_t(count));
        } else if (phase == TInstallSnapshotRangeRequest::EPhase::Payload) {
            size_t copied = 0;
            while (copied < count) {
                const auto read = snapshot->ReadDataRange(phaseOffset + copied,
                    std::span<char>(request->Data + copied, size_t(count - copied)));
                if (!read || read > count - copied)
                    throw std::runtime_error("Cannot read snapshot payload transfer range");
                copied += read;
            }
        } else {
            for (unsigned i = 0; i < 4; ++i)
                request->Data[i] = char(rpc.Manifest.Checksum >> (8 * i));
        }
        return request;
    }

    auto request = NewHoldedMessage<TInstallSnapshotRequest>(requestBytes);
    auto requestStorage = request.RawData;
    auto* requestData = requestStorage.get();
    request.RawData = std::shared_ptr<char[]>(requestData,
        [requestStorage = std::move(requestStorage),
         requestReservation = std::move(requestReservation)](char*) {
            (void)requestStorage;
            (void)requestReservation;
        });
    request->Src = Id; request->Dst = nodeId; request->Term = State->CurrentTerm;
    request->Seqno = rpc.Seqno;
    request->SnapshotIndex = snapshot->Index; request->SnapshotTerm = snapshot->Term;
    request->Offset = rpc.Offset; request->TotalBytes = totalBytes;
    request->Done = (rpc.SentEnd == totalBytes ? TInstallSnapshotRequest::DoneFlag : 0u) |
        (jointElectionFenceLeader ? TInstallSnapshotRequest::JointElectionFenceLeader : 0u);
    request->LeaderId = Id;
    CopySnapshotEncodingRange(*snapshot, *rpc.Encoding, rpc.Offset, request->Data, size_t(count));
    return request;
}

void TRaft::OnInstallSnapshot(ITimeSource::Time now, TMessageHolder<TInstallSnapshotResponse> response) {
    if (response->Term != State->CurrentTerm) return;
    auto found = VolatileState->SnapshotRpcs.find(response->Src);
    if (found == VolatileState->SnapshotRpcs.end()) return;
    auto& rpc = found->second;
    // A rejected transfer keeps an empty entry until it is rebuilt.
    if (!rpc.Snapshot || response->SnapshotIndex != rpc.Snapshot->Index) return;
    const auto totalBytes = SnapshotEncodingSize(*rpc.Encoding);
    const auto peer = Nodes.find(response->Src);
    const auto* resumePeer = peer == Nodes.end() ? nullptr :
        dynamic_cast<const ISnapshotTransferResumeNode*>(peer->second.get());
    const bool supportsResume = resumePeer && resumePeer->SupportsSnapshotTransferResume();
    // A windowed reply answers one of the ranges in flight. It either covers
    // that range (progress) or reports a smaller received offset (a range
    // before it was lost), in which case the leader resends from there.
    std::optional<TVolatileState::TSnapshotRpc::TWindowRange> windowRange;
    if (rpc.Windowed) {
        const auto range = std::find_if(rpc.InFlight.begin(), rpc.InFlight.end(),
            [&](const auto& sent) { return sent.Seqno == response->Seqno; });
        if (range == rpc.InFlight.end()) return;
        windowRange = *range;
        if (response->Success && ((response->Installed && response->NextOffset != totalBytes) ||
            (!response->Installed && (response->NextOffset >= totalBytes ||
                (!supportsResume && response->NextOffset > rpc.SentEnd)))))
            return;
    } else {
        if (!rpc.Seqno || response->Seqno != rpc.Seqno) return;
        if (response->Success && ((response->Installed && response->NextOffset != totalBytes) ||
            (!response->Installed && (response->NextOffset < rpc.SentEnd ||
                (!supportsResume && response->NextOffset != rpc.SentEnd) ||
                response->NextOffset >= totalBytes))))
            return;
    }
    RecordLeadershipResponse(now, response->Src);
    if (!response->Success) {
        // Rebuild the transfer after the capability probe. The peer may have
        // restarted or changed binaries, so retaining this encoding could
        // retry a format it has just rejected.
        rpc = {};
        // A peer may have restarted or changed binaries since its last
        // AppendEntries response. Do not keep routing snapshots from that
        // cached advertisement after a rejection; the boundary probe refreshes
        // the full capability set before another transfer attempt. Recorded
        // as this term's answer, so that a compaction certificate cannot
        // vouch for the peer until the probe replaces it.
        // Marked refreshing: a membership target waits for the probe instead
        // of being refused as unsupported.
        VolatileState->PeerCapabilities[response->Src] = {.Term = State->CurrentTerm, .Refreshing = true};
    } else if (response->Installed) {
        const auto index = std::max(VolatileState->MatchIndex[response->Src], response->SnapshotIndex);
        VolatileState->Replicating.erase(response->Src);
        (*VolatileState).SetMatchIndex(response->Src, index).SetNextIndex(response->Src, index + 1)
            .SetBatchSize(response->Src, 1024).SetBackOff(response->Src, 1);
        VolatileState->CommitAckIndex[response->Src] = std::max(
            VolatileState->CommitAckIndex[response->Src],
            std::min(VolatileState->CommitIndex, response->SnapshotIndex));
        AdvanceLeaderCommit();
        VolatileState->SnapshotRpcs.erase(found);
        // Snapshot completion is not a fresh-read acknowledgement. AppendEntries
        // must still establish the next read barrier and replicate the suffix.
    } else if (windowRange) {
        if (response->NextOffset >= windowRange->End) {
            if (response->NextOffset > rpc.Offset) {
                rpc.Offset = response->NextOffset;
                rpc.LastProgress = now;
            }
            while (!rpc.InFlight.empty() && rpc.InFlight.front().End <= rpc.Offset)
                rpc.InFlight.pop_front();
            // A resumed receiver may already hold more than was sent.
            if (rpc.SentEnd < rpc.Offset) {
                rpc.InFlight.clear();
                rpc.SentEnd = rpc.Offset;
            }
        } else {
            // Resend everything after what the receiver holds. A gap reply
            // overtaken by later acknowledgements never moves Offset back.
            if (response->NextOffset > rpc.Offset) {
                rpc.Offset = response->NextOffset;
                rpc.LastProgress = now;
            }
            rpc.SentEnd = rpc.Offset;
            rpc.InFlight.clear();
        }
    } else {
        // Only a successful chunk ACK advances the transfer's idle deadline.
        rpc.LastProgress = now;
        rpc.Offset = response->NextOffset;
        rpc.Seqno = 0; // Next chunk gets a new identity; old replies stay stale.
    }
    VolatileState->RpcDue[response->Src] = ITimeSource::Time{};
}

void TRaft::OnInstallSnapshot(ITimeSource::Time now, TMessageHolder<TInstallSnapshotRequest> request,
        std::optional<TSnapshotTransferIdentity> transfer) {
    auto reply = [&](bool success, bool installed, uint64_t offset) {
        auto response = NewHoldedMessage(
            TMessageEx{.Src = Id, .Dst = request->Src, .Term = State->CurrentTerm, .Seqno = request->Seqno},
            TInstallSnapshotResponse{.SnapshotIndex = request->SnapshotIndex, .NextOffset = offset,
                .Success = uint32_t(success), .Installed = uint32_t(installed)});
        // An installed snapshot is acknowledged only once it is durable.
        if (installed) SendWhenDurable(request->Src, std::move(response));
        else (void)Nodes.at(request->Src)->TrySend(std::move(response));
    };
    if (request->Term < State->CurrentTerm) {
        // Only the term, as for AppendEntries.
        (void)Nodes.at(request->Src)->TrySend(NewHoldedMessage(
            TMessageEx{.Src = Id, .Dst = request->Src, .Term = State->CurrentTerm},
            TInstallSnapshotResponse{.SnapshotIndex = request->SnapshotIndex}));
        return;
    }
    const bool jointElectionFenceLeader = request->Done &
        TInstallSnapshotRequest::JointElectionFenceLeader;
    // Partial or unsupported image headers are not evidence of leader contact.
    // In particular, do not demote a candidate or refresh its election timer
    // until the complete bounded metadata prefix is supported.
    auto acceptLeaderContact = [&] {
        // Snapshot chunks may establish a higher term only after their bounded
        // membership header has been validated. Keep the validated assembly
        // alive while clearing all state from the previous term.
        AdvanceTerm(now, request->Term, true);
        if (IncomingSnapshot) IncomingSnapshot->Term = request->Term;
        Become(EState::FOLLOWER);
        VolatileState->PreVoting = false;
        VolatileState->PreVoteTerm = 0;
        VolatileState->Votes.clear();
        VolatileState->LeadershipTransfer.reset();
        VolatileState->LeaderId = request->LeaderId;
        VolatileState->ElectionDue = MakeElection(now);
        VolatileState->LeaderContactDue = LeaderContactDeadline(now);
    };
    if (request->SnapshotIndex <= VolatileState->CommitIndex) {
        const auto term = State->LogTerm(request->SnapshotIndex);
        const bool covered = request->SnapshotIndex < State->SnapshotIndex || term == request->SnapshotTerm;
        if (!covered) { reply(false, false, 0); return; }
        // A covered image needs no application replacement, but its snapshot
        // boundary and fixed voter set must match before it can count as
        // replicated. Accumulate only the bounded metadata prefix.
        const bool same = IncomingSnapshot && !IncomingSnapshot->Transfer &&
            IncomingSnapshot->Term == request->Term &&
            IncomingSnapshot->Leader == request->LeaderId && IncomingSnapshot->Index == request->SnapshotIndex &&
            IncomingSnapshot->BoundaryTerm == request->SnapshotTerm && IncomingSnapshot->Total == request->TotalBytes;
        if (!same) {
            if (request->Offset != 0 || (IncomingSnapshot && IncomingSnapshot->Term == request->Term &&
                IncomingSnapshot->Index > request->SnapshotIndex)) { reply(false, false, 0); return; }
            DiscardIncomingSnapshot(); // Release the superseded assembly before reserving its replacement.
            IncomingSnapshot = TIncomingSnapshot{request->Term, request->SnapshotIndex, request->SnapshotTerm,
                request->TotalBytes, request->LeaderId, now, {}};
            IncomingSnapshot->JointElectionFenceLeader = jointElectionFenceLeader;
        }
        auto& incoming = *IncomingSnapshot;
        const char* prefix = incoming.File ? incoming.File->Data() :
            incoming.Preallocated ? incoming.Bytes.data() : incoming.CoveredPrefix.get();
        const auto count = request->Len - sizeof(TInstallSnapshotRequest);
        auto& receivedBytes = incoming.ReceivedBytes;
        const bool advanced = request->Offset == receivedBytes;
        if (request->Offset > receivedBytes) { reply(false, false, 0); return; }
        const auto knownSnapshot = State->GetSnapshot();
        const auto* committedConfiguration = Configuration ? &Configuration->Committed : nullptr;
        const auto* pendingConfiguration = Configuration && Configuration->HasUncommittedConfiguration()
            ? &Configuration->Latest : nullptr;
        const auto snapshotVoters = committedConfiguration
            ? ConfigurationVoterUnion(*committedConfiguration) : std::vector<uint32_t>{};
        const bool allowStaleStoreRecovery =
            MayRecoverMembershipFromSnapshot(Id, *State, GetVoterIds(), committedConfiguration);
        TSnapshotMetadataProbe probe;
        std::string candidatePrefix;
        if (request->Offset < receivedBytes) {
            if (count > receivedBytes - request->Offset ||
                std::string_view(prefix + request->Offset, count) != std::string_view(request->Data, count)) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            const std::string_view receivedPrefix(prefix, size_t(receivedBytes));
            probe = ProbeSnapshotMetadata(receivedPrefix, request->TotalBytes,
                request->SnapshotIndex, request->SnapshotTerm, snapshotVoters, knownSnapshot.get(),
                committedConfiguration, pendingConfiguration, false, allowStaleStoreRecovery,
                request->LeaderId, Id, FollowsLeader(request->Term, request->LeaderId));
        } else {
            try {
                candidatePrefix.reserve(size_t(receivedBytes) + count);
                if (receivedBytes) candidatePrefix.append(prefix, size_t(receivedBytes));
                candidatePrefix.append(request->Data, count);
            } catch (const std::bad_alloc&) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            if (!IsSupportedSnapshotMagicPrefix(candidatePrefix)) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            probe = ProbeSnapshotMetadata(candidatePrefix, request->TotalBytes,
                request->SnapshotIndex, request->SnapshotTerm, snapshotVoters, knownSnapshot.get(),
                committedConfiguration, pendingConfiguration, false, allowStaleStoreRecovery,
                request->LeaderId, Id, FollowsLeader(request->Term, request->LeaderId));
            if (probe.Complete && !probe.Supported) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            // An assembly begun before this boundary committed can already
            // hold more than the metadata, which leaves nothing to add.
            const auto bufferedCount = probe.Complete
                ? size_t(std::max<uint64_t>(probe.Need, receivedBytes) - receivedBytes)
                : size_t(count);
            const auto needed = size_t(receivedBytes) + bufferedCount;
            if (!incoming.Preallocated && needed > incoming.CoveredPrefixCapacity) {
                // Charge both allocations while moving the prefix. Try an exact
                // size when there is insufficient budget for spare capacity.
                auto capacity = std::min(size_t(incoming.Total),
                    std::max(needed, 2 * incoming.CoveredPrefixCapacity));
                try {
                    auto reservation = SnapshotInstallBudget->TryReserve(capacity);
                    if (!reservation && capacity != needed) {
                        capacity = needed;
                        reservation = SnapshotInstallBudget->TryReserve(capacity);
                    }
                    if (!reservation) { DiscardIncomingSnapshot(); reply(false, false, 0); return; }
                    auto replacement = std::make_unique_for_overwrite<char[]>(capacity);
                    if (receivedBytes) memcpy(replacement.get(), prefix, size_t(receivedBytes));
                    incoming.CoveredPrefix = std::move(replacement);
                    incoming.CoveredPrefixCapacity = capacity;
                    incoming.ReceiveReservation = std::move(reservation);
                    prefix = incoming.CoveredPrefix.get();
                } catch (const std::bad_alloc&) {
                    DiscardIncomingSnapshot(); reply(false, false, 0); return;
                }
            }
            if (incoming.File) {
                if (!incoming.File->Write(size_t(receivedBytes),
                        std::string_view(request->Data, bufferedCount))) {
                    DiscardIncomingSnapshot(); reply(false, false, 0); return;
                }
            } else {
                auto* destination = incoming.Preallocated ? incoming.Bytes.data() : incoming.CoveredPrefix.get();
                memcpy(destination + receivedBytes, request->Data, bufferedCount);
            }
            receivedBytes += bufferedCount;
            if (advanced) IncomingSnapshot->LastProgress = now;
        }
        const std::string_view receivedPrefix(prefix, size_t(receivedBytes));
        if (!IsSupportedSnapshotMagicPrefix(receivedPrefix)) {
            DiscardIncomingSnapshot(); reply(false, false, 0); return;
        }
        if (SnapshotNeedsJointElectionFence(receivedPrefix) &&
            !incoming.JointElectionFenceLeader) {
            DiscardIncomingSnapshot(); reply(false, false, 0); return;
        }
        if (!probe.Complete) {
            // Once the base voter lists authenticate this sender, record its
            // term even if configuration-history metadata spans later chunks.
            // Leader recognition and timer refresh still wait for full support.
            if (probe.TermValidated && request->Term > State->CurrentTerm)
                AdvanceTerm(now, request->Term, true);
            reply(true, false, receivedBytes);
            return;
        }
        DiscardIncomingSnapshot();
        if (probe.Supported) acceptLeaderContact();
        reply(probe.Supported, probe.Supported, probe.Supported ? request->TotalBytes : 0);
        return;
    }
    if (request->TotalBytes > LocalSnapshotReceiveLimit(transfer.has_value())) {
        reply(false, false, 0);
        return;
    }
    auto application = SnapshotApplication.lock();
    if (!State->SupportsSnapshots() || !application) { reply(false, false, 0); return; }
    auto* streamingInstallApplication = dynamic_cast<IStreamingSnapshotInstallRsm*>(application.get());
    const bool supportsSourceBackedInstall = streamingInstallApplication ||
        dynamic_cast<IIdempotentRsm*>(application.get());
    const bool separateManifestParts = transfer.has_value();
    const bool useFileBackedStaging = [&] {
#ifdef __linux__
        return !LogLimits.SnapshotStagingDirectory.empty();
#else
        return false;
#endif
    }();
    const auto incomingTransfer = separateManifestParts
        ? transfer : std::optional<TSnapshotTransferIdentity>{};
    const bool same = IncomingSnapshot && IncomingSnapshot->Term == request->Term &&
        IncomingSnapshot->Leader == request->LeaderId && IncomingSnapshot->Index == request->SnapshotIndex &&
        IncomingSnapshot->BoundaryTerm == request->SnapshotTerm && IncomingSnapshot->Total == request->TotalBytes &&
        IncomingSnapshot->Transfer == incomingTransfer;
    if (!same) {
        if (request->Offset != 0 || (IncomingSnapshot && IncomingSnapshot->Term == request->Term &&
            IncomingSnapshot->Index > request->SnapshotIndex)) { reply(false, false, 0); return; }
        // Legacy installs materialize the complete image in heap memory.
        if (!separateManifestParts && !supportsSourceBackedInstall &&
            request->TotalBytes > SnapshotInstallBudget->LimitBytes()) {
            reply(false, false, 0); return;
        }
        bool restored = false;
#ifdef __linux__
        const bool durableStaging = separateManifestParts && SupportsDurableSnapshotTransferResume();
        if (durableStaging && !SnapshotStagingNamespaceLease) {
            try {
                SnapshotStagingNamespaceLease = AcquireSnapshotStagingNamespace(
                    LogLimits.SnapshotStagingDirectory,
                    LogLimits.SnapshotStagingNamespace, Id);
            } catch (...) {
                reply(false, false, 0);
                return;
            }
        }
        if (!IncomingSnapshot && durableStaging) {
            const auto status = RestoreIncomingSnapshot(now, *request.Mes, *transfer,
                jointElectionFenceLeader);
            if (status == EIncomingSnapshotRestore::OverBudget) {
                reply(false, false, 0);
                return;
            }
            restored = status == EIncomingSnapshotRestore::Restored;
        }
#endif
        if (!restored) {
            DiscardIncomingSnapshot(); // Release the superseded assembly before reserving its replacement.
#ifdef __linux__
            if (separateManifestParts && !SupportsDurableSnapshotTransferResume())
                RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
                    LogLimits.SnapshotStagingNamespace, Id);
#endif
        const auto& receiveBudget = LogLimits.SnapshotStagingBudget ?
            LogLimits.SnapshotStagingBudget : SnapshotInstallBudget;
        std::string image;
        std::string payload;
        std::shared_ptr<void> reservation;
        std::shared_ptr<void> payloadReservation;
        std::shared_ptr<TSnapshotInstallBudget::TReservation> heapReservation;
        std::shared_ptr<TIncomingSnapshotFile> file;
        try {
            if (separateManifestParts) {
                if (!useFileBackedStaging) {
                    heapReservation = SnapshotInstallBudget->TryReserveLease(request->TotalBytes);
                    if (!heapReservation) { reply(false, false, 0); return; }
                    payload.resize(size_t(transfer->PayloadBytes));
                } else {
                    reservation = SnapshotInstallBudget->TryReserve(transfer->MetadataBytes);
                    if (!reservation) { reply(false, false, 0); return; }
                    if (transfer->PayloadBytes) {
                        payloadReservation = receiveBudget->TryReserve(transfer->PayloadBytes);
                        if (!payloadReservation) { reply(false, false, 0); return; }
#ifdef __linux__
                        if (SupportsDurableSnapshotTransferResume()) {
                            file = std::make_shared<TIncomingSnapshotFile>(
                                IncomingSnapshotStagePath(LogLimits.SnapshotStagingDirectory,
                                    LogLimits.SnapshotStagingNamespace, Id, ".payload"),
                                size_t(transfer->PayloadBytes), false);
                        } else
#endif
                        {
                            file = std::make_shared<TIncomingSnapshotFile>(
                                LogLimits.SnapshotStagingDirectory, size_t(transfer->PayloadBytes));
                        }
                    }
                }
                image.resize(size_t(transfer->MetadataBytes));
            } else {
                reservation = receiveBudget->TryReserve(request->TotalBytes);
                if (!reservation) { reply(false, false, 0); return; }
                if (useFileBackedStaging) {
                    file = std::make_shared<TIncomingSnapshotFile>(
                        LogLimits.SnapshotStagingDirectory, size_t(request->TotalBytes));
                } else {
                    // Allocate the declared image once to avoid geometric growth.
                    image.resize(size_t(request->TotalBytes));
                }
            }
        } catch (const std::exception&) {
#ifdef __linux__
            if (separateManifestParts && SupportsDurableSnapshotTransferResume())
                RemoveIncomingSnapshotStage(LogLimits.SnapshotStagingDirectory,
                    LogLimits.SnapshotStagingNamespace, Id);
#endif
            reply(false, false, 0);
            return;
        }
        IncomingSnapshot = TIncomingSnapshot{request->Term, request->SnapshotIndex, request->SnapshotTerm,
            request->TotalBytes, request->LeaderId, now, std::move(image), 0, true,
            std::move(reservation), {}, 0, std::move(file)};
        IncomingSnapshot->Transfer = incomingTransfer;
        IncomingSnapshot->PayloadReservation = std::move(payloadReservation);
        IncomingSnapshot->Payload = std::move(payload);
        IncomingSnapshot->HeapReceiveReservation = std::move(heapReservation);
        IncomingSnapshot->JointElectionFenceLeader = jointElectionFenceLeader;
        IncomingSnapshot->DurableStaging = separateManifestParts &&
            SupportsDurableSnapshotTransferResume();
        }
    }
    auto& incoming = *IncomingSnapshot;
    const auto count = request->Len - sizeof(TInstallSnapshotRequest);
    auto& receivedBytes = IncomingSnapshot->ReceivedBytes;
    const bool advanced = request->Offset == receivedBytes;
    if (request->Offset > receivedBytes) {
        // With several ranges in flight a gap means one was lost: report the
        // received offset so the leader resends from there.
        if (request->Done & TInstallSnapshotRequest::Windowed) reply(true, false, receivedBytes);
        else reply(false, false, 0);
        return;
    }
    std::string_view receivedImage;
    if (incoming.Transfer) {
        const auto& identity = *incoming.Transfer;
        const auto imageOffset = identity.MetadataBytes + identity.PayloadBytes;
        auto matches = [&](uint64_t offset, std::string_view bytes) {
            if (offset < identity.MetadataBytes) {
                if (bytes.size() > identity.MetadataBytes - offset) return false;
                return bytes.empty() || memcmp(incoming.Bytes.data() + size_t(offset),
                    bytes.data(), bytes.size()) == 0;
            }
            if (offset < imageOffset) {
                if (bytes.size() > imageOffset - offset) return false;
                const auto payloadOffset = size_t(offset - identity.MetadataBytes);
                const char* payload = incoming.File ? incoming.File->Data() : incoming.Payload.data();
                return bytes.empty() || memcmp(payload + payloadOffset, bytes.data(), bytes.size()) == 0;
            }
            if (offset != imageOffset || bytes.size() != 4) return false;
            char expected[4];
            for (unsigned i = 0; i < 4; ++i) expected[i] = char(identity.Checksum >> (8 * i));
            return memcmp(expected, bytes.data(), sizeof(expected)) == 0;
        };
        const std::string_view chunk(request->Data, count);
        if (request->Offset < receivedBytes) {
            if (count > receivedBytes - request->Offset || !matches(request->Offset, chunk)) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
        } else if (request->Offset < identity.MetadataBytes) {
            if (count > identity.MetadataBytes - request->Offset) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            memcpy(incoming.Bytes.data() + size_t(request->Offset), request->Data, count);
            receivedBytes += count;
        } else if (request->Offset < imageOffset) {
            if (count > imageOffset - request->Offset) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            const auto payloadOffset = size_t(request->Offset - identity.MetadataBytes);
            if (incoming.File) {
                if (FailSnapshotTransferIo(LogLimits.SnapshotTransferIoFailureHook,
                        ESnapshotTransferIoOperation::PayloadWrite) ||
                    !incoming.File->Write(payloadOffset, chunk)) {
                    DiscardIncomingSnapshot(); reply(false, false, 0); return;
                }
            } else {
                memcpy(incoming.Payload.data() + payloadOffset, request->Data, count);
            }
            receivedBytes += count;
        } else {
            if (!matches(request->Offset, chunk)) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
            receivedBytes += count;
        }
        if (advanced) IncomingSnapshot->LastProgress = now;
        receivedImage = std::string_view(incoming.Bytes.data(),
            size_t(std::min<uint64_t>(receivedBytes, identity.MetadataBytes)));
    } else {
        const char* bytes = incoming.File ? incoming.File->Data() : incoming.Bytes.data();
        if (request->Offset < receivedBytes) {
            if (count > receivedBytes - request->Offset ||
                std::string_view(bytes + request->Offset, count) != std::string_view(request->Data, count)) {
                DiscardIncomingSnapshot(); reply(false, false, 0); return;
            }
        } else {
            if (incoming.File) {
                if (!incoming.File->Write(size_t(receivedBytes), std::string_view(request->Data, count))) {
                    DiscardIncomingSnapshot(); reply(false, false, 0); return;
                }
            } else {
                memcpy(incoming.Bytes.data() + receivedBytes, request->Data, count);
            }
            receivedBytes += count;
        }
        if (advanced) IncomingSnapshot->LastProgress = now;
        receivedImage = std::string_view(bytes, size_t(receivedBytes));
    }
    if (!IsSupportedSnapshotMagicPrefix(receivedImage)) {
        DiscardIncomingSnapshot(); reply(false, false, 0); return;
    }
    if (SnapshotNeedsJointElectionFence(receivedImage) &&
        !incoming.JointElectionFenceLeader) {
        DiscardIncomingSnapshot(); reply(false, false, 0); return;
    }
    const auto knownSnapshot = State->GetSnapshot();
    const auto* committedConfiguration = Configuration ? &Configuration->Committed : nullptr;
    const auto* pendingConfiguration = Configuration && Configuration->HasUncommittedConfiguration()
        ? &Configuration->Latest : nullptr;
    const TIncomingSnapshot::TMetadataContext metadataContext{
        CanBootstrapFreshLearnerSnapshot(Id, *State, Voters, application.get(),
            committedConfiguration, !pendingConfiguration),
        MayRecoverMembershipFromSnapshot(Id, *State, Voters, committedConfiguration),
    };
    // The verified prefix is immutable. While receiving only payload bytes
    // from the same-term leader, reuse its validation until the local
    // membership or recovery eligibility changes. Always probe the final
    // chunk again before installation.
    if (receivedBytes < request->TotalBytes && request->Term == State->CurrentTerm &&
        StateName == EState::FOLLOWER && VolatileState->LeaderId == request->LeaderId &&
        incoming.ValidatedMetadata == metadataContext) {
        acceptLeaderContact();
        if (!PersistIncomingSnapshot()) { reply(false, false, 0); return; }
        reply(true, false, receivedBytes);
        return;
    }
    const auto snapshotVoters = committedConfiguration
        ? ConfigurationVoterUnion(*committedConfiguration) : std::vector<uint32_t>{};
    const auto probe = ProbeSnapshotMetadata(receivedImage, request->TotalBytes,
        request->SnapshotIndex, request->SnapshotTerm, snapshotVoters, knownSnapshot.get(),
        committedConfiguration, pendingConfiguration,
        metadataContext.AllowFreshLearnerBootstrap, metadataContext.AllowStaleStoreRecovery,
        request->LeaderId, Id, FollowsLeader(request->Term, request->LeaderId));
    if (!probe.Complete) {
        // Term observation is independent of leader recognition: retain the
        // transfer after its base voter lists authenticate the sender, while
        // deferring LeaderId and timer changes until full metadata validation.
        if (probe.TermValidated && request->Term > State->CurrentTerm) {
            AdvanceTerm(now, request->Term, true);
            if (IncomingSnapshot) IncomingSnapshot->Term = request->Term;
        }
        if (!PersistIncomingSnapshot()) { reply(false, false, 0); return; }
        reply(true, false, receivedBytes);
        return;
    }
    if (!probe.Supported) { DiscardIncomingSnapshot(); reply(false, false, 0); return; }
    acceptLeaderContact();
    if (receivedBytes < request->TotalBytes) {
        incoming.ValidatedMetadata = metadataContext;
        if (!PersistIncomingSnapshot()) { reply(false, false, 0); return; }
        reply(true, false, receivedBytes);
        return;
    }
    // Keep heap-backed payloads charged through validation and publication.
    // A staged file retains its separate disk reservation until we close it.
    std::shared_ptr<void> installationReservation;
    std::unique_ptr<IStagedSnapshotInstallation> stagedApplicationInstall;
    std::unique_ptr<IStagedApplicationSnapshotGeneration> stagedApplicationGeneration;
    std::optional<TApplicationSnapshotGenerationReference> verifiedReference;
    TSnapshot snapshot;
    try {
        const bool sourceBackedInstall = incoming.File && supportsSourceBackedInstall;
        if (!incoming.Transfer) {
            installationReservation = sourceBackedInstall ? std::shared_ptr<void>{} :
                incoming.File ? SnapshotInstallBudget->TryReserve(incoming.Total) :
                    std::move(incoming.ReceiveReservation);
        } else if (!incoming.File) {
            installationReservation = std::move(incoming.HeapReceiveReservation);
        }
        // A full staged image can wait for transient heap contention. Leave
        // the final chunk unacknowledged so the leader retries it. Retries
        // do not move LastProgress, so a blocked image still expires.
        if (!incoming.Transfer && !installationReservation && !sourceBackedInstall) return;
        if (incoming.Transfer) {
            TSnapshotTransferManifest manifest;
            manifest.Version = incoming.Transfer->Version;
            manifest.Metadata = std::move(incoming.Bytes);
            manifest.PayloadBytes = incoming.Transfer->PayloadBytes;
            manifest.Checksum = incoming.Transfer->Checksum;
            std::shared_ptr<const TSnapshotDataSource> payload = incoming.File;
            if (!incoming.File && manifest.PayloadBytes)
                payload = std::make_shared<TIncomingSnapshotMemoryPayload>(std::move(incoming.Payload));
            snapshot = DecodeSnapshotTransferManifest(manifest, std::move(payload));
            if (incoming.File && snapshot.DataSource == incoming.File) {
                // Decoding verified CRC(metadata, payload) against the
                // manifest. CRC-32 is linear, so the payload's own CRC is
                // that checksum less the metadata's CRC shifted past it.
                const auto payloadChecksum = manifest.Checksum ^ NSnapshotCodec::Crc32Combine(
                    NSnapshotCodec::Checksum(manifest.Metadata), 0, manifest.PayloadBytes);
                snapshot.DataSource = std::make_shared<TVerifiedIncomingPayload>(incoming.File, payloadChecksum);
            }
            if (incoming.File)
                incoming.File->RetainStagingReservation(std::move(incoming.PayloadReservation));
            else if (!SnapshotInstallBudget->TryResize(
                    std::static_pointer_cast<TSnapshotInstallBudget::TReservation>(installationReservation),
                    snapshot.HeapBytes()))
                throw std::runtime_error("Cannot retain snapshot payload within the heap budget");
        } else {
            snapshot = sourceBackedInstall
                ? DecodeSnapshotBacked(receivedImage, incoming.File)
                : incoming.File ? DecodeSnapshot(receivedImage) :
                    DecodeSnapshotOwned(std::move(incoming.Bytes));
            if (sourceBackedInstall)
                incoming.File->RetainStagingReservation(std::move(incoming.ReceiveReservation));
        }
        // The staged payload keeps its name until installation is over (the
        // final DiscardIncomingSnapshot below, or the failure path): storage
        // may link it. After a crash, the dormant-stage check removes it as a
        // payload without a stage record.
        DiscardIncomingSnapshot(true);
        auto inheritTrustedLineage = [&](const TConfigurationHistory& history) {
            if (snapshot.HasConfigurationMetadata() && history.IsJoint() &&
                !history.PreviousVoters().empty() &&
                snapshot.StableConfiguration && !snapshot.IsJoint() &&
                snapshot.Voters == history.NewVoters() &&
                snapshot.ConfigurationIndex > history.ConfigurationIndex() &&
                snapshot.ConfigurationTerm >= history.ConfigurationTerm()) {
                if (snapshot.HasConfigurationLineage()) {
                    if (snapshot.PreviousVoters != history.OldVoters() ||
                        snapshot.PreviousConfigurationIndex != history.PreviousConfigurationIndex() ||
                        snapshot.PreviousConfigurationTerm != history.PreviousConfigurationTerm() ||
                        snapshot.PreviousJointIndex != history.ConfigurationIndex() ||
                        snapshot.PreviousJointTerm != history.ConfigurationTerm())
                        return;
                } else {
                    snapshot.PreviousVoters = history.OldVoters();
                    snapshot.PreviousConfigurationIndex = history.PreviousConfigurationIndex();
                    snapshot.PreviousConfigurationTerm = history.PreviousConfigurationTerm();
                    snapshot.PreviousJointIndex = history.ConfigurationIndex();
                    snapshot.PreviousJointTerm = history.ConfigurationTerm();
                }
                const auto& trustedTransitions = history.ConfigurationTransitions();
                if (!trustedTransitions.empty()) {
                    auto transitions = trustedTransitions;
                    auto& tail = transitions.back();
                    if (!tail.StableIndex && tail.JointIndex == history.ConfigurationIndex() &&
                        tail.JointTerm == history.ConfigurationTerm() && tail.OldVoters == history.OldVoters() &&
                        tail.NewVoters == history.NewVoters()) {
                        tail.StableIndex = snapshot.ConfigurationIndex;
                        tail.StableTerm = snapshot.ConfigurationTerm;
                        if (SnapshotHistoryCompletesKnownJoint(
                                snapshot.ConfigurationTransitions, trustedTransitions))
                            snapshot.ConfigurationTransitions = std::move(transitions);
                    }
                }
                return;
            }
            if (!snapshot.HasConfigurationMetadata() || history.PreviousVoters().empty() ||
                snapshot.IsJoint() != history.IsJoint() ||
                snapshot.Voters != history.OldVoters() ||
                snapshot.ConfigurationIndex != history.ConfigurationIndex() ||
                snapshot.ConfigurationTerm != history.ConfigurationTerm() ||
                (snapshot.IsJoint() && snapshot.JointVoters != history.NewVoters()))
                return;
            if (snapshot.HasConfigurationLineage()) {
                if (snapshot.PreviousVoters != history.PreviousVoters() ||
                    snapshot.PreviousConfigurationIndex != history.PreviousConfigurationIndex() ||
                    snapshot.PreviousConfigurationTerm != history.PreviousConfigurationTerm() ||
                    snapshot.PreviousJointIndex != history.PreviousJointIndex() ||
                    snapshot.PreviousJointTerm != history.PreviousJointTerm())
                    return;
            } else {
                snapshot.PreviousVoters = history.PreviousVoters();
                snapshot.PreviousConfigurationIndex = history.PreviousConfigurationIndex();
                snapshot.PreviousConfigurationTerm = history.PreviousConfigurationTerm();
                snapshot.PreviousJointIndex = history.PreviousJointIndex();
                snapshot.PreviousJointTerm = history.PreviousJointTerm();
            }
            const auto& trustedTransitions = history.ConfigurationTransitions();
            if (SnapshotHistorySharesKnownTail(snapshot.ConfigurationTransitions, trustedTransitions))
                snapshot.ConfigurationTransitions = trustedTransitions;
            else
                snapshot.ConfigurationTransitions.clear();
        };
        if (pendingConfiguration) inheritTrustedLineage(*pendingConfiguration);
        inheritTrustedLineage(Configuration->Committed);
        const bool freshLearnerBootstrap = probe.FreshLearnerBootstrap &&
            CanBootstrapFreshLearnerSnapshot(Id, *State, GetVoterIds(), application.get(),
                committedConfiguration, !pendingConfiguration);
        const bool pendingConfigurationSnapshot = pendingConfiguration &&
            SnapshotMatchesPendingConfiguration(snapshot, Configuration->Committed,
                *pendingConfiguration, request->LeaderId, FollowsLeader(request->Term, request->LeaderId));
        // A newer history that continues from the committed configuration
        // without naming the pending entry proves it was never committed (see
        // ProbeSnapshotMetadata); its checks then run from the committed one.
        // Or the image ends before the pending entry with a newer term (see
        // ProbeSnapshotMetadata): terms never decrease along the committed log.
        const bool pendingDiscardedByTerm = pendingConfiguration &&
            snapshot.Index < pendingConfiguration->ConfigurationIndex() &&
            snapshot.Term > pendingConfiguration->ConfigurationTerm();
        const bool pendingDiscardedByHistory = pendingDiscardedByTerm || (pendingConfiguration &&
            snapshot.Term > pendingConfiguration->ConfigurationTerm() &&
            snapshot.Index > pendingConfiguration->ConfigurationIndex() &&
            !(snapshot.ConfigurationIndex == pendingConfiguration->ConfigurationIndex() &&
              snapshot.ConfigurationTerm == pendingConfiguration->ConfigurationTerm()) &&
            !snapshot.ConfigurationTransitions.empty() &&
            std::none_of(snapshot.ConfigurationTransitions.begin(), snapshot.ConfigurationTransitions.end(),
                [&](const auto& transition) {
                    return (transition.JointIndex == pendingConfiguration->ConfigurationIndex() &&
                            transition.JointTerm == pendingConfiguration->ConfigurationTerm()) ||
                        (transition.StableIndex == pendingConfiguration->ConfigurationIndex() &&
                         transition.StableTerm == pendingConfiguration->ConfigurationTerm());
                }));
        const bool committedJointStableSuccessor = (!pendingConfiguration || pendingDiscardedByHistory) &&
            SnapshotMetadataCompletesKnownJoint(knownSnapshot.get(), &Configuration->Committed,
                snapshot.StableConfiguration, snapshot.HasStablePredecessor(),
                snapshot.Voters, snapshot.JointVoters, snapshot.PreviousVoters,
                snapshot.PreviousConfigurationIndex, snapshot.PreviousConfigurationTerm,
                snapshot.PreviousJointIndex, snapshot.PreviousJointTerm,
                snapshot.ConfigurationIndex, snapshot.ConfigurationTerm, request->LeaderId,
                FollowsLeader(request->Term, request->LeaderId)) &&
            SnapshotHistoryCompletesKnownJoint(snapshot.ConfigurationTransitions,
                Configuration->Committed.ConfigurationTransitions());
        // The image is the stable successor of the locally pending joint
        // entry, which its lineage names by index and term (see
        // ProbeSnapshotMetadata): that entry committed in the sender's log.
        const auto pendingAtEntry = pendingConfiguration && snapshot.Index > pendingConfiguration->ConfigurationIndex()
            ? AtConfigurationEntry(*pendingConfiguration) : std::nullopt;
        const bool pendingJointStableSuccessor = pendingAtEntry && pendingAtEntry->IsJoint() &&
            SnapshotMetadataCompletesKnownJoint(nullptr, &*pendingAtEntry,
                snapshot.StableConfiguration, snapshot.HasStablePredecessor(),
                snapshot.Voters, snapshot.JointVoters, snapshot.PreviousVoters,
                snapshot.PreviousConfigurationIndex, snapshot.PreviousConfigurationTerm,
                snapshot.PreviousJointIndex, snapshot.PreviousJointTerm,
                snapshot.ConfigurationIndex, snapshot.ConfigurationTerm, request->LeaderId,
                FollowsLeader(request->Term, request->LeaderId)) &&
            SnapshotHistoryCompletesKnownJoint(snapshot.ConfigurationTransitions,
                pendingAtEntry->ConfigurationTransitions());
        // Histories that continue a known stable configuration may also
        // continue a pending stable entry: requiring the image's transitions
        // to start at the entry's identity proves it committed (randomized
        // simulation, seed 2631).
        // A committed joint configuration counts as advanced through its
        // stable successor when the image's history reports it (see
        // CompleteJointFromHistory).
        const auto completedJoint = !pendingConfiguration
            ? CompleteJointFromHistory(Configuration->Committed, snapshot.ConfigurationTransitions)
            : pendingAtEntry && pendingAtEntry->IsJoint()
                ? CompleteJointFromHistory(*pendingAtEntry, snapshot.ConfigurationTransitions)
                : std::nullopt;
        const TConfigurationHistory* lineageBase = completedJoint ? &*completedJoint :
            !pendingConfiguration || pendingDiscardedByHistory ? &Configuration->Committed :
            pendingAtEntry && !pendingAtEntry->IsJoint() ? &*pendingAtEntry : nullptr;
        size_t staleStableHistoryAnchor = 0;
        const bool staleStableLineage = lineageBase &&
            (snapshot.ConfigurationTransitions.empty() && SnapshotMetadataExtendsKnownStable(lineageBase,
                snapshot.HasStablePredecessor(),
                MayRecoverMembershipFromSnapshot(Id, *State, GetVoterIds(), lineageBase),
                snapshot.Voters, snapshot.PreviousVoters,
                snapshot.PreviousConfigurationIndex, snapshot.PreviousConfigurationTerm,
                snapshot.PreviousJointIndex, snapshot.PreviousJointTerm,
                snapshot.ConfigurationIndex, snapshot.ConfigurationTerm, request->LeaderId,
                FollowsLeader(request->Term, request->LeaderId)) ||
             SnapshotHistoryExtendsKnownStable(lineageBase,
                MayRecoverMembershipFromSnapshot(Id, *State, GetVoterIds(), lineageBase),
                snapshot.ConfigurationTransitions,
                snapshot.Voters, snapshot.ConfigurationIndex, snapshot.ConfigurationTerm,
                request->LeaderId, &staleStableHistoryAnchor, FollowsLeader(request->Term, request->LeaderId)));
        size_t staleJointHistoryAnchor = 0;
        const bool staleJointLineage = lineageBase && snapshot.IsJoint() &&
            SnapshotHistoryExtendsKnownStableToJoint(lineageBase,
                MayRecoverMembershipFromSnapshot(Id, *State, GetVoterIds(), lineageBase),
                snapshot.ConfigurationTransitions,
                snapshot.Voters, snapshot.JointVoters, snapshot.ConfigurationIndex,
                snapshot.ConfigurationTerm, request->LeaderId, &staleJointHistoryAnchor,
                FollowsLeader(request->Term, request->LeaderId));
        if (staleStableLineage && snapshot.ConfigurationTransitions.empty() &&
            snapshot.HasStablePredecessor()) {
            const std::vector<TSnapshotConfigurationTransition> successor{{
                snapshot.PreviousVoters, snapshot.Voters,
                snapshot.PreviousConfigurationIndex, snapshot.PreviousConfigurationTerm,
                snapshot.PreviousJointIndex, snapshot.PreviousJointTerm,
                snapshot.ConfigurationIndex, snapshot.ConfigurationTerm}};
            snapshot.ConfigurationTransitions = ExtendTrustedTransitionHistory(
                lineageBase->ConfigurationTransitions(), successor, 0);
        } else if (staleStableLineage && !snapshot.ConfigurationTransitions.empty()) {
            snapshot.ConfigurationTransitions = ExtendTrustedTransitionHistory(
                lineageBase->ConfigurationTransitions(), snapshot.ConfigurationTransitions,
                staleStableHistoryAnchor);
        }
        if (staleJointLineage)
            snapshot.ConfigurationTransitions = ExtendTrustedTransitionHistory(
                lineageBase->ConfigurationTransitions(), snapshot.ConfigurationTransitions,
                staleJointHistoryAnchor);
        const bool committedConfigurationSnapshot =
            SnapshotMatchesCommittedConfiguration(snapshot, Configuration->Committed);
        const bool freshSnapshotMatches = freshLearnerBootstrap &&
            SnapshotMatchesFreshLearnerBootstrap(snapshot, GetVoterIds(), Configuration->Committed,
                request->LeaderId, Id);
        if (snapshot.Index != request->SnapshotIndex || snapshot.Term != request->SnapshotTerm ||
            (!committedConfigurationSnapshot && !pendingConfigurationSnapshot &&
             !committedJointStableSuccessor && !pendingJointStableSuccessor &&
             !staleStableLineage && !staleJointLineage && !freshSnapshotMatches))
            throw TMessageError("Snapshot metadata mismatch");
        if (!snapshot.HasConfigurationMetadata() && Configuration->Committed.ConfigurationIndex()) {
            // Legacy snapshots have no configuration identity. The bounded
            // probe established that this image is at or beyond the receiver's
            // committed stable configuration and names its exact voter set.
            snapshot.StableConfiguration = true;
            snapshot.ConfigurationIndex = Configuration->Committed.ConfigurationIndex();
            snapshot.ConfigurationTerm = Configuration->Committed.ConfigurationTerm();
        }
        const bool trustedConfigurationLineage = snapshot.HasConfigurationLineage() &&
            (committedConfigurationSnapshot || pendingConfigurationSnapshot ||
             committedJointStableSuccessor || pendingJointStableSuccessor ||
             staleStableLineage || staleJointLineage || freshSnapshotMatches);
        if (snapshot.HasConfigurationLineage() && !trustedConfigurationLineage)
            throw TMessageError("Snapshot predecessor lineage is not locally validated");
        if (!trustedConfigurationLineage) PreserveStableSnapshotIdentity(knownSnapshot.get(), snapshot);
        ValidateSnapshot(snapshot);
        // RefreshConfiguration requires a local replication target for every
        // active voter. Check that before publishing either the Raft snapshot
        // or its application image; otherwise a valid stale-store recovery can
        // install successfully and then throw while activating its new voter set.
        for (auto voter : snapshot.Voters)
            if (voter != Id && !Nodes.contains(voter))
                throw TMessageError("Snapshot configuration is missing a voter peer target");
        for (auto voter : snapshot.JointVoters)
            if (voter != Id && !Nodes.contains(voter))
                throw TMessageError("Snapshot configuration is missing a voter peer target");
        snapshot.HeapReservationBudget = SnapshotInstallBudget;
        stagedApplicationGeneration = PrepareApplicationSnapshotGeneration(*application, snapshot);
        if (stagedApplicationGeneration) {
            verifiedReference = stagedApplicationGeneration->Reference();
            stagedApplicationGeneration->Publish();
        } else {
            stagedApplicationInstall = PrepareApplicationSnapshotInstallation(*application, snapshot);
        }
        snapshot.HeapReservation = std::move(installationReservation);
    } catch (const std::exception&) {
        DiscardIncomingSnapshot(); reply(false, false, 0); return;
    }
    std::shared_ptr<const TSnapshot> installedSnapshot;
    try {
        installedSnapshot = std::make_shared<const TSnapshot>(std::move(snapshot));
        TRaftInstallSnapshotPermit permit;
        // The generation was checked against the snapshot just moved here;
        // only its heap reservation changed since, not its payload source.
        permit.VerifiedSnapshot = installedSnapshot.get();
        permit.VerifiedReference = std::move(verifiedReference);
        std::optional<TApplicationSnapshotGenerationReference> generationReference;
        if (stagedApplicationGeneration)
            generationReference = stagedApplicationGeneration->Reference();
        // Store the certificate this node already knows, if the snapshot
        // covers it; the leader's newest arrives in the log after it.
        State->InstallRaftSnapshot(installedSnapshot, permit, std::move(generationReference),
            SnapshotCompactionCertificate(installedSnapshot->Index));
        if (stagedApplicationGeneration) stagedApplicationGeneration->Activate();
        else InstallApplicationSnapshot(*application, *installedSnapshot,
            std::move(stagedApplicationInstall));
        if (application->LastAppliedIndex != installedSnapshot->Index) std::terminate();
    } catch (...) { std::terminate(); }
    VolatileState->CommitIndex = State->CommitIndex;
    RebuildUncommittedLogUsage();
    ConfigurationBaseline = installedSnapshot->StableConfiguration
        ? TConfigurationHistory::FromStableSnapshot(*installedSnapshot)
        : installedSnapshot->IsJoint()
            ? TConfigurationHistory::FromJointSnapshot(*installedSnapshot)
            : TConfigurationHistory::Stable(installedSnapshot->Voters, 0, 0,
                installedSnapshot->Index, installedSnapshot->Term);
    RefreshConfiguration(VolatileState->CommitIndex);
    DiscardIncomingSnapshot();
    reply(true, true, request->TotalBytes);
}

void TRaft::RestoreAppliedIndex(uint64_t index) {
    if (index > uint64_t(INT64_MAX) || index > State->LastLogIndex)
        throw std::invalid_argument("Application progress exceeds recovered Raft log");
    // A correctly recovered application marker is evidence of commitment.
    // Protect its prefix immediately, before any AppendEntries can be handled.
    AdvanceCommitIndex(std::max(VolatileState->CommitIndex, index));
}

void TRaft::RebuildUncommittedLogUsage() {
    UncommittedLog.clear();
    UncommittedLogBytes = 0;
    const auto committed = std::max({State->CommitIndex, State->SnapshotIndex,
        VolatileState ? VolatileState->CommitIndex : uint64_t(0)});
    for (uint64_t index = committed + 1; index <= State->LastLogIndex; ++index) {
        auto entry = State->Get(static_cast<int64_t>(index));
        if (!entry) throw std::logic_error("Missing uncommitted Raft log entry");
        RecordUncommittedLogEntry(index, entry->Len);
    }
}

void TRaft::PruneCommittedLogUsage(uint64_t commitIndex) {
    while (!UncommittedLog.empty() && UncommittedLog.front().Index <= commitIndex) {
        UncommittedLogBytes -= UncommittedLog.front().Bytes;
        UncommittedLog.pop_front();
    }
}

void TRaft::RemoveUncommittedLogSuffix(uint64_t firstIndex) {
    while (!UncommittedLog.empty() && UncommittedLog.back().Index >= firstIndex) {
        UncommittedLogBytes -= UncommittedLog.back().Bytes;
        UncommittedLog.pop_back();
    }
}

void TRaft::RecordUncommittedLogEntry(uint64_t index, uint32_t bytes) {
    if ((!UncommittedLog.empty() && index != UncommittedLog.back().Index + 1) ||
        (UncommittedLog.empty() && index <= std::max(State->CommitIndex, State->SnapshotIndex)))
        throw std::logic_error("Noncontiguous uncommitted Raft log accounting");
    if (bytes > UINT64_MAX - UncommittedLogBytes)
        throw std::overflow_error("Uncommitted Raft log byte accounting overflow");
    UncommittedLog.push_back({index, bytes});
    UncommittedLogBytes += bytes;
}

bool TRaft::FitsUncommittedLog(uint64_t bytes, size_t entries) const {
    uint64_t stableSuccessorBytes = 0;
    size_t stableSuccessorEntries = 0;
    if (Configuration && Configuration->Latest.IsJoint()) {
        const auto& joint = Configuration->Latest;
        stableSuccessorBytes = ConfigurationEntrySize(joint.OldVoters().size(), joint.NewVoters().size());
        stableSuccessorEntries = 1;
    }
    if (stableSuccessorBytes > LogLimits.MaxUncommittedBytes ||
        stableSuccessorEntries > LogLimits.MaxUncommittedEntries ||
        State->LastLogIndex > uint64_t(INT64_MAX))
        return false;
    const auto availableIndexes = uint64_t(INT64_MAX) - State->LastLogIndex;
    if (entries > availableIndexes || stableSuccessorEntries > availableIndexes - entries)
        return false;
    const auto maxBytes = LogLimits.MaxUncommittedBytes - stableSuccessorBytes;
    const auto maxEntries = LogLimits.MaxUncommittedEntries - stableSuccessorEntries;
    return UncommittedLogBytes <= maxBytes && bytes <= maxBytes - UncommittedLogBytes &&
        UncommittedLog.size() <= maxEntries && entries <= maxEntries - UncommittedLog.size();
}

bool TRaft::FitsProposalLog(uint64_t bytes, size_t entries, bool preserveStableSuccessor) const {
    auto proposalBytes = LogLimits.MaxUncommittedBytes - LogLimits.ReservedControlBytes;
    auto proposalEntries = LogLimits.MaxUncommittedEntries - LogLimits.ReservedControlEntries;
    if (preserveStableSuccessor && Configuration && Configuration->Latest.IsJoint()) {
        const auto& joint = Configuration->Latest;
        const auto stableBytes = ConfigurationEntrySize(joint.OldVoters().size(), joint.NewVoters().size());
        if (stableBytes > proposalBytes || !proposalEntries) return false;
        proposalBytes -= stableBytes;
        --proposalEntries;
    }
    return UncommittedLogBytes <= proposalBytes && bytes <= proposalBytes - UncommittedLogBytes &&
        UncommittedLog.size() <= proposalEntries && entries <= proposalEntries - UncommittedLog.size();
}

void TRaft::EnsureProposalLogCapacity(uint64_t bytes, size_t entries, bool preserveStableSuccessor) const {
    if (!FitsProposalLog(bytes, entries, preserveStableSuccessor)) throw TRaftLogCapacityExceeded();
}

void TRaft::AdvanceCommitIndex(uint64_t index) {
    if (index > State->LastLogIndex)
        throw std::logic_error("Invalid Raft commit index advance");
    const auto target = std::max({index, VolatileState->CommitIndex, State->CommitIndex});
    if (target > State->LastLogIndex)
        throw std::logic_error("Invalid persisted Raft commit index");
    if (State->CommitIndex < target) {
        State->CommitIndex = target;
        State->Commit();
    }
    VolatileState->CommitIndex = target;
    PruneCommittedLogUsage(target);
    if (ConfigurationScanRequired) RefreshConfiguration(target);
}

void TRaft::AdvanceLeaderCommit() {
    const auto previous = VolatileState->CommitIndex;
    VolatileState->CommitAdvance(*VotingQuorum, Id, *State);
    auto updated = VolatileState->CommitIndex;
    if (Configuration && Configuration->Latest.IsJoint() && !Configuration->Committed.IsJoint()) {
        const auto jointIndex = Configuration->Latest.ConfigurationIndex();
        const TQuorum oldVoters(Configuration->Latest.OldVoters());
        const auto fenceAcknowledgementIndex = oldVoters.Value([&](uint32_t id) {
            if (id == Id) return State->DurableIndex();
            const auto capability = VolatileState->PeerCapabilities.find(id);
            if (capability == VolatileState->PeerCapabilities.end() ||
                capability->second.Term != State->CurrentTerm || !capability->second.JointConsensus ||
                !capability->second.JointElectionFence)
                return uint64_t(0);
            const auto match = VolatileState->MatchIndex.find(id);
            return match == VolatileState->MatchIndex.end() ? uint64_t(0) : match->second;
        });
        if (updated >= jointIndex && fenceAcknowledgementIndex < jointIndex)
            updated = jointIndex - 1;
    }
    VolatileState->CommitIndex = previous;
    AdvanceCommitIndex(updated);
}

TRequestProcessor::TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm, const TNodeDict& nodes)
    : TRequestProcessor(std::move(raft), std::move(rsm), nodes, TAdmissionLimits{})
{ }

TRequestProcessor::TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm,
        const TNodeDict& nodes, TAdmissionLimits admissionLimits)
    : TRequestProcessor(std::move(raft), std::move(rsm), nodes, admissionLimits,
        std::make_shared<TTimeSource>())
{ }

TRequestProcessor::TRequestProcessor(std::shared_ptr<TRaft> raft, std::shared_ptr<IRsm> rsm,
        const TNodeDict& nodes, TAdmissionLimits admissionLimits, std::shared_ptr<ITimeSource> timeSource)
    : Raft(std::move(raft)), Rsm(std::move(rsm)), Nodes(nodes), AdmissionLimits(admissionLimits)
    , TimeSource(timeSource ? std::move(timeSource) : std::make_shared<TTimeSource>())
{
    if (!Raft || !Rsm) throw std::invalid_argument("Request processor requires Raft and application state");
    LeadershipObserver = dynamic_cast<ILeadershipObserver*>(Rsm.get());
    StreamingRsm = dynamic_cast<IStreamingRsm*>(Rsm.get());
    if (AdmissionLimits.RequestTimeout <= ITimeSource::Time::duration::zero())
        throw std::invalid_argument("Request timeout must be positive");
    ForwardingSession = AllocateForwardingSession();
    if (auto snapshot = Raft->GetState()->GetSnapshot(); snapshot) {
        const auto generation = Raft->GetState()->GetApplicationSnapshotGenerationReference();
        if (generation) {
            auto* generationRsm = dynamic_cast<IApplicationSnapshotGenerationRsm*>(Rsm.get());
            if (!generationRsm)
                throw std::invalid_argument("Recovered Raft state requires application snapshot generations");
            ValidateApplicationSnapshotGenerationReference(*generation, *snapshot);
            generationRsm->ValidateSnapshotGeneration(*generation, snapshot->Index);
            if (Rsm->LastAppliedIndex < snapshot->Index) {
                generationRsm->RestoreSnapshotGeneration(*generation, snapshot->Index);
                if (Rsm->LastAppliedIndex != snapshot->Index)
                    throw std::runtime_error("Application failed to restore its snapshot generation progress");
            }
        } else if (Rsm->LastAppliedIndex < snapshot->Index) {
            RestoreSnapshot(*snapshot, *Raft, *Rsm);
        }
    }
    if (Rsm->LastAppliedIndex < Raft->GetState()->SnapshotIndex)
        throw std::invalid_argument("Application progress precedes compacted log");
    const bool supportsIdempotentLog = dynamic_cast<IIdempotentRsm*>(Rsm.get()) != nullptr;
    if (!supportsIdempotentLog) {
        const auto state = Raft->GetState();
        for (uint64_t index = state->SnapshotIndex + 1; index <= state->LastLogIndex; ++index)
            if (state->RetainedLogFlags(index) & (TLogEntry::EIdempotent | TLogEntry::EIdempotencyControl))
                throw std::invalid_argument("Retained idempotency log entries require an idempotent RSM");
    }
    if (Raft->LogLimits.MaxLargeSnapshotImageBytes) {
        // Large mode requires a staging directory, so a writer's output goes
        // to a staging file rather than the heap, as a range source's does.
        if (!dynamic_cast<IStreamingSnapshotRsm*>(Rsm.get()) &&
            !dynamic_cast<IStreamingSnapshotWriterRsm*>(Rsm.get()))
            throw std::invalid_argument("Large snapshot images require file-backed application capture "
                "(IStreamingSnapshotRsm or IStreamingSnapshotWriterRsm)");
        if (!dynamic_cast<IStreamingSnapshotInstallRsm*>(Rsm.get()) &&
            !dynamic_cast<IApplicationSnapshotGenerationRsm*>(Rsm.get()))
            throw std::invalid_argument("Large snapshot images require source-backed application install "
                "(IStreamingSnapshotInstallRsm or snapshot generations)");
    }
    Raft->SetLocalIdempotentLogSupport(supportsIdempotentLog);
    Raft->SetLocalApplicationSnapshotInstallSupport(Rsm->SupportsApplicationSnapshotInstall());
    Raft->RestoreAppliedIndex(Rsm->LastAppliedIndex);
    Raft->SnapshotApplication = Rsm;
}

bool TRequestProcessor::TryAdmit(const TMessageHolder<TCommandRequest>& message,
        const std::shared_ptr<INode>& replyTo, uint64_t& admissionId) {
    return TryAdmit(message->Len, replyTo, admissionId);
}

bool TRequestProcessor::TryAdmit(uint64_t bytes, const std::shared_ptr<INode>& replyTo,
        uint64_t& admissionId) {
    admissionId = 0;
    if (!replyTo) return true;
    if (Admissions.size() >= AdmissionLimits.MaxPendingRequests ||
        PendingRequestBytes > AdmissionLimits.MaxPendingRequestBytes ||
        bytes > AdmissionLimits.MaxPendingRequestBytes - PendingRequestBytes)
        return false;

    auto id = NextAdmissionId ? NextAdmissionId : 1;
    while (Admissions.contains(id)) {
        ++id;
        if (!id) id = 1;
    }
    const auto now = TimeSource->Now();
    const auto deadline = now > ITimeSource::Max - AdmissionLimits.RequestTimeout
        ? ITimeSource::Max : now + AdmissionLimits.RequestTimeout;
    if (!AdmissionDeadlines.emplace(deadline, id).second)
        throw std::logic_error("Duplicate pending request admission ID");
    try {
        const bool inserted = Admissions.emplace(id, TAdmission{bytes, deadline}).second;
        if (!inserted) throw std::logic_error("Duplicate pending request admission ID");
    } catch (...) {
        AdmissionDeadlines.erase({deadline, id});
        throw;
    }
    PendingRequestBytes += bytes;
    NextAdmissionId = id + 1;
    admissionId = id;
    return true;
}

bool TRequestProcessor::AdmissionExpired(uint64_t admissionId, ITimeSource::Time now) const {
    if (!admissionId) return false;
    auto it = Admissions.find(admissionId);
    return it != Admissions.end() && now >= it->second.Deadline;
}

void TRequestProcessor::ReleaseAdmission(uint64_t admissionId) noexcept {
    if (!admissionId) return;
    auto it = Admissions.find(admissionId);
    if (it == Admissions.end()) return;
    if (it->second.Bytes > PendingRequestBytes) std::terminate();
    PendingRequestBytes -= it->second.Bytes;
    AdmissionDeadlines.erase({it->second.Deadline, admissionId});
    Admissions.erase(it);
}

void TRequestProcessor::ReleaseIdempotentPending(uint64_t index) noexcept {
    auto it = PendingIdempotentWrites.find(index);
    if (it == PendingIdempotentWrites.end()) return;
    if (it->second.ReservedReplyBytes > PendingReplyBytes) std::terminate();
    PendingReplyBytes -= it->second.ReservedReplyBytes;
    ReleaseAdmission(it->second.AdmissionId);
    PendingIdempotentWrites.erase(it);
}

void TRequestProcessor::EraseWriteAnswer(uint64_t index) noexcept {
    auto it = WriteAnswers.find(index);
    if (it == WriteAnswers.end()) return;
    if (it->second.Reply->Len > PendingReplyBytes) std::terminate();
    PendingReplyBytes -= it->second.Reply->Len;
    WriteAnswers.erase(it);
}

void TRequestProcessor::DispatchCommandRequest(TMessageHolder<TCommandRequest> message,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId) {
    if (message->Flags & TCommandRequest::EMembership)
        return OnMembershipRequest(std::move(message), replyTo, admissionId);
    if (message->Flags & TCommandRequest::EMembershipStatus)
        return OnMembershipStatus(std::move(message), replyTo, admissionId);
    if (message->Flags & TCommandRequest::ELeadershipTransfer)
        return OnLeadershipTransfer(std::move(message), replyTo, admissionId);
    if (!(message->Flags & TCommandRequest::EWrite))
        return OnReadRequest(std::move(message), replyTo, admissionId);
    return OnWriteRequest(std::move(message), replyTo, admissionId);
}

void TRequestProcessor::NotifyLeadership() {
    if (!LeadershipObserver) return;
    const bool leading = Raft->CurrentStateName() == EState::LEADER;
    const auto term = Raft->GetState()->CurrentTerm;
    if (ObservedLeaderTerm && (!leading || term != ObservedLeaderTerm)) {
        const auto stopped = ObservedLeaderTerm;
        ObservedLeaderTerm = 0;
        LeadershipObserver->OnLeadershipStopped(stopped);
    }
    if (leading && !ObservedLeaderTerm && LastAppliedTerm == term) {
        ObservedLeaderTerm = term;
        LeadershipObserver->OnLeadershipStarted(term);
    }
}

void TRequestProcessor::CheckStateChange() {
    PruneRequests();
    NotifyLeadership();
    if (WaitingStateChange.empty()) {
        return;
    }

    auto stateName = Raft->CurrentStateName();
    auto leaderId = Raft->GetLeaderId();

    if (stateName == EState::CANDIDATE || (stateName != EState::LEADER &&
        (leaderId == 0 || leaderId == Raft->GetId() || !Nodes.contains(leaderId)))) {
        return;
    }

    std::queue<TWaiting> apply;
    WaitingStateChange.swap(apply);
    while (!apply.empty()) {
        auto w = std::move(apply.front()); apply.pop();
        try {
            DispatchCommandRequest(std::move(w.Command), w.ReplyTo, w.AdmissionId);
        } catch (...) {
            ReleaseAdmission(w.AdmissionId);
            while (!apply.empty()) {
                ReleaseAdmission(apply.front().AdmissionId);
                apply.pop();
            }
            throw;
        }
    }
}

void TRequestProcessor::Forward(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId)
{
    if (!replyTo) {
        ReleaseAdmission(admissionId);
        return;
    }

    if (command->Flags & TCommandRequest::EForwarded) {
        // already forwarded
        ReleaseAdmission(admissionId);
        replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = command->Cookie, .ErrorCode = TCommandResponse::Failed}));
        return;
    }

    auto stateName = Raft->CurrentStateName();
    auto leaderId = Raft->GetLeaderId();
    if (stateName == EState::CANDIDATE || leaderId == 0 ||
        leaderId == Raft->GetId() || !Nodes.contains(leaderId)) {
        WaitingStateChange.emplace(TWaiting{0, 0, std::move(command), replyTo, 0, admissionId,
                                            TimeSource->Now()});
        return;
    }

    if (stateName == EState::FOLLOWER) {
        if (!NextForwardId) {
            ReleaseAdmission(admissionId);
            replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = command->Cookie,
                .ErrorCode = TCommandResponse::Failed}));
            return;
        }
        auto peer = Nodes.at(leaderId);
        const bool sessionized = peer->SupportsSessionizedForwarding();
        if (!sessionized && NextForwardId > UINT32_MAX && !peer->SupportsExtendedForwarding()) {
            ReleaseAdmission(admissionId);
            replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = command->Cookie,
                .ErrorCode = TCommandResponse::Failed}));
            return;
        }
        constexpr size_t V1RequestOverhead =
            sizeof(TForwardedCommandRequest) - sizeof(TCommandRequest);
        constexpr size_t SessionRequestOverhead =
            sizeof(TSessionForwardedCommandRequest) - sizeof(TCommandRequest);
        const auto requestOverhead = sessionized ? SessionRequestOverhead :
            NextForwardId > UINT32_MAX ? V1RequestOverhead : 0;
        if (requestOverhead && command->Len > TMessageLimits{}.MaxFrameBytes - requestOverhead) {
            ReleaseAdmission(admissionId);
            replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = command->Cookie,
                .ErrorCode = TCommandResponse::Overloaded}));
            return;
        }
        const auto forwardId = NextForwardId;
        NextForwardId = forwardId == UINT64_MAX ? 0 : forwardId + 1;
        Forwarded.emplace(forwardId, TForwarded{replyTo, peer, command->Cookie,
                                                leaderId, Raft->GetState()->CurrentTerm, admissionId,
                                                sessionized});
        bool accepted = false;
        try {
            if (sessionized) {
                const auto payloadBytes = command->Len - sizeof(TCommandRequest);
                auto forwarded = NewHoldedMessage<TSessionForwardedCommandRequest>(
                    sizeof(TSessionForwardedCommandRequest) + payloadBytes);
                forwarded->SessionId = ForwardingSession;
                forwarded->ForwardCookie = forwardId;
                forwarded->Flags = command->Flags | TCommandRequest::EForwarded;
                forwarded->ClientCookie = command->Cookie;
                if (payloadBytes) memcpy(forwarded->Data, command->Data, payloadBytes);
                accepted = peer->TrySend(std::move(forwarded));
            } else if (forwardId <= UINT32_MAX) {
                auto forwarded = NewHoldedMessage<TCommandRequest>(command->Len);
                memcpy(forwarded.Mes, command.Mes, command->Len);
                forwarded->Cookie = uint32_t(forwardId);
                forwarded->Flags |= TCommandRequest::EForwarded;
                accepted = peer->TrySend(std::move(forwarded));
            } else {
                const auto payloadBytes = command->Len - sizeof(TCommandRequest);
                auto forwarded = NewHoldedMessage<TForwardedCommandRequest>(
                    sizeof(TForwardedCommandRequest) + payloadBytes);
                forwarded->ForwardCookie = forwardId;
                forwarded->Flags = command->Flags | TCommandRequest::EForwarded;
                forwarded->ClientCookie = command->Cookie;
                if (payloadBytes) memcpy(forwarded->Data, command->Data, payloadBytes);
                accepted = peer->TrySend(std::move(forwarded));
            }
        } catch (...) {
            Forwarded.erase(forwardId);
            throw;
        }
        if (!accepted) {
            Forwarded.erase(forwardId);
            ReleaseAdmission(admissionId);
            replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = command->Cookie,
                .ErrorCode = TCommandResponse::Overloaded}));
        }
        return;
    }

    assert(false && "Wrong state");
}

void TRequestProcessor::ForwardIdempotent(TMessageHolder<TIdempotentCommandRequest> message,
        const TIdempotentOperationIdentity& identity, const std::shared_ptr<INode>& replyTo,
        uint64_t admissionId, uint64_t& reservedReplyBytes) {
    auto reject = [&](uint32_t errorCode) {
        if (reservedReplyBytes) {
            if (reservedReplyBytes > PendingReplyBytes) std::terminate();
            PendingReplyBytes -= reservedReplyBytes;
            reservedReplyBytes = 0;
        }
        ReleaseAdmission(admissionId);
        if (replyTo)
            replyTo->Send(MakeIdempotentResponse(identity, message->Cookie, 0, errorCode));
    };
    if (!replyTo) {
        ReleaseAdmission(admissionId);
        return;
    }

    const auto leaderId = Raft->GetLeaderId();
    if (Raft->CurrentStateName() != EState::FOLLOWER || !leaderId ||
        leaderId == Raft->GetId() || !Nodes.contains(leaderId)) {
        reject(TCommandResponse::Failed);
        return;
    }
    if (!NextForwardId) {
        reject(TCommandResponse::Failed);
        return;
    }
    auto peer = Nodes.at(leaderId);
    if (!peer->SupportsSessionizedForwarding()) {
        reject(TCommandResponse::Unsupported);
        return;
    }
    if (message->Len > TMessageLimits{}.MaxFrameBytes - sizeof(TSessionForwardedCommandRequest)) {
        reject(TCommandResponse::Overloaded);
        return;
    }

    const auto forwardId = NextForwardId;
    NextForwardId = forwardId == UINT64_MAX ? 0 : forwardId + 1;
    Forwarded.emplace(forwardId, TForwarded{
        .Client = replyTo,
        .Peer = peer,
        .OriginalCookie = message->Cookie,
        .LeaderId = leaderId,
        .Term = Raft->GetState()->CurrentTerm,
        .AdmissionId = admissionId,
        .Sessionized = true,
        .Idempotent = true,
        .IdempotentIdentity = identity,
        .ReservedReplyBytes = reservedReplyBytes,
    });

    bool accepted = false;
    try {
        auto forwarded = NewHoldedMessage<TSessionForwardedCommandRequest>(
            sizeof(TSessionForwardedCommandRequest) + message->Len);
        forwarded->SessionId = ForwardingSession;
        forwarded->ForwardCookie = forwardId;
        forwarded->Flags = TCommandRequest::EWrite | TCommandRequest::EForwarded |
            TSessionForwardedCommandRequest::EIdempotent;
        forwarded->ClientCookie = message->Cookie;
        memcpy(forwarded->Data, message.Mes, message->Len);
        accepted = peer->TrySend(std::move(forwarded));
    } catch (...) {
        Forwarded.erase(forwardId);
        throw;
    }
    if (!accepted) {
        Forwarded.erase(forwardId);
        reject(TCommandResponse::Overloaded);
        return;
    }
    reservedReplyBytes = 0; // The forwarding record now owns the reservation.
}

void TRequestProcessor::OnReadRequest(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId)
{
    auto stateName = Raft->CurrentStateName();
    auto flags = command->Flags;
    assert(!(flags & TCommandRequest::EWrite));

    // stale read, default read (from leader)
    if (!(flags & TCommandRequest::EConsistent) &&
        ((flags & TCommandRequest::EStale) || stateName == EState::LEADER)) {
        const bool stale = flags & TCommandRequest::EStale;
        const auto index = stale ? Raft->GetVolatileState()->CommitIndex : Raft->GetLastIndex();
        const auto term = stale ? 0 : Raft->GetState()->CurrentTerm;
        Waiting.emplace(TWaiting{index, 0, std::move(command), replyTo, term, admissionId});
        return;
    }

    if (stateName != EState::LEADER) {
        return Forward(std::move(command), replyTo, admissionId);
    }

    // Consistent read
    const auto term = Raft->GetState()->CurrentTerm;
    const auto index = Raft->GetLastIndex();
    auto seqno = Raft->ApproveRead();
    assert(StrongWaiting.empty() || (StrongWaiting.back().Index <= index && StrongWaiting.back().Seqno <= seqno));
    StrongWaiting.emplace(TWaiting{index, seqno, std::move(command), replyTo, term, admissionId});
}

// ProcessWaiting prunes before its loops, and nothing in them changes the
// Raft role or term, so they never find a waiter from another term or role
// (tools/coverage.sh). If one did, PruneRequests would return early while the
// role, term and leader matched its last call, leave the waiter in place and
// the loop would spin; forget that call so the waiter is removed.
void TRequestProcessor::ForcePruneRequests() {
    RequestsState = EState::NONE;
    PruneRequests();
}

void TRequestProcessor::ExpireLeaderWaits(ITimeSource::Time now) {
    const auto limit = AdmissionLimits.LeaderWaitTimeout;
    if (limit <= ITimeSource::Time::duration::zero()) return;
    // Queued in arrival order, so the oldest waiter is at the front.
    std::vector<std::pair<std::shared_ptr<INode>, uint32_t>> rejected;
    while (!WaitingStateChange.empty() && now - WaitingStateChange.front().WaitingSince >= limit) {
        auto waiting = std::move(WaitingStateChange.front());
        WaitingStateChange.pop();
        ReleaseAdmission(waiting.AdmissionId);
        if (waiting.ReplyTo) rejected.emplace_back(waiting.ReplyTo, waiting.Command->Cookie);
    }
    for (auto& [replyTo, cookie] : rejected)
        replyTo->Send(NewHoldedMessage(TCommandResponse{
            .Cookie = cookie, .ErrorCode = TCommandResponse::Failed}));
}

void TRequestProcessor::PruneRequests(const std::shared_ptr<INode>& disconnected) {
    ExpireRequests(TimeSource->Now(), disconnected);
    if (!disconnected) ExpireLeaderWaits(TimeSource->Now());
    const auto term = Raft->GetState()->CurrentTerm;
    const auto state = Raft->CurrentStateName();
    const bool leader = state == EState::LEADER;
    const auto leaderId = Raft->GetLeaderId();
    if (!disconnected) {
        if (RequestsTerm == term && RequestsState == state && RequestsLeaderId == leaderId) return;
        RequestsTerm = term;
        RequestsState = state;
        RequestsLeaderId = leaderId;
    }
    std::vector<std::pair<std::shared_ptr<INode>, uint32_t>> rejected;
    struct TRejectedIdempotent {
        std::shared_ptr<INode> ReplyTo;
        TIdempotentOperationIdentity Identity;
        uint32_t Cookie;
    };
    std::vector<TRejectedIdempotent> rejectedIdempotent;
    for (auto* queue : {&Waiting, &StrongWaiting, &WaitingStateChange}) {
        std::queue<TWaiting> retained;
        while (!queue->empty()) {
            auto waiting = std::move(queue->front());
            queue->pop();
            const bool remove = disconnected ? waiting.ReplyTo == disconnected :
                waiting.Term != 0 && (!leader || waiting.Term != term);
            if (!remove) {
                retained.push(std::move(waiting));
                continue;
            }
            if (waiting.Command->Flags & TCommandRequest::EWrite) {
                PendingWriteTerms.erase(waiting.Index);
                EraseWriteAnswer(waiting.Index);
            }
            ReleaseAdmission(waiting.AdmissionId);
            if (!disconnected && waiting.ReplyTo)
                rejected.emplace_back(waiting.ReplyTo, waiting.Command->Cookie);
        }
        queue->swap(retained);
    }
    for (auto it = PendingIdempotentWrites.begin(); it != PendingIdempotentWrites.end();) {
        const bool remove = disconnected ? it->second.ReplyTo == disconnected :
            it->second.Term != 0 && (!leader || it->second.Term != term);
        if (!remove) { ++it; continue; }
        auto pending = std::move(it->second);
        it = PendingIdempotentWrites.erase(it);
        if (pending.ReservedReplyBytes > PendingReplyBytes) std::terminate();
        PendingReplyBytes -= pending.ReservedReplyBytes;
        ReleaseAdmission(pending.AdmissionId);
        if (!disconnected && pending.ReplyTo)
            rejectedIdempotent.push_back({pending.ReplyTo, pending.Identity, pending.Cookie});
    }
    std::vector<std::pair<uint64_t, TIdempotencyControlCallback>> lostControls;
    if (!disconnected) {
        for (auto it = PendingIdempotencyControls.begin(); it != PendingIdempotencyControls.end();) {
            if (leader && it->second.Term == term) { ++it; continue; }
            lostControls.emplace_back(it->first, std::move(it->second.OnDone));
            it = PendingIdempotencyControls.erase(it);
        }
    }
    CancelForwarded(disconnected);
    for (auto& [replyTo, cookie] : rejected)
        replyTo->Send(NewHoldedMessage(TCommandResponse{
            .Cookie = cookie, .ErrorCode = TCommandResponse::Failed}));
    for (auto& pending : rejectedIdempotent)
        pending.ReplyTo->Send(MakeIdempotentResponse(pending.Identity, pending.Cookie,
            0, TCommandResponse::Failed));
    for (auto& [index, onDone] : lostControls) {
        try {
            onDone(TIdempotencyControlResult{
                .Index = index, .Outcome = EIdempotencyControlOutcome::LeadershipLost});
        } catch (...) { std::terminate(); }
    }
}

void TRequestProcessor::ExpireRequests(ITimeSource::Time now,
        const std::shared_ptr<INode>& disconnected) {
    if (AdmissionDeadlines.empty() || now < AdmissionDeadlines.begin()->first) return;
    std::unordered_set<uint64_t> expired;
    for (auto it = AdmissionDeadlines.begin(); it != AdmissionDeadlines.end() && now >= it->first; ++it)
        expired.insert(it->second);

    std::vector<std::pair<std::shared_ptr<INode>, uint32_t>> rejected;
    struct TExpiredIdempotent {
        std::shared_ptr<INode> ReplyTo;
        TIdempotentOperationIdentity Identity;
        uint32_t Cookie;
    };
    std::vector<TExpiredIdempotent> rejectedIdempotent;
    for (auto* queue : {&Waiting, &StrongWaiting, &WaitingStateChange}) {
        std::queue<TWaiting> retained;
        while (!queue->empty()) {
            auto waiting = std::move(queue->front());
            queue->pop();
            if (!expired.contains(waiting.AdmissionId)) {
                retained.push(std::move(waiting));
                continue;
            }
            if (waiting.Command->Flags & TCommandRequest::EWrite) {
                PendingWriteTerms.erase(waiting.Index);
                EraseWriteAnswer(waiting.Index);
            }
            if (waiting.ReplyTo && waiting.ReplyTo != disconnected)
                rejected.emplace_back(waiting.ReplyTo, waiting.Command->Cookie);
        }
        queue->swap(retained);
    }

    for (auto it = PendingIdempotentWrites.begin(); it != PendingIdempotentWrites.end();) {
        if (!expired.contains(it->second.AdmissionId)) { ++it; continue; }
        auto pending = std::move(it->second);
        it = PendingIdempotentWrites.erase(it);
        if (pending.ReservedReplyBytes > PendingReplyBytes) std::terminate();
        PendingReplyBytes -= pending.ReservedReplyBytes;
        if (pending.ReplyTo && pending.ReplyTo != disconnected)
            rejectedIdempotent.push_back({pending.ReplyTo, pending.Identity, pending.Cookie});
    }

    for (auto it = Forwarded.begin(); it != Forwarded.end();) {
        if (!expired.contains(it->second.AdmissionId)) { ++it; continue; }
        auto pending = std::move(it->second);
        it = Forwarded.erase(it);
        if (pending.Idempotent) {
            if (pending.ReservedReplyBytes > PendingReplyBytes) std::terminate();
            PendingReplyBytes -= pending.ReservedReplyBytes;
            if (pending.Client && pending.Client != disconnected)
                rejectedIdempotent.push_back({pending.Client, pending.IdempotentIdentity,
                    pending.OriginalCookie});
        } else if (pending.Client && pending.Client != disconnected) {
            rejected.emplace_back(pending.Client, pending.OriginalCookie);
        }
    }

    for (auto id : expired) ReleaseAdmission(id);
    for (auto& [replyTo, cookie] : rejected)
        replyTo->Send(NewHoldedMessage(TCommandResponse{
            .Cookie = cookie, .ErrorCode = TCommandResponse::TimedOut}));
    for (auto& pending : rejectedIdempotent)
        pending.ReplyTo->Send(MakeIdempotentResponse(pending.Identity, pending.Cookie,
            0, TCommandResponse::TimedOut));
}

void TRequestProcessor::CancelForwarded(const std::shared_ptr<INode>& disconnected, bool peerFailure) {
    for (auto it = Forwarded.begin(); it != Forwarded.end();) {
        const auto& route = it->second;
        const bool remove = disconnected ?
            (peerFailure ? route.Peer == disconnected : route.Client == disconnected) :
            Raft->CurrentStateName() != EState::FOLLOWER ||
            route.Term != Raft->GetState()->CurrentTerm || route.LeaderId != Raft->GetLeaderId();
        if (!remove) { ++it; continue; }
        auto pending = std::move(it->second);
        it = Forwarded.erase(it);
        ReleaseAdmission(pending.AdmissionId);
        if (pending.Idempotent) {
            if (pending.ReservedReplyBytes > PendingReplyBytes) std::terminate();
            PendingReplyBytes -= pending.ReservedReplyBytes;
            if (!disconnected || peerFailure) pending.Client->Send(MakeIdempotentResponse(
                pending.IdempotentIdentity, pending.OriginalCookie, 0, TCommandResponse::Failed));
        } else if (!disconnected || peerFailure) {
            pending.Client->Send(NewHoldedMessage(TCommandResponse{
                .Cookie = pending.OriginalCookie, .ErrorCode = TCommandResponse::Failed}));
        }
    }
}

void TRequestProcessor::OnMembershipRequest(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId) {
    if (Raft->CurrentStateName() != EState::LEADER)
        return Forward(std::move(command), replyTo, admissionId);
    const auto cookie = command->Cookie;
    auto refuse = [&](uint32_t code, const std::string& reason) {
        ReleaseAdmission(admissionId);
        if (!replyTo) return;
        auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + reason.size());
        reply->Cookie = cookie;
        reply->ErrorCode = code;
        memcpy(reply->Data, reason.data(), reason.size());
        replyTo->Send(std::move(reply));
    };
    uint64_t index = 0;
    try {
        const auto target = DecodeMembershipTarget(std::string_view(command->Data,
            command->Len - sizeof(TCommandRequest)));
        index = Raft->ProposeMembershipTarget(target);
    } catch (const TRaftLogCapacityExceeded& error) {
        return refuse(TCommandResponse::Overloaded, error.what());
    } catch (const TMembershipTargetSupportRefreshing& error) {
        // Transient: the log is unchanged and the client retries.
        return refuse(TCommandResponse::Failed, error.what());
    } catch (const std::exception& error) {
        // An invalid target, an unknown voter, or members without support:
        // definite, the log is unchanged.
        return refuse(TCommandResponse::Unsupported, error.what());
    }
    if (!replyTo) { ReleaseAdmission(admissionId); return; }
    // Answered by ProcessWaiting once this leader has applied the entry.
    Waiting.emplace(TWaiting{index, 0, std::move(command), replyTo, Raft->GetState()->CurrentTerm, admissionId});
}

void TRequestProcessor::OnMembershipStatus(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId) {
    ReleaseAdmission(admissionId);
    if (!replyTo) return;
    auto list = [](const std::vector<uint32_t>& ids) {
        std::string out;
        for (auto id : ids) out += (out.empty() ? "" : ",") + std::to_string(id);
        return out;
    };
    std::string report = "leader " + std::to_string(Raft->GetLeaderId()) + "\n";
    const auto configuration = Raft->GetConfigurationState();
    const auto& committed = configuration.Committed;
    report += "configuration " + std::to_string(committed.ConfigurationIndex()) + " " +
        (committed.IsJoint() ? list(committed.OldVoters()) + "->" + list(committed.NewVoters())
                             : list(committed.OldVoters())) +
        (configuration.HasUncommittedConfiguration() ? " pending" : "") + "\n";
    if (const auto target = Raft->GetCommittedMembershipTarget())
        report += "target " + std::to_string(target->first) + " " + list(target->second.Voters) + "\n";
    auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + report.size());
    reply->Cookie = command->Cookie;
    reply->Index = Raft->GetVolatileState()->CommitIndex;
    memcpy(reply->Data, report.data(), report.size());
    replyTo->Send(std::move(reply));
}

namespace {

// The reply route of a leadership transfer that a follower forwarded: relays
// the leader's own answers (a refusal, or success) and drops the bare failure
// that a forwarded request gets when the leader changes, since a transfer
// that works always changes it. The follower's waiter decides then.
class TTransferRelayNode final : public INode {
public:
    explicit TTransferRelayNode(std::function<void(TMessageHolder<TCommandResponse>)> onReply)
        : OnReply(std::move(onReply)) { }
    void Send(TMessageHolder<TMessage> message) override {
        if (message && message->Type == uint32_t(EMessageType::COMMAND_RESPONSE))
            OnReply(message.Cast<TCommandResponse>());
    }
    bool TrySend(TMessageHolder<TMessage> message) override { Send(std::move(message)); return true; }
    void Drain() override { }

private:
    std::function<void(TMessageHolder<TCommandResponse>)> OnReply;
};

} // namespace

void TRequestProcessor::AnswerTransfer(TTransferAnswer& answer, uint32_t code, std::string_view text) {
    if (answer.Answered) return;
    answer.Answered = true;
    ReleaseAdmission(answer.AdmissionId);
    if (!answer.ReplyTo) return;
    auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + text.size());
    reply->Cookie = answer.Cookie;
    reply->ErrorCode = code;
    reply->Index = Raft->GetVolatileState()->CommitIndex;
    memcpy(reply->Data, text.data(), text.size());
    answer.ReplyTo->Send(std::move(reply));
}

void TRequestProcessor::OnLeadershipTransfer(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId) {
    auto answer = std::make_shared<TTransferAnswer>(TTransferAnswer{
        .Cookie = command->Cookie, .ReplyTo = replyTo, .AdmissionId = admissionId});
    if (command->Len - sizeof(TCommandRequest) != sizeof(uint32_t))
        return AnswerTransfer(*answer, TCommandResponse::Unsupported, "a leadership transfer names one node id");
    uint32_t target = 0;
    memcpy(&target, command->Data, sizeof(target));
    if (!target) return AnswerTransfer(*answer, TCommandResponse::Unsupported, "a leadership transfer names one node id");
    const auto done = "leader " + std::to_string(target) + "\n";
    // Already there, as etcd answers a move to the current leader.
    if (Raft->GetLeaderId() == target &&
        (target != Raft->GetId() || Raft->CurrentStateName() == EState::LEADER))
        return AnswerTransfer(*answer, 0, done);
    const auto now = TimeSource->Now();
    const auto deadline = now + 2 * Raft->ElectionTimeout();
    if (Raft->CurrentStateName() != EState::LEADER) {
        // Requeued after an election (WaitingStateChange): its waiter exists.
        if (std::dynamic_pointer_cast<TTransferRelayNode>(replyTo))
            return Forward(std::move(command), replyTo, admissionId);
        // The admission stays with the forwarded copy; the waiter holds none.
        answer->AdmissionId = 0;
        TransferWaiters.push_back(TTransferWaiter{.Target = target, .Deadline = deadline, .Answer = answer});
        auto relay = std::make_shared<TTransferRelayNode>([this, answer](TMessageHolder<TCommandResponse> reply) {
            const auto bytes = reply->Len - sizeof(TCommandResponse);
            if (reply->ErrorCode == TCommandResponse::Failed && !bytes) return;
            AnswerTransfer(*answer, reply->ErrorCode, std::string_view(reply->Data, bytes));
        });
        return Forward(std::move(command), relay, admissionId);
    }
    try {
        Raft->TransferLeadership(target, now);
    } catch (const std::exception& error) {
        // Not a voter, a configuration change in flight, no entry of this
        // term committed yet: definite, nothing changed.
        return AnswerTransfer(*answer, TCommandResponse::Unsupported, error.what());
    }
    TransferWaiters.push_back(TTransferWaiter{.Target = target, .Deadline = deadline, .Answer = answer});
}

void TRequestProcessor::ProcessLeadershipTransfers() {
    if (TransferWaiters.empty()) return;
    const auto now = TimeSource->Now();
    const auto leader = Raft->GetLeaderId();
    const bool settled = leader && Raft->CurrentStateName() != EState::CANDIDATE;
    std::erase_if(TransferWaiters, [&](TTransferWaiter& waiter) {
        if (waiter.Answer->Answered) return true;
        if (settled && leader == waiter.Target) {
            AnswerTransfer(*waiter.Answer, 0, "leader " + std::to_string(leader) + "\n");
        } else if (now >= waiter.Deadline) {
            AnswerTransfer(*waiter.Answer, TCommandResponse::Failed,
                "node " + std::to_string(waiter.Target) + " did not take over leadership in time");
        } else {
            return false;
        }
        return true;
    });
}

void TRequestProcessor::OnWriteRequest(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, uint64_t admissionId) {
    auto stateName = Raft->CurrentStateName();
    auto flags = command->Flags;
    assert((flags & TCommandRequest::EWrite));

    if (stateName == EState::LEADER) {
        const auto term = Raft->GetState()->CurrentTerm;
        const auto cookie = command->Cookie;
        auto prepared = Rsm->Prepare(command);
        if (AdmissionExpired(admissionId, TimeSource->Now())) {
            ReleaseAdmission(admissionId);
            if (replyTo) replyTo->Send(NewHoldedMessage(TCommandResponse{
                .Cookie = cookie, .ErrorCode = TCommandResponse::TimedOut}));
            return;
        }
        uint64_t index;
        try {
            index = Raft->Append(std::move(prepared));
        } catch (const TRaftLogCapacityExceeded&) {
            const bool expired = AdmissionExpired(admissionId, TimeSource->Now());
            ReleaseAdmission(admissionId);
            if (replyTo) replyTo->Send(NewHoldedMessage(TCommandResponse{
                .Cookie = cookie, .ErrorCode = expired ? TCommandResponse::TimedOut : TCommandResponse::Overloaded}));
            return;
        }
        if (AdmissionExpired(admissionId, TimeSource->Now())) {
            ReleaseAdmission(admissionId);
            if (replyTo) replyTo->Send(NewHoldedMessage(TCommandResponse{
                .Cookie = cookie, .ErrorCode = TCommandResponse::TimedOut}));
            return;
        }
        if (replyTo) {
            PendingWriteTerms[index] = term;
            Waiting.emplace(TWaiting{index, 0, std::move(command), replyTo, term, admissionId});
        }
    } else {
        Forward(std::move(command), replyTo, admissionId);
    }
}

void TRequestProcessor::OnCommandRequest(TMessageHolder<TCommandRequest> command, const std::shared_ptr<INode>& replyTo) {
    if (!command.HasValidExtent() || command->Type != uint32_t(EMessageType::COMMAND_REQUEST))
        throw TMessageError("Invalid command request");
    ValidateMessageTree(command);
    PruneRequests();
    if (command->Flags & TCommandRequest::EStream) {
        OnStreamRequest(std::move(command), replyTo);
        return;
    }
    const auto cookie = command->Cookie;
    uint64_t admissionId = 0;
    if (!TryAdmit(command, replyTo, admissionId)) {
        if (replyTo) replyTo->Send(NewHoldedMessage(TCommandResponse{
            .Cookie = cookie, .ErrorCode = TCommandResponse::Overloaded}));
        return;
    }
    try {
        constexpr uint32_t membershipFlags = TCommandRequest::EMembership | TCommandRequest::EMembershipStatus |
            TCommandRequest::ELeadershipTransfer;
        if (command->Flags & membershipFlags) {
            // Admin requests never reach the application: one kind at a time,
            // with only the forwarding marker beside it.
            const auto kind = command->Flags & membershipFlags;
            if ((kind != TCommandRequest::EMembership && kind != TCommandRequest::EMembershipStatus &&
                 kind != TCommandRequest::ELeadershipTransfer) ||
                (command->Flags & ~(membershipFlags | TCommandRequest::EForwarded)))
                throw TMessageError("Invalid membership request flags");
        } else {
            Rsm->Validate(command);
        }
        if (AdmissionExpired(admissionId, TimeSource->Now())) {
            ReleaseAdmission(admissionId);
            if (replyTo) replyTo->Send(NewHoldedMessage(TCommandResponse{
                .Cookie = cookie, .ErrorCode = TCommandResponse::TimedOut}));
            return;
        }
        DispatchCommandRequest(std::move(command), replyTo, admissionId);
    } catch (...) {
        ReleaseAdmission(admissionId);
        throw;
    }
}

void TRequestProcessor::OnIdempotentCommandRequest(
        TMessageHolder<TIdempotentCommandRequest> command,
        const std::shared_ptr<INode>& replyTo) {
    OnIdempotentCommandRequestInternal(std::move(command), replyTo, false);
}

uint64_t TRequestProcessor::ProposeIdempotencyControl(TIdempotencyControlOperation operation,
        TIdempotencyControlCallback onDone) {
    if (Raft->CurrentStateName() != EState::LEADER)
        throw std::logic_error("Only a leader can propose idempotency control entries");
    auto* idempotentRsm = dynamic_cast<IIdempotentRsm*>(Rsm.get());
    if (!idempotentRsm)
        throw std::logic_error("Idempotency control entries require an idempotent RSM");
    if (!Raft->CanAppendIdempotencyControlEntries())
        throw std::logic_error("Idempotency control entries require support from every replication target");

    ValidateIdempotencyControlOperation(operation);
    idempotentRsm->ValidateIdempotencyControl(operation);
    auto applicationEntry = idempotentRsm->PrepareIdempotencyControl(operation);
    if (!applicationEntry.HasValidExtent() ||
        applicationEntry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
        applicationEntry->Len < sizeof(TLogEntry))
        throw TMessageError("Idempotent RSM prepared an invalid control application entry");
    applicationEntry->Term = Raft->GetState()->CurrentTerm;
    auto controlEntry = EncodeIdempotencyControlLogEntry(operation, std::move(applicationEntry));
    if (!onDone) return Raft->Append(std::move(controlEntry));
    // Allocate the record first so that keeping it cannot fail after the append.
    PendingIdempotencyControls.reserve(PendingIdempotencyControls.size() + 1);
    decltype(PendingIdempotencyControls) staging;
    staging.emplace(0, TIdempotencyControlPending{
        .Term = Raft->GetState()->CurrentTerm, .OnDone = std::move(onDone)});
    auto record = staging.extract(staging.begin());
    const auto index = Raft->Append(std::move(controlEntry));
    record.key() = index;
    PendingIdempotencyControls.erase(index);
    PendingIdempotencyControls.insert(std::move(record));
    return index;
}

void TRequestProcessor::OnIdempotentCommandRequestInternal(
        TMessageHolder<TIdempotentCommandRequest> command,
        const std::shared_ptr<INode>& replyTo, bool forwarded) {
    ValidateIdempotentCommandRequest(command);
    TIdempotentOperationIdentity identity{
        .Epoch = command->Epoch,
        .SessionIdHigh = command->SessionIdHigh,
        .SessionIdLow = command->SessionIdLow,
        .Sequence = command->Sequence,
    };
    auto respond = [&](uint32_t errorCode) {
        if (replyTo) replyTo->Send(MakeIdempotentResponse(identity, command->Cookie, 0, errorCode));
    };
    auto* idempotentRsm = dynamic_cast<IIdempotentRsm*>(Rsm.get());
    if (!idempotentRsm) {
        respond(TCommandResponse::Unsupported);
        return;
    }

    PruneRequests();
    const auto cookie = command->Cookie;
    uint64_t admissionId = 0;
    if (!TryAdmit(command->Len, replyTo, admissionId)) {
        respond(TCommandResponse::Overloaded);
        return;
    }

    uint64_t reservedReplyBytes = 0;
    try {
        idempotentRsm->ValidateIdempotent(command);
        identity.PayloadDigest = ComputeIdempotentPayloadDigest(std::string_view(
            command->Data, command->Len - sizeof(TIdempotentCommandRequest)));
        if (AdmissionExpired(admissionId, TimeSource->Now())) {
            ReleaseAdmission(admissionId);
            respond(TCommandResponse::TimedOut);
            return;
        }

        if (replyTo) {
            const auto responseDataBound = idempotentRsm->IdempotentResponseSizeUpperBound(command);
            const auto maxResponseDataBytes = TMessageLimits{}.MaxFrameBytes -
                sizeof(TIdempotentCommandResponse);
            if (responseDataBound > maxResponseDataBytes) {
                ReleaseAdmission(admissionId);
                respond(TCommandResponse::Overloaded);
                return;
            }
            reservedReplyBytes = sizeof(TIdempotentCommandResponse) + responseDataBound;
            if (PendingReplyBytes > AdmissionLimits.MaxPendingReplyBytes ||
                reservedReplyBytes > AdmissionLimits.MaxPendingReplyBytes - PendingReplyBytes) {
                reservedReplyBytes = 0;
                ReleaseAdmission(admissionId);
                respond(TCommandResponse::Overloaded);
                return;
            }
            PendingReplyBytes += reservedReplyBytes;
        }

        if (Raft->CurrentStateName() != EState::LEADER) {
            if (forwarded) {
                if (reservedReplyBytes) {
                    PendingReplyBytes -= reservedReplyBytes;
                    reservedReplyBytes = 0;
                }
                ReleaseAdmission(admissionId);
                respond(TCommandResponse::Failed);
                return;
            }
            ForwardIdempotent(std::move(command), identity, replyTo, admissionId, reservedReplyBytes);
            return;
        }
        if (!Raft->CanAppendIdempotentLogEntries()) {
            if (reservedReplyBytes) {
                PendingReplyBytes -= reservedReplyBytes;
                reservedReplyBytes = 0;
            }
            ReleaseAdmission(admissionId);
            respond(TCommandResponse::Unsupported);
            return;
        }

        auto applicationEntry = idempotentRsm->PrepareIdempotent(command);
        if (!applicationEntry.HasValidExtent() ||
            applicationEntry->Type != uint32_t(EMessageType::LOG_ENTRY))
            throw TMessageError("Idempotent RSM returned an invalid prepared log entry");
        applicationEntry->Term = Raft->GetState()->CurrentTerm;
        auto entry = EncodeIdempotentLogEntry(identity, std::move(applicationEntry));
        uint64_t index;
        try {
            index = Raft->Append(std::move(entry));
        } catch (const TRaftLogCapacityExceeded&) {
            const bool expired = AdmissionExpired(admissionId, TimeSource->Now());
            if (reservedReplyBytes) {
                PendingReplyBytes -= reservedReplyBytes;
                reservedReplyBytes = 0;
            }
            ReleaseAdmission(admissionId);
            respond(expired ? TCommandResponse::TimedOut : TCommandResponse::Overloaded);
            return;
        }

        if (!replyTo) return;
        if (AdmissionExpired(admissionId, TimeSource->Now())) {
            PendingReplyBytes -= reservedReplyBytes;
            reservedReplyBytes = 0;
            ReleaseAdmission(admissionId);
            respond(TCommandResponse::TimedOut);
            return;
        }
        auto [pending, inserted] = PendingIdempotentWrites.emplace(index, TIdempotentPending{
            .Term = Raft->GetState()->CurrentTerm,
            .Identity = identity,
            .Cookie = cookie,
            .ReplyTo = replyTo,
            .AdmissionId = admissionId,
            .ReservedReplyBytes = reservedReplyBytes,
        });
        if (!inserted) throw std::logic_error("Duplicate pending idempotent log index");
        (void)pending;
    } catch (...) {
        if (reservedReplyBytes) {
            if (reservedReplyBytes > PendingReplyBytes) std::terminate();
            PendingReplyBytes -= reservedReplyBytes;
        }
        ReleaseAdmission(admissionId);
        throw;
    }
}

void TRequestProcessor::OnForwardedCommandRequest(TMessageHolder<TForwardedCommandRequest> message,
        const std::shared_ptr<INode>& peer) {
    if (!message.HasValidExtent() || message->Type != uint32_t(EMessageType::FORWARDED_COMMAND_REQUEST))
        throw TMessageError("Invalid extended forwarded command request");
    ValidateMessageTree(message);
    if (!peer || message->ForwardCookie <= UINT32_MAX ||
        !(message->Flags & TCommandRequest::EForwarded) ||
        (message->Flags & ~(TCommandRequest::EWrite | TCommandRequest::EStale |
            TCommandRequest::EConsistent | TCommandRequest::EForwarded |
            TCommandRequest::EMembership | TCommandRequest::EMembershipStatus |
            TCommandRequest::ELeadershipTransfer)))
        throw TMessageError("Invalid extended forwarded command metadata");
    const auto payloadBytes = message->Len - sizeof(TForwardedCommandRequest);
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + payloadBytes);
    command->Flags = message->Flags;
    command->Cookie = message->ClientCookie;
    if (payloadBytes) memcpy(command->Data, message->Data, payloadBytes);
    auto reply = std::make_shared<TForwardedCommandReplyNode>(peer, message->ForwardCookie);
    OnCommandRequest(std::move(command), reply);
}

void TRequestProcessor::OnSessionForwardedCommandRequest(
        TMessageHolder<TSessionForwardedCommandRequest> message,
        const std::shared_ptr<INode>& peer) {
    if (!message.HasValidExtent() ||
        message->Type != uint32_t(EMessageType::SESSION_FORWARDED_COMMAND_REQUEST))
        throw TMessageError("Invalid sessionized forwarded command request");
    ValidateMessageTree(message);
    const bool idempotent = message->Flags & TSessionForwardedCommandRequest::EIdempotent;
    constexpr uint32_t commandFlags = TCommandRequest::EWrite | TCommandRequest::EStale |
        TCommandRequest::EConsistent | TCommandRequest::EForwarded |
        TCommandRequest::EMembership | TCommandRequest::EMembershipStatus |
        TCommandRequest::ELeadershipTransfer;
    if (!peer || !message->SessionId || !message->ForwardCookie ||
        !(message->Flags & TCommandRequest::EForwarded) ||
        (message->Flags & ~(commandFlags | TSessionForwardedCommandRequest::EIdempotent)) ||
        (idempotent && (message->Flags & commandFlags) !=
            (TCommandRequest::EWrite | TCommandRequest::EForwarded)))
        throw TMessageError("Invalid sessionized forwarded command metadata");
    const auto payloadBytes = message->Len - sizeof(TSessionForwardedCommandRequest);
    auto reply = std::make_shared<TForwardedCommandReplyNode>(
        peer, message->ForwardCookie, message->SessionId);
    if (idempotent) {
        if (payloadBytes < sizeof(TIdempotentCommandRequest))
            throw TMessageError("Truncated forwarded idempotent request");
        auto command = NewHoldedMessage<TIdempotentCommandRequest>(payloadBytes);
        memcpy(command.Mes, message->Data, payloadBytes);
        ValidateIdempotentCommandRequest(command);
        if (command->Cookie != message->ClientCookie)
            throw TMessageError("Forwarded idempotent cookie mismatch");
        OnIdempotentCommandRequestInternal(std::move(command), reply, true);
        return;
    }
    auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + payloadBytes);
    command->Flags = message->Flags;
    command->Cookie = message->ClientCookie;
    if (payloadBytes) memcpy(command->Data, message->Data, payloadBytes);
    OnCommandRequest(std::move(command), reply);
}

void TRequestProcessor::OnCommandResponse(TMessageHolder<TCommandResponse> command,
                                         const std::shared_ptr<INode>& peer) {
    if (!command.HasValidExtent() || command->Type != uint32_t(EMessageType::COMMAND_RESPONSE))
        throw TMessageError("Invalid command response");
    ValidateMessageTree(command);
    PruneRequests();
    auto it = Forwarded.find(command->Cookie);
    if (it == Forwarded.end() || it->second.Sessionized || !peer || it->second.Peer != peer) return;
    auto pending = std::move(it->second);
    Forwarded.erase(it);
    ReleaseAdmission(pending.AdmissionId);
    auto reply = NewHoldedMessage<TCommandResponse>(command->Len);
    memcpy(reply.Mes, command.Mes, command->Len);
    reply->Cookie = pending.OriginalCookie;
    pending.Client->Send(std::move(reply));
}

void TRequestProcessor::OnForwardedCommandResponse(TMessageHolder<TForwardedCommandResponse> message,
        const std::shared_ptr<INode>& peer) {
    if (!message.HasValidExtent() || message->Type != uint32_t(EMessageType::FORWARDED_COMMAND_RESPONSE))
        throw TMessageError("Invalid extended forwarded command response");
    ValidateMessageTree(message);
    const auto dataBytes = message->Len - sizeof(TForwardedCommandResponse);
    if (!peer || message->ForwardCookie <= UINT32_MAX)
        throw TMessageError("Invalid extended forwarded response metadata");
    PruneRequests();
    auto it = Forwarded.find(message->ForwardCookie);
    if (it == Forwarded.end() || it->second.Sessionized || it->second.Peer != peer) return;
    auto pending = std::move(it->second);
    Forwarded.erase(it);
    ReleaseAdmission(pending.AdmissionId);
    auto response = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + dataBytes);
    response->Index = message->Index;
    response->Cookie = pending.OriginalCookie;
    response->ErrorCode = message->ErrorCode;
    if (dataBytes) memcpy(response->Data, message->Data, dataBytes);
    pending.Client->Send(std::move(response));
}

void TRequestProcessor::OnSessionForwardedCommandResponse(
        TMessageHolder<TSessionForwardedCommandResponse> message,
        const std::shared_ptr<INode>& peer) {
    if (!message.HasValidExtent() ||
        message->Type != uint32_t(EMessageType::SESSION_FORWARDED_COMMAND_RESPONSE))
        throw TMessageError("Invalid sessionized forwarded command response");
    ValidateMessageTree(message);
    const auto dataBytes = message->Len - sizeof(TSessionForwardedCommandResponse);
    if (!peer || !message->SessionId || !message->ForwardCookie)
        throw TMessageError("Invalid sessionized forwarded response metadata");
    PruneRequests();
    if (message->SessionId != ForwardingSession) return;
    auto it = Forwarded.find(message->ForwardCookie);
    if (it == Forwarded.end() || !it->second.Sessionized || it->second.Peer != peer) return;
    auto pending = std::move(it->second);
    Forwarded.erase(it);
    if (pending.Idempotent) {
        const auto maxDataBytes = std::min<uint64_t>(TMessageLimits{}.MaxFrameBytes,
            UINT32_MAX) - sizeof(TIdempotentCommandResponse);
        const bool validResult = message->ClientCookie == pending.OriginalCookie &&
            message->ErrorCode <= TCommandResponse::AlreadyCompleted &&
            (message->ErrorCode != TCommandResponse::Success || message->Index != 0) &&
            pending.ReservedReplyBytes >= sizeof(TIdempotentCommandResponse) &&
            dataBytes <= pending.ReservedReplyBytes - sizeof(TIdempotentCommandResponse) &&
            dataBytes <= maxDataBytes;
        auto response = validResult
            ? MakeIdempotentResponse(pending.IdempotentIdentity, pending.OriginalCookie,
                message->Index, message->ErrorCode,
                std::string_view(message->Data, validResult ? dataBytes : 0))
            : MakeIdempotentResponse(pending.IdempotentIdentity, pending.OriginalCookie,
                0, TCommandResponse::Failed);
        if (pending.ReservedReplyBytes > PendingReplyBytes) std::terminate();
        PendingReplyBytes -= pending.ReservedReplyBytes;
        ReleaseAdmission(pending.AdmissionId);
        pending.Client->Send(std::move(response));
        return;
    }
    ReleaseAdmission(pending.AdmissionId);
    auto response = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + dataBytes);
    response->Index = message->Index;
    response->Cookie = pending.OriginalCookie;
    response->ErrorCode = message->ErrorCode;
    if (dataBytes) memcpy(response->Data, message->Data, dataBytes);
    pending.Client->Send(std::move(response));
}

void TRequestProcessor::OnPeerDisconnected(const std::shared_ptr<INode>& peer) {
    if (peer) CancelForwarded(peer, true);
}

void TRequestProcessor::AddPeerEndpoint(uint32_t id, std::shared_ptr<INode> peer) {
    if (!id || id == Raft->GetId() || !peer)
        throw std::invalid_argument("Invalid request-routing peer endpoint");
    if (!Nodes.emplace(id, std::move(peer)).second)
        throw std::invalid_argument("Duplicate request-routing peer ID");
}

std::shared_ptr<INode> TRequestProcessor::PeerEndpoint(uint32_t id) const {
    const auto peer = Nodes.find(id);
    return peer == Nodes.end() ? std::shared_ptr<INode>{} : peer->second;
}

bool TRequestProcessor::ReplacePeerEndpoint(uint32_t id, const std::shared_ptr<INode>& oldPeer,
        const std::shared_ptr<INode>& newPeer) noexcept {
    if (!id || !oldPeer || !newPeer) return false;
    auto peer = Nodes.find(id);
    if (peer == Nodes.end() || peer->second != oldPeer) return false;
    peer->second = newPeer;
    return true;
}

void TRequestProcessor::RemovePeerEndpoint(uint32_t id, const std::shared_ptr<INode>& peer) noexcept {
    auto it = Nodes.find(id);
    if (it != Nodes.end() && it->second == peer) Nodes.erase(it);
}

void TRequestProcessor::CleanUp(const std::shared_ptr<INode>& replyTo) {
    if (!replyTo) return;
    PruneRequests(replyTo);
    CloseStreams(replyTo.get(), true);
}

bool TPushStream::Push(std::string_view data, uint64_t index) {
    if (!Open) return false;
    auto frame = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + data.size());
    frame->Cookie = StreamCookie;
    frame->Index = index;
    if (!data.empty()) memcpy(frame->Data, data.data(), data.size());
    if (Client->TrySend(std::move(frame))) return true;
    End(TCommandResponse::Overloaded, "stream overflowed", index);
    return false;
}

void TPushStream::End(uint32_t errorCode, std::string_view data, uint64_t index) {
    if (!Open) return;
    auto frame = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + data.size());
    frame->Cookie = StreamCookie;
    frame->Index = index;
    frame->ErrorCode = errorCode == TCommandResponse::Success ? uint32_t(TCommandResponse::StreamEnded) : errorCode;
    if (!data.empty()) memcpy(frame->Data, data.data(), data.size());
    auto client = Client;
    Close();
    // A connection that cannot queue even this is closed by its transport,
    // which tells the client as well.
    try { client->Send(std::move(frame)); } catch (const std::exception&) { }
}

void TPushStream::Close() {
    if (!Open) return;
    Open = false;
    if (auto detach = std::move(Detach)) detach(*this);
}

TRequestProcessor::~TRequestProcessor() {
    // Streams the application still holds stay closed, and never call back.
    for (auto& [client, streams] : Streams) {
        for (auto& [cookie, stream] : streams) {
            stream->Detach = nullptr;
            stream->Open = false;
        }
    }
}

void TRequestProcessor::CloseStreams(const INode* client, bool notify) {
    auto node = Streams.extract(client);
    if (!node) return;
    for (auto& [cookie, stream] : node.mapped()) {
        stream->Detach = nullptr;
        stream->Open = false;
        --StreamCount;
    }
    if (!notify || !StreamingRsm) return;
    for (auto& [cookie, stream] : node.mapped()) StreamingRsm->OnStreamClosed(stream);
}

void TRequestProcessor::OnStreamRequest(TMessageHolder<TCommandRequest> command,
        const std::shared_ptr<INode>& replyTo) {
    if (command->Flags != TCommandRequest::EStream) throw TMessageError("Invalid stream request flags");
    if (!replyTo) return;
    const auto cookie = command->Cookie;
    if (!StreamingRsm) {
        replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = cookie, .ErrorCode = TCommandResponse::Unsupported}));
        return;
    }
    std::shared_ptr<TPushStream> stream;
    bool opened = false;
    if (auto connection = Streams.find(replyTo.get()); connection != Streams.end()) {
        if (auto open = connection->second.find(cookie); open != connection->second.end()) stream = open->second;
    }
    if (!stream) {
        if (StreamCount >= AdmissionLimits.MaxStreams) {
            replyTo->Send(NewHoldedMessage(TCommandResponse{.Cookie = cookie, .ErrorCode = TCommandResponse::Overloaded}));
            return;
        }
        const INode* client = replyTo.get();
        stream.reset(new TPushStream(replyTo, cookie, [this, client, cookie](TPushStream&) {
            auto connection = Streams.find(client);
            if (connection == Streams.end() || !connection->second.erase(cookie)) return;
            --StreamCount;
            if (connection->second.empty()) Streams.erase(connection);
        }));
        Streams[client].emplace(cookie, stream);
        ++StreamCount;
        opened = true;
    }
    try {
        StreamingRsm->OnStreamRequest(std::move(command), stream, opened);
    } catch (const TMessageError& error) {
        stream->End(TCommandResponse::ApplicationRejected, error.what());
    }
}

void TRequestProcessor::ProcessCommitted() {
    PruneRequests();
    auto commitIndex = Raft->GetVolatileState()->CommitIndex;
    // Never rewind application progress, or overflow LastAppliedIndex + 1.
    if (commitIndex <= Rsm->LastAppliedIndex) { NotifyLeadership(); return; }
    auto& state = Raft->GetState();
    for (auto i = Rsm->LastAppliedIndex+1; i <= commitIndex; i++) {
        auto entry = state->Get(i);
        LastAppliedTerm = entry->Term;
        if (entry->Flags & TLogEntry::EConfiguration) {
            // Configuration is Raft metadata, never an application command.
            // Validate its control record and advance the application boundary
            // without exposing it to the state machine.
            DecodeConfigurationEntry(entry);
            Rsm->LastAppliedIndex = i;
            continue;
        }
        if (entry->Flags == TLogEntry::EStub || entry->Flags == TLogEntry::ECompactionCertificate ||
            entry->Flags == TLogEntry::EMembershipTarget) {
            // Raft metadata: a leader no-op, a compaction certificate or a
            // membership target.
            Rsm->LastAppliedIndex = i;
            continue;
        }
        if (entry->Flags == TLogEntry::EIdempotencyControl) {
            std::string skipReason;
            bool skipped = false;
            try {
                auto* idempotentRsm = dynamic_cast<IIdempotentRsm*>(Rsm.get());
                if (!idempotentRsm)
                    throw std::logic_error("Idempotency control record requires an idempotent RSM");
                auto decoded = DecodeIdempotencyControlLogEntry(entry);
                // An operation validated when proposed can be overtaken by an
                // earlier entry. Every replica sees that at the same index, so
                // all of them skip it.
                bool applies = true;
                try {
                    idempotentRsm->ValidateIdempotencyControl(decoded.Operation);
                } catch (const std::invalid_argument& error) {
                    applies = false;
                    skipReason = error.what();
                    std::cerr << "Skipping idempotency control at index " << i << ": "
                              << skipReason << '\n';
                }
                if (applies) {
                    idempotentRsm->ApplyIdempotencyControl(
                        decoded.Operation, std::move(decoded.ApplicationEntry), i);
                    if (Rsm->LastAppliedIndex != i)
                        throw std::logic_error("Idempotency control apply did not advance application progress");
                } else {
                    Rsm->LastAppliedIndex = i;
                    skipped = true;
                }
            } catch (...) { std::terminate(); }
            auto pending = PendingIdempotencyControls.find(i);
            if (pending != PendingIdempotencyControls.end()) {
                auto done = std::move(pending->second);
                PendingIdempotencyControls.erase(pending);
                // A different term here means the proposal was overwritten.
                try { done.OnDone(TIdempotencyControlResult{
                    .Index = i,
                    .Outcome = done.Term != entry->Term ? EIdempotencyControlOutcome::LeadershipLost
                        : skipped ? EIdempotencyControlOutcome::Skipped
                        : EIdempotencyControlOutcome::Applied,
                    .Reason = done.Term != entry->Term ? std::string{} : std::move(skipReason),
                }); } catch (...) { std::terminate(); }
            }
            continue;
        }
        if (entry->Flags & TLogEntry::EIdempotent) {
            TIdempotentWriteResult result;
            try {
                auto* idempotentRsm = dynamic_cast<IIdempotentRsm*>(Rsm.get());
                if (!idempotentRsm)
                    throw std::logic_error("Idempotent log record requires an idempotent RSM");
                result = idempotentRsm->ApplyIdempotentLogRecord(entry, i);
            } catch (...) { ReportApplicationWriteFailure(*Rsm, i); }
            auto pending = PendingIdempotentWrites.find(i);
            if (pending != PendingIdempotentWrites.end() && pending->second.Term == entry->Term) {
                if (pending->second.ReservedReplyBytes < sizeof(TIdempotentCommandResponse) ||
                    result.Data.size() > pending->second.ReservedReplyBytes - sizeof(TIdempotentCommandResponse))
                    std::terminate();
                TMessageHolder<TIdempotentCommandResponse> response;
                try {
                    response = MakeIdempotentResponse(pending->second.Identity,
                        pending->second.Cookie, result.Index, result.ErrorCode, result.Data);
                } catch (...) { std::terminate(); }
                auto replyTo = pending->second.ReplyTo;
                ReleaseIdempotentPending(i);
                if (replyTo) replyTo->Send(std::move(response));
            }
            continue;
        }
        TMessageHolder<TMessage> reply;
        try { reply = Rsm->Write(entry, i); }
        catch (...) { ReportApplicationWriteFailure(*Rsm, i); }
        Rsm->LastAppliedIndex = i;
        auto pending = PendingWriteTerms.find(i);
        if (pending != PendingWriteTerms.end() && pending->second == entry->Term) {
            auto heldReply = reply ? reply : NewHoldedMessage(TCommandResponse {.Index = i});
            const auto answerBytes = heldReply->Len;
            if (PendingReplyBytes <= AdmissionLimits.MaxPendingReplyBytes &&
                answerBytes <= AdmissionLimits.MaxPendingReplyBytes - PendingReplyBytes) {
                auto [answer, inserted] = WriteAnswers.emplace(i, TAnswer {
                    .Term = entry->Term, .Reply = std::move(heldReply)
                });
                if (inserted) PendingReplyBytes += answer->second.Reply->Len;
            }
            // If it does not fit, ProcessWaiting returns a small unknown-outcome
            // error for this already-applied write instead of caching the result.
        }
    }
    Rsm->LastAppliedIndex = commitIndex;
    NotifyLeadership();
}

void TRequestProcessor::ProcessWaiting() {
    PruneRequests();
    ProcessLeadershipTransfers();
    auto lastApplied = Rsm->LastAppliedIndex;
    while (!Waiting.empty()) {
        if (Waiting.front().Term != 0 && (Raft->CurrentStateName() != EState::LEADER ||
            Waiting.front().Term != Raft->GetState()->CurrentTerm)) {
            ForcePruneRequests();
            continue;
        }
        if (Waiting.front().Index > lastApplied) break;
        auto w = Waiting.front(); Waiting.pop();
        TMessageHolder<TCommandResponse> reply;
        auto cookie = w.Command->Cookie;
        if (w.Command->Flags & TCommandRequest::EMembership) {
            // Still the leader of the term that appended it, so the entry at
            // its index is that target, and it is committed.
            reply = NewHoldedMessage(TCommandResponse{.Index = w.Index});
        } else if (w.Command->Flags & TCommandRequest::EWrite) {
            auto answer = WriteAnswers.find(w.Index);
            if (answer != WriteAnswers.end() && answer->second.Term == w.Term) {
                reply = answer->second.Reply.Cast<TCommandResponse>();
            } else {
                reply = NewHoldedMessage(TCommandResponse{.ErrorCode = 1});
            }
            PendingWriteTerms.erase(w.Index);
            EraseWriteAnswer(w.Index);
        } else {
            try { reply = Rsm->Read(std::move(w.Command), w.Index).Cast<TCommandResponse>(); }
            catch (const std::exception& error) { reply = ReadFailedReply(w.Index, error); }
        }
        if (AdmissionExpired(w.AdmissionId, TimeSource->Now()))
            reply = NewHoldedMessage(TCommandResponse{.Index = w.Index, .ErrorCode = TCommandResponse::TimedOut});
        reply->Cookie = cookie;
        ReleaseAdmission(w.AdmissionId);
        w.ReplyTo->Send(SendableCommandReply(std::move(reply)));
    }

    while (!StrongWaiting.empty()) {
        if (Raft->CurrentStateName() != EState::LEADER ||
            StrongWaiting.front().Term != Raft->GetState()->CurrentTerm) {
            ForcePruneRequests();
            continue;
        }
        if (StrongWaiting.front().Index > lastApplied ||
            StrongWaiting.front().Seqno > Raft->CommitSeqno()) break;
        auto w = StrongWaiting.front(); StrongWaiting.pop();
        TMessageHolder<TCommandResponse> reply;
        assert (!(w.Command->Flags & TCommandRequest::EWrite));
        auto cookie = w.Command->Cookie;
        try { reply = Rsm->Read(std::move(w.Command), w.Index).Cast<TCommandResponse>(); }
        catch (const std::exception& error) { reply = ReadFailedReply(w.Index, error); }
        if (AdmissionExpired(w.AdmissionId, TimeSource->Now()))
            reply = NewHoldedMessage(TCommandResponse{.Index = w.Index, .ErrorCode = TCommandResponse::TimedOut});
        reply->Cookie = cookie;
        ReleaseAdmission(w.AdmissionId);
        w.ReplyTo->Send(SendableCommandReply(std::move(reply)));
    }
}

