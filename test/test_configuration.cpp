#include <miniraft/membership_reconciler.h>
#include <miniraft/membership_target.h>
#include <miniraft/configuration.h>
#include <miniraft/durable.h>
#include <miniraft/raft.h>
#include <miniraft/persist.h>
#include <miniraft/snapshot_codec.h>
#include <array>
#include <chrono>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <string>
#include <gtest/gtest.h>
#include "failure_format.h"
#include <algorithm>
namespace {
template<class F> void Reject(F f) {
    bool rejected = false;
    try { f(); } catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
TConfigurationRecord Joint() {
    return {EConfigurationPhase::Joint, 3, 2, 2, {1, 2, 3}, {3, 4, 5}};
}
TMessageHolder<TLogEntry> Copy(TMessageHolder<TLogEntry> entry) {
    auto copy = NewHoldedMessage<TLogEntry>(entry->Len);
    memcpy(copy.Mes, entry.Mes, entry->Len); return copy;
}
void FixChecksum(TMessageHolder<TLogEntry> entry) {
    const auto length = entry->Len - sizeof(TLogEntry);
    const auto crc = NSnapshotCodec::Checksum(std::string_view(entry->Data, length - 4));
    for (int i = 0; i < 4; ++i) entry->Data[length - 4 + i] = char(crc >> (8 * i));
}
struct TEndpoint : INode {
    unsigned Sent = 0;
    std::vector<TMessageHolder<TMessage>> Messages;
    std::function<void(TMessageHolder<TMessage>)> Route;
    void Send(TMessageHolder<TMessage> message) override {
        ++Sent;
        if (Route) Route(std::move(message));
        else Messages.push_back(std::move(message));
    }
    void Drain() override {}
};
struct TCountingRsm : TDummyRsm {
    unsigned Writes = 0;
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t index) override {
        ++Writes;
        return TDummyRsm::Write(std::move(entry), index);
    }
};
struct TSnapshotRsm : TCountingRsm {
    size_t SnapshotPaddingBytes = 0;
    std::string SaveSnapshot() const override {
        return std::to_string(LastAppliedIndex) + std::string(SnapshotPaddingBytes, 's');
    }
    void ValidateSnapshot(std::string_view data, uint64_t index) const override {
        const auto prefix = std::to_string(index);
        if (data.size() != prefix.size() + SnapshotPaddingBytes ||
            data.substr(0, prefix.size()) != prefix ||
            data.substr(prefix.size()) != std::string(SnapshotPaddingBytes, 's'))
            throw std::runtime_error("Snapshot index or payload mismatch");
    }
    void LoadSnapshot(std::string_view data, uint64_t index) override {
        ValidateSnapshot(data, index);
        LastAppliedIndex = index;
    }
    bool SupportsApplicationSnapshotInstall() const override { return true; }
};
TMessageHolder<TLogEntry> Ordinary(uint64_t term) {
    auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = term; return entry;
}
// These scenarios count log entries exactly; certificates a leader writes after
// compacting would add some. Certificates have their own tests.
TRaft::TLogLimits WithoutCompactionCertificates() {
    TRaft::TLogLimits limits;
    limits.CompactionCertificateMaxTermAge = 0;
    return limits;
}

// For fixtures that tick the leader every 10 s or more with replies only at
// those ticks, standing in for a stable leader: the default expiration (twice
// the election timeout) would end its leadership between ticks.
TRaft::TLogLimits CoarseClockLimits() {
    TRaft::TLogLimits limits;
    limits.LeadershipExpiration = 4 * TTimeout::Election;
    return limits;
}

TEST(Configuration, raft_accepts_full_width_voter_ids) {
    constexpr uint32_t highId = 0x80000001u;
    auto state = std::make_shared<TState>();
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}};
    TRaft raft(state, highId, peers);
    ASSERT_TRUE(raft.GetId() == highId);
    ASSERT_TRUE(raft.IsVoter(highId));
    ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{1, highId}));
    Reject([&] { TRaft invalid(std::make_shared<TState>(), -1, peers); });
}
TEST(Configuration, configuration_snapshot_projection_and_history_resume) {
    auto initial = TConfigurationHistory::Stable({1, 2, 3}, 0, 0, 0, 0);
    Reject([&] { initial.MakeSnapshot("empty boundary"); });
    auto prefix = initial.Observe(1, Ordinary(1));
    const auto bootstrap = prefix.MakeSnapshot("bootstrap");
    ASSERT_TRUE(EncodeSnapshot(bootstrap).substr(0, 8) == "MRFTS001");
    ASSERT_EQ(bootstrap.Index, 1); ASSERT_EQ(bootstrap.Term, 1);
    ASSERT_FALSE(bootstrap.HasConfigurationMetadata());
    auto joint = Joint(); joint.Term = 2; joint.PreviousIndex = joint.PreviousTerm = 0;
    auto pending = prefix.Advance(2, EncodeConfigurationEntry(joint)).Observe(3, Ordinary(2));
    const auto pendingSnapshot = pending.MakeSnapshot(std::string("j\0x", 3));
    const auto jointBytes = EncodeSnapshot(pendingSnapshot);
    ASSERT_TRUE(jointBytes.substr(0, 8) == "MRFTS007");
    ASSERT_TRUE(pendingSnapshot.HasConfigurationLineage());
    ASSERT_TRUE(pendingSnapshot.PreviousVoters == joint.OldVoters);
    ASSERT_EQ(pendingSnapshot.PreviousConfigurationIndex, 0);
    ASSERT_EQ(pendingSnapshot.PreviousConfigurationTerm, 0);
    ASSERT_EQ(pendingSnapshot.PreviousJointIndex, 2);
    ASSERT_EQ(pendingSnapshot.PreviousJointTerm, 2);
    auto restoredJoint = TConfigurationHistory::FromJointSnapshot(DecodeSnapshot(jointBytes));
    ASSERT_EQ(restoredJoint.ThroughIndex(), 3); ASSERT_EQ(restoredJoint.ConfigurationIndex(), 2);
    ASSERT_TRUE(restoredJoint.OldVoters() == joint.OldVoters); ASSERT_TRUE(restoredJoint.NewVoters() == joint.NewVoters);
    ASSERT_TRUE(restoredJoint.PreviousVoters() == joint.OldVoters);
    auto final = joint; final.Phase = EConfigurationPhase::Stable; final.Term = 3;
    final.PreviousIndex = 2; final.PreviousTerm = 2;
    auto stable = restoredJoint.Advance(4, EncodeConfigurationEntry(final));
    const auto stableSnapshot = stable.MakeSnapshot("stable");
    const auto stableBytes = EncodeSnapshot(stableSnapshot);
    ASSERT_TRUE(stableBytes.substr(0, 8) == "MRFTS006");
    ASSERT_TRUE(stableSnapshot.ConfigurationTransitions.size() == 1);
    ASSERT_TRUE(DecodeSnapshot(stableBytes) == stableSnapshot);
    auto truncatedHistory = stableSnapshot;
    truncatedHistory.ConfigurationTransitions.back().StableIndex = 0;
    truncatedHistory.ConfigurationTransitions.back().StableTerm = 0;
    Reject([&] { EncodeSnapshot(truncatedHistory); });
    ASSERT_TRUE(stableSnapshot.HasStablePredecessor());
    ASSERT_TRUE(stableSnapshot.PreviousVoters == joint.OldVoters);
    ASSERT_EQ(stableSnapshot.PreviousJointIndex, 2);
    ASSERT_EQ(stableSnapshot.PreviousJointTerm, joint.Term);
    auto restoredStable = TConfigurationHistory::FromStableSnapshot(DecodeSnapshot(stableBytes));
    ASSERT_EQ(restoredStable.ConfigurationIndex(), 4); ASSERT_EQ(restoredStable.ConfigurationTerm(), 3);
    ASSERT_TRUE(restoredStable.OldVoters() == joint.NewVoters); ASSERT_FALSE(restoredStable.IsJoint());
    TConfigurationRecord next{EConfigurationPhase::Joint, 3, 4, 3, joint.NewVoters, {3, 4, 6}};
    auto resumed = restoredStable.Advance(5, EncodeConfigurationEntry(next));
    ASSERT_TRUE(resumed.IsJoint()); ASSERT_TRUE(resumed.NewVoters() == next.NewVoters);
    const auto resumedJoint = resumed.MakeSnapshot("second transition");
    ASSERT_TRUE(EncodeSnapshot(resumedJoint).substr(0, 8) == "MRFTS007");
    ASSERT_TRUE(DecodeSnapshot(EncodeSnapshot(resumedJoint)) == resumedJoint);
    ASSERT_TRUE(pending.NewVoters() == joint.NewVoters); ASSERT_FALSE(stable.IsJoint());
    TState jointState; jointState.BindVoters(pendingSnapshot.Voters);
    jointState.CurrentTerm = pendingSnapshot.Term;
    jointState.InstallSnapshot(pendingSnapshot);
    ASSERT_TRUE(*jointState.GetSnapshot() == pendingSnapshot);
    TState stableState; stableState.BindVoters(stableSnapshot.Voters);
    stableState.CurrentTerm = stableSnapshot.Term;
    stableState.InstallSnapshot(stableSnapshot);
    ASSERT_TRUE(*stableState.GetSnapshot() == stableSnapshot);
    TState unbound; unbound.CurrentTerm = pendingSnapshot.Term;
    Reject([&] { unbound.InstallSnapshot(pendingSnapshot); });
    unbound.Snapshot = std::make_shared<TSnapshot>(pendingSnapshot);
    Reject([&] { unbound.BindVoters(pendingSnapshot.Voters); });
}
TEST(Configuration, generated_membership_sets_roundtrip_and_bootstrap_from_snapshots) {
    uint32_t random = UINT32_C(0x6d2b79f5);
    auto nextRandom = [&] {
        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        return random;
    };

    auto bootstrapFreshLearner = [](const TSnapshot& snapshot,
            std::vector<uint32_t> peerVoters, std::vector<uint32_t> configuredVoters,
            uint32_t leaderId, bool restartPartial) {
        constexpr uint32_t LearnerId = 1000;
        constexpr size_t ChunkBytes = 32;
        TNodeDict peers;
        std::shared_ptr<TEndpoint> leaderEndpoint;
        for (const auto voter : peerVoters) {
            auto endpoint = std::make_shared<TEndpoint>();
            if (voter == leaderId) leaderEndpoint = endpoint;
            peers.emplace(voter, std::move(endpoint));
        }
        ASSERT_TRUE(bool(leaderEndpoint));

        std::vector<uint32_t> learners{LearnerId};
        for (const auto peer : peerVoters)
            if (!std::binary_search(configuredVoters.begin(), configuredVoters.end(), peer))
                learners.push_back(peer);
        std::sort(learners.begin(), learners.end());

        auto state = std::make_shared<TState>();
        state->BindVoters(configuredVoters);
        state->CurrentTerm = snapshot.Term;
        auto raft = std::make_shared<TRaft>(state, LearnerId, peers, learners);
        auto application = std::make_shared<TSnapshotRsm>();
        auto processor = std::make_unique<TRequestProcessor>(raft, application, peers);
        const auto bytes = EncodeSnapshot(snapshot);
        const bool jointElectionFenceLeader = snapshot.IsJoint() || snapshot.HasConfigurationLineage() ||
            !snapshot.ConfigurationTransitions.empty();
        auto sendChunk = [&](uint64_t offset, uint32_t count, uint32_t seqno) {
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
            request->Src = leaderId; request->Dst = LearnerId;
            request->Term = std::max<uint64_t>(snapshot.Term, state->CurrentTerm);
            request->Seqno = seqno;
            request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
            request->Offset = offset; request->TotalBytes = bytes.size();
            request->Done = (offset + count == bytes.size() ? TInstallSnapshotRequest::DoneFlag : 0u) |
                (jointElectionFenceLeader ? TInstallSnapshotRequest::JointElectionFenceLeader : 0u);
            request->LeaderId = leaderId;
            memcpy(request->Data, bytes.data() + offset, count);
            raft->Process(ITimeSource::Time{}, request);
            EXPECT_FALSE(leaderEndpoint->Messages.empty());
            return leaderEndpoint->Messages.back().Cast<TInstallSnapshotResponse>();
        };

        const auto firstCount = uint32_t(std::min<size_t>(ChunkBytes, bytes.size()));
        if (bytes.size() > firstCount) {
            const auto gap = sendChunk(firstCount, 1, 1);
            ASSERT_FALSE(gap->Success);
            ASSERT_EQ(gap->NextOffset, 0);
            leaderEndpoint->Messages.clear();
        }
        const auto accepted = sendChunk(0, firstCount, 2);
        ASSERT_TRUE(accepted->Success);
        ASSERT_FALSE(accepted->Installed);
        ASSERT_EQ(accepted->NextOffset, firstCount);
        const auto duplicate = sendChunk(0, firstCount, 2);
        ASSERT_TRUE(duplicate->Success);
        ASSERT_FALSE(duplicate->Installed);
        ASSERT_EQ(duplicate->NextOffset, firstCount);

        uint64_t offset = firstCount;
        uint32_t seqno = 3;
        if (restartPartial) {
            // Only the durable Raft/application state survives; an incomplete
            // receive must restart from byte zero after volatile state is lost.
            processor.reset();
            raft.reset();
            application.reset();
            raft = std::make_shared<TRaft>(state, LearnerId, peers, learners);
            application = std::make_shared<TSnapshotRsm>();
            processor = std::make_unique<TRequestProcessor>(raft, application, peers);
            ASSERT_EQ(application->LastAppliedIndex, 0);
            leaderEndpoint->Messages.clear();
            offset = 0;
            seqno = 1;
        }

        while (offset < bytes.size()) {
            const auto count = uint32_t(std::min<uint64_t>(ChunkBytes, bytes.size() - offset));
            const auto response = sendChunk(offset, count, seqno++);
            ASSERT_TRUE(response->Success);
            ASSERT_EQ(response->NextOffset, offset + count);
            ASSERT_EQ(response->Installed, offset + count == bytes.size());
            offset += count;
        }
        ASSERT_EQ(state->SnapshotIndex, snapshot.Index);
        ASSERT_EQ(state->CommitIndex, snapshot.Index);
        ASSERT_EQ(application->LastAppliedIndex, snapshot.Index);
        ASSERT_TRUE(state->GetSnapshot() && *state->GetSnapshot() == snapshot);
        ASSERT_FALSE(raft->IsVoter(LearnerId));

        processor.reset();
        raft.reset();
        application.reset();
        raft = std::make_shared<TRaft>(state, LearnerId, peers, learners);
        application = std::make_shared<TSnapshotRsm>();
        processor = std::make_unique<TRequestProcessor>(raft, application, peers);
        processor->ProcessCommitted();
        auto expectedActiveVoters = snapshot.Voters;
        if (snapshot.IsJoint()) {
            expectedActiveVoters.insert(expectedActiveVoters.end(), snapshot.JointVoters.begin(),
                snapshot.JointVoters.end());
            std::sort(expectedActiveVoters.begin(), expectedActiveVoters.end());
            expectedActiveVoters.erase(std::unique(expectedActiveVoters.begin(), expectedActiveVoters.end()),
                expectedActiveVoters.end());
        }
        ASSERT_TRUE(raft->GetVoterIds() == expectedActiveVoters);
        ASSERT_FALSE(raft->IsVoter(LearnerId));
        ASSERT_EQ(application->LastAppliedIndex, snapshot.Index);
    };

    auto history = TConfigurationHistory::Stable({1, 2, 3}, 0, 0, 0, 0)
        .Observe(1, Ordinary(1));
    for (uint64_t transition = 0; transition < 96; ++transition) {
        // Alternate disjoint ID ranges with overlapping ranges so the generated
        // chain exercises both kinds of membership transition.
        const uint32_t firstId = transition % 4 == 0 ? 13 : 1;
        const uint32_t lastId = firstId + 11;
        std::vector<uint32_t> nextVoters;
        for (uint32_t id = firstId; id <= lastId; ++id)
            if (nextRandom() & 1) nextVoters.push_back(id);
        if (nextVoters.empty()) nextVoters.push_back(firstId + nextRandom() % 12);
        if (nextVoters == history.OldVoters()) {
            if (nextVoters.size() > 1) {
                nextVoters.pop_back();
            } else {
                const auto additional = nextVoters.front() == lastId
                    ? firstId : nextVoters.front() + 1;
                nextVoters.push_back(additional);
                std::sort(nextVoters.begin(), nextVoters.end());
            }
        }

        const auto jointIndex = history.ThroughIndex() + 1;
        TConfigurationRecord joint{EConfigurationPhase::Joint, jointIndex,
            history.ConfigurationIndex(), history.ConfigurationTerm(),
            history.OldVoters(), nextVoters};
        history = history.Advance(jointIndex, EncodeConfigurationEntry(joint));
        const auto jointImage = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
        const auto decodedJoint = DecodeSnapshot(EncodeSnapshot(jointImage));
        ASSERT_TRUE(decodedJoint == jointImage);
        history = TConfigurationHistory::FromJointSnapshot(decodedJoint);
        ASSERT_TRUE(history.IsJoint());
        ASSERT_TRUE(history.NewVoters() == nextVoters);
        if (transition < 12) {
            auto peerVoters = decodedJoint.Voters;
            peerVoters.insert(peerVoters.end(), decodedJoint.JointVoters.begin(),
                decodedJoint.JointVoters.end());
            std::sort(peerVoters.begin(), peerVoters.end());
            peerVoters.erase(std::unique(peerVoters.begin(), peerVoters.end()), peerVoters.end());
            bootstrapFreshLearner(decodedJoint, peerVoters, peerVoters,
                decodedJoint.Voters.front(),
                transition % 2 == 0);
        }

        const auto stableIndex = history.ThroughIndex() + 1;
        TConfigurationRecord stable{EConfigurationPhase::Stable, stableIndex,
            history.ConfigurationIndex(), history.ConfigurationTerm(),
            history.OldVoters(), history.NewVoters()};
        history = history.Advance(stableIndex, EncodeConfigurationEntry(stable));
        const auto stableImage = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
        const auto decodedStable = DecodeSnapshot(EncodeSnapshot(stableImage));
        ASSERT_TRUE(decodedStable == stableImage);
        history = TConfigurationHistory::FromStableSnapshot(decodedStable);
        ASSERT_FALSE(history.IsJoint());
        ASSERT_TRUE(history.OldVoters() == nextVoters);
        ASSERT_EQ(history.ConfigurationIndex(), stableIndex);
        ASSERT_EQ(history.ConfigurationTransitions().size(), transition + 1);
        if (transition < 12)
            bootstrapFreshLearner(decodedStable, decodedStable.Voters, decodedStable.Voters,
                decodedStable.Voters.front(),
                transition % 2 != 0);
    }
}
TEST(Configuration, configuration_history_rolls_bounded_transition_suffix_and_resumes) {
    const std::vector<uint32_t> firstSet{1, 2, 3};
    const std::vector<uint32_t> secondSet{2, 3, 4};
    auto history = TConfigurationHistory::Stable(firstSet, 0, 0, 0, 0)
        .Observe(1, Ordinary(1));
    TSnapshot oldestRetainedAnchor;
    std::optional<TSnapshot> stableAt255, stableAt256, stableAt257;

    for (uint64_t transition = 1; transition <= TSnapshot::MaxConfigurationTransitions + 1; ++transition) {
        const auto jointIndex = history.ThroughIndex() + 1;
        const auto stableIndex = jointIndex + 1;
        const auto nextVoters = transition % 2 ? secondSet : firstSet;
        TConfigurationRecord joint{EConfigurationPhase::Joint, jointIndex,
            history.ConfigurationIndex(), history.ConfigurationTerm(), history.OldVoters(), nextVoters};
        history = history.Advance(jointIndex, EncodeConfigurationEntry(joint));
        joint.Phase = EConfigurationPhase::Stable;
        joint.Term = stableIndex;
        joint.PreviousIndex = jointIndex;
        joint.PreviousTerm = jointIndex;
        history = history.Advance(stableIndex, EncodeConfigurationEntry(joint));
        if (transition == 1)
            oldestRetainedAnchor = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
        ASSERT_TRUE(history.ConfigurationTransitions().size() ==
            std::min<size_t>(transition, TSnapshot::MaxConfigurationTransitions));
        if (transition == 255) stableAt255 = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
        if (transition == 256) stableAt256 = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
        if (transition == 257) stableAt257 = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
    }

    const auto& retained = history.ConfigurationTransitions();
    ASSERT_EQ(retained.size(), TSnapshot::MaxConfigurationTransitions);
    // The oldest retained edge is a valid suffix anchor at the stable boundary
    // immediately after the evicted transition.
    ASSERT_TRUE(retained.front().PreviousConfigurationIndex == 3);
    ASSERT_TRUE(retained.front().PreviousConfigurationTerm == 3);
    ASSERT_TRUE(retained.back().StableIndex == history.ConfigurationIndex());
    ASSERT_TRUE(retained.back().StableTerm == history.ConfigurationTerm());
    const auto encodedAt256 = EncodeSnapshot(*stableAt256);
    ASSERT_TRUE(encodedAt256.substr(0, 8) == "MRFTS008");
    ASSERT_TRUE(DecodeSnapshot(encodedAt256) == *stableAt256);
    const auto encodedAt257 = EncodeSnapshot(*stableAt257);
    ASSERT_TRUE(encodedAt257.substr(0, 8) == "MRFTS010");
    ASSERT_TRUE(DecodeSnapshot(encodedAt257) == *stableAt257);

    auto boundaryJointHistory = TConfigurationHistory::FromStableSnapshot(*stableAt255);
    const auto boundaryJointIndex = boundaryJointHistory.ThroughIndex() + 1;
    const auto boundaryNewVoters = boundaryJointHistory.OldVoters() == firstSet ? secondSet : firstSet;
    TConfigurationRecord boundaryJoint{EConfigurationPhase::Joint, boundaryJointIndex,
        boundaryJointHistory.ConfigurationIndex(), boundaryJointHistory.ConfigurationTerm(),
        boundaryJointHistory.OldVoters(), boundaryNewVoters};
    boundaryJointHistory = boundaryJointHistory.Advance(boundaryJointIndex,
        EncodeConfigurationEntry(boundaryJoint));
    const auto jointAt256 = boundaryJointHistory.MakeSnapshot("joint boundary");
    const auto encodedJointAt256 = EncodeSnapshot(jointAt256);
    ASSERT_TRUE(encodedJointAt256.substr(0, 8) == "MRFTS009");
    ASSERT_TRUE(DecodeSnapshot(encodedJointAt256) == jointAt256);
    auto extendedJointHistory = TConfigurationHistory::FromStableSnapshot(*stableAt256);
    const auto extendedJointIndex = extendedJointHistory.ThroughIndex() + 1;
    const auto extendedJointVoters = extendedJointHistory.OldVoters() == firstSet ? secondSet : firstSet;
    TConfigurationRecord extendedJoint{EConfigurationPhase::Joint, extendedJointIndex,
        extendedJointHistory.ConfigurationIndex(), extendedJointHistory.ConfigurationTerm(),
        extendedJointHistory.OldVoters(), extendedJointVoters};
    extendedJointHistory = extendedJointHistory.Advance(extendedJointIndex,
        EncodeConfigurationEntry(extendedJoint));
    const auto jointAt257 = extendedJointHistory.MakeSnapshot("joint extended boundary");
    const auto encodedJointAt257 = EncodeSnapshot(jointAt257);
    ASSERT_TRUE(encodedJointAt257.substr(0, 8) == "MRFTS011");
    ASSERT_TRUE(DecodeSnapshot(encodedJointAt257) == jointAt257);

    const auto stableImage = history.MakeSnapshot(std::to_string(history.ThroughIndex()));
    const auto encodedStableImage = EncodeSnapshot(stableImage);
    ASSERT_TRUE(encodedStableImage.substr(0, 8) == "MRFTS010");
    ASSERT_TRUE(DecodeSnapshot(encodedStableImage) == stableImage);
    const auto legacyPeerStableEncoding = PrepareSnapshotEncoding(
        stableImage, TSnapshot::MaxExtendedConfigurationTransitions);
    std::string legacyPeerStableImage(SnapshotEncodingSize(*legacyPeerStableEncoding), '\0');
    CopySnapshotEncodingRange(stableImage, *legacyPeerStableEncoding, 0,
        legacyPeerStableImage.data(), legacyPeerStableImage.size());
    ASSERT_TRUE(legacyPeerStableImage.substr(0, 8) == "MRFTS008");
    ASSERT_EQ(DecodeSnapshot(legacyPeerStableImage).ConfigurationTransitions.size(), 256);
    const auto olderPeerStableEncoding = PrepareSnapshotEncoding(
        stableImage, TSnapshot::MaxLegacyConfigurationTransitions);
    std::string olderPeerStableImage(SnapshotEncodingSize(*olderPeerStableEncoding), '\0');
    CopySnapshotEncodingRange(stableImage, *olderPeerStableEncoding, 0,
        olderPeerStableImage.data(), olderPeerStableImage.size());
    const auto decodedOlderStable = DecodeSnapshot(olderPeerStableImage);
    ASSERT_TRUE(olderPeerStableImage.substr(0, 8) == "MRFTS006");
    ASSERT_EQ(decodedOlderStable.ConfigurationTransitions.size(), 32);
    ASSERT_TRUE(std::equal(decodedOlderStable.ConfigurationTransitions.begin(),
        decodedOlderStable.ConfigurationTransitions.end(), stableImage.ConfigurationTransitions.end() - 32));
    const auto lineageOnlyStableEncoding = PrepareSnapshotEncoding(stableImage, 0);
    std::string lineageOnlyStableImage(SnapshotEncodingSize(*lineageOnlyStableEncoding), '\0');
    CopySnapshotEncodingRange(stableImage, *lineageOnlyStableEncoding, 0,
        lineageOnlyStableImage.data(), lineageOnlyStableImage.size());
    const auto decodedLineageOnlyStable = DecodeSnapshot(lineageOnlyStableImage);
    ASSERT_TRUE(lineageOnlyStableImage.substr(0, 8) == "MRFTS004");
    ASSERT_TRUE(decodedLineageOnlyStable.ConfigurationTransitions.empty());
    ASSERT_TRUE(decodedLineageOnlyStable.HasStablePredecessor());
    ASSERT_TRUE(decodedLineageOnlyStable.PreviousVoters == stableImage.PreviousVoters);
    const auto baseStableEncoding = PrepareSnapshotEncoding(stableImage, 0, false);
    std::string baseStableImage(SnapshotEncodingSize(*baseStableEncoding), '\0');
    CopySnapshotEncodingRange(stableImage, *baseStableEncoding, 0,
        baseStableImage.data(), baseStableImage.size());
    const auto decodedBaseStable = DecodeSnapshot(baseStableImage);
    ASSERT_TRUE(baseStableImage.substr(0, 8) == "MRFTS003");
    ASSERT_TRUE(decodedBaseStable.StableConfiguration);
    ASSERT_TRUE(decodedBaseStable.ConfigurationTransitions.empty());
    ASSERT_TRUE(!decodedBaseStable.HasConfigurationLineage());
    ASSERT_EQ(decodedBaseStable.ConfigurationIndex, stableImage.ConfigurationIndex);
    ASSERT_EQ(decodedBaseStable.ConfigurationTerm, stableImage.ConfigurationTerm);
    auto legacyHistoryImage = encodedStableImage;
    memcpy(legacyHistoryImage.data(), "MRFTS006", 8);
    const auto legacyChecksum = NSnapshotCodec::Checksum(
        std::string_view(legacyHistoryImage.data(), legacyHistoryImage.size() - 4));
    for (size_t i = 0; i < 4; ++i)
        legacyHistoryImage[legacyHistoryImage.size() - 4 + i] = char(legacyChecksum >> (8 * i));
    Reject([&] { DecodeSnapshot(legacyHistoryImage); });
    auto priorExtendedImage = encodedStableImage;
    memcpy(priorExtendedImage.data(), "MRFTS008", 8);
    const auto priorExtendedChecksum = NSnapshotCodec::Checksum(
        std::string_view(priorExtendedImage.data(), priorExtendedImage.size() - 4));
    for (size_t i = 0; i < 4; ++i)
        priorExtendedImage[priorExtendedImage.size() - 4 + i] = char(priorExtendedChecksum >> (8 * i));
    Reject([&] { DecodeSnapshot(priorExtendedImage); });

#ifdef __linux__
    // Once the trusted baseline falls outside the retained suffix, a current
    // voter cannot use the snapshot to move this stale store to an unknown
    // configuration or raise its term.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-window-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto staleState = std::make_shared<TDurableState>((dir / "stale").string(), 1);
    staleState->BindVoters(firstSet);
    staleState->CurrentTerm = 2;
    staleState->Append(Ordinary(1));
    staleState->CommitIndex = 1;
    staleState->Commit();
    TNodeDict peers;
    std::array<std::shared_ptr<TEndpoint>, 5> endpoints{};
    for (auto peer : {2u, 3u, 4u}) {
        endpoints[peer] = std::make_shared<TEndpoint>();
        peers.emplace(peer, endpoints[peer]);
    }
    auto stale = std::make_shared<TRaft>(staleState, 1, peers, std::vector<uint32_t>{4});
    auto application = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(stale, application, peers);
    const auto bytes = EncodeSnapshot(stableImage);
    auto sendToStale = [&](std::string_view image) {
        for (size_t offset = 0; offset < image.size();) {
            const auto count = std::min<size_t>(TInstallSnapshotRequest::MaxChunkBytes, image.size() - offset);
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
            request->Seqno = offset + 1;
            request->Src = 4; request->Dst = 1; request->Term = stableImage.Term + 1;
            request->SnapshotIndex = stableImage.Index; request->SnapshotTerm = stableImage.Term;
            request->Offset = offset; request->TotalBytes = image.size();
            request->Done = uint32_t(offset + count == image.size()) |
                TInstallSnapshotRequest::JointElectionFenceLeader;
            request->LeaderId = 4;
            memcpy(request->Data, image.data() + offset, count);
            stale->Process({}, request);
            offset += count;
        }
    };

    // The stable identity at the oldest retained suffix boundary still
    // authorizes recovery through the full 1024-transition window.
    auto retainedState = std::make_shared<TDurableState>((dir / "retained-stale").string(), 4);
    retainedState->BindVoters(firstSet);
    retainedState->CurrentTerm = oldestRetainedAnchor.Term;
    retainedState->Commit();
    retainedState->InstallSnapshot(oldestRetainedAnchor);
    TNodeDict retainedPeers{{2, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()}};
    auto retainedRaft = std::make_shared<TRaft>(retainedState, 4, retainedPeers);
    auto retainedApplication = std::make_shared<TSnapshotRsm>();
    retainedApplication->LastAppliedIndex = oldestRetainedAnchor.Index;
    TRequestProcessor retainedProcessor(retainedRaft, retainedApplication, retainedPeers);
    for (size_t offset = 0; offset < bytes.size();) {
        const auto count = std::min<size_t>(TInstallSnapshotRequest::MaxChunkBytes, bytes.size() - offset);
        auto retainedRequest = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
        retainedRequest->Seqno = offset + 1;
        retainedRequest->Src = 2; retainedRequest->Dst = 4; retainedRequest->Term = stableImage.Term + 1;
        retainedRequest->SnapshotIndex = stableImage.Index; retainedRequest->SnapshotTerm = stableImage.Term;
        retainedRequest->Offset = offset; retainedRequest->TotalBytes = bytes.size();
        retainedRequest->Done = uint32_t(offset + count == bytes.size()) |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        retainedRequest->LeaderId = 2;
        memcpy(retainedRequest->Data, bytes.data() + offset, count);
        retainedRaft->Process({}, retainedRequest);
        offset += count;
    }
    ASSERT_EQ(retainedState->CurrentTerm, stableImage.Term + 1);
    ASSERT_TRUE(*retainedState->GetSnapshot() == stableImage);
    ASSERT_TRUE(retainedState->GetBoundVoters() == firstSet);
    ASSERT_TRUE(retainedRaft->GetVoterIds() == secondSet);
    ASSERT_EQ(retainedApplication->LastAppliedIndex, stableImage.Index);

    sendToStale(bytes);
    ASSERT_EQ(staleState->CurrentTerm, 2);
    ASSERT_TRUE(!staleState->GetSnapshot());
    ASSERT_EQ(application->LastAppliedIndex, 0);
    ASSERT_TRUE(endpoints[4]->Messages.empty());

    // A base-format image without lineage must not bypass the same proof
    // requirement when it omits the transition history entirely.
    sendToStale(baseStableImage);
    ASSERT_EQ(staleState->CurrentTerm, 2);
    ASSERT_TRUE(!staleState->GetSnapshot());
    ASSERT_EQ(application->LastAppliedIndex, 0);
    ASSERT_TRUE(endpoints[4]->Messages.empty());
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif

    auto resumed = TConfigurationHistory::FromStableSnapshot(DecodeSnapshot(EncodeSnapshot(stableImage)));
    const auto nextJointIndex = resumed.ThroughIndex() + 1;
    TConfigurationRecord nextJoint{EConfigurationPhase::Joint, nextJointIndex,
        resumed.ConfigurationIndex(), resumed.ConfigurationTerm(), resumed.OldVoters(),
        resumed.OldVoters() == firstSet ? secondSet : firstSet};
    resumed = resumed.Advance(nextJointIndex, EncodeConfigurationEntry(nextJoint));
    const auto jointImage = resumed.MakeSnapshot(std::to_string(resumed.ThroughIndex()));
    const auto encodedJointImage = EncodeSnapshot(jointImage);
    ASSERT_TRUE(encodedJointImage.substr(0, 8) == "MRFTS011");
    ASSERT_EQ(jointImage.ConfigurationTransitions.size(), TSnapshot::MaxConfigurationTransitions);
    ASSERT_TRUE(DecodeSnapshot(encodedJointImage) == jointImage);
    const auto legacyPeerJointEncoding = PrepareSnapshotEncoding(
        jointImage, TSnapshot::MaxExtendedConfigurationTransitions);
    std::string legacyPeerJointImage(SnapshotEncodingSize(*legacyPeerJointEncoding), '\0');
    CopySnapshotEncodingRange(jointImage, *legacyPeerJointEncoding, 0,
        legacyPeerJointImage.data(), legacyPeerJointImage.size());
    ASSERT_TRUE(legacyPeerJointImage.substr(0, 8) == "MRFTS009");
    ASSERT_EQ(DecodeSnapshot(legacyPeerJointImage).ConfigurationTransitions.size(), 256);
    const auto olderPeerJointEncoding = PrepareSnapshotEncoding(
        jointImage, TSnapshot::MaxLegacyConfigurationTransitions);
    std::string olderPeerJointImage(SnapshotEncodingSize(*olderPeerJointEncoding), '\0');
    CopySnapshotEncodingRange(jointImage, *olderPeerJointEncoding, 0,
        olderPeerJointImage.data(), olderPeerJointImage.size());
    const auto decodedOlderJoint = DecodeSnapshot(olderPeerJointImage);
    ASSERT_TRUE(olderPeerJointImage.substr(0, 8) == "MRFTS007");
    ASSERT_EQ(decodedOlderJoint.ConfigurationTransitions.size(), 32);
    ASSERT_TRUE(std::equal(decodedOlderJoint.ConfigurationTransitions.begin(),
        decodedOlderJoint.ConfigurationTransitions.end(), jointImage.ConfigurationTransitions.end() - 32));
    const auto lineageOnlyJointEncoding = PrepareSnapshotEncoding(jointImage, 0);
    std::string lineageOnlyJointImage(SnapshotEncodingSize(*lineageOnlyJointEncoding), '\0');
    CopySnapshotEncodingRange(jointImage, *lineageOnlyJointEncoding, 0,
        lineageOnlyJointImage.data(), lineageOnlyJointImage.size());
    const auto decodedLineageOnlyJoint = DecodeSnapshot(lineageOnlyJointImage);
    ASSERT_TRUE(lineageOnlyJointImage.substr(0, 8) == "MRFTS005");
    ASSERT_TRUE(decodedLineageOnlyJoint.ConfigurationTransitions.empty());
    ASSERT_TRUE(decodedLineageOnlyJoint.HasConfigurationLineage());
    ASSERT_TRUE(decodedLineageOnlyJoint.PreviousVoters == jointImage.PreviousVoters);
    const auto baseJointEncoding = PrepareSnapshotEncoding(jointImage, 0, false);
    std::string baseJointImage(SnapshotEncodingSize(*baseJointEncoding), '\0');
    CopySnapshotEncodingRange(jointImage, *baseJointEncoding, 0,
        baseJointImage.data(), baseJointImage.size());
    const auto decodedBaseJoint = DecodeSnapshot(baseJointImage);
    ASSERT_TRUE(baseJointImage.substr(0, 8) == "MRFTS002");
    ASSERT_TRUE(decodedBaseJoint.IsJoint());
    ASSERT_TRUE(decodedBaseJoint.ConfigurationTransitions.empty());
    ASSERT_TRUE(!decodedBaseJoint.HasConfigurationLineage());
    ASSERT_EQ(decodedBaseJoint.ConfigurationIndex, jointImage.ConfigurationIndex);
    ASSERT_EQ(decodedBaseJoint.ConfigurationTerm, jointImage.ConfigurationTerm);

    // Exercise MRFTS011 through the runtime metadata probe and fresh-learner
    // install path, not only through the standalone codec.
    auto bootstrapVoters = jointImage.Voters;
    bootstrapVoters.insert(bootstrapVoters.end(), jointImage.JointVoters.begin(), jointImage.JointVoters.end());
    std::sort(bootstrapVoters.begin(), bootstrapVoters.end());
    bootstrapVoters.erase(std::unique(bootstrapVoters.begin(), bootstrapVoters.end()), bootstrapVoters.end());
    constexpr uint32_t learnerId = 5;
    const auto leaderId = jointImage.Voters.front();
    std::vector<TMessageHolder<TMessage>> bootstrapResponses;
    TNodeDict bootstrapPeers;
    for (auto voter : bootstrapVoters) {
        auto peer = std::make_shared<TEndpoint>();
        peer->Route = [&](auto message) { bootstrapResponses.push_back(std::move(message)); };
        bootstrapPeers.emplace(voter, std::move(peer));
    }
    auto learnerState = std::make_shared<TState>();
    auto learnerRaft = std::make_shared<TRaft>(learnerState, learnerId, bootstrapPeers,
        std::vector<uint32_t>{learnerId});
    auto learnerApplication = std::make_shared<TSnapshotRsm>();
    TRequestProcessor learnerProcessor(learnerRaft, learnerApplication, bootstrapPeers);
    for (size_t offset = 0; offset < encodedJointImage.size();) {
        const auto count = std::min<size_t>(TInstallSnapshotRequest::MaxChunkBytes,
            encodedJointImage.size() - offset);
        auto install = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
        install->Seqno = offset + 1;
        install->Src = leaderId; install->Dst = learnerId; install->Term = jointImage.Term + 1;
        install->SnapshotIndex = jointImage.Index; install->SnapshotTerm = jointImage.Term;
        install->Offset = offset; install->TotalBytes = encodedJointImage.size();
        install->Done = uint32_t(offset + count == encodedJointImage.size()) |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        install->LeaderId = leaderId;
        memcpy(install->Data, encodedJointImage.data() + offset, count);
        learnerRaft->Process({}, install);
        offset += count;
    }
    ASSERT_TRUE(!bootstrapResponses.empty());
    auto response = bootstrapResponses.back().Cast<TInstallSnapshotResponse>();
    ASSERT_TRUE(response->Success); ASSERT_TRUE(response->Installed);
    ASSERT_TRUE(*learnerState->GetSnapshot() == jointImage);
    ASSERT_EQ(learnerState->CurrentTerm, jointImage.Term + 1);
    ASSERT_TRUE(learnerRaft->GetVoterIds() == bootstrapVoters);
    ASSERT_TRUE(learnerRaft->GetLearnerIds() == (std::vector<uint32_t>{learnerId}));
    ASSERT_TRUE(learnerState->GetBoundVoters() == bootstrapVoters);
    ASSERT_EQ(learnerApplication->LastAppliedIndex, jointImage.Index);
}
TEST(Configuration, history_validates_joint_stable_chain_and_independent_rollback) {
    auto initial = TConfigurationHistory::Stable({1, 2, 3}, 0, 0, 0, 0);
    auto prefix = initial.Observe(1, Ordinary(1));
    auto joint = Joint(); joint.Term = 2; joint.PreviousIndex = joint.PreviousTerm = 0;
    auto pending = prefix.Advance(2, EncodeConfigurationEntry(joint));
    ASSERT_TRUE(pending.IsJoint());
    ASSERT_TRUE(pending.OldVoters() == joint.OldVoters); ASSERT_TRUE(pending.NewVoters() == joint.NewVoters);
    ASSERT_EQ(pending.ConfigurationIndex(), 2); ASSERT_EQ(pending.ConfigurationTerm(), 2);
    auto scanned = pending.Observe(3, Ordinary(2));
    auto final = joint; final.Phase = EConfigurationPhase::Stable; final.Term = 3;
    final.PreviousIndex = 2; final.PreviousTerm = 2;
    auto stable = scanned.Advance(4, EncodeConfigurationEntry(final));
    ASSERT_FALSE(stable.IsJoint()); ASSERT_TRUE(stable.OldVoters() == joint.NewVoters);
    ASSERT_EQ(stable.ConfigurationIndex(), 4); ASSERT_EQ(stable.ThroughTerm(), 3);
    // A replacement branch starts from the unchanged prior prefix.
    auto replacement = joint; replacement.Term = 3; replacement.NewVoters = {3, 5, 6};
    auto alternate = prefix.Advance(2, EncodeConfigurationEntry(replacement));
    ASSERT_TRUE(alternate.NewVoters() == replacement.NewVoters);
    ASSERT_TRUE(pending.NewVoters() == joint.NewVoters);
    ASSERT_FALSE(prefix.IsJoint()); ASSERT_EQ(prefix.ThroughIndex(), 1);
}
TEST(Configuration, configuration_scan_compares_full_configuration_state) {
    auto committed = TConfigurationHistory::Stable({1, 2, 3}, 7, 3, 9, 4);
    auto differentVoters = TConfigurationHistory::Stable({1, 2, 4}, 7, 3, 9, 4);
    TConfigurationScan voterMismatch{committed, differentVoters};
    ASSERT_TRUE(voterMismatch.HasUncommittedConfiguration());

    TSnapshot jointSnapshot{9, 4, {1, 2, 3}, "opaque"};
    jointSnapshot.JointVoters = {3, 4, 5};
    jointSnapshot.ConfigurationIndex = 7; jointSnapshot.ConfigurationTerm = 3;
    auto joint = TConfigurationHistory::FromJointSnapshot(jointSnapshot);
    TConfigurationScan phaseMismatch{committed, joint};
    ASSERT_TRUE(phaseMismatch.HasUncommittedConfiguration());

    TConfigurationScan unchanged{committed, committed};
    ASSERT_FALSE(unchanged.HasUncommittedConfiguration());
}
TEST(Configuration, history_from_joint_snapshot_requires_a_consistent_identity) {
    TSnapshot snapshot{8, 4, {1, 2, 3}, "opaque"};
    snapshot.JointVoters = {3, 4, 5}; snapshot.ConfigurationIndex = 5; snapshot.ConfigurationTerm = 3;
    auto history = TConfigurationHistory::FromJointSnapshot(snapshot);
    ASSERT_TRUE(history.IsJoint()); ASSERT_EQ(history.ConfigurationIndex(), 5);
    ASSERT_EQ(history.ConfigurationTerm(), 3); ASSERT_EQ(history.ThroughIndex(), 8);
    ASSERT_EQ(history.ThroughTerm(), 4);
    auto final = Joint(); final.Phase = EConfigurationPhase::Stable; final.Term = 4;
    final.PreviousIndex = 5; final.PreviousTerm = 3;
    auto stable = history.Advance(9, EncodeConfigurationEntry(final));
    ASSERT_FALSE(stable.IsJoint()); ASSERT_TRUE(stable.OldVoters() == final.NewVoters);
    auto fixed = snapshot; fixed.JointVoters.clear(); fixed.ConfigurationIndex = fixed.ConfigurationTerm = 0;
    Reject([&] { TConfigurationHistory::FromJointSnapshot(fixed); });
    auto inconsistent = snapshot; inconsistent.ConfigurationIndex = inconsistent.Index;
    Reject([&] { TConfigurationHistory::FromJointSnapshot(inconsistent); });
    Reject([&] { TConfigurationHistory::Stable({1}, 4, 2, 4, 3); });
    Reject([&] { TConfigurationHistory::Stable({1}, 5, 1, 4, 3); });
    Reject([&] { TConfigurationHistory::Stable({1}, 0, 0, 1, 0); });
}
TEST(Configuration, history_rejects_skips_wrong_predecessors_and_term_regression) {
    auto base = TConfigurationHistory::Stable({1, 2, 3}, 0, 0, 0, 0);
    auto joint = Joint(); joint.Term = 2; joint.PreviousIndex = joint.PreviousTerm = 0;
    auto entry = EncodeConfigurationEntry(joint);
    Reject([&] { base.Advance(2, entry); });
    Reject([&] { base.Observe(2, Ordinary(1)); });
    Reject([&] { base.Observe(1, entry); });
    Reject([&] { base.Advance(1, Ordinary(1)); });
    auto wrong = joint; wrong.OldVoters = {1, 2, 4};
    Reject([&] { base.Advance(1, EncodeConfigurationEntry(wrong)); });
    auto noOp = joint; noOp.NewVoters = noOp.OldVoters;
    Reject([&] { base.Advance(1, EncodeConfigurationEntry(noOp)); });
    auto prefix = base.Observe(1, Ordinary(3));
    Reject([&] { prefix.Advance(2, entry); });
    Reject([&] { prefix.Observe(2, Ordinary(2)); });
    auto valid = joint; valid.Term = 3;
    auto pending = prefix.Advance(2, EncodeConfigurationEntry(valid));
    wrong = valid; wrong.Phase = EConfigurationPhase::Stable; wrong.PreviousIndex = 2; wrong.PreviousTerm = 3;
    wrong.NewVoters = {3, 4, 6};
    Reject([&] { pending.Advance(3, EncodeConfigurationEntry(wrong)); });
    wrong = valid; wrong.PreviousIndex = 2; wrong.PreviousTerm = 3;
    Reject([&] { pending.Advance(3, EncodeConfigurationEntry(wrong)); });
    auto corrupt = EncodeConfigurationEntry(valid); corrupt->Data[0] ^= 1;
    Reject([&] { prefix.Advance(2, corrupt); });
    auto exhausted = TConfigurationHistory::Stable({1}, 0, 0, uint64_t(INT64_MAX), 1);
    Reject([&] { exhausted.Observe(UINT64_MAX, Ordinary(1)); });
    Reject([&] { exhausted.Advance(UINT64_MAX, entry); });
    ASSERT_FALSE(prefix.IsJoint()); ASSERT_EQ(prefix.ThroughIndex(), 1);
    ASSERT_TRUE(pending.IsJoint()); ASSERT_EQ(pending.ThroughIndex(), 2);
}
TEST(Configuration, scan_requires_each_configuration_predecessor_to_be_committed) {
    TState state; state.CurrentTerm = 4;
    state.Append(Ordinary(1));
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
    state.Append(EncodeConfigurationEntry(joint));
    const TConfigurationRecord stable{EConfigurationPhase::Stable, 3, 2, 2, {1}, {1, 2}};
    state.Append(EncodeConfigurationEntry(stable));
    const TConfigurationRecord nextJoint{EConfigurationPhase::Joint, 4, 3, 3, {1, 2}, {2, 3}};
    state.Append(EncodeConfigurationEntry(nextJoint));

    const auto baseline = TConfigurationHistory::Stable({1}, 0, 0, 0, 0);
    // The first joint entry is committed, but its stable successor is not.
    // The next joint transition must wait for that stable entry to commit.
    Reject([&] { ScanConfigurationHistory(state, baseline, 2); });

    const auto scan = ScanConfigurationHistory(state, baseline, 3);
    ASSERT_FALSE(scan.Committed.IsJoint());
    ASSERT_TRUE(scan.Committed.OldVoters() == stable.NewVoters);
    ASSERT_TRUE(scan.Latest.IsJoint());
    ASSERT_TRUE(scan.Latest.OldVoters() == nextJoint.OldVoters);
    ASSERT_TRUE(scan.Latest.NewVoters() == nextJoint.NewVoters);
    ASSERT_TRUE(scan.HasUncommittedConfiguration());
}
struct TCountingState : TState {
    mutable unsigned Gets = 0;
    TMessageHolder<TLogEntry> Get(int64_t index) const override { ++Gets; return TState::Get(index); }
};
struct TMismatchedMetadataState : TState {
    uint64_t RetainedLogTerm(int64_t index) const override { return TState::RetainedLogTerm(index) + 1; }
};
TEST(Configuration, scan_separates_commit_and_replaced_suffix) {
    TCountingState state; state.CurrentTerm = 3;
    auto large = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1024 * 1024); large->Term = 1;
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
    auto final = joint; final.Phase = EConfigurationPhase::Stable; final.Term = 3;
    final.PreviousIndex = 2; final.PreviousTerm = 2;
    state.Append(large); state.Append(EncodeConfigurationEntry(joint));
    state.Append(Ordinary(2)); state.Append(EncodeConfigurationEntry(final));
    auto base = TConfigurationHistory::Stable({1}, 0, 0, 0, 0);
    auto scan = ScanConfigurationHistory(state, base, 2);
    ASSERT_TRUE(scan.Committed.IsJoint()); ASSERT_EQ(scan.Committed.ThroughIndex(), 2);
    ASSERT_FALSE(scan.Latest.IsJoint()); ASSERT_TRUE(scan.Latest.OldVoters() == final.NewVoters);
    ASSERT_TRUE(scan.HasUncommittedConfiguration()); ASSERT_EQ(state.Gets, 2);
    const auto committedImage = scan.Committed.MakeSnapshot("committed image");
    ASSERT_TRUE(committedImage.IsJoint()); ASSERT_EQ(committedImage.Index, 2);
    ASSERT_EQ(committedImage.ConfigurationIndex, 2);
    scan = ScanConfigurationHistory(state, base, 4);
    ASSERT_FALSE(scan.HasUncommittedConfiguration()); ASSERT_EQ(scan.Committed.ThroughIndex(), 4);
    state.RemoveLast();
    scan = ScanConfigurationHistory(state, base, 2);
    ASSERT_TRUE(scan.Latest.IsJoint()); ASSERT_FALSE(scan.HasUncommittedConfiguration());
    state.Append(EncodeConfigurationEntry(final));
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    Reject([&] { base.ObserveMetadata(1, 1, TLogEntry::EConfiguration); });
    Reject([&] { base.ObserveMetadata(2, 1, 0); });
    ASSERT_EQ(base.ObserveMetadata(1, 1, TLogEntry::EStub).ThroughIndex(), 1);

    TState unknownFlags;
    unknownFlags.CurrentTerm = 2;
    auto unknown = Ordinary(1);
    unknown->Flags = uint64_t(1) << 40;
    unknownFlags.Append(std::move(unknown));
    Reject([&] { ScanConfigurationHistory(unknownFlags, base, 0); });
}
TEST(Configuration, scan_from_joint_snapshot_and_rejects_mismatched_baselines) {
    TSnapshot snapshot{2, 2, {1, 2}, "image"};
    snapshot.JointVoters = {2, 3}; snapshot.ConfigurationIndex = 2; snapshot.ConfigurationTerm = 2;
    // The original binding is retained while the snapshot describes an active
    // configuration reached by an earlier committed transition.
    TState state; state.BindVoters({7, 8}); state.CurrentTerm = 2;
    state.InstallSnapshot(snapshot); state.CurrentTerm = 3; state.Append(Ordinary(2));
    TConfigurationRecord final{EConfigurationPhase::Stable, 3, 2, 2, {1, 2}, {2, 3}};
    state.Append(EncodeConfigurationEntry(final));
    auto base = TConfigurationHistory::FromJointSnapshot(snapshot);
    auto scan = ScanConfigurationHistory(state, base, 2);
    ASSERT_TRUE(scan.Committed.IsJoint()); ASSERT_FALSE(scan.Latest.IsJoint());
    ASSERT_TRUE(scan.Latest.OldVoters() == final.NewVoters); ASSERT_TRUE(scan.HasUncommittedConfiguration());
    ASSERT_FALSE(ScanConfigurationHistory(state, base, 4).HasUncommittedConfiguration());
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    Reject([&] { ScanConfigurationHistory(state, base, 5); });
    Reject([&] { ScanConfigurationHistory(state, TConfigurationHistory::Stable({1, 2}, 0, 0, 2, 2), 2); });
    auto wrong = snapshot; wrong.JointVoters = {2, 4};
    Reject([&] { ScanConfigurationHistory(state, TConfigurationHistory::FromJointSnapshot(wrong), 2); });
    state.BoundVoters = {1, 2, 4};
    ASSERT_TRUE(ScanConfigurationHistory(state, base, 2).Committed.IsJoint());
    state.BoundVoters = {7, 8};
    state.LastLogTerm = 2;
    Reject([&] { ScanConfigurationHistory(state, base, 2); });
}
TEST(Configuration, scan_from_stable_configuration_snapshot) {
    TSnapshot snapshot{5, 2, {1, 2}, "image"}; snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 4; snapshot.ConfigurationTerm = 2;
    auto decoded = DecodeSnapshot(EncodeSnapshot(snapshot));
    auto baseline = TConfigurationHistory::FromStableSnapshot(decoded);
    ASSERT_FALSE(baseline.IsJoint()); ASSERT_EQ(baseline.ConfigurationIndex(), 4);
    TState state; state.BindVoters({7, 8});
    state.CurrentTerm = 2; state.InstallSnapshot(decoded);
    state.CurrentTerm = 3;
    TConfigurationRecord joint{EConfigurationPhase::Joint, 3, 4, 2, {1, 2}, {2, 3}};
    state.Append(EncodeConfigurationEntry(joint));
    auto scan = ScanConfigurationHistory(state, baseline, 5);
    ASSERT_FALSE(scan.Committed.IsJoint()); ASSERT_TRUE(scan.Latest.IsJoint());
    ASSERT_TRUE(scan.HasUncommittedConfiguration());
    auto wrong = TConfigurationHistory::Stable({1, 2}, 0, 0, 5, 2);
    Reject([&] { ScanConfigurationHistory(state, wrong, 5); });
    wrong = TConfigurationHistory::Stable({1, 2}, 4, 1, 5, 2);
    Reject([&] { ScanConfigurationHistory(state, wrong, 5); });
    Reject([&] { TConfigurationHistory::FromJointSnapshot(decoded); });
    Reject([&] { TConfigurationHistory::FromStableSnapshot(TSnapshot{5, 2, {1, 2}, "legacy"}); });
    Reject([&] { state.InstallSnapshot(snapshot); });
    auto wrongPredecessor = joint; wrongPredecessor.PreviousIndex = 3;
    state.RemoveLast(); state.Append(EncodeConfigurationEntry(wrongPredecessor));
    Reject([&] { ScanConfigurationHistory(state, baseline, 5); });
}
TEST(Configuration, scan_fails_closed_on_invalid_suffix) {
    TState state; state.CurrentTerm = 3;
    auto base = TConfigurationHistory::Stable({1}, 0, 0, 0, 0);
    state.Append(Ordinary(2));
    TConfigurationRecord wrong{EConfigurationPhase::Joint, 3, 1, 2, {1}, {1, 2}};
    state.Append(EncodeConfigurationEntry(wrong));
    const auto fields = static_cast<TStateFields>(state);
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    ASSERT_TRUE(static_cast<TStateFields>(state) == fields); ASSERT_EQ(base.ThroughIndex(), 0);
    state.Log.back() = Ordinary(1); state.LastLogTerm = 1;
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    state.Log.back() = Ordinary(3); state.LastLogTerm = 3;
    state.BoundVoters = {2};
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    state.BoundVoters.clear(); state.CurrentTerm = 2;
    Reject([&] { ScanConfigurationHistory(state, base, 1); });
    TState corrupt; corrupt.CurrentTerm = 3;
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
    auto damaged = EncodeConfigurationEntry(joint); damaged->Data[0] ^= 1;
    corrupt.Append(damaged);
    Reject([&] { ScanConfigurationHistory(corrupt, base, 0); });
    TMismatchedMetadataState mismatch; mismatch.CurrentTerm = 3;
    mismatch.Append(EncodeConfigurationEntry(joint));
    Reject([&] { ScanConfigurationHistory(mismatch, base, 0); });
}
TEST(Configuration, configuration_roundtrips_both_phases_and_bounded_maximum) {
    auto record = Joint();
    for (auto phase : {EConfigurationPhase::Joint, EConfigurationPhase::Stable}) {
        record.Phase = phase;
        auto entry = EncodeConfigurationEntry(record);
        ASSERT_EQ(entry->Flags, TLogEntry::EConfiguration);
        ASSERT_TRUE(DecodeConfigurationEntry(entry) == record);
    }
    record = {EConfigurationPhase::Joint, 1, 0, 0, {1}, {1, 2}};
    ASSERT_TRUE(DecodeConfigurationEntry(EncodeConfigurationEntry(record)) == record);
    record.OldVoters.clear(); record.NewVoters.clear();
    for (uint32_t id = 1; id <= TSnapshot::MaxVoters; ++id) {
        record.OldVoters.push_back(id); record.NewVoters.push_back(id + TSnapshot::MaxVoters);
    }
    auto max = EncodeConfigurationEntry(record);
    ASSERT_EQ(max->Len, sizeof(TLogEntry) + 48 + 8 * TSnapshot::MaxVoters);
    ASSERT_TRUE(DecodeConfigurationEntry(max) == record);
}
TEST(Configuration, configuration_rejects_invalid_fields_and_valid_crc_corruption) {
    for (int mode = 0; mode < 12; ++mode) {
        auto record = Joint();
        if (mode == 0) record.Phase = EConfigurationPhase(0);
        if (mode == 1) record.Term = 0;
        if (mode == 2) record.PreviousIndex = UINT64_MAX;
        if (mode == 3) record.PreviousIndex = 0;
        if (mode == 4) record.PreviousTerm = 0;
        if (mode == 5) record.PreviousTerm = 4;
        if (mode == 6) record.OldVoters.clear();
        if (mode == 7) record.NewVoters = {0, 1};
        if (mode == 8) record.NewVoters = {1, 1};
        if (mode == 9) record.NewVoters = {3, 2};
        if (mode == 10) { record.Phase = EConfigurationPhase::Stable; record.PreviousIndex = record.PreviousTerm = 0; }
        if (mode == 11) record.OldVoters.resize(TSnapshot::MaxVoters + 1, 1);
        Reject([&] { EncodeConfigurationEntry(record); });
    }
    auto original = EncodeConfigurationEntry(Joint());
    const auto payload = original->Len - sizeof(TLogEntry);
    for (size_t i = 0; i < payload; ++i) {
        auto bad = Copy(original); bad->Data[i] ^= 1;
        Reject([&] { DecodeConfigurationEntry(bad); });
        bad = Copy(original); bad->Len = sizeof(TLogEntry) + i;
        Reject([&] { DecodeConfigurationEntry(bad); });
    }
    for (size_t offset : {size_t(8), size_t(12), size_t(20), size_t(28), size_t(36), size_t(40), size_t(44), size_t(56)}) {
        auto bad = Copy(original);
        const auto width = offset == 12 || offset == 20 || offset == 28 ? 8 : 4;
        for (size_t i = offset; i < offset + width; ++i) bad->Data[i] = offset >= 44 ? 0 : char(0xff);
        FixChecksum(bad); Reject([&] { DecodeConfigurationEntry(bad); });
    }
    auto bad = Copy(original); bad->Term++; Reject([&] { DecodeConfigurationEntry(bad); });
    bad = Copy(original); bad->Flags |= TLogEntry::EStub; Reject([&] { DecodeConfigurationEntry(bad); });
    bad = Copy(original); bad->Len += 1; Reject([&] { DecodeConfigurationEntry(bad); });
    bad = Copy(original); bad.InitPayload(1); Reject([&] { DecodeConfigurationEntry(bad); });
}
TEST(Configuration, configuration_rpc_and_proposal_are_rejected_before_mutation) {
    auto peer = std::make_shared<TEndpoint>(); auto state = std::make_shared<TState>();
    TRaft follower(state, 2, {{1, peer}});
    auto record = Joint(); record.Term = 2; record.PreviousIndex = record.PreviousTerm = 0;
    auto config = EncodeConfigurationEntry(record);
    auto request = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 2},
        TAppendEntriesRequest{.LeaderId = 1, .Nentries = 1});
    request.InitPayload(1); request.Payload[0] = config;
    const auto before = static_cast<TStateFields>(*state);
    follower.Process({}, request);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before); ASSERT_EQ(peer->Sent, 0);
    config->Flags |= TLogEntry::EStub; follower.Process({}, request);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before); ASSERT_EQ(peer->Sent, 0);
    auto normal = NewHoldedMessage<TLogEntry>(); normal->Term = 2; request.Payload[0] = normal;
    follower.Process({}, request); ASSERT_EQ(state->CurrentTerm, 2); ASSERT_EQ(state->LastLogIndex, 1);
    ASSERT_EQ(peer->Sent, 1);
    auto leaderState = std::make_shared<TState>(); TRaft leader(leaderState, 1, {});
    leader.ProcessTimeout({}); ASSERT_EQ(leader.CurrentStateName(), EState::LEADER);
    const auto leaderBefore = static_cast<TStateFields>(*leaderState);
    auto proposed = EncodeConfigurationEntry(record);
    Reject([&] { leader.Append(proposed); });
    ASSERT_TRUE(static_cast<TStateFields>(*leaderState) == leaderBefore); ASSERT_EQ(proposed->Term, 2);
    Reject([&] { leader.ProposeJointConfiguration({1, 2}); }); // Volatile stores cannot authorize a live change.
    ASSERT_TRUE(static_cast<TStateFields>(*leaderState) == leaderBefore);
}
TEST(Configuration, follower_can_register_future_voter_endpoint_before_joint_entry) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-peer-provisioning-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto leaderEndpoint = std::make_shared<TEndpoint>();
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft follower(state, 2, {{1, leaderEndpoint}});
        TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2}, {1, 2, 3}};
        auto makeRequest = [&] {
            auto request = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 2},
                TAppendEntriesRequest{.LeaderCommit = TAppendEntriesRequest::JointElectionFenceLeader,
                    .LeaderId = 1, .Nentries = 1});
            request.InitPayload(1);
            request.Payload[0] = EncodeConfigurationEntry(joint);
            return request;
        };

        const auto beforeProvisioning = follower.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(beforeProvisioning.MissingPeerTargets == (std::vector<uint32_t>{3}));
        ASSERT_FALSE(beforeProvisioning.Ready());

        const auto beforeMissingEndpoint = static_cast<TStateFields>(*state);
        follower.Process({}, makeRequest());
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMissingEndpoint);
        ASSERT_EQ(leaderEndpoint->Sent, 0);
        ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2}));

        follower.RegisterPeerTarget(3, std::make_shared<TEndpoint>());
        ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(follower.GetLearnerIds() == (std::vector<uint32_t>{3}));
        const auto afterProvisioning = follower.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(afterProvisioning.MissingPeerTargets.empty());
        ASSERT_FALSE(afterProvisioning.Ready()); // A follower cannot propose the transition.
        follower.Process({}, makeRequest());
        ASSERT_EQ(state->CurrentTerm, 2);
        ASSERT_EQ(state->LastLogIndex, 1);
        ASSERT_TRUE(follower.IsVoter(3)); // The received joint entry activates both sets.
        ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
        Reject([&] { follower.UnregisterPeerTarget(3); }); // Active joint voters cannot be detached.
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, joint_configuration_readiness_reports_log_and_index_capacity) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-readiness-capacity-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "capacity").string(), 1);
        state->BindVoters({1});
        state->Commit();
        state->Append(Ordinary(1));
        state->CommitIndex = 1;
        state->Commit();
        state->Append(Ordinary(1)); // Fill the proposal slot left by the control reserve.
        TRaft raft(state, 1, {{2, std::make_shared<TEndpoint>()}}, {2},
            TRaft::TLogLimits{.MaxUncommittedBytes = 1024, .MaxUncommittedEntries = 2});
        raft.Become(EState::LEADER);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->MatchIndex[2] = state->LastLogIndex;
        volatileState->CommitAckIndex[2] = state->CommitIndex;
        volatileState->LastSentSeqno[2] = 1;
        volatileState->ReadAckSeqno[2] = 1;
        volatileState->AppendSuccessTime[2] = {};

        const auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.IsLeader);
        ASSERT_TRUE(readiness.HasDurableMembershipStorage);
        ASSERT_TRUE(readiness.HasStableConfiguration);
        ASSERT_TRUE(readiness.HasCommittedCurrentTermEntry);
        ASSERT_TRUE(readiness.ChangesVoterSet);
        ASSERT_TRUE(readiness.MissingPeerTargets.empty());
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        ASSERT_FALSE(readiness.HasLogCapacity);
        ASSERT_FALSE(readiness.Ready());
    }
    {
        const auto jointEntry = EncodeConfigurationEntry(TConfigurationRecord{
            EConfigurationPhase::Joint, 1, 0, 0, {1}, {1, 2}});
        auto state = std::make_shared<TDurableState>((dir / "byte-capacity").string(), 1);
        state->BindVoters({1});
        state->Commit();
        state->Append(Ordinary(1));
        state->CommitIndex = 1;
        state->Commit();
        const TRaft::TLogLimits limits{
            .MaxUncommittedBytes = sizeof(TLogEntry) + uint64_t(jointEntry->Len) * 2 - 1,
            .MaxUncommittedEntries = 2,
        };
        TRaft raft(state, 1, {{2, std::make_shared<TEndpoint>()}}, {2}, limits);
        raft.Become(EState::LEADER);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->MatchIndex[2] = state->LastLogIndex;
        volatileState->CommitAckIndex[2] = state->CommitIndex;
        volatileState->LastSentSeqno[2] = 1;
        volatileState->ReadAckSeqno[2] = 1;
        volatileState->AppendSuccessTime[2] = {};

        const auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.IsLeader);
        ASSERT_TRUE(readiness.HasDurableMembershipStorage);
        ASSERT_TRUE(readiness.HasStableConfiguration);
        ASSERT_TRUE(readiness.HasCommittedCurrentTermEntry);
        ASSERT_TRUE(readiness.ChangesVoterSet);
        ASSERT_TRUE(readiness.MissingPeerTargets.empty());
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        ASSERT_FALSE(readiness.HasLogCapacity);
        ASSERT_FALSE(readiness.Ready());
        const auto before = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    }
    {
        auto state = std::make_shared<TDurableState>((dir / "exhausted").string(), 1);
        state->BindVoters({1});
        state->Commit();
        TSnapshot snapshot;
        snapshot.Index = uint64_t(INT64_MAX) - 2;
        snapshot.Term = 1;
        snapshot.Voters = {1};
        state->InstallSnapshot(snapshot);

        TRaft raft(state, 1, {{2, std::make_shared<TEndpoint>()}}, {2});
        raft.Become(EState::LEADER);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->MatchIndex[2] = state->LastLogIndex;
        volatileState->CommitAckIndex[2] = state->CommitIndex;
        volatileState->LastSentSeqno[2] = 1;
        volatileState->ReadAckSeqno[2] = 1;
        volatileState->AppendSuccessTime[2] = {};

        const auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.IsLeader);
        ASSERT_TRUE(readiness.HasDurableMembershipStorage);
        ASSERT_TRUE(readiness.HasStableConfiguration);
        ASSERT_TRUE(readiness.HasCommittedCurrentTermEntry);
        ASSERT_TRUE(readiness.ChangesVoterSet);
        ASSERT_TRUE(readiness.MissingPeerTargets.empty());
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        ASSERT_FALSE(readiness.HasLogCapacity);
        ASSERT_FALSE(readiness.Ready());
    }
    {
        auto state = std::make_shared<TDurableState>((dir / "reserve-stable").string(), 1);
        state->BindVoters({1});
        state->Commit();
        const auto joint = EncodeConfigurationEntry(TConfigurationRecord{
            EConfigurationPhase::Joint, 1, 0, 0, {1}, {1, 2}});
        const auto stable = EncodeConfigurationEntry(TConfigurationRecord{
            EConfigurationPhase::Stable, 1, 1, 1, {1}, {1, 2}});
        ASSERT_EQ(joint->Len, stable->Len);
        state->Append(joint);
        state->CommitIndex = state->LastLogIndex;
        state->Commit();

        TRaft raft(state, 1, {{2, std::make_shared<TEndpoint>()}}, {},
            TRaft::TLogLimits{
                .MaxUncommittedBytes = sizeof(TLogEntry) + stable->Len,
                .MaxUncommittedEntries = 2,
            });
        raft.Become(EState::LEADER);

        auto applicationEntry = NewHoldedMessage<TLogEntry>(stable->Len);
        Reject([&] { raft.Append(applicationEntry); }); // Preserve room for the stable successor.
        ASSERT_EQ(state->LastLogIndex, 1);
        const auto stableIndex = raft.FinalizeConfiguration();
        ASSERT_EQ(stableIndex, 2);
        ASSERT_TRUE(DecodeConfigurationEntry(state->Get(2)).Phase == EConfigurationPhase::Stable);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, compaction_membership_readiness_reports_acknowledgement_blockers) {
#ifdef __linux__
    const std::vector<uint32_t> originalVoters{1, 2, 3};
    const std::vector<uint32_t> activeVoters{1, 2};
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-compaction-readiness-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters(originalVoters);
        state->Commit();
        state->CurrentTerm = 2;
        state->Append(Ordinary(1));
        state->Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 1, 0, 0, originalVoters, activeVoters}));
        state->Append(EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 1, 2, 1, originalVoters, activeVoters}));
        state->CommitIndex = state->LastLogIndex;
        state->Commit();

        TNodeDict peers{{2, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()}};
        TRaft raft(state, 1, peers);
        raft.Become(EState::LEADER);
        raft.SetLocalApplicationSnapshotInstallSupport(true);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->CommitAckIndex[2] = 2;
        volatileState->PeerCapabilities[2].Term = state->CurrentTerm;

        auto readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_EQ(readiness.ConfigurationIndex, 3);
        ASSERT_TRUE(readiness.IsLeader);
        ASSERT_TRUE(readiness.IsActiveVoter);
        ASSERT_FALSE(readiness.RequiresLeaderAcknowledgementBarrier);
        ASSERT_TRUE(readiness.ActiveVotersWithoutConfigurationAck == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());
        std::string compactionError;
        try { (void)raft.Compact(); }
        catch (const std::logic_error& error) { compactionError = error.what(); }
        ASSERT_STREQ(compactionError.c_str(),
            "Compaction requires every active voter to advertise InstallSnapshot support");

        volatileState->PeerCapabilities[2].InstallSnapshot = false;
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        volatileState->PeerCapabilities[2].InstallSnapshot = true;
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());
        compactionError.clear();
        try { (void)raft.Compact(); }
        catch (const std::logic_error& error) { compactionError = error.what(); }
        ASSERT_STREQ(compactionError.c_str(),
            "Compaction requires every active voter to support application snapshot installation");
        volatileState->PeerCapabilities[2].ApplicationSnapshotInstall = true;
        volatileState->CommitAckIndex[2] = 3;
        volatileState->PeerCapabilities[2].Term = state->CurrentTerm - 1;
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.ActiveVotersWithoutConfigurationAck.empty());
        ASSERT_FALSE(readiness.Ready());
        compactionError.clear();
        try { (void)raft.Compact(); }
        catch (const std::logic_error& error) { compactionError = error.what(); }
        ASSERT_STREQ(compactionError.c_str(),
            "Compaction requires every active voter to advertise InstallSnapshot support");
        volatileState->PeerCapabilities[2].Term = state->CurrentTerm;
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.Ready());

        raft.Become(EState::FOLLOWER);
        volatileState->PeerCapabilities.clear();
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.ActiveVotersWithoutSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.ActiveVotersWithoutApplicationSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.RequiresLeaderAcknowledgementBarrier);
        ASSERT_FALSE(readiness.HasLeaderAcknowledgementBarrier);
        ASSERT_FALSE(readiness.Ready());
        volatileState->CompactionSafeConfigurationIndex = 3;
        volatileState->CompactionSafeConfigurationTerm = state->CurrentTerm;
        readiness = raft.CheckCompactionMembershipReadiness();
        ASSERT_TRUE(readiness.HasLeaderAcknowledgementBarrier);
        ASSERT_TRUE(readiness.Ready());
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, new_voter_requires_snapshot_install_capability) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-readiness-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters({1});
        state->Commit();
        state->Append(Ordinary(1));
        state->CommitIndex = 1;
        state->Commit();
        auto endpoint = std::make_shared<TEndpoint>();
        TRaft raft(state, 1, {{2, endpoint}}, {2});
        raft.Become(EState::LEADER);
        raft.SetLocalApplicationSnapshotInstallSupport(true);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->MatchIndex[2] = state->LastLogIndex;
        volatileState->CommitAckIndex[2] = state->CommitIndex;
        volatileState->LastSentSeqno[2] = 5;
        volatileState->ReadAckSeqno[2] = 5;
        volatileState->AppendSuccessTime[2] = {};

        auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        ASSERT_TRUE(readiness.AddedVotersWithoutSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport ==
            (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());
        const auto before = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);

        volatileState->PeerCapabilities[2].AppendAckSeqno = 5;
        volatileState->PeerCapabilities[2].Term = state->CurrentTerm;
        volatileState->PeerCapabilities[2].InstallSnapshot = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.AddedVotersWithoutSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport ==
            (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());

        volatileState->PeerCapabilities[2].JointConsensus = true;
        volatileState->PeerCapabilities[2].Term = state->CurrentTerm - 1;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());

        volatileState->PeerCapabilities[2].Term = state->CurrentTerm;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());
        volatileState->PeerCapabilities[2].JointElectionFence = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport.empty());
        ASSERT_TRUE(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());

        volatileState->PeerCapabilities[2].ApplicationSnapshotInstall = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.ProposedVotersWithoutApplicationSnapshotInstallSupport.empty());
        ASSERT_TRUE(readiness.Ready());

        // A newer append still in flight does not make the catch-up proof
        // stale: under steady writes one nearly always is. A learner that has
        // not answered within the leadership expiration is not ready.
        volatileState->LastSentSeqno[2] = 6;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        volatileState->AppendSuccessTime[2] = ITimeSource::Time{} - std::chrono::hours(1);
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(readiness.Ready());
        const auto beforeStaleProposal = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeStaleProposal);
        volatileState->AppendSuccessTime[2] = {};

        volatileState->ReadAckSeqno[2] = 6;

        volatileState->AppendSuccessTime[2] = {};
        volatileState->PeerCapabilities[2].AppendAckSeqno = 6;
        readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.AddedVotersWithoutCommitAck.empty());
        ASSERT_TRUE(readiness.Ready());
        ASSERT_EQ(raft.ProposeJointConfiguration({1, 2}), 2);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, joint_configuration_requires_every_member_capability) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-readiness-existing-voter-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters({1, 3});
        state->Commit();
        state->Append(Ordinary(1));
        state->CommitIndex = 1;
        state->Commit();

        auto joining = std::make_shared<TEndpoint>();
        auto existing = std::make_shared<TEndpoint>();
        TRaft raft(state, 1, {{2, joining}, {3, existing}}, {2});
        raft.Become(EState::LEADER);
        raft.SetLocalIdempotentLogSupport(true);
        raft.SetLocalApplicationSnapshotInstallSupport(true);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->MatchIndex[2] = state->LastLogIndex;
        volatileState->CommitAckIndex[2] = state->CommitIndex;
        volatileState->LastSentSeqno[2] = 1;
        volatileState->ReadAckSeqno[2] = 1;
        volatileState->AppendSuccessTime[2] = {};
        volatileState->PeerCapabilities[2] = {
            .AppendAckSeqno = 1,
            .Term = state->CurrentTerm,
            .InstallSnapshot = true,
            .ApplicationSnapshotInstall = true,
            .JointConsensus = true,
            .IdempotentLogEntries = true,
            .IdempotencyControlEntries = true,
        };

        auto readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2, 3}));
        ASSERT_FALSE(readiness.Ready());
        const auto before = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2, 3}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);

        volatileState->PeerCapabilities[3] = {
            .AppendAckSeqno = 1,
            .Term = state->CurrentTerm,
            .JointConsensus = true,
        };
        readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{2, 3}));
        volatileState->PeerCapabilities[2].JointElectionFence = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport == (std::vector<uint32_t>{3}));
        volatileState->PeerCapabilities[3].JointElectionFence = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport.empty());
        ASSERT_TRUE(readiness.MembersWithoutIdempotentLogSupport == (std::vector<uint32_t>{3}));
        ASSERT_TRUE(readiness.MembersWithoutIdempotencyControlSupport == (std::vector<uint32_t>{3}));
        ASSERT_FALSE(readiness.Ready());
        const auto beforeMissingLogSupport = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2, 3}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMissingLogSupport);

        volatileState->PeerCapabilities[3].IdempotentLogEntries = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.MembersWithoutIdempotentLogSupport.empty());
        ASSERT_TRUE(readiness.MembersWithoutIdempotencyControlSupport == (std::vector<uint32_t>{3}));
        ASSERT_FALSE(readiness.Ready());
        const auto beforeMissingControlSupport = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1, 2, 3}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMissingControlSupport);

        volatileState->PeerCapabilities[3].IdempotencyControlEntries = true;
        volatileState->PeerCapabilities[3].ApplicationSnapshotInstall = true;
        readiness = raft.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(readiness.Ready());
        const auto jointIndex = raft.ProposeJointConfiguration({1, 2, 3});
        ASSERT_EQ(jointIndex, state->LastLogIndex);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, joint_removal_can_progress_without_removed_voter_capability) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-remove-offline-voter-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 2;
        state->Append(Ordinary(2));
        state->CommitIndex = 1;
        state->Commit();

        auto retainedPeer = std::make_shared<TEndpoint>();
        auto removedPeer = std::make_shared<TEndpoint>();
        TRaft raft(state, 1, {{2, retainedPeer}, {3, removedPeer}});
        raft.Become(EState::LEADER);
        raft.SetLocalApplicationSnapshotInstallSupport(true);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->PeerCapabilities[2] = {
            .Term = state->CurrentTerm,
            .ApplicationSnapshotInstall = true,
            .JointConsensus = true,
            .JointElectionFence = true,
        };
        volatileState->MatchIndex[2] = 1;
        volatileState->NextIndex[2] = 2;
        volatileState->CommitAckIndex[2] = 1;

        volatileState->PeerCapabilities[2].JointElectionFence = false;
        const auto insufficientFenceQuorum = raft.CheckJointConfigurationReadiness({1});
        ASSERT_FALSE(insufficientFenceQuorum.HasOldSideJointElectionFenceQuorum);
        ASSERT_TRUE(insufficientFenceQuorum.OldVotersWithoutJointElectionFence ==
            (std::vector<uint32_t>{2, 3}));
        ASSERT_FALSE(insufficientFenceQuorum.Ready());
        const auto beforeInsufficientFenceProposal = static_cast<TStateFields>(*state);
        Reject([&] { raft.ProposeJointConfiguration({1}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeInsufficientFenceProposal);

        volatileState->PeerCapabilities[2].JointElectionFence = true;

        const auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.MissingPeerTargets.empty());
        ASSERT_TRUE(readiness.VotersWithoutJointConsensusSupport.empty());
        ASSERT_TRUE(readiness.HasOldSideJointElectionFenceQuorum);
        ASSERT_TRUE(readiness.OldVotersWithoutJointElectionFence == (std::vector<uint32_t>{3}));
        ASSERT_TRUE(readiness.Ready());

        const auto jointIndex = raft.ProposeJointConfiguration({1, 2});
        ASSERT_EQ(jointIndex, 2);
        raft.ProcessTimeout(ITimeSource::Time{});
        ASSERT_FALSE(retainedPeer->Messages.empty());
        auto request = retainedPeer->Messages.back().Cast<TAppendEntriesRequest>();
        const auto matchIndex = request->PrevLogIndex + request->Nentries;
        ASSERT_EQ(matchIndex, jointIndex);
        ASSERT_TRUE(request->LeaderCommit & TAppendEntriesRequest::JointElectionFenceLeader);
        raft.Process(ITimeSource::Time{} + std::chrono::milliseconds(1), NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm, .Seqno = request->Seqno},
            TAppendEntriesResponse{.MatchIndex = matchIndex, .Success = 1,
                .Padding = TAppendEntriesResponse::SupportsJointConsensus |
                    TAppendEntriesResponse::SupportsApplicationSnapshotInstall}));
        ASSERT_EQ(raft.GetVolatileState()->CommitIndex, 1);
        ASSERT_EQ(state->CommitIndex, 1);

        const auto firstAckSeqno = request->Seqno;
        const auto fenceAckTime = ITimeSource::Time{} + std::chrono::seconds(3);
        raft.ProcessTimeout(fenceAckTime);
        request = retainedPeer->Messages.back().Cast<TAppendEntriesRequest>();
        ASSERT_EQ(request->PrevLogIndex + request->Nentries, jointIndex);
        ASSERT_TRUE(request->Seqno > firstAckSeqno);
        raft.Process(fenceAckTime + std::chrono::milliseconds(1), NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm, .Seqno = request->Seqno},
            TAppendEntriesResponse{.MatchIndex = jointIndex, .Success = 1,
                .Padding = TAppendEntriesResponse::SupportsJointConsensus |
                    TAppendEntriesResponse::SupportsJointElectionFence |
                    TAppendEntriesResponse::SupportsApplicationSnapshotInstall}));
        ASSERT_EQ(raft.GetVolatileState()->MatchIndex.at(2), jointIndex);
        ASSERT_TRUE(raft.GetVolatileState()->PeerCapabilities.at(2).JointElectionFence);
        ASSERT_EQ(raft.GetVolatileState()->CommitIndex, jointIndex);
        ASSERT_EQ(state->CommitIndex, jointIndex);
        ASSERT_FALSE(removedPeer->Messages.empty()); // The peer gets the entry but never acknowledges it.
        ASSERT_EQ(removedPeer->Messages.back().Cast<TAppendEntriesRequest>()->Dst, 3);

        const auto stableIndex = raft.FinalizeConfiguration();
        ASSERT_EQ(stableIndex, 3);
        const auto later = ITimeSource::Time{} + std::chrono::seconds(10);
        raft.ProcessTimeout(later);
        request = retainedPeer->Messages.back().Cast<TAppendEntriesRequest>();
        const auto stableMatchIndex = request->PrevLogIndex + request->Nentries;
        ASSERT_EQ(stableMatchIndex, stableIndex);
        raft.Process(later + std::chrono::milliseconds(1), NewHoldedMessage(
            TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm, .Seqno = request->Seqno},
            TAppendEntriesResponse{.MatchIndex = stableMatchIndex, .Success = 1,
                .Padding = TAppendEntriesResponse::SupportsJointConsensus |
                    TAppendEntriesResponse::SupportsJointElectionFence |
                    TAppendEntriesResponse::SupportsApplicationSnapshotInstall}));
        ASSERT_EQ(raft.GetVolatileState()->CommitIndex, stableIndex);
        ASSERT_EQ(state->CommitIndex, stableIndex);
        ASSERT_FALSE(raft.IsVoter(3));
        ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, joint_configuration_rejects_legacy_election_requests) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-vote-fence-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
        state->BindVoters({1, 2, 3});
        auto joint = Joint();
        joint.Term = 1;
        joint.PreviousIndex = joint.PreviousTerm = 0;
        state->Append(EncodeConfigurationEntry(joint));
        state->CommitIndex = 1;
        state->Commit();

        auto oldCandidate = std::make_shared<TEndpoint>();
        TNodeDict peers{{1, oldCandidate}, {2, std::make_shared<TEndpoint>()},
            {3, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
        TRaft raft(state, 4, peers, {4});
        ASSERT_TRUE(raft.GetConfigurationState().Committed.IsJoint());

        // A voter from the old side may campaign during joint consensus only
        // if it understands that elections need both majorities. Old binaries
        // send zero in the reserved padding word.
        auto legacyPreVote = NewHoldedMessage(TMessageEx{
            .Src = 1, .Dst = 4, .Term = 1, .Seqno = 1},
            TPreVoteRequest{.ProspectiveTerm = 2, .LastLogIndex = 1,
                .LastLogTerm = 1, .CandidateId = 1});
        raft.Process({}, legacyPreVote);
        auto legacyVote = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 4, .Term = 2},
            TRequestVoteRequest{.LastLogIndex = 1, .LastLogTerm = 1, .CandidateId = 1});
        raft.Process({}, legacyVote);
        ASSERT_EQ(state->CurrentTerm, 1);
        ASSERT_EQ(state->VotedFor, 0);
        ASSERT_TRUE(oldCandidate->Messages.empty());

        auto capableVote = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 4, .Term = 2},
            TRequestVoteRequest{.LastLogIndex = 1, .LastLogTerm = 1, .CandidateId = 1,
                .Padding = TRequestVoteRequest::JointConsensusCapable});
        raft.Process({}, capableVote);
        ASSERT_EQ(state->CurrentTerm, 2);
        ASSERT_EQ(state->VotedFor, 1);
        ASSERT_FALSE(oldCandidate->Messages.empty());
        ASSERT_TRUE(oldCandidate->Messages.back().Cast<TRequestVoteResponse>()->VoteGranted);

        auto legacyStable = TConfigurationRecord{EConfigurationPhase::Stable, 2, 1, 1,
            {1, 2, 3}, {3, 4, 5}};
        auto legacyStableEntry = EncodeConfigurationEntry(legacyStable);
        auto legacyAppend = NewHoldedMessage(
            TMessageEx{.Src = 3, .Dst = 4, .Term = 2, .Seqno = 1},
            TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 1, .LeaderCommit = 1,
                .LeaderId = 3, .Nentries = 1});
        legacyAppend.InitPayload(1);
        legacyAppend.Payload[0] = legacyStableEntry;
        raft.Process({}, legacyAppend);
        ASSERT_EQ(state->LastLogIndex, 1);

        auto capableAppend = NewHoldedMessage(
            TMessageEx{.Src = 3, .Dst = 4, .Term = 2, .Seqno = 2},
            TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 1,
                .LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
                .LeaderId = 3, .Nentries = 1});
        capableAppend.InitPayload(1);
        capableAppend.Payload[0] = legacyStableEntry;
        raft.Process({}, capableAppend);
        ASSERT_EQ(state->LastLogIndex, 2);

        auto legacySnapshot = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + 1);
        legacySnapshot->Src = 3;
        legacySnapshot->Dst = 4;
        legacySnapshot->Term = 3;
        legacySnapshot->Seqno = 3;
        legacySnapshot->SnapshotIndex = 1;
        legacySnapshot->SnapshotTerm = 1;
        legacySnapshot->TotalBytes = 44;
        legacySnapshot->LeaderId = 3;
        legacySnapshot->Done = TInstallSnapshotRequest::DoneFlag;
        legacySnapshot->Data[0] = 'x';
        raft.Process({}, legacySnapshot);
        ASSERT_EQ(state->CurrentTerm, 2);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, versioned_disk_state_can_start_voter_removal) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-disk-membership-removal-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDiskState>((dir / "raft").string(), 1);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 2;
        state->Append(Ordinary(2));
        state->CommitIndex = 1;
        state->Commit();

        auto peer2 = std::make_shared<TEndpoint>();
        auto peer3 = std::make_shared<TEndpoint>();
        TRaft raft(state, 1, {{2, peer2}, {3, peer3}});
        raft.Become(EState::LEADER);
        raft.SetLocalApplicationSnapshotInstallSupport(true);
        auto* volatileState = const_cast<TVolatileState*>(raft.GetVolatileState());
        volatileState->PeerCapabilities[2] = {
            .Term = state->CurrentTerm,
            .ApplicationSnapshotInstall = true,
            .JointConsensus = true,
            .JointElectionFence = true,
        };
        volatileState->PeerCapabilities[3] = {
            .Term = state->CurrentTerm,
            .JointConsensus = true,
            .JointElectionFence = true,
        };

        const auto readiness = raft.CheckJointConfigurationReadiness({1, 2});
        ASSERT_TRUE(readiness.HasDurableMembershipStorage);
        ASSERT_TRUE(readiness.Ready());
        const auto jointIndex = raft.ProposeJointConfiguration({1, 2});
        ASSERT_EQ(jointIndex, 2);
        ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, new_voter_leader_can_forward_prior_term_joint_entry) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-new-side-joint-forward-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto oldLeader = std::make_shared<TEndpoint>();
    auto sharedVoter = std::make_shared<TEndpoint>();
    auto newLeader = std::make_shared<TEndpoint>();
    auto otherNewVoter = std::make_shared<TEndpoint>();
    auto outsider = std::make_shared<TEndpoint>();
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Commit();
    TRaft follower(state, 2, {{1, oldLeader}, {3, sharedVoter}});
    follower.RegisterPeerTarget(4, newLeader);
    follower.RegisterPeerTarget(5, otherNewVoter);
    follower.RegisterPeerTarget(6, outsider);

    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0,
        {1, 2, 3}, {3, 4, 5}};
    auto makeRequest = [&](uint64_t term) {
        auto request = NewHoldedMessage(TMessageEx{.Src = 4, .Dst = 2, .Term = term},
            TAppendEntriesRequest{.LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
                .LeaderId = 4, .Nentries = 1});
        request.InitPayload(1);
        request.Payload[0] = EncodeConfigurationEntry(joint);
        return request;
    };

    // A new-side voter cannot originate this joint entry in its own term.
    const auto beforeSameTerm = static_cast<TStateFields>(*state);
    follower.Process({}, makeRequest(2));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeSameTerm);
    ASSERT_EQ(newLeader->Sent, 0);

    // Nor can a node outside both sets originate it. (Any later leader may
    // forward it once it is from an earlier term.)
    auto outsiderRequest = NewHoldedMessage(TMessageEx{.Src = 6, .Dst = 2, .Term = 2},
        TAppendEntriesRequest{.LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 6, .Nentries = 1});
    outsiderRequest.InitPayload(1);
    outsiderRequest.Payload[0] = EncodeConfigurationEntry(joint);
    follower.Process({}, std::move(outsiderRequest));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeSameTerm);
    ASSERT_EQ(outsider->Sent, 0);

    // Nor can a new-side node originate a joint entry with the correct old
    // voters but a false predecessor identity in its own term. (A later term's
    // leader is followed whatever it forwards; Raft dissertation, section 4.1.)
    const TConfigurationRecord unrelatedJoint{EConfigurationPhase::Joint, 2, 1, 1,
        {1, 2, 3}, {3, 6, 7}};
    auto unrelatedRequest = NewHoldedMessage(TMessageEx{.Src = 6, .Dst = 2, .Term = 2},
        TAppendEntriesRequest{.PrevLogIndex = 99, .PrevLogTerm = 2,
            .LeaderCommit = 99 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 6, .Nentries = 1});
    unrelatedRequest.InitPayload(1);
    unrelatedRequest.Payload[0] = EncodeConfigurationEntry(unrelatedJoint);
    follower.Process({}, std::move(unrelatedRequest));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeSameTerm);
    ASSERT_EQ(outsider->Sent, 0);

    // A real new-side leader may replace a conflicting, uncommitted joint
    // suffix. The committed stable predecessor remains the trust anchor.
    const std::vector<uint32_t> replacementNewVoters{3, 6, 7};
    auto pendingState = std::make_shared<TDurableState>((dir / "pending-raft").string(), 2);
    pendingState->BindVoters({1, 2, 3});
    pendingState->CurrentTerm = 2;
    pendingState->Append(EncodeConfigurationEntry(TConfigurationRecord{
        EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {3, 4, 5}}));
    pendingState->Commit();
    TNodeDict pendingPeers{{1, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()},
        {4, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
    TRaft pendingFollower(pendingState, 2, pendingPeers);
    for (auto id : {6u, 7u})
        pendingFollower.RegisterPeerTarget(id, std::make_shared<TEndpoint>());
    const TConfigurationRecord replacementJoint{EConfigurationPhase::Joint, 3, 0, 0,
        {1, 2, 3}, replacementNewVoters};
    auto replacementRequest = NewHoldedMessage(TMessageEx{.Src = 6, .Dst = 2, .Term = 4},
        TAppendEntriesRequest{.LeaderCommit = TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 6, .Nentries = 1});
    replacementRequest.InitPayload(1);
    replacementRequest.Payload[0] = EncodeConfigurationEntry(replacementJoint);
    pendingFollower.Process({}, replacementRequest);
    ASSERT_EQ(pendingState->CurrentTerm, 4);
    ASSERT_EQ(pendingState->LastLogIndex, 1);
    ASSERT_TRUE(DecodeConfigurationEntry(pendingState->Get(1)) == replacementJoint);
    ASSERT_TRUE(pendingFollower.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 6, 7}));

    // After election in a later term, that voter may forward the prior-term
    // entry so a lagging new voter can learn the joint configuration.
    follower.Process({}, makeRequest(3));
    ASSERT_EQ(state->CurrentTerm, 3);
    ASSERT_EQ(state->LastLogIndex, 1);
    ASSERT_EQ(state->CommitIndex, 1);
    ASSERT_TRUE(follower.IsVoter(4));
    ASSERT_TRUE(follower.IsVoter(5));
    ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));

    // A leader still in the old set can relay a stable successor created by a
    // new-set leader in an earlier term, letting the transfer target catch up.
    const TConfigurationRecord stable{EConfigurationPhase::Stable, 2, 1, 2,
        {1, 2, 3}, {3, 4, 5}};
    auto stableForward = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 3},
        TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 2,
            .LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 1, .Nentries = 1});
    stableForward.InitPayload(1);
    stableForward.Payload[0] = EncodeConfigurationEntry(stable);
    follower.Process({}, std::move(stableForward));
    ASSERT_EQ(state->LastLogIndex, 2);
    ASSERT_EQ(state->CommitIndex, 1); // The successor is pending, but already governs this node's quorum.
    ASSERT_TRUE(DecodeConfigurationEntry(state->Get(2)) == stable);
    ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{3, 4, 5}));

    // But an old-side leader still cannot originate a stable successor.
    auto sameTermStable = stable;
    sameTermStable.Term = 3;
    auto invalidStable = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 3},
        TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 2,
            .LeaderCommit = 1 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 1, .Nentries = 1});
    invalidStable.InitPayload(1);
    invalidStable.Payload[0] = EncodeConfigurationEntry(sameTermStable);
    const auto beforeInvalidStable = static_cast<TStateFields>(*state);
    const auto oldLeaderReplies = oldLeader->Sent;
    follower.Process({}, std::move(invalidStable));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeInvalidStable);
    ASSERT_TRUE(DecodeConfigurationEntry(state->Get(2)) == stable);
    ASSERT_EQ(oldLeader->Sent, oldLeaderReplies);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, new_side_election_replays_joint_entry_to_old_peer) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-election-replay-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> original{1, 2, 3};
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0,
        original, {3, 4, 5}};
    constexpr uint64_t jointIndex = 1;

    auto leaderState = std::make_shared<TDurableState>((dir / "leader").string(), 4);
    leaderState->BindVoters(original);
    leaderState->CurrentTerm = 2;
    leaderState->Append(EncodeConfigurationEntry(joint));
    leaderState->CommitIndex = 1;
    leaderState->Commit();

    auto toOne = std::make_shared<TEndpoint>();
    auto toTwo = std::make_shared<TEndpoint>();
    auto toThree = std::make_shared<TEndpoint>();
    auto toFive = std::make_shared<TEndpoint>();
    auto leader = std::make_shared<TRaft>(leaderState, 4,
        TNodeDict{{1, toOne}, {2, toTwo}, {3, toThree}, {5, toFive}});

    auto followerState = std::make_shared<TDurableState>((dir / "follower").string(), 2);
    followerState->BindVoters(original);
    followerState->CurrentTerm = 2;
    auto followerToOne = std::make_shared<TEndpoint>();
    auto followerToThree = std::make_shared<TEndpoint>();
    auto followerToLeader = std::make_shared<TEndpoint>();
    TRaft follower(followerState, 2, {{1, followerToOne}, {3, followerToThree}});
    follower.RegisterPeerTarget(4, followerToLeader);
    follower.RegisterPeerTarget(5, std::make_shared<TEndpoint>());

    ITimeSource::Time now = ITimeSource::Time{} + std::chrono::seconds(20);
    unsigned appendRequests = 0;
    uint64_t appendPrevIndex = UINT64_MAX;
    uint64_t appendTerm = 0;
    uint32_t appendPayloadSize = 0;
    uint64_t appendLeaderCommit = 0;
    uint32_t appendLeaderId = 0;
    uint32_t appendEntryCount = 0;
    uint64_t forwardedConfigurationTerm = 0;
    bool replayedJoint = false;
    toTwo->Route = [&](auto message) {
        if (message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
            const auto append = message.template Cast<TAppendEntriesRequest>();
            ++appendRequests;
            appendPrevIndex = append->PrevLogIndex;
            appendTerm = append->Term;
            appendPayloadSize = append.PayloadSize;
            appendLeaderCommit = append->LeaderCommit;
            appendLeaderId = append->LeaderId;
            appendEntryCount = append->Nentries;
            for (uint32_t i = 0; i < append.PayloadSize; ++i) {
                const auto entry = append.Payload[i].template Cast<TLogEntry>();
                if (entry->Flags & TLogEntry::EConfiguration)
                    forwardedConfigurationTerm = DecodeConfigurationEntry(entry).Term;
                replayedJoint = replayedJoint ||
                    bool(entry->Flags & TLogEntry::EConfiguration);
            }
        }
        follower.Process(now, std::move(message));
    };
    unsigned followerReplies = 0;
    followerToLeader->Route = [&](auto message) {
        ++followerReplies;
        leader->Process(now, std::move(message));
    };

    const_cast<TVolatileState*>(leader->GetVolatileState())->SetElectionDue(now);
    leader->ProcessTimeout(now);
    ASSERT_TRUE(leader->CurrentStateName() == EState::CANDIDATE);
    auto grantPreVote = [&](uint32_t voter, const std::shared_ptr<TEndpoint>& endpoint) {
        const auto request = std::find_if(endpoint->Messages.rbegin(), endpoint->Messages.rend(), [](const auto& item) {
            return item->Type == uint32_t(EMessageType::PRE_VOTE_REQUEST);
        });
        ASSERT_TRUE(request != endpoint->Messages.rend());
        const auto preVote = request->Cast<TPreVoteRequest>();
        leader->Process(now,
            NewHoldedMessage(TMessageEx{.Src = voter, .Dst = 4, .Term = preVote->Term,
                    .Seqno = preVote->Seqno},
                TPreVoteResponse{.ProspectiveTerm = preVote->ProspectiveTerm, .VoteGranted = 1}));
    };
    grantPreVote(1, toOne);
    grantPreVote(3, toThree); // Together with self 4, this forms both joint pre-vote majorities.
    leader->ProcessTimeout(now); // Pre-vote quorum starts the durable election term.
    auto grantVote = [&](uint32_t voter, const std::shared_ptr<TEndpoint>& endpoint) {
        const auto request = std::find_if(endpoint->Messages.rbegin(), endpoint->Messages.rend(), [](const auto& item) {
            return item->Type == uint32_t(EMessageType::REQUEST_VOTE_REQUEST);
        });
        ASSERT_TRUE(request != endpoint->Messages.rend());
        const auto ex = request->Cast<TMessageEx>();
        leader->Process(now + std::chrono::milliseconds(1),
            NewHoldedMessage(TMessageEx{.Src = voter, .Dst = 4, .Term = ex->Term, .Seqno = ex->Seqno},
                TRequestVoteResponse{.VoteGranted = 1}));
    };
    grantVote(1, toOne);
    grantVote(3, toThree); // Together with self 4, this forms both joint majorities.
    now += std::chrono::milliseconds(2);
    leader->ProcessTimeout(now);
    ASSERT_TRUE(leader->CurrentStateName() == EState::LEADER);

    // The replication requests must carry the prior-term joint record. The
    // old-config peer also answers a probe without it, so there may be more
    // than one request.
    ASSERT_TRUE(replayedJoint);
    ASSERT_EQ(appendPrevIndex, 0);
    ASSERT_EQ(appendTerm, 3);
    ASSERT_EQ(appendPayloadSize, appendEntryCount);
    ASSERT_EQ(appendLeaderCommit & ~TAppendEntriesRequest::JointElectionFenceLeader, 1);
    ASSERT_TRUE(appendLeaderCommit & TAppendEntriesRequest::JointElectionFenceLeader);
    ASSERT_EQ(appendLeaderId, 4);
    ASSERT_EQ(forwardedConfigurationTerm, 2);
    ASSERT_TRUE(appendEntryCount >= 1);
    ASSERT_TRUE(followerReplies >= 1);
    ASSERT_TRUE(followerState->LastLogIndex >= jointIndex);
    ASSERT_TRUE(follower.IsVoter(4));
    ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));
    ASSERT_EQ(followerState->CurrentTerm, leaderState->CurrentTerm);
    ASSERT_EQ(followerState->CommitIndex, jointIndex);
    ASSERT_TRUE(leader->GetVolatileState()->MatchIndex.at(2) >= jointIndex);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, new_stable_leader_replays_transition_to_lagging_joiner) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-stable-election-replay-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> active{3, 4, 5};
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, original, active};
    const TConfigurationRecord stable{EConfigurationPhase::Stable, 3, 1, 2, original, active};

    auto leaderState = std::make_shared<TDurableState>((dir / "leader").string(), 4);
    leaderState->BindVoters(original);
    leaderState->CurrentTerm = 3;
    leaderState->Append(EncodeConfigurationEntry(joint));
    leaderState->Append(EncodeConfigurationEntry(stable));
    leaderState->CommitIndex = 2;
    leaderState->Commit();
    auto toThree = std::make_shared<TEndpoint>();
    auto toFive = std::make_shared<TEndpoint>();
    auto leader = std::make_shared<TRaft>(leaderState, 4, TNodeDict{{3, toThree}, {5, toFive}});

    auto followerState = std::make_shared<TDurableState>((dir / "follower").string(), 5);
    followerState->BindVoters(original);
    followerState->CurrentTerm = 3;
    auto followerToOne = std::make_shared<TEndpoint>();
    auto followerToTwo = std::make_shared<TEndpoint>();
    auto followerToThree = std::make_shared<TEndpoint>();
    auto followerToLeader = std::make_shared<TEndpoint>();
    TRaft follower(followerState, 5,
        {{1, followerToOne}, {2, followerToTwo}, {3, followerToThree}}, {5});
    follower.RegisterPeerTarget(4, followerToLeader);

    ITimeSource::Time now = ITimeSource::Time{} + std::chrono::seconds(30);
    bool replayedJoint = false;
    bool replayedStable = false;
    toFive->Route = [&](auto message) {
        if (message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
            const auto append = message.template Cast<TAppendEntriesRequest>();
            for (uint32_t i = 0; i < append.PayloadSize; ++i) {
                const auto entry = append.Payload[i].template Cast<TLogEntry>();
                if (!(entry->Flags & TLogEntry::EConfiguration)) continue;
                const auto record = DecodeConfigurationEntry(entry);
                replayedJoint = replayedJoint || record.Phase == EConfigurationPhase::Joint;
                replayedStable = replayedStable || record.Phase == EConfigurationPhase::Stable;
            }
        }
        follower.Process(now, std::move(message));
    };
    followerToLeader->Route = [&](auto message) { leader->Process(now, std::move(message)); };

    const_cast<TVolatileState*>(leader->GetVolatileState())->SetElectionDue(now);
    leader->ProcessTimeout(now);
    ASSERT_TRUE(leader->CurrentStateName() == EState::CANDIDATE);
    const auto preVoteRequest = std::find_if(toThree->Messages.rbegin(), toThree->Messages.rend(), [](const auto& item) {
        return item->Type == uint32_t(EMessageType::PRE_VOTE_REQUEST);
    });
    ASSERT_TRUE(preVoteRequest != toThree->Messages.rend());
    const auto preVoteHeader = preVoteRequest->Cast<TPreVoteRequest>();
    leader->Process(now, NewHoldedMessage(
        TMessageEx{.Src = 3, .Dst = 4, .Term = preVoteHeader->Term, .Seqno = preVoteHeader->Seqno},
        TPreVoteResponse{.ProspectiveTerm = preVoteHeader->ProspectiveTerm, .VoteGranted = 1}));
    leader->ProcessTimeout(now); // The stable set's quorum starts the durable election term.
    const auto voteRequest = std::find_if(toThree->Messages.rbegin(), toThree->Messages.rend(), [](const auto& item) {
        return item->Type == uint32_t(EMessageType::REQUEST_VOTE_REQUEST);
    });
    ASSERT_TRUE(voteRequest != toThree->Messages.rend());
    const auto voteHeader = voteRequest->Cast<TMessageEx>();
    leader->Process(now + std::chrono::milliseconds(1),
        NewHoldedMessage(TMessageEx{.Src = 3, .Dst = 4, .Term = voteHeader->Term,
            .Seqno = voteHeader->Seqno}, TRequestVoteResponse{.VoteGranted = 1}));
    now += std::chrono::milliseconds(2);
    leader->ProcessTimeout(now);
    ASSERT_TRUE(leader->CurrentStateName() == EState::LEADER);

    // The stable-only cursor must include its retained predecessor joint entry,
    // otherwise this staged learner cannot recognize the new-side leader. The
    // bounded append batch sends the stable successor in a later round.
    ASSERT_TRUE(replayedJoint);
    ASSERT_FALSE(replayedStable);
    now += std::chrono::seconds(1);
    leader->ProcessTimeout(now);
    ASSERT_TRUE(replayedStable);
    ASSERT_TRUE(follower.IsVoter(5));
    ASSERT_TRUE(follower.GetVoterIds() == active);
    ASSERT_EQ(followerState->CurrentTerm, leaderState->CurrentTerm);
    ASSERT_EQ(followerState->CommitIndex, 2);
    ASSERT_TRUE(leader->GetVolatileState()->MatchIndex.at(5) >= 2);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, runtime_peer_provisioning_commits_joint_membership_across_replicas) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-runtime-joint-provisioning-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto leaderToJoining = std::make_shared<TEndpoint>();
        auto leaderToFollower = std::make_shared<TEndpoint>();
        auto followerToLeader = std::make_shared<TEndpoint>();
        auto followerToJoining = std::make_shared<TEndpoint>();
        auto joiningToLeader = std::make_shared<TEndpoint>();
        auto joiningToFollower = std::make_shared<TEndpoint>();

        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto followerState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto joiningState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, leaderToJoining}, {3, leaderToFollower}}, {2});
        TRaft follower(followerState, 3, {{1, followerToLeader}});
        TRaft joining(joiningState, 2, {{1, joiningToLeader}, {3, joiningToFollower}}, {2});
        leader.SetLocalApplicationSnapshotInstallSupport(true);
        follower.SetLocalApplicationSnapshotInstallSupport(true);
        joining.SetLocalApplicationSnapshotInstallSupport(true);

        ITimeSource::Time rpcNow{};
        auto routeLeaderToJoining = [&](auto message) { joining.Process(rpcNow, std::move(message)); };
        leaderToFollower->Route = [&](auto message) { follower.Process(rpcNow, std::move(message)); };
        followerToLeader->Route = [&](auto message) { leader.Process(rpcNow, std::move(message)); };
        followerToJoining->Route = [&](auto message) { joining.Process(rpcNow, std::move(message)); };
        joiningToLeader->Route = [&](auto message) { leader.Process(rpcNow, std::move(message)); };
        joiningToFollower->Route = [&](auto message) { follower.Process(rpcNow, std::move(message)); };

        const auto initialVoters = follower.GetVoterIds();
        follower.RegisterPeerTarget(2, followerToJoining);
        ASSERT_TRUE(follower.GetVoterIds() == initialVoters);
        ASSERT_TRUE(follower.GetLearnerIds() == (std::vector<uint32_t>{2}));
        ASSERT_EQ(follower.GetNpeers(), 2);

        const auto start = ITimeSource::Time{};
        auto timeout = [&](std::chrono::seconds offset) {
            rpcNow = start + offset;
            leader.ProcessTimeout(rpcNow);
        };
        rpcNow = start + std::chrono::seconds(20);
        leader.ProcessTimeout(rpcNow); // Start pre-vote for old voters {1, 3}.
        leader.ProcessTimeout(rpcNow); // Pre-vote quorum starts the durable election.
        leader.ProcessTimeout(rpcNow); // Process the synchronous vote and become leader.
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        const auto beforeLearnerAck = leader.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(beforeLearnerAck.IsLeader);
        ASSERT_TRUE(beforeLearnerAck.AddedVotersWithoutCommitAck == (std::vector<uint32_t>{2}));
        ASSERT_FALSE(beforeLearnerAck.Ready());
        leaderToJoining->Route = routeLeaderToJoining;
        timeout(std::chrono::seconds(30)); // Replicate and commit the current-term leader entry.
        timeout(std::chrono::seconds(40)); // The joining learner acknowledges the commit boundary.
        ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(2));

        const auto ready = leader.CheckJointConfigurationReadiness({1, 2, 3});
        ASSERT_TRUE(ready.Ready());
        ASSERT_TRUE(ready.HasLogCapacity);
        ASSERT_TRUE(ready.MissingPeerTargets.empty());
        ASSERT_TRUE(ready.AddedVotersWithoutCommitAck.empty());
        ASSERT_TRUE(ready.AddedVotersWithoutSnapshotInstallSupport.empty());

        const auto jointIndex = leader.ProposeJointConfiguration({1, 2, 3});
        timeout(std::chrono::seconds(50));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, jointIndex);
        ASSERT_TRUE(follower.IsVoter(2));
        ASSERT_TRUE(joining.IsVoter(2));
        ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_TRUE(joining.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));

        timeout(std::chrono::seconds(60)); // Propagate the committed joint watermark.
        ASSERT_EQ(followerState->CommitIndex, jointIndex);
        ASSERT_EQ(joiningState->CommitIndex, jointIndex);
        const auto stableIndex = leader.FinalizeConfiguration();
        timeout(std::chrono::seconds(70));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, stableIndex);
        timeout(std::chrono::seconds(80));
        ASSERT_EQ(followerState->CommitIndex, stableIndex);
        ASSERT_EQ(joiningState->CommitIndex, stableIndex);
        for (const auto* raft : {&leader, &follower, &joining})
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}

// A leader under steady writes stays ready to add a voter. A leader does not
// send a new commit index on its own: the next AppendEntries carries it, so
// under a client entry before every heartbeat each acknowledgement trails the
// leader's commit index by one entry. Readiness asks for a boundary that
// writes do not move (LearnerPromotionBoundary), so it holds throughout; it
// used to require the current commit index and was never met.
TEST(Configuration, learner_promotion_ready_under_steady_writes) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-steady-write-readiness-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        // Queued delivery, as on a network: nothing is processed inside Send.
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, to](auto message) { queue.emplace_back(to, std::move(message)); };
            return result;
        };
        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto followerState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto joiningState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, endpoint(2)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        TRaft follower(followerState, 3, {{1, endpoint(1)}}, {}, CoarseClockLimits());
        TRaft joining(joiningState, 2, {{1, endpoint(1)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        leader.SetLocalApplicationSnapshotInstallSupport(true);
        follower.SetLocalApplicationSnapshotInstallSupport(true);
        joining.SetLocalApplicationSnapshotInstallSupport(true);
        follower.RegisterPeerTarget(2, endpoint(2));

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                (to == 1 ? leader : to == 2 ? joining : follower).Process(now, std::move(message));
            }
        };
        auto heartbeat = [&](std::chrono::milliseconds at) {
            now = ITimeSource::Time{} + at;
            leader.ProcessTimeout(now);
            deliverAll();
        };
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        for (int i = 0; i < 3; ++i) { leader.ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        heartbeat(std::chrono::seconds(30));
        heartbeat(std::chrono::seconds(40));
        ASSERT_TRUE(leader.CheckJointConfigurationReadiness({1, 2, 3}).Ready());

        // A client entry arrives before every heartbeat, which replicates it
        // with the previous commit index; the answers commit it.
        for (int round = 0; round < 20; ++round) {
            auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + sizeof(uint64_t));
            const uint64_t operation = round + 1;
            memcpy(entry->Data, &operation, sizeof(operation));
            leader.Append(std::move(entry));
            heartbeat(std::chrono::seconds(50 + round));
            const auto& volatileState = *leader.GetVolatileState();
            ASSERT_EQ(volatileState.CommitIndex, leaderState->LastLogIndex);
            ASSERT_EQ(volatileState.MatchIndex.at(2), leaderState->LastLogIndex);
            ASSERT_EQ(volatileState.CommitAckIndex.at(2), volatileState.CommitIndex - 1);
            ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(2));
            ASSERT_TRUE(leader.CheckJointConfigurationReadiness({1, 2, 3}).Ready());
        }
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
// Under steady writes a transfer target never holds the leader's complete
// log, so the leader drains (Raft dissertation 3.10): it refuses client writes
// until the target catches up, then hands over. A target that does not catch
// up within an election timeout ends the drain and writes resume.
TEST(Configuration, transfer_drains_writes_until_target_catches_up) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-transfer-drain-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        bool targetReachable = true;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, &targetReachable, to](auto message) {
                if (to == 2 && !targetReachable) return;
                queue.emplace_back(to, std::move(message));
            };
            return result;
        };
        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto followerState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto targetState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, endpoint(2)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        TRaft follower(followerState, 3, {{1, endpoint(1)}}, {}, CoarseClockLimits());
        TRaft target(targetState, 2, {{1, endpoint(1)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        for (auto* raft : {&leader, &follower, &target}) raft->SetLocalApplicationSnapshotInstallSupport(true);
        follower.RegisterPeerTarget(2, endpoint(2));

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                if (to == 2 && !targetReachable) continue;
                (to == 1 ? leader : to == 2 ? target : follower).Process(now, std::move(message));
            }
        };
        auto tick = [&](std::chrono::milliseconds at) {
            now = ITimeSource::Time{} + at;
            leader.ProcessTimeout(now);
            deliverAll();
        };
        auto write = [&](uint64_t operation) {
            auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + sizeof(uint64_t));
            memcpy(entry->Data, &operation, sizeof(operation));
            return leader.Append(std::move(entry));
        };
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        for (int i = 0; i < 3; ++i) { leader.ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        tick(std::chrono::seconds(30));
        tick(std::chrono::seconds(40));
        // Leave the old leader out of the new set, so it must transfer.
        const auto jointIndex = leader.ProposeJointConfiguration({2, 3});
        tick(std::chrono::seconds(41));
        tick(std::chrono::seconds(42));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, jointIndex);

        // An unreachable target: the drain refuses writes, then ends.
        targetReachable = false;
        (void)write(1);
        tick(std::chrono::seconds(43));
        leader.TransferLeadership(2, now);
        ASSERT_TRUE(leader.IsDrainingForTransfer());
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        bool refused = false;
        try { (void)write(2); } catch (const TLeadershipTransferInProgress&) { refused = true; }
        ASSERT_TRUE(refused);
        leader.TransferLeadership(2, now);  // Waiting already: nothing changes.
        ASSERT_TRUE(leader.IsDrainingForTransfer());
        tick(std::chrono::seconds(43) + TTimeout::Election);
        ASSERT_FALSE(leader.IsDrainingForTransfer());
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        targetReachable = true;
        tick(std::chrono::seconds(50));
        (void)write(3);

        // Steady writes: one before every heartbeat, so the target is always
        // one entry behind when the transfer is asked for.
        for (int round = 0; round < 5; ++round) {
            (void)write(10 + round);
            tick(std::chrono::seconds(51 + round));
        }
        (void)write(20);
        ASSERT_TRUE(leader.GetVolatileState()->MatchIndex.at(2) < leaderState->LastLogIndex);
        leader.TransferLeadership(2, now);
        ASSERT_TRUE(leader.IsDrainingForTransfer());
        refused = false;
        try { (void)write(21); } catch (const TLeadershipTransferInProgress&) { refused = true; }
        ASSERT_TRUE(refused);
        const auto lastIndex = leaderState->LastLogIndex;
        for (int round = 1; round <= 10 && leader.CurrentStateName() == EState::LEADER; ++round)
            tick(std::chrono::seconds(55) + std::chrono::milliseconds(200 * round));
        ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
        ASSERT_FALSE(leader.IsDrainingForTransfer());
        // The target campaigns on TimeoutNow and counts its votes on its timer.
        for (int i = 0; i < 3 && target.CurrentStateName() != EState::LEADER; ++i) {
            target.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(target.CurrentStateName() == EState::LEADER);
        ASSERT_TRUE(targetState->LastLogIndex >= lastIndex);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
namespace {

// Voters 1 and 3 and learner 2 with TLogLimits::LeaderLease, on durable
// state as transfers need; node 1 leads and has replicated everything.
struct TLeaseTransferCluster {
    std::filesystem::path Dir;
    std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> Queue;
    std::unique_ptr<TRaft> Leader, Voter, Learner;
    ITimeSource::Time Now = ITimeSource::Time{} + std::chrono::seconds(20);

    explicit TLeaseTransferCluster(const std::string& name)
        : Dir(std::filesystem::temp_directory_path() / (name + "-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count())))
    {
        std::filesystem::create_directory(Dir);
        auto endpoint = [this](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [this, to](auto message) { Queue.emplace_back(to, std::move(message)); };
            return result;
        };
        auto limits = CoarseClockLimits();
        limits.LeaderLease = true;
        auto state = [&](uint32_t id) { return std::make_shared<TDurableState>((Dir / "raft").string(), id); };
        Leader = std::make_unique<TRaft>(state(1), 1u, TNodeDict{{2, endpoint(2)}, {3, endpoint(3)}},
            std::vector<uint32_t>{2}, limits);
        Voter = std::make_unique<TRaft>(state(3), 3u, TNodeDict{{1, endpoint(1)}, {2, endpoint(2)}},
            std::vector<uint32_t>{2}, limits);
        Learner = std::make_unique<TRaft>(state(2), 2u, TNodeDict{{1, endpoint(1)}, {3, endpoint(3)}},
            std::vector<uint32_t>{2}, limits);
        for (auto* raft : {Leader.get(), Voter.get(), Learner.get()})
            raft->SetLocalApplicationSnapshotInstallSupport(true);
        // The voter refuses pre-votes for an election timeout after it starts.
        for (int i = 0; i < 3; ++i) { Leader->ProcessTimeout(Now); DeliverAll(); }
        Now += 2 * TTimeout::Election;
        for (int i = 0; i < 3; ++i) { Leader->ProcessTimeout(Now); DeliverAll(); }
        Tick(Now + std::chrono::seconds(1));
        Tick(Now + std::chrono::seconds(1));
    }

    ~TLeaseTransferCluster() {
        Leader.reset(); Voter.reset(); Learner.reset();
        std::error_code ignored;
        std::filesystem::remove_all(Dir, ignored);
    }

    void DeliverAll() {
        while (!Queue.empty()) {
            auto [to, message] = std::move(Queue.front());
            Queue.pop_front();
            (to == 1 ? *Leader : to == 2 ? *Learner : *Voter).Process(Now, std::move(message));
        }
    }

    void Tick(ITimeSource::Time at) {
        Now = at;
        Leader->ProcessTimeout(Now);
        DeliverAll();
    }
};

} // namespace

// A transfer target campaigns at once, without the pre-votes a reported lease
// relies on, so the leader hands over only once that lease has expired.
TEST(Configuration, leader_lease_delays_transfer_until_reported_lease_expires) {
#ifdef __linux__
    TLeaseTransferCluster cluster("miniraft-lease-transfer");
    auto& leader = *cluster.Leader;
    ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
    const auto lease = leader.IssueLeaderLease(cluster.Now);
    ASSERT_GT(lease.count(), 0);
    const auto start = cluster.Now;

    leader.TransferLeadership(3, start);
    ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
    ASSERT_TRUE(leader.IsDrainingForTransfer());
    ASSERT_EQ(leader.IssueLeaderLease(start), std::chrono::milliseconds::zero());

    cluster.Tick(start + lease - std::chrono::milliseconds(1));
    ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
    cluster.Tick(start + lease);
    ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
    for (int i = 0; i < 3 && cluster.Voter->CurrentStateName() != EState::LEADER; ++i) {
        cluster.Voter->ProcessTimeout(cluster.Now);
        cluster.DeliverAll();
    }
    ASSERT_TRUE(cluster.Voter->CurrentStateName() == EState::LEADER);
#endif
}

// With no lease reported, a transfer to a caught-up voter is immediate.
TEST(Configuration, leader_lease_transfer_without_reported_lease_is_immediate) {
#ifdef __linux__
    TLeaseTransferCluster cluster("miniraft-lease-transfer-immediate");
    auto& leader = *cluster.Leader;
    ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
    leader.TransferLeadership(3, cluster.Now);
    ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
#endif
}

// Leadership can move between any voters of a committed stable
// configuration, not only away from a leader that a joint change removes.
// Under steady writes it drains first, as for removal; learners and the
// leader itself are not targets.
TEST(Configuration, transfer_between_voters_of_stable_configuration) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-stable-transfer-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, to](auto message) { queue.emplace_back(to, std::move(message)); };
            return result;
        };
        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto voterState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto learnerState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, endpoint(2)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        TRaft voter(voterState, 3, {{1, endpoint(1)}, {2, endpoint(2)}}, {2}, CoarseClockLimits());
        TRaft learner(learnerState, 2, {{1, endpoint(1)}, {3, endpoint(3)}}, {2}, CoarseClockLimits());
        for (auto* raft : {&leader, &voter, &learner}) raft->SetLocalApplicationSnapshotInstallSupport(true);

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                (to == 1 ? leader : to == 2 ? learner : voter).Process(now, std::move(message));
            }
        };
        auto tick = [&](std::chrono::milliseconds at) {
            now = ITimeSource::Time{} + at;
            leader.ProcessTimeout(now);
            deliverAll();
        };
        auto write = [&](uint64_t operation) {
            auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + sizeof(uint64_t));
            memcpy(entry->Data, &operation, sizeof(operation));
            return leader.Append(std::move(entry));
        };
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        for (int i = 0; i < 3; ++i) { leader.ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1, 3}));
        tick(std::chrono::seconds(30));
        tick(std::chrono::seconds(40));

        Reject([&] { leader.TransferLeadership(2, now); });  // A learner.
        Reject([&] { leader.TransferLeadership(1, now); });  // Itself.
        ASSERT_FALSE(leader.IsDrainingForTransfer());

        for (int round = 0; round < 5; ++round) {
            (void)write(round + 1);
            tick(std::chrono::seconds(41 + round));
        }
        (void)write(10);
        leader.TransferLeadership(3, now);
        ASSERT_TRUE(leader.IsDrainingForTransfer());
        const auto lastIndex = leaderState->LastLogIndex;
        for (int round = 1; round <= 10 && leader.CurrentStateName() == EState::LEADER; ++round)
            tick(std::chrono::seconds(45) + std::chrono::milliseconds(200 * round));
        ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
        for (int i = 0; i < 3 && voter.CurrentStateName() != EState::LEADER; ++i) {
            voter.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(voter.CurrentStateName() == EState::LEADER);
        ASSERT_TRUE(voterState->CurrentTerm > leaderState->CurrentTerm - 1);
        ASSERT_TRUE(voterState->LastLogIndex >= lastIndex);

        // The new leader replicates to the old one, which follows it.
        now += std::chrono::seconds(1);
        voter.ProcessTimeout(now);
        deliverAll();
        ASSERT_EQ(leader.GetLeaderId(), 3);
        ASSERT_EQ(leaderState->CurrentTerm, voterState->CurrentTerm);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
// Election priority, as in NuRaft: a leader yields to a reachable voter of
// higher priority, never to a learner or an unreachable voter, and that voter
// does not yield on, since leadership moves only to higher priorities.
TEST(Configuration, leader_yields_to_higher_priority_voter) {
#ifdef __linux__
    {
        TRaft::TLogLimits invalid;
        invalid.ElectionPriority = {{2, 0}};
        Reject([&] { invalid.ValidateTiming(); });
    }
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-priority-yield-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        bool voterReachable = false;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, &voterReachable, to](auto message) {
                if (to == 3 && !voterReachable) return;
                queue.emplace_back(to, std::move(message));
            };
            return result;
        };
        auto limits = CoarseClockLimits(); // The voter stays unreachable longer than the default expiration.
        limits.ElectionPriority = {{3, 5}, {2, 9}};  // 2 is a learner.
        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto voterState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto learnerState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, endpoint(2)}, {3, endpoint(3)}}, {2}, limits);
        TRaft voter(voterState, 3, {{1, endpoint(1)}, {2, endpoint(2)}}, {2}, limits);
        TRaft learner(learnerState, 2, {{1, endpoint(1)}, {3, endpoint(3)}}, {2}, limits);
        for (auto* raft : {&leader, &voter, &learner}) raft->SetLocalApplicationSnapshotInstallSupport(true);

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                if (to == 3 && !voterReachable) continue;
                (to == 1 ? leader : to == 2 ? learner : voter).Process(now, std::move(message));
            }
        };
        // Node 1 wins while node 3 is unreachable: it needs 3's vote, so let
        // 3 vote, then cut it off again.
        voterReachable = true;
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        for (int i = 0; i < 3; ++i) { leader.ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        voterReachable = false;

        // Unreachable for two yield attempts (one per election timeout),
        // shorter than the leadership expiration: no yield.
        for (int i = 1; i <= 24; ++i) {
            now += std::chrono::milliseconds(500);
            leader.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        ASSERT_FALSE(leader.IsDrainingForTransfer());

        // Reachable: the leader yields to 3 within a few election timeouts.
        voterReachable = true;
        for (int i = 1; i <= 80 && leader.CurrentStateName() == EState::LEADER; ++i) {
            now += std::chrono::milliseconds(500);
            leader.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
        for (int i = 0; i < 3 && voter.CurrentStateName() != EState::LEADER; ++i) {
            voter.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(voter.CurrentStateName() == EState::LEADER);
        ASSERT_TRUE(learner.CurrentStateName() != EState::LEADER);

        // Node 3 has the highest voter priority: it keeps leading.
        const auto term = voterState->CurrentTerm;
        for (int i = 1; i <= 60; ++i) {
            now += std::chrono::milliseconds(500);
            voter.ProcessTimeout(now);
            leader.ProcessTimeout(now);
            deliverAll();
        }
        ASSERT_TRUE(voter.CurrentStateName() == EState::LEADER);
        ASSERT_EQ(voterState->CurrentTerm, term);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
// A membership target entry round-trips, rejects corruption and invalid
// targets, and is never a plain application entry.
TEST(Configuration, membership_target_entry_encoding) {
    TMembershipTarget target;
    target.Voters = {1, 2, 4};
    target.Endpoints = {{4, "10.0.0.4:7004"}};
    target.Retire = {3};
    auto entry = EncodeMembershipTargetLogEntry(target, 7);
    ASSERT_EQ(entry->Flags, TLogEntry::EMembershipTarget);
    ASSERT_EQ(entry->Term, 7);
    ASSERT_TRUE(DecodeMembershipTargetLogEntry(entry) == target);

    auto corrupted = EncodeMembershipTargetLogEntry(target, 7);
    corrupted->Data[6] ^= 1;
    Reject([&] { (void)DecodeMembershipTargetLogEntry(corrupted); });
    auto plain = EncodeMembershipTargetLogEntry(target, 7);
    plain->Flags = TLogEntry::ENone;
    Reject([&] { (void)DecodeMembershipTargetLogEntry(plain); });

    // A compare-and-set expectation switches to version 2; without one the
    // bytes stay version 1.
    ASSERT_EQ(uint8_t(EncodeMembershipTarget(target)[0]), 1);
    auto expecting = target;
    expecting.ExpectedConfigurationIndex = 0;
    const auto expectingBytes = EncodeMembershipTarget(expecting);
    ASSERT_EQ(uint8_t(expectingBytes[0]), 2);
    ASSERT_TRUE(DecodeMembershipTarget(expectingBytes) == expecting);

    const auto saved = EncodeCommittedMembershipTarget(42, target);
    ASSERT_TRUE(DecodeCommittedMembershipTarget(saved) == std::make_pair(uint64_t(42), target));
    auto damaged = saved;
    damaged.back() ^= 1;
    Reject([&] { (void)DecodeCommittedMembershipTarget(damaged); });
    Reject([&] { (void)DecodeCommittedMembershipTarget("MRFTMT02" + saved.substr(8)); });

    for (auto invalid : {TMembershipTarget{}, TMembershipTarget{{2, 1}, {}, {}},
            TMembershipTarget{{1, 2}, {}, {2}}, TMembershipTarget{{1}, {{2, ""}}, {}},
            TMembershipTarget{{1}, {{2, std::string(257, 'a')}}, {}},
            TMembershipTarget{{1}, {{3, "a"}, {2, "b"}}, {}}})
        Reject([&] { ValidateMembershipTarget(invalid); });
}

// A leader proposes a membership target only once every member advertised
// support this term, and only for voters it knows or that come with an
// endpoint. The committed target reaches every replica, and the library
// reconciler drives the cluster to it: here, learner 2 becomes a voter.
TEST(Configuration, committed_membership_target_is_reconciled) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-membership-target-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, to](auto message) { queue.emplace_back(to, std::move(message)); };
            return result;
        };
        auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        auto voterState = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        auto learnerState = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        TRaft leader(leaderState, 1, {{2, endpoint(2)}, {3, endpoint(3)}}, {2});
        TRaft voter(voterState, 3, {{1, endpoint(1)}, {2, endpoint(2)}}, {2});
        TRaft learner(learnerState, 2, {{1, endpoint(1)}, {3, endpoint(3)}}, {2});
        for (auto* raft : {&leader, &voter, &learner}) raft->SetLocalApplicationSnapshotInstallSupport(true);

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                (to == 1 ? leader : to == 2 ? learner : voter).Process(now, std::move(message));
            }
        };
        auto tick = [&] {
            now += std::chrono::milliseconds(500);
            leader.ProcessTimeout(now);
            deliverAll();
        };
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        ASSERT_FALSE(leader.CanAppendMembershipTargets());
        for (int i = 0; i < 3; ++i) { leader.ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        TMembershipTarget target;
        target.Voters = {1, 2, 3};
        for (int i = 0; i < 4; ++i) tick();
        ASSERT_TRUE(leader.CanAppendMembershipTargets());
        // A member that answered this term without support blocks the entry
        // until it answers with support; one not heard from does not block.
        auto* volatileState = const_cast<TVolatileState*>(leader.GetVolatileState());
        volatileState->PeerCapabilities[2].MembershipTargets = false;
        ASSERT_FALSE(leader.CanAppendMembershipTargets());
        Reject([&] { leader.ProposeMembershipTarget(target); });
        volatileState->PeerCapabilities.erase(2);
        ASSERT_TRUE(leader.CanAppendMembershipTargets());
        for (int i = 0; i < 4; ++i) tick();
        ASSERT_TRUE(leader.CanAppendMembershipTargets());

        Reject([&] { leader.ProposeMembershipTarget(TMembershipTarget{{1, 2, 3, 9}, {}, {}}); });
        Reject([&] { voter.ProposeMembershipTarget(target); });  // Not the leader.
        const auto index = leader.ProposeMembershipTarget(target);
        // The follower learns the commit index with the next heartbeat.
        for (int i = 0; i < 8; ++i) tick();
        const auto onLeader = leader.GetCommittedMembershipTarget();
        ASSERT_TRUE(onLeader && onLeader->first == index && onLeader->second == target);
        const auto onVoter = voter.GetCommittedMembershipTarget();
        ASSERT_TRUE(onVoter && onVoter->first == index && onVoter->second == target);

        // The reconciler proposes the joint configuration, finalizes it, and
        // reports the target active.
        std::string status;
        for (int i = 0; i < 40 && status != "voters 1,2,3 active"; ++i) {
            status = ReconcileMembershipStep(leader, onLeader->second.Voters, now);
            tick();
        }
        ASSERT_STREQ(status.c_str(), "voters 1,2,3 active");
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_TRUE(learner.IsVoter(2));
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
// Membership admin requests through the request processor: the leader
// proposes an encoded target and answers with its index once it commits;
// invalid targets and unknown voters are refused with a reason; a status
// request is answered by any node.
TEST(Configuration, membership_requests_through_request_processor) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-membership-request-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
        auto endpoint = [&](uint32_t to) {
            auto result = std::make_shared<TEndpoint>();
            result->Route = [&queue, to](auto message) { queue.emplace_back(to, std::move(message)); };
            return result;
        };
        TNodeDict leaderPeers{{2, endpoint(2)}, {3, endpoint(3)}};
        TNodeDict voterPeers{{1, endpoint(1)}, {2, endpoint(2)}};
        TNodeDict learnerPeers{{1, endpoint(1)}, {3, endpoint(3)}};
        auto leader = std::make_shared<TRaft>(std::make_shared<TDurableState>((dir / "raft").string(), 1), 1, leaderPeers,
            std::vector<uint32_t>{2});
        auto voter = std::make_shared<TRaft>(std::make_shared<TDurableState>((dir / "raft").string(), 3), 3, voterPeers,
            std::vector<uint32_t>{2});
        auto learner = std::make_shared<TRaft>(std::make_shared<TDurableState>((dir / "raft").string(), 2), 2, learnerPeers,
            std::vector<uint32_t>{2});
        auto leaderApp = std::make_shared<TSnapshotRsm>();
        auto voterApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor leaderProcessor(leader, leaderApp, leaderPeers);
        TRequestProcessor voterProcessor(voter, voterApp, voterPeers);
        for (auto* raft : {leader.get(), voter.get(), learner.get()}) raft->SetLocalApplicationSnapshotInstallSupport(true);

        ITimeSource::Time now{};
        auto deliverAll = [&] {
            while (!queue.empty()) {
                auto [to, message] = std::move(queue.front());
                queue.pop_front();
                (to == 1 ? *leader : to == 2 ? *learner : *voter).Process(now, std::move(message));
            }
        };
        auto tick = [&] {
            now += std::chrono::milliseconds(500);
            leader->ProcessTimeout(now);
            deliverAll();
            leaderProcessor.ProcessCommitted(); leaderProcessor.ProcessWaiting();
            voterProcessor.ProcessCommitted(); voterProcessor.ProcessWaiting();
        };
        now = ITimeSource::Time{} + std::chrono::seconds(20);
        for (int i = 0; i < 3; ++i) { leader->ProcessTimeout(now); deliverAll(); }
        ASSERT_TRUE(leader->CurrentStateName() == EState::LEADER);
        for (int i = 0; i < 4; ++i) tick();

        std::vector<TMessageHolder<TCommandResponse>> replies;
        auto client = std::make_shared<TEndpoint>();
        client->Route = [&](auto message) { replies.push_back(message.template Cast<TCommandResponse>()); };
        auto request = [&](TRequestProcessor& processor, uint32_t flags, const std::string& data, uint32_t cookie) {
            auto command = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + data.size());
            command->Flags = flags;
            command->Cookie = cookie;
            memcpy(command->Data, data.data(), data.size());
            processor.OnCommandRequest(std::move(command), client);
        };
        auto text = [](const TMessageHolder<TCommandResponse>& reply) {
            return std::string(reply->Data, reply->Len - sizeof(TCommandResponse));
        };

        // Refused at once, with a reason: an unknown voter, a corrupt target.
        request(leaderProcessor, TCommandRequest::EMembership,
            EncodeMembershipTarget(TMembershipTarget{{1, 2, 9}, {}, {}}), 1);
        ASSERT_EQ(replies.size(), 1);
        ASSERT_EQ(replies.back()->Cookie, 1);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
        ASSERT_TRUE(text(replies.back()).find("9") != std::string::npos);
        auto corrupt = EncodeMembershipTarget(TMembershipTarget{{1, 2, 3}, {}, {}});
        corrupt[5] ^= 1;
        request(leaderProcessor, TCommandRequest::EMembership, corrupt, 2);
        ASSERT_EQ(replies.size(), 2);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
        Reject([&] { request(leaderProcessor, TCommandRequest::EMembership | TCommandRequest::EWrite, "", 3); });

        // A member re-probed after a rejected snapshot makes the refusal
        // transient (failed, so kv --admin retries); one that answered without
        // support keeps it definite. The probe's answer lets a retry through.
        {
            auto* volatileState = const_cast<TVolatileState*>(leader->GetVolatileState());
            const auto term = leader->GetState()->CurrentTerm;
            ASSERT_TRUE(volatileState->PeerCapabilities.at(3).MembershipTargets);
            const auto target = EncodeMembershipTarget(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:1"}}, {}});
            volatileState->PeerCapabilities[3] = {.Term = term, .Refreshing = true};
            request(leaderProcessor, TCommandRequest::EMembership, target, 4);
            ASSERT_EQ(replies.size(), 3);
            ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Failed);
            ASSERT_TRUE(text(replies.back()).find("re-probed") != std::string::npos);
            volatileState->PeerCapabilities[3] = {.Term = term};
            request(leaderProcessor, TCommandRequest::EMembership, target, 5);
            ASSERT_EQ(replies.size(), 4);
            ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
            ASSERT_TRUE(text(replies.back()).find("support from every member") != std::string::npos);
            volatileState->PeerCapabilities[3] = {.Term = term, .Refreshing = true};
            for (int i = 0; i < 2; ++i) tick();  // The next AppendEntries response re-advertises.
            ASSERT_FALSE(volatileState->PeerCapabilities.at(3).Refreshing);
            ASSERT_TRUE(volatileState->PeerCapabilities.at(3).MembershipTargets);
            ASSERT_TRUE(leader->CanAppendMembershipTargets());
            replies.resize(2);
        }

        // Compare-and-set: refused unless the committed configuration entry
        // is at the expected index (0: the bootstrap configuration).
        auto stale = TMembershipTarget{{1, 2, 3}, {}, {}};
        stale.ExpectedConfigurationIndex = 5;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(stale), 6);
        ASSERT_EQ(replies.size(), 3);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
        ASSERT_TRUE(text(replies.back()).find("not the expected 5") != std::string::npos);
        replies.pop_back();

        // A move keeps the voters, so the configuration never changes: a second
        // request built from the same configuration is still in conflict with
        // the first until that target's entry commits.
        auto moveA = TMembershipTarget{{1, 3}, {{3, "10.0.0.3:1"}}, {}};
        moveA.ExpectedConfigurationIndex = 0;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(moveA), 20);
        ASSERT_EQ(replies.size(), 2);
        auto moveB = TMembershipTarget{{1, 3}, {{3, "10.0.0.3:2"}}, {}};
        moveB.ExpectedConfigurationIndex = 0;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(moveB), 21);
        ASSERT_EQ(replies.size(), 3);
        ASSERT_EQ(replies.back()->Cookie, 21);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
        ASSERT_TRUE(text(replies.back()).find("in progress") != std::string::npos);
        replies.pop_back();
        for (int i = 0; i < 4 && replies.size() == 2; ++i) tick();
        ASSERT_EQ(replies.size(), 3);
        ASSERT_EQ(replies.back()->Cookie, 20);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Success);
        replies.pop_back();
        // Once committed, a request from the same configuration is accepted again.
        const auto afterMove = leader->GetCommittedMembershipTarget();
        ASSERT_TRUE(afterMove && afterMove->second.Endpoints == moveA.Endpoints);
        // A later target about another member keeps that endpoint: the log holds
        // only the newest target, and a restarted node reads nothing older.
        auto moveC = TMembershipTarget{{1, 3}, {{1, "10.0.0.1:9"}}, {}};
        moveC.ExpectedConfigurationIndex = 0;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(moveC), 22);
        for (int i = 0; i < 4 && replies.size() == 2; ++i) tick();
        ASSERT_EQ(replies.size(), 3);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Success);
        replies.pop_back();
        const auto afterSecond = leader->GetCommittedMembershipTarget();
        ASSERT_TRUE(afterSecond && afterSecond->second.Endpoints ==
            (std::vector<TMembershipEndpoint>{{1, "10.0.0.1:9"}, {3, "10.0.0.3:1"}}));
        // A learner that is still a known peer keeps its endpoint through later
        // targets, until a target retires it.
        auto propose = [&](TMembershipTarget next, uint32_t cookie) {
            next.ExpectedConfigurationIndex = 0;
            request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(next), cookie);
            for (int i = 0; i < 4 && replies.size() == 2; ++i) tick();
            EXPECT_EQ(replies.size(), 3);
            EXPECT_EQ(replies.back()->ErrorCode, TCommandResponse::Success);
            replies.pop_back();
            return leader->GetCommittedMembershipTarget()->second.Endpoints;
        };
        using TEndpoints = std::vector<TMembershipEndpoint>;
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{2, "10.0.0.2:5"}}, {}}, 23) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {2, "10.0.0.2:5"}, {3, "10.0.0.3:1"}}));
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:7"}}, {}}, 24) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {2, "10.0.0.2:5"}, {3, "10.0.0.3:7"}}));
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:8"}}, {2}}, 25) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {3, "10.0.0.3:8"}}));
        // An endpoint for an unknown node that is not a voter is not carried.
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{9, "10.0.0.9:1"}}, {}}, 26) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {3, "10.0.0.3:8"}, {9, "10.0.0.9:1"}}));
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:9"}}, {}}, 27) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {3, "10.0.0.3:9"}}));
        // A pending retirement is not cancelled by a later target while the node
        // still has that peer; one for a peer it does not have is not carried.
        const auto retired = [&] { return leader->GetCommittedMembershipTarget()->second.Retire; };
        ASSERT_TRUE(retired() == (std::vector<uint32_t>{2}));  // Carried from the target that retired it.
        propose(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:9"}}, {9}}, 28);
        ASSERT_TRUE(retired() == (std::vector<uint32_t>{2, 9}));
        propose(TMembershipTarget{{1, 3}, {{3, "10.0.0.3:9"}}, {}}, 29);
        ASSERT_TRUE(retired() == (std::vector<uint32_t>{2}));
        // A target that names the peer's endpoint again (a re-add) does not inherit its retirement.
        ASSERT_TRUE(propose(TMembershipTarget{{1, 3}, {{2, "10.0.0.2:6"}, {3, "10.0.0.3:9"}}, {}}, 30) ==
            (TEndpoints{{1, "10.0.0.1:9"}, {2, "10.0.0.2:6"}, {3, "10.0.0.3:9"}}));
        ASSERT_TRUE(retired().empty());

        // Accepted: answered with the entry's index once it commits.
        auto expected = TMembershipTarget{{1, 2, 3}, {}, {}};
        expected.ExpectedConfigurationIndex = 0;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(expected), 4);
        ASSERT_EQ(replies.size(), 2);
        for (int i = 0; i < 4 && replies.size() == 2; ++i) tick();
        ASSERT_EQ(replies.size(), 3);
        ASSERT_EQ(replies.back()->Cookie, 4);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Success);

        // That target is not reached yet (the configuration is still 1,3):
        // another request built from the same configuration would replace it
        // unseen, so it is refused until the change completes.
        auto concurrent = TMembershipTarget{{1, 3}, {}, {}};
        concurrent.ExpectedConfigurationIndex = 0;
        request(leaderProcessor, TCommandRequest::EMembership, EncodeMembershipTarget(concurrent), 8);
        ASSERT_EQ(replies.size(), 4);
        ASSERT_EQ(replies.back()->ErrorCode, TCommandResponse::Unsupported);
        ASSERT_TRUE(text(replies.back()).find("in progress") != std::string::npos);
        replies.pop_back();
        // Compacting past the entry before anything read it keeps the target.
        for (int i = 0; i < 8 && !leader->CheckCompactionMembershipReadiness().Ready(); ++i) tick();
        ASSERT_TRUE(leader->CheckCompactionMembershipReadiness().Ready());
        const auto snapshot = leader->CompactShared();
        ASSERT_TRUE(snapshot->Index >= replies.back()->Index);
        const auto compacted = leader->GetCommittedMembershipTarget();
        ASSERT_TRUE(compacted && compacted->first == replies.back()->Index);
        ASSERT_EQ(leaderApp->LastAppliedIndex, leader->GetVolatileState()->CommitIndex);

        // Snapshots do not carry targets: the leader appends one copy past
        // its snapshot, so a follower catching up from it still gets one.
        for (int i = 0; i < 4; ++i) tick();
        const auto committed = leader->GetCommittedMembershipTarget();
        ASSERT_TRUE(committed && committed->first > snapshot->Index && committed->second == compacted->second);
        ASSERT_FALSE(committed->second.ExpectedConfigurationIndex.has_value());  // Not logged.
        const auto leaderState = leader->GetState();
        int copies = 0;
        for (auto index = leaderState->SnapshotIndex + 1; index <= leaderState->LastLogIndex; ++index)
            copies += leaderState->RetainedLogFlags(int64_t(index)) == TLogEntry::EMembershipTarget;
        ASSERT_EQ(copies, 1);

        // Status, on a follower, once it learned the commit.
        for (int i = 0; i < 8; ++i) tick();
        request(voterProcessor, TCommandRequest::EMembershipStatus, "", 5);
        ASSERT_EQ(replies.size(), 4);
        ASSERT_EQ(replies.back()->Cookie, 5);
        const auto report = text(replies.back());
        ASSERT_TRUE(report.find("leader 1\n") != std::string::npos);
        ASSERT_TRUE(report.find("configuration 0 1,3\n") != std::string::npos);
        ASSERT_TRUE(report.find("target " + std::to_string(committed->first) + " 1,2,3\n") != std::string::npos);

        // A target saved before a restart: an older one is ignored, a newer
        // one adopted, and later scans do not revert it.
        voter->SeedCommittedMembershipTarget(1, TMembershipTarget{{1, 3}, {}, {}});
        ASSERT_TRUE(voter->GetCommittedMembershipTarget()->second == committed->second);
        const auto newer = voter->GetVolatileState()->CommitIndex + 100;
        voter->SeedCommittedMembershipTarget(newer, TMembershipTarget{{1, 3}, {}, {2}});
        for (int i = 0; i < 2; ++i) tick();
        ASSERT_EQ(voter->GetCommittedMembershipTarget()->first, newer);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
// A store whose publications lag (docs/storage-off-event-loop-design.md):
// every mutation gets a newer ticket, and the test decides when they are
// durable.
struct TDeferredState : TState {
    uint64_t Ticket = 0, Durable = 0;
    void Commit() override { TState::Commit(); ++Ticket; }
    void RemoveLast() override { TState::RemoveLast(); ++Ticket; }
    void Append(TMessageHolder<TLogEntry> entry) override { TState::Append(std::move(entry)); ++Ticket; }
    void AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries) override {
        TState::AppendBatch(entries); ++Ticket;
    }
    void ReplaceSuffixAndAppendBatch(uint64_t firstIndex,
            const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex) override {
        TState::ReplaceSuffixAndAppendBatch(firstIndex, entries, commitIndex); ++Ticket;
    }
    bool PublishesAsynchronously() const override { return true; }
    uint64_t MutationTicket() const override { return Ticket; }
    uint64_t DurableTicket() const override { return Durable; }
};

// A sole voter needs no votes, so nothing else holds it back: it may lead only
// once its election term and self-vote are durable. Otherwise a crash could
// recover the previous term, and it would lead the same term again with a
// different log (simulation seed 1071 with SIM_ASYNC_STORAGE=1).
TEST(Configuration, sole_voter_leads_only_once_its_term_is_durable) {
    auto deferred = std::make_shared<TDeferredState>();
    TRaft raft(deferred, 1, TNodeDict{});
    ITimeSource::Time now{};
    const auto initialTerm = deferred->CurrentTerm;
    for (int i = 0; i < 100 && deferred->CurrentTerm == initialTerm; ++i) {
        now += std::chrono::milliseconds(100);
        raft.ProcessTimeout(now);
    }
    const auto electionTerm = deferred->CurrentTerm;
    ASSERT_EQ(electionTerm, initialTerm + 1);
    ASSERT_TRUE(raft.CurrentStateName() == EState::CANDIDATE);
    ASSERT_TRUE(deferred->DurableTicket() < deferred->MutationTicket());
    for (int i = 0; i < 5; ++i) {
        now += std::chrono::milliseconds(10);
        raft.ProcessTimeout(now);
        ASSERT_TRUE(raft.CurrentStateName() != EState::LEADER);
    }
    deferred->Durable = deferred->Ticket;
    raft.ProcessTimeout(now);
    ASSERT_TRUE(raft.CurrentStateName() == EState::LEADER);
    ASSERT_EQ(deferred->CurrentTerm, electionTerm);
}

// Messages that report durable state wait for it: a vote grant, a candidate's
// vote requests (its new term and self-vote) and a successful AppendEntries
// response are held until the store reports their ticket durable; pre-votes
// and rejections are not.
TEST(Configuration, durable_messages_wait_for_their_tickets) {
    std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> queue;
    auto endpoint = [&](uint32_t to) {
        auto result = std::make_shared<TEndpoint>();
        result->Route = [&queue, to](auto message) { queue.emplace_back(to, std::move(message)); };
        return result;
    };
    auto deferred = std::make_shared<TDeferredState>();
    TRaft leader(std::make_shared<TState>(), 1, {{2, endpoint(2)}, {3, endpoint(3)}});
    TRaft slow(deferred, 2, {{1, endpoint(1)}, {3, endpoint(3)}});
    TRaft other(std::make_shared<TState>(), 3, {{1, endpoint(1)}, {2, endpoint(2)}});
    ITimeSource::Time now{};
    auto node = [&](uint32_t id) -> TRaft& { return id == 1 ? leader : id == 2 ? slow : other; };
    auto deliverAll = [&] {
        while (!queue.empty()) {
            auto [to, message] = std::move(queue.front());
            queue.pop_front();
            node(to).Process(now, std::move(message));
        }
    };
    // Whether queue holds a message of this type from node 2.
    auto fromSlow = [&](EMessageType type) {
        return std::any_of(queue.begin(), queue.end(), [&](const auto& item) {
            return item.second->Type == uint32_t(type) &&
                reinterpret_cast<const TMessageEx*>(item.second.Mes)->Src == 2;
        });
    };
    auto deliverExceptFromSlow = [&](EMessageType held) {
        std::deque<std::pair<uint32_t, TMessageHolder<TMessage>>> kept;
        while (!queue.empty()) {
            auto [to, message] = std::move(queue.front());
            queue.pop_front();
            if (message->Type == uint32_t(held) && message.template Cast<TMessageEx>()->Src == 2) {
                kept.emplace_back(to, std::move(message));
                continue;
            }
            node(to).Process(now, std::move(message));
        }
        queue = std::move(kept);
    };

    // 1. A vote grant waits for the durable vote; the election still
    //    completes on node 3's grant.
    now += std::chrono::seconds(20);
    leader.ProcessTimeout(now);      // Pre-vote.
    deliverAll();
    leader.ProcessTimeout(now);      // Election: vote requests.
    queue.erase(std::remove_if(queue.begin(), queue.end(), [](const auto& item) { return item.first == 3; }),
        queue.end());                // Node 2 answers first.
    deliverAll();
    ASSERT_EQ(slow.PendingDurableMessages(), 1);
    ASSERT_FALSE(fromSlow(EMessageType::REQUEST_VOTE_RESPONSE));
    deferred->Durable = deferred->Ticket;
    slow.ReleaseDurableMessages();
    ASSERT_EQ(slow.PendingDurableMessages(), 0);
    ASSERT_TRUE(fromSlow(EMessageType::REQUEST_VOTE_RESPONSE));
    deliverAll();
    leader.ProcessTimeout(now);
    deliverAll();
    ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);

    // 2. A successful AppendEntries response waits for the appended entry.
    deferred->Durable = deferred->Ticket;
    slow.ReleaseDurableMessages();
    deliverAll();
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 1);
    (void)leader.Append(std::move(entry));
    now += std::chrono::seconds(1);
    leader.ProcessTimeout(now);
    deliverExceptFromSlow(EMessageType::APPEND_ENTRIES_RESPONSE);
    ASSERT_TRUE(slow.GetState()->LastLogIndex == leader.GetState()->LastLogIndex);
    ASSERT_TRUE(slow.PendingDurableMessages() > 0);
    ASSERT_FALSE(fromSlow(EMessageType::APPEND_ENTRIES_RESPONSE));
    deferred->Durable = deferred->Ticket;
    slow.ReleaseDurableMessages();
    ASSERT_TRUE(fromSlow(EMessageType::APPEND_ENTRIES_RESPONSE));
    deliverAll();

    // 3. A candidate's vote requests wait for its new term and self-vote;
    //    its pre-votes do not. Node 2 campaigns with node 3, which has not
    //    heard from the leader for minutes; node 1 is left out.
    queue.clear();
    now += std::chrono::minutes(5);
    slow.ProcessTimeout(now);        // Pre-vote, sent at once.
    ASSERT_TRUE(fromSlow(EMessageType::PRE_VOTE_REQUEST));
    auto betweenSlowAndOther = [&] {
        while (!queue.empty()) {
            auto [to, message] = std::move(queue.front());
            queue.pop_front();
            if (to == 1) continue;
            node(to).Process(now, std::move(message));
        }
    };
    betweenSlowAndOther();           // Node 3 grants the pre-vote.
    const auto termBefore = deferred->CurrentTerm;
    slow.ProcessTimeout(now);        // Election: new term and self-vote.
    ASSERT_TRUE(deferred->CurrentTerm > termBefore);
    ASSERT_FALSE(fromSlow(EMessageType::REQUEST_VOTE_REQUEST));
    ASSERT_TRUE(slow.PendingDurableMessages() > 0);
    deferred->Durable = deferred->Ticket;
    slow.ReleaseDurableMessages();
    ASSERT_TRUE(fromSlow(EMessageType::REQUEST_VOTE_REQUEST));
}

TEST(Configuration, removed_member_rejoins_from_fresh_snapshot_after_compaction) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-rejoin-after-compaction-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));

    const std::vector<uint32_t> originalVoters{1, 2, 3};
    auto leaderState = std::make_shared<TDurableState>((dir / "raft").string(), 1);
    leaderState->BindVoters(originalVoters);
    leaderState->CurrentTerm = 2;
    auto history = TConfigurationHistory::Stable(originalVoters, 0, 0, 0, 0);
    leaderState->Append(Ordinary(1));
    history = history.Observe(1, Ordinary(1));
    TConfigurationRecord joint{EConfigurationPhase::Joint, 1, 0, 0, originalVoters, {1}};
    leaderState->Append(EncodeConfigurationEntry(joint));
    history = history.Advance(2, EncodeConfigurationEntry(joint));
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.PreviousIndex = 2;
    stable.PreviousTerm = 1;
    leaderState->Append(EncodeConfigurationEntry(stable));
    history = history.Advance(3, EncodeConfigurationEntry(stable));
    leaderState->CommitIndex = 3;
    leaderState->Commit();

    // Model the active one-voter cluster after removing node 2 and compacting
    // the complete membership history into its committed stable snapshot.
    const auto snapshot = history.MakeSnapshot("3");
    leaderState->InstallSnapshot(snapshot);
    auto leader = std::make_shared<TRaft>(leaderState, 1, TNodeDict{});
    auto leaderApp = std::make_shared<TSnapshotRsm>();
    TRequestProcessor leaderProcessor(leader, leaderApp, {});
    auto now = ITimeSource::Time{} + std::chrono::seconds(20);
    leader->ProcessTimeout(now); // The remaining single voter becomes leader.
    ASSERT_TRUE(leader->CurrentStateName() == EState::LEADER);
    leaderProcessor.ProcessCommitted();
    ASSERT_TRUE(leaderState->CommitIndex > snapshot.Index);

    auto sendSnapshot = [&](TRaft& receiver, uint32_t receiverId, uint64_t term,
            const TSnapshot& image, uint32_t senderId) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = senderId; request->Dst = receiverId; request->Term = term;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = senderId;
        memcpy(request->Data, bytes.data(), bytes.size());
        receiver.Process(now, request);
    };

    // A nonempty old disk can accept one stable transition when the snapshot
    // carries the exact prior voter set and joint-entry identity. The removed
    // node becomes a learner while its original durable voter binding remains.
    auto staleState = std::make_shared<TDurableState>((dir / "stale").string(), 2);
    staleState->BindVoters(originalVoters);
    staleState->CurrentTerm = 1;
    staleState->Append(Ordinary(1));
    staleState->CommitIndex = 1;
    staleState->Commit();
    auto staleToLeader = std::make_shared<TEndpoint>();
    auto staleToOther = std::make_shared<TEndpoint>();
    auto staleToUntrusted = std::make_shared<TEndpoint>();
    auto stale = std::make_shared<TRaft>(staleState, 2,
        TNodeDict{{1, staleToLeader}, {3, staleToOther}, {4, staleToUntrusted}}, std::vector<uint32_t>{4});
    auto staleApp = std::make_shared<TSnapshotRsm>();
    TRequestProcessor staleProcessor(stale, staleApp,
        {{1, staleToLeader}, {3, staleToOther}, {4, staleToUntrusted}});
    auto mismatchedLineage = snapshot;
    mismatchedLineage.PreviousVoters = {1, 3};
    mismatchedLineage.ConfigurationTransitions.back().OldVoters = {1, 3};
    sendSnapshot(*stale, 2, leaderState->CurrentTerm, mismatchedLineage, 1);
    ASSERT_EQ(staleState->CurrentTerm, 1);
    ASSERT_TRUE(staleToLeader->Messages.empty());
    // A sender absent from the image may be the leader of a later term that
    // joined after it was taken, so it is not rejected for that alone; see
    // test_leader_absent_from_image_can_send_history.
    sendSnapshot(*stale, 2, leaderState->CurrentTerm, snapshot, 1);
    ASSERT_TRUE(*staleState->GetSnapshot() == snapshot);
    ASSERT_TRUE(staleState->GetBoundVoters() == originalVoters);
    ASSERT_TRUE(staleToLeader->Messages.size() == 1);
    ASSERT_TRUE(staleToLeader->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);
    ASSERT_FALSE(stale->IsVoter(2));
    ASSERT_TRUE(stale->GetVoterIds() == (std::vector<uint32_t>{1}));

    // Preserve that old store and replace the retired process with a fresh
    // learner configured from the current {1} voter set. It can bootstrap from
    // the stable snapshot, catch up, and rejoin through a new joint transition.
    auto joiningState = std::make_shared<TDurableState>((dir / "fresh").string(), 2);
    auto joiningToLeader = std::make_shared<TEndpoint>();
    auto joining = std::make_shared<TRaft>(joiningState, 2, TNodeDict{{1, joiningToLeader}},
        std::vector<uint32_t>{2});
    auto joiningApp = std::make_shared<TSnapshotRsm>();
    TRequestProcessor joiningProcessor(joining, joiningApp, {{1, joiningToLeader}});
    sendSnapshot(*joining, 2, leaderState->CurrentTerm, snapshot, 1);
    ASSERT_TRUE(!joiningToLeader->Messages.empty());
    auto installed = joiningToLeader->Messages.back().Cast<TInstallSnapshotResponse>();
    ASSERT_TRUE(installed->Success); ASSERT_TRUE(installed->Installed);
    ASSERT_TRUE(joining->GetVoterIds() == (std::vector<uint32_t>{1}));
    ASSERT_FALSE(joining->IsVoter(2));
    ASSERT_TRUE(joiningState->GetBoundVoters() == (std::vector<uint32_t>{1}));
    ASSERT_TRUE(*joiningState->GetSnapshot() == snapshot);

    auto leaderToJoining = std::make_shared<TEndpoint>();
    leaderToJoining->Route = [&](auto message) {
        joining->Process(now, std::move(message));
        joiningProcessor.ProcessCommitted();
    };
    joiningToLeader->Route = [&](auto message) {
        leader->Process(now, std::move(message));
        leaderProcessor.ProcessCommitted();
    };
    leader->AddLearnerTarget(2, leaderToJoining);
    auto tick = [&] {
        now += std::chrono::seconds(1);
        leader->ProcessTimeout(now);
        leaderProcessor.ProcessCommitted();
        joiningProcessor.ProcessCommitted();
    };
    for (unsigned i = 0; i < 8 && !leader->IsLearnerCommitAcknowledged(2); ++i) tick();
    ASSERT_TRUE(leader->IsLearnerCommitAcknowledged(2));

    const auto jointIndex = leader->ProposeJointConfiguration({1, 2});
    for (unsigned i = 0; i < 8 && leader->GetVolatileState()->CommitIndex < jointIndex; ++i) tick();
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, jointIndex);
    for (unsigned i = 0; i < 4 && joiningState->CommitIndex < jointIndex; ++i) tick();
    ASSERT_EQ(joiningState->CommitIndex, jointIndex);
    ASSERT_TRUE(joining->IsVoter(2));

    const auto stableIndex = leader->FinalizeConfiguration();
    for (unsigned i = 0; i < 8 && leader->GetVolatileState()->CommitIndex < stableIndex; ++i) tick();
    ASSERT_EQ(leader->GetVolatileState()->CommitIndex, stableIndex);
    for (unsigned i = 0; i < 4 && joiningState->CommitIndex < stableIndex; ++i) tick();
    ASSERT_EQ(joiningState->CommitIndex, stableIndex);
    ASSERT_TRUE(leader->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(joining->GetVoterIds() == (std::vector<uint32_t>{1, 2}));

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, quorum_retires_offline_voter_before_compaction_and_snapshot_rejoin) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-offline-voter-compaction-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> originalVoters{1, 2, 3};
    std::array<std::shared_ptr<TDurableState>, 4> states{};
    std::array<std::shared_ptr<TRaft>, 4> rafts{};
    std::array<std::shared_ptr<TSnapshotRsm>, 4> applications{};
    std::array<std::shared_ptr<TRequestProcessor>, 4> processors{};
    std::array<std::array<std::shared_ptr<TEndpoint>, 4>, 4> endpoints{};
    ITimeSource::Time now{};
    bool offline = false;
    unsigned snapshotRequestsToRetired = 0;
    unsigned snapshotRepliesFromRetired = 0, successfulSnapshotReplies = 0;
    uint64_t lastSnapshotOffset = 0;

    for (uint32_t id = 1; id <= 3; ++id) {
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
        states[id]->BindVoters(originalVoters);
        states[id]->Commit();
        for (uint32_t peer = 1; peer <= 3; ++peer)
            if (peer != id) endpoints[id][peer] = std::make_shared<TEndpoint>();
    }
    for (uint32_t id = 1; id <= 3; ++id) {
        TNodeDict peers;
        for (uint32_t peer = 1; peer <= 3; ++peer)
            if (peer != id) peers.emplace(peer, endpoints[id][peer]);
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers, std::vector<uint32_t>{},
            WithoutCompactionCertificates());
        applications[id] = std::make_shared<TSnapshotRsm>();
        processors[id] = std::make_shared<TRequestProcessor>(rafts[id], applications[id], peers);
    }
    for (uint32_t from = 1; from <= 3; ++from) {
        for (uint32_t to = 1; to <= 3; ++to) {
            if (from == to) continue;
            endpoints[from][to]->Route = [&, from, to](auto message) {
                if (offline && (from == 3 || to == 3)) return;
                if (from == 1 && to == 3 && message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST))
                    ++snapshotRequestsToRetired;
                if (from == 3 && to == 1 && message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE)) {
                    ++snapshotRepliesFromRetired;
                    const auto response = message.template Cast<TInstallSnapshotResponse>();
                    if (response->Success) ++successfulSnapshotReplies;
                    lastSnapshotOffset = response->NextOffset;
                }
                rafts[to]->Process(now, std::move(message));
                processors[to]->ProcessCommitted();
            };
        }
    }
    auto tick = [&] {
        now += std::chrono::seconds(1);
        rafts[1]->ProcessTimeout(now);
        for (uint32_t id = 1; id <= 3; ++id) processors[id]->ProcessCommitted();
    };
    auto restartRetired = [&] {
        processors[3].reset();
        rafts[3].reset();
        applications[3].reset();
        states[3].reset();
        states[3] = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        TNodeDict peers{{1, endpoints[3][1]}, {2, endpoints[3][2]}};
        rafts[3] = std::make_shared<TRaft>(states[3], 3, peers);
        applications[3] = std::make_shared<TSnapshotRsm>();
        processors[3] = std::make_shared<TRequestProcessor>(rafts[3], applications[3], peers);
    };

    now += std::chrono::seconds(20);
    rafts[1]->ProcessTimeout(now); // Pre-vote campaign reaches the old voters.
    rafts[1]->ProcessTimeout(now + std::chrono::milliseconds(1)); // Start real election.
    now += std::chrono::milliseconds(2);
    rafts[1]->ProcessTimeout(now); // Voter 2's real grant elects node 1.
    ASSERT_TRUE(rafts[1]->CurrentStateName() == EState::LEADER);
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < 1; ++i) tick();
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, 1);
    offline = true; // Voter 3 advertised compatible joint-consensus support before isolation.

    const auto jointIndex = rafts[1]->ProposeJointConfiguration({1, 2});
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick();
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, jointIndex);
    ASSERT_TRUE(rafts[1]->GetVoterIds() == originalVoters); // Both sets still govern the joint phase.
    ASSERT_TRUE(states[3]->CommitIndex < jointIndex);
    const auto beforeBlockedCompaction = states[1]->SnapshotIndex;
    Reject([&] { rafts[1]->Compact(); }); // The offline active voter cannot be skipped safely.
    ASSERT_EQ(states[1]->SnapshotIndex, beforeBlockedCompaction);
    restartRetired(); // Recover the stale durable voter before it receives the transition snapshot.
    ASSERT_TRUE(rafts[3]->IsVoter(3));
    ASSERT_TRUE(rafts[3]->GetVoterIds() == originalVoters);

    const auto stableIndex = rafts[1]->FinalizeConfiguration();
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < stableIndex; ++i) tick();
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, stableIndex);
    for (unsigned i = 0; i < 8 && states[2]->CommitIndex < stableIndex; ++i) tick();
    ASSERT_EQ(states[2]->CommitIndex, stableIndex);
    ASSERT_TRUE(rafts[1]->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    for (unsigned i = 0; i < 8 &&
        rafts[2]->GetVolatileState()->CompactionSafeConfigurationIndex < stableIndex; ++i) tick();
    ASSERT_TRUE(rafts[2]->GetVolatileState()->CompactionSafeConfigurationIndex >= stableIndex);
    ASSERT_TRUE(rafts[1]->GetVolatileState()->CommitAckIndex.at(2) >= stableIndex);

    const auto snapshot = rafts[1]->Compact();
    ASSERT_TRUE(snapshot.StableConfiguration);
    ASSERT_TRUE(snapshot.Voters == (std::vector<uint32_t>{1, 2}));
    ASSERT_EQ(snapshot.ConfigurationIndex, stableIndex);
    ASSERT_EQ(states[1]->SnapshotIndex, stableIndex);
    // Voter 3 needs the snapshot. (NextIndex may still be past it, over
    // batches pipelined into the outage, until the RPC timeout resets it.)
    ASSERT_TRUE(rafts[1]->GetVolatileState()->MatchIndex.at(3) < snapshot.Index);

    // The retired process comes back only after compaction. The proven stable
    // transition installs it as a learner while preserving its original
    // durable voter binding; it does not silently restore its old vote.
    offline = false;
    for (unsigned i = 0; i < 12 && states[3]->SnapshotIndex < snapshot.Index; ++i) tick();
    ASSERT_TRUE(snapshotRequestsToRetired > 0);
    ASSERT_TRUE(snapshotRepliesFromRetired > 0);
    ASSERT_TRUE(successfulSnapshotReplies > 0);
    ASSERT_TRUE(lastSnapshotOffset > 0);
    ASSERT_EQ(states[3]->SnapshotIndex, snapshot.Index);
    ASSERT_FALSE(rafts[3]->IsVoter(3));
    ASSERT_TRUE(rafts[3]->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(states[3]->GetBoundVoters() == originalVoters);
    ASSERT_TRUE(*states[3]->GetSnapshot() == snapshot);

    restartRetired(); // The installed membership and learner role must also survive a crash.
    ASSERT_FALSE(rafts[3]->IsVoter(3));
    ASSERT_TRUE(rafts[3]->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(states[3]->GetBoundVoters() == originalVoters);
    ASSERT_TRUE(*states[3]->GetSnapshot() == snapshot);
    ASSERT_EQ(applications[3]->LastAppliedIndex, snapshot.Index);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, removed_member_rejoins_through_fresh_joint_snapshot_bootstrap) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-snapshot-rejoin-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        const std::vector<uint32_t> originalVoters{1, 3};
        TSnapshot jointSnapshot{5, 3, {1}, "5"};
        jointSnapshot.JointVoters = {1, 2};
        jointSnapshot.ConfigurationIndex = 4;
        jointSnapshot.ConfigurationTerm = 2;
        ValidateSnapshot(jointSnapshot);

        // Node 3 was removed before the active {1} -> {1, 2} transition. Its
        // nonempty old store cannot skip the committed configuration history.
        auto staleState = std::make_shared<TDurableState>((dir / "stale").string(), 3);
        staleState->BindVoters(originalVoters);
        staleState->Append(Ordinary(1));
        staleState->CommitIndex = 1;
        staleState->Commit();
        auto staleToLeader = std::make_shared<TEndpoint>();
        auto stale = std::make_shared<TRaft>(staleState, 3, TNodeDict{{1, staleToLeader}});
        auto staleApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor staleProcessor(stale, staleApp, {{1, staleToLeader}});
        const auto beforeStaleInstall = static_cast<TStateFields>(*staleState);
        const auto jointBytes = EncodeSnapshot(jointSnapshot);
        auto makeInstallRequest = [&](uint32_t receiverId) {
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + jointBytes.size());
            request->Seqno = 1;
            request->Src = 1; request->Dst = receiverId; request->Term = 3;
            request->SnapshotIndex = jointSnapshot.Index; request->SnapshotTerm = jointSnapshot.Term;
            request->Offset = 0; request->TotalBytes = jointBytes.size();
            request->Done = TInstallSnapshotRequest::DoneFlag |
                TInstallSnapshotRequest::JointElectionFenceLeader;
            request->LeaderId = 1;
            memcpy(request->Data, jointBytes.data(), jointBytes.size());
            return request;
        };
        stale->Process({}, makeInstallRequest(3));
        ASSERT_TRUE(static_cast<TStateFields>(*staleState) == beforeStaleInstall);
        ASSERT_TRUE(staleState->GetBoundVoters() == originalVoters);
        ASSERT_TRUE(staleToLeader->Messages.empty());

        auto leaderState = std::make_shared<TDurableState>((dir / "leader").string(), 1);
        leaderState->BindVoters(originalVoters);
        leaderState->CurrentTerm = jointSnapshot.Term;
        leaderState->Commit();
        leaderState->InstallSnapshot(jointSnapshot);
        auto followerState = std::make_shared<TDurableState>((dir / "follower").string(), 2);
        followerState->BindVoters(originalVoters);
        followerState->CurrentTerm = jointSnapshot.Term;
        followerState->Commit();
        followerState->InstallSnapshot(jointSnapshot);

        auto leaderToFollower = std::make_shared<TEndpoint>();
        auto followerToLeader = std::make_shared<TEndpoint>();
        TNodeDict leaderPeers{{2, leaderToFollower}};
        TNodeDict followerPeers{{1, followerToLeader}};
        auto leader = std::make_shared<TRaft>(leaderState, 1, leaderPeers);
        auto follower = std::make_shared<TRaft>(followerState, 2, followerPeers);
        auto leaderApp = std::make_shared<TSnapshotRsm>();
        auto followerApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor leaderProcessor(leader, leaderApp, leaderPeers);
        TRequestProcessor followerProcessor(follower, followerApp, followerPeers);

        auto freshState = std::make_shared<TDurableState>((dir / "fresh").string(), 3);
        auto freshToLeader = std::make_shared<TEndpoint>();
        auto freshToFollower = std::make_shared<TEndpoint>();
        TNodeDict freshPeers{{1, freshToLeader}, {2, freshToFollower}};
        auto fresh = std::make_shared<TRaft>(freshState, 3, freshPeers, std::vector<uint32_t>{3});
        auto freshApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor freshProcessor(fresh, freshApp, freshPeers);
        ITimeSource::Time now{};
        leader->Become(EState::LEADER);
        auto leaderToFresh = std::make_shared<TEndpoint>();
        leaderToFresh->Route = [&](auto message) {
            fresh->Process(now, std::move(message));
            freshProcessor.ProcessCommitted();
        };
        leaderToFollower->Route = [&](auto message) {
            follower->Process(now, std::move(message));
            followerProcessor.ProcessCommitted();
        };
        followerToLeader->Route = [&](auto message) {
            leader->Process(now, std::move(message));
            leaderProcessor.ProcessCommitted();
        };
        // Start with the leader's normal AppendEntries probe. The empty learner
        // rejects the compacted prefix; the resulting retry enters InstallSnapshot.
        freshToLeader->Route = [&](auto message) {
            leader->Process(now, std::move(message));
            leaderProcessor.ProcessCommitted();
        };
        leader->AddLearnerTarget(3, leaderToFresh);

        auto tick = [&] {
            now += std::chrono::seconds(10);
            leader->ProcessTimeout(now);
            leaderProcessor.ProcessCommitted();
            followerProcessor.ProcessCommitted();
            freshProcessor.ProcessCommitted();
        };
        for (unsigned i = 0; i < 8 && !freshState->GetSnapshot(); ++i) tick();
        ASSERT_TRUE(bool(freshState->GetSnapshot()));
        ASSERT_TRUE(*freshState->GetSnapshot() == jointSnapshot);
        ASSERT_TRUE(freshState->GetBoundVoters() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(fresh->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_FALSE(fresh->IsVoter(3));
        ASSERT_EQ(freshApp->LastAppliedIndex, jointSnapshot.Index);
        for (unsigned i = 0; i < 8 && !leader->IsLearnerCommitAcknowledged(3); ++i) tick();
        ASSERT_TRUE(leader->IsLearnerCommitAcknowledged(3));

        // Complete the in-progress {1} -> {1, 2} transition while the returning
        // node remains a learner, then catch it up to the stable boundary.
        const auto transitionStable = leader->FinalizeConfiguration();
        for (unsigned i = 0; i < 8 && leader->GetVolatileState()->CommitIndex < transitionStable; ++i) tick();
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, transitionStable);
        for (unsigned i = 0; i < 4 && (followerState->CommitIndex < transitionStable ||
                freshState->CommitIndex < transitionStable); ++i) tick();
        ASSERT_EQ(followerState->CommitIndex, transitionStable);
        ASSERT_EQ(freshState->CommitIndex, transitionStable);
        ASSERT_TRUE(leader->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(fresh->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_FALSE(fresh->IsVoter(3));

        auto followerToFresh = std::make_shared<TEndpoint>();
        followerToFresh->Route = [&](auto message) {
            fresh->Process(now, std::move(message));
            freshProcessor.ProcessCommitted();
        };
        follower->RegisterPeerTarget(3, followerToFresh);
        for (unsigned i = 0; i < 8 && !leader->IsLearnerCommitAcknowledged(3); ++i) tick();
        ASSERT_TRUE(leader->IsLearnerCommitAcknowledged(3));

        // Re-add the removed ID only after snapshot bootstrap and stable catch-up.
        const auto rejoinJoint = leader->ProposeJointConfiguration({1, 2, 3});
        for (unsigned i = 0; i < 8 && leader->GetVolatileState()->CommitIndex < rejoinJoint; ++i) tick();
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, rejoinJoint);
        for (unsigned i = 0; i < 4 && (followerState->CommitIndex < rejoinJoint ||
                freshState->CommitIndex < rejoinJoint); ++i) tick();
        ASSERT_EQ(followerState->CommitIndex, rejoinJoint);
        ASSERT_EQ(freshState->CommitIndex, rejoinJoint);
        ASSERT_TRUE(fresh->IsVoter(3));

        const auto rejoinStable = leader->FinalizeConfiguration();
        for (unsigned i = 0; i < 8 && leader->GetVolatileState()->CommitIndex < rejoinStable; ++i) tick();
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, rejoinStable);
        for (unsigned i = 0; i < 4 && (followerState->CommitIndex < rejoinStable ||
                freshState->CommitIndex < rejoinStable); ++i) tick();
        ASSERT_EQ(followerState->CommitIndex, rejoinStable);
        ASSERT_EQ(freshState->CommitIndex, rejoinStable);
        for (const auto* raft : {leader.get(), follower.get(), fresh.get()})
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_TRUE(fresh->IsVoter(3));
        ASSERT_TRUE(fresh->GetLearnerIds().empty());
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, fresh_joint_snapshot_rejoin_recovers_voter_role_after_restart) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-rejoin-recovery-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto path = (dir / "raft").string();
    TSnapshot jointSnapshot{5, 3, {1}, "5"};
    jointSnapshot.JointVoters = {1, 2};
    jointSnapshot.ConfigurationIndex = 4;
    jointSnapshot.ConfigurationTerm = 2;

    {
        TDurableState state(path, 3);
        state.BindVoters({1, 2}); // Fresh-store bootstrap binding, before node 3 rejoins.
        state.CurrentTerm = 3;
        state.Commit();
        state.InstallSnapshot(jointSnapshot);

        const TConfigurationRecord transitionStable{
            EConfigurationPhase::Stable, 3, 4, 2, {1}, {1, 2}};
        state.Append(EncodeConfigurationEntry(transitionStable));
        state.CommitIndex = 6;
        state.Commit();

        state.CurrentTerm = 4;
        state.Commit();
        const TConfigurationRecord rejoinJoint{
            EConfigurationPhase::Joint, 4, 6, 3, {1, 2}, {1, 2, 3}};
        state.Append(EncodeConfigurationEntry(rejoinJoint));
        state.CommitIndex = 7;
        state.Commit();

        const TConfigurationRecord rejoinStable{
            EConfigurationPhase::Stable, 4, 7, 4, {1, 2}, {1, 2, 3}};
        state.Append(EncodeConfigurationEntry(rejoinStable));
        state.CommitIndex = 8;
        state.Commit();
    }

    {
        auto state = std::make_shared<TDurableState>(path, 3);
        ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(*state->GetSnapshot() == jointSnapshot);
        ASSERT_EQ(state->CommitIndex, 8);
        TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()}};
        auto baseline = TConfigurationHistory::FromJointSnapshot(*state->GetSnapshot());
        auto scan = ScanCommittedConfigurationHistory(*state, baseline);
        ASSERT_FALSE(scan.HasUncommittedConfiguration());
        ASSERT_TRUE(scan.Committed.OldVoters() == (std::vector<uint32_t>{1, 2, 3}));
        auto raft = std::make_shared<TRaft>(state, 3, peers);
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_TRUE(raft->IsVoter(3));
        auto application = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, application, peers);
        processor.ProcessCommitted();
        ASSERT_EQ(application->LastAppliedIndex, 8);
        ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 2}));
    }

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, joint_membership_addition_and_finalization_replicate_deterministically) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-live-config-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    {
        auto toLearner = std::make_shared<TEndpoint>();
        auto toLeader = std::make_shared<TEndpoint>();
        auto leaderState = std::make_shared<TDurableState>(name, 1);
        auto learnerState = std::make_shared<TDurableState>(name, 2);
        TRaft leader(leaderState, 1, {{2, toLearner}}, {2});
        TRaft learner(learnerState, 2, {{1, toLeader}}, {2});
        leader.SetLocalApplicationSnapshotInstallSupport(true);
        learner.SetLocalApplicationSnapshotInstallSupport(true);
        const auto now = ITimeSource::Time{};
        auto rpcNow = now;
        toLearner->Route = [&](auto message) { learner.Process(rpcNow, std::move(message)); };
        toLeader->Route = [&](auto message) { leader.Process(rpcNow, std::move(message)); };
        auto leaderTimeout = [&](std::chrono::milliseconds offset) {
            rpcNow = now + offset;
            leader.ProcessTimeout(rpcNow);
        };
        auto learnerTimeout = [&](ITimeSource::Time when) {
            rpcNow = when;
            learner.ProcessTimeout(rpcNow);
        };

        // A well-formed but wrong predecessor must not make the higher term
        // durable or earn an AppendEntries response.
        TConfigurationRecord invalid{EConfigurationPhase::Joint, 2, 0, 0, {2}, {1, 2}};
        auto invalidRequest = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 2},
            TAppendEntriesRequest{.LeaderId = 1, .Nentries = 1});
        invalidRequest.InitPayload(1); invalidRequest.Payload[0] = EncodeConfigurationEntry(invalid);
        const auto beforeInvalidRequest = static_cast<TStateFields>(*learnerState);
        learner.Process(now, invalidRequest);
        ASSERT_TRUE(static_cast<TStateFields>(*learnerState) == beforeInvalidRequest);
        ASSERT_EQ(toLeader->Sent, 0);

        leader.ProcessTimeout(now);
        ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
        leaderTimeout(std::chrono::seconds(10));
        ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(2));

        const auto beforeRejectedProposal = static_cast<TStateFields>(*leaderState);
        Reject([&] { leader.ProposeJointConfiguration({1}); }); // A transition must change the voter set.
        ASSERT_TRUE(static_cast<TStateFields>(*leaderState) == beforeRejectedProposal);
        const auto jointIndex = leader.ProposeJointConfiguration({1, 2});
        ASSERT_EQ(jointIndex, 2);
        ASSERT_TRUE(leader.IsVoter(2));
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1, 2}));

        leaderTimeout(std::chrono::seconds(20));
        ASSERT_TRUE(learner.IsVoter(2));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, jointIndex);
        ASSERT_EQ(learnerState->CommitIndex, 1); // The commit watermark needs another RPC.
        leaderTimeout(std::chrono::seconds(30));
        ASSERT_EQ(learnerState->CommitIndex, jointIndex);

        const auto stableIndex = leader.FinalizeConfiguration();
        ASSERT_EQ(stableIndex, 3);
        leaderTimeout(std::chrono::seconds(40));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, stableIndex);
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        leaderTimeout(std::chrono::seconds(50));
        ASSERT_EQ(learnerState->CommitIndex, stableIndex);
        ASSERT_TRUE(leader.GetLearnerIds().empty());
        ASSERT_TRUE(learner.IsVoter(2));
        ASSERT_TRUE(learner.GetVoterIds() == (std::vector<uint32_t>{1, 2}));

        // Removing a different voter still requires both old and new
        // majorities until the stable successor commits.
        const auto removalJoint = leader.ProposeJointConfiguration({1});
        ASSERT_EQ(removalJoint, 4);
        auto membership = leader.GetConfigurationState();
        ASSERT_FALSE(membership.Committed.IsJoint());
        ASSERT_TRUE(membership.Committed.OldVoters() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(membership.Latest.IsJoint());
        ASSERT_TRUE(membership.Latest.NewVoters() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(membership.HasUncommittedConfiguration());
        ASSERT_TRUE(leader.IsVoter(2));
        leaderTimeout(std::chrono::seconds(60));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, removalJoint);
        membership = leader.GetConfigurationState();
        ASSERT_TRUE(membership.Committed.IsJoint());
        ASSERT_FALSE(membership.HasUncommittedConfiguration());
        leaderTimeout(std::chrono::seconds(70));
        ASSERT_EQ(learnerState->CommitIndex, removalJoint);
        const auto removalStable = leader.FinalizeConfiguration();
        ASSERT_EQ(removalStable, 5);
        membership = leader.GetConfigurationState();
        ASSERT_TRUE(membership.Committed.IsJoint());
        ASSERT_FALSE(membership.Latest.IsJoint());
        ASSERT_TRUE(membership.Latest.OldVoters() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(membership.HasUncommittedConfiguration());
        // The appended stable successor already governs the quorum.
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1}));
        leaderTimeout(std::chrono::seconds(80));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, removalStable);
        membership = leader.GetConfigurationState();
        ASSERT_FALSE(membership.Committed.IsJoint());
        ASSERT_FALSE(membership.HasUncommittedConfiguration());
        ASSERT_TRUE(membership.Committed.OldVoters() == (std::vector<uint32_t>{1}));
        ASSERT_FALSE(leader.IsVoter(2));
        leaderTimeout(std::chrono::seconds(90));
        ASSERT_EQ(learnerState->CommitIndex, removalStable);
        ASSERT_FALSE(leader.IsVoter(2));
        ASSERT_FALSE(learner.IsVoter(2));
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(learner.GetVoterIds() == (std::vector<uint32_t>{1}));

        // Promote the caught-up learner while jointly retaining the old leader,
        // then transfer leadership so the stable successor can remove it.
        const auto leaderRemovalJoint = leader.ProposeJointConfiguration({2});
        ASSERT_EQ(leaderRemovalJoint, 6);
        leaderTimeout(std::chrono::seconds(100));
        ASSERT_EQ(leader.GetVolatileState()->CommitIndex, leaderRemovalJoint);
        rpcNow = now + std::chrono::seconds(100);
        // The commit watermark has not reached node 2 yet; a transfer now would
        // wait for it (test_transfer_drains_writes_until_target_catches_up).
        leaderTimeout(std::chrono::seconds(104));
        ASSERT_EQ(learnerState->CommitIndex, leaderRemovalJoint);
        Reject([&] { learner.UnregisterPeerTarget(1); }); // Old-set voters remain active throughout joint consensus.
        const auto beforeOldLeaderFinalization = static_cast<TStateFields>(*learnerState);
        const auto jointTerm = leaderState->LogTerm(leaderRemovalJoint);
        auto oldLeaderStable = EncodeConfigurationEntry(TConfigurationRecord{
            EConfigurationPhase::Stable, leaderState->CurrentTerm, leaderRemovalJoint, jointTerm, {1}, {2}});
        auto invalidFinalization = NewHoldedMessage(
            TMessageEx{.Src = 1, .Dst = 2, .Term = leaderState->CurrentTerm, .Seqno = 0},
            TAppendEntriesRequest{
                .PrevLogIndex = leaderRemovalJoint, .PrevLogTerm = jointTerm,
                .LeaderCommit = leaderRemovalJoint, .LeaderId = 1, .Nentries = 1,
            });
        invalidFinalization.InitPayload(1);
        invalidFinalization.Payload[0] = oldLeaderStable;
        learner.Process(rpcNow, invalidFinalization);
        ASSERT_TRUE(static_cast<TStateFields>(*learnerState) == beforeOldLeaderFinalization);

        const auto beforeInvalidTransfer = static_cast<TStateFields>(*learnerState);
        auto invalidTransfer = NewHoldedMessage(
            TMessageEx{.Src = 1, .Dst = 2, .Term = leaderState->CurrentTerm + 1},
            TTimeoutNowRequest{
                .LeaderId = 1, .TargetId = 1, // A transfer to another node cannot trigger this follower.
                .LastLogIndex = leaderState->LastLogIndex, .LastLogTerm = leaderState->LastLogTerm,
                .CommitIndex = leaderState->CommitIndex, .CommitTerm = leaderState->LogTerm(leaderState->CommitIndex),
                .ConfigurationIndex = leaderRemovalJoint, .ConfigurationTerm = leaderState->LogTerm(leaderRemovalJoint),
            });
        learner.Process(rpcNow, invalidTransfer);
        ASSERT_TRUE(static_cast<TStateFields>(*learnerState) == beforeInvalidTransfer);
        ASSERT_TRUE(learner.CurrentStateName() == EState::FOLLOWER);
        rpcNow = now + std::chrono::seconds(105);
        leader.TransferLeadership(2, rpcNow);
        ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
        ASSERT_TRUE(learner.CurrentStateName() == EState::CANDIDATE);

        learnerTimeout(now + std::chrono::seconds(105) + std::chrono::milliseconds(1));
        ASSERT_TRUE(learner.CurrentStateName() == EState::LEADER);
        ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
        learnerTimeout(now + std::chrono::seconds(106)); // Commit the new leader's current-term entry.
        ASSERT_EQ(learner.GetVolatileState()->CommitIndex, learnerState->LastLogIndex);
        const auto leaderRemovalStable = learner.FinalizeConfiguration();
        ASSERT_EQ(leaderRemovalStable, 8);
        learnerTimeout(now + std::chrono::seconds(107));
        learnerTimeout(now + std::chrono::seconds(110));
        ASSERT_FALSE(learner.IsVoter(1)); ASSERT_TRUE(learner.IsVoter(2));
        ASSERT_FALSE(leader.IsVoter(1)); ASSERT_TRUE(leader.IsVoter(2));
        ASSERT_TRUE(learner.GetVoterIds() == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{2}));
        ASSERT_TRUE(learner.UnregisterPeerTarget(1) == toLeader);
        ASSERT_EQ(learner.GetNpeers(), 0);
        ASSERT_TRUE(learner.GetVoterIds() == (std::vector<uint32_t>{2}));
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, live_joint_transition_waits_for_both_nontrivial_majorities) {
#ifdef __linux__
    auto run = [](bool newMajorityFirst, bool disjoint) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-live-joint-quorum-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (disjoint ? "-disjoint" : "-overlap") + (newMajorityFirst ? "-new" : "-old"));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        {
            auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
            std::unordered_map<uint32_t, std::shared_ptr<TEndpoint>> endpoints;
            TNodeDict peers;
            const std::vector<uint32_t> addedVoters = disjoint
                ? std::vector<uint32_t>{4, 5, 6} : std::vector<uint32_t>{4, 5};
            std::vector<uint32_t> peerIds{2, 3};
            peerIds.insert(peerIds.end(), addedVoters.begin(), addedVoters.end());
            for (uint32_t id : peerIds) {
                auto endpoint = std::make_shared<TEndpoint>();
                endpoints.emplace(id, endpoint);
                peers.emplace(id, endpoint);
            }
            TRaft leader(state, 1, peers, addedVoters);
            const auto start = ITimeSource::Time{};

            leader.ProcessTimeout(start);
            const auto prospectiveTerm = state->CurrentTerm + 1;
            leader.Process(start + std::chrono::milliseconds(1),
                    NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm,
                            .Seqno = leader.GetVolatileState()->PreVoteSeqno},
                    TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
            leader.ProcessTimeout(start + std::chrono::milliseconds(2));
            const auto electionTerm = state->CurrentTerm;
            leader.Process(start + std::chrono::milliseconds(3),
                NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = electionTerm},
                    TRequestVoteResponse{.VoteGranted = 1}));
            leader.ProcessTimeout(start + std::chrono::milliseconds(4));
            ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);

            auto ackLatestAppend = [&](uint32_t source, std::chrono::milliseconds offset) {
                auto& messages = endpoints.at(source)->Messages;
                const auto request = std::find_if(messages.rbegin(), messages.rend(), [](const auto& message) {
                    return message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST);
                });
                EXPECT_TRUE(request != messages.rend());
                auto append = request->Cast<TAppendEntriesRequest>();
                const auto matchIndex = append->PrevLogIndex + append->Nentries;
                leader.Process(start + offset,
                    NewHoldedMessage(TMessageEx{.Src = source, .Dst = 1, .Term = append->Term,
                        .Seqno = append->Seqno},
                        TAppendEntriesResponse{.MatchIndex = matchIndex, .Success = 1,
                            .Padding = TAppendEntriesResponse::SupportsInstallSnapshot |
                                TAppendEntriesResponse::SupportsApplicationSnapshotInstall |
                                TAppendEntriesResponse::SupportsJointConsensus |
                                TAppendEntriesResponse::SupportsJointElectionFence}));
                return matchIndex;
            };
            auto latestAppendMatchIndex = [&](uint32_t source) {
                auto& messages = endpoints.at(source)->Messages;
                const auto request = std::find_if(messages.rbegin(), messages.rend(), [](const auto& message) {
                    return message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST);
                });
                EXPECT_TRUE(request != messages.rend());
                auto append = request->Cast<TAppendEntriesRequest>();
                return append->PrevLogIndex + append->Nentries;
            };

            ASSERT_EQ(ackLatestAppend(2, std::chrono::milliseconds(3)), 1);
            ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 1);
            leader.ApproveRead(); // Send the learners a fresh committed watermark.
            for (auto id : addedVoters) {
                ASSERT_EQ(ackLatestAppend(id, std::chrono::milliseconds(4)), 1);
                ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(id));
            }
            ASSERT_EQ(ackLatestAppend(3, std::chrono::milliseconds(5)), 1);

            const auto newVoters = disjoint
                ? std::vector<uint32_t>{4, 5, 6} : std::vector<uint32_t>{3, 4, 5};
            const auto jointIndex = leader.ProposeJointConfiguration(newVoters);
            ASSERT_EQ(jointIndex, 2);
            // Send the joint entry to voter 3 but withhold its ACK. It is
            // shared only in the overlapping case.
            leader.ProcessTimeout(start + std::chrono::seconds(3));
            leader.ProcessTimeout(start + std::chrono::seconds(3) + std::chrono::milliseconds(2));
            ASSERT_EQ(latestAppendMatchIndex(3), jointIndex);
            for (auto id : std::vector<uint32_t>{2, 4, 5})
                ASSERT_EQ(latestAppendMatchIndex(id), jointIndex);
            if (disjoint) ASSERT_EQ(latestAppendMatchIndex(6), jointIndex);

            if (newMajorityFirst) {
                // The new-set majority cannot commit without an old majority.
                ackLatestAppend(4, std::chrono::seconds(3) + std::chrono::milliseconds(4));
                ackLatestAppend(5, std::chrono::seconds(3) + std::chrono::milliseconds(4));
                ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 1);
                ackLatestAppend(2, std::chrono::seconds(3) + std::chrono::milliseconds(5));
            } else {
                // The old-set majority {1, 2} cannot commit without a new majority.
                ackLatestAppend(2, std::chrono::seconds(3) + std::chrono::milliseconds(4));
                ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 1);
                ackLatestAppend(4, std::chrono::seconds(3) + std::chrono::milliseconds(4));
                ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 1);
                ackLatestAppend(5, std::chrono::seconds(3) + std::chrono::milliseconds(5));
            }
            ASSERT_EQ(leader.GetVolatileState()->CommitIndex, jointIndex);
            ASSERT_TRUE(leader.IsVoter(1));
            ASSERT_TRUE(leader.IsVoter(5));
            ASSERT_TRUE(leader.GetVoterIds() == (disjoint
                ? std::vector<uint32_t>{1, 2, 3, 4, 5, 6}
                : std::vector<uint32_t>{1, 2, 3, 4, 5}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    };
    run(false, false);
    run(true, false);
    run(false, true);
    run(true, true);
#endif
}
// Leadership expiration counts only voters, and in joint consensus needs a
// fresh majority of each voter set (docs/leadership-expiration.md). The quorum
// arithmetic is tested in test_quorum.cpp; this checks it on a live leader.
TEST(Configuration, leadership_expiration_counts_voters_of_both_joint_sets) {
#ifdef __linux__
    enum class EReplies { LearnersOnly, OldSetOnly, BothSets };
    auto run = [](bool disjoint, EReplies replies) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-expiration-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (disjoint ? "-disjoint-" : "-overlap-") + std::to_string(int(replies)));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        {
            auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
            std::unordered_map<uint32_t, std::shared_ptr<TEndpoint>> endpoints;
            TNodeDict peers;
            const std::vector<uint32_t> learners{4, 5, 6};
            for (uint32_t id : {2u, 3u, 4u, 5u, 6u}) {
                auto endpoint = std::make_shared<TEndpoint>();
                endpoints.emplace(id, endpoint);
                peers.emplace(id, endpoint);
            }
            TRaft leader(state, 1, peers, learners);
            const auto start = ITimeSource::Time{};
            using std::chrono::milliseconds;

            leader.ProcessTimeout(start);
            const auto prospectiveTerm = state->CurrentTerm + 1;
            leader.Process(start + milliseconds(1),
                NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm,
                        .Seqno = leader.GetVolatileState()->PreVoteSeqno},
                    TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
            leader.ProcessTimeout(start + milliseconds(2));
            leader.Process(start + milliseconds(3),
                NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm},
                    TRequestVoteResponse{.VoteGranted = 1}));
            leader.ProcessTimeout(start + milliseconds(4));
            ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
            const auto term = state->CurrentTerm;

            // Answer the newest AppendEntries sent to `source`, if any is outstanding.
            std::unordered_map<uint32_t, uint64_t> answered;
            auto ack = [&](uint32_t source, ITimeSource::Time now) {
                auto& messages = endpoints.at(source)->Messages;
                const auto request = std::find_if(messages.rbegin(), messages.rend(), [](const auto& message) {
                    return message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST);
                });
                if (request == messages.rend()) return;
                auto append = request->Cast<TAppendEntriesRequest>();
                if (answered[source] == append->Seqno) return;
                answered[source] = append->Seqno;
                leader.Process(now,
                    NewHoldedMessage(TMessageEx{.Src = source, .Dst = 1, .Term = append->Term,
                            .Seqno = append->Seqno},
                        TAppendEntriesResponse{.MatchIndex = append->PrevLogIndex + append->Nentries, .Success = 1,
                            .Padding = TAppendEntriesResponse::SupportsInstallSnapshot |
                                TAppendEntriesResponse::SupportsApplicationSnapshotInstall |
                                TAppendEntriesResponse::SupportsJointConsensus |
                                TAppendEntriesResponse::SupportsJointElectionFence}));
            };
            ack(2, start + milliseconds(5));
            ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 1);
            leader.ApproveRead(); // Send the learners a fresh committed watermark.
            for (uint32_t id : {3u, 4u, 5u, 6u}) ack(id, start + milliseconds(5));
            for (auto id : learners) ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(id));
            // The last reply of an old-set majority: the expiration counts from here
            // whenever no later voter quorum answers.
            const auto lastOldQuorum = start + milliseconds(5);

            std::vector<uint32_t> answering;
            if (replies == EReplies::LearnersOnly) {
                answering = learners;
            } else {
                const auto newVoters = disjoint
                    ? std::vector<uint32_t>{4, 5, 6} : std::vector<uint32_t>{3, 4, 5};
                ASSERT_EQ(leader.ProposeJointConfiguration(newVoters), 2);
                ASSERT_TRUE(leader.IsVoter(4));
                // An old-set majority {1, 2} keeps answering; with BothSets so
                // does a new-set majority that excludes node 1.
                answering = {2};
                if (replies == EReplies::BothSets) answering.insert(answering.end(), {4, 5});
            }

            const auto expiration = TTimeout::LeadershipExpiration;
            const auto tick = milliseconds(100);
            std::optional<ITimeSource::Time> yieldedAt;
            for (auto now = start + tick; now <= start + expiration + 5 * tick + std::chrono::seconds(3);
                    now += tick) {
                leader.ProcessTimeout(now);
                if (leader.CurrentStateName() != EState::LEADER) { yieldedAt = now; break; }
                for (auto id : answering) ack(id, now);
            }
            ASSERT_EQ(state->CurrentTerm, term); // Expiration never starts a term.
            if (replies == EReplies::BothSets) {
                ASSERT_FALSE(yieldedAt.has_value()) << "a leader with fresh majorities of both sets yielded ("
                    << (disjoint ? "disjoint" : "overlapping") << ")";
                ASSERT_EQ(leader.GetVolatileState()->CommitIndex, 2);
            } else {
                ASSERT_TRUE(yieldedAt.has_value()) << "a leader without a fresh voter quorum kept leading ("
                    << (replies == EReplies::LearnersOnly ? "learners only" : disjoint ? "old set only, disjoint" : "old set only, overlapping") << ")";
                ASSERT_GE(*yieldedAt, lastOldQuorum + expiration);
                ASSERT_LE(*yieldedAt, lastOldQuorum + expiration + tick);
                ASSERT_EQ(leader.GetVolatileState()->LeaderId, 0u);
            }
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    };
    run(false, EReplies::LearnersOnly);
    for (bool disjoint : {false, true}) {
        run(disjoint, EReplies::OldSetOnly);
        run(disjoint, EReplies::BothSets);
    }
#endif
}

#ifdef __linux__

void run_live_membership_failure_scenario(uint32_t scenario,
        const std::vector<uint32_t>& newVoters,
        const std::vector<uint32_t>& blockedJointReplicas) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-live-membership-faults-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" +
        std::to_string(scenario));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> oldVoters{1, 2, 3};
    const std::vector<uint32_t> initialLearners{4, 5, 6};
    std::vector<uint32_t> addedVoters;
    for (auto voter : newVoters)
        if (!std::binary_search(oldVoters.begin(), oldVoters.end(), voter))
            addedVoters.push_back(voter);
    std::array<std::shared_ptr<TDurableState>, 7> states{};
    std::array<std::shared_ptr<TRaft>, 7> rafts{};
    std::array<std::shared_ptr<TSnapshotRsm>, 7> applications{};
    std::array<std::shared_ptr<TRequestProcessor>, 7> processors{};
    std::array<std::array<std::shared_ptr<TEndpoint>, 7>, 7> endpoints{};
    ITimeSource::Time now{};
    uint32_t leaderId = 1;
    bool isolateNewMajority = false;
    bool isolateSnapshotReceiver = false;
    bool holdSnapshotChunks = false;
    uint32_t snapshotSenderId = 4;
    bool reorderStableAppendTo6 = false;
    TMessageHolder<TMessage> delayedStableAppend;
    std::vector<TMessageHolder<TMessage>> heldSnapshotChunks;
    bool expectSnapshotRestartRetry = false;
    bool awaitingOutOfOrderSnapshotReply = false;
    uint64_t outOfOrderSnapshotSeqno = 0;
    bool sawOutOfOrderSnapshotRejection = false;
    bool duplicateSnapshotChunkTo6 = false;
    bool holdDuplicateSnapshotReplies = false;
    bool duplicatedSnapshotChunk = false;
    std::vector<TMessageHolder<TMessage>> heldDuplicateSnapshotReplies;

    for (uint32_t id = 1; id <= 6; ++id) {
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
        states[id]->BindVoters(oldVoters);
        states[id]->Commit();
        for (uint32_t peer = 1; peer <= 6; ++peer)
            if (peer != id) endpoints[id][peer] = std::make_shared<TEndpoint>();
    }
    for (uint32_t id = 1; id <= 6; ++id) {
        TNodeDict peers;
        for (uint32_t peer = 1; peer <= 6; ++peer)
            if (peer != id) peers.emplace(peer, endpoints[id][peer]);
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers, initialLearners,
            WithoutCompactionCertificates());
        applications[id] = std::make_shared<TSnapshotRsm>();
        applications[id]->SnapshotPaddingBytes = 2 * TInstallSnapshotRequest::MaxChunkBytes + 17;
        processors[id] = std::make_shared<TRequestProcessor>(rafts[id], applications[id], peers);
    }
    for (uint32_t from = 1; from <= 6; ++from) {
        for (uint32_t to = 1; to <= 6; ++to) {
            if (from == to) continue;
            endpoints[from][to]->Route = [&, from, to](auto message) {
                if (isolateNewMajority && from == 1 &&
                    std::binary_search(blockedJointReplicas.begin(), blockedJointReplicas.end(), to)) return;
                if (isolateSnapshotReceiver && (from == 6 || to == 6)) return;
                if (reorderStableAppendTo6 && from == 4 && to == 6 &&
                    message->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST)) {
                    reorderStableAppendTo6 = false;
                    delayedStableAppend = std::move(message);
                    return;
                }
                if (expectSnapshotRestartRetry && from == snapshotSenderId && to == 6 &&
                    message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST)) {
                    const auto request = message.template Cast<TInstallSnapshotRequest>();
                    if (request->Offset > 0) {
                        awaitingOutOfOrderSnapshotReply = true;
                        outOfOrderSnapshotSeqno = request->Seqno;
                    }
                }
                if (holdDuplicateSnapshotReplies && from == 6 && to == snapshotSenderId &&
                    message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE)) {
                    heldDuplicateSnapshotReplies.push_back(std::move(message));
                    return;
                }
                if (duplicateSnapshotChunkTo6 && from == snapshotSenderId && to == 6 &&
                    message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST) &&
                    message.template Cast<TInstallSnapshotRequest>()->Offset == 0) {
                    duplicateSnapshotChunkTo6 = false;
                    auto duplicate = message;
                    holdDuplicateSnapshotReplies = true;
                    rafts[to]->Process(now, std::move(message));
                    processors[to]->ProcessCommitted();
                    rafts[to]->Process(now, std::move(duplicate));
                    processors[to]->ProcessCommitted();
                    holdDuplicateSnapshotReplies = false;
                    ASSERT_EQ(heldDuplicateSnapshotReplies.size(), size_t(2));
                    duplicatedSnapshotChunk = true;
                    while (!heldDuplicateSnapshotReplies.empty()) {
                        auto reply = std::move(heldDuplicateSnapshotReplies.back());
                        heldDuplicateSnapshotReplies.pop_back();
                        endpoints[6][snapshotSenderId]->Route(std::move(reply));
                    }
                    return;
                }
                if (awaitingOutOfOrderSnapshotReply && from == 6 && to == snapshotSenderId &&
                    message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE)) {
                    const auto response = message.template Cast<TInstallSnapshotResponse>();
                    // A chunk of an older term is answered with only the term
                    // (Seqno 0), so it cannot match an RPC of a later run.
                    if (response->Seqno == outOfOrderSnapshotSeqno || response->Seqno == 0) {
                        sawOutOfOrderSnapshotRejection = !response->Success && response->NextOffset == 0;
                        awaitingOutOfOrderSnapshotReply = false;
                        expectSnapshotRestartRetry = false;
                    }
                }
                if (holdSnapshotChunks && from == snapshotSenderId && to == 6 &&
                    message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST)) {
                    heldSnapshotChunks.push_back(std::move(message));
                    return;
                }
                rafts[to]->Process(now, std::move(message));
                processors[to]->ProcessCommitted();
            };
        }
    }
    auto tick = [&](uint32_t leaderId) {
        now += std::chrono::seconds(1);
        rafts[leaderId]->ProcessTimeout(now);
        processors[leaderId]->ProcessCommitted();
    };

    rafts[1]->ProcessTimeout(now);
    tick(1);
    tick(1);
    ASSERT_TRUE(rafts[1]->CurrentStateName() == EState::LEADER);
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < 1; ++i) tick(1);
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, 1);
    for (unsigned i = 0; i < 8; ++i) {
        bool ready = true;
        for (auto id : addedVoters) ready = ready && rafts[1]->IsLearnerCommitAcknowledged(id);
        if (ready) break;
        tick(1);
    }
    for (auto id : addedVoters) ASSERT_TRUE(rafts[1]->IsLearnerCommitAcknowledged(id));

    isolateNewMajority = true;
    const auto jointIndex = rafts[1]->ProposeJointConfiguration(newVoters);
    for (unsigned i = 0; i < 4 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick(1);
    ASSERT_TRUE(rafts[1]->GetVolatileState()->CommitIndex < jointIndex);
    ASSERT_EQ(states[2]->CommitIndex, jointIndex - 1);
    ASSERT_EQ(states[4]->CommitIndex, jointIndex - 1);
    for (uint32_t id = 2; id <= 6; ++id)
        ASSERT_TRUE((rafts[1]->GetVolatileState()->MatchIndex.at(id) >= jointIndex) ==
            !std::binary_search(blockedJointReplicas.begin(), blockedJointReplicas.end(), id));
    ASSERT_TRUE((states[4]->LastLogIndex >= jointIndex) ==
        !std::binary_search(blockedJointReplicas.begin(), blockedJointReplicas.end(), 4));
    isolateNewMajority = false;
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick(1);
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, jointIndex);
    for (unsigned i = 0; i < 8; ++i) {
        bool propagated = true;
        for (uint32_t id = 2; id <= 6; ++id) propagated = propagated && states[id]->CommitIndex >= jointIndex;
        if (propagated) break;
        tick(1);
    }
    auto jointVoters = oldVoters;
    jointVoters.insert(jointVoters.end(), newVoters.begin(), newVoters.end());
    std::sort(jointVoters.begin(), jointVoters.end());
    jointVoters.erase(std::unique(jointVoters.begin(), jointVoters.end()), jointVoters.end());
    for (uint32_t id = 1; id <= 6; ++id) {
        ASSERT_TRUE(rafts[id]->IsVoter(id) ==
            std::binary_search(jointVoters.begin(), jointVoters.end(), id));
        ASSERT_TRUE(rafts[id]->GetVoterIds() == jointVoters);
    }

    // Compact while the committed configuration is joint, then interrupt
    // installation on voter 6 and restart it with endpoints for both voter sets.
    for (unsigned i = 0; i < 8 && !rafts[1]->CheckCompactionMembershipReadiness().Ready(); ++i)
        tick(1);
    ASSERT_TRUE(rafts[1]->CheckCompactionMembershipReadiness().Ready());
    isolateSnapshotReceiver = true;
    const auto jointSnapshotTail = rafts[1]->Append(Ordinary(states[1]->CurrentTerm));
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < jointSnapshotTail; ++i)
        tick(1);
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, jointSnapshotTail);
    ASSERT_EQ(states[6]->CommitIndex, jointIndex);
    const auto jointSnapshot = rafts[1]->Compact();
    const auto jointSnapshotIndex = jointSnapshot.Index;
    ASSERT_TRUE(jointSnapshot.IsJoint());
    ASSERT_FALSE(jointSnapshot.StableConfiguration);
    ASSERT_TRUE(jointSnapshot.Voters == oldVoters);
    ASSERT_TRUE(jointSnapshot.JointVoters == newVoters);
    ASSERT_EQ(jointSnapshot.ConfigurationIndex, jointIndex);
    ASSERT_TRUE(jointSnapshotIndex > jointIndex);

    // Give the replacement leader its own copy of the same joint snapshot.
    for (unsigned i = 0; i < 8 && states[4]->CommitIndex < jointSnapshotTail; ++i) tick(1);
    ASSERT_EQ(states[4]->CommitIndex, jointSnapshotTail);
    for (unsigned i = 0; i < 8 && !rafts[4]->CheckCompactionMembershipReadiness().Ready(); ++i)
        tick(1);
    ASSERT_TRUE(rafts[4]->CheckCompactionMembershipReadiness().Ready());
    const auto followerJointSnapshot = rafts[4]->Compact();
    ASSERT_EQ(followerJointSnapshot.Index, jointSnapshotIndex);
    ASSERT_TRUE(followerJointSnapshot.IsJoint());
    ASSERT_TRUE(followerJointSnapshot.Voters == oldVoters);
    ASSERT_TRUE(followerJointSnapshot.JointVoters == newVoters);

    snapshotSenderId = 1;
    holdSnapshotChunks = true;
    isolateSnapshotReceiver = false;
    for (unsigned i = 0; i < 8 && heldSnapshotChunks.empty(); ++i) tick(1);
    ASSERT_FALSE(heldSnapshotChunks.empty());
    auto partialJointChunk = std::move(heldSnapshotChunks.front());
    heldSnapshotChunks.erase(heldSnapshotChunks.begin());
    ASSERT_EQ(partialJointChunk.Cast<TInstallSnapshotRequest>()->Offset, 0);
    ASSERT_FALSE(partialJointChunk.Cast<TInstallSnapshotRequest>()->Done & TInstallSnapshotRequest::DoneFlag);
    rafts[6]->Process(now, std::move(partialJointChunk));
    processors[6]->ProcessCommitted();
    ASSERT_EQ(states[6]->SnapshotIndex, 0);
    ASSERT_EQ(applications[6]->LastAppliedIndex, jointIndex);

    // Preserve a later chunk from the old leader. The restarted follower must
    // reject it after leadership changes, then accept a clean transfer from 4.
    for (unsigned i = 0; i < 8 && heldSnapshotChunks.empty(); ++i) tick(1);
    ASSERT_FALSE(heldSnapshotChunks.empty());
    auto staleJointChunk = std::move(heldSnapshotChunks.front());
    heldSnapshotChunks.erase(heldSnapshotChunks.begin());
    ASSERT_EQ(staleJointChunk.Cast<TInstallSnapshotRequest>()->Offset,
        TInstallSnapshotRequest::MaxChunkBytes);
    ASSERT_FALSE(staleJointChunk.Cast<TInstallSnapshotRequest>()->Done & TInstallSnapshotRequest::DoneFlag);

    processors[6].reset();
    applications[6].reset();
    rafts[6].reset();
    states[6].reset();
    states[6] = std::make_shared<TDurableState>((dir / "raft").string(), 6);
    TNodeDict jointPeers;
    for (auto voter : jointVoters)
        if (voter != 6) jointPeers.emplace(voter, endpoints[6][voter]);
    rafts[6] = std::make_shared<TRaft>(states[6], 6, jointPeers, std::vector<uint32_t>{},
        WithoutCompactionCertificates());
    applications[6] = std::make_shared<TSnapshotRsm>();
    applications[6]->SnapshotPaddingBytes = 2 * TInstallSnapshotRequest::MaxChunkBytes + 17;
    processors[6] = std::make_shared<TRequestProcessor>(rafts[6], applications[6], jointPeers);
    processors[6]->ProcessCommitted();
    ASSERT_EQ(states[6]->SnapshotIndex, 0);
    ASSERT_EQ(applications[6]->LastAppliedIndex, jointIndex);

    for (unsigned i = 0; i < 8 &&
        (rafts[1]->GetVolatileState()->MatchIndex.at(4) < states[1]->LastLogIndex ||
         rafts[1]->GetVolatileState()->CommitAckIndex.at(4) < rafts[1]->GetVolatileState()->CommitIndex); ++i)
        tick(1);
    if (!std::binary_search(newVoters.begin(), newVoters.end(), leaderId)) {
        rafts[leaderId]->TransferLeadership(4, now);
        ASSERT_TRUE(rafts[leaderId]->CurrentStateName() == EState::FOLLOWER);
        leaderId = 4;
        for (unsigned i = 0; i < 4 && rafts[leaderId]->CurrentStateName() != EState::LEADER; ++i)
            tick(leaderId);
        ASSERT_TRUE(rafts[leaderId]->CurrentStateName() == EState::LEADER);
    }
    snapshotSenderId = leaderId;
    for (unsigned i = 0; i < 8 && rafts[leaderId]->GetVolatileState()->CommitIndex < states[leaderId]->LastLogIndex; ++i)
        tick(leaderId); // Commit the current-term entry under both majorities.
    ASSERT_TRUE(rafts[leaderId]->GetVolatileState()->CommitIndex > jointIndex);

    snapshotSenderId = 1;
    expectSnapshotRestartRetry = true;
    holdSnapshotChunks = false;
    endpoints[1][6]->Route(std::move(staleJointChunk));
    ASSERT_TRUE(sawOutOfOrderSnapshotRejection);
    ASSERT_EQ(states[6]->SnapshotIndex, 0);

    snapshotSenderId = leaderId;
    expectSnapshotRestartRetry = false;
    awaitingOutOfOrderSnapshotReply = false;
    heldSnapshotChunks.clear(); // Discard undelivered chunks from the new leader's first attempt.
    duplicateSnapshotChunkTo6 = scenario == 1;
    for (unsigned i = 0; i < 48 && states[6]->SnapshotIndex < jointSnapshotIndex; ++i) tick(leaderId);
    ASSERT_EQ(states[6]->SnapshotIndex, jointSnapshotIndex);
    ASSERT_TRUE(rafts[6]->GetVoterIds() == jointVoters);
    ASSERT_TRUE(rafts[6]->IsVoter(6));
    ASSERT_TRUE(states[6]->GetBoundVoters() == oldVoters);
    ASSERT_TRUE(states[6]->GetSnapshot()->IsJoint());
    ASSERT_TRUE(states[6]->GetSnapshot()->JointVoters == newVoters);
    ASSERT_EQ(states[6]->GetSnapshot()->ConfigurationIndex, jointIndex);
    ASSERT_EQ(applications[6]->LastAppliedIndex, jointSnapshotIndex);
    if (scenario == 1) {
        ASSERT_TRUE(duplicatedSnapshotChunk);
        ASSERT_TRUE(heldDuplicateSnapshotReplies.empty());
    }

    reorderStableAppendTo6 = scenario == 1;
    const auto stableIndex = rafts[leaderId]->FinalizeConfiguration();
    for (unsigned i = 0; i < 8 && rafts[leaderId]->GetVolatileState()->CommitIndex < stableIndex; ++i) tick(leaderId);
    ASSERT_EQ(rafts[leaderId]->GetVolatileState()->CommitIndex, stableIndex);
    for (unsigned i = 0; i < 8; ++i) {
        bool propagated = true;
        for (uint32_t id = 1; id <= 6; ++id) propagated = propagated && states[id]->CommitIndex >= stableIndex;
        if (propagated) break;
        tick(leaderId);
    }
    for (uint32_t id = 1; id <= 6; ++id) {
        ASSERT_TRUE(rafts[id]->GetVoterIds() == newVoters);
        ASSERT_TRUE(rafts[id]->IsVoter(id) ==
            std::binary_search(newVoters.begin(), newVoters.end(), id));
        ASSERT_TRUE(states[id]->GetBoundVoters() == oldVoters);
    }
    if (scenario == 1) {
        ASSERT_TRUE(bool(delayedStableAppend));
        const auto delayed = delayedStableAppend.Cast<TAppendEntriesRequest>();
        const auto delayedCommit = delayed->LeaderCommit &
            ~TAppendEntriesRequest::JointElectionFenceLeader;
        ASSERT_TRUE(delayedCommit < stableIndex);
        ASSERT_TRUE(states[6]->CommitIndex >= stableIndex);

        // Deliver an older stable-entry replication after a newer one reached
        // this follower, then replay the same RPC. Neither stale commit metadata
        // nor a duplicate append may roll back the committed voter set or log.
        const auto committedBeforeReplay = states[6]->CommitIndex;
        const auto lastLogBeforeReplay = states[6]->LastLogIndex;
        auto duplicate = delayedStableAppend;
        endpoints[4][6]->Route(std::move(delayedStableAppend));
        endpoints[4][6]->Route(std::move(duplicate));
        ASSERT_EQ(states[6]->CommitIndex, committedBeforeReplay);
        ASSERT_EQ(states[6]->LastLogIndex, lastLogBeforeReplay);
        ASSERT_TRUE(rafts[6]->GetVoterIds() == newVoters);
    }

    for (unsigned i = 0; i < 8; ++i) {
        bool safe = true;
        for (auto voter : newVoters)
            safe = safe && rafts[voter]->GetVolatileState()->CompactionSafeConfigurationIndex >= stableIndex;
        if (safe) break;
        tick(leaderId);
    }
    for (auto voter : newVoters)
        ASSERT_TRUE(rafts[voter]->GetVolatileState()->CompactionSafeConfigurationIndex >= stableIndex);

    // Keep a newly promoted voter behind the log, then compact on the new
    // leader. Its application image spans multiple chunks so restart loses a
    // real partial transfer rather than a complete one-chunk snapshot.
    isolateSnapshotReceiver = true;
    const auto tailBeforeSnapshot = rafts[leaderId]->Append(Ordinary(states[leaderId]->CurrentTerm));
    for (unsigned i = 0; i < 8 && rafts[leaderId]->GetVolatileState()->CommitIndex < tailBeforeSnapshot; ++i)
        tick(leaderId);
    ASSERT_EQ(rafts[leaderId]->GetVolatileState()->CommitIndex, tailBeforeSnapshot);
    for (unsigned i = 0; i < 8 && states[5]->CommitIndex < tailBeforeSnapshot; ++i) tick(leaderId);
    ASSERT_EQ(states[5]->CommitIndex, tailBeforeSnapshot);
    ASSERT_EQ(states[6]->CommitIndex, stableIndex);
    const auto snapshot = rafts[leaderId]->Compact();
    const auto snapshotIndex = snapshot.Index;
    ASSERT_TRUE(snapshot.StableConfiguration);
    ASSERT_TRUE(snapshot.Voters == newVoters);
    ASSERT_EQ(snapshot.ConfigurationIndex, stableIndex);
    ASSERT_TRUE(snapshotIndex > stableIndex);
    ASSERT_TRUE(states[4]->GetBoundVoters() == oldVoters);
    const auto followerSnapshot = rafts[5]->Compact();
    ASSERT_EQ(followerSnapshot.Index, snapshotIndex);
    ASSERT_TRUE(followerSnapshot.StableConfiguration);

    const auto replacementSnapshotLeaderId = newVoters.front() == 4
        ? newVoters[1] : newVoters.front();
    for (unsigned i = 0; i < 8 &&
        states[replacementSnapshotLeaderId]->CommitIndex < tailBeforeSnapshot; ++i) tick(leaderId);
    ASSERT_EQ(states[replacementSnapshotLeaderId]->CommitIndex, tailBeforeSnapshot);
    for (unsigned i = 0; i < 8 &&
        !rafts[replacementSnapshotLeaderId]->CheckCompactionMembershipReadiness().Ready(); ++i)
        tick(leaderId);
    ASSERT_TRUE(rafts[replacementSnapshotLeaderId]->CheckCompactionMembershipReadiness().Ready());
    const auto replacementSnapshot = rafts[replacementSnapshotLeaderId]->Compact();
    ASSERT_EQ(replacementSnapshot.Index, snapshotIndex);
    ASSERT_TRUE(replacementSnapshot.StableConfiguration);
    ASSERT_TRUE(replacementSnapshot.Voters == newVoters);

    holdSnapshotChunks = true;
    isolateSnapshotReceiver = false;
    for (unsigned i = 0; i < 8 && heldSnapshotChunks.empty(); ++i) tick(leaderId);
    ASSERT_FALSE(heldSnapshotChunks.empty());
    auto partialChunk = std::move(heldSnapshotChunks.front());
    heldSnapshotChunks.erase(heldSnapshotChunks.begin());
    ASSERT_FALSE(partialChunk.Cast<TInstallSnapshotRequest>()->Done & TInstallSnapshotRequest::DoneFlag);
    rafts[6]->Process(now, std::move(partialChunk));
    processors[6]->ProcessCommitted();
    ASSERT_EQ(states[6]->SnapshotIndex, jointSnapshotIndex);
    ASSERT_EQ(applications[6]->LastAppliedIndex, stableIndex);

    // Hold a later chunk so it can be replayed after the follower restarts;
    // if leadership changes during the restart, it must also be rejected stale.
    for (unsigned i = 0; i < 8 && heldSnapshotChunks.empty(); ++i) tick(leaderId);
    ASSERT_FALSE(heldSnapshotChunks.empty());
    auto staleStableChunk = std::move(heldSnapshotChunks.front());
    heldSnapshotChunks.erase(heldSnapshotChunks.begin());
    ASSERT_EQ(staleStableChunk.Cast<TInstallSnapshotRequest>()->Offset,
        TInstallSnapshotRequest::MaxChunkBytes);
    ASSERT_FALSE(staleStableChunk.Cast<TInstallSnapshotRequest>()->Done & TInstallSnapshotRequest::DoneFlag);

    auto restartVoter = [&](uint32_t id) {
        processors[id].reset();
        applications[id].reset();
        rafts[id].reset();
        states[id].reset();
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
        TNodeDict peers;
        for (auto voter : newVoters)
            if (voter != id) peers.emplace(voter, endpoints[id][voter]);
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers, std::vector<uint32_t>{},
            WithoutCompactionCertificates());
        applications[id] = std::make_shared<TSnapshotRsm>();
        applications[id]->SnapshotPaddingBytes = 2 * TInstallSnapshotRequest::MaxChunkBytes + 17;
        processors[id] = std::make_shared<TRequestProcessor>(rafts[id], applications[id], peers);
        processors[id]->ProcessCommitted();
    };
    restartVoter(6); // Partial transfer bytes are volatile and disappear here.
    ASSERT_EQ(states[6]->SnapshotIndex, jointSnapshotIndex);
    ASSERT_EQ(applications[6]->LastAppliedIndex, stableIndex);
    sawOutOfOrderSnapshotRejection = false;
    duplicatedSnapshotChunk = false;
    const auto previousSnapshotLeaderTerm = states[leaderId]->CurrentTerm;
    snapshotSenderId = replacementSnapshotLeaderId;
    for (unsigned i = 0; i < 16 &&
        rafts[replacementSnapshotLeaderId]->CurrentStateName() != EState::LEADER; ++i)
        tick(replacementSnapshotLeaderId);
    ASSERT_TRUE(rafts[replacementSnapshotLeaderId]->CurrentStateName() == EState::LEADER);
    if (replacementSnapshotLeaderId != leaderId) {
        ASSERT_TRUE(rafts[leaderId]->CurrentStateName() == EState::FOLLOWER);
        ASSERT_TRUE(states[replacementSnapshotLeaderId]->CurrentTerm > previousSnapshotLeaderTerm);
    }
    for (unsigned i = 0; i < 8 &&
        rafts[replacementSnapshotLeaderId]->GetVolatileState()->CommitIndex <
            states[replacementSnapshotLeaderId]->LastLogIndex; ++i)
        tick(replacementSnapshotLeaderId);
    ASSERT_TRUE(rafts[replacementSnapshotLeaderId]->GetVolatileState()->CommitIndex > stableIndex);

    snapshotSenderId = leaderId;
    expectSnapshotRestartRetry = true;
    holdSnapshotChunks = false;
    endpoints[leaderId][6]->Route(std::move(staleStableChunk));
    ASSERT_TRUE(sawOutOfOrderSnapshotRejection);
    ASSERT_EQ(states[6]->SnapshotIndex, jointSnapshotIndex);

    snapshotSenderId = replacementSnapshotLeaderId;
    expectSnapshotRestartRetry = false;
    awaitingOutOfOrderSnapshotReply = false;
    heldSnapshotChunks.clear(); // Drop undelivered chunks from the new leader's first attempt.
    duplicateSnapshotChunkTo6 = scenario == 1;
    for (unsigned i = 0; i < 48 && states[6]->SnapshotIndex < snapshotIndex; ++i)
        tick(replacementSnapshotLeaderId);
    ASSERT_EQ(states[6]->SnapshotIndex, snapshotIndex);
    if (scenario == 1) {
        ASSERT_TRUE(duplicatedSnapshotChunk);
        ASSERT_TRUE(heldDuplicateSnapshotReplies.empty());
    }
    ASSERT_TRUE(rafts[6]->IsVoter(6));
    ASSERT_TRUE(rafts[6]->GetVoterIds() == newVoters);
    ASSERT_TRUE(states[6]->GetBoundVoters() == oldVoters);
    ASSERT_TRUE(states[6]->GetSnapshot()->StableConfiguration);
    ASSERT_TRUE(states[6]->GetSnapshot()->Voters == newVoters);
    ASSERT_EQ(states[6]->GetSnapshot()->ConfigurationIndex, stableIndex);
    ASSERT_EQ(applications[6]->LastAppliedIndex, snapshotIndex);
    ASSERT_TRUE(rafts[replacementSnapshotLeaderId]->GetVolatileState()->MatchIndex.at(6) >= snapshotIndex);

    // Replicate a tail after installation, then restart again to prove the
    // remote snapshot and final voter identity recover together.
    const auto tailAfterSnapshot = rafts[replacementSnapshotLeaderId]->Append(
        Ordinary(states[replacementSnapshotLeaderId]->CurrentTerm));
    for (unsigned i = 0; i < 8 &&
        rafts[replacementSnapshotLeaderId]->GetVolatileState()->CommitIndex < tailAfterSnapshot; ++i)
        tick(replacementSnapshotLeaderId);
    for (unsigned i = 0; i < 8 && states[6]->CommitIndex < tailAfterSnapshot; ++i)
        tick(replacementSnapshotLeaderId);
    ASSERT_EQ(states[6]->CommitIndex, tailAfterSnapshot);
    restartVoter(6);
    ASSERT_TRUE(rafts[6]->GetVoterIds() == newVoters);
    ASSERT_TRUE(rafts[6]->IsVoter(6));
    ASSERT_TRUE(states[6]->GetBoundVoters() == oldVoters);
    ASSERT_EQ(states[6]->SnapshotIndex, snapshotIndex);
    ASSERT_EQ(applications[6]->LastAppliedIndex, tailAfterSnapshot);

    // Restart every replica with endpoints only for the final voter set.
    processors = {};
    applications = {};
    rafts = {};
    states = {};
    for (uint32_t id = 1; id <= 6; ++id)
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
    for (uint32_t id = 1; id <= 6; ++id) {
        TNodeDict peers;
        for (auto voter : newVoters)
            if (voter != id) peers.emplace(voter, std::make_shared<TEndpoint>());
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers, std::vector<uint32_t>{},
            WithoutCompactionCertificates());
        ASSERT_TRUE(rafts[id]->GetVoterIds() == newVoters);
        ASSERT_TRUE(rafts[id]->IsVoter(id) ==
            std::binary_search(newVoters.begin(), newVoters.end(), id));
        ASSERT_TRUE(rafts[id]->GetVolatileState()->CommitIndex >= stableIndex);
        if (std::binary_search(newVoters.begin(), newVoters.end(), id))
            ASSERT_TRUE(rafts[id]->GetVolatileState()->CommitIndex >= snapshotIndex);
        if (states[id]->SnapshotIndex >= snapshotIndex) {
            const auto snapshot = states[id]->GetSnapshot();
            ASSERT_TRUE(snapshot && snapshot->StableConfiguration);
            ASSERT_TRUE(snapshot->Voters == newVoters);
            ASSERT_EQ(snapshot->ConfigurationIndex, stableIndex);
        }
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}
#endif
TEST(Configuration, live_membership_fault_scenarios_transfer_finalize_and_restart) {
#ifdef __linux__
    run_live_membership_failure_scenario(0, {4, 5, 6}, {5, 6});
    run_live_membership_failure_scenario(1, {2, 4, 6}, {4, 6});
    // Keep a majority of the new disjoint voter set reachable while the old
    // set has only its leader. Joint commitment must still wait for the old
    // majority before the transition can take effect.
    run_live_membership_failure_scenario(2, {4, 5, 6}, {2, 3});

    // Exercise both remaining one-member overlaps between the original voter
    // set {1, 2, 3} and a promoted set that keeps voters 4 and 6. The first
    // partition leaves the new majority available but withholds the old one;
    // the second leaves the old majority available but withholds the new one.
    const std::array<std::pair<std::vector<uint32_t>, std::vector<uint32_t>>, 2> schedules{{
        {{1, 4, 6}, {2, 3}},
        {{3, 4, 6}, {4, 6}},
    }};
    for (size_t i = 0; i < schedules.size(); ++i)
        run_live_membership_failure_scenario(uint32_t(i + 3),
            schedules[i].first, schedules[i].second);
#endif
}
TEST(Configuration, live_disjoint_joint_entry_waits_for_old_majority_over_network) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-old-partition-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> oldVoters{1, 2, 3};
    const std::vector<uint32_t> newVoters{4, 5, 6};
    std::array<std::shared_ptr<TDurableState>, 7> states{};
    std::array<std::shared_ptr<TRaft>, 7> rafts{};
    std::array<std::array<std::shared_ptr<TEndpoint>, 7>, 7> endpoints{};
    ITimeSource::Time now{};
    bool isolateOldPeers = false;

    for (uint32_t id = 1; id <= 6; ++id) {
        states[id] = std::make_shared<TDurableState>((dir / "raft").string(), id);
        states[id]->BindVoters(oldVoters);
        states[id]->Commit();
        for (uint32_t peer = 1; peer <= 6; ++peer)
            if (peer != id) endpoints[id][peer] = std::make_shared<TEndpoint>();
    }
    for (uint32_t id = 1; id <= 6; ++id) {
        TNodeDict peers;
        for (uint32_t peer = 1; peer <= 6; ++peer)
            if (peer != id) peers.emplace(peer, endpoints[id][peer]);
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers, newVoters);
    }
    for (uint32_t id = 1; id <= 6; ++id)
        rafts[id]->SetLocalApplicationSnapshotInstallSupport(true);
    for (uint32_t from = 1; from <= 6; ++from) {
        for (uint32_t to = 1; to <= 6; ++to) {
            if (from == to) continue;
            endpoints[from][to]->Route = [&, from, to](auto message) {
                if (isolateOldPeers && from == 1 && (to == 2 || to == 3)) return;
                rafts[to]->Process(now, std::move(message));
            };
        }
    }
    auto tick = [&] {
        now += std::chrono::seconds(1);
        rafts[1]->ProcessTimeout(now);
    };
    rafts[1]->ProcessTimeout(now);
    tick();
    tick();
    ASSERT_TRUE(rafts[1]->CurrentStateName() == EState::LEADER);
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < 1; ++i) tick();
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, 1);
    for (unsigned i = 0; i < 8; ++i) {
        bool ready = true;
        for (auto id : newVoters) ready = ready && rafts[1]->IsLearnerCommitAcknowledged(id);
        if (ready) break;
        tick();
    }
    for (auto id : newVoters) ASSERT_TRUE(rafts[1]->IsLearnerCommitAcknowledged(id));

    isolateOldPeers = true;
    const auto jointIndex = rafts[1]->ProposeJointConfiguration(newVoters);
    for (unsigned i = 0; i < 4 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick();
    ASSERT_TRUE(rafts[1]->GetVolatileState()->CommitIndex < jointIndex);
    for (auto id : newVoters) {
        ASSERT_TRUE(rafts[1]->GetVolatileState()->MatchIndex.at(id) >= jointIndex);
        ASSERT_TRUE(rafts[id]->IsVoter(id));
        ASSERT_EQ(states[id]->CommitIndex, jointIndex - 1);
    }
    ASSERT_TRUE(rafts[1]->GetVolatileState()->MatchIndex.at(2) < jointIndex);
    ASSERT_TRUE(rafts[1]->GetVolatileState()->MatchIndex.at(3) < jointIndex);

    isolateOldPeers = false;
    for (unsigned i = 0; i < 8 && rafts[1]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick();
    ASSERT_EQ(rafts[1]->GetVolatileState()->CommitIndex, jointIndex);
    for (unsigned i = 0; i < 8; ++i) {
        bool propagated = true;
        for (uint32_t id = 1; id <= 6; ++id) propagated = propagated && states[id]->CommitIndex >= jointIndex;
        if (propagated) break;
        tick();
    }
    for (uint32_t id = 1; id <= 6; ++id) {
        ASSERT_EQ(states[id]->CommitIndex, jointIndex);
        ASSERT_TRUE(rafts[id]->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5, 6}));
    }

    rafts = {};
    states = {};
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, joint_strong_read_waits_for_both_disjoint_majorities) {
#ifdef __linux__
    auto run = [](bool newMajorityFirst) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-read-quorum-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (newMajorityFirst ? "-new" : "-old"));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        {
            auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
            state->BindVoters({1, 2, 3});
            state->CurrentTerm = 2;
            state->Commit();
            const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0,
                {1, 2, 3}, {4, 5, 6}};
            state->Append(EncodeConfigurationEntry(joint));
            state->CommitIndex = 1;
            state->Commit();

            std::unordered_map<uint32_t, std::shared_ptr<TEndpoint>> endpoints;
            TNodeDict peers;
            for (uint32_t id : {1, 2, 3, 5, 6}) {
                auto endpoint = std::make_shared<TEndpoint>();
                endpoints.emplace(id, endpoint);
                peers.emplace(id, endpoint);
            }
            auto raft = std::make_shared<TRaft>(state, 4, peers);
            auto application = std::make_shared<TDummyRsm>();
            TRequestProcessor processor(raft, application, {});
            processor.ProcessCommitted();

            const auto now = ITimeSource::Time{};
            raft->ProcessTimeout(now);
            ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
            const auto prospectiveTerm = state->CurrentTerm + 1;
            for (uint32_t voter : {1, 2, 5})
                raft->Process(now + std::chrono::milliseconds(1),
                    NewHoldedMessage(TMessageEx{.Src = voter, .Dst = 4, .Term = state->CurrentTerm,
                            .Seqno = raft->GetVolatileState()->PreVoteSeqno},
                        TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
            raft->ProcessTimeout(now + std::chrono::milliseconds(2));
            for (uint32_t voter : {1, 2, 5})
                raft->Process(now + std::chrono::milliseconds(3),
                    NewHoldedMessage(TMessageEx{.Src = voter, .Dst = 4, .Term = state->CurrentTerm},
                        TRequestVoteResponse{.VoteGranted = 1}));
            raft->ProcessTimeout(now + std::chrono::milliseconds(4));
            ASSERT_TRUE(raft->CurrentStateName() == EState::LEADER);
            ASSERT_EQ(raft->GetLastIndex(), 2);

            auto acknowledgeLatestAppend = [&](uint32_t voter, int responseMillis) {
                auto& messages = endpoints.at(voter)->Messages;
                const auto request = std::find_if(messages.rbegin(), messages.rend(), [](const auto& item) {
                    return item->Type == uint32_t(EMessageType::APPEND_ENTRIES_REQUEST);
                });
                EXPECT_TRUE(request != messages.rend());
                const auto append = request->Cast<TAppendEntriesRequest>();
                const auto matchIndex = append->PrevLogIndex + append->Nentries;
                raft->Process(now + std::chrono::milliseconds(responseMillis),
                    NewHoldedMessage(TMessageEx{.Src = voter, .Dst = 4, .Term = append->Term,
                        .Seqno = append->Seqno},
                        TAppendEntriesResponse{.MatchIndex = matchIndex, .Success = 1,
                            .Padding = TAppendEntriesResponse::SupportsInstallSnapshot |
                                TAppendEntriesResponse::SupportsApplicationSnapshotInstall}));
                return matchIndex;
            };

            raft->ProcessTimeout(now + std::chrono::milliseconds(3));
            // The new leader first probes the known joint prefix. ACK those
            // probes, then let it replicate its current-term no-op.
            ASSERT_EQ(acknowledgeLatestAppend(1, 4), 1);
            ASSERT_EQ(acknowledgeLatestAppend(2, 4), 1);
            ASSERT_EQ(acknowledgeLatestAppend(5, 4), 1);
            raft->ProcessTimeout(now + std::chrono::milliseconds(5));
            ASSERT_EQ(acknowledgeLatestAppend(1, 6), 2);
            ASSERT_EQ(acknowledgeLatestAppend(2, 6), 2);
            ASSERT_EQ(acknowledgeLatestAppend(5, 6), 2);
            ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 2);
            processor.ProcessCommitted();
            processor.ProcessWaiting();
            ASSERT_EQ(application->LastAppliedIndex, 2);

            auto replyTo = std::make_shared<TEndpoint>();
            auto read = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + sizeof(int64_t));
            read->Cookie = 41;
            read->Flags = TCommandRequest::EConsistent;
            const int64_t readKey = 0;
            memcpy(read->Data, &readKey, sizeof(readKey));
            processor.OnCommandRequest(read, replyTo);

            if (newMajorityFirst) {
                acknowledgeLatestAppend(5, 5); // New majority alone cannot confirm the read.
                processor.ProcessWaiting();
                ASSERT_TRUE(replyTo->Messages.empty());
                acknowledgeLatestAppend(1, 6); // One old vote is still short of its majority.
                processor.ProcessWaiting();
                ASSERT_TRUE(replyTo->Messages.empty());
                acknowledgeLatestAppend(2, 7);
            } else {
                acknowledgeLatestAppend(1, 5);
                acknowledgeLatestAppend(2, 5); // Old majority alone cannot confirm the read.
                processor.ProcessWaiting();
                ASSERT_TRUE(replyTo->Messages.empty());
                acknowledgeLatestAppend(5, 6);
            }
            processor.ProcessCommitted();
            processor.ProcessWaiting();
            ASSERT_EQ(replyTo->Messages.size(), 1);
            ASSERT_EQ(replyTo->Messages.front().Cast<TCommandResponse>()->Cookie, 41);
        }
        std::error_code ignored;
        std::filesystem::remove_all(dir, ignored);
    };
    run(false);
    run(true);
#endif
}
TEST(Configuration, timeout_now_retries_and_falls_back_under_joint_quorum) {
#ifdef __linux__
    for (const bool deliverRetry : {false, true}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-transfer-failure-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (deliverRetry ? "-retry" : "-fallback"));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        const auto name = (dir / "raft").string();
        {
            auto toLearner = std::make_shared<TEndpoint>();
            auto toLeader = std::make_shared<TEndpoint>();
            auto leaderState = std::make_shared<TDurableState>(name, 1);
            auto learnerState = std::make_shared<TDurableState>(name, 2);
            TRaft leader(leaderState, 1, {{2, toLearner}}, {2});
            TRaft learner(learnerState, 2, {{1, toLeader}}, {2});
            leader.SetLocalApplicationSnapshotInstallSupport(true);
            learner.SetLocalApplicationSnapshotInstallSupport(true);
            const auto start = ITimeSource::Time{};
            auto rpcNow = start;
            unsigned timeoutNowRequests = 0;
            bool timeoutNowDropped = false;
            toLearner->Route = [&](auto message) {
                if (message->Type == uint32_t(EMessageType::TIMEOUT_NOW_REQUEST)) {
                    ++timeoutNowRequests;
                    if (timeoutNowRequests == 1 || !deliverRetry) {
                        timeoutNowDropped = true;
                        return;
                    }
                }
                learner.Process(rpcNow, std::move(message));
            };
            toLeader->Route = [&](auto message) { leader.Process(rpcNow, std::move(message)); };
            auto leaderTimeout = [&](std::chrono::milliseconds offset) {
                rpcNow = start + offset;
                leader.ProcessTimeout(rpcNow);
            };
            auto learnerTimeout = [&](std::chrono::milliseconds offset) {
                rpcNow = start + offset;
                learner.ProcessTimeout(rpcNow);
            };

            leader.ProcessTimeout(start);
            leaderTimeout(std::chrono::seconds(10)); // Commit the leader's current-term no-op.
            ASSERT_TRUE(leader.IsLearnerCommitAcknowledged(2));
            const auto jointIndex = leader.ProposeJointConfiguration({2});
            leaderTimeout(std::chrono::seconds(20));
            leaderTimeout(std::chrono::seconds(30));
            leaderTimeout(std::chrono::seconds(40)); // Propagate the committed joint watermark.
            ASSERT_EQ(learnerState->CommitIndex, jointIndex);

            rpcNow = start + std::chrono::seconds(41);
            leader.TransferLeadership(2, rpcNow);
            ASSERT_TRUE(timeoutNowDropped);
            ASSERT_EQ(timeoutNowRequests, 1);
            ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
            ASSERT_TRUE(learner.CurrentStateName() == EState::FOLLOWER);

            if (deliverRetry) {
                leaderTimeout(std::chrono::seconds(41) + std::chrono::milliseconds(999));
                ASSERT_EQ(timeoutNowRequests, 1);
                leaderTimeout(std::chrono::seconds(42)); // Retry before the election timeout.
                ASSERT_EQ(timeoutNowRequests, 2);
                ASSERT_TRUE(learner.CurrentStateName() == EState::CANDIDATE);
                ASSERT_EQ(leader.GetState()->CurrentTerm, learner.GetState()->CurrentTerm);
                ASSERT_TRUE(leader.CurrentStateName() == EState::FOLLOWER);
                learnerTimeout(std::chrono::seconds(42) + std::chrono::milliseconds(1));
                ASSERT_TRUE(learner.CurrentStateName() == EState::LEADER);
                leaderTimeout(std::chrono::seconds(43));
                ASSERT_EQ(timeoutNowRequests, 2); // The higher term cancels transfer retries.
            } else {
                // If every request is lost, the old leader's ordinary election
                // timer still lets it recover under the active joint quorum.
                leaderTimeout(std::chrono::seconds(55));
                leaderTimeout(std::chrono::seconds(55) + std::chrono::milliseconds(1));
                leaderTimeout(std::chrono::seconds(55) + std::chrono::milliseconds(2));
                ASSERT_TRUE(leader.CurrentStateName() == EState::LEADER);
                ASSERT_TRUE(learner.CurrentStateName() == EState::FOLLOWER);
            }
            ASSERT_TRUE(leader.GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}
TEST(Configuration, old_side_node_with_pending_stable_successor_does_not_campaign) {
#ifdef __linux__
    // Elections use the latest configuration in the log (Raft paper,
    // section 6). Node 3 holds the stable successor {4, 5, 6}, which leaves it
    // out, so it no longer campaigns, even though the successor is not
    // committed; a node in the new set leads instead. (Before, the committed
    // joint configuration governed until the successor committed, and node 3
    // led and then transferred leadership.)
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-stable-no-campaign-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {4, 5, 6}};
    TSnapshot jointSnapshot{1, 2, joint.OldVoters, "1"};
    jointSnapshot.JointVoters = joint.NewVoters;
    jointSnapshot.ConfigurationIndex = 1;
    jointSnapshot.ConfigurationTerm = 2;
    const TConfigurationRecord stable{EConfigurationPhase::Stable, 3, 1, 2, joint.OldVoters, joint.NewVoters};
    auto state = std::make_shared<TDurableState>(name, 3);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 4;
    state->InstallSnapshot(jointSnapshot);
    state->Append(EncodeConfigurationEntry(stable));
    state->Commit();
    auto toOne = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, toOne}, {2, std::make_shared<TEndpoint>()}, {4, std::make_shared<TEndpoint>()},
        {5, std::make_shared<TEndpoint>()}, {6, std::make_shared<TEndpoint>()}};
    TRaft raft(state, 3, peers);
    ASSERT_TRUE(raft.GetConfigurationState().HasUncommittedConfiguration());
    ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{4, 5, 6}));
    ASSERT_FALSE(raft.IsVoter(3));
    for (int i = 1; i <= 5; ++i) raft.ProcessTimeout(ITimeSource::Time{} + std::chrono::hours(i));
    ASSERT_TRUE(raft.CurrentStateName() == EState::FOLLOWER);
    ASSERT_EQ(state->CurrentTerm, 4);
    ASSERT_TRUE(std::none_of(toOne->Messages.begin(), toOne->Messages.end(), [](const auto& message) {
        return message->Type == uint32_t(EMessageType::PRE_VOTE_REQUEST) ||
            message->Type == uint32_t(EMessageType::REQUEST_VOTE_REQUEST);
    }));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, stable_membership_compaction_recovers_active_voters) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-membership-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    TSnapshot snapshot;
    uint64_t stableIndex = 0;
    {
        auto leaderState = std::make_shared<TDurableState>(name, 1);
        auto addedState = std::make_shared<TDurableState>(name, 2);
        auto toAdded = std::make_shared<TEndpoint>();
        auto toLeader = std::make_shared<TEndpoint>();
        auto leader = std::make_shared<TRaft>(leaderState, 1, TNodeDict{{2, toAdded}}, std::vector<uint32_t>{2},
            WithoutCompactionCertificates());
        auto added = std::make_shared<TRaft>(addedState, 2, TNodeDict{{1, toLeader}}, std::vector<uint32_t>{2},
            WithoutCompactionCertificates());
        auto leaderApp = std::make_shared<TSnapshotRsm>();
        auto addedApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor leaderProcessor(leader, leaderApp, {{2, toAdded}});
        TRequestProcessor addedProcessor(added, addedApp, {{1, toLeader}});
        ITimeSource::Time now{};
        bool dropConfigurationBarrier = false;
        bool dropConfigurationBarrierResponse = false;
        bool maskConfigurationBarrierCapability = false;
        unsigned configurationBarrierRequests = 0, droppedConfigurationBarriers = 0;
        unsigned configurationBarrierResponses = 0, acceptedConfigurationBarriers = 0;
        unsigned droppedConfigurationBarrierResponses = 0;
        toAdded->Route = [&](auto message) {
            if (message->Type == uint32_t(EMessageType::CONFIGURATION_BARRIER_REQUEST)) {
                ++configurationBarrierRequests;
                if (dropConfigurationBarrier) { ++droppedConfigurationBarriers; return; }
            }
            added->Process(now, std::move(message));
            addedProcessor.ProcessCommitted();
        };
        toLeader->Route = [&](auto message) {
            if (message->Type == uint32_t(EMessageType::CONFIGURATION_BARRIER_RESPONSE)) {
                ++configurationBarrierResponses;
                if (message.template Cast<TConfigurationBarrierResponse>()->Accepted)
                    ++acceptedConfigurationBarriers;
                if (dropConfigurationBarrierResponse) {
                    ++droppedConfigurationBarrierResponses;
                    return;
                }
            }
            if (maskConfigurationBarrierCapability &&
                message->Type == uint32_t(EMessageType::APPEND_ENTRIES_RESPONSE)) {
                auto response = message.template Cast<TAppendEntriesResponse>();
                response->Padding &= ~TAppendEntriesResponse::SupportsConfigurationBarrier;
            }
            leader->Process(now, std::move(message));
            leaderProcessor.ProcessCommitted();
        };
        auto pump = [&] {
            now += std::chrono::seconds(10);
            leader->ProcessTimeout(now);
            leaderProcessor.ProcessCommitted();
            addedProcessor.ProcessCommitted();
        };

        leader->ProcessTimeout(now);
        ASSERT_EQ(leader->CurrentStateName(), EState::LEADER);
        leaderProcessor.ProcessCommitted();
        pump(); // Learner acknowledges the leader's committed bootstrap boundary.
        ASSERT_TRUE(leader->GetVolatileState()->MatchIndex.contains(2));
        ASSERT_EQ(leader->GetVolatileState()->MatchIndex.at(2), leaderState->LastLogIndex);
        ASSERT_EQ(leader->GetVolatileState()->CommitAckIndex.at(2),
            leader->GetVolatileState()->CommitIndex);
        ASSERT_TRUE(leader->IsLearnerCommitAcknowledged(2));

        const auto jointIndex = leader->ProposeJointConfiguration({1, 2});
        pump(); // Commit locally; the peer has not received the commit watermark yet.
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, jointIndex);
        ASSERT_TRUE(addedState->CommitIndex < jointIndex);
        const auto beforeUngossipedJointCompact = static_cast<TStateFields>(*leaderState);
        Reject([&] { leader->Compact(); });
        ASSERT_TRUE(static_cast<TStateFields>(*leaderState) == beforeUngossipedJointCompact);
        maskConfigurationBarrierCapability = true;
        pump(); // A legacy peer can acknowledge the commit without advertising the new RPC.
        ASSERT_EQ(addedState->CommitIndex, jointIndex);
        ASSERT_EQ(configurationBarrierRequests, 0);
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, 0);
        Reject([&] { added->Compact(); });

        maskConfigurationBarrierCapability = false;
        dropConfigurationBarrier = true;
        pump(); // The fresh capability ACK permits the leader to send the barrier.
        ASSERT_EQ(droppedConfigurationBarriers, 1);
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, 0);
        Reject([&] { added->Compact(); }); // A local commit alone cannot prove peer ACKs.
        dropConfigurationBarrier = false;
        pump(); // Retry the dropped leader certificate and acknowledge it.
        ASSERT_EQ(configurationBarrierRequests, 2);
        ASSERT_EQ(configurationBarrierResponses, 1);
        ASSERT_EQ(acceptedConfigurationBarriers, 1);
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, jointIndex);
        // The receiver's certificate is volatile; periodic re-advertisement
        // reconstructs it after a process restart without a new election.
        const auto requestsBeforeRefresh = configurationBarrierRequests;
        auto* addedVolatileState = const_cast<TVolatileState*>(added->GetVolatileState());
        addedVolatileState->CompactionSafeConfigurationIndex = 0;
        addedVolatileState->CompactionSafeConfigurationTerm = 0;
        pump(); pump();
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, 0);
        pump();
        ASSERT_EQ(configurationBarrierRequests, requestsBeforeRefresh + 1);
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, jointIndex);
        ASSERT_TRUE(leader->IsVoter(1)); ASSERT_TRUE(leader->IsVoter(2));
        const auto jointImage = CaptureSnapshot(*leader, *leaderApp);
        ASSERT_TRUE(jointImage.IsJoint());
        ASSERT_TRUE(jointImage.Voters == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(jointImage.JointVoters == (std::vector<uint32_t>{1, 2}));
        ASSERT_EQ(jointImage.ConfigurationIndex, jointIndex);
        snapshot = leader->Compact();
        ASSERT_TRUE(snapshot == jointImage);
        ASSERT_EQ(leaderState->SnapshotIndex, jointIndex);
        const auto addedJointImage = added->Compact();
        ASSERT_TRUE(addedJointImage.IsJoint());
        ASSERT_EQ(addedState->SnapshotIndex, jointIndex);

        stableIndex = leader->FinalizeConfiguration();
        dropConfigurationBarrier = true;
        pump(); pump();
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, stableIndex);
        ASSERT_TRUE(leader->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_EQ(leaderApp->LastAppliedIndex, stableIndex);
        ASSERT_EQ(addedApp->LastAppliedIndex, stableIndex);

        ASSERT_TRUE(added->GetVolatileState()->CompactionSafeConfigurationIndex < stableIndex);
        dropConfigurationBarrier = false;
        dropConfigurationBarrierResponse = true;
        pump(); // Retry the stable barrier, then lose its acknowledgement.
        ASSERT_EQ(added->GetVolatileState()->CompactionSafeConfigurationIndex, stableIndex);
        ASSERT_TRUE(leader->GetVolatileState()->ConfigurationBarrierAckIndex.at(2) < stableIndex);
        ASSERT_EQ(droppedConfigurationBarrierResponses, 1);
        dropConfigurationBarrierResponse = false;
        pump(); // Retry after the lost response and record follower acceptance.
        ASSERT_EQ(leader->GetVolatileState()->ConfigurationBarrierAckIndex.at(2), stableIndex);
        const auto addedStableImage = added->Compact();
        ASSERT_TRUE(addedStableImage.StableConfiguration);
        ASSERT_EQ(addedStableImage.ConfigurationIndex, stableIndex);

        snapshot = leader->Compact();
        ASSERT_TRUE(snapshot.StableConfiguration);
        ASSERT_TRUE(snapshot.Voters == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(leaderState->GetBoundVoters() == (std::vector<uint32_t>{1}));
        ASSERT_EQ(snapshot.ConfigurationIndex, stableIndex);
        ASSERT_EQ(snapshot.ConfigurationTerm, leaderState->LogTerm(stableIndex));

        // A committed application prefix before a pending transition can be
        // compacted while retaining the uncommitted configuration entry.
        const auto appliedIndex = leader->Append(Ordinary(leaderState->CurrentTerm));
        pump(); pump(); // First commit locally, then propagate the new commit boundary.
        ASSERT_EQ(leader->GetVolatileState()->CommitIndex, appliedIndex);
        ASSERT_EQ(addedState->CommitIndex, appliedIndex);
        ASSERT_EQ(leaderApp->LastAppliedIndex, appliedIndex);
        const auto pendingJointIndex = leader->ProposeJointConfiguration({1});
        ASSERT_EQ(pendingJointIndex, appliedIndex + 1);

        snapshot = leader->Compact();
        ASSERT_EQ(snapshot.Index, appliedIndex);
        ASSERT_TRUE(snapshot.StableConfiguration);
        ASSERT_EQ(leaderState->SnapshotIndex, appliedIndex);
        ASSERT_EQ(leaderState->LastLogIndex, pendingJointIndex);
        ASSERT_EQ(leaderState->RetainedLogFlags(pendingJointIndex), TLogEntry::EConfiguration);
        ASSERT_EQ(leaderState->CommitIndex, appliedIndex);
        ASSERT_TRUE(DecodeConfigurationEntry(leaderState->Get(pendingJointIndex)).Phase == EConfigurationPhase::Joint);
    }

    {
        auto recoveredState = std::make_shared<TDurableState>(name, 1);
        ASSERT_TRUE(recoveredState->GetBoundVoters() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(*recoveredState->GetSnapshot() == snapshot);
        auto peer = std::make_shared<TEndpoint>();
        auto recovered = std::make_shared<TRaft>(recoveredState, 1, TNodeDict{{2, peer}},
            std::vector<uint32_t>{2}); // Bootstrap from original binding; snapshot restores active voters.
        ASSERT_TRUE(recovered->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(recovered->IsVoter(2));
        ASSERT_EQ(recoveredState->CommitIndex, snapshot.Index);
        ASSERT_EQ(recoveredState->LastLogIndex, snapshot.Index + 1);
        ASSERT_TRUE(DecodeConfigurationEntry(recoveredState->Get(snapshot.Index + 1)).Phase == EConfigurationPhase::Joint);
        auto recoveredApp = std::make_shared<TSnapshotRsm>();
        TRequestProcessor recoveredProcessor(recovered, recoveredApp, {{2, peer}});
        ASSERT_EQ(recoveredApp->LastAppliedIndex, snapshot.Index);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, snapshot_install_validates_and_advances_committed_membership_history) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-snapshot-install-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        state->BindVoters({1}); // The durable binding is the original set.
        state->CurrentTerm = 3;
        state->Append(Ordinary(1));
        auto joint = TConfigurationRecord{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
        state->Append(EncodeConfigurationEntry(joint));
        auto stable = joint; stable.Phase = EConfigurationPhase::Stable;
        stable.PreviousIndex = 2; stable.PreviousTerm = 2;
        state->Append(EncodeConfigurationEntry(stable));
        state->CommitIndex = 3; state->Commit();

        std::vector<TMessageHolder<TMessage>> replies;
        auto peer = std::make_shared<TEndpoint>();
        peer->Route = [&](auto message) { replies.push_back(std::move(message)); };
        auto raft = std::make_shared<TRaft>(state, 2, TNodeDict{{1, peer}}, std::vector<uint32_t>{2});
        auto app = std::make_shared<TSnapshotRsm>(); TRequestProcessor processor(raft, app, {{1, peer}});
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));

        auto sendSnapshot = [&](const TSnapshot& snapshot, uint64_t rpcTerm) {
            const auto bytes = EncodeSnapshot(snapshot);
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
            request->Src = 1; request->Dst = 2; request->Term = rpcTerm; request->Seqno = replies.size() + 1;
            request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
            request->Offset = 0; request->TotalBytes = bytes.size();
            request->Done = TInstallSnapshotRequest::DoneFlag |
                TInstallSnapshotRequest::JointElectionFenceLeader;
            request->LeaderId = 1;
            memcpy(request->Data, bytes.data(), bytes.size());
            raft->Process(ITimeSource::Time{}, request);
        };

        // The joint entry's identity is not the committed stable identity.
        // Reject this claim before accepting even a higher leader term.
        TSnapshot wrongIdentity{4, 3, {1, 2}, "4"};
        wrongIdentity.StableConfiguration = true;
        wrongIdentity.ConfigurationIndex = 2; wrongIdentity.ConfigurationTerm = 2;
        const auto before = static_cast<TStateFields>(*state);
        sendSnapshot(wrongIdentity, 4);
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
        ASSERT_TRUE(replies.empty());
        sendSnapshot(wrongIdentity, 3);
        ASSERT_EQ(replies.size(), 1);
        ASSERT_FALSE(replies.back().Cast<TInstallSnapshotResponse>()->Success);
        ASSERT_EQ(state->SnapshotIndex, 0); ASSERT_EQ(app->LastAppliedIndex, 0);

        // A stable snapshot that matches the committed successor may cross the
        // membership boundary. The receiver advances its baseline to index 4.
        TSnapshot valid{4, 3, {1, 2}, "4"};
        valid.StableConfiguration = true;
        valid.ConfigurationIndex = 3; valid.ConfigurationTerm = 2;
        sendSnapshot(valid, 3);
        ASSERT_EQ(replies.size(), 2);
        ASSERT_TRUE(replies.back().Cast<TInstallSnapshotResponse>()->Installed);
        ASSERT_EQ(state->SnapshotIndex, 4); ASSERT_EQ(state->CommitIndex, 4);
        auto validWithLineage = valid;
        validWithLineage.PreviousVoters = {1};
        validWithLineage.PreviousJointIndex = 2;
        validWithLineage.PreviousJointTerm = 2;
        validWithLineage.ConfigurationTransitions.push_back({{1}, {1, 2}, 0, 0, 2, 2, 3, 2});
        ASSERT_TRUE(*state->GetSnapshot() == validWithLineage);
        ASSERT_EQ(app->LastAppliedIndex, 4);

        // A legacy image beyond this committed transition inherits its identity
        // from the receiver's proven stable history.
        TSnapshot legacy{5, 3, {1, 2}, "5"};
        sendSnapshot(legacy, 3);
        ASSERT_EQ(replies.size(), 3);
        ASSERT_TRUE(replies.back().Cast<TInstallSnapshotResponse>()->Installed);
        ASSERT_TRUE(state->GetSnapshot()->StableConfiguration);
        ASSERT_EQ(state->GetSnapshot()->ConfigurationIndex, 3);
        ASSERT_EQ(state->GetSnapshot()->ConfigurationTerm, 2);
        ASSERT_EQ(app->LastAppliedIndex, 5);

        // A subsequent transition extends the committed identity. This append
        // is rejected if snapshot installation left the old baseline at index 0.
        auto next = TConfigurationRecord{EConfigurationPhase::Joint, 3, 3, 2, {1, 2}, {1}};
        auto append = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 3, .Seqno = 20},
            TAppendEntriesRequest{.PrevLogIndex = 5, .PrevLogTerm = 3,
                .LeaderCommit = 6 | TAppendEntriesRequest::JointElectionFenceLeader,
                .LeaderId = 1, .Nentries = 1});
        append.InitPayload(1); append.Payload[0] = EncodeConfigurationEntry(next);
        raft->Process(ITimeSource::Time{}, append);
        ASSERT_EQ(replies.size(), 4);
        ASSERT_TRUE(replies.back().Cast<TAppendEntriesResponse>()->Success);
        ASSERT_EQ(state->LastLogIndex, 6); ASSERT_EQ(state->CommitIndex, 6);
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    }

    // A stale voter can catch up from a joint snapshot after missing a stable
    // membership change. The old-side leader remains valid during joint
    // consensus, but a chain with a different trusted anchor must be rejected.
    {
        const std::vector<uint32_t> originalVoters{1, 2, 3};
        const std::vector<uint32_t> intermediateVoters{1, 2, 4};
        const std::vector<uint32_t> jointNewVoters{2, 4, 5};
        auto history = TConfigurationHistory::Stable(originalVoters, 0, 0, 0, 0)
            .Observe(1, Ordinary(1));
        const TConfigurationRecord firstJoint{
            EConfigurationPhase::Joint, 2, 0, 0, originalVoters, intermediateVoters};
        history = history.Advance(2, EncodeConfigurationEntry(firstJoint));
        auto firstStable = firstJoint;
        firstStable.Phase = EConfigurationPhase::Stable;
        firstStable.PreviousIndex = 2;
        firstStable.PreviousTerm = 2;
        history = history.Advance(3, EncodeConfigurationEntry(firstStable));
        history = history.Observe(4, Ordinary(3));
        const TConfigurationRecord activeJoint{
            EConfigurationPhase::Joint, 3, 3, 2, intermediateVoters, jointNewVoters};
        history = history.Advance(5, EncodeConfigurationEntry(activeJoint));
        const auto snapshot = history.MakeSnapshot("5");
        auto wrongAnchor = snapshot;
        wrongAnchor.ConfigurationTransitions.front().OldVoters = {1, 2, 7};

        auto state = std::make_shared<TDurableState>((dir / "stale-history").string(), 3);
        state->BindVoters(originalVoters);
        state->CurrentTerm = 4;
        state->Append(Ordinary(1));
        state->CommitIndex = 1;
        state->Commit();
        auto toLeader = std::make_shared<TEndpoint>();
        TNodeDict peers{{1, toLeader}, {2, std::make_shared<TEndpoint>()},
            {4, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 3, peers, std::vector<uint32_t>{4, 5});
        auto application = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, application, peers);

        auto install = [&](const TSnapshot& incoming, uint64_t sequence) {
            const auto bytes = EncodeSnapshot(incoming);
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(
                sizeof(TInstallSnapshotRequest) + bytes.size());
            request->Src = 1;
            request->Dst = 3;
            request->Term = 4;
            request->Seqno = sequence;
            request->SnapshotIndex = incoming.Index;
            request->SnapshotTerm = incoming.Term;
            request->Offset = 0;
            request->TotalBytes = bytes.size();
            request->Done = TInstallSnapshotRequest::DoneFlag |
                TInstallSnapshotRequest::JointElectionFenceLeader;
            request->LeaderId = 1;
            memcpy(request->Data, bytes.data(), bytes.size());
            raft->Process(ITimeSource::Time{}, std::move(request));
        };

        install(wrongAnchor, 40);
        ASSERT_EQ(state->SnapshotIndex, 0);
        ASSERT_EQ(state->LastLogIndex, 1);
        ASSERT_EQ(application->LastAppliedIndex, 0);
        auto rejected = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
        ASSERT_FALSE(rejected->Success);
        ASSERT_FALSE(rejected->Installed);

        install(snapshot, 41);
        ASSERT_EQ(state->SnapshotIndex, snapshot.Index);
        ASSERT_EQ(state->CommitIndex, snapshot.Index);
        ASSERT_EQ(application->LastAppliedIndex, snapshot.Index);
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 4, 5}));
        ASSERT_TRUE(raft->IsVoter(1)); // The valid sender belongs to the old side only.
        ASSERT_FALSE(raft->IsVoter(3));
        ASSERT_TRUE(state->GetSnapshot()->IsJoint());
        ASSERT_TRUE(state->GetSnapshot()->JointVoters == jointNewVoters);
        auto installed = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
        ASSERT_TRUE(installed->Success);
        ASSERT_TRUE(installed->Installed);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, snapshot_transfer_before_uncommitted_configuration_preserves_suffix) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-config-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    auto addJoint = TConfigurationRecord{EConfigurationPhase::Joint, 2, 0, 0,
        {1, 2, 3}, {1, 2, 3, 4}};
    state->Append(EncodeConfigurationEntry(addJoint));
    auto addStable = addJoint; addStable.Phase = EConfigurationPhase::Stable;
    addStable.PreviousIndex = 1; addStable.PreviousTerm = 2;
    state->Append(EncodeConfigurationEntry(addStable));
    state->Append(Ordinary(2)); // The leader's committed snapshot boundary.
    auto pendingJoint = TConfigurationRecord{EConfigurationPhase::Joint, 3, 2, 2,
        {1, 2, 3, 4}, {1, 2, 4, 5}};
    state->Append(EncodeConfigurationEntry(pendingJoint));
    state->CommitIndex = 2; state->Commit();

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto source = std::make_shared<TEndpoint>();
    source->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    auto jointOnlySource = std::make_shared<TEndpoint>();
    jointOnlySource->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    auto newOnlySource = std::make_shared<TEndpoint>();
    newOnlySource->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    auto newerLeaderSource = std::make_shared<TEndpoint>();
    newerLeaderSource->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, source}, {3, jointOnlySource},
        {4, std::make_shared<TEndpoint>()}, {5, newOnlySource},
        {6, newerLeaderSource}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 2;
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));
    ASSERT_EQ(state->CommitIndex, 2);
    ASSERT_TRUE(DecodeConfigurationEntry(state->Get(4)) == pendingJoint);

    auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm, uint32_t leaderId = 1) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = leaderId; request->Dst = 2; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = leaderId;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };

    TSnapshot safe{3, 2, {1, 2, 3, 4}, "3"};
    safe.StableConfiguration = true;
    safe.ConfigurationIndex = 2; safe.ConfigurationTerm = 2;
    sendSnapshot(safe, 4);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    auto safeWithLineage = safe;
    safeWithLineage.PreviousVoters = {1, 2, 3};
    safeWithLineage.PreviousJointIndex = 1;
    safeWithLineage.PreviousJointTerm = 2;
    safeWithLineage.ConfigurationTransitions.push_back({{1, 2, 3}, {1, 2, 3, 4}, 0, 0, 1, 2, 2, 2});
    ASSERT_TRUE(*state->GetSnapshot() == safeWithLineage);
    ASSERT_EQ(state->SnapshotIndex, 3); ASSERT_EQ(state->CommitIndex, 3);
    ASSERT_EQ(state->LastLogIndex, 4);
    ASSERT_EQ(state->RetainedLogFlags(4), TLogEntry::EConfiguration);
    ASSERT_EQ(app->LastAppliedIndex, 3);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));
    ASSERT_TRUE(DecodeConfigurationEntry(state->Get(4)) == pendingJoint);

    // A snapshot that reaches the pending entry must identify the exact
    // transition already validated in the receiver's log. Reject a different
    // joint voter set, and reject the former stable configuration phase, before
    // either higher term can change the state.
    TSnapshot mismatchedJoint{4, 3, {1, 2, 3, 4}, "4"};
    mismatchedJoint.JointVoters = {1, 2, 4, 6};
    mismatchedJoint.ConfigurationIndex = 4; mismatchedJoint.ConfigurationTerm = 3;
    const auto beforeMismatchedJoint = static_cast<TStateFields>(*state);
    sendSnapshot(mismatchedJoint, 5);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMismatchedJoint);
    ASSERT_EQ(replies.size(), 1);

    TSnapshot mismatchedIdentity{5, 4, {1, 2, 3, 4}, "5"};
    mismatchedIdentity.JointVoters = {1, 2, 4, 5};
    mismatchedIdentity.ConfigurationIndex = 4; mismatchedIdentity.ConfigurationTerm = 2;
    const auto beforeMismatchedIdentity = static_cast<TStateFields>(*state);
    sendSnapshot(mismatchedIdentity, 5);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMismatchedIdentity);
    ASSERT_EQ(replies.size(), 1);

    TSnapshot crosses{4, 3, {1, 2, 3, 4}, "4"};
    crosses.StableConfiguration = true;
    crosses.ConfigurationIndex = 2; crosses.ConfigurationTerm = 2;
    const auto beforeCrossing = static_cast<TStateFields>(*state);
    sendSnapshot(crosses, 5);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeCrossing);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_EQ(state->LastLogIndex, 4);
    ASSERT_EQ(state->RetainedLogFlags(4), TLogEntry::EConfiguration);

    // The same leader term can now install the exact pending transition as a
    // committed snapshot boundary. This consumes the matching log entry and
    // recovers the joint quorum from snapshot metadata.
    TSnapshot matchingJoint{4, 3, {1, 2, 3, 4}, "4"};
    matchingJoint.JointVoters = {1, 2, 4, 5};
    matchingJoint.ConfigurationIndex = 4; matchingJoint.ConfigurationTerm = 3;
    matchingJoint.PreviousVoters = {1, 2, 3, 4};
    matchingJoint.PreviousConfigurationIndex = 2; matchingJoint.PreviousConfigurationTerm = 2;
    matchingJoint.PreviousJointIndex = 4; matchingJoint.PreviousJointTerm = 3;
    matchingJoint.ConfigurationTransitions = {
        {{1, 2, 3}, {1, 2, 3, 4}, 0, 0, 1, 2, 2, 2},
        {{1, 2, 3, 4}, {1, 2, 4, 5}, 2, 2, 4, 3, 0, 0},
    };
    // A newly added voter can lead once the pending joint configuration is
    // active and both majorities authorize its term.
    sendSnapshot(matchingJoint, 5, 5);
    ASSERT_EQ(replies.size(), 2);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->CurrentTerm, 5);
    ASSERT_EQ(state->SnapshotIndex, 4); ASSERT_EQ(state->CommitIndex, 4);
    ASSERT_EQ(state->LastLogIndex, 4);
    ASSERT_TRUE(*state->GetSnapshot() == matchingJoint);
    ASSERT_EQ(app->LastAppliedIndex, 4);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));

    // Stable finalization is also safe to install when it exactly matches the
    // pending successor. The committed joint quorum still authorizes an old-
    // only leader while the stable entry is uncommitted.
    auto pendingStable = TConfigurationRecord{EConfigurationPhase::Stable, 5, 4, 3,
        {1, 2, 3, 4}, {1, 2, 4, 5}};
    state->Append(EncodeConfigurationEntry(pendingStable));
    state->Commit();
    auto finalizedRaft = std::make_shared<TRaft>(state, 2, peers);
    auto finalizedApp = std::make_shared<TSnapshotRsm>(); finalizedApp->LastAppliedIndex = 4;
    TRequestProcessor finalizedProcessor(finalizedRaft, finalizedApp, peers);
    raft = std::move(finalizedRaft);
    app = std::move(finalizedApp);

    TSnapshot mismatchedStable{5, 5, {1, 2, 3, 4, 5}, "5"};
    mismatchedStable.StableConfiguration = true;
    mismatchedStable.ConfigurationIndex = 5; mismatchedStable.ConfigurationTerm = 5;
    const auto beforeMismatchedStable = static_cast<TStateFields>(*state);
    sendSnapshot(mismatchedStable, 6, 3);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMismatchedStable);
    ASSERT_EQ(replies.size(), 2);

    TSnapshot matchingStable{5, 5, {1, 2, 4, 5}, "5"};
    matchingStable.StableConfiguration = true;
    matchingStable.ConfigurationIndex = 5; matchingStable.ConfigurationTerm = 5;
    matchingStable.PreviousVoters = {1, 2, 3, 4};
    matchingStable.PreviousConfigurationIndex = 2; matchingStable.PreviousConfigurationTerm = 2;
    matchingStable.PreviousJointIndex = 4; matchingStable.PreviousJointTerm = 3;
    matchingStable.ConfigurationTransitions = {
        {{1, 2, 3}, {1, 2, 3, 4}, 0, 0, 1, 2, 2, 2},
        {{1, 2, 3, 4}, {1, 2, 4, 5}, 2, 2, 4, 3, 5, 5},
    };
    // The leader of a newer term is trusted outside the voters this node
    // knows: a quorum elected it (randomized simulation, seed 5465).
    sendSnapshot(matchingStable, 6, 6);
    ASSERT_EQ(replies.size(), 3);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->CurrentTerm, 6);
    ASSERT_EQ(state->SnapshotIndex, 5); ASSERT_EQ(state->CommitIndex, 5);
    ASSERT_TRUE(*state->GetSnapshot() == matchingStable);
    ASSERT_EQ(app->LastAppliedIndex, 5);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 4, 5}));
    ASSERT_EQ(raft->GetLeaderId(), 6);

    // In the same term, another sender is not that leader.
    TSnapshot later = matchingStable;
    later.Index = 6; later.Term = 6; later.Data = "6";
    const auto beforeOtherSender = static_cast<TStateFields>(*state);
    sendSnapshot(later, 6, 3);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeOtherSender);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
// A follower committed a joint entry and holds its stable successor pending.
// A snapshot that ends before that entry carries the joint still open in its
// history, which continues the committed history, not the pending one; it must
// be installed and keep the pending entry (randomized simulation, seed 544).
TEST(Configuration, snapshot_before_pending_stable_successor_continues_committed_history) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-before-pending-stable-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 2;
        const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 3, 5}};
        auto stable = joint; stable.Phase = EConfigurationPhase::Stable;
        stable.PreviousIndex = 1; stable.PreviousTerm = 2;
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(Ordinary(2));
        state->Append(EncodeConfigurationEntry(stable));
        state->CommitIndex = 1; state->Commit();

        std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
        auto leaderEndpoint = std::make_shared<TEndpoint>();
        leaderEndpoint->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
        TNodeDict peers{{1, leaderEndpoint}, {3, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 2, peers);
        auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 1;
        TRequestProcessor processor(raft, app, peers);

        TSnapshot image{2, 2, {1, 2, 3}, "2"};
        image.JointVoters = {1, 3, 5};
        image.ConfigurationIndex = 1; image.ConfigurationTerm = 2;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 1; image.PreviousJointTerm = 2;
        image.ConfigurationTransitions = {{{1, 2, 3}, {1, 3, 5}, 0, 0, 1, 2, 0, 0}};
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 1; request->Dst = 2; request->Term = 3;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);

        ASSERT_EQ(replies.size(), 1);
        ASSERT_TRUE(replies.back()->Success); ASSERT_TRUE(replies.back()->Installed);
        ASSERT_EQ(state->SnapshotIndex, 2);
        ASSERT_EQ(state->LastLogIndex, 3);
        ASSERT_TRUE(DecodeConfigurationEntry(state->Get(3)) == stable);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

// A follower committed a joint entry and holds its stable successor pending.
// The term's leader, outside every voter set the follower knows, sends an
// image past that entry whose history finalizes the joint there; it must be
// installed (randomized simulation, CI seed 824420).
TEST(Configuration, outside_leader_snapshot_past_pending_stable_successor_is_installed) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-outside-past-pending-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 2;
        const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {2, 3}};
        auto stable = joint; stable.Phase = EConfigurationPhase::Stable;
        stable.PreviousIndex = 1; stable.PreviousTerm = 2;
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(EncodeConfigurationEntry(stable));
        state->CommitIndex = 1; state->Commit();

        std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
        auto outsideLeader = std::make_shared<TEndpoint>();
        outsideLeader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
        TNodeDict peers{{2, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()}, {5, outsideLeader}};
        auto raft = std::make_shared<TRaft>(state, 1, peers);
        auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 1;
        TRequestProcessor processor(raft, app, peers);
        ASSERT_FALSE(raft->IsVoter(5));

        TSnapshot image{4, 2, {2, 3}, "4"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 2; image.ConfigurationTerm = 2;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 1; image.PreviousJointTerm = 2;
        image.ConfigurationTransitions = {{{1, 2, 3}, {2, 3}, 0, 0, 1, 2, 2, 2}};
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 5; request->Dst = 1; request->Term = 3;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 5;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);

        ASSERT_EQ(replies.size(), 1);
        ASSERT_TRUE(replies.back()->Success); ASSERT_TRUE(replies.back()->Installed);
        ASSERT_EQ(state->SnapshotIndex, 4);
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

// A snapshot the committed log already covers, from the term's leader outside
// this node's voters, must be answered: dropping it left that leader resending
// it forever without learning where this node is (randomized simulation,
// seed 5021).
TEST(Configuration, covered_snapshot_from_outside_leader_is_answered) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-covered-outside-leader-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    {
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 3;
        const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2, 4}};
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(Ordinary(2));
        state->Append(Ordinary(2));
        state->CommitIndex = 3; state->Commit();

        std::vector<TMessageHolder<TMessage>> replies;
        auto outsideLeader = std::make_shared<TEndpoint>();
        outsideLeader->Route = [&](auto message) { replies.push_back(message); };
        TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()},
            {4, std::make_shared<TEndpoint>()}, {5, outsideLeader}};
        auto raft = std::make_shared<TRaft>(state, 2, peers);
        auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 3;
        TRequestProcessor processor(raft, app, peers);
        ASSERT_FALSE(raft->IsVoter(5));

        // Node 5 leads term 3 after later changes, with an older image.
        TSnapshot image{2, 2, {1, 2, 3}, "2"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 1; image.ConfigurationTerm = 1;
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 5; request->Dst = 2; request->Term = 3;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 5;
        memcpy(request->Data, bytes.data(), bytes.size());
        const auto before = static_cast<TStateFields>(*state);
        raft->Process(ITimeSource::Time{}, request);

        // Answered, success or not, and nothing installed from it.
        ASSERT_EQ(replies.size(), 1);
        ASSERT_EQ(replies.back()->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
        ASSERT_EQ(state->SnapshotIndex, 0);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, newer_snapshot_discards_divergent_pending_configuration) {
#ifdef __linux__
    // A deposed leader appended a joint entry that reached only this follower.
    // The next leader committed different entries at that index and compacted
    // past them, so the follower can only catch up from a snapshot whose
    // configuration predates its pending entry.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-divergent-pending-config-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    auto addJoint = TConfigurationRecord{EConfigurationPhase::Joint, 2, 0, 0,
        {1, 2, 3}, {1, 2, 3, 4}};
    state->Append(EncodeConfigurationEntry(addJoint));
    auto addStable = addJoint; addStable.Phase = EConfigurationPhase::Stable;
    addStable.PreviousIndex = 1; addStable.PreviousTerm = 2;
    state->Append(EncodeConfigurationEntry(addStable));
    state->Append(Ordinary(2));
    auto pendingJoint = TConfigurationRecord{EConfigurationPhase::Joint, 3, 2, 2,
        {1, 2, 3, 4}, {1, 2, 4, 5}};
    state->Append(EncodeConfigurationEntry(pendingJoint));
    state->Append(Ordinary(3));
    state->CommitIndex = 3; state->Commit();

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto source = std::make_shared<TEndpoint>();
    source->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, source}, {3, std::make_shared<TEndpoint>()},
        {4, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 3;
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));

    auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 1; request->Dst = 2; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        // The pending joint entry is active locally, so only a leader that
        // fences joint elections may send it a snapshot.
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    auto committedImage = [](uint64_t index, uint64_t term) {
        TSnapshot image{index, term, {1, 2, 3, 4}, std::to_string(index)};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 2; image.ConfigurationTerm = 2;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 1; image.PreviousJointTerm = 2;
        image.ConfigurationTransitions.push_back({{1, 2, 3}, {1, 2, 3, 4}, 0, 0, 1, 2, 2, 2});
        return image;
    };

    // A snapshot in the pending entry's own term cannot omit that entry: the
    // only leader of term 3 appended it, so this metadata is inconsistent.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(committedImage(5, 3), 6);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(replies.empty());

    // A newer-term snapshot covering index 4 with the older configuration
    // proves that the committed entry at index 4 is not this configuration
    // entry, so the pending joint entry is discarded with the conflicting log.
    const auto image = committedImage(7, 5);
    sendSnapshot(image, 6);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->CurrentTerm, 6);
    ASSERT_EQ(state->SnapshotIndex, 7); ASSERT_EQ(state->CommitIndex, 7);
    ASSERT_EQ(state->LastLogIndex, 7);
    ASSERT_TRUE(*state->GetSnapshot() == image);
    ASSERT_EQ(app->LastAppliedIndex, 7);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4}));

    // Restart recovers the same configuration without the discarded entry.
    auto restarted = std::make_shared<TRaft>(state, 2, peers);
    ASSERT_TRUE(restarted->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4}));

    // A later joint entry commits after the stable snapshot. Capturing a
    // snapshot past it must describe the joint configuration, not mix in the
    // previous snapshot's stable identity.
    auto nextJoint = TConfigurationRecord{EConfigurationPhase::Joint, 6, 2, 2,
        {1, 2, 3, 4}, {1, 2, 4, 5}};
    state->Append(EncodeConfigurationEntry(nextJoint));
    state->Append(Ordinary(6));
    state->CommitIndex = 9; state->Commit();
    auto jointRaft = std::make_shared<TRaft>(state, 2, peers);
    ASSERT_TRUE(jointRaft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3, 4, 5}));
    auto jointApp = std::make_shared<TSnapshotRsm>(); jointApp->LastAppliedIndex = 9;
    const auto jointImage = CaptureSnapshot(*jointRaft, *jointApp);
    ASSERT_TRUE(jointImage.IsJoint());
    ASSERT_FALSE(jointImage.StableConfiguration);
    ASSERT_EQ(jointImage.Index, 9);
    ASSERT_EQ(jointImage.ConfigurationIndex, 8); ASSERT_EQ(jointImage.ConfigurationTerm, 6);
    ASSERT_TRUE(jointImage.Voters == (std::vector<uint32_t>{1, 2, 3, 4}));
    ASSERT_TRUE(jointImage.JointVoters == (std::vector<uint32_t>{1, 2, 4, 5}));
    ASSERT_TRUE(jointImage.PreviousVoters == (std::vector<uint32_t>{1, 2, 3, 4}));
    ASSERT_EQ(jointImage.PreviousConfigurationIndex, 2);
    ASSERT_EQ(jointImage.PreviousJointIndex, 8);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, snapshot_of_stable_successor_completes_pending_joint_entry) {
#ifdef __linux__
    // The leader committed and finalized a joint entry that this follower
    // still holds as pending, then compacted past both. Its snapshot's lineage
    // names the follower's joint entry by index and term, which proves the
    // entry committed (randomized simulation, seed 5).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-joint-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto state = std::make_shared<TDurableState>(name, 3);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    state->Append(Ordinary(2));
    const auto joint = TConfigurationRecord{EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {1, 2}};
    state->Append(EncodeConfigurationEntry(joint));
    state->Append(Ordinary(3));
    state->CommitIndex = 1; state->Commit();

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto source = std::make_shared<TEndpoint>();
    source->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, source}, {2, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 3, peers);
    auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 1;
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 1; request->Dst = 3; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    auto successor = [](uint64_t jointTerm) {
        TSnapshot image{6, 3, {1, 2}, "6"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 4; image.ConfigurationTerm = 3;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 2; image.PreviousJointTerm = jointTerm;
        image.ConfigurationTransitions = {{{1, 2, 3}, {1, 2}, 0, 0, 2, jointTerm, 4, 3}};
        return image;
    };

    // A successor of a different joint entry at the same index proves nothing
    // about the local one.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(successor(2), 4);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(replies.empty());

    const auto image = successor(3);
    sendSnapshot(image, 4);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->CurrentTerm, 4);
    ASSERT_EQ(state->SnapshotIndex, 6); ASSERT_EQ(state->CommitIndex, 6);
    ASSERT_EQ(state->LastLogIndex, 6);
    ASSERT_TRUE(*state->GetSnapshot() == image);
    ASSERT_EQ(app->LastAppliedIndex, 6);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto restarted = std::make_shared<TRaft>(state, 3, peers);
    ASSERT_TRUE(restarted->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, pending_joint_successor_replaces_longer_divergent_suffix) {
#ifdef __linux__
    // The leader committed and finalized a joint entry that this follower
    // still holds as pending, then compacted past both. Its snapshot's lineage
    // names the follower's joint entry by index and term, which proves the
    // entry committed (randomized simulation, seed 5).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-joint-longer-suffix-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto state = std::make_shared<TDurableState>(name, 3);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    state->Append(Ordinary(2));
    const auto joint = TConfigurationRecord{EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {1, 2}};
    state->Append(EncodeConfigurationEntry(joint));
    // A divergent suffix past the index where the leader finalized the joint
    // entry; the image replaces it (randomized simulation, seed 3817).
    for (int i = 0; i < 5; ++i) state->Append(Ordinary(3));
    state->CommitIndex = 1; state->Commit();

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto source = std::make_shared<TEndpoint>();
    source->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, source}, {2, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 3, peers);
    auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 1;
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 1; request->Dst = 3; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    auto successor = [](uint64_t jointTerm) {
        TSnapshot image{9, 4, {1, 2}, "9"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 4; image.ConfigurationTerm = 3;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 2; image.PreviousJointTerm = jointTerm;
        image.ConfigurationTransitions = {{{1, 2, 3}, {1, 2}, 0, 0, 2, jointTerm, 4, 3}};
        return image;
    };

    // A successor of a different joint entry at the same index, in the pending
    // entry's own term, proves nothing about the local one.
    const auto before = static_cast<TStateFields>(*state);
    auto sameTerm = successor(2);
    sameTerm.Term = 3;
    sendSnapshot(sameTerm, 4);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(replies.empty());

    const auto image = successor(3);
    sendSnapshot(image, 4);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->CurrentTerm, 4);
    ASSERT_EQ(state->SnapshotIndex, 9); ASSERT_EQ(state->CommitIndex, 9);
    ASSERT_EQ(state->LastLogIndex, 9);
    ASSERT_TRUE(*state->GetSnapshot() == image);
    ASSERT_EQ(app->LastAppliedIndex, 9);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto restarted = std::make_shared<TRaft>(state, 3, peers);
    ASSERT_TRUE(restarted->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, snapshot_before_committed_joint_entry_accepts_its_stable_successor) {
#ifdef __linux__
    // This follower's own snapshot predates a committed joint entry, and the
    // leader has compacted past the joint's stable successor (randomized
    // simulation, seed 6). The older snapshot cannot describe the joint
    // entry, so the committed log is the proof of it.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-old-snapshot-joint-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto source = std::make_shared<TEndpoint>();
    source->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, source}, {3, std::make_shared<TEndpoint>()}};
    auto sendSnapshot = [&](TRaft& raft, const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 1; request->Dst = 2; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft.Process(ITimeSource::Time{}, request);
    };

    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Commit();
    {
        // A snapshot without configuration metadata, from before any change.
        auto raft = std::make_shared<TRaft>(state, 2, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        sendSnapshot(*raft, TSnapshot{2, 2, {1, 2, 3}, "2"}, 2);
        ASSERT_EQ(replies.size(), 1);
        ASSERT_TRUE(replies.back()->Installed);
        ASSERT_EQ(state->SnapshotIndex, 2);
        ASSERT_FALSE(state->GetSnapshot()->HasConfigurationMetadata());
    }
    state->CurrentTerm = 3;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {1}}));
    state->Append(Ordinary(3));
    state->CommitIndex = 4; state->Commit();

    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto successor = [](uint64_t jointTerm) {
        TSnapshot image{8, 4, {1}, "8"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 6; image.ConfigurationTerm = 4;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 3; image.PreviousJointTerm = jointTerm;
        image.ConfigurationTransitions = {{{1, 2, 3}, {1}, 0, 0, 3, jointTerm, 6, 4}};
        return image;
    };
    // A successor of a different joint entry at the same index is rejected.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(*raft, successor(2), 4);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_EQ(replies.size(), 1);

    const auto image = successor(3);
    sendSnapshot(*raft, image, 4);
    ASSERT_EQ(replies.size(), 2);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->SnapshotIndex, 8); ASSERT_EQ(state->CommitIndex, 8);
    ASSERT_TRUE(*state->GetSnapshot() == image);
    ASSERT_EQ(app->LastAppliedIndex, 8);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1}));

    auto restarted = std::make_shared<TRaft>(state, 2, peers);
    ASSERT_TRUE(restarted->GetVoterIds() == (std::vector<uint32_t>{1}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, removed_voter_votes_for_new_voters_until_they_learn_the_removal) {
#ifdef __linux__
    // Node 3 has committed the stable entry that removed it; voters 1 and 2
    // may not have, and then elect under the committed joint configuration,
    // which still needs a majority of {1, 2, 3}. Node 3 must answer them
    // (randomized simulation, seed 81).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-removed-voter-votes-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 3);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 2, 1, 2, {1, 2, 3}, {1, 2}}));
    state->CommitIndex = 2; state->Commit();

    auto candidate = std::make_shared<TEndpoint>();
    auto stranger = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, candidate}, {2, std::make_shared<TEndpoint>()}, {4, stranger}};
    TRaft raft(state, 3, peers);
    ASSERT_FALSE(raft.IsVoter(3));
    const auto now = ITimeSource::Time{} + std::chrono::hours(1);

    auto preVote = [&](uint32_t from, uint64_t lastIndex, uint64_t lastTerm) {
        raft.Process(now, NewHoldedMessage(
            TMessageEx{.Src = from, .Dst = 3, .Term = state->CurrentTerm, .Seqno = 7},
            TPreVoteRequest{.ProspectiveTerm = state->CurrentTerm + 1, .LastLogIndex = lastIndex,
                .LastLogTerm = lastTerm, .CandidateId = from}));
    };
    auto lastPreVote = [](TEndpoint& endpoint) {
        EXPECT_FALSE(endpoint.Messages.empty());
        auto reply = endpoint.Messages.back().Cast<TPreVoteResponse>();
        EXPECT_EQ(reply->Type, uint32_t(EMessageType::PRE_VOTE_RESPONSE));
        return reply->VoteGranted;
    };
    preVote(1, 2, 2);
    ASSERT_EQ(lastPreVote(*candidate), 1);
    preVote(1, 1, 2);  // Behind this node's log.
    ASSERT_EQ(lastPreVote(*candidate), 0);
    preVote(4, 2, 2);  // Outside this node's configurations, but up to date.
    ASSERT_EQ(lastPreVote(*stranger), 1);

    raft.Process(now, NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 3, .Term = 3},
        TRequestVoteRequest{.LastLogIndex = 2, .LastLogTerm = 2, .CandidateId = 1}));
    auto vote = candidate->Messages.back().Cast<TRequestVoteResponse>();
    ASSERT_EQ(vote->Type, uint32_t(EMessageType::REQUEST_VOTE_RESPONSE));
    ASSERT_EQ(vote->VoteGranted, 1);
    ASSERT_EQ(state->CurrentTerm, 3);
    ASSERT_EQ(state->VotedFor, 1);
    ASSERT_TRUE(raft.CurrentStateName() == EState::FOLLOWER);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, candidates_always_mark_vote_requests_joint_capable) {
    // A voter that still has a joint configuration committed drops unmarked
    // vote requests as coming from a binary that ignores configuration
    // entries. A candidate outside joint consensus, for example one that has
    // already committed the stable successor, must still mark its requests
    // (randomized simulation, seed 546).
    auto state = std::make_shared<TState>();
    auto peer1 = std::make_shared<TEndpoint>();
    auto peer3 = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, peer1}, {3, peer3}};
    TRaft raft(state, 2, peers);
    ASSERT_FALSE(raft.GetConfigurationState().Committed.IsJoint());
    auto now = ITimeSource::Time{} + std::chrono::hours(1);
    raft.ProcessTimeout(now);
    auto lastOf = [](TEndpoint& endpoint, EMessageType type) {
        auto found = std::find_if(endpoint.Messages.rbegin(), endpoint.Messages.rend(),
            [&](const auto& message) { return message->Type == uint32_t(type); });
        EXPECT_TRUE(found != endpoint.Messages.rend());
        return *found;
    };
    const auto preVote = lastOf(*peer1, EMessageType::PRE_VOTE_REQUEST).Cast<TPreVoteRequest>();
    ASSERT_TRUE(preVote->Padding & TPreVoteRequest::JointConsensusCapable);

    raft.Process(now, NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 2, .Term = state->CurrentTerm, .Seqno = preVote->Seqno},
        TPreVoteResponse{.ProspectiveTerm = preVote->ProspectiveTerm, .VoteGranted = 1}));
    raft.ProcessTimeout(now + std::chrono::milliseconds(1));
    const auto vote = lastOf(*peer1, EMessageType::REQUEST_VOTE_REQUEST).Cast<TRequestVoteRequest>();
    ASSERT_TRUE(vote->Padding & TRequestVoteRequest::JointConsensusCapable);
}

TEST(Configuration, empty_bootstrap_learner_installs_snapshot_after_voter_changes) {
#ifdef __linux__
    // Learner 4 started with the bootstrap voters {1, 2, 3} and received
    // nothing before the cluster changed to voters {3} and compacted past the
    // change. The snapshot's history starts from the learner's bound voters,
    // so it is anchored (randomized simulation, seed 475).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-empty-learner-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()}, {3, leader}};
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_FALSE(raft->IsVoter(4));

    auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 3; request->Dst = 4; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 3;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    auto image = [](std::vector<uint32_t> from) {
        TSnapshot snapshot{140, 3, {3}, "140"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 9; snapshot.ConfigurationTerm = 3;
        snapshot.PreviousVoters = from;
        snapshot.PreviousJointIndex = 8; snapshot.PreviousJointTerm = 3;
        snapshot.ConfigurationTransitions = {{from, {3}, 0, 0, 8, 3, 9, 3}};
        return snapshot;
    };
    // A history that does not start from the learner's bound voters is not
    // anchored.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(image({2, 3}), 3);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);

    const auto anchored = image({1, 2, 3});
    sendSnapshot(anchored, 3);
    ASSERT_FALSE(replies.empty());
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->SnapshotIndex, 140);
    ASSERT_TRUE(*state->GetSnapshot() == anchored);
    ASSERT_EQ(app->LastAppliedIndex, 140);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{3}));
    ASSERT_FALSE(raft->IsVoter(4));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, leader_outside_snapshot_voters_can_send_snapshot) {
#ifdef __linux__
    // Node 5's configuration still names voters {1, 2, 3}. Node 4, promoted
    // later, leads a newer term and has compacted to an image from before its
    // own promotion. Like AppendEntries, its snapshot request comes from the
    // leader of that term, so node 5 accepts it although node 4 is not among
    // the snapshot's voters, unless another node is already known to lead the
    // term (randomized simulation, seeds 271 and 525).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-leader-outside-snapshot-voters-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 5);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(Ordinary(2)); state->Append(Ordinary(2));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()},
        {3, std::make_shared<TEndpoint>()}, {4, leader}};
    auto raft = std::make_shared<TRaft>(state, 5, peers, std::vector<uint32_t>{4, 5});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();

    auto sendSnapshot = [&](uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(TSnapshot{10, 4, {1, 2, 3}, "10"});
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 4; request->Dst = 5; request->Term = rpcTerm;
        request->SnapshotIndex = 10; request->SnapshotTerm = 4;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag;
        request->LeaderId = 4;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // Node 2 already leads term 5 here, so node 4 cannot be its leader.
    raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 5, .Term = 5, .Seqno = 1},
        TAppendEntriesRequest{.PrevLogIndex = 2, .PrevLogTerm = 2, .LeaderCommit = 2, .LeaderId = 2}));
    ASSERT_EQ(raft->GetLeaderId(), 2);
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(5);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toLeader.empty());

    sendSnapshot(6);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->CurrentTerm, 6);
    ASSERT_EQ(state->SnapshotIndex, 10);
    ASSERT_EQ(app->LastAppliedIndex, 10);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, snapshot_older_than_committed_configuration_is_not_the_continuity_reference) {
#ifdef __linux__
    // Node 2's own snapshot describes voters {1, 2}; its log then committed
    // the change to {1}. The leader's image matches that committed
    // configuration exactly and must install, although it does not continue
    // the older local snapshot's voter set (randomized simulation, seed 525).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-older-local-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, leader}, {3, std::make_shared<TEndpoint>()}};
    auto sendSnapshot = [&](TRaft& raft, const TSnapshot& image, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1;
        request->Src = 1; request->Dst = 2; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft.Process(ITimeSource::Time{}, request);
    };
    const TSnapshotConfigurationTransition first{{1, 2, 3}, {1, 2}, 0, 0, 1, 2, 2, 2};

    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 2, 1, 2, {1, 2, 3}, {1, 2}}));
    state->CommitIndex = 2; state->Commit();
    {
        auto raft = std::make_shared<TRaft>(state, 2, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        TSnapshot local{3, 2, {1, 2}, "3"};
        local.StableConfiguration = true;
        local.ConfigurationIndex = 2; local.ConfigurationTerm = 2;
        local.PreviousVoters = {1, 2, 3};
        local.PreviousJointIndex = 1; local.PreviousJointTerm = 2;
        local.ConfigurationTransitions = {first};
        sendSnapshot(*raft, local, 2);
        ASSERT_EQ(replies.size(), 1);
        ASSERT_TRUE(replies.back()->Success);
        ASSERT_EQ(state->SnapshotIndex, 3);
        ASSERT_TRUE(state->GetSnapshot()->Voters == (std::vector<uint32_t>{1, 2}));
    }
    state->CurrentTerm = 3;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 2, 2, {1, 2}, {1}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 4, 3, {1, 2}, {1}}));
    state->Append(Ordinary(3));
    state->CommitIndex = 6; state->Commit();

    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>(); app->LastAppliedIndex = 3;
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1}));

    TSnapshot image{8, 3, {1}, "8"};
    image.StableConfiguration = true;
    image.ConfigurationIndex = 5; image.ConfigurationTerm = 3;
    image.PreviousVoters = {1, 2};
    image.PreviousConfigurationIndex = 2; image.PreviousConfigurationTerm = 2;
    image.PreviousJointIndex = 4; image.PreviousJointTerm = 3;
    image.ConfigurationTransitions = {first, {{1, 2}, {1}, 2, 2, 4, 3, 5, 3}};
    sendSnapshot(*raft, image, 3);
    ASSERT_EQ(replies.size(), 2);
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->SnapshotIndex, 8);
    ASSERT_TRUE(*state->GetSnapshot() == image);
    ASSERT_EQ(app->LastAppliedIndex, 8);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, leader_fence_marks_snapshots_after_membership_changed) {
#ifdef __linux__
    // Node 1's snapshot predates the change to voters {1, 2}, which its log
    // committed. A lagging peer may still hold the joint entry as pending and
    // then accepts only fence-marked snapshots, so the leader marks the
    // older image too (randomized simulation, seed 880).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-fence-marked-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto toTwo = std::make_shared<TEndpoint>();
    auto toThree = std::make_shared<TEndpoint>();
    TNodeDict peers{{2, toTwo}, {3, toThree}};
    auto state = std::make_shared<TDurableState>(name, 1);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Commit();
    {
        auto raft = std::make_shared<TRaft>(state, 1, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        const auto bytes = EncodeSnapshot(TSnapshot{2, 2, {1, 2, 3}, "2"});
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 2;
        request->SnapshotIndex = 2; request->SnapshotTerm = 2;
        request->TotalBytes = bytes.size(); request->Done = TInstallSnapshotRequest::DoneFlag;
        request->LeaderId = 2;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        ASSERT_EQ(state->SnapshotIndex, 2);
        ASSERT_FALSE(state->GetSnapshot()->HasConfigurationMetadata());
    }
    state->CurrentTerm = 3;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {1, 2}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 3, 3, {1, 2, 3}, {1, 2}}));
    state->CommitIndex = 4; state->Commit();
    toTwo->Messages.clear(); toThree->Messages.clear();

    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_EQ(raft->GetConfigurationState().Committed.ConfigurationIndex(), 4);

    // Win an election with node 2's pre-vote and vote.
    auto now = ITimeSource::Time{} + std::chrono::hours(1);
    auto last = [](TEndpoint& endpoint, EMessageType type) {
        auto found = std::find_if(endpoint.Messages.rbegin(), endpoint.Messages.rend(),
            [&](const auto& message) { return message->Type == uint32_t(type); });
        EXPECT_TRUE(found != endpoint.Messages.rend());
        return *found;
    };
    raft->ProcessTimeout(now);
    const auto preVote = last(*toTwo, EMessageType::PRE_VOTE_REQUEST).Cast<TPreVoteRequest>();
    raft->Process(now, NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm, .Seqno = preVote->Seqno},
        TPreVoteResponse{.ProspectiveTerm = preVote->ProspectiveTerm, .VoteGranted = 1}));
    raft->ProcessTimeout(now += std::chrono::milliseconds(1));
    raft->Process(now, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm},
        TRequestVoteResponse{.VoteGranted = 1}));
    raft->ProcessTimeout(now += std::chrono::milliseconds(1));
    ASSERT_TRUE(raft->CurrentStateName() == EState::LEADER);

    // Node 3 rejects the first probe; the leader backs off past its log to
    // the snapshot.
    for (int round = 0; round < 8; ++round) {
        auto found = std::find_if(toThree->Messages.rbegin(), toThree->Messages.rend(), [](const auto& message) {
            return message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST);
        });
        if (found != toThree->Messages.rend()) {
            const auto request = found->Cast<TInstallSnapshotRequest>();
            ASSERT_EQ(request->SnapshotIndex, 2);
            ASSERT_TRUE(request->Done & TInstallSnapshotRequest::JointElectionFenceLeader);
            std::error_code ignored; std::filesystem::remove_all(dir, ignored);
            return;
        }
        const auto append = last(*toThree, EMessageType::APPEND_ENTRIES_REQUEST).Cast<TAppendEntriesRequest>();
        raft->Process(now, NewHoldedMessage(
            TMessageEx{.Src = 3, .Dst = 1, .Term = state->CurrentTerm, .Seqno = append->Seqno},
            TAppendEntriesResponse{.MatchIndex = 0, .Success = 0,
                .Padding = TAppendEntriesResponse::SupportsInstallSnapshot |
                    TAppendEntriesResponse::SupportsApplicationSnapshotInstall |
                    TAppendEntriesResponse::SupportsJointConsensus |
                    TAppendEntriesResponse::SupportsJointElectionFence}));
        raft->ProcessTimeout(now += std::chrono::seconds(1));
    }
    FAIL() << FormatFailure("the leader never sent node 3 a snapshot");
#endif
}

TEST(Configuration, leader_fence_marks_snapshots_to_fence_capable_peers) {
#ifdef __linux__
    // This cluster never committed a membership change, but a lagging peer may
    // hold a deposed leader's joint entry as pending and then accepts only
    // fence-marked snapshots. The leader marks requests to a peer that
    // advertised fence support, and not to one that did not (randomized
    // simulation, seed 3354).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-fence-capable-peer-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto toTwo = std::make_shared<TEndpoint>();
    auto toThree = std::make_shared<TEndpoint>();
    TNodeDict peers{{2, toTwo}, {3, toThree}};
    auto state = std::make_shared<TDurableState>(name, 1);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Commit();
    {
        auto raft = std::make_shared<TRaft>(state, 1, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        const auto bytes = EncodeSnapshot(TSnapshot{2, 2, {1, 2, 3}, "2"});
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 2;
        request->SnapshotIndex = 2; request->SnapshotTerm = 2;
        request->TotalBytes = bytes.size(); request->Done = TInstallSnapshotRequest::DoneFlag;
        request->LeaderId = 2;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        ASSERT_EQ(state->SnapshotIndex, 2);
        ASSERT_FALSE(state->GetSnapshot()->HasConfigurationMetadata());
    }
    state->CurrentTerm = 3;
    state->Append(Ordinary(3)); state->Append(Ordinary(3));
    state->CommitIndex = 4; state->Commit();
    toTwo->Messages.clear(); toThree->Messages.clear();

    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(raft->GetConfigurationState().Committed.ConfigurationIndex(), 0);

    // Win an election with node 2's pre-vote and vote.
    auto now = ITimeSource::Time{} + std::chrono::hours(1);
    auto last = [](TEndpoint& endpoint, EMessageType type) {
        auto found = std::find_if(endpoint.Messages.rbegin(), endpoint.Messages.rend(),
            [&](const auto& message) { return message->Type == uint32_t(type); });
        EXPECT_TRUE(found != endpoint.Messages.rend());
        return *found;
    };
    raft->ProcessTimeout(now);
    const auto preVote = last(*toTwo, EMessageType::PRE_VOTE_REQUEST).Cast<TPreVoteRequest>();
    raft->Process(now, NewHoldedMessage(
        TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm, .Seqno = preVote->Seqno},
        TPreVoteResponse{.ProspectiveTerm = preVote->ProspectiveTerm, .VoteGranted = 1}));
    raft->ProcessTimeout(now += std::chrono::milliseconds(1));
    raft->Process(now, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = state->CurrentTerm},
        TRequestVoteResponse{.VoteGranted = 1}));
    raft->ProcessTimeout(now += std::chrono::milliseconds(1));
    ASSERT_TRUE(raft->CurrentStateName() == EState::LEADER);

    // Each peer rejects probes until the leader backs off to the snapshot;
    // node 3 advertises fence support, node 2 everything but that.
    auto awaitSnapshot = [&](uint32_t id, TEndpoint& endpoint, uint32_t padding) {
        for (int round = 0; round < 8; ++round) {
            auto found = std::find_if(endpoint.Messages.rbegin(), endpoint.Messages.rend(), [](const auto& message) {
                return message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_REQUEST);
            });
            if (found != endpoint.Messages.rend()) return found->template Cast<TInstallSnapshotRequest>();
            const auto append = last(endpoint, EMessageType::APPEND_ENTRIES_REQUEST).Cast<TAppendEntriesRequest>();
            raft->Process(now, NewHoldedMessage(
                TMessageEx{.Src = id, .Dst = 1, .Term = state->CurrentTerm, .Seqno = append->Seqno},
                TAppendEntriesResponse{.MatchIndex = 0, .Success = 0, .Padding = padding}));
            raft->ProcessTimeout(now += std::chrono::seconds(1));
        }
        ADD_FAILURE() << FormatFailure("the leader never sent node %u a snapshot", id);
        return TMessageHolder<TInstallSnapshotRequest>{};
    };
    const uint32_t capable = TAppendEntriesResponse::SupportsInstallSnapshot |
        TAppendEntriesResponse::SupportsApplicationSnapshotInstall |
        TAppendEntriesResponse::SupportsJointConsensus;
    const auto toCapable = awaitSnapshot(3, *toThree, capable | TAppendEntriesResponse::SupportsJointElectionFence);
    ASSERT_EQ(toCapable->SnapshotIndex, 2);
    ASSERT_TRUE(toCapable->Done & TInstallSnapshotRequest::JointElectionFenceLeader);
    const auto toOlder = awaitSnapshot(2, *toTwo, capable);
    ASSERT_FALSE(toOlder->Done & TInstallSnapshotRequest::JointElectionFenceLeader);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, snapshot_without_configuration_discards_newer_term_pending_entry) {
#ifdef __linux__
    // A deposed leader's joint entry reached this follower only. The next
    // leader never committed a configuration entry and compacted past that
    // index, so its snapshot carries no configuration metadata. That proves
    // the pending entry is not committed (randomized simulation, seed 233).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-legacy-discards-pending-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(Ordinary(2));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}}));
    state->CommitIndex = 1; state->Commit();
    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, leader}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto sendSnapshot = [&](uint64_t index, uint64_t term, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(TSnapshot{index, term, {1, 2, 3}, std::to_string(index)});
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 1; request->Dst = 2; request->Term = rpcTerm;
        request->SnapshotIndex = index; request->SnapshotTerm = term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // In the pending entry's own term the image cannot omit that entry.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(3, 2, 4);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);

    sendSnapshot(6, 4, 4);
    ASSERT_FALSE(replies.empty());
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->SnapshotIndex, 6); ASSERT_EQ(state->LastLogIndex, 6);
    ASSERT_EQ(app->LastAppliedIndex, 6);
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, snapshot_history_from_pending_stable_entry_installs) {
#ifdef __linux__
    // Node 2 committed the joint entry {1, 2, 3} -> {1, 3} but not its stable
    // successor. The leader committed that successor, began the next change
    // and compacted past both. Its image's history starts at the pending
    // stable entry's identity, which proves that entry committed (randomized
    // simulation, seed 2631).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-from-pending-stable-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 3}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 2, {1, 2, 3}, {1, 3}}));
    state->CommitIndex = 1; state->Commit();
    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, leader}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto image = [](uint64_t stableTerm) {
        TSnapshot snapshot{6, 3, {1, 3}, "6"};
        snapshot.JointVoters = {3};
        snapshot.ConfigurationIndex = 4; snapshot.ConfigurationTerm = 3;
        snapshot.PreviousVoters = {1, 3};
        snapshot.PreviousConfigurationIndex = 2; snapshot.PreviousConfigurationTerm = stableTerm;
        snapshot.PreviousJointIndex = 4; snapshot.PreviousJointTerm = 3;
        snapshot.ConfigurationTransitions = {
            {{1, 2, 3}, {1, 3}, 0, 0, 1, 2, 2, stableTerm},
            {{1, 3}, {3}, 2, stableTerm, 4, 3, 0, 0},
        };
        return snapshot;
    };
    auto sendSnapshot = [&](const TSnapshot& snapshot) {
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 1; request->Dst = 2; request->Term = 3;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // A stable entry with another term at that index is not the local one.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(image(2));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);

    sendSnapshot(image(3));
    ASSERT_FALSE(replies.empty());
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    ASSERT_EQ(state->SnapshotIndex, 6);
    ASSERT_EQ(app->LastAppliedIndex, 6);
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());
    ASSERT_TRUE(raft->GetConfigurationState().Committed.NewVoters() == (std::vector<uint32_t>{3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, candidate_adopts_term_of_refused_pre_vote) {
    // A candidate whose prospective term is not newer than its peers' gets
    // refused forever unless it adopts the newer term a refusal carries
    // (randomized simulation, seed 1870).
    auto state = std::make_shared<TState>();
    auto peer1 = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, peer1}, {3, std::make_shared<TEndpoint>()}};
    TRaft raft(state, 2, peers);
    auto now = ITimeSource::Time{} + std::chrono::hours(1);
    raft.ProcessTimeout(now);
    const auto term = state->CurrentTerm;
    auto preVote = std::find_if(peer1->Messages.rbegin(), peer1->Messages.rend(), [](const auto& message) {
        return message->Type == uint32_t(EMessageType::PRE_VOTE_REQUEST);
    });
    ASSERT_TRUE(preVote != peer1->Messages.rend());
    const auto request = preVote->Cast<TPreVoteRequest>();

    // A granted pre-vote from a newer term changes nothing.
    raft.Process(now, NewHoldedMessage(
        TMessageEx{.Src = 3, .Dst = 2, .Term = term + 5, .Seqno = request->Seqno},
        TPreVoteResponse{.ProspectiveTerm = request->ProspectiveTerm, .VoteGranted = 1}));
    ASSERT_EQ(state->CurrentTerm, term);

    raft.Process(now, NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 2, .Term = term + 5, .Seqno = request->Seqno},
        TPreVoteResponse{.ProspectiveTerm = request->ProspectiveTerm, .VoteGranted = 0}));
    ASSERT_EQ(state->CurrentTerm, term + 5);
    ASSERT_EQ(state->VotedFor, 0);
    ASSERT_TRUE(raft.CurrentStateName() == EState::FOLLOWER);
}

TEST(Configuration, leader_that_joined_in_reported_transition_can_send_history) {
#ifdef __linux__
    // Node 4 committed voters {2, 3} and then missed the change that added
    // node 5. Node 5 leads a newer term and sends an image whose history
    // reports that change. As the leader of the term it needs to be a voter
    // only after the transitions it reports, not before (randomized
    // simulation, seed 2967).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joined-leader-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {2, 3}}));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 3, {1, 2, 3}, {2, 3}}));
    state->Append(Ordinary(3));
    state->CommitIndex = 3; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()},
        {3, std::make_shared<TEndpoint>()}, {5, leader}};
    auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4, 5});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));

    TSnapshot image{10, 5, {2, 3, 5}, "10"};
    image.StableConfiguration = true;
    image.ConfigurationIndex = 8; image.ConfigurationTerm = 5;
    image.PreviousVoters = {2, 3};
    image.PreviousConfigurationIndex = 2; image.PreviousConfigurationTerm = 3;
    image.PreviousJointIndex = 6; image.PreviousJointTerm = 4;
    image.ConfigurationTransitions = {
        {{1, 2, 3}, {2, 3}, 0, 0, 1, 3, 2, 3},
        {{2, 3}, {2, 3, 5}, 2, 3, 6, 4, 8, 5},
    };
    const auto bytes = EncodeSnapshot(image);
    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
    request->Seqno = 1; request->Src = 5; request->Dst = 4; request->Term = 5;
    request->SnapshotIndex = 10; request->SnapshotTerm = 5; request->TotalBytes = bytes.size();
    request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
    request->LeaderId = 5;
    memcpy(request->Data, bytes.data(), bytes.size());
    raft->Process(ITimeSource::Time{}, request);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 10);
    ASSERT_EQ(app->LastAppliedIndex, 10);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3, 5}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

// The same for an image that carries only its predecessor (lineage), not the
// whole history, as older servers send (SnapshotMetadataExtendsKnownStable).
// The randomized simulation sends histories only and stopped reaching this
// path (tools/coverage.sh). Once another node is known to lead the term, node
// 5, in neither the committed voters nor both of the image's sets, is
// refused.
TEST(Configuration, leader_that_joined_in_reported_transition_can_send_lineage) {
#ifdef __linux__
    for (const bool otherLeaderKnown : {false, true}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-joined-leader-lineage-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 3;
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {2, 3}}));
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 3, {1, 2, 3}, {2, 3}}));
        state->Append(Ordinary(3));
        state->CommitIndex = 3; state->Commit();
        std::vector<TMessageHolder<TMessage>> toLeader;
        auto leader = std::make_shared<TEndpoint>();
        leader->Route = [&](auto message) { toLeader.push_back(message); };
        TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()},
            {3, std::make_shared<TEndpoint>()}, {5, leader}};
        auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4, 5});
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        if (otherLeaderKnown) {
            raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 4, .Term = 5, .Seqno = 1},
                TAppendEntriesRequest{.PrevLogIndex = 3, .PrevLogTerm = 3, .LeaderCommit = 3, .LeaderId = 2}));
            ASSERT_EQ(state->CurrentTerm, 5);
            ASSERT_EQ(raft->GetLeaderId(), 2);
        }

        TSnapshot image{10, 5, {2, 3, 5}, "10"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 8; image.ConfigurationTerm = 5;
        image.PreviousVoters = {2, 3};
        image.PreviousConfigurationIndex = 2; image.PreviousConfigurationTerm = 3;
        image.PreviousJointIndex = 6; image.PreviousJointTerm = 4;
        ASSERT_TRUE(image.ConfigurationTransitions.empty());
        const auto bytes = EncodeSnapshot(image);
        ASSERT_EQ(bytes.substr(0, 8), "MRFTS004");
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 2; request->Src = 5; request->Dst = 4; request->Term = 5;
        request->SnapshotIndex = 10; request->SnapshotTerm = 5; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 5;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        if (otherLeaderKnown) {
            ASSERT_EQ(state->SnapshotIndex, 0);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));
        } else {
            ASSERT_FALSE(toLeader.empty());
            const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
            ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
            ASSERT_EQ(state->SnapshotIndex, 10);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3, 5}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}

// A follower that committed a joint configuration accepts the image of its
// stable successor from the leader of a newer term even if that leader left
// in the transition (randomized simulation, seeds 23007, 32421, 35455 and
// 41793). Any other sender must stay a voter: once node 2 is known to lead
// the term, node 1, which the change removed, is refused. No test,
// simulation or harness run reached that refusal (tools/coverage.sh).
TEST(Configuration, stable_successor_image_from_a_removed_voter_needs_its_term) {
#ifdef __linux__
    for (const bool otherLeaderKnown : {false, true}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-removed-sender-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 3;
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {2, 3}}));
        state->Append(Ordinary(3));
        state->CommitIndex = 2; state->Commit();
        std::vector<TMessageHolder<TMessage>> toSender;
        auto sender = std::make_shared<TEndpoint>();
        sender->Route = [&](auto message) { toSender.push_back(message); };
        TNodeDict peers{{1, sender}, {2, std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 3, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        if (otherLeaderKnown) {
            raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 3, .Term = 5, .Seqno = 1},
                TAppendEntriesRequest{.PrevLogIndex = 2, .PrevLogTerm = 3, .LeaderCommit = 2,
                    .LeaderId = 2}));
            ASSERT_EQ(state->CurrentTerm, 5);
            ASSERT_EQ(raft->GetLeaderId(), 2);
        }

        TSnapshot image{6, 5, {2, 3}, "6"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 4; image.ConfigurationTerm = 4;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 1; image.PreviousJointTerm = 3;
        image.ConfigurationTransitions = {{{1, 2, 3}, {2, 3}, 0, 0, 1, 3, 4, 4}};
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 2; request->Src = 1; request->Dst = 3; request->Term = 5;
        request->SnapshotIndex = 6; request->SnapshotTerm = 5; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        if (otherLeaderKnown) {
            ASSERT_EQ(state->SnapshotIndex, 0);
        } else {
            ASSERT_FALSE(toSender.empty());
            const auto reply = toSender.back().Cast<TInstallSnapshotResponse>();
            ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
            ASSERT_EQ(state->SnapshotIndex, 6);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}

// An image at a locally pending configuration entry is probed with that
// entry treated as committed, and only that probe may accept it. Node 3 holds
// the joint {1,2,3}->{2,3} committed and its stable successor pending; node 2
// leads term 5. The leader's image of the stable entry installs. The same
// image from node 1, which the change removes and which does not lead the
// term, is refused; a fallback after that probe used to accept it from any
// voter of the committed joint (randomized simulation, seed 5465).
TEST(Configuration, image_at_pending_entry_is_accepted_only_as_committed) {
#ifdef __linux__
    for (const uint32_t sender : {2u, 1u}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-entry-image-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 3);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 3;
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {2, 3}}));
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 3, {1, 2, 3}, {2, 3}}));
        state->CommitIndex = 1; state->Commit();
        std::vector<TMessageHolder<TMessage>> toSender;
        auto senderEndpoint = std::make_shared<TEndpoint>();
        senderEndpoint->Route = [&](auto message) { toSender.push_back(message); };
        TNodeDict peers{{1, sender == 1 ? senderEndpoint : std::make_shared<TEndpoint>()},
            {2, sender == 2 ? senderEndpoint : std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 3, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 3, .Term = 5, .Seqno = 1},
            TAppendEntriesRequest{.PrevLogIndex = 2, .PrevLogTerm = 3, .LeaderCommit = 1, .LeaderId = 2}));
        ASSERT_EQ(state->CurrentTerm, 5);
        ASSERT_EQ(raft->GetLeaderId(), 2);
        ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 1);

        TSnapshot image{6, 5, {2, 3}, "6"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 2; image.ConfigurationTerm = 3;
        image.PreviousVoters = {1, 2, 3};
        image.PreviousJointIndex = 1; image.PreviousJointTerm = 3;
        const auto bytes = EncodeSnapshot(image);
        ASSERT_EQ(bytes.substr(0, 8), "MRFTS004");
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 2; request->Src = sender; request->Dst = 3; request->Term = 5;
        request->SnapshotIndex = 6; request->SnapshotTerm = 5; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = sender;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        if (sender == 1) {
            ASSERT_EQ(state->SnapshotIndex, 0);
        } else {
            ASSERT_FALSE(toSender.empty());
            const auto reply = toSender.back().Cast<TInstallSnapshotResponse>();
            ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
            ASSERT_EQ(state->SnapshotIndex, 6);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}

// An image's membership history must agree with the history this node has
// committed wherever both hold a transition. Node 2 has data on disk, so it
// recovers its membership from images (stale-store recovery), which compared
// the history only from where it leaves the committed configuration: an image
// that reported a different term for the first joint entry than node 2's
// committed log holds was installed. It is refused now; the genuine history
// installs.
TEST(Configuration, snapshot_history_contradicting_the_committed_one_is_refused) {
#ifdef __linux__
    for (const bool forged : {true, false}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-forged-history-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 3;
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 3, 0, 0, {1, 2, 3}, {2, 3}}));
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 3, {1, 2, 3}, {2, 3}}));
        state->Append(Ordinary(3));
        state->CommitIndex = 3; state->Commit();
        std::vector<TMessageHolder<TMessage>> toLeader;
        auto leader = std::make_shared<TEndpoint>();
        leader->Route = [&](auto message) { toLeader.push_back(message); };
        TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {3, leader},
            {4, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 2, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));

        TSnapshot image{10, 5, {2, 3, 5}, "10"};
        image.StableConfiguration = true;
        image.ConfigurationIndex = 8; image.ConfigurationTerm = 5;
        image.PreviousVoters = {2, 3};
        image.PreviousConfigurationIndex = 2; image.PreviousConfigurationTerm = 3;
        image.PreviousJointIndex = 6; image.PreviousJointTerm = 4;
        image.ConfigurationTransitions = {
            {{1, 2, 3}, {2, 3}, 0, 0, 1, forged ? 2u : 3u, 2, 3},
            {{2, 3}, {2, 3, 5}, 2, 3, 6, 4, 8, 5},
        };
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 3; request->Dst = 2; request->Term = 5;
        request->SnapshotIndex = 10; request->SnapshotTerm = 5; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 3;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
        if (forged) {
            ASSERT_EQ(state->SnapshotIndex, 0);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3}));
        } else {
            ASSERT_FALSE(toLeader.empty());
            const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
            ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
            ASSERT_EQ(state->SnapshotIndex, 10);
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2, 3, 5}));
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}

TEST(Configuration, leader_absent_from_image_can_send_history) {
#ifdef __linux__
    // Node 5 joined after the image it sends was taken, so it appears in none
    // of the image's voter sets, and it then forwards the earlier-term stable
    // entry that ends that change. As the leader of a newer term it may do
    // both (randomized simulation, seed 5188).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-absent-leader-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(Ordinary(1));
    state->CommitIndex = 1; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {2, std::make_shared<TEndpoint>()},
        {3, std::make_shared<TEndpoint>()}, {5, leader}};
    auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4, 5});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();

    TSnapshot image{5, 3, {1, 2, 3}, "5"};
    image.JointVoters = {1, 2};
    image.ConfigurationIndex = 2; image.ConfigurationTerm = 2;
    image.PreviousVoters = {1, 2, 3};
    image.PreviousJointIndex = 2; image.PreviousJointTerm = 2;
    image.ConfigurationTransitions = {{{1, 2, 3}, {1, 2}, 0, 0, 2, 2, 0, 0}};
    const auto bytes = EncodeSnapshot(image);
    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
    request->Seqno = 1; request->Src = 5; request->Dst = 4; request->Term = 4;
    request->SnapshotIndex = 5; request->SnapshotTerm = 3; request->TotalBytes = bytes.size();
    request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
    request->LeaderId = 5;
    memcpy(request->Data, bytes.data(), bytes.size());
    raft->Process(ITimeSource::Time{}, request);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 5);
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());

    // Node 5 forwards the stable successor that node 1 appended in term 3.
    auto append = NewHoldedMessage(TMessageEx{.Src = 5, .Dst = 4, .Term = 4, .Seqno = 2},
        TAppendEntriesRequest{.PrevLogIndex = 5, .PrevLogTerm = 3,
            .LeaderCommit = 6 | TAppendEntriesRequest::JointElectionFenceLeader,
            .LeaderId = 5, .Nentries = 1});
    append.InitPayload(1);
    append.Payload[0] = EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 2, 2, {1, 2, 3}, {1, 2}});
    raft->Process(ITimeSource::Time{}, append);
    const auto appended = toLeader.back().Cast<TAppendEntriesResponse>();
    ASSERT_EQ(appended->Type, uint32_t(EMessageType::APPEND_ENTRIES_RESPONSE));
    ASSERT_TRUE(appended->Success);
    ASSERT_EQ(state->LastLogIndex, 6);
    ASSERT_EQ(state->CommitIndex, 6);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, committed_joint_follows_history_past_its_stable_successor) {
#ifdef __linux__
    // Node 2 committed the joint entry {1, 2, 3} -> {2, 3}. The leader
    // finalized it, made a further change to {3} and compacted past both. The
    // image's history reports the joint finalized and then that change
    // (randomized simulation, seed 6517).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-history-past-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {2, 3}}));
    state->Append(Ordinary(2));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {3, leader}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());

    auto image = [](uint64_t jointTerm) {
        TSnapshot snapshot{10, 6, {3}, "10"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 8; snapshot.ConfigurationTerm = 6;
        snapshot.PreviousVoters = {2, 3};
        snapshot.PreviousConfigurationIndex = 4; snapshot.PreviousConfigurationTerm = 5;
        snapshot.PreviousJointIndex = 6; snapshot.PreviousJointTerm = 6;
        snapshot.ConfigurationTransitions = {
            {{1, 2, 3}, {2, 3}, 0, 0, 1, jointTerm, 4, 5},
            {{2, 3}, {3}, 4, 5, 6, 6, 8, 6},
        };
        return snapshot;
    };
    auto sendSnapshot = [&](const TSnapshot& snapshot) {
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 3; request->Dst = 2; request->Term = 6;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 3;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // A history naming another joint entry at that index is not this one.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(image(1));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toLeader.empty());

    const auto anchored = image(2);
    sendSnapshot(anchored);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 10);
    ASSERT_EQ(app->LastAppliedIndex, 10);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, pending_joint_follows_history_past_its_stable_successor) {
#ifdef __linux__
    // As above, but node 2 still holds the joint entry as pending; the
    // image's history proves it committed (randomized simulation, seed 7933).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-pending-joint-history-past-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {2, 3}}));
    state->Append(Ordinary(2));
    state->CommitIndex = 0; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{1, std::make_shared<TEndpoint>()}, {3, leader}};
    auto raft = std::make_shared<TRaft>(state, 2, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto image = [](uint64_t jointTerm) {
        TSnapshot snapshot{10, 6, {3}, "10"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 8; snapshot.ConfigurationTerm = 6;
        snapshot.PreviousVoters = {2, 3};
        snapshot.PreviousConfigurationIndex = 4; snapshot.PreviousConfigurationTerm = 5;
        snapshot.PreviousJointIndex = 6; snapshot.PreviousJointTerm = 6;
        snapshot.ConfigurationTransitions = {
            {{1, 2, 3}, {2, 3}, 0, 0, 1, jointTerm, 4, 5},
            {{2, 3}, {3}, 4, 5, 6, 6, 8, 6},
        };
        return snapshot;
    };
    auto sendSnapshot = [&](const TSnapshot& snapshot) {
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 3; request->Dst = 2; request->Term = 6;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 3;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // A history naming this entry's index and term with other voters
    // contradicts it.
    const auto before = static_cast<TStateFields>(*state);
    auto otherVoters = image(2);
    otherVoters.PreviousVoters = {1, 3};
    otherVoters.ConfigurationTransitions[0].NewVoters = {1, 3};
    otherVoters.ConfigurationTransitions[1].OldVoters = {1, 3};
    sendSnapshot(otherVoters);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toLeader.empty());

    const auto anchored = image(2);
    sendSnapshot(anchored);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 10);
    ASSERT_EQ(app->LastAppliedIndex, 10);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, history_without_pending_entry_discards_it) {
#ifdef __linux__
    // Node 1 holds a deposed leader's joint entry at index 5 as pending. The
    // leader's newer image has a history that continues from the committed
    // configuration and lists every configuration entry committed since; the
    // pending entry is not among them, so it was never committed (randomized
    // simulation, seed 18736).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-discards-pending-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    for (int i = 0; i < 4; ++i) state->Append(Ordinary(2));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {3}}));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{2, leader}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto image = [](uint64_t jointIndex, uint64_t jointTerm, std::vector<uint32_t> next) {
        TSnapshot snapshot{50, 6, next, "50"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 44; snapshot.ConfigurationTerm = 5;
        snapshot.PreviousVoters = {1, 2, 3};
        snapshot.PreviousJointIndex = jointIndex; snapshot.PreviousJointTerm = jointTerm;
        snapshot.ConfigurationTransitions = {{{1, 2, 3}, next, 0, 0, jointIndex, jointTerm, 44, 5}};
        return snapshot;
    };
    auto sendSnapshot = [&](const TSnapshot& snapshot) {
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 6;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // A history that names this entry's index and term with other voters
    // contradicts it.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(image(5, 2, {2}));
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toLeader.empty());

    const auto anchored = image(25, 4, {2});
    sendSnapshot(anchored);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 50); ASSERT_EQ(state->LastLogIndex, 50);
    ASSERT_EQ(app->LastAppliedIndex, 50);
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, history_ending_before_pending_entry_discards_it) {
#ifdef __linux__
    // As above, but the image's configuration ends before the pending entry at
    // index 5; the history still lists every configuration entry committed
    // up to the image, which covers the entry (randomized simulation, seed
    // 37778).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-before-pending-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    for (int i = 0; i < 4; ++i) state->Append(Ordinary(2));
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {3}}));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{2, leader}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    auto image = [](uint64_t jointIndex, uint64_t jointTerm, std::vector<uint32_t> next) {
        TSnapshot snapshot{50, 6, next, "50"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 4; snapshot.ConfigurationTerm = 5;
        snapshot.PreviousVoters = {1, 2, 3};
        snapshot.PreviousJointIndex = jointIndex; snapshot.PreviousJointTerm = jointTerm;
        snapshot.ConfigurationTransitions = {{{1, 2, 3}, next, 0, 0, jointIndex, jointTerm, 4, 5}};
        return snapshot;
    };
    auto sendSnapshot = [&](const TSnapshot& snapshot) {
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 6;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // A history that does not start from the committed configuration proves
    // nothing about the entry.
    const auto before = static_cast<TStateFields>(*state);
    auto unanchored = image(3, 4, {2});
    unanchored.PreviousVoters = {1, 2};
    unanchored.ConfigurationTransitions[0].OldVoters = {1, 2};
    sendSnapshot(unanchored);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toLeader.empty());

    const auto anchored = image(3, 4, {2});
    sendSnapshot(anchored);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 50); ASSERT_EQ(state->LastLogIndex, 50);
    ASSERT_EQ(app->LastAppliedIndex, 50);
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, image_before_older_term_pending_entry_discards_it) {
#ifdef __linux__
    // Node 1, outside the leader's configuration, holds a deposed leader's
    // joint entry at index 11, term 2, as pending. The leader's image ends at
    // index 7 with term 3. A snapshot holds only committed entries and terms
    // never decrease along the committed log, so an entry after (7, 3) with an
    // older term was never committed, and the image replaces it (randomized
    // simulation, seed 37778 with SIM_PIPELINE=4: the node refused every
    // snapshot). A pending entry with a newer term than the image may be
    // committed, and is still kept.
    auto run = [](uint64_t pendingTerm, bool installs) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-image-before-pending-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = pendingTerm;
        for (int i = 0; i < 10; ++i) state->Append(Ordinary(2));
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, pendingTerm, 0, 0, {1, 2, 3}, {3}}));
        state->CommitIndex = 2; state->Commit();
        std::vector<TMessageHolder<TMessage>> toLeader;
        auto leader = std::make_shared<TEndpoint>();
        leader->Route = [&](auto message) { toLeader.push_back(message); };
        TNodeDict peers{{2, leader}, {3, std::make_shared<TEndpoint>()}};
        auto raft = std::make_shared<TRaft>(state, 1, peers);
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, peers);
        processor.ProcessCommitted();
        ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

        TSnapshot snapshot{7, 3, {2}, "7"};
        snapshot.StableConfiguration = true;
        snapshot.ConfigurationIndex = 6; snapshot.ConfigurationTerm = 3;
        snapshot.PreviousVoters = {1, 2, 3};
        snapshot.PreviousJointIndex = 5; snapshot.PreviousJointTerm = 3;
        snapshot.ConfigurationTransitions = {{{1, 2, 3}, {2}, 0, 0, 5, 3, 6, 3}};
        const auto bytes = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 6;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, bytes.data(), bytes.size());
        const auto before = static_cast<TStateFields>(*state);
        raft->Process(ITimeSource::Time{}, request);
        if (installs) {
            ASSERT_FALSE(toLeader.empty());
            const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
            ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
            ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
            ASSERT_EQ(state->SnapshotIndex, 7); ASSERT_EQ(state->LastLogIndex, 7);
            ASSERT_EQ(app->LastAppliedIndex, 7);
            ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());
            ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2}));
        } else {
            ASSERT_EQ(state->SnapshotIndex, before.SnapshotIndex);
            ASSERT_EQ(state->LastLogIndex, 11);
            ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());
            for (auto message : toLeader)
                if (message->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE))
                    ASSERT_FALSE(message.template Cast<TInstallSnapshotResponse>()->Installed);
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    };
    run(2, true);
    run(4, false);
#endif
}

TEST(Configuration, history_completing_committed_joint_discards_pending_successor) {
#ifdef __linux__
    // Node 1 committed the joint entry {1, 2, 3} -> {1, 2, 5} at index 5 and
    // holds a deposed leader's stable successor of it at index 10, term 2, as
    // pending. The leader's image finalized the joint at 24, term 3, and its
    // history continues from the committed joint without naming index 10, so
    // that entry was never committed; the image completes the committed joint
    // (randomized simulation, seed 2158 with SIM_TRANSFERS=1 SIM_CLOCK_SKEW=1:
    // the node refused every snapshot as a metadata mismatch).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-completes-committed-joint-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 1);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    for (int i = 0; i < 4; ++i) state->Append(Ordinary(2));
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2, 5}};
    state->Append(EncodeConfigurationEntry(joint));
    for (int i = 0; i < 4; ++i) state->Append(Ordinary(2));
    auto successor = joint; successor.Phase = EConfigurationPhase::Stable;
    successor.PreviousIndex = 5; successor.PreviousTerm = 2;
    state->Append(EncodeConfigurationEntry(successor));
    state->CommitIndex = 9; state->Commit();
    std::vector<TMessageHolder<TMessage>> toLeader;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { toLeader.push_back(message); };
    TNodeDict peers{{2, leader}, {3, std::make_shared<TEndpoint>()}, {5, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().HasUncommittedConfiguration());

    TSnapshot snapshot{50, 6, {1, 2, 5}, "50"};
    snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 24; snapshot.ConfigurationTerm = 3;
    snapshot.PreviousVoters = {1, 2, 3};
    snapshot.PreviousJointIndex = 5; snapshot.PreviousJointTerm = 2;
    snapshot.ConfigurationTransitions = {{{1, 2, 3}, {1, 2, 5}, 0, 0, 5, 2, 24, 3}};
    const auto bytes = EncodeSnapshot(snapshot);
    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
    request->Seqno = 1; request->Src = 2; request->Dst = 1; request->Term = 6;
    request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
    request->TotalBytes = bytes.size();
    request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
    request->LeaderId = 2;
    memcpy(request->Data, bytes.data(), bytes.size());
    raft->Process(ITimeSource::Time{}, request);
    ASSERT_FALSE(toLeader.empty());
    const auto reply = toLeader.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 50); ASSERT_EQ(state->LastLogIndex, 50);
    ASSERT_EQ(app->LastAppliedIndex, 50);
    ASSERT_FALSE(raft->GetConfigurationState().HasUncommittedConfiguration());
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 5}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, absent_term_leader_can_send_joint_stable_successor) {
#ifdef __linux__
    // Node 4 committed the joint entry {1, 2, 3} -> {2}. Node 5 joined after
    // the joint was finalized and now leads a newer term; its image is that
    // stable successor, whose voters do not include it (randomized simulation,
    // seeds 23007 and 32421). A sender that appears in the joint but not after
    // it is still rejected.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-absent-leader-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 2;
    state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {2}}));
    state->Append(Ordinary(2));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> replies;
    auto toOne = std::make_shared<TEndpoint>();
    toOne->Route = [&](auto message) { replies.push_back(message); };
    auto toFive = std::make_shared<TEndpoint>();
    toFive->Route = [&](auto message) { replies.push_back(message); };
    TNodeDict peers{{1, toOne}, {2, std::make_shared<TEndpoint>()}, {3, std::make_shared<TEndpoint>()},
        {5, toFive}};
    auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4, 5});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();
    ASSERT_TRUE(raft->GetConfigurationState().Committed.IsJoint());

    TSnapshot image{10, 4, {2}, "10"};
    image.StableConfiguration = true;
    image.ConfigurationIndex = 6; image.ConfigurationTerm = 4;
    image.PreviousVoters = {1, 2, 3};
    image.PreviousJointIndex = 1; image.PreviousJointTerm = 2;
    image.ConfigurationTransitions = {{{1, 2, 3}, {2}, 0, 0, 1, 2, 6, 4}};
    auto sendSnapshot = [&](uint32_t sender, uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = sender; request->Dst = 4; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = sender;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // Node 2 leads term 2 here, so node 1, an old-only voter, is not the
    // term's leader and cannot certify the successor.
    raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 4, .Term = 2, .Seqno = 1},
        TAppendEntriesRequest{.PrevLogIndex = 2, .PrevLogTerm = 2, .LeaderCommit = 2, .LeaderId = 2}));
    ASSERT_EQ(raft->GetLeaderId(), 2);
    const auto before = static_cast<TStateFields>(*state);
    replies.clear();
    sendSnapshot(1, 2);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(replies.empty() || !replies.back().Cast<TInstallSnapshotResponse>()->Success);
    replies.clear();

    sendSnapshot(5, 6);
    ASSERT_FALSE(replies.empty());
    const auto reply = replies.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 10);
    ASSERT_EQ(app->LastAppliedIndex, 10);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, gapped_history_is_trusted_only_from_the_term_leader) {
#ifdef __linux__
    // Node 1 was removed in the first reported change and re-added in the
    // second. The leader of the request's term is trusted for its committed
    // history across such a gap (Raft dissertation, section 4.1; randomized
    // simulation, seeds 21036, 30694, 32685). Any other sender must have stayed
    // a voter through every reported change.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-gapped-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 5;
    state->Append(Ordinary(2)); state->Append(Ordinary(2));
    state->CommitIndex = 2; state->Commit();
    std::vector<TMessageHolder<TMessage>> toOne, toTwo;
    auto one = std::make_shared<TEndpoint>();
    one->Route = [&](auto message) { toOne.push_back(message); };
    auto two = std::make_shared<TEndpoint>();
    two->Route = [&](auto message) { toTwo.push_back(message); };
    TNodeDict peers{{1, one}, {2, two}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 4, peers, std::vector<uint32_t>{4});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();

    // Node 2 leads term 5.
    raft->Process(ITimeSource::Time{}, NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 4, .Term = 5, .Seqno = 1},
        TAppendEntriesRequest{.PrevLogIndex = 2, .PrevLogTerm = 2, .LeaderCommit = 2, .LeaderId = 2}));
    ASSERT_EQ(raft->GetLeaderId(), 2);

    TSnapshot image{8, 3, {1, 2, 3}, "8"};
    image.StableConfiguration = true;
    image.ConfigurationIndex = 6; image.ConfigurationTerm = 3;
    image.PreviousVoters = {2, 3};
    image.PreviousConfigurationIndex = 4; image.PreviousConfigurationTerm = 2;
    image.PreviousJointIndex = 5; image.PreviousJointTerm = 3;
    image.ConfigurationTransitions = {
        {{1, 2, 3}, {2, 3}, 0, 0, 3, 2, 4, 2},
        {{2, 3}, {1, 2, 3}, 4, 2, 5, 3, 6, 3},
    };
    auto sendSnapshot = [&](uint64_t rpcTerm) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Seqno = 1; request->Src = 1; request->Dst = 4; request->Term = rpcTerm;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };
    // In term 5 node 1 is not the leader, so the gap is disqualifying.
    const auto before = static_cast<TStateFields>(*state);
    sendSnapshot(5);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    ASSERT_TRUE(toOne.empty() || !toOne.back().Cast<TInstallSnapshotResponse>()->Success);
    toOne.clear();

    // As the leader of term 6 its history is trusted.
    sendSnapshot(6);
    ASSERT_FALSE(toOne.empty());
    const auto reply = toOne.back().Cast<TInstallSnapshotResponse>();
    ASSERT_EQ(reply->Type, uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE));
    ASSERT_TRUE(reply->Installed); ASSERT_TRUE(reply->Success);
    ASSERT_EQ(state->SnapshotIndex, 8);
    ASSERT_EQ(app->LastAppliedIndex, 8);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, joint_snapshot_install_requires_matching_joint_history_and_recovers) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-snapshot-runtime-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    TSnapshot snapshot{4, 2, {1}, "4"};
    snapshot.JointVoters = {1, 2};
    snapshot.ConfigurationIndex = 2; snapshot.ConfigurationTerm = 2;
    snapshot.PreviousVoters = {1};
    snapshot.PreviousConfigurationIndex = 1; snapshot.PreviousConfigurationTerm = 1;
    snapshot.PreviousJointIndex = 2; snapshot.PreviousJointTerm = 2;
    snapshot.ConfigurationTransitions.push_back({{1}, {1, 2}, 1, 1, 2, 2, 0, 0});
    auto olderFormatSnapshot = snapshot;
    olderFormatSnapshot.PreviousVoters.clear();
    olderFormatSnapshot.PreviousConfigurationIndex = 0;
    olderFormatSnapshot.PreviousConfigurationTerm = 0;
    olderFormatSnapshot.PreviousJointIndex = 0;
    olderFormatSnapshot.PreviousJointTerm = 0;
    olderFormatSnapshot.ConfigurationTransitions.clear();
    ASSERT_TRUE(EncodeSnapshot(olderFormatSnapshot).substr(0, 8) == "MRFTS002");
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        state->BindVoters({1}); // Original binding stays distinct from active joint membership.
        TSnapshot priorStable{1, 1, {1}, "1"};
        priorStable.StableConfiguration = true;
        priorStable.ConfigurationIndex = 1; priorStable.ConfigurationTerm = 1;
        state->InstallSnapshot(priorStable);
        state->CurrentTerm = 2;
        const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 1, 1, {1}, {1, 2}};
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(Ordinary(2)); // Uncommitted tail is replaced by the snapshot.
        state->CommitIndex = 2; state->Commit();

        std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
        auto peer = std::make_shared<TEndpoint>();
        peer->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
        auto raft = std::make_shared<TRaft>(state, 2, TNodeDict{{1, peer}}, std::vector<uint32_t>{2});
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, {{1, peer}});
        processor.ProcessCommitted();
        ASSERT_EQ(app->LastAppliedIndex, 2);

        auto sendSnapshot = [&](const TSnapshot& image, uint64_t rpcTerm) {
            const auto bytes = EncodeSnapshot(image);
            auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
            request->Src = 1; request->Dst = 2; request->Term = rpcTerm;
            request->Seqno = replies.size() + 1;
            request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
            request->Offset = 0; request->TotalBytes = bytes.size();
            request->Done = TInstallSnapshotRequest::DoneFlag |
                TInstallSnapshotRequest::JointElectionFenceLeader;
            request->LeaderId = 1;
            memcpy(request->Data, bytes.data(), bytes.size());
            raft->Process(ITimeSource::Time{}, request);
        };

        auto forged = olderFormatSnapshot; forged.JointVoters = {1, 3};
        const auto beforeForgery = static_cast<TStateFields>(*state);
        sendSnapshot(forged, 3); // Must reject before persisting the higher RPC term.
        ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeForgery);
        ASSERT_TRUE(replies.empty());

        sendSnapshot(olderFormatSnapshot, 3);
        ASSERT_EQ(state->CurrentTerm, 3);
        ASSERT_EQ(state->SnapshotIndex, snapshot.Index);
        ASSERT_EQ(state->CommitIndex, snapshot.Index);
        ASSERT_TRUE(*state->GetSnapshot() == snapshot);
        ASSERT_TRUE(replies.back()->Success); ASSERT_TRUE(replies.back()->Installed);
        ASSERT_EQ(app->LastAppliedIndex, snapshot.Index);
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    }

    // Restart from the joint boundary, then prove that retained history can
    // append and recover the stable successor from that baseline.
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        auto peer = std::make_shared<TEndpoint>();
        auto raft = std::make_shared<TRaft>(state, 2, TNodeDict{{1, peer}}, std::vector<uint32_t>{2});
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(raft->IsVoter(2));
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, {{1, peer}});
        ASSERT_EQ(app->LastAppliedIndex, snapshot.Index);
    }
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        state->CurrentTerm = 4;
        const TConfigurationRecord stable{EConfigurationPhase::Stable, 4, 2, 2, {1}, {1, 2}};
        state->Append(EncodeConfigurationEntry(stable));
        state->CommitIndex = state->LastLogIndex; state->Commit();
    }
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        auto peer = std::make_shared<TEndpoint>();
        auto raft = std::make_shared<TRaft>(state, 2, TNodeDict{{1, peer}}, std::vector<uint32_t>{2});
        ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
        auto app = std::make_shared<TSnapshotRsm>();
        TRequestProcessor processor(raft, app, {{1, peer}});
        processor.ProcessCommitted();
        ASSERT_EQ(app->LastAppliedIndex, state->CommitIndex);
        const auto recoveredStable = CaptureSnapshot(*raft, *app);
        ASSERT_TRUE(recoveredStable.HasStablePredecessor());
        ASSERT_TRUE(recoveredStable.PreviousVoters == snapshot.PreviousVoters);
        ASSERT_EQ(recoveredStable.PreviousConfigurationIndex, snapshot.PreviousConfigurationIndex);
        ASSERT_EQ(recoveredStable.PreviousConfigurationTerm, snapshot.PreviousConfigurationTerm);
        ASSERT_EQ(recoveredStable.PreviousJointIndex, snapshot.PreviousJointIndex);
        ASSERT_EQ(recoveredStable.PreviousJointTerm, snapshot.PreviousJointTerm);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
// An older server sends the stable successor of a joint configuration
// without lineage (MRFTS003). When the receiver's joint snapshot carries its
// lineage, the installed image inherits it: the predecessor is the joint's
// old set at the joint entry, and the joint's transition is completed by the
// stable entry. No test, simulation or harness run reached this
// (tools/coverage.sh): the simulation and current servers send histories.
TEST(Configuration, stable_successor_without_lineage_inherits_the_joint_lineage) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-successor-inherits-lineage-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 2);
    state->BindVoters({1, 3});
    state->CurrentTerm = 3;
    TSnapshot joint{4, 2, {1, 3}, "4"};
    joint.JointVoters = {1, 2};
    joint.ConfigurationIndex = 2; joint.ConfigurationTerm = 2;
    joint.PreviousVoters = {1, 3};
    joint.PreviousJointIndex = 2; joint.PreviousJointTerm = 2;
    joint.ConfigurationTransitions = {{{1, 3}, {1, 2}, 0, 0, 2, 2, 0, 0}};
    ASSERT_EQ(EncodeSnapshot(joint).substr(0, 8), "MRFTS007");
    state->InstallSnapshot(joint);

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto leader = std::make_shared<TEndpoint>();
    leader->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, leader}, {3, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{2});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    processor.ProcessCommitted();

    TSnapshot stable{5, 3, {1, 2}, "5"};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 5; stable.ConfigurationTerm = 3;
    const auto bytes = EncodeSnapshot(stable);
    ASSERT_EQ(bytes.substr(0, 8), "MRFTS003");
    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
    request->Seqno = 1; request->Src = 1; request->Dst = 2; request->Term = 4;
    request->SnapshotIndex = 5; request->SnapshotTerm = 3; request->TotalBytes = bytes.size();
    request->Done = TInstallSnapshotRequest::DoneFlag | TInstallSnapshotRequest::JointElectionFenceLeader;
    request->LeaderId = 1;
    memcpy(request->Data, bytes.data(), bytes.size());
    raft->Process(ITimeSource::Time{}, request);
    ASSERT_FALSE(replies.empty());
    ASSERT_TRUE(replies.back()->Installed); ASSERT_TRUE(replies.back()->Success);
    const auto installed = state->GetSnapshot();
    ASSERT_EQ(installed->Index, 5);
    ASSERT_TRUE(installed->StableConfiguration);
    ASSERT_TRUE(installed->Voters == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(installed->PreviousVoters == (std::vector<uint32_t>{1, 3}));
    ASSERT_EQ(installed->PreviousConfigurationIndex, 0);
    ASSERT_EQ(installed->PreviousJointIndex, 2); ASSERT_EQ(installed->PreviousJointTerm, 2);
    ASSERT_EQ(installed->ConfigurationTransitions.size(), 1);
    const auto& transition = installed->ConfigurationTransitions.front();
    ASSERT_EQ(transition.JointIndex, 2); ASSERT_EQ(transition.JointTerm, 2);
    ASSERT_EQ(transition.StableIndex, 5); ASSERT_EQ(transition.StableTerm, 3);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}

TEST(Configuration, committed_joint_snapshot_can_install_its_stable_successor) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-stable-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();

    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 3}); // The original binding remains distinct from active joint voters.
    state->CurrentTerm = 3;
    const size_t snapshotPaddingBytes = 2 * TInstallSnapshotRequest::MaxChunkBytes + 17;
    TSnapshot joint{4, 2, {1, 3}, "4" + std::string(snapshotPaddingBytes, 's')};
    joint.JointVoters = {1, 2};
    joint.ConfigurationIndex = 2; joint.ConfigurationTerm = 2;
    state->InstallSnapshot(joint);

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto peer = std::make_shared<TEndpoint>();
    peer->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    auto oldOnlyPeer = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, peer}, {3, oldOnlyPeer}};
    auto raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{2});
    auto app = std::make_shared<TSnapshotRsm>();
    app->SnapshotPaddingBytes = snapshotPaddingBytes;
    auto processor = std::make_unique<TRequestProcessor>(raft, app, peers);
    ASSERT_EQ(app->LastAppliedIndex, joint.Index);

    auto sendSnapshotChunk = [&](const TSnapshot& image, uint64_t offset,
            uint32_t count, uint32_t leaderId = 1) {
        const auto bytes = EncodeSnapshot(image);
        ASSERT_TRUE(offset <= bytes.size());
        ASSERT_TRUE(count <= bytes.size() - offset);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
        request->Src = leaderId; request->Dst = 2; request->Term = 4;
        request->Seqno = replies.size() + 1;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = offset; request->TotalBytes = bytes.size();
        request->Done = (offset + count == bytes.size() ? TInstallSnapshotRequest::DoneFlag : 0u) |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = leaderId;
        memcpy(request->Data, bytes.data() + offset, count);
        raft->Process(ITimeSource::Time{}, request);
    };
    auto sendSnapshot = [&](const TSnapshot& image, uint32_t leaderId = 1) {
        const auto bytes = EncodeSnapshot(image);
        const auto count = static_cast<uint32_t>(std::min<size_t>(
            bytes.size(), TInstallSnapshotRequest::MaxChunkBytes));
        sendSnapshotChunk(image, 0, count, leaderId);
    };

    TSnapshot wrongVoters{5, 3, {1, 3}, "5"};
    wrongVoters.StableConfiguration = true;
    wrongVoters.ConfigurationIndex = 5; wrongVoters.ConfigurationTerm = 3;
    const auto beforeWrongVoters = static_cast<TStateFields>(*state);
    sendSnapshot(wrongVoters);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeWrongVoters);
    ASSERT_TRUE(replies.empty()); // The invalid higher-term snapshot is rejected in preflight.

    TSnapshot skippedBoundary{5, 3, {1, 2}, "5"};
    skippedBoundary.StableConfiguration = true;
    skippedBoundary.ConfigurationIndex = 2; skippedBoundary.ConfigurationTerm = 2;
    sendSnapshot(skippedBoundary);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeWrongVoters);
    ASSERT_TRUE(replies.empty());

    TSnapshot stable{5, 3, {1, 2}, "5" + std::string(snapshotPaddingBytes, 's')};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 5; stable.ConfigurationTerm = 3;
    // An old-only member leading a newer term is trusted to report the
    // finalization (it may have been re-added later); see
    // test_gapped_history_is_trusted_only_from_the_term_leader.

    const auto stableBytes = EncodeSnapshot(stable);
    ASSERT_TRUE(stableBytes.size() > TInstallSnapshotRequest::MaxChunkBytes);
    sendSnapshotChunk(stable, 0, TInstallSnapshotRequest::MaxChunkBytes);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Success); ASSERT_FALSE(replies.back()->Installed);
    ASSERT_EQ(replies.back()->NextOffset, TInstallSnapshotRequest::MaxChunkBytes);
    ASSERT_EQ(state->SnapshotIndex, joint.Index);
    ASSERT_TRUE(*state->GetSnapshot() == joint);
    ASSERT_EQ(app->LastAppliedIndex, joint.Index);

    // Reconstruct the follower before completing the transfer. The partial
    // image is volatile, while the committed joint snapshot and original
    // bootstrap voter binding survive the restart.
    processor.reset();
    raft.reset();
    app.reset();
    state.reset();
    state = std::make_shared<TDurableState>(name, 2);
    raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{2});
    app = std::make_shared<TSnapshotRsm>();
    app->SnapshotPaddingBytes = snapshotPaddingBytes;
    processor = std::make_unique<TRequestProcessor>(raft, app, peers);
    processor->ProcessCommitted();
    ASSERT_TRUE(*state->GetSnapshot() == joint);
    ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 3}));
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(app->LastAppliedIndex, joint.Index);

    // A continuation from the lost transfer cannot skip the new assembly's
    // required zero offset. A complete retry then installs the stable successor.
    sendSnapshotChunk(stable, TInstallSnapshotRequest::MaxChunkBytes,
        TInstallSnapshotRequest::MaxChunkBytes);
    ASSERT_EQ(replies.size(), 2);
    ASSERT_FALSE(replies.back()->Success);
    ASSERT_FALSE(replies.back()->Installed);
    ASSERT_EQ(replies.back()->NextOffset, 0);
    ASSERT_EQ(state->SnapshotIndex, joint.Index);
    ASSERT_TRUE(*state->GetSnapshot() == joint);
    ASSERT_EQ(app->LastAppliedIndex, joint.Index);

    for (uint64_t offset = 0; offset < stableBytes.size();) {
        const auto count = static_cast<uint32_t>(std::min<uint64_t>(
            TInstallSnapshotRequest::MaxChunkBytes, stableBytes.size() - offset));
        sendSnapshotChunk(stable, offset, count);
        const auto& response = replies.back();
        ASSERT_TRUE(response->Success);
        ASSERT_EQ(response->NextOffset, offset + count);
        ASSERT_EQ(response->Installed, offset + count == stableBytes.size());
        offset += count;
    }
    ASSERT_EQ(state->CurrentTerm, 4);
    ASSERT_TRUE(*state->GetSnapshot() == stable);
    ASSERT_EQ(app->LastAppliedIndex, stable.Index);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(raft->IsVoter(2));

    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, committed_joint_log_can_anchor_stable_snapshot_successor) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-log-stable-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();

    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 3});
    state->CurrentTerm = 3;
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 3}, {1, 2}};
    state->Append(EncodeConfigurationEntry(joint));
    state->Append(Ordinary(2));
    state->CommitIndex = 2;
    state->Commit();

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto peer = std::make_shared<TEndpoint>();
    peer->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    auto oldOnlyPeer = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, peer}, {3, oldOnlyPeer}};
    auto raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{2});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);
    ASSERT_TRUE(!state->GetSnapshot());
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));

    unsigned seqno = 0;
    auto sendSnapshot = [&](const TSnapshot& image, uint32_t leaderId = 1) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Src = leaderId; request->Dst = 2; request->Term = 4;
        request->Seqno = ++seqno;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = leaderId;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };

    TSnapshot mismatched{3, 3, {1, 2}, "3"};
    mismatched.StableConfiguration = true;
    mismatched.ConfigurationIndex = 3; mismatched.ConfigurationTerm = 3;
    mismatched.PreviousVoters = {1, 4}; // Does not identify the committed joint predecessor.
    mismatched.PreviousJointIndex = 1; mismatched.PreviousJointTerm = 2;
    const auto beforeMismatch = static_cast<TStateFields>(*state);
    sendSnapshot(mismatched);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMismatch);
    ASSERT_TRUE(replies.empty()); // Reject before adopting the higher term.

    TSnapshot stable = mismatched;
    stable.PreviousVoters = {1, 3};
    TSnapshot staleSuccessor = stable;
    staleSuccessor.ConfigurationIndex = 2; staleSuccessor.ConfigurationTerm = 2;
    sendSnapshot(staleSuccessor);
    ASSERT_TRUE(static_cast<TStateFields>(*state) == beforeMismatch);
    ASSERT_TRUE(replies.empty()); // A stable config cannot predate the committed boundary.

    // A removed old-only voter leading a newer term is trusted to certify the
    // successor (it may have been re-added later); see
    // test_gapped_history_is_trusted_only_from_the_term_leader.

    sendSnapshot(stable);
    ASSERT_EQ(replies.size(), 1);
    ASSERT_TRUE(replies.back()->Success); ASSERT_TRUE(replies.back()->Installed);
    ASSERT_EQ(state->CurrentTerm, 4);
    ASSERT_EQ(state->GetSnapshot()->Index, stable.Index);
    ASSERT_TRUE(state->GetSnapshot()->StableConfiguration);
    ASSERT_TRUE(state->GetSnapshot()->PreviousVoters == (std::vector<uint32_t>{1, 3}));
    ASSERT_EQ(app->LastAppliedIndex, stable.Index);
    ASSERT_TRUE(raft->GetVoterIds() == (std::vector<uint32_t>{1, 2}));
    ASSERT_TRUE(raft->IsVoter(2));

    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, stable_snapshot_successor_rejects_conflicting_earlier_transition_history) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-history-successor-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();

    const std::vector<TSnapshotConfigurationTransition> jointHistory{
        {{1, 3}, {1, 4}, 0, 0, 1, 1, 2, 1},
        {{1, 4}, {1, 2}, 2, 1, 3, 2, 0, 0},
    };
    auto stableHistory = jointHistory;
    stableHistory.back().StableIndex = 5;
    stableHistory.back().StableTerm = 3;
    auto state = std::make_shared<TDurableState>(name, 2);
    state->BindVoters({1, 3});
    state->CurrentTerm = 3;
    TSnapshot joint{4, 2, {1, 4}, "4"};
    joint.JointVoters = {1, 2};
    joint.ConfigurationIndex = 3; joint.ConfigurationTerm = 2;
    joint.PreviousVoters = {1, 4};
    joint.PreviousConfigurationIndex = 2; joint.PreviousConfigurationTerm = 1;
    joint.PreviousJointIndex = 3; joint.PreviousJointTerm = 2;
    joint.ConfigurationTransitions = jointHistory;
    state->InstallSnapshot(joint);

    std::vector<TMessageHolder<TInstallSnapshotResponse>> replies;
    auto peer = std::make_shared<TEndpoint>();
    peer->Route = [&](auto message) { replies.push_back(message.template Cast<TInstallSnapshotResponse>()); };
    TNodeDict peers{{1, peer}, {3, std::make_shared<TEndpoint>()}, {4, std::make_shared<TEndpoint>()}};
    auto raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{2});
    auto app = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, app, peers);

    auto sendSnapshot = [&](const TSnapshot& image) {
        const auto bytes = EncodeSnapshot(image);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + bytes.size());
        request->Src = 1; request->Dst = 2; request->Term = 3;
        request->Seqno = replies.size() + 1;
        request->SnapshotIndex = image.Index; request->SnapshotTerm = image.Term;
        request->Offset = 0; request->TotalBytes = bytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 1;
        memcpy(request->Data, bytes.data(), bytes.size());
        raft->Process(ITimeSource::Time{}, request);
    };

    TSnapshot conflicting{5, 3, {1, 2}, "5"};
    conflicting.StableConfiguration = true;
    conflicting.ConfigurationIndex = 5; conflicting.ConfigurationTerm = 3;
    conflicting.PreviousVoters = {1, 4};
    conflicting.PreviousConfigurationIndex = 2; conflicting.PreviousConfigurationTerm = 1;
    conflicting.PreviousJointIndex = 3; conflicting.PreviousJointTerm = 2;
    conflicting.ConfigurationTransitions = stableHistory;
    conflicting.ConfigurationTransitions.front().OldVoters = {1, 5};
    ValidateSnapshot(conflicting); // Structurally valid, but contradicts known local lineage.

    sendSnapshot(conflicting);
    ASSERT_EQ(state->SnapshotIndex, joint.Index);
    ASSERT_TRUE(state->GetSnapshot() && *state->GetSnapshot() == joint);
    ASSERT_EQ(app->LastAppliedIndex, joint.Index);
    ASSERT_FALSE(replies.empty());
    ASSERT_FALSE(replies.back()->Success);
    ASSERT_FALSE(replies.back()->Installed);

    TSnapshot stable{5, 3, {1, 2}, "5"};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 5; stable.ConfigurationTerm = 3;
    stable.PreviousVoters = {1, 4};
    stable.PreviousConfigurationIndex = 2; stable.PreviousConfigurationTerm = 1;
    stable.PreviousJointIndex = 3; stable.PreviousJointTerm = 2;
    stable.ConfigurationTransitions = stableHistory;
    sendSnapshot(stable);
    ASSERT_TRUE(replies.back()->Success); ASSERT_TRUE(replies.back()->Installed);
    ASSERT_TRUE(*state->GetSnapshot() == stable);
    ASSERT_EQ(app->LastAppliedIndex, stable.Index);

    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
TEST(Configuration, uncommitted_joint_suffix_replacement_restores_old_voters) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-rollback-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    {
        auto peer = std::make_shared<TEndpoint>();
        auto state = std::make_shared<TDurableState>(name, 2);
        state->BindVoters({1});
        state->CurrentTerm = 2;
        auto joint = TConfigurationRecord{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
        state->Append(EncodeConfigurationEntry(joint));
        state->Commit();
        TRaft follower(state, 2, {{1, peer}}, {2});
        ASSERT_TRUE(follower.IsVoter(2));

        auto ordinary = Ordinary(3);
        auto replacement = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 3},
            TAppendEntriesRequest{.LeaderId = 1, .Nentries = 1});
        replacement.InitPayload(1); replacement.Payload[0] = ordinary;
        follower.Process(ITimeSource::Time{}, replacement);
        ASSERT_EQ(state->CurrentTerm, 3);
        ASSERT_EQ(state->LastLogIndex, 1);
        ASSERT_EQ(state->RetainedLogFlags(1), 0);
        ASSERT_FALSE(follower.IsVoter(2));
        ASSERT_TRUE(follower.GetVoterIds() == (std::vector<uint32_t>{1}));
        ASSERT_EQ(peer->Sent, 1);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
#ifdef __linux__
TEST(Configuration, durable_restart_recovers_stable_membership_roles) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-restart-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        state->BindVoters({1}); // Original binding stays fixed through both transitions.
        state->CurrentTerm = 3;
        auto addJoint = TConfigurationRecord{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
        state->Append(EncodeConfigurationEntry(addJoint));
        state->CommitIndex = 1; state->Commit();
        auto addStable = addJoint; addStable.Phase = EConfigurationPhase::Stable;
        addStable.PreviousIndex = 1; addStable.PreviousTerm = 2;
        state->Append(EncodeConfigurationEntry(addStable));
        state->CommitIndex = 2; state->Commit();
        auto removeJoint = TConfigurationRecord{EConfigurationPhase::Joint, 3, 2, 2, {1, 2}, {1}};
        state->Append(EncodeConfigurationEntry(removeJoint));
        state->CommitIndex = 3; state->Commit();
        auto removeStable = removeJoint; removeStable.Phase = EConfigurationPhase::Stable;
        removeStable.PreviousIndex = 3; removeStable.PreviousTerm = 3;
        state->Append(EncodeConfigurationEntry(removeStable));
        state->CommitIndex = 4; state->Commit();
    }
    {
        auto state = std::make_shared<TDurableState>(name, 2);
        auto peer = std::make_shared<TEndpoint>();
        TRaft raft(state, 2, {{1, peer}}, {2}); // Reconstruct from the original binding.
        ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1}));
        ASSERT_FALSE(raft.IsVoter(2));
        ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(raft.GetLearnerIds() == (std::vector<uint32_t>{2}));
        ASSERT_EQ(raft.GetVolatileState()->CommitIndex, 4);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
#endif
#ifdef __linux__
TEST(Configuration, stable_snapshot_restart_accepts_persisted_vote_for_removed_voter) {
#ifdef __linux__
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-removed-vote-snapshot-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> originalVoters{1, 2, 3, 4, 5, 6, 7};
    const std::vector<uint32_t> activeVoters{1, 3, 4, 5, 6};
    TSnapshot snapshot{3, 3, activeVoters, "stable membership checkpoint"};
    snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 2;
    snapshot.ConfigurationTerm = 3;

    for (uint32_t id : {1, 2}) {
        const auto name = (dir / "raft").string();
        {
            TDurableState state(name, id);
            state.BindVoters(originalVoters);
            state.CurrentTerm = 3;
            state.VotedFor = 2; // This vote preceded removal of voter 2 in term 3.
            state.Commit();
            state.InstallSnapshot(snapshot);
        }
        {
            auto state = std::make_shared<TDurableState>(name, id);
            TNodeDict peers;
            for (auto voter : activeVoters)
                if (voter != id) peers.emplace(voter, std::make_shared<TEndpoint>());
            auto raft = std::make_shared<TRaft>(state, id, peers);
            ASSERT_TRUE(state->GetBoundVoters() == originalVoters);
            ASSERT_TRUE(raft->GetVoterIds() == activeVoters);
            ASSERT_TRUE(raft->IsVoter(id) == (id != 2));
            ASSERT_EQ(state->VotedFor, 2);
        }
    }

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
#endif
}
#endif
#ifdef __linux__
TEST(Configuration, restart_after_membership_removal_needs_only_active_endpoints) {
#ifdef __linux__
    for (const bool compacted : {false, true}) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-removed-endpoint-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (compacted ? "-snapshot" : "-log"));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        const auto name = (dir / "raft").string();
        {
            auto state = std::make_shared<TDurableState>(name, 1);
            state->BindVoters({1, 2}); // The durable binding records the original voters.
            state->CurrentTerm = 3;
            state->Commit();
            if (compacted) {
                TSnapshot snapshot{3, 3, {1, 3}, "stable membership checkpoint"};
                snapshot.StableConfiguration = true;
                snapshot.ConfigurationIndex = 2;
                snapshot.ConfigurationTerm = 2;
                state->InstallSnapshot(snapshot);
            } else {
                TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2}, {1, 3}};
                state->Append(EncodeConfigurationEntry(joint));
                auto stable = joint;
                stable.Phase = EConfigurationPhase::Stable;
                stable.Term = 3;
                stable.PreviousIndex = 1;
                stable.PreviousTerm = 2;
                state->Append(EncodeConfigurationEntry(stable));
                state->CommitIndex = 2;
                state->Commit();
            }
        }
        {
            auto state = std::make_shared<TDurableState>(name, 1);
            TRaft raft(state, 1, {{3, std::make_shared<TEndpoint>()}});
            ASSERT_TRUE(state->GetBoundVoters() == (std::vector<uint32_t>{1, 2}));
            ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{1, 3}));
            ASSERT_TRUE(raft.GetLearnerIds().empty());
            ASSERT_EQ(raft.GetVolatileState()->CommitIndex, compacted ? 3 : 2);
        }
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    }
#endif
}
#endif
#ifdef __linux__
TEST(Configuration, restart_with_pending_removal_reports_missing_endpoints) {
#ifdef __linux__
    // A replica that was down during a removal: its log ends at the
    // committed joint entry, so removed voter 2 is still active here.
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-pending-removal-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    {
        auto state = std::make_shared<TDurableState>(name, 1);
        state->BindVoters({1, 2});
        state->CurrentTerm = 3;
        state->Commit();
        TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2}, {1, 3}};
        state->Append(EncodeConfigurationEntry(joint));
        state->CommitIndex = 1;
        state->Commit();
    }
    {
        auto state = std::make_shared<TDurableState>(name, 1);
        const auto fields = static_cast<TStateFields>(*state);
        TNodeDict nodes{{3, std::make_shared<TEndpoint>()}};
        try {
            TRaft raft(state, 1, nodes);
            FAIL() << FormatFailure("a voter without a replication target was accepted");
        } catch (const TMissingReplicationTargets& missing) {
            ASSERT_TRUE(missing.Ids == (std::vector<uint32_t>{2}));
        }
        ASSERT_TRUE(static_cast<TStateFields>(*state) == fields); // Nothing written.
        nodes[2] = std::make_shared<TEndpoint>(); // A placeholder lets it start.
        TRaft raft(state, 1, nodes);
        ASSERT_TRUE(raft.GetVoterIds() == (std::vector<uint32_t>{1, 2, 3}));
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
#endif
}
#endif
TEST(Configuration, configuration_application_advances_without_calling_state_machine) {
    auto state = std::make_shared<TState>(); auto record = Joint(); record.Term = 1;
    record.PreviousIndex = record.PreviousTerm = 0;
    state->Append(EncodeConfigurationEntry(record));
    Reject([&] { TRaft invalid(state, 1, {}); });
    ASSERT_TRUE(state->GetBoundVoters().empty());
    auto live = std::make_shared<TState>(); auto raft = std::make_shared<TRaft>(live, 1, TNodeDict{});
    auto app = std::make_shared<TCountingRsm>(); TRequestProcessor processor(raft, app, {});
    raft->ProcessTimeout({});
    processor.ProcessCommitted();
    ASSERT_EQ(app->LastAppliedIndex, 1); // Leader's initial stub.
    record.Term = live->CurrentTerm;
    live->Append(EncodeConfigurationEntry(record));
    raft->ProcessTimeout(ITimeSource::Time{} + std::chrono::seconds(1));
    processor.ProcessCommitted();
    ASSERT_EQ(app->LastAppliedIndex, 2);
    ASSERT_EQ(app->Writes, 0);
    auto compacted = std::make_shared<TState>();
    { TRaft bootstrap(compacted, 1, {}); }
    compacted->Append(Ordinary(1));
    compacted->InstallSnapshot({1, 1, {1}, "fixed image"});
    compacted->CurrentTerm = record.Term;
    compacted->Append(EncodeConfigurationEntry(record));
    const auto fields = static_cast<TStateFields>(*compacted);
    Reject([&] { TRaft invalid(compacted, 1, {}); });
    ASSERT_TRUE(static_cast<TStateFields>(*compacted) == fields);
    ASSERT_TRUE(compacted->GetSnapshot()->MaterializeData() == "fixed image");
}
#ifdef __linux__
TEST(Configuration, durable_restart_rejects_reserved_entry_without_rewriting) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string(); const auto path = name + ".durable.1";
    auto record = Joint(); record.Term = 1; record.PreviousIndex = record.PreviousTerm = 0;
    { auto state = std::make_shared<TDurableState>(name, 1);
      { TRaft bootstrap(state, 1, {}); }
      state->Append(EncodeConfigurationEntry(record)); }
    std::ifstream input(path, std::ios::binary); std::string before(std::istreambuf_iterator<char>(input), {}); input.close();
    { auto state = std::make_shared<TDurableState>(name, 1);
      const auto fields = static_cast<TStateFields>(*state);
      Reject([&] { TRaft invalid(state, 1, {}); });
      ASSERT_TRUE(static_cast<TStateFields>(*state) == fields); }
    std::ifstream after(path, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == before);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, legacy_restart_uses_safe_flag_lookup_and_preserves_files) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-legacy-config-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    auto record = Joint(); record.Term = 1; record.PreviousIndex = record.PreviousTerm = 0;
    { TDiskState state(name, 2); state.Append(EncodeConfigurationEntry(record)); }
    std::vector<std::string> before;
    for (auto suffix : {".entries.2", ".index.2", ".state.2"}) {
        std::ifstream input(name + suffix, std::ios::binary);
        before.emplace_back(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    }
    { auto state = std::make_shared<TDiskState>(name, 2);
      const auto fields = static_cast<TStateFields>(*state);
      Reject([&] { TRaft invalid(state, 2, {}); });
      ASSERT_TRUE(static_cast<TStateFields>(*state) == fields); }
    size_t i = 0;
    for (auto suffix : {".entries.2", ".index.2", ".state.2"}) {
        std::ifstream input(name + suffix, std::ios::binary);
        ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(input), {}) == before[i++]);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, offline_history_scan_after_durable_snapshot_and_restart) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string(); const auto path = name + ".durable.1";
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
    auto final = joint; final.Phase = EConfigurationPhase::Stable; final.Term = 3;
    final.PreviousIndex = 2; final.PreviousTerm = 2;
    {
        auto state = std::make_shared<TDurableState>(name, 1);
        { TRaft bootstrap(state, 1, {}); }
        state->Append(Ordinary(1)); state->InstallSnapshot({1, 1, {1}, "fixed image"});
        state->CurrentTerm = 3; state->Commit();
        state->Append(EncodeConfigurationEntry(joint)); state->Append(Ordinary(2));
        state->Append(EncodeConfigurationEntry(final));
    }
    std::ifstream input(path, std::ios::binary); std::string before(std::istreambuf_iterator<char>(input), {}); input.close();
    {
        auto state = std::make_shared<TDurableState>(name, 1);
        // This fixture explicitly knows that index 1 precedes any config entry.
        auto history = TConfigurationHistory::Stable({1}, 0, 0, state->SnapshotIndex, state->SnapshotTerm);
        const auto scan = ScanConfigurationHistory(*state, history, 2);
        ASSERT_TRUE(scan.Committed.IsJoint()); ASSERT_FALSE(scan.Latest.IsJoint());
        ASSERT_TRUE(scan.Latest.OldVoters() == final.NewVoters);
        ASSERT_TRUE(scan.HasUncommittedConfiguration());
        history = history.Advance(2, state->Get(2));
        ASSERT_TRUE(history.IsJoint());
        history = history.Observe(3, state->Get(3));
        history = history.Advance(4, state->Get(4));
        ASSERT_FALSE(history.IsJoint()); ASSERT_TRUE(history.OldVoters() == final.NewVoters);
        ASSERT_EQ(history.ConfigurationIndex(), 4);
        Reject([&] { TRaft disabled(state, 1, {}); });
        ASSERT_TRUE(state->GetSnapshot()->MaterializeData() == "fixed image");
    }
    std::ifstream after(path, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == before);
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, raft_recovers_joint_quorum_for_candidate_election) {
    auto run = [](bool disjoint) {
        auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-quorum-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
            (disjoint ? "-disjoint" : "-overlap"));
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        const auto name = (dir / "raft").string();
        auto state = std::make_shared<TDurableState>(name, 4);
        state->BindVoters({1, 2, 3});
        state->CurrentTerm = 2;
        state->Commit();
        const auto newVoters = disjoint ? std::vector<uint32_t>{4, 5, 6} : std::vector<uint32_t>{3, 4, 5};
        TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, newVoters};
        state->Append(EncodeConfigurationEntry(joint));
        state->Commit();

        TNodeDict peers;
        std::unordered_map<uint32_t, std::shared_ptr<TEndpoint>> endpoints;
        const std::vector<uint32_t> peerIds = disjoint
            ? std::vector<uint32_t>{1, 2, 3, 5, 6} : std::vector<uint32_t>{1, 2, 3, 5};
        for (uint32_t id : peerIds) {
            auto endpoint = std::make_shared<TEndpoint>();
            endpoints.emplace(id, endpoint);
            peers.emplace(id, endpoint);
        }
        auto raft = std::make_shared<TRaft>(state, 4, peers, disjoint
            ? std::vector<uint32_t>{4, 5, 6} : std::vector<uint32_t>{4, 5});
        ASSERT_TRUE(raft->IsVoter(4));
        ASSERT_TRUE(raft->IsVoter(5));
        ASSERT_EQ(raft->GetNservers(), disjoint ? 6 : 5);

        auto now = ITimeSource::Time{};
        raft->ProcessTimeout(now); // Start a joint pre-vote campaign.
        ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
        const auto prospectiveTerm = state->CurrentTerm + 1;
        auto preVote = [&](uint32_t source) {
            raft->Process(now, NewHoldedMessage(TMessageEx{.Src = source, .Dst = 4, .Term = state->CurrentTerm,
                    .Seqno = raft->GetVolatileState()->PreVoteSeqno},
                TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
        };
        if (disjoint) {
            for (uint32_t source : {1, 2, 5}) preVote(source);
        } else {
            for (uint32_t source : {1, 3}) preVote(source);
        }
        raft->ProcessTimeout(now + std::chrono::milliseconds(1)); // Pre-vote quorum starts the election term.
        ASSERT_EQ(state->CurrentTerm, 3);
        auto vote = [&](uint32_t source) {
            raft->Process(now, NewHoldedMessage(TMessageEx{.Src = source, .Dst = 4, .Term = state->CurrentTerm},
                TRequestVoteResponse{.VoteGranted = 1}));
            raft->ProcessTimeout(now + std::chrono::milliseconds(2));
        };

        vote(1); // This leaves both voter sets below their strict majority.
        ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
        if (disjoint) {
            vote(2); // The old majority alone cannot elect without the new majority.
            ASSERT_TRUE(raft->CurrentStateName() == EState::CANDIDATE);
            vote(5);
        } else {
            vote(3); // Shared voter 3 completes both majorities.
        }
        ASSERT_TRUE(raft->CurrentStateName() == EState::LEADER);

        raft->ProcessTimeout(now + std::chrono::milliseconds(2));
        auto ack = [&](uint32_t source, uint64_t expectedIndex, int responseMillis) {
            auto request = endpoints.at(source)->Messages.back().Cast<TAppendEntriesRequest>();
            const auto matchIndex = request->PrevLogIndex + request->Nentries;
            ASSERT_EQ(matchIndex, expectedIndex);
            raft->Process(now + std::chrono::milliseconds(responseMillis),
                NewHoldedMessage(TMessageEx{.Src = source, .Dst = 4, .Term = 3, .Seqno = request->Seqno},
                    TAppendEntriesResponse{.MatchIndex = matchIndex, .Success = 1,
                        .Padding = TAppendEntriesResponse::SupportsInstallSnapshot |
                            TAppendEntriesResponse::SupportsApplicationSnapshotInstall |
                            TAppendEntriesResponse::SupportsJointConsensus |
                            TAppendEntriesResponse::SupportsJointElectionFence}));
        };
        ack(3, 1, 3);
        ack(5, 1, 3);
        ack(1, 1, 3);
        ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 0);

        raft->ProcessTimeout(now + std::chrono::milliseconds(4));
        ack(3, 2, 5);
        ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 0);
        ack(5, 2, 5);
        ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 0);
        ASSERT_EQ(raft->CommitSeqno(), 0);
        ack(1, 2, 5);
        ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 2);
        ASSERT_TRUE(raft->CommitSeqno() > 0);
        raft.reset();
        state.reset();
        std::error_code ignored; std::filesystem::remove_all(dir, ignored);
    };
    run(false);
    run(true);
}
TEST(Configuration, joint_election_generated_reply_orders) {
#ifdef __linux__
    auto run = [](std::vector<uint32_t> oldVoters, std::vector<uint32_t> newVoters) {
        const auto root = std::filesystem::temp_directory_path() / ("miniraft-joint-orders-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directory(root));
        constexpr uint32_t candidateId = 4;
        std::vector<uint32_t> peerIds;
        peerIds.insert(peerIds.end(), oldVoters.begin(), oldVoters.end());
        peerIds.insert(peerIds.end(), newVoters.begin(), newVoters.end());
        std::sort(peerIds.begin(), peerIds.end());
        peerIds.erase(std::unique(peerIds.begin(), peerIds.end()), peerIds.end());
        peerIds.erase(std::remove(peerIds.begin(), peerIds.end(), candidateId), peerIds.end());

        std::vector<uint32_t> addedVoters;
        for (auto id : newVoters)
            if (!std::binary_search(oldVoters.begin(), oldVoters.end(), id)) addedVoters.push_back(id);

        auto hasJointQuorum = [&](const std::vector<uint32_t>& replies) {
            auto count = [&](const std::vector<uint32_t>& voters) {
                size_t result = std::binary_search(voters.begin(), voters.end(), candidateId) ? 1 : 0;
                for (auto id : replies)
                    if (std::binary_search(voters.begin(), voters.end(), id)) ++result;
                return result;
            };
            return count(oldVoters) > oldVoters.size() / 2 &&
                count(newVoters) > newVoters.size() / 2;
        };

        auto order = peerIds;
        uint64_t schedule = 0;
        do {
            const auto name = (root / ("raft-" + std::to_string(schedule++))).string();
            auto state = std::make_shared<TDurableState>(name, candidateId);
            state->BindVoters(oldVoters);
            state->CurrentTerm = 2;
            state->Commit();
            TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, oldVoters, newVoters};
            state->Append(EncodeConfigurationEntry(joint));
            state->CommitIndex = 1;
            state->Commit();

            TNodeDict peers;
            for (auto id : peerIds) peers.emplace(id, std::make_shared<TEndpoint>());
            TRaft raft(state, candidateId, peers, addedVoters);
            const auto start = ITimeSource::Time{};
            raft.ProcessTimeout(start);
            ASSERT_TRUE(raft.CurrentStateName() == EState::CANDIDATE);
            ASSERT_TRUE(raft.GetVolatileState()->PreVoting);
            const auto preVoteSeqno = raft.GetVolatileState()->PreVoteSeqno;
            const auto prospectiveTerm = state->CurrentTerm + 1;

            std::vector<uint32_t> preVoteReplies;
            bool startedElection = false;
            for (auto source : order) {
                preVoteReplies.push_back(source);
                raft.Process(start, NewHoldedMessage(
                    TMessageEx{.Src = source, .Dst = candidateId, .Term = state->CurrentTerm,
                        .Seqno = preVoteSeqno},
                    TPreVoteResponse{.ProspectiveTerm = prospectiveTerm, .VoteGranted = 1}));
                raft.ProcessTimeout(start + std::chrono::milliseconds(1));
                const bool expected = hasJointQuorum(preVoteReplies);
                ASSERT_EQ(state->CurrentTerm, expected ? prospectiveTerm : prospectiveTerm - 1);
                if (expected) {
                    startedElection = true;
                    ASSERT_FALSE(raft.GetVolatileState()->PreVoting);
                    break;
                }
                ASSERT_TRUE(raft.GetVolatileState()->PreVoting);
            }
            ASSERT_TRUE(startedElection);

            std::vector<uint32_t> voteReplies;
            bool elected = false;
            for (auto source : order) {
                voteReplies.push_back(source);
                raft.Process(start + std::chrono::milliseconds(2), NewHoldedMessage(
                    TMessageEx{.Src = source, .Dst = candidateId, .Term = state->CurrentTerm},
                    TRequestVoteResponse{.VoteGranted = 1}));
                raft.ProcessTimeout(start + std::chrono::milliseconds(2));
                const bool expected = hasJointQuorum(voteReplies);
                ASSERT_TRUE((raft.CurrentStateName() == EState::LEADER) == expected);
                if (expected) {
                    elected = true;
                    break;
                }
                ASSERT_TRUE(raft.CurrentStateName() == EState::CANDIDATE);
            }
            ASSERT_TRUE(elected);
        } while (std::next_permutation(order.begin(), order.end()));

        uint64_t expectedSchedules = 1;
        for (size_t i = 2; i <= peerIds.size(); ++i) expectedSchedules *= i;
        ASSERT_EQ(schedule, expectedSchedules);
        std::error_code ignored;
        std::filesystem::remove_all(root, ignored);
    };

    run({1, 2, 3}, {3, 4, 5});
    run({1, 2, 3}, {4, 5, 6});
#endif
}
TEST(Configuration, raft_uses_stable_successor_once_appended) {
    // Elections and commits use the latest configuration in the log,
    // committed or not (Raft paper, section 6; randomized simulation, seed
    // 1164).
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-joint-finalize-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    auto state = std::make_shared<TDurableState>((dir / "raft").string(), 4);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    state->Commit();
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {3, 4, 5}};
    state->Append(EncodeConfigurationEntry(joint));
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.Term = 3;
    stable.PreviousIndex = 1;
    stable.PreviousTerm = 2;
    state->Append(EncodeConfigurationEntry(stable));
    state->CommitIndex = 1;
    state->Commit();

    TNodeDict peers;
    for (uint32_t id : {1, 2, 3, 5}) peers.emplace(id, std::make_shared<TEndpoint>());
    {
        TRaft pendingStable(state, 4, peers, std::vector<uint32_t>{4, 5});
        ASSERT_FALSE(pendingStable.IsVoter(1));
        ASSERT_TRUE(pendingStable.IsVoter(5));
        ASSERT_EQ(pendingStable.GetNservers(), 3);
    }

    state->CommitIndex = 2;
    state->Commit();
    {
        TRaft afterStableCommit(state, 4, peers, std::vector<uint32_t>{4, 5});
        ASSERT_FALSE(afterStableCommit.IsVoter(1));
        ASSERT_FALSE(afterStableCommit.IsVoter(2));
        ASSERT_TRUE(afterStableCommit.IsVoter(3));
        ASSERT_TRUE(afterStableCommit.IsVoter(5));
        ASSERT_EQ(afterStableCommit.GetNservers(), 3);
    }
    state.reset();
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, raft_rejects_snapshot_when_configured_bootstrap_binding_mismatches) {
    auto state = std::make_shared<TState>();
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 5;
    TSnapshot snapshot{5, 4, {2, 3, 4}, "stable image"};
    snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 4;
    snapshot.ConfigurationTerm = 3;
    state->InstallSnapshot(snapshot);

    TNodeDict peers{
        {3, std::make_shared<TEndpoint>()},
        {4, std::make_shared<TEndpoint>()},
    };
    const auto fields = static_cast<TStateFields>(*state);
    Reject([&] { TRaft raft(state, 2, peers); });
    ASSERT_TRUE(static_cast<TStateFields>(*state) == fields);
    ASSERT_TRUE(state->GetBoundVoters() == std::vector<uint32_t>({1, 2, 3}));
}

TEST(Configuration, persisted_commit_boundary_drives_committed_configuration_scan) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-committed-history-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1}, {1, 2}};
    auto final = joint; final.Phase = EConfigurationPhase::Stable; final.Term = 3;
    final.PreviousIndex = 2; final.PreviousTerm = 2;
    {
        auto state = std::make_shared<TDurableState>(name, 1);
        { TRaft bootstrap(state, 1, {}); }
        state->CurrentTerm = 3; state->Commit();
        state->Append(Ordinary(1));
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(Ordinary(2));
        state->Append(EncodeConfigurationEntry(final));
        state->CommitIndex = 3; state->Commit();
    }
    {
        TDurableState state(name, 1);
        auto baseline = TConfigurationHistory::Stable({1}, 0, 0, 0, 0);
        const auto scan = ScanCommittedConfigurationHistory(state, baseline);
        ASSERT_EQ(state.CommitIndex, 3);
        ASSERT_TRUE(scan.Committed.IsJoint());
        ASSERT_EQ(scan.Committed.ConfigurationIndex(), 2);
        ASSERT_FALSE(scan.Latest.IsJoint());
        ASSERT_TRUE(scan.Latest.OldVoters() == final.NewVoters);
        ASSERT_TRUE(scan.HasUncommittedConfiguration());
        Reject([&] {
            auto wrong = TConfigurationHistory::Stable({2}, 0, 0, 0, 0);
            ScanCommittedConfigurationHistory(state, wrong);
        });
    }
    TState volatileState; volatileState.BindVoters({1});
    Reject([&] {
        auto baseline = TConfigurationHistory::Stable({1}, 0, 0, 0, 0);
        ScanCommittedConfigurationHistory(volatileState, baseline);
    });
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}

TEST(Configuration, configuration_snapshots_preserve_original_binding_across_transitions) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-config-snapshot-binding-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto name = (dir / "raft").string();
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> firstActive{2, 3, 4};
    const std::vector<uint32_t> secondActive{2, 4, 5};
    const std::vector<uint32_t> thirdActive{4, 5, 6};

    TSnapshot jointSnapshot{5, 4, firstActive, "joint image"};
    jointSnapshot.JointVoters = secondActive;
    jointSnapshot.ConfigurationIndex = 4; jointSnapshot.ConfigurationTerm = 3;
    TConfigurationRecord stable{EConfigurationPhase::Stable, 5, 4, 3, firstActive, secondActive};

    {
        TDurableState state(name, 2);
        state.BindVoters(original);
        state.CurrentTerm = 4; state.Commit();
        state.InstallSnapshot(jointSnapshot);
        ASSERT_TRUE(state.GetBoundVoters() == original);
        ASSERT_TRUE(*state.GetSnapshot() == jointSnapshot);
    }

    TSnapshot stableSnapshot{6, 5, secondActive, "stable image"};
    stableSnapshot.StableConfiguration = true;
    stableSnapshot.ConfigurationIndex = 6; stableSnapshot.ConfigurationTerm = 5;
    TConfigurationRecord nextJoint{EConfigurationPhase::Joint, 6, 6, 5, secondActive, thirdActive};
    {
        TDurableState state(name, 2);
        ASSERT_TRUE(state.GetBoundVoters() == original);
        ASSERT_TRUE(*state.GetSnapshot() == jointSnapshot);
        auto history = TConfigurationHistory::FromJointSnapshot(*state.GetSnapshot());
        state.CurrentTerm = 5; state.Commit();
        state.Append(EncodeConfigurationEntry(stable));
        state.CommitIndex = state.LastLogIndex; state.Commit();
        auto scan = ScanCommittedConfigurationHistory(state, history);
        ASSERT_FALSE(scan.Committed.IsJoint());
        ASSERT_TRUE(scan.Committed.OldVoters() == secondActive);

        state.InstallSnapshot(stableSnapshot);
        state.CurrentTerm = 6; state.Commit();
        state.Append(EncodeConfigurationEntry(nextJoint));
        state.CommitIndex = state.LastLogIndex; state.Commit();
    }

    {
        auto state = std::make_shared<TDurableState>(name, 2);
        ASSERT_TRUE(state->GetBoundVoters() == original);
        ASSERT_TRUE(*state->GetSnapshot() == stableSnapshot);
        auto baseline = TConfigurationHistory::FromStableSnapshot(*state->GetSnapshot());
        const auto scan = ScanCommittedConfigurationHistory(*state, baseline);
        ASSERT_TRUE(scan.Committed.IsJoint());
        ASSERT_TRUE(scan.Committed.OldVoters() == secondActive);
        ASSERT_TRUE(scan.Committed.NewVoters() == thirdActive);
        ASSERT_FALSE(scan.HasUncommittedConfiguration());

        const auto fields = static_cast<TStateFields>(*state);
        Reject([&] { TRaft disabled(state, 2, {{4, std::make_shared<TEndpoint>()},
            {5, std::make_shared<TEndpoint>()}}); });
        ASSERT_TRUE(static_cast<TStateFields>(*state) == fields);
        ASSERT_TRUE(state->GetBoundVoters() == original);
    }
    std::error_code ignored; std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, verified_multihop_disjoint_snapshot_recovers_and_readds_stale_voter) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-verified-disjoint-recovery-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto path = (dir / "raft").string();
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> intermediate{4, 5, 6};
    const std::vector<uint32_t> active{7, 8, 9};

    // Model a snapshot whose two-transition history has been verified out of
    // band. The stale store's original configuration is no longer the immediate
    // predecessor, and neither disjoint transition has a common voter.
    auto history = TConfigurationHistory::Stable(original, 0, 0, 0, 0);
    history = history.Observe(1, Ordinary(1));
    const TConfigurationRecord firstJoint{EConfigurationPhase::Joint, 2, 0, 0, original, intermediate};
    history = history.Advance(2, EncodeConfigurationEntry(firstJoint));
    auto firstStable = firstJoint;
    firstStable.Phase = EConfigurationPhase::Stable;
    firstStable.PreviousIndex = 2;
    firstStable.PreviousTerm = 2;
    history = history.Advance(3, EncodeConfigurationEntry(firstStable));
    history = history.Observe(4, Ordinary(2));
    const TConfigurationRecord secondJoint{EConfigurationPhase::Joint, 3, 3, 2, intermediate, active};
    history = history.Advance(5, EncodeConfigurationEntry(secondJoint));
    auto secondStable = secondJoint;
    secondStable.Phase = EConfigurationPhase::Stable;
    secondStable.PreviousIndex = 5;
    secondStable.PreviousTerm = 3;
    history = history.Advance(6, EncodeConfigurationEntry(secondStable));
    history = history.Observe(7, Ordinary(3));
    const auto verified = history.MakeSnapshot("7");
    ASSERT_TRUE(verified.StableConfiguration);
    ASSERT_TRUE(verified.Voters == active);
    ASSERT_TRUE(verified.PreviousVoters == intermediate);

    auto staleState = std::make_shared<TDurableState>(path, 2);
    staleState->BindVoters(original);
    staleState->CurrentTerm = 3;
    staleState->Append(Ordinary(1));
    staleState->CommitIndex = 1;
    staleState->Commit();
    {
        TNodeDict stalePeers;
        std::array<std::shared_ptr<TEndpoint>, 10> staleEndpoints{};
        for (auto peer : original) {
            if (peer == 2) continue;
            staleEndpoints[peer] = std::make_shared<TEndpoint>();
            stalePeers.emplace(peer, staleEndpoints[peer]);
        }
        for (auto peer : active) {
            staleEndpoints[peer] = std::make_shared<TEndpoint>();
            stalePeers.emplace(peer, staleEndpoints[peer]);
        }
        auto staleRaft = std::make_shared<TRaft>(staleState, 2, stalePeers, active);
        auto staleApplication = std::make_shared<TSnapshotRsm>();
        TRequestProcessor staleProcessor(staleRaft, staleApplication, stalePeers);
        const auto beforeNetworkInstall = static_cast<TStateFields>(*staleState);
        const auto beforeApplicationInstall = staleApplication->LastAppliedIndex;
        const auto encoded = EncodeSnapshot(verified);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + encoded.size());
        request->Seqno = 1;
        request->Src = 7; request->Dst = 2; request->Term = 5;
        request->SnapshotIndex = verified.Index; request->SnapshotTerm = verified.Term;
        request->Offset = 0; request->TotalBytes = encoded.size(); request->Done = 1;
        request->LeaderId = 7;
        memcpy(request->Data, encoded.data(), encoded.size());
        staleRaft->Process({}, request);
        ASSERT_TRUE(static_cast<TStateFields>(*staleState) == beforeNetworkInstall);
        ASSERT_EQ(staleApplication->LastAppliedIndex, beforeApplicationInstall);
        for (auto& message : staleEndpoints[7]->Messages) {
            const auto response = message.Cast<TInstallSnapshotResponse>();
            ASSERT_FALSE(response->Success);
            ASSERT_FALSE(response->Installed);
        }
    }
    // The live transfer above cannot authorize the new voter set. After Raft
    // stops, the caller may install a snapshot whose history it verified out
    // of band through the offline API.
    staleState->InstallSnapshot(verified);
    ASSERT_TRUE(staleState->GetBoundVoters() == original);
    ASSERT_TRUE(*staleState->GetSnapshot() == verified);
    ASSERT_EQ(staleState->CommitIndex, verified.Index);
    staleState.reset();

    std::array<std::shared_ptr<TDurableState>, 10> states{};
    std::array<std::shared_ptr<TRaft>, 10> rafts{};
    std::array<std::shared_ptr<TSnapshotRsm>, 10> applications{};
    std::array<std::shared_ptr<TRequestProcessor>, 10> processors{};
    std::array<std::array<std::shared_ptr<TEndpoint>, 10>, 10> endpoints{};
    constexpr std::array<uint32_t, 4> members{2, 7, 8, 9};
    states[2] = std::make_shared<TDurableState>(path, 2);
    for (auto id : active) {
        states[id] = std::make_shared<TDurableState>(path, id);
        states[id]->BindVoters(original);
        states[id]->CurrentTerm = 3;
        states[id]->Commit();
        states[id]->InstallSnapshot(verified);
    }
    for (auto from : members) {
        for (auto to : members)
            if (from != to) endpoints[from][to] = std::make_shared<TEndpoint>();
    }
    for (auto id : members) {
        TNodeDict peers;
        for (auto peer : members)
            if (peer != id) peers.emplace(peer, endpoints[id][peer]);
        rafts[id] = std::make_shared<TRaft>(states[id], id, peers,
            id == 2 ? std::vector<uint32_t>{} : std::vector<uint32_t>{2});
        applications[id] = std::make_shared<TSnapshotRsm>();
        processors[id] = std::make_shared<TRequestProcessor>(rafts[id], applications[id], peers);
    }
    ITimeSource::Time now{};
    for (auto from : members) {
        for (auto to : members) {
            if (from == to) continue;
            endpoints[from][to]->Route = [&, to](auto message) {
                rafts[to]->Process(now, std::move(message));
                processors[to]->ProcessCommitted();
            };
        }
    }
    ASSERT_TRUE(states[2]->GetBoundVoters() == original);
    ASSERT_TRUE(rafts[2]->GetVoterIds() == active);
    ASSERT_TRUE(rafts[2]->GetLearnerIds() == (std::vector<uint32_t>{2}));
    ASSERT_FALSE(rafts[2]->IsVoter(2));
    ASSERT_EQ(applications[2]->LastAppliedIndex, verified.Index);
    for (auto id : active) ASSERT_TRUE(rafts[id]->GetVoterIds() == active);

    // Catch up the recovered learner under the imported disjoint baseline,
    // then use the normal joint protocol to add it back as a voter.
    const_cast<TVolatileState*>(rafts[7]->GetVolatileState())->SetElectionDue(now);
    rafts[7]->ProcessTimeout(now);
    rafts[7]->ProcessTimeout(now); // Turn the synchronous pre-vote quorum into a real election.
    rafts[7]->ProcessTimeout(now); // Consume the synchronous vote responses.
    ASSERT_TRUE(rafts[7]->CurrentStateName() == EState::LEADER);
    auto tick = [&] {
        now += std::chrono::seconds(1);
        for (auto id : members) rafts[id]->ProcessTimeout(now);
        for (auto id : members) processors[id]->ProcessCommitted();
    };
    for (unsigned i = 0; i < 16 && !rafts[7]->IsLearnerCommitAcknowledged(2); ++i) tick();
    ASSERT_TRUE(rafts[7]->IsLearnerCommitAcknowledged(2));
    const auto jointIndex = rafts[7]->ProposeJointConfiguration({2, 7, 8, 9});
    for (unsigned i = 0; i < 16 && rafts[7]->GetVolatileState()->CommitIndex < jointIndex; ++i) tick();
    ASSERT_EQ(rafts[7]->GetVolatileState()->CommitIndex, jointIndex);
    ASSERT_TRUE(rafts[2]->IsVoter(2));
    const auto stableIndex = rafts[7]->FinalizeConfiguration();
    for (unsigned i = 0; i < 16; ++i) {
        bool caughtUp = true;
        for (auto id : members) caughtUp = caughtUp && states[id]->CommitIndex >= stableIndex;
        if (caughtUp) break;
        tick();
    }
    for (auto id : members) {
        ASSERT_TRUE(rafts[id]->GetVoterIds() == (std::vector<uint32_t>{2, 7, 8, 9}));
        ASSERT_TRUE(rafts[id]->IsVoter(id));
        ASSERT_TRUE(states[id]->GetBoundVoters() == original);
        ASSERT_TRUE(states[id]->CommitIndex >= stableIndex);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}
TEST(Configuration, stale_snapshot_missing_new_voter_target_is_rejected_before_install) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-snapshot-missing-voter-target-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const std::vector<uint32_t> oldVoters{1, 2, 3};
    const std::vector<uint32_t> newVoters{1, 2, 4};

    auto history = TConfigurationHistory::Stable(oldVoters, 0, 0, 0, 0)
        .Observe(1, Ordinary(1));
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, oldVoters, newVoters};
    history = history.Advance(2, EncodeConfigurationEntry(joint));
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.PreviousIndex = 2;
    stable.PreviousTerm = 2;
    history = history.Advance(3, EncodeConfigurationEntry(stable)).Observe(4, Ordinary(2));
    const auto snapshot = history.MakeSnapshot("4");

    auto state = std::make_shared<TDurableState>((dir / "stale").string(), 3);
    state->BindVoters(oldVoters);
    state->CurrentTerm = 2;
    state->Append(Ordinary(1));
    state->CommitIndex = 1;
    state->Commit();
    auto toOne = std::make_shared<TEndpoint>();
    auto toLeader = std::make_shared<TEndpoint>();
    TNodeDict peers{{1, toOne}, {2, toLeader}}; // Voter 4 is not provisioned yet.
    auto raft = std::make_shared<TRaft>(state, 3, peers);
    auto application = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, application, peers);

    const auto encoded = EncodeSnapshot(snapshot);
    auto install = [&](uint64_t term) {
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + encoded.size());
        request->Seqno = 1;
        request->Src = 2;
        request->Dst = 3;
        request->Term = term;
        request->SnapshotIndex = snapshot.Index;
        request->SnapshotTerm = snapshot.Term;
        request->Offset = 0;
        request->TotalBytes = encoded.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, encoded.data(), encoded.size());
        raft->Process({}, std::move(request));
    };

    install(3);
    ASSERT_EQ(state->CurrentTerm, 3); // Recognized leader term is recorded.
    ASSERT_EQ(state->SnapshotIndex, 0);
    ASSERT_EQ(state->LastLogIndex, 1);
    ASSERT_TRUE(!state->GetSnapshot());
    ASSERT_EQ(application->LastAppliedIndex, 0);
    ASSERT_EQ(toLeader->Messages.size(), 1);
    auto rejected = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
    ASSERT_FALSE(rejected->Success);
    ASSERT_FALSE(rejected->Installed);

    raft->RegisterPeerTarget(4, std::make_shared<TEndpoint>());
    install(3);
    ASSERT_EQ(state->SnapshotIndex, snapshot.Index);
    ASSERT_TRUE(*state->GetSnapshot() == snapshot);
    ASSERT_TRUE(raft->GetVoterIds() == newVoters);
    ASSERT_EQ(application->LastAppliedIndex, snapshot.Index);
    ASSERT_EQ(toLeader->Messages.size(), 2);
    auto installed = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
    ASSERT_TRUE(installed->Success);
    ASSERT_TRUE(installed->Installed);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}

TEST(Configuration, high_term_snapshot_metadata_spanning_chunks_progresses) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-large-snapshot-metadata-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    std::vector<uint32_t> oldVoters, newVoters;
    for (uint32_t id = 1; id <= TSnapshot::MaxVoters; ++id) oldVoters.push_back(id);
    newVoters = oldVoters;
    newVoters.back() = TSnapshot::MaxVoters + 1;

    auto history = TConfigurationHistory::Stable(oldVoters, 0, 0, 0, 0)
        .Observe(1, Ordinary(1));
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, oldVoters, newVoters};
    history = history.Advance(2, EncodeConfigurationEntry(joint));
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.PreviousIndex = 2;
    stable.PreviousTerm = 2;
    history = history.Advance(3, EncodeConfigurationEntry(stable)).Observe(4, Ordinary(2));
    const auto snapshot = history.MakeSnapshot("4");
    const auto encoded = EncodeSnapshot(snapshot);
    ASSERT_TRUE(encoded.size() > TInstallSnapshotRequest::MaxChunkBytes);

    auto state = std::make_shared<TDurableState>((dir / "stale").string(), 1);
    state->BindVoters(oldVoters);
    state->CurrentTerm = 2;
    state->Append(Ordinary(1));
    state->CommitIndex = 1;
    state->Commit();
    TNodeDict peers;
    std::shared_ptr<TEndpoint> toLeader;
    for (uint32_t id = 2; id <= TSnapshot::MaxVoters; ++id) {
        auto endpoint = std::make_shared<TEndpoint>();
        if (id == 2) toLeader = endpoint;
        peers.emplace(id, std::move(endpoint));
    }
    auto raft = std::make_shared<TRaft>(state, 1, peers);
    auto application = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(raft, application, peers);
    raft->RegisterPeerTarget(TSnapshot::MaxVoters + 1, std::make_shared<TEndpoint>());

    auto sendChunk = [&](size_t offset, size_t count) {
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + count);
        request->Seqno = offset + 1;
        request->Src = 2;
        request->Dst = 1;
        request->Term = 3;
        request->SnapshotIndex = snapshot.Index;
        request->SnapshotTerm = snapshot.Term;
        request->Offset = offset;
        request->TotalBytes = encoded.size();
        request->Done = uint32_t(offset + count == encoded.size()) |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, encoded.data() + offset, count);
        raft->Process({}, std::move(request));
    };

    const auto firstChunk = size_t(TInstallSnapshotRequest::MaxChunkBytes);
    sendChunk(0, firstChunk);
    ASSERT_EQ(state->CurrentTerm, 3);
    ASSERT_EQ(toLeader->Messages.size(), 1);
    auto partial = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
    ASSERT_TRUE(partial->Success);
    ASSERT_FALSE(partial->Installed);
    ASSERT_EQ(partial->NextOffset, firstChunk);
    ASSERT_EQ(state->SnapshotIndex, 0);
    ASSERT_EQ(application->LastAppliedIndex, 0);
    ASSERT_EQ(raft->GetLeaderId(), 0); // Incomplete lineage is not leader contact.

    sendChunk(firstChunk, encoded.size() - firstChunk);
    ASSERT_EQ(state->SnapshotIndex, snapshot.Index);
    ASSERT_TRUE(*state->GetSnapshot() == snapshot);
    ASSERT_TRUE(raft->GetVoterIds() == newVoters);
    ASSERT_EQ(raft->GetLeaderId(), 2);
    ASSERT_EQ(application->LastAppliedIndex, snapshot.Index);
    ASSERT_EQ(toLeader->Messages.size(), 2);
    auto installed = toLeader->Messages.back().Cast<TInstallSnapshotResponse>();
    ASSERT_TRUE(installed->Success);
    ASSERT_TRUE(installed->Installed);

    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}

TEST(Configuration, overlapping_multihop_snapshot_recovers_stale_store_online) {
    auto dir = std::filesystem::temp_directory_path() / ("miniraft-overlap-multihop-recovery-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    ASSERT_TRUE(std::filesystem::create_directory(dir));
    const auto path = (dir / "stale").string();
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> intermediate{2, 3, 4};
    const std::vector<uint32_t> active{1, 2, 4};

    auto history = TConfigurationHistory::Stable(original, 0, 0, 0, 0);
    history = history.Observe(1, Ordinary(1));
    const TConfigurationRecord firstJoint{EConfigurationPhase::Joint, 2, 0, 0, original, intermediate};
    history = history.Advance(2, EncodeConfigurationEntry(firstJoint));
    auto firstStable = firstJoint;
    firstStable.Phase = EConfigurationPhase::Stable;
    firstStable.PreviousIndex = 2;
    firstStable.PreviousTerm = 2;
    history = history.Advance(3, EncodeConfigurationEntry(firstStable));
    const auto intermediateImage = history.MakeSnapshot("3");
    history = history.Observe(4, Ordinary(2));
    const TConfigurationRecord secondJoint{EConfigurationPhase::Joint, 3, 3, 2, intermediate, active};
    history = history.Advance(5, EncodeConfigurationEntry(secondJoint));
    auto secondStable = secondJoint;
    secondStable.Phase = EConfigurationPhase::Stable;
    secondStable.PreviousIndex = 5;
    secondStable.PreviousTerm = 3;
    history = history.Advance(6, EncodeConfigurationEntry(secondStable));
    history = history.Observe(7, Ordinary(3));
    const auto image = history.MakeSnapshot("7");
    ASSERT_TRUE(image.ConfigurationTransitions.size() == 2);
    ASSERT_TRUE(EncodeSnapshot(image).substr(0, 8) == "MRFTS006");

    auto staleState = std::make_shared<TDurableState>(path, 3);
    staleState->BindVoters(original);
    staleState->CurrentTerm = 3;
    staleState->Append(Ordinary(1));
    staleState->CommitIndex = 1;
    staleState->Commit();
    TNodeDict peers;
    std::array<std::shared_ptr<TEndpoint>, 6> endpoints{};
    for (auto peer : {1u, 2u, 4u, 5u}) {
        endpoints[peer] = std::make_shared<TEndpoint>();
        peers.emplace(peer, endpoints[peer]);
    }
    auto stale = std::make_shared<TRaft>(staleState, 3, peers, std::vector<uint32_t>{4, 5});
    auto application = std::make_shared<TSnapshotRsm>();
    TRequestProcessor processor(stale, application, peers);
    auto sendSnapshot = [&](const TSnapshot& snapshot, uint32_t leaderId, uint64_t rpcTerm = 5) {
        const auto encoded = EncodeSnapshot(snapshot);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + encoded.size());
        request->Seqno = 1;
        request->Src = leaderId; request->Dst = 3; request->Term = rpcTerm;
        request->SnapshotIndex = snapshot.Index; request->SnapshotTerm = snapshot.Term;
        request->Offset = 0; request->TotalBytes = encoded.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = leaderId;
        memcpy(request->Data, encoded.data(), encoded.size());
        stale->Process({}, request);
    };
    auto badAnchor = image;
    badAnchor.ConfigurationTransitions.front().OldVoters = {1, 3};
    sendSnapshot(badAnchor, 2);
    ASSERT_EQ(staleState->CurrentTerm, 3);
    ASSERT_TRUE(!staleState->GetSnapshot());
    ASSERT_TRUE(endpoints[2]->Messages.empty());
    // A sender absent from an intermediate voter set is trusted only as the
    // leader of the request's term; see
    // test_gapped_history_is_trusted_only_from_the_term_leader.
    sendSnapshot(image, 2);

    ASSERT_EQ(staleState->CurrentTerm, 5);
    ASSERT_TRUE(*staleState->GetSnapshot() == image);
    ASSERT_TRUE(staleState->GetBoundVoters() == original);
    ASSERT_TRUE(application->LastAppliedIndex == image.Index);
    ASSERT_FALSE(stale->IsVoter(3));
    ASSERT_TRUE(stale->GetVoterIds() == active);
    ASSERT_EQ(endpoints[2]->Messages.size(), 1);
    ASSERT_TRUE(endpoints[2]->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);

    // A receiver anchored at an intermediate stable configuration may match
    // the corresponding suffix of a longer retained chain.
    const auto middlePath = (dir / "middle-stale").string();
    auto middleState = std::make_shared<TDurableState>(middlePath, 3);
    middleState->BindVoters(original);
    middleState->CurrentTerm = 3;
    middleState->InstallSnapshot(intermediateImage);
    TNodeDict middlePeers{{1, std::make_shared<TEndpoint>()},
        {2, std::make_shared<TEndpoint>()}, {4, std::make_shared<TEndpoint>()}};
    auto middleRaft = std::make_shared<TRaft>(middleState, 3, middlePeers, std::vector<uint32_t>{1});
    auto middleApplication = std::make_shared<TSnapshotRsm>();
    TRequestProcessor middleProcessor(middleRaft, middleApplication, middlePeers);
    const auto middleBytes = EncodeSnapshot(image);
    auto middleRequest = NewHoldedMessage<TInstallSnapshotRequest>(
        sizeof(TInstallSnapshotRequest) + middleBytes.size());
    middleRequest->Seqno = 1;
    middleRequest->Src = 2; middleRequest->Dst = 3; middleRequest->Term = 5;
    middleRequest->SnapshotIndex = image.Index; middleRequest->SnapshotTerm = image.Term;
    middleRequest->Offset = 0; middleRequest->TotalBytes = middleBytes.size();
    middleRequest->Done = TInstallSnapshotRequest::DoneFlag |
        TInstallSnapshotRequest::JointElectionFenceLeader;
    middleRequest->LeaderId = 2;
    memcpy(middleRequest->Data, middleBytes.data(), middleBytes.size());
    middleRaft->Process({}, middleRequest);
    ASSERT_EQ(middleState->CurrentTerm, 5);
    ASSERT_TRUE(*middleState->GetSnapshot() == image);
    ASSERT_TRUE(middleState->GetBoundVoters() == original);
    ASSERT_FALSE(middleRaft->IsVoter(3));
    ASSERT_TRUE(middleRaft->GetVoterIds() == active);
    ASSERT_EQ(middleApplication->LastAppliedIndex, image.Index);

    // A matching snapshot with only the final retained transition must not
    // discard the receiver's longer, already trusted history suffix.
    auto refreshedHistory = history.Observe(8, Ordinary(3));
    auto shorterHistoryImage = refreshedHistory.MakeSnapshot("8");
    shorterHistoryImage.ConfigurationTransitions.erase(
        shorterHistoryImage.ConfigurationTransitions.begin());
    const auto shorterHistoryBytes = EncodeSnapshot(shorterHistoryImage);
    auto shorterHistoryRequest = NewHoldedMessage<TInstallSnapshotRequest>(
        sizeof(TInstallSnapshotRequest) + shorterHistoryBytes.size());
    shorterHistoryRequest->Seqno = 1;
    shorterHistoryRequest->Src = 2; shorterHistoryRequest->Dst = 3; shorterHistoryRequest->Term = 5;
    shorterHistoryRequest->SnapshotIndex = shorterHistoryImage.Index;
    shorterHistoryRequest->SnapshotTerm = shorterHistoryImage.Term;
    shorterHistoryRequest->Offset = 0; shorterHistoryRequest->TotalBytes = shorterHistoryBytes.size();
    shorterHistoryRequest->Done = TInstallSnapshotRequest::DoneFlag |
        TInstallSnapshotRequest::JointElectionFenceLeader;
    shorterHistoryRequest->LeaderId = 2;
    memcpy(shorterHistoryRequest->Data, shorterHistoryBytes.data(), shorterHistoryBytes.size());
    middleRaft->Process({}, shorterHistoryRequest);
    ASSERT_TRUE(middleState->GetSnapshot()->ConfigurationTransitions == image.ConfigurationTransitions);
    ASSERT_EQ(middleApplication->LastAppliedIndex, shorterHistoryImage.Index);

    // A same-configuration refresh may not import older lineage that the
    // receiver cannot verify. Model a store that retained only the immediate
    // predecessor in MRFTS004, then send a longer chain with a forged prefix.
    auto predecessorOnlyImage = image;
    predecessorOnlyImage.ConfigurationTransitions.clear();
    ASSERT_TRUE(EncodeSnapshot(predecessorOnlyImage).substr(0, 8) == "MRFTS004");
    auto forgedHistoryImage = history.Observe(8, Ordinary(3)).MakeSnapshot("8");
    ASSERT_TRUE(forgedHistoryImage.ConfigurationTransitions.size() == 2);
    forgedHistoryImage.ConfigurationTransitions.front().OldVoters = {7, 8, 9};
    const auto forgedHistoryBytes = EncodeSnapshot(forgedHistoryImage);
    {
        auto lineageState = std::make_shared<TDurableState>((dir / "history-refresh").string(), 1);
        lineageState->BindVoters(original);
        lineageState->CurrentTerm = 3;
        lineageState->InstallSnapshot(predecessorOnlyImage);
        auto lineageEndpoint = std::make_shared<TEndpoint>();
        auto anotherEndpoint = std::make_shared<TEndpoint>();
        TNodeDict lineagePeers{{2, lineageEndpoint}, {4, anotherEndpoint}};
        auto lineageRaft = std::make_shared<TRaft>(lineageState, 1, lineagePeers);
        auto lineageApplication = std::make_shared<TSnapshotRsm>();
        TRequestProcessor lineageProcessor(lineageRaft, lineageApplication, lineagePeers);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + forgedHistoryBytes.size());
        request->Seqno = 1;
        request->Src = 2; request->Dst = 1; request->Term = 4;
        request->SnapshotIndex = forgedHistoryImage.Index; request->SnapshotTerm = forgedHistoryImage.Term;
        request->Offset = 0; request->TotalBytes = forgedHistoryBytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, forgedHistoryBytes.data(), forgedHistoryBytes.size());
        lineageRaft->Process({}, request);
        const auto installed = lineageState->GetSnapshot();
        ASSERT_TRUE(installed && installed->ConfigurationTransitions.size() == 1);
        ASSERT_TRUE(installed->ConfigurationTransitions.front() == image.ConfigurationTransitions.back());
        ASSERT_TRUE(lineageState->GetBoundVoters() == original);
        ASSERT_EQ(lineageApplication->LastAppliedIndex, forgedHistoryImage.Index);
        ASSERT_TRUE(lineageEndpoint->Messages.size() == 1);
        ASSERT_TRUE(lineageEndpoint->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);
    }

    const TConfigurationRecord nextJoint{EConfigurationPhase::Joint, 4, 6, 3,
        active, {4, 5}};
    auto jointHistory = history.Advance(8, EncodeConfigurationEntry(nextJoint))
        .Observe(9, Ordinary(4));
    const auto jointImage = jointHistory.MakeSnapshot("9");
    ASSERT_TRUE(jointImage.IsJoint());
    ASSERT_TRUE(jointImage.ConfigurationTransitions.size() == 3);
    ASSERT_TRUE(EncodeSnapshot(jointImage).substr(0, 8) == "MRFTS007");
    // The trusted baseline is the active stable configuration, so its
    // old-only leader may finish installing the joint-phase snapshot.
    sendSnapshot(jointImage, 1, 6);
    ASSERT_EQ(staleState->CurrentTerm, 6);
    ASSERT_TRUE(*staleState->GetSnapshot() == jointImage);
    ASSERT_TRUE(staleState->GetBoundVoters() == original);
    ASSERT_FALSE(stale->IsVoter(3));
    ASSERT_TRUE(stale->GetVoterIds() == (std::vector<uint32_t>{1, 2, 4, 5}));
    ASSERT_EQ(application->LastAppliedIndex, jointImage.Index);
    ASSERT_EQ(endpoints[1]->Messages.size(), 1);
    ASSERT_TRUE(endpoints[1]->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);

    // Exercise the same joint image from its older trusted baseline. The
    // sender must survive every completed transition before it can authorize
    // the active joint tail and a higher term.
    const auto jointStalePath = (dir / "joint-stale").string();
    auto jointStaleState = std::make_shared<TDurableState>(jointStalePath, 3);
    jointStaleState->BindVoters(original);
    jointStaleState->CurrentTerm = 3;
    jointStaleState->Append(Ordinary(1));
    jointStaleState->CommitIndex = 1;
    jointStaleState->Commit();
    TNodeDict jointPeers;
    std::array<std::shared_ptr<TEndpoint>, 6> jointEndpoints{};
    for (auto peer : {1u, 2u, 4u, 5u}) {
        jointEndpoints[peer] = std::make_shared<TEndpoint>();
        jointPeers.emplace(peer, jointEndpoints[peer]);
    }
    auto jointStale = std::make_shared<TRaft>(jointStaleState, 3, jointPeers,
        std::vector<uint32_t>{4, 5});
    auto jointApplication = std::make_shared<TSnapshotRsm>();
    TRequestProcessor jointProcessor(jointStale, jointApplication, jointPeers);
    auto sendJointSnapshot = [&](uint32_t leaderId) {
        const auto encoded = EncodeSnapshot(jointImage);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + encoded.size());
        request->Seqno = 1;
        request->Src = leaderId; request->Dst = 3; request->Term = 6;
        request->SnapshotIndex = jointImage.Index; request->SnapshotTerm = jointImage.Term;
        request->Offset = 0; request->TotalBytes = encoded.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = leaderId;
        memcpy(request->Data, encoded.data(), encoded.size());
        jointStale->Process({}, request);
    };
    // As above, a gapped sender is trusted only as the term's leader.
    sendJointSnapshot(2);
    ASSERT_EQ(jointStaleState->CurrentTerm, 6);
    ASSERT_TRUE(*jointStaleState->GetSnapshot() == jointImage);
    ASSERT_TRUE(jointStaleState->GetBoundVoters() == original);
    ASSERT_FALSE(jointStale->IsVoter(3));
    ASSERT_TRUE(jointStale->GetVoterIds() == (std::vector<uint32_t>{1, 2, 4, 5}));
    ASSERT_EQ(jointApplication->LastAppliedIndex, jointImage.Index);
    ASSERT_EQ(jointEndpoints[2]->Messages.size(), 1);
    ASSERT_TRUE(jointEndpoints[2]->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);

    // A stable successor may retain only the transition that completes the
    // receiver's committed joint configuration. Preserve and complete the
    // receiver's trusted earlier transition history during installation.
    auto nextStable = nextJoint;
    nextStable.Phase = EConfigurationPhase::Stable;
    nextStable.Term = 5;
    nextStable.PreviousIndex = 8;
    nextStable.PreviousTerm = 4;
    auto stableHistory = jointHistory.Advance(10, EncodeConfigurationEntry(nextStable))
        .Observe(11, Ordinary(5));
    const auto stableSuccessorImage = stableHistory.MakeSnapshot("11");
    ASSERT_TRUE(!stableSuccessorImage.IsJoint());
    auto shorterSuccessorImage = stableSuccessorImage;
    shorterSuccessorImage.ConfigurationTransitions = {stableSuccessorImage.ConfigurationTransitions.back()};
    const auto shorterSuccessorBytes = EncodeSnapshot(shorterSuccessorImage);
    auto stableSuccessorRequest = NewHoldedMessage<TInstallSnapshotRequest>(
        sizeof(TInstallSnapshotRequest) + shorterSuccessorBytes.size());
    stableSuccessorRequest->Seqno = 1;
    stableSuccessorRequest->Src = 4; stableSuccessorRequest->Dst = 3; stableSuccessorRequest->Term = 7;
    stableSuccessorRequest->SnapshotIndex = shorterSuccessorImage.Index;
    stableSuccessorRequest->SnapshotTerm = shorterSuccessorImage.Term;
    stableSuccessorRequest->Offset = 0; stableSuccessorRequest->TotalBytes = shorterSuccessorBytes.size();
    stableSuccessorRequest->Done = TInstallSnapshotRequest::DoneFlag |
        TInstallSnapshotRequest::JointElectionFenceLeader;
    stableSuccessorRequest->LeaderId = 4;
    memcpy(stableSuccessorRequest->Data, shorterSuccessorBytes.data(), shorterSuccessorBytes.size());
    jointStale->Process({}, stableSuccessorRequest);
    ASSERT_EQ(jointStaleState->CurrentTerm, 7);
    ASSERT_TRUE(*jointStaleState->GetSnapshot() == stableSuccessorImage);
    ASSERT_TRUE(jointStaleState->GetBoundVoters() == original);
    ASSERT_TRUE(jointStale->GetVoterIds() == (std::vector<uint32_t>{4, 5}));
    ASSERT_EQ(jointApplication->LastAppliedIndex, stableSuccessorImage.Index);
    ASSERT_EQ(jointEndpoints[4]->Messages.size(), 1);
    ASSERT_TRUE(jointEndpoints[4]->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);

    // Middle-anchor stale recovery must retain its trusted local tail and append
    // only transitions after that anchor, not older unverified image history.
    auto forgedStaleImage = stableSuccessorImage;
    forgedStaleImage.ConfigurationTransitions.front().OldVoters = {7, 8, 9};
    const auto forgedStaleBytes = EncodeSnapshot(forgedStaleImage);
    {
        auto staleLineageState = std::make_shared<TDurableState>((dir / "stale-lineage").string(), 3);
        staleLineageState->BindVoters(original);
        staleLineageState->CurrentTerm = 3;
        staleLineageState->InstallSnapshot(predecessorOnlyImage);
        TNodeDict staleLineagePeers;
        auto fromFour = std::make_shared<TEndpoint>();
        for (auto peer : {1u, 2u, 5u}) staleLineagePeers.emplace(peer, std::make_shared<TEndpoint>());
        staleLineagePeers.emplace(4, fromFour);
        auto staleLineageRaft = std::make_shared<TRaft>(staleLineageState, 3, staleLineagePeers,
            std::vector<uint32_t>{3});
        auto staleLineageApplication = std::make_shared<TSnapshotRsm>();
        TRequestProcessor staleLineageProcessor(staleLineageRaft, staleLineageApplication, staleLineagePeers);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + forgedStaleBytes.size());
        request->Seqno = 1;
        request->Src = 4; request->Dst = 3; request->Term = 6;
        request->SnapshotIndex = forgedStaleImage.Index; request->SnapshotTerm = forgedStaleImage.Term;
        request->Offset = 0; request->TotalBytes = forgedStaleBytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 4;
        memcpy(request->Data, forgedStaleBytes.data(), forgedStaleBytes.size());
        staleLineageRaft->Process({}, request);
        const auto installed = staleLineageState->GetSnapshot();
        ASSERT_TRUE(installed && installed->ConfigurationTransitions.size() == 2);
        ASSERT_TRUE(installed->ConfigurationTransitions[0] == image.ConfigurationTransitions.back());
        ASSERT_TRUE(installed->ConfigurationTransitions[1] == stableSuccessorImage.ConfigurationTransitions.back());
        ASSERT_TRUE(staleLineageState->GetBoundVoters() == original);
        ASSERT_EQ(staleLineageApplication->LastAppliedIndex, forgedStaleImage.Index);
        ASSERT_TRUE(fromFour->Messages.size() == 1);
        ASSERT_TRUE(fromFour->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);
    }

    auto forgedJointStaleImage = jointImage;
    forgedJointStaleImage.ConfigurationTransitions.front().OldVoters = {7, 8, 9};
    const auto forgedJointStaleBytes = EncodeSnapshot(forgedJointStaleImage);
    {
        auto staleJointLineageState = std::make_shared<TDurableState>((dir / "stale-joint-lineage").string(), 3);
        staleJointLineageState->BindVoters(original);
        staleJointLineageState->CurrentTerm = 3;
        staleJointLineageState->InstallSnapshot(predecessorOnlyImage);
        TNodeDict staleJointLineagePeers;
        auto fromTwo = std::make_shared<TEndpoint>();
        for (auto peer : {1u, 4u, 5u}) staleJointLineagePeers.emplace(peer, std::make_shared<TEndpoint>());
        staleJointLineagePeers.emplace(2, fromTwo);
        auto staleJointLineageRaft = std::make_shared<TRaft>(staleJointLineageState, 3,
            staleJointLineagePeers, std::vector<uint32_t>{3});
        auto staleJointLineageApplication = std::make_shared<TSnapshotRsm>();
        TRequestProcessor staleJointLineageProcessor(staleJointLineageRaft,
            staleJointLineageApplication, staleJointLineagePeers);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + forgedJointStaleBytes.size());
        request->Seqno = 1;
        request->Src = 2; request->Dst = 3; request->Term = 6;
        request->SnapshotIndex = forgedJointStaleImage.Index; request->SnapshotTerm = forgedJointStaleImage.Term;
        request->Offset = 0; request->TotalBytes = forgedJointStaleBytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 2;
        memcpy(request->Data, forgedJointStaleBytes.data(), forgedJointStaleBytes.size());
        staleJointLineageRaft->Process({}, request);
        const auto installed = staleJointLineageState->GetSnapshot();
        ASSERT_TRUE(installed && installed->ConfigurationTransitions.size() == 2);
        ASSERT_TRUE(installed->ConfigurationTransitions[0] == image.ConfigurationTransitions.back());
        ASSERT_TRUE(installed->ConfigurationTransitions[1] == jointImage.ConfigurationTransitions.back());
        ASSERT_TRUE(staleJointLineageState->GetBoundVoters() == original);
        ASSERT_EQ(staleJointLineageApplication->LastAppliedIndex, forgedJointStaleImage.Index);
        ASSERT_TRUE(fromTwo->Messages.size() == 1);
        ASSERT_TRUE(fromTwo->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);
    }

    // A joint receiver with only MRFTS005 lineage must not adopt unverified
    // earlier transitions from a longer stable successor chain either.
    auto sparseJointImage = jointImage;
    sparseJointImage.ConfigurationTransitions.clear();
    ASSERT_TRUE(EncodeSnapshot(sparseJointImage).substr(0, 8) == "MRFTS005");
    auto forgedSuccessorImage = stableSuccessorImage;
    forgedSuccessorImage.ConfigurationTransitions.front().OldVoters = {7, 8, 9};
    const auto forgedSuccessorBytes = EncodeSnapshot(forgedSuccessorImage);
    {
        auto sparseJointState = std::make_shared<TDurableState>((dir / "sparse-joint").string(), 3);
        sparseJointState->BindVoters(original);
        sparseJointState->CurrentTerm = 6;
        sparseJointState->InstallSnapshot(sparseJointImage);
        TNodeDict sparseJointPeers;
        std::array<std::shared_ptr<TEndpoint>, 6> sparseJointEndpoints{};
        for (auto peer : {1u, 2u, 4u, 5u}) {
            sparseJointEndpoints[peer] = std::make_shared<TEndpoint>();
            sparseJointPeers.emplace(peer, sparseJointEndpoints[peer]);
        }
        auto sparseJointRaft = std::make_shared<TRaft>(sparseJointState, 3, sparseJointPeers,
            std::vector<uint32_t>{4, 5});
        auto sparseJointApplication = std::make_shared<TSnapshotRsm>();
        TRequestProcessor sparseJointProcessor(sparseJointRaft, sparseJointApplication, sparseJointPeers);
        auto request = NewHoldedMessage<TInstallSnapshotRequest>(
            sizeof(TInstallSnapshotRequest) + forgedSuccessorBytes.size());
        request->Seqno = 1;
        request->Src = 4; request->Dst = 3; request->Term = 7;
        request->SnapshotIndex = forgedSuccessorImage.Index; request->SnapshotTerm = forgedSuccessorImage.Term;
        request->Offset = 0; request->TotalBytes = forgedSuccessorBytes.size();
        request->Done = TInstallSnapshotRequest::DoneFlag |
            TInstallSnapshotRequest::JointElectionFenceLeader;
        request->LeaderId = 4;
        memcpy(request->Data, forgedSuccessorBytes.data(), forgedSuccessorBytes.size());
        sparseJointRaft->Process({}, request);
        const auto installed = sparseJointState->GetSnapshot();
        ASSERT_TRUE(installed && installed->ConfigurationTransitions.size() == 1);
        ASSERT_TRUE(installed->ConfigurationTransitions.front() ==
            stableSuccessorImage.ConfigurationTransitions.back());
        ASSERT_TRUE(sparseJointState->GetBoundVoters() == original);
        ASSERT_EQ(sparseJointApplication->LastAppliedIndex, forgedSuccessorImage.Index);
        ASSERT_TRUE(sparseJointEndpoints[4]->Messages.size() == 1);
        ASSERT_TRUE(sparseJointEndpoints[4]->Messages.back().Cast<TInstallSnapshotResponse>()->Installed);
    }
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
}
#endif
}
