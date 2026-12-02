#include "membership_reconciler.h"

#include <algorithm>

namespace {

std::string VoterList(const std::vector<uint32_t>& voters) {
    std::string out;
    for (const auto id : voters) out += (out.empty() ? "" : ",") + std::to_string(id);
    return out;
}

} // namespace

std::string ReconcileMembershipStep(TRaft& raft, const std::vector<uint32_t>& target, ITimeSource::Time now) {
    if (raft.CurrentStateName() != EState::LEADER) return "waiting: not the leader";
    const auto configuration = raft.GetConfigurationState();
    if (configuration.HasUncommittedConfiguration())
        return "waiting: configuration entry " + std::to_string(configuration.Latest.ConfigurationIndex()) +
            " is not committed";
    const auto& committed = configuration.Committed;
    if (committed.IsJoint()) {
        const auto& next = committed.NewVoters();
        if (std::binary_search(next.begin(), next.end(), raft.GetId())) {
            raft.FinalizeConfiguration();
            return "finalizing " + VoterList(committed.OldVoters()) + " -> " + VoterList(next);
        }
        if (raft.GetVolatileState()->LeadershipTransfer)
            return "waiting: leadership transfer in progress";
        if (raft.IsDrainingForTransfer())
            return "waiting: writes paused until the transfer target catches up";
        // The most caught-up voter of the new set.
        const auto& match = raft.GetVolatileState()->MatchIndex;
        uint32_t best = 0;
        uint64_t bestMatch = 0;
        for (const auto id : next) {
            const auto found = match.find(id);
            const auto index = found == match.end() ? 0 : found->second;
            if (!best || index > bestMatch) { best = id; bestMatch = index; }
        }
        raft.TransferLeadership(best, now);
        return "transferring leadership to " + std::to_string(best) + " to finalize " + VoterList(next);
    }
    if (committed.OldVoters() == target) return "voters " + VoterList(target) + " active";
    const auto readiness = raft.CheckJointConfigurationReadiness(target);
    if (!readiness.Ready()) {
        std::string missing;
        const auto note = [&](bool ok, const char* what) {
            if (!ok) missing += std::string(missing.empty() ? "" : ", ") + what;
        };
        note(readiness.HasCommittedCurrentTermEntry, "no committed entry in this term");
        note(readiness.HasLogCapacity, "no log capacity");
        note(readiness.MissingPeerTargets.empty(), "missing peer endpoints");
        note(readiness.AddedVotersWithoutCommitAck.empty(), "added voters not caught up");
        note(readiness.AddedVotersWithoutSnapshotInstallSupport.empty(), "added voters cannot install snapshots");
        note(readiness.VotersWithoutJointConsensusSupport.empty(), "voters without joint consensus");
        note(readiness.HasOldSideJointElectionFenceQuorum, "no joint election fence quorum");
        note(readiness.MembersWithoutIdempotentLogSupport.empty(), "members without idempotent log support");
        return "not ready for " + VoterList(target) + ": " + (missing.empty() ? "see readiness report" : missing);
    }
    raft.ProposeJointConfiguration(target);
    return "proposed " + VoterList(committed.OldVoters()) + " -> " + VoterList(target);
}
