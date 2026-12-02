#pragma once

// One step of the leader's reconciliation towards a target voter set: wait
// for an uncommitted configuration entry, finalize or transfer leadership in
// a committed joint configuration, or propose the joint configuration once
// the readiness report allows it. Quorum changes go only through
// ProposeJointConfiguration, TransferLeadership and FinalizeConfiguration.
// Returns a status line; calls on a non-leader do nothing.

#include "raft.h"

#include <string>
#include <vector>

std::string ReconcileMembershipStep(TRaft& raft, const std::vector<uint32_t>& target, ITimeSource::Time now);
