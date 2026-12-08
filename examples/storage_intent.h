#pragma once

#include <miniraft/durable.h>

#include <cstdint>
#include <iostream>
#include <string>

// A server creates its Raft storage only when started with --initialize, and
// refuses --initialize when storage exists. A voter that comes back under its
// old ID with empty storage has forgotten its votes and acknowledged entries,
// and can help elect a leader without committed entries; such a node must
// rejoin under a new ID (docs/durable-state.md, "Lost storage"). Returns false
// after explaining the mismatch. Covers durable and legacy stores alike.
inline bool CheckStorageIntent(const std::string& base, uint32_t id, bool initialize) {
    const bool exists = TDurableState::StoreExists(base, id);
    if (initialize && exists) {
        std::cerr << "--initialize: Raft storage for node " << id << " already exists (" << base
                  << "); start the node without --initialize\n";
        return false;
    }
    if (!initialize && !exists) {
        std::cerr << "No Raft storage for node " << id << " (" << base << "). Pass --initialize the "
                     "first time a node runs. If this node ran before, its storage is lost and it must "
                     "not rejoin as node " << id << ": remove that ID from the cluster and add the node "
                     "under a new ID (docs/durable-state.md, \"Lost storage\").\n";
        return false;
    }
    return true;
}
