// The voter/learner catalog read by --peer-config (kv and sql).
#pragma once

#include <miniraft/net/server.h>

#include <algorithm>
#include <fstream>
#include <map>
#include <optional>
#include <unordered_map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

inline void LoadPeerConfig(const std::string& path, std::vector<THost>& hosts,
        std::vector<uint32_t>& learners) {
    std::ifstream file(path);
    if (!file) throw std::runtime_error("Cannot open peer config: " + path);
    std::unordered_set<uint32_t> ids;
    std::set<std::pair<std::string, int>> addresses;
    std::string line;
    size_t lineNumber = 0;
    bool hasVoter = false;
    while (std::getline(file, line)) {
        ++lineNumber;
        std::istringstream fields(line);
        std::string role, endpoint, extra;
        if (!(fields >> role) || role.starts_with('#')) continue;
        try {
            if (line.find('\0') != std::string::npos || (role != "voter" && role != "learner") || !(fields >> endpoint) ||
                (fields >> extra && !extra.starts_with('#')))
                throw std::invalid_argument("Expected voter or learner followed by address:port:id");
            THost host(endpoint);
            if (!ids.insert(host.Id).second) throw std::invalid_argument("Duplicate node ID");
            if (!addresses.emplace(host.Address, host.Port).second)
                throw std::invalid_argument("Duplicate node address and port");
            if (role == "learner") learners.push_back(host.Id);
            else hasVoter = true;
            hosts.push_back(std::move(host));
        } catch (const std::invalid_argument& error) {
            throw std::invalid_argument(path + ":" + std::to_string(lineNumber) + ": " + error.what());
        }
    }
    if (!file.eof() || file.bad()) throw std::runtime_error("Cannot read peer config: " + path);
    if (!hasVoter) throw std::invalid_argument("Peer config requires at least one voter: " + path);
}

// Applies a changed catalog to a running server: new learners are registered, a changed
// address replaces the endpoint, and an endpoint gone from the file is retired unless it
// is an active voter. A catalog that is refused (a new voter, a changed role, an address
// given to another ID) throws before any route changes.
template<typename TSocket, typename TMakeEndpoint>
void ReloadPeerConfig(const std::string& path, uint32_t localId,
        std::vector<THost>& hosts, std::vector<uint32_t>& learners,
        TRaftServer<TSocket>& server, TMakeEndpoint makeEndpoint) {
    std::vector<THost> requested;
    std::vector<uint32_t> requestedLearners;
    LoadPeerConfig(path, requested, requestedLearners);
    const std::unordered_set<uint32_t> learnerIds(learners.begin(), learners.end());
    const std::unordered_set<uint32_t> newLearnerIds(requestedLearners.begin(), requestedLearners.end());
    std::unordered_set<uint32_t> requestedIds;
    std::unordered_map<uint32_t, size_t> currentById;
    std::map<std::pair<std::string, int>, uint32_t> currentByAddress;
    for (size_t i = 0; i < hosts.size(); ++i) {
        currentById.emplace(hosts[i].Id, i);
        currentByAddress.emplace(std::pair{hosts[i].Address, hosts[i].Port}, hosts[i].Id);
    }

    struct TChange {
        size_t Requested;
        std::optional<size_t> Current;
        std::shared_ptr<TNode<TSocket>> Endpoint;
    };
    std::vector<TChange> changes;
    requestedIds.reserve(requested.size());
    for (size_t i = 0; i < requested.size(); ++i) {
        const auto& host = requested[i];
        requestedIds.insert(host.Id);
        std::optional<size_t> current;
        if (const auto it = currentById.find(host.Id); it != currentById.end()) {
            current = it->second;
            const auto& previous = hosts[*current];
            if (learnerIds.contains(host.Id) != newLearnerIds.contains(host.Id))
                throw std::invalid_argument("Peer config reload cannot change bootstrap roles");
            if (previous.Address == host.Address && previous.Port == host.Port) continue;
            if (host.Id == localId)
                throw std::invalid_argument("Peer config reload cannot change the local listener");
        } else if (!newLearnerIds.contains(host.Id)) {
            throw std::invalid_argument("Peer config reload can only add learners");
        }
        const auto owner = currentByAddress.find({host.Address, host.Port});
        if (owner != currentByAddress.end() && owner->second != host.Id)
            throw std::invalid_argument("Peer config reload cannot reassign an existing address to another node ID");
        changes.push_back({i, current, {}});
    }
    if (!requestedIds.contains(localId))
        throw std::invalid_argument("Peer config reload cannot remove the local listener");

    std::vector<uint32_t> removals;
    for (const auto& host : hosts)
        if (!requestedIds.contains(host.Id) && host.Id != localId)
            removals.push_back(host.Id);
    // GetVoterIds includes both sides of an active joint configuration, so
    // endpoint retirement stays blocked until the stable successor is active.
    const auto activeVoters = server.WithSerializedRaft(
        [](TRaft& raft) { return raft.GetVoterIds(); });
    for (auto removed : removals)
        if (std::binary_search(activeVoters.begin(), activeVoters.end(), removed))
            throw std::invalid_argument("Peer config reload cannot remove active voter " +
                std::to_string(removed));

    // Resolve and allocate every new endpoint before changing any live routes.
    for (auto& change : changes) change.Endpoint = makeEndpoint(requested[change.Requested]);
    hosts.reserve(requested.size());
    learners.reserve(requestedLearners.size());
    for (auto& change : changes) {
        auto& host = requested[change.Requested];
        if (change.Current) {
            server.ReplacePeerTarget(host.Id, std::move(change.Endpoint));
            hosts[*change.Current] = std::move(host);
        } else {
            server.RegisterPeerTarget(host.Id, std::move(change.Endpoint));
            learners.push_back(host.Id);
            hosts.push_back(std::move(host));
        }
    }
    for (auto removed : removals) {
        server.UnregisterPeerTarget(removed);
        const auto host = std::find_if(hosts.begin(), hosts.end(),
            [removed](const THost& candidate) { return candidate.Id == removed; });
        if (host == hosts.end()) throw std::logic_error("Removed peer is absent from local configuration");
        hosts.erase(host);
        learners.erase(std::remove(learners.begin(), learners.end(), removed), learners.end());
    }
    std::cerr << "Reloaded peer config (" << changes.size() + removals.size()
              << " endpoint changes)\n";
}
