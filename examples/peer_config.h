// The voter/learner catalog read by --peer-config (kv and sql).
#pragma once

#include <miniraft/net/server.h>

#include <fstream>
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
