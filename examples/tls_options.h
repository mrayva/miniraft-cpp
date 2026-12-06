#pragma once

#include <miniraft/net/peer_identity.h>

#include <cstring>
#include <string>

// The --tls-* command line options shared by the example servers and clients
// (docs/peer-authentication-design.md). Mutual TLS: every connection presents a
// certificate from the cluster CA, and a server maps its peers' certificates to
// node IDs.
struct TTlsOptions {
    std::string Cert, Key, Ca, ClusterId, Identity;

    bool Enabled() const {
        return !Cert.empty() || !Key.empty() || !Ca.empty() || !ClusterId.empty() || !Identity.empty();
    }

    // If argv[i] is a --tls-* option, takes its value (advancing i) and returns
    // true. A missing or repeated value sets error.
    bool Take(int argc, char** argv, int& i, std::string& error) {
        const std::string flag = argv[i];
        std::string* target = flag == "--tls-cert" ? &Cert : flag == "--tls-key" ? &Key
            : flag == "--tls-ca" ? &Ca : flag == "--tls-cluster-id" ? &ClusterId
            : flag == "--tls-identity" ? &Identity : nullptr;
        if (!target) return false;
        if (i + 1 >= argc || !argv[i + 1][0]) error = flag + " requires a value";
        else if (!target->empty()) error = flag + " given twice";
        else *target = argv[++i];
        return true;
    }

    // Returns the problem with these options, or an empty string. For a server it
    // also fills policy, the way peers' certificates become node IDs.
    std::string Validate(bool server, NPeerIdentity::TPolicy& policy) const {
        if (!Enabled()) return {};
        if (Cert.empty() || Key.empty() || Ca.empty()) return "TLS requires --tls-cert, --tls-key and --tls-ca";
        if (!server)
            return ClusterId.empty() && Identity.empty() ? std::string()
                : "--tls-cluster-id and --tls-identity apply to --server only";
        if (!Identity.empty() && Identity != "san" && Identity != "cn") return "--tls-identity must be san or cn";
        policy.Source = Identity == "cn" ? NPeerIdentity::ESource::CommonName : NPeerIdentity::ESource::SanUri;
        policy.ClusterId = ClusterId;
        if (policy.Source == NPeerIdentity::ESource::CommonName && !ClusterId.empty())
            return "--tls-cluster-id applies to --tls-identity san only";
        try { NPeerIdentity::ValidatePolicy(policy); }
        catch (const std::invalid_argument& error) { return std::string(error.what()) + " (--tls-cluster-id)"; }
        return {};
    }
};
