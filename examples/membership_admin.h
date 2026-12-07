// The membership admin authorizer shared by the kv and sql examples.
#pragma once

#include <miniraft/net/peer_identity.h>

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

// Decides, from an accepted connection's socket, whether the client may change
// membership. Over TLS the client's certificate must carry a name in `certNames`
// (`miniraft://<cluster>/admin/<name>`). On a plain socket the client's address
// must be in `from`. A socket with neither a certificate nor an address is refused.
template<typename TSock>
std::function<bool(const TSock&)> MakeMembershipAdminAuthorizer(
        std::vector<std::string> from, std::vector<std::string> certNames, std::string cluster) {
    return [from = std::move(from), certNames = std::move(certNames),
            cluster = std::move(cluster)](const TSock& socket) {
        if constexpr (requires { socket.GetPeerCertificate(); }) {
            const auto certificate = socket.GetPeerCertificate();
            const auto name = certificate
                ? NPeerIdentity::ResolveAdminNameFromCertificate(certificate.get(), cluster)
                : std::nullopt;
            return name && std::find(certNames.begin(), certNames.end(), *name) != certNames.end();
        } else if constexpr (requires { socket.Addr().ToString(); }) {
            // ToString() is "address:port" ("[address]:port" for IPv6).
            auto address = socket.Addr().ToString();
            address = address.substr(0, address.rfind(':'));
            if (address.size() > 2 && address.front() == '[') address = address.substr(1, address.size() - 2);
            return std::find(from.begin(), from.end(), address) != from.end();
        } else {
            return false;
        }
    };
}
