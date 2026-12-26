#pragma once

#include <miniraft/net/peer_identity.h>

#include <arpa/inet.h>

#include <chrono>

#include <charconv>
#include <cstring>
#include <iostream>
#include <string>
#include <string_view>

// Whether a listen address only accepts connections from this machine: an
// IPv4 address in 127.0.0.0/8, ::1 (also in brackets), or "localhost".
// Anything else, including 0.0.0.0, ::, other addresses and unresolved names, may
// accept connections from the network.
inline bool IsLoopbackAddress(std::string address) {
    if (address.size() >= 2 && address.front() == '[' && address.back() == ']')
        address = address.substr(1, address.size() - 2);
    if (address == "localhost") return true;
    in_addr v4{};
    if (inet_pton(AF_INET, address.c_str(), &v4) == 1)
        return (ntohl(v4.s_addr) >> 24) == 127;
    in6_addr v6{};
    if (inet_pton(AF_INET6, address.c_str(), &v6) == 1)
        return memcmp(&v6, &in6addr_loopback, sizeof(v6)) == 0;
    return false;
}

// The --tls-* command line options shared by the example servers and clients
// (docs/peer-authentication-design.md). Mutual TLS: every connection presents a
// certificate from the cluster CA, and a server maps its peers' certificates to
// node IDs.
struct TTlsOptions {
    std::string Cert, Key, Ca, ClusterId, Identity;
    // PEM certificate revocation lists to check peers' certificates against.
    std::string Crl;
    // Log a warning when the certificate expires within this many days (0: never
    // warn early; an expired certificate is always reported).
    int ExpiryWarnDays = 7;
    bool ExpiryWarnDaysGiven = false;
    // For a client: the node it dials. The server's certificate must name that
    // node (with --tls-cluster-id, or --tls-identity cn), so a certificate the
    // CA issued to another node is not accepted as this server.
    uint32_t ExpectNode = 0;
    // A running server repeats the expiry report this often, so an expired
    // certificate or revocation list is logged without waiting for a SIGHUP.
    int ExpiryReportSeconds = 86400;
    bool ExpiryReportSecondsGiven = false;

    // Only the expiry report options: they also apply to the kv gateway's own
    // certificate, without TLS between the peers.
    bool OnlyExpiryOptions() const {
        return Cert.empty() && Key.empty() && Ca.empty() && ClusterId.empty() && Identity.empty() && Crl.empty() &&
            !ExpectNode && (ExpiryWarnDaysGiven || ExpiryReportSecondsGiven);
    }

    bool Enabled() const {
        return !Cert.empty() || !Key.empty() || !Ca.empty() || !ClusterId.empty() || !Identity.empty() ||
            !Crl.empty() || ExpiryWarnDaysGiven || ExpiryReportSecondsGiven || ExpectNode;
    }

    // If argv[i] is a --tls-* option, takes its value (advancing i) and returns
    // true. A missing or repeated value sets error.
    bool Take(int argc, char** argv, int& i, std::string& error) {
        const std::string flag = argv[i];
        if (flag == "--tls-expiry-warn-days") {
            if (i + 1 >= argc || !argv[i + 1][0]) { error = flag + " requires a value"; return true; }
            if (ExpiryWarnDaysGiven) { error = flag + " given twice"; return true; }
            const std::string_view value(argv[++i]);
            const auto [end, code] = std::from_chars(value.data(), value.data() + value.size(), ExpiryWarnDays);
            if (code != std::errc{} || end != value.data() + value.size() || ExpiryWarnDays < 0)
                error = flag + " requires a number of days (0 turns the early warning off)";
            ExpiryWarnDaysGiven = true;
            return true;
        }
        if (flag == "--tls-expiry-report-seconds") {
            if (i + 1 >= argc || !argv[i + 1][0]) { error = flag + " requires a value"; return true; }
            if (ExpiryReportSecondsGiven) { error = flag + " given twice"; return true; }
            const std::string_view value(argv[++i]);
            const auto [end, code] = std::from_chars(value.data(), value.data() + value.size(), ExpiryReportSeconds);
            if (code != std::errc{} || end != value.data() + value.size() || ExpiryReportSeconds < 1)
                error = flag + " requires a positive number of seconds";
            ExpiryReportSecondsGiven = true;
            return true;
        }
        if (flag == "--tls-expect-node") {
            if (i + 1 >= argc || !argv[i + 1][0]) { error = flag + " requires a node ID"; return true; }
            if (ExpectNode) { error = flag + " given twice"; return true; }
            const auto id = NPeerIdentity::ParseNodeId(argv[++i]);
            if (!id) error = flag + " requires a positive node ID";
            else ExpectNode = *id;
            return true;
        }
        std::string* target = flag == "--tls-cert" ? &Cert : flag == "--tls-key" ? &Key
            : flag == "--tls-ca" ? &Ca : flag == "--tls-cluster-id" ? &ClusterId
            : flag == "--tls-identity" ? &Identity : flag == "--tls-crl" ? &Crl : nullptr;
        if (!target) return false;
        if (i + 1 >= argc || !argv[i + 1][0]) error = flag + " requires a value";
        else if (!target->empty()) error = flag + " given twice";
        else *target = argv[++i];
        return true;
    }

    // Logs when the certificate has expired or expires soon. Call at startup and
    // after a reload.
    void ReportCertificateExpiry() const {
        if (const auto notice = NPeerIdentity::CertificateExpiryNotice(Cert, ExpiryWarnDays); !notice.empty())
            std::cerr << notice << "\n";
        if (!Crl.empty())
            if (const auto notice = NPeerIdentity::CrlNotice(Crl, ExpiryWarnDays); !notice.empty())
                std::cerr << notice << "\n";
    }

    // For the server's main loop: reports the expiry again once `next` has
    // passed, and moves `next` on by the report interval.
    void ReportExpiryIfDue(std::chrono::steady_clock::time_point& next) const {
        const auto now = std::chrono::steady_clock::now();
        if (now < next) return;
        next = now + std::chrono::seconds(ExpiryReportSeconds);
        ReportCertificateExpiry();
    }

    // Makes the context check the certificates it verifies against --tls-crl, if
    // given. Throws if the list cannot be loaded.
    void ApplyCrl(SSL_CTX* context) const {
        if (!Crl.empty()) NPeerIdentity::LoadCrl(context, Crl);
    }

    // A server that listens beyond this machine without TLS trusts every
    // connection by the IDs it claims and sends everything in the clear. Say so
    // once at startup.
    void WarnIfUnauthenticated(const std::string& listenAddress) const {
        WarnIfUnauthenticated(listenAddress, Enabled());
    }

    // The same, for a server that decides itself whether its peers use TLS.
    static void WarnIfUnauthenticated(const std::string& listenAddress, bool peerTls) {
        if (peerTls || IsLoopbackAddress(listenAddress)) return;
        std::cerr << "WARNING: listening on " << listenAddress << " without TLS: peers and clients are not "
            "authenticated and traffic is not encrypted. Use --tls-cert, --tls-key and --tls-ca "
            "(docs/peer-authentication-design.md).\n";
    }

    // Throws unless the server's certificate names the node this client expects.
    // Does nothing without --tls-expect-node. `policy` is the one Validate filled.
    void VerifyServerNode(const X509* certificate, const NPeerIdentity::TPolicy& policy) const {
        if (!ExpectNode) return;
        const auto id = certificate ? NPeerIdentity::ResolveNodeIdFromCertificate(certificate, policy)
                                    : std::nullopt;
        if (!id) throw std::runtime_error("The server's certificate does not name a node of this cluster");
        if (*id != ExpectNode)
            throw std::runtime_error("The server's certificate names node " + std::to_string(*id) +
                ", not node " + std::to_string(ExpectNode));
    }

    // Returns the problem with these options, or an empty string. For a server, or a client
    // with --tls-expect-node, it also fills policy, the way certificates become node IDs.
    std::string Validate(bool server, NPeerIdentity::TPolicy& policy) const {
        if (!Enabled()) return {};
        if (Cert.empty() || Key.empty() || Ca.empty()) return "TLS requires --tls-cert, --tls-key and --tls-ca";
        if (server && ExpectNode) return "--tls-expect-node applies to clients only";
        if (!server && !ExpectNode)
            return ClusterId.empty() && Identity.empty() ? std::string()
                : "--tls-cluster-id and --tls-identity on a client need --tls-expect-node";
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
