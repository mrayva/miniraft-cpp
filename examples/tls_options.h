#pragma once

#include <miniraft/net/peer_identity.h>

#include <charconv>
#include <cstring>
#include <iostream>
#include <string>
#include <string_view>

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

    bool Enabled() const {
        return !Cert.empty() || !Key.empty() || !Ca.empty() || !ClusterId.empty() || !Identity.empty() ||
            !Crl.empty() || ExpiryWarnDaysGiven;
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

    // Makes the context check the certificates it verifies against --tls-crl, if
    // given. Throws if the list cannot be loaded.
    void ApplyCrl(SSL_CTX* context) const {
        if (!Crl.empty()) NPeerIdentity::LoadCrl(context, Crl);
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
