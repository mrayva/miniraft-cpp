#pragma once

#include <openssl/asn1.h>
#include <openssl/bio.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <cstdint>
#include <ctime>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

// Maps a verified TLS peer certificate to a Raft node ID, for
// TRaftServer's TPeerIdentityResolver. The certificate must already have been
// verified against the trusted CA by the TLS layer; these functions only read
// the identity out of it.
//
// SanUri (the default) reads `miniraft://<cluster>/node/<id>` from the
// certificate's URI subject alternative names. The cluster id keeps a
// certificate issued for one cluster from being accepted by another that trusts
// the same CA. CommonName reads a decimal node ID from the subject's Common
// Name, for deployments that already use that form; it has no cluster scope.
//
// Anything ambiguous or malformed resolves to nullopt: no candidate name, more
// than one, a different cluster, or an ID that is zero, signed, padded with a
// leading zero, not purely decimal, or too large for uint32_t.
namespace NPeerIdentity {

enum class ESource { SanUri, CommonName };

struct TPolicy {
    ESource Source = ESource::SanUri;
    // Required for SanUri: the cluster this server belongs to.
    std::string ClusterId;
};

inline constexpr std::string_view UriScheme = "miniraft://";

inline std::optional<uint32_t> ParseNodeId(std::string_view text) {
    if (text.empty() || text.size() > 10 || text.front() == '0') return std::nullopt;
    uint64_t value = 0;
    for (const char c : text) {
        if (c < '0' || c > '9') return std::nullopt;
        value = value * 10 + uint64_t(c - '0');
    }
    if (!value || value > UINT32_MAX) return std::nullopt;
    return uint32_t(value);
}

// A cluster id is a non-empty run of letters, digits, '.', '_' and '-', so that
// it cannot contain the '/' separators of the URI.
inline bool IsValidClusterId(std::string_view id) {
    if (id.empty() || id.size() > 128) return false;
    for (const char c : id) {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
        if (!ok) return false;
    }
    return true;
}

inline std::string_view Text(const ASN1_STRING* value) {
    if (!value) return {};
    const auto* data = reinterpret_cast<const char*>(ASN1_STRING_get0_data(value));
    const int length = ASN1_STRING_length(value);
    return data && length > 0 ? std::string_view(data, size_t(length)) : std::string_view();
}

inline std::optional<uint32_t> FromCommonName(const X509* certificate) {
    X509_NAME* subject = X509_get_subject_name(certificate);
    if (!subject) return std::nullopt;
    const int index = X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
    if (index < 0 || X509_NAME_get_index_by_NID(subject, NID_commonName, index) >= 0)
        return std::nullopt;
    return ParseNodeId(Text(X509_NAME_ENTRY_get_data(X509_NAME_get_entry(subject, index))));
}

// The part of the certificate's single miniraft:// URI name after
// `<cluster>/`, for example `node/2` or `admin/ops`. Two names in our scheme are
// ambiguous whatever they say, and a name for another cluster is not ours.
inline std::optional<std::string_view> SanUriPath(const X509* certificate, std::string_view clusterId,
        std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)>& names) {
    names.reset(static_cast<GENERAL_NAMES*>(X509_get_ext_d2i(certificate, NID_subject_alt_name, nullptr, nullptr)));
    if (!names) return std::nullopt;
    std::optional<std::string_view> candidate;
    for (int i = 0; i < sk_GENERAL_NAME_num(names.get()); ++i) {
        const GENERAL_NAME* name = sk_GENERAL_NAME_value(names.get(), i);
        if (name->type != GEN_URI) continue;
        const auto uri = Text(name->d.uniformResourceIdentifier);
        if (uri.substr(0, UriScheme.size()) != UriScheme) continue;
        if (candidate) return std::nullopt;
        candidate = uri;
    }
    if (!candidate) return std::nullopt;
    auto rest = candidate->substr(UriScheme.size());
    const auto slash = rest.find('/');
    if (slash == std::string_view::npos || rest.substr(0, slash) != clusterId) return std::nullopt;
    rest.remove_prefix(slash + 1);
    return rest;
}

inline std::optional<uint32_t> FromSanUri(const X509* certificate, std::string_view clusterId) {
    std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(nullptr, &GENERAL_NAMES_free);
    const auto path = SanUriPath(certificate, clusterId, names);
    constexpr std::string_view nodePrefix = "node/";
    if (!path || path->substr(0, nodePrefix.size()) != nodePrefix) return std::nullopt;
    return ParseNodeId(path->substr(nodePrefix.size()));
}

// Throws std::invalid_argument for a policy that can never match, so a
// misconfigured server fails at startup instead of rejecting every peer.
inline void ValidatePolicy(const TPolicy& policy) {
    if (policy.Source == ESource::SanUri && !IsValidClusterId(policy.ClusterId))
        throw std::invalid_argument("Peer identity policy needs a valid cluster id for SAN URIs");
}

inline std::optional<uint32_t> ResolveNodeIdFromCertificate(const X509* certificate, const TPolicy& policy) {
    if (!certificate) return std::nullopt;
    switch (policy.Source) {
    case ESource::CommonName: return FromCommonName(certificate);
    case ESource::SanUri:
        return IsValidClusterId(policy.ClusterId) ? FromSanUri(certificate, policy.ClusterId) : std::nullopt;
    }
    return std::nullopt;
}

// The administrator name in `miniraft://<cluster>/admin/<name>`, for deciding who
// may change membership. A node certificate has no admin name, and an admin
// certificate does not resolve to a node ID. The name uses the cluster id's
// character set.
inline std::optional<std::string> ResolveAdminNameFromCertificate(const X509* certificate,
        std::string_view clusterId) {
    if (!certificate || !IsValidClusterId(clusterId)) return std::nullopt;
    std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(nullptr, &GENERAL_NAMES_free);
    const auto path = SanUriPath(certificate, clusterId, names);
    constexpr std::string_view adminPrefix = "admin/";
    if (!path || path->substr(0, adminPrefix.size()) != adminPrefix) return std::nullopt;
    const auto name = path->substr(adminPrefix.size());
    if (!IsValidClusterId(name)) return std::nullopt;
    return std::string(name);
}

// Seconds from now until the first certificate in a PEM file (the leaf of a chain
// file) expires, negative once it has. nullopt if the file cannot be read.
inline std::optional<int64_t> SecondsUntilCertificateExpiry(const std::string& pemFile) {
    std::unique_ptr<BIO, decltype(&BIO_free)> file(BIO_new_file(pemFile.c_str(), "r"), &BIO_free);
    if (!file) return std::nullopt;
    std::unique_ptr<X509, decltype(&X509_free)> certificate(
        PEM_read_bio_X509(file.get(), nullptr, nullptr, nullptr), &X509_free);
    if (!certificate) return std::nullopt;
    std::unique_ptr<ASN1_TIME, decltype(&ASN1_STRING_free)> now(ASN1_TIME_set(nullptr, std::time(nullptr)),
        &ASN1_STRING_free);
    int days = 0, seconds = 0;
    if (!now || !ASN1_TIME_diff(&days, &seconds, now.get(), X509_get0_notAfter(certificate.get())))
        return std::nullopt;
    return int64_t(days) * 86400 + seconds;
}

// A line to log about the certificate's expiry, or an empty string when it is
// valid for longer than warnDays (0 turns the early warning off; an expired or
// unreadable certificate is always reported).
inline std::string CertificateExpiryNotice(const std::string& pemFile, int warnDays) {
    const auto remaining = SecondsUntilCertificateExpiry(pemFile);
    if (!remaining) return "Cannot read the expiry of TLS certificate " + pemFile;
    const auto days = [](int64_t seconds) { return std::to_string(seconds / 86400); };
    if (*remaining < 0)
        return "TLS certificate " + pemFile + " has expired (" + days(-*remaining) + " days ago); new connections fail";
    if (warnDays > 0 && *remaining <= int64_t(warnDays) * 86400)
        return "TLS certificate " + pemFile + " expires soon (in " + days(*remaining) + " days)";
    return {};
}

// A TPeerIdentityResolver for any socket with GetPeerCertificate()
// (NNet::TSslSocket and TRetirableSslSocket).
template<typename TSocket>
auto MakeResolver(TPolicy policy) {
    ValidatePolicy(policy);
    return [policy = std::move(policy)](const TSocket& socket) -> std::optional<uint32_t> {
        const auto certificate = socket.GetPeerCertificate();
        return certificate ? ResolveNodeIdFromCertificate(certificate.get(), policy) : std::nullopt;
    };
}

} // namespace NPeerIdentity
