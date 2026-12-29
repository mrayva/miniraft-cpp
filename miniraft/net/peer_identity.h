#pragma once

#include <openssl/asn1.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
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
    // const: OpenSSL 4.0 returns a const name, and 3.x reads one.
    const X509_NAME* subject = X509_get_subject_name(certificate);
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

// Adds the certificate revocation lists in a PEM file to the context's verify
// store and turns on checking of the peer certificate against them. With checking
// on, a certificate whose issuer has no list in the store fails verification, and
// so does every certificate once a list is past its next update, so the lists
// must be kept current (see CrlNotice). Throws if the file has no usable list.
inline void LoadCrl(SSL_CTX* context, const std::string& crlFile) {
    std::unique_ptr<BIO, decltype(&BIO_free)> file(BIO_new_file(crlFile.c_str(), "r"), &BIO_free);
    if (!file) throw std::runtime_error("Cannot open the TLS revocation list " + crlFile);
    X509_STORE* store = SSL_CTX_get_cert_store(context);
    if (!store) throw std::runtime_error("The TLS context has no certificate store");
    size_t loaded = 0;
    while (std::unique_ptr<X509_CRL, decltype(&X509_CRL_free)> crl{
            PEM_read_bio_X509_CRL(file.get(), nullptr, nullptr, nullptr), &X509_CRL_free}) {
        if (X509_STORE_add_crl(store, crl.get()) != 1)
            throw std::runtime_error("Cannot add a revocation list from " + crlFile);
        ++loaded;
    }
    ERR_clear_error();  // The failed read that ended the loop.
    if (!loaded) throw std::runtime_error("No PEM revocation list in " + crlFile);
    // With checking on, a CA that has no list in the store makes every certificate
    // it issued fail verification, so say so now and not at the first handshake.
#if OPENSSL_VERSION_NUMBER >= 0x30300000L
    // A copy, which X509_STORE_get0_objects (deprecated in OpenSSL 4.0) is not.
    std::unique_ptr<STACK_OF(X509_OBJECT), void (*)(STACK_OF(X509_OBJECT)*)> copy(
        X509_STORE_get1_objects(store),
        [](STACK_OF(X509_OBJECT)* stack) { sk_X509_OBJECT_pop_free(stack, X509_OBJECT_free); });
    if (!copy) throw std::runtime_error("Cannot list the TLS certificate store");
    STACK_OF(X509_OBJECT)* objects = copy.get();
#else
    STACK_OF(X509_OBJECT)* objects = X509_STORE_get0_objects(store);
#endif
    for (int i = 0; i < sk_X509_OBJECT_num(objects); ++i) {
        X509* trusted = X509_OBJECT_get0_X509(sk_X509_OBJECT_value(objects, i));
        if (!trusted) continue;
        bool covered = false;
        for (int j = 0; j < sk_X509_OBJECT_num(objects) && !covered; ++j)
            if (X509_CRL* list = X509_OBJECT_get0_X509_CRL(sk_X509_OBJECT_value(objects, j)))
                covered = X509_NAME_cmp(X509_CRL_get_issuer(list), X509_get_subject_name(trusted)) == 0;
        if (!covered) {
            char* name = X509_NAME_oneline(X509_get_subject_name(trusted), nullptr, 0);
            const std::string subject = name ? name : "?";
            OPENSSL_free(name);
            throw std::runtime_error("No revocation list in " + crlFile + " for trusted CA " + subject);
        }
    }
    X509_STORE_set_flags(store, X509_V_FLAG_CRL_CHECK);
}

// Seconds until the revocation list in a PEM file passes its next update (negative
// once it has), or nullopt if it cannot be read or has no next update.
inline std::optional<int64_t> SecondsUntilCrlNextUpdate(const std::string& crlFile) {
    std::unique_ptr<BIO, decltype(&BIO_free)> file(BIO_new_file(crlFile.c_str(), "r"), &BIO_free);
    if (!file) return std::nullopt;
    std::optional<int64_t> soonest;
    std::unique_ptr<ASN1_TIME, decltype(&ASN1_STRING_free)> now(ASN1_TIME_set(nullptr, std::time(nullptr)),
        &ASN1_STRING_free);
    while (std::unique_ptr<X509_CRL, decltype(&X509_CRL_free)> crl{
            PEM_read_bio_X509_CRL(file.get(), nullptr, nullptr, nullptr), &X509_CRL_free}) {
        const ASN1_TIME* next = X509_CRL_get0_nextUpdate(crl.get());
        int days = 0, seconds = 0;
        if (!next || !now || !ASN1_TIME_diff(&days, &seconds, now.get(), next)) continue;
        const int64_t remaining = int64_t(days) * 86400 + seconds;
        if (!soonest || remaining < *soonest) soonest = remaining;
    }
    ERR_clear_error();
    return soonest;
}

// A line to log about the revocation list, or an empty string while it stays
// current for longer than warnDays.
inline std::string CrlNotice(const std::string& crlFile, int warnDays) {
    const auto remaining = SecondsUntilCrlNextUpdate(crlFile);
    if (!remaining) return "Cannot read the next update of TLS revocation list " + crlFile;
    const auto days = [](int64_t seconds) { return std::to_string(seconds / 86400); };
    if (*remaining < 0)
        return "TLS revocation list " + crlFile + " is out of date (next update was " + days(-*remaining) +
            " days ago); every new connection fails until it is replaced";
    if (warnDays > 0 && *remaining <= int64_t(warnDays) * 86400)
        return "TLS revocation list " + crlFile + " needs replacing soon (next update in " +
            days(*remaining) + " days)";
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
