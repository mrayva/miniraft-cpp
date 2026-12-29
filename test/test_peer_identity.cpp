#include <miniraft/net/peer_identity.h>
#include "../examples/tls_options.h"

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <limits>
#include <optional>
#include <string>
#include <vector>
#include <gtest/gtest.h>

using namespace NPeerIdentity;

namespace {

using TCertificate = std::unique_ptr<X509, decltype(&X509_free)>;

// A certificate that carries only the names under test. It is never verified
// here: the resolver reads names out of a certificate the TLS layer accepted.
TCertificate MakeCertificate(const std::vector<std::string>& commonNames, const std::string& altNames = {}) {
    TCertificate certificate(X509_new(), &X509_free);
    EXPECT_TRUE(certificate.get());
    // Built apart and copied in: OpenSSL 4.0's X509_get_subject_name returns
    // a const name, which cannot be added to.
    std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> subject(X509_NAME_new(), &X509_NAME_free);
    for (const auto& name : commonNames)
        EXPECT_EQ(X509_NAME_add_entry_by_NID(subject.get(), NID_commonName, MBSTRING_ASC,
            reinterpret_cast<const unsigned char*>(name.data()), int(name.size()), -1, 0), 1);
    EXPECT_EQ(X509_set_subject_name(certificate.get(), subject.get()), 1);
    if (!altNames.empty()) {
        X509V3_CTX context;
        X509V3_set_ctx(&context, certificate.get(), certificate.get(), nullptr, nullptr, 0);
        X509_EXTENSION* extension = X509V3_EXT_conf_nid(nullptr, &context, NID_subject_alt_name,
            const_cast<char*>(altNames.c_str()));
        EXPECT_TRUE(extension);
        EXPECT_EQ(X509_add_ext(certificate.get(), extension, -1), 1);
        X509_EXTENSION_free(extension);
    }
    return certificate;
}

std::optional<uint32_t> ByCommonName(const std::vector<std::string>& names, const std::string& altNames = {}) {
    const auto certificate = MakeCertificate(names, altNames);
    return ResolveNodeIdFromCertificate(certificate.get(), TPolicy{ESource::CommonName, {}});
}

std::optional<uint32_t> BySan(const std::string& altNames, const std::string& cluster = "prod",
        const std::vector<std::string>& names = {}) {
    const auto certificate = MakeCertificate(names, altNames);
    return ResolveNodeIdFromCertificate(certificate.get(), TPolicy{ESource::SanUri, cluster});
}

TEST(PeerIdentity, node_id_is_a_plain_nonzero_uint32_decimal) {
    ASSERT_TRUE(ParseNodeId("1") == 1u);
    ASSERT_TRUE(ParseNodeId("42") == 42u);
    ASSERT_TRUE(ParseNodeId("4294967295") == std::numeric_limits<uint32_t>::max());
    for (const char* bad : {"", "0", "00", "01", "007", "-1", "+1", " 1", "1 ", "1x", "0x1", "1.0",
            "4294967296", "99999999999", "12345678901"})
        ASSERT_FALSE(ParseNodeId(bad).has_value());
}

TEST(PeerIdentity, common_name_policy_reads_exactly_one_decimal_name) {
    ASSERT_TRUE(ByCommonName({"2"}) == 2u);
    ASSERT_TRUE(ByCommonName({"4294967295"}) == std::numeric_limits<uint32_t>::max());
    ASSERT_FALSE(ByCommonName({}).has_value());
    ASSERT_FALSE(ByCommonName({"0"}).has_value());
    ASSERT_FALSE(ByCommonName({"007"}).has_value());
    ASSERT_FALSE(ByCommonName({"node-2"}).has_value());
    ASSERT_FALSE(ByCommonName({"2 "}).has_value());
    ASSERT_FALSE(ByCommonName({"4294967296"}).has_value());
    // Two names are ambiguous even when they agree.
    ASSERT_FALSE(ByCommonName({"2", "2"}).has_value());
    ASSERT_FALSE(ByCommonName({"2", "3"}).has_value());
    // The Common Name policy ignores subject alternative names.
    ASSERT_FALSE(ByCommonName({}, "URI:miniraft://prod/node/2").has_value());
}

TEST(PeerIdentity, san_policy_reads_the_node_id_for_its_cluster) {
    ASSERT_TRUE(BySan("URI:miniraft://prod/node/2") == 2u);
    ASSERT_TRUE(BySan("URI:miniraft://prod/node/4294967295") == std::numeric_limits<uint32_t>::max());
    ASSERT_TRUE(BySan("URI:miniraft://a.b_c-1/node/7", "a.b_c-1") == 7u);
    // Other names in the certificate do not matter.
    ASSERT_TRUE(BySan("DNS:node2.example.com,URI:https://example.com/x,URI:miniraft://prod/node/2") == 2u);
    // The SAN policy ignores the Common Name.
    ASSERT_TRUE(BySan("URI:miniraft://prod/node/2", "prod", {"9"}) == 2u);
    ASSERT_FALSE(BySan("DNS:node2.example.com", "prod", {"2"}).has_value());
}

TEST(PeerIdentity, san_policy_rejects_a_different_cluster) {
    ASSERT_FALSE(BySan("URI:miniraft://staging/node/2").has_value());
    ASSERT_FALSE(BySan("URI:miniraft://PROD/node/2").has_value());
    ASSERT_FALSE(BySan("URI:miniraft://prod2/node/2").has_value());
    ASSERT_FALSE(BySan("URI:miniraft://pro/node/2").has_value());
    ASSERT_FALSE(BySan("URI:miniraft:///node/2").has_value());
}

TEST(PeerIdentity, san_policy_rejects_ambiguous_or_malformed_names) {
    ASSERT_FALSE(BySan("").has_value());
    ASSERT_FALSE(BySan("DNS:node2.example.com").has_value());
    // Two names in our scheme are ambiguous, even for the same node, and even
    // when the second names another cluster.
    ASSERT_FALSE(BySan("URI:miniraft://prod/node/2,URI:miniraft://prod/node/2").has_value());
    ASSERT_FALSE(BySan("URI:miniraft://prod/node/2,URI:miniraft://prod/node/3").has_value());
    ASSERT_FALSE(BySan("URI:miniraft://prod/node/2,URI:miniraft://staging/node/2").has_value());
    for (const char* bad : {
            "URI:miniraft://prod/node/0", "URI:miniraft://prod/node/02", "URI:miniraft://prod/node/-2",
            "URI:miniraft://prod/node/2x", "URI:miniraft://prod/node/", "URI:miniraft://prod/node",
            "URI:miniraft://prod/node/2/", "URI:miniraft://prod/node/2/extra", "URI:miniraft://prod/nodes/2",
            "URI:miniraft://prod/2", "URI:miniraft://prod", "URI:miniraft://prod/",
            "URI:miniraft://prod/node/4294967296", "URI:miniraft://prod/other/node/2",
            "URI:miniraft://prod//node/2", "URI:miniraft://prod/node/2?x=1", "URI:miniraft://prod/node/2#x"})
        ASSERT_FALSE(BySan(bad).has_value());
    // A different scheme is not ours.
    ASSERT_FALSE(BySan("URI:raft://prod/node/2").has_value());
    ASSERT_FALSE(BySan("URI:https://prod/node/2").has_value());
}

TEST(PeerIdentity, policy_validation_rejects_unusable_cluster_ids) {
    const auto certificate = MakeCertificate({}, "URI:miniraft://prod/node/2");
    for (const char* bad : {"", "a/b", "a b", "a:b", "a?b", "a#b", "caf\xc3\xa9"}) {
        const TPolicy policy{ESource::SanUri, bad};
        bool threw = false;
        try { ValidatePolicy(policy); } catch (const std::invalid_argument&) { threw = true; }
        ASSERT_TRUE(threw);
        ASSERT_FALSE(ResolveNodeIdFromCertificate(certificate.get(), policy).has_value());
    }
    ASSERT_FALSE(IsValidClusterId(std::string(129, 'a')));
    ASSERT_TRUE(IsValidClusterId(std::string(128, 'a')));
    // The Common Name policy needs no cluster id.
    ValidatePolicy(TPolicy{ESource::CommonName, {}});
    // A missing certificate resolves to nothing.
    ASSERT_FALSE(ResolveNodeIdFromCertificate(nullptr, TPolicy{ESource::CommonName, {}}).has_value());
}

TEST(PeerIdentity, admin_names_are_separate_from_node_identities) {
    const auto name = [](const std::string& altNames, const std::string& cluster = "prod") {
        const auto certificate = MakeCertificate({}, altNames);
        return ResolveAdminNameFromCertificate(certificate.get(), cluster);
    };
    ASSERT_TRUE(name("URI:miniraft://prod/admin/ops") == std::string("ops"));
    ASSERT_TRUE(name("DNS:a.example.com,URI:miniraft://prod/admin/a.b_c-1") == std::string("a.b_c-1"));
    // Another cluster, a node name, two names, and malformed names are not admins.
    ASSERT_FALSE(name("URI:miniraft://staging/admin/ops").has_value());
    ASSERT_FALSE(name("URI:miniraft://prod/node/2").has_value());
    ASSERT_FALSE(name("URI:miniraft://prod/admin/ops,URI:miniraft://prod/node/2").has_value());
    ASSERT_FALSE(name("URI:miniraft://prod/admin/ops,URI:miniraft://prod/admin/ops").has_value());
    for (const char* bad : {"URI:miniraft://prod/admin/", "URI:miniraft://prod/admin", "URI:miniraft://prod/admin/a/b",
            "URI:miniraft://prod/admin/a b", "URI:miniraft://prod/admin/ops?x=1", "URI:miniraft://prod/admins/ops"})
        ASSERT_FALSE(name(bad).has_value());
    ASSERT_FALSE(name("").has_value());
    ASSERT_FALSE(name("URI:miniraft://prod/admin/ops", "").has_value());
    ASSERT_FALSE(ResolveAdminNameFromCertificate(nullptr, "prod").has_value());
    // An admin certificate is not a node, and a node certificate is not an admin.
    ASSERT_FALSE(BySan("URI:miniraft://prod/admin/ops").has_value());
}

// Writes a self-signed certificate that expires `seconds` from now to a file.
std::string WriteCertificateExpiringIn(const std::string& name, long seconds) {
    TCertificate certificate = MakeCertificate({"1"});
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(EVP_PKEY_Q_keygen(nullptr, nullptr, "EC", "P-256"),
        &EVP_PKEY_free);
    EXPECT_TRUE(key.get());
    X509_set_version(certificate.get(), 2);
    EXPECT_NE(X509_gmtime_adj(X509_getm_notBefore(certificate.get()), -86400L * 400), nullptr);
    EXPECT_NE(X509_gmtime_adj(X509_getm_notAfter(certificate.get()), seconds), nullptr);
    X509_set_issuer_name(certificate.get(), X509_get_subject_name(certificate.get()));
    EXPECT_EQ(X509_set_pubkey(certificate.get(), key.get()), 1);
    EXPECT_TRUE(X509_sign(certificate.get(), key.get(), EVP_sha256()) > 0);
    const auto path = (std::filesystem::temp_directory_path() / ("miniraft-expiry-" + name + ".pem")).string();
    std::unique_ptr<FILE, decltype(&fclose)> file(fopen(path.c_str(), "w"), &fclose);
    EXPECT_TRUE(file.get());
    EXPECT_EQ(PEM_write_X509(file.get(), certificate.get()), 1);
    return path;
}

TEST(PeerIdentity, expiry_notice_reports_expired_and_soon_to_expire_certificates) {
    struct TRemove {
        std::vector<std::string> Paths;
        ~TRemove() { for (const auto& path : Paths) std::remove(path.c_str()); }
    } cleanup;
    const auto make = [&](const std::string& name, long seconds) {
        cleanup.Paths.push_back(WriteCertificateExpiringIn(name, seconds));
        return cleanup.Paths.back();
    };
    const auto tenDays = make("ten", 10 * 86400L + 600);
    const auto twoDays = make("two", 2 * 86400L + 600);
    const auto expired = make("expired", -3 * 86400L - 600);

    const auto remaining = SecondsUntilCertificateExpiry(tenDays);
    ASSERT_TRUE(remaining && *remaining > 10 * 86400L && *remaining <= 10 * 86400L + 600);
    ASSERT_TRUE(CertificateExpiryNotice(tenDays, 7).empty());
    ASSERT_TRUE(CertificateExpiryNotice(tenDays, 14).find("expires soon (in 10 days)") != std::string::npos);
    ASSERT_TRUE(CertificateExpiryNotice(twoDays, 7).find("expires soon (in 2 days)") != std::string::npos);
    // 0 turns off the early warning only.
    ASSERT_TRUE(CertificateExpiryNotice(twoDays, 0).empty());
    ASSERT_TRUE(CertificateExpiryNotice(expired, 7).find("has expired (3 days ago)") != std::string::npos);
    ASSERT_TRUE(CertificateExpiryNotice(expired, 0).find("has expired") != std::string::npos);
    // An unreadable file is reported, not ignored.
    ASSERT_FALSE(SecondsUntilCertificateExpiry("/nonexistent/certificate.pem").has_value());
    ASSERT_TRUE(CertificateExpiryNotice("/nonexistent/certificate.pem", 7).find("Cannot read") != std::string::npos);
    const auto garbage = (std::filesystem::temp_directory_path() / "miniraft-expiry-garbage.pem").string();
    cleanup.Paths.push_back(garbage);
    std::ofstream(garbage) << "not a certificate\n";
    ASSERT_FALSE(SecondsUntilCertificateExpiry(garbage).has_value());
}

// A signed, empty revocation list whose next update is `seconds` from now.
std::string PemCrlNextUpdateIn(long seconds) {
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(EVP_PKEY_Q_keygen(nullptr, nullptr, "EC", "P-256"),
        &EVP_PKEY_free);
    EXPECT_TRUE(key.get());
    std::unique_ptr<X509_CRL, decltype(&X509_CRL_free)> crl(X509_CRL_new(), &X509_CRL_free);
    EXPECT_TRUE(crl.get());
    X509_CRL_set_version(crl.get(), 1);
    const auto issuer = MakeCertificate({"test-ca"});
    X509_CRL_set_issuer_name(crl.get(), X509_get_subject_name(issuer.get()));
    std::unique_ptr<ASN1_TIME, decltype(&ASN1_STRING_free)> last(X509_gmtime_adj(nullptr, -86400L), &ASN1_STRING_free);
    std::unique_ptr<ASN1_TIME, decltype(&ASN1_STRING_free)> next(X509_gmtime_adj(nullptr, seconds), &ASN1_STRING_free);
    EXPECT_EQ(X509_CRL_set1_lastUpdate(crl.get(), last.get()), 1);
    EXPECT_EQ(X509_CRL_set1_nextUpdate(crl.get(), next.get()), 1);
    EXPECT_TRUE(X509_CRL_sign(crl.get(), key.get(), EVP_sha256()) > 0);
    std::unique_ptr<BIO, decltype(&BIO_free)> out(BIO_new(BIO_s_mem()), &BIO_free);
    EXPECT_EQ(PEM_write_bio_X509_CRL(out.get(), crl.get()), 1);
    char* data = nullptr;
    const long size = BIO_get_mem_data(out.get(), &data);
    return std::string(data, size_t(size));
}

TEST(PeerIdentity, revocation_lists_load_into_a_context_and_report_their_age) {
    struct TRemove {
        std::vector<std::string> Paths;
        ~TRemove() { for (const auto& path : Paths) std::remove(path.c_str()); }
    } cleanup;
    const auto write = [&](const std::string& name, const std::string& contents) {
        const auto path = (std::filesystem::temp_directory_path() / ("miniraft-crl-" + name + ".pem")).string();
        cleanup.Paths.push_back(path);
        std::ofstream(path, std::ios::binary) << contents;
        return path;
    };
    const auto tenDays = write("ten", PemCrlNextUpdateIn(10 * 86400L + 600));
    const auto twoDays = write("two", PemCrlNextUpdateIn(2 * 86400L + 600));
    const auto stale = write("stale", PemCrlNextUpdateIn(-3 * 86400L - 600));
    const auto both = write("both", PemCrlNextUpdateIn(10 * 86400L + 600) + PemCrlNextUpdateIn(2 * 86400L + 600));
    const auto garbage = write("garbage", "not a revocation list\n");

    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_method()), &SSL_CTX_free);
    ASSERT_TRUE(context.get());
    const auto checking = [&] {
        return X509_VERIFY_PARAM_get_flags(X509_STORE_get0_param(SSL_CTX_get_cert_store(context.get()))) &
            X509_V_FLAG_CRL_CHECK;
    };
    ASSERT_FALSE(checking());
    LoadCrl(context.get(), tenDays);
    ASSERT_TRUE(checking());
    LoadCrl(context.get(), both);  // A file may hold several lists.

    const auto fails = [&](const std::string& path) {
        std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> other(SSL_CTX_new(TLS_method()), &SSL_CTX_free);
        try { LoadCrl(other.get(), path); } catch (const std::runtime_error&) { return true; }
        return false;
    };
    ASSERT_TRUE(fails("/nonexistent/crl.pem"));
    ASSERT_TRUE(fails(garbage));
    ASSERT_TRUE(fails(write("empty", "")));

    // A trusted CA needs a list in the file: without one every certificate it
    // issued would fail. The lists above are all issued by "test-ca".
    const auto trust = [&](const char* name) {
        std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> other(SSL_CTX_new(TLS_method()), &SSL_CTX_free);
        const auto ca = MakeCertificate({name});
        EXPECT_EQ(X509_STORE_add_cert(SSL_CTX_get_cert_store(other.get()), ca.get()), 1);
        return other;
    };
    auto covered = trust("test-ca");
    LoadCrl(covered.get(), tenDays);
    auto uncovered = trust("other-ca");
    bool refusedUncovered = false;
    try { LoadCrl(uncovered.get(), tenDays); } catch (const std::runtime_error& error) {
        refusedUncovered = std::string(error.what()).find("other-ca") != std::string::npos;
    }
    ASSERT_TRUE(refusedUncovered);

    ASSERT_TRUE(CrlNotice(tenDays, 7).empty());
    ASSERT_TRUE(CrlNotice(tenDays, 14).find("needs replacing soon (next update in 10 days)") != std::string::npos);
    ASSERT_TRUE(CrlNotice(twoDays, 7).find("next update in 2 days") != std::string::npos);
    ASSERT_TRUE(CrlNotice(twoDays, 0).empty());
    ASSERT_TRUE(CrlNotice(stale, 7).find("is out of date (next update was 3 days ago)") != std::string::npos);
    ASSERT_TRUE(CrlNotice(stale, 0).find("is out of date") != std::string::npos);
    // The soonest list in a file decides.
    ASSERT_TRUE(CrlNotice(both, 7).find("next update in 2 days") != std::string::npos);
    ASSERT_TRUE(CrlNotice("/nonexistent/crl.pem", 7).find("Cannot read") != std::string::npos);
    ASSERT_TRUE(CrlNotice(garbage, 7).find("Cannot read") != std::string::npos);
}

TEST(PeerIdentity, only_machine_local_addresses_count_as_loopback) {
    for (const char* local : {"127.0.0.1", "127.0.0.2", "127.255.255.255", "::1", "[::1]", "localhost"})
        ASSERT_TRUE(IsLoopbackAddress(local));
    for (const char* open : {"0.0.0.0", "::", "[::]", "10.0.0.1", "192.168.1.5", "128.0.0.1", "126.255.255.255",
            "1270.0.0.1", "127.0.0", "", "example.com", "localhost.example.com", "::ffff:10.0.0.1", "::2"})
        ASSERT_FALSE(IsLoopbackAddress(open));
}

} // namespace
