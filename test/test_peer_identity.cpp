#include <miniraft/net/peer_identity.h>

#include <limits>
#include <optional>
#include <string>
#include <vector>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

using namespace NPeerIdentity;

namespace {

using TCertificate = std::unique_ptr<X509, decltype(&X509_free)>;

// A certificate that carries only the names under test. It is never verified
// here: the resolver reads names out of a certificate the TLS layer accepted.
TCertificate MakeCertificate(const std::vector<std::string>& commonNames, const std::string& altNames = {}) {
    TCertificate certificate(X509_new(), &X509_free);
    assert_non_null(certificate.get());
    X509_NAME* subject = X509_get_subject_name(certificate.get());
    for (const auto& name : commonNames)
        assert_int_equal(X509_NAME_add_entry_by_NID(subject, NID_commonName, MBSTRING_ASC,
            reinterpret_cast<const unsigned char*>(name.data()), int(name.size()), -1, 0), 1);
    if (!altNames.empty()) {
        X509V3_CTX context;
        X509V3_set_ctx(&context, certificate.get(), certificate.get(), nullptr, nullptr, 0);
        X509_EXTENSION* extension = X509V3_EXT_conf_nid(nullptr, &context, NID_subject_alt_name,
            const_cast<char*>(altNames.c_str()));
        assert_non_null(extension);
        assert_int_equal(X509_add_ext(certificate.get(), extension, -1), 1);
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

void test_node_id_is_a_plain_nonzero_uint32_decimal(void**) {
    assert_true(ParseNodeId("1") == 1u);
    assert_true(ParseNodeId("42") == 42u);
    assert_true(ParseNodeId("4294967295") == std::numeric_limits<uint32_t>::max());
    for (const char* bad : {"", "0", "00", "01", "007", "-1", "+1", " 1", "1 ", "1x", "0x1", "1.0",
            "4294967296", "99999999999", "12345678901"})
        assert_false(ParseNodeId(bad).has_value());
}

void test_common_name_policy_reads_exactly_one_decimal_name(void**) {
    assert_true(ByCommonName({"2"}) == 2u);
    assert_true(ByCommonName({"4294967295"}) == std::numeric_limits<uint32_t>::max());
    assert_false(ByCommonName({}).has_value());
    assert_false(ByCommonName({"0"}).has_value());
    assert_false(ByCommonName({"007"}).has_value());
    assert_false(ByCommonName({"node-2"}).has_value());
    assert_false(ByCommonName({"2 "}).has_value());
    assert_false(ByCommonName({"4294967296"}).has_value());
    // Two names are ambiguous even when they agree.
    assert_false(ByCommonName({"2", "2"}).has_value());
    assert_false(ByCommonName({"2", "3"}).has_value());
    // The Common Name policy ignores subject alternative names.
    assert_false(ByCommonName({}, "URI:miniraft://prod/node/2").has_value());
}

void test_san_policy_reads_the_node_id_for_its_cluster(void**) {
    assert_true(BySan("URI:miniraft://prod/node/2") == 2u);
    assert_true(BySan("URI:miniraft://prod/node/4294967295") == std::numeric_limits<uint32_t>::max());
    assert_true(BySan("URI:miniraft://a.b_c-1/node/7", "a.b_c-1") == 7u);
    // Other names in the certificate do not matter.
    assert_true(BySan("DNS:node2.example.com,URI:https://example.com/x,URI:miniraft://prod/node/2") == 2u);
    // The SAN policy ignores the Common Name.
    assert_true(BySan("URI:miniraft://prod/node/2", "prod", {"9"}) == 2u);
    assert_false(BySan("DNS:node2.example.com", "prod", {"2"}).has_value());
}

void test_san_policy_rejects_a_different_cluster(void**) {
    assert_false(BySan("URI:miniraft://staging/node/2").has_value());
    assert_false(BySan("URI:miniraft://PROD/node/2").has_value());
    assert_false(BySan("URI:miniraft://prod2/node/2").has_value());
    assert_false(BySan("URI:miniraft://pro/node/2").has_value());
    assert_false(BySan("URI:miniraft:///node/2").has_value());
}

void test_san_policy_rejects_ambiguous_or_malformed_names(void**) {
    assert_false(BySan("").has_value());
    assert_false(BySan("DNS:node2.example.com").has_value());
    // Two names in our scheme are ambiguous, even for the same node, and even
    // when the second names another cluster.
    assert_false(BySan("URI:miniraft://prod/node/2,URI:miniraft://prod/node/2").has_value());
    assert_false(BySan("URI:miniraft://prod/node/2,URI:miniraft://prod/node/3").has_value());
    assert_false(BySan("URI:miniraft://prod/node/2,URI:miniraft://staging/node/2").has_value());
    for (const char* bad : {
            "URI:miniraft://prod/node/0", "URI:miniraft://prod/node/02", "URI:miniraft://prod/node/-2",
            "URI:miniraft://prod/node/2x", "URI:miniraft://prod/node/", "URI:miniraft://prod/node",
            "URI:miniraft://prod/node/2/", "URI:miniraft://prod/node/2/extra", "URI:miniraft://prod/nodes/2",
            "URI:miniraft://prod/2", "URI:miniraft://prod", "URI:miniraft://prod/",
            "URI:miniraft://prod/node/4294967296", "URI:miniraft://prod/other/node/2",
            "URI:miniraft://prod//node/2", "URI:miniraft://prod/node/2?x=1", "URI:miniraft://prod/node/2#x"})
        assert_false(BySan(bad).has_value());
    // A different scheme is not ours.
    assert_false(BySan("URI:raft://prod/node/2").has_value());
    assert_false(BySan("URI:https://prod/node/2").has_value());
}

void test_policy_validation_rejects_unusable_cluster_ids(void**) {
    const auto certificate = MakeCertificate({}, "URI:miniraft://prod/node/2");
    for (const char* bad : {"", "a/b", "a b", "a:b", "a?b", "a#b", "caf\xc3\xa9"}) {
        const TPolicy policy{ESource::SanUri, bad};
        bool threw = false;
        try { ValidatePolicy(policy); } catch (const std::invalid_argument&) { threw = true; }
        assert_true(threw);
        assert_false(ResolveNodeIdFromCertificate(certificate.get(), policy).has_value());
    }
    assert_false(IsValidClusterId(std::string(129, 'a')));
    assert_true(IsValidClusterId(std::string(128, 'a')));
    // The Common Name policy needs no cluster id.
    ValidatePolicy(TPolicy{ESource::CommonName, {}});
    // A missing certificate resolves to nothing.
    assert_false(ResolveNodeIdFromCertificate(nullptr, TPolicy{ESource::CommonName, {}}).has_value());
}

void test_admin_names_are_separate_from_node_identities(void**) {
    const auto name = [](const std::string& altNames, const std::string& cluster = "prod") {
        const auto certificate = MakeCertificate({}, altNames);
        return ResolveAdminNameFromCertificate(certificate.get(), cluster);
    };
    assert_true(name("URI:miniraft://prod/admin/ops") == std::string("ops"));
    assert_true(name("DNS:a.example.com,URI:miniraft://prod/admin/a.b_c-1") == std::string("a.b_c-1"));
    // Another cluster, a node name, two names, and malformed names are not admins.
    assert_false(name("URI:miniraft://staging/admin/ops").has_value());
    assert_false(name("URI:miniraft://prod/node/2").has_value());
    assert_false(name("URI:miniraft://prod/admin/ops,URI:miniraft://prod/node/2").has_value());
    assert_false(name("URI:miniraft://prod/admin/ops,URI:miniraft://prod/admin/ops").has_value());
    for (const char* bad : {"URI:miniraft://prod/admin/", "URI:miniraft://prod/admin", "URI:miniraft://prod/admin/a/b",
            "URI:miniraft://prod/admin/a b", "URI:miniraft://prod/admin/ops?x=1", "URI:miniraft://prod/admins/ops"})
        assert_false(name(bad).has_value());
    assert_false(name("").has_value());
    assert_false(name("URI:miniraft://prod/admin/ops", "").has_value());
    assert_false(ResolveAdminNameFromCertificate(nullptr, "prod").has_value());
    // An admin certificate is not a node, and a node certificate is not an admin.
    assert_false(BySan("URI:miniraft://prod/admin/ops").has_value());
}

} // namespace

int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_node_id_is_a_plain_nonzero_uint32_decimal),
        cmocka_unit_test(test_common_name_policy_reads_exactly_one_decimal_name),
        cmocka_unit_test(test_san_policy_reads_the_node_id_for_its_cluster),
        cmocka_unit_test(test_san_policy_rejects_a_different_cluster),
        cmocka_unit_test(test_san_policy_rejects_ambiguous_or_malformed_names),
        cmocka_unit_test(test_policy_validation_rejects_unusable_cluster_ids),
        cmocka_unit_test(test_admin_names_are_separate_from_node_identities),
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
