#include "../examples/json.h"
#include "../examples/kv.h"
#include "../examples/kv_gateway.h"

#include <gtest/gtest.h>

using namespace NKvGateway;
using NJson::Base64;
using NJson::TJson;
using NJson::TJsonParser;

namespace {

// Runs routed calls against a TKv, as the node would: writes through the log
// entry path, reads directly.
struct TFixture {
    TKv Kv;
    uint64_t Index = 0;
    TOptions Options{.MemberId = 2, .ClusterId = 7};

    TFixture() { Kv.OnLeadershipStarted(1); }

    TReply Call(std::string_view method, std::string_view target, std::string_view body = "") {
        auto routed = Route(method, target, body, Options);
        if (auto* reply = std::get_if<TReply>(&routed)) return *reply;
        if (auto* stream = std::get_if<TStream>(&routed)) {
            TReply out;
            for (auto& item : stream->Items) {
                out.Body += StreamLine(std::holds_alternative<TReply>(item) ? std::get<TReply>(item)
                                                                             : Run(std::get<TCall>(item)));
                out.Body += '\n';
            }
            return out;
        }
        return Run(std::get<TCall>(routed));
    }
    TReply Run(TCall& call) {
        TMessageHolder<TCommandResponse> response;
        try {
            Kv.Validate(call.Request);
            if (call.Request->Flags & TCommandRequest::EWrite) {
                response = Kv.Write(Kv.Prepare(call.Request), ++Index).Cast<TCommandResponse>();
            } else {
                response = Kv.Read(call.Request, Kv.LastAppliedIndex).Cast<TCommandResponse>();
            }
        } catch (const TMessageError& error) {
            const std::string text = error.what();
            response = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + text.size());
            response->ErrorCode = TCommandResponse::ApplicationReadFailed;
            memcpy(response->Data, text.data(), text.size());
        }
        return call.Answer(response->ErrorCode, response->Index,
                           std::string_view(response->Data, response->Len - sizeof(TCommandResponse)));
    }
    TJson Json(std::string_view method, std::string_view target, std::string_view body = "", int status = 200) {
        const auto reply = Call(method, target, body);
        EXPECT_EQ(reply.Status, status) << reply.Body;
        return TJsonParser(reply.Body).Parse();
    }
    TJson Post(std::string_view path, std::string_view body, int status = 200) {
        return Json("POST", path, body, status);
    }
};

std::string B(std::string_view text) { return Base64(text); }

}

TEST(KvGateway, put_range_and_delete_in_etcd_json) {
    TFixture fixture;
    auto put = fixture.Post("/v3/kv/put", R"({"key":")" + B("greeting") + R"(","value":")" + B("hello") + R"("})");
    ASSERT_EQ(put.At("header").At("revision").Str(), "1");
    ASSERT_EQ(put.At("header").At("member_id").Str(), "2");
    ASSERT_EQ(put.At("header").At("cluster_id").Str(), "7");
    ASSERT_FALSE(put.Find("prev_kv"));
    // camelCase names and numbers as strings or numbers.
    auto again = fixture.Post("/v3beta/kv/put", R"({"key":")" + B("greeting") + R"(","value":")" + B("world") +
                                                R"(","prevKv":true})");
    ASSERT_EQ(again.At("prev_kv").At("value").Str(), B("hello"));
    auto range = fixture.Post("/v3/kv/range", R"({"key":")" + B("greeting") + R"("})");
    ASSERT_EQ(range.At("count").Str(), "1");
    const auto& kv = range.At("kvs").Arr().at(0);
    ASSERT_EQ(kv.At("key").Str(), B("greeting"));
    ASSERT_EQ(kv.At("value").Str(), B("world"));
    ASSERT_EQ(kv.At("create_revision").Str(), "1");
    ASSERT_EQ(kv.At("mod_revision").Str(), "2");
    ASSERT_EQ(kv.At("version").Str(), "2");
    ASSERT_FALSE(kv.Find("lease"));    // Defaults are left out.
    ASSERT_FALSE(range.Find("more"));
    auto removed = fixture.Post("/v3alpha/kv/deleterange", R"({"key":")" + B("greeting") + R"(","prev_kv":true})");
    ASSERT_EQ(removed.At("deleted").Str(), "1");
    ASSERT_EQ(removed.At("prev_kvs").Arr().size(), 1u);
    auto empty = fixture.Post("/v3/kv/range", R"({"key":")" + B("greeting") + R"("})");
    ASSERT_FALSE(empty.Find("kvs"));
    ASSERT_FALSE(empty.Find("count"));
}

TEST(KvGateway, ranges_sort_filter_and_limit) {
    TFixture fixture;
    for (const auto* key : {"p/c", "p/a", "p/b", "q"}) {
        fixture.Post("/v3/kv/put", R"({"key":")" + B(key) + R"(","value":")" + B(std::string("v") + key) + R"("})");
    }
    const auto keys = [](const TJson& json) {
        std::vector<std::string> out;
        if (const auto* kvs = json.Find("kvs")) for (const auto& kv : kvs->Arr()) out.push_back(NJson::Unbase64(kv.At("key").Str()));
        return out;
    };
    const auto prefix = R"("key":")" + B("p/") + R"(","range_end":")" + B("p0") + "\"";
    auto limited = fixture.Post("/v3/kv/range", "{" + prefix + R"(,"limit":2})");
    ASSERT_EQ(keys(limited), (std::vector<std::string>{"p/a", "p/b"}));
    ASSERT_TRUE(limited.At("more").Bool());
    ASSERT_EQ(limited.At("count").Str(), "3");
    auto byCreate = fixture.Post("/v3/kv/range", "{" + prefix + R"(,"sort_order":"DESCEND","sort_target":"CREATE"})");
    ASSERT_EQ(keys(byCreate), (std::vector<std::string>{"p/b", "p/a", "p/c"}));
    auto filtered = fixture.Post("/v3/kv/range", "{" + prefix + R"(,"min_mod_revision":"2","sort_order":1,"limit":1})");
    ASSERT_EQ(keys(filtered), (std::vector<std::string>{"p/a"}));
    ASSERT_TRUE(filtered.At("more").Bool());
    auto keysOnly = fixture.Post("/v3/kv/range", "{" + prefix + R"(,"keys_only":true})");
    ASSERT_FALSE(keysOnly.At("kvs").Arr().at(0).Find("value"));
    auto countOnly = fixture.Post("/v3/kv/range", "{" + prefix + R"(,"count_only":true})");
    ASSERT_FALSE(countOnly.Find("kvs"));
    ASSERT_EQ(countOnly.At("count").Str(), "3");
}

TEST(KvGateway, transaction_ranges_sort_filter_and_limit_in_the_branch_that_ran) {
    TFixture fixture;
    for (const auto* key : {"p/c", "p/a", "p/b"}) {
        fixture.Post("/v3/kv/put", R"({"key":")" + B(key) + R"(","value":")" + B(std::string("v") + key) + R"("})");
    }
    const auto keys = [](const TJson& response) {
        std::vector<std::string> out;
        if (const auto* kvs = response.At("response_range").Find("kvs"))
            for (const auto& kv : kvs->Arr()) out.push_back(NJson::Unbase64(kv.At("key").Str()));
        return out;
    };
    const auto range = [](std::string_view options) {
        return R"({"request_range":{"key":")" + B("p/") + R"(","range_end":")" + B("p0") + "\"" +
            std::string(options) + "}}";
    };
    const auto byCreate = range(R"(,"sort_order":"DESCEND","sort_target":"CREATE")");
    const auto filtered = range(R"(,"min_mod_revision":"2","sort_order":1,"limit":1)");
    const auto byValue = range(R"(,"sort_order":"DESCEND","sort_target":"VALUE","keys_only":true)");
    const auto counted = range(R"(,"sort_order":"DESCEND","count_only":true)");
    const auto plain = range(R"(,"limit":1)");
    // The comparison holds: the success branch runs, including a nested txn
    // whose own failure branch sorts.
    auto succeeded = fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("p/a") +
        R"(","target":"VERSION","result":"EQUAL","version":"1"}],"success":[)" + byCreate + "," + filtered + "," +
        byValue + "," + counted + "," + plain + R"(,{"request_txn":{"compare":[{"key":")" + B("p/a") +
        R"(","target":"VERSION","result":"EQUAL","version":"9"}],"failure":[)" + byCreate + R"(]}}],"failure":[)" +
        plain + "]}");
    ASSERT_TRUE(succeeded.At("succeeded").Bool());
    const auto& responses = succeeded.At("responses").Arr();
    ASSERT_EQ(responses.size(), 6u);
    ASSERT_EQ(keys(responses[0]), (std::vector<std::string>{"p/b", "p/a", "p/c"}));
    ASSERT_EQ(keys(responses[1]), (std::vector<std::string>{"p/a"}));
    ASSERT_TRUE(responses[1].At("response_range").At("more").Bool());
    ASSERT_EQ(responses[1].At("response_range").At("count").Str(), "3");
    ASSERT_EQ(keys(responses[2]), (std::vector<std::string>{"p/c", "p/b", "p/a"}));
    ASSERT_FALSE(responses[2].At("response_range").At("kvs").Arr().at(0).Find("value"));
    ASSERT_FALSE(responses[3].At("response_range").Find("kvs"));
    ASSERT_EQ(responses[3].At("response_range").At("count").Str(), "3");
    ASSERT_EQ(keys(responses[4]), (std::vector<std::string>{"p/a"}));
    const auto& nested = responses[5].At("response_txn");
    ASSERT_FALSE(nested.Find("succeeded"));
    ASSERT_EQ(keys(nested.At("responses").Arr().at(0)), (std::vector<std::string>{"p/b", "p/a", "p/c"}));
    // The comparison fails: only the failure branch's options apply.
    auto failed = fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("p/a") +
        R"(","target":"VERSION","result":"EQUAL","version":"9"}],"success":[)" + plain + R"(],"failure":[)" +
        byCreate + "]}");
    ASSERT_FALSE(failed.Find("succeeded"));
    ASSERT_EQ(keys(failed.At("responses").Arr().at(0)), (std::vector<std::string>{"p/b", "p/a", "p/c"}));
}

TEST(KvGateway, transactions_compare_and_answer_each_operation) {
    TFixture fixture;
    fixture.Post("/v3/kv/put", R"({"key":")" + B("leader") + R"(","value":")" + B("a") + R"("})");
    const auto txn = [&](std::string_view expected) {
        return fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("leader") + R"(","target":"VALUE",)"
            R"("result":"EQUAL","value":")" + B(expected) + R"("}],)"
            R"("success":[{"request_put":{"key":")" + B("leader") + R"(","value":")" + B("b") + R"("}},)"
            R"({"request_delete_range":{"key":")" + B("gone") + R"("}}],)"
            R"("failure":[{"request_range":{"key":")" + B("leader") + R"("}}]})");
    };
    auto failed = txn("x");
    ASSERT_FALSE(failed.Find("succeeded"));
    ASSERT_EQ(failed.At("responses").Arr().at(0).At("response_range").At("kvs").Arr().at(0).At("value").Str(), B("a"));
    auto succeeded = txn("a");
    ASSERT_TRUE(succeeded.At("succeeded").Bool());
    const auto& responses = succeeded.At("responses").Arr();
    ASSERT_TRUE(responses.at(0).Find("response_put"));
    ASSERT_TRUE(responses.at(1).Find("response_delete_range"));
    // Create revision 0 means absent, as Patroni's initialize asks.
    auto create = fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("init") + R"(","target":"CREATE",)"
        R"("create_revision":"0"}],"success":[{"request_put":{"key":")" + B("init") + R"(","value":")" + B("1") + R"("}}]})");
    ASSERT_TRUE(create.At("succeeded").Bool());
    // A nested txn, as Patroni's update_leader sends: the outer compare on
    // the lease fails, the nested one on the value holds.
    auto nested = fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("leader") + R"(","target":"LEASE",)"
        R"("lease":"5"}],"failure":[{"request_txn":{"compare":[{"key":")" + B("leader") + R"(","target":"VALUE",)"
        R"("value":")" + B("b") + R"("}],"success":[{"request_put":{"key":")" + B("leader") + R"(","value":")" + B("c") +
        R"("}}]}}]})");
    ASSERT_FALSE(nested.Find("succeeded"));
    const auto& inner = nested.At("responses").Arr().at(0).At("response_txn");
    ASSERT_TRUE(inner.At("succeeded").Bool());
    ASSERT_TRUE(inner.At("responses").Arr().at(0).Find("response_put"));
    auto now = fixture.Post("/v3/kv/range", R"({"key":")" + B("leader") + R"("})");
    ASSERT_EQ(now.At("kvs").Arr().at(0).At("value").Str(), B("c"));
    // Numeric enums: target 2 is MOD.
    auto byMod = fixture.Post("/v3/kv/txn", R"({"compare":[{"key":")" + B("init") + R"(","target":2,"result":1,)"
        R"("mod_revision":1}]})");
    ASSERT_TRUE(byMod.At("succeeded").Bool());
}

TEST(KvGateway, errors_have_etcds_form_codes_and_statuses) {
    TFixture fixture;
    const auto error = [&](std::string_view path, std::string_view body, int status, int64_t code,
                           std::string_view message) {
        auto json = fixture.Post(path, body, status);
        EXPECT_EQ(json.At("code").Int(), code) << path << " " << body;
        EXPECT_EQ(json.At("error").Str(), message);
        EXPECT_EQ(json.At("message").Str(), message);
    };
    error("/v3/kv/put", R"({"key":")" + B("k") + R"(","value":"","lease":"5"})", 404, 5,
          "etcdserver: requested lease not found");
    error("/v3/kv/range", R"({"key":")" + B("k") + R"(","revision":99})", 400, 11,
          "etcdserver: mvcc: required revision is a future revision");
    error("/v3/kv/put", R"({"value":")" + B("v") + R"("})", 400, 3, "put: key is not provided");
    error("/v3/kv/txn", R"({"success":[{"request_put":{"key":")" + B("k") + R"("}},)"
          R"({"request_txn":{"success":[{"request_put":{"key":")" + B("k") + R"("}}]}}]})",
          400, 3, "etcdserver: duplicate key given in txn request");
    error("/v3/kv/put", R"({"key":"!!"})", 400, 3, "bad request: illegal base64 data in key");
    error("/v3/kv/range", "{nope", 400, 3, "bad request: bad JSON object key");
    error("/v3/maintenance/downgrade", "{}", 404, 5, "Not Found");
    ASSERT_EQ(fixture.Call("GET", "/v3/kv/range").Status, 404);
}

TEST(KvGateway, version_and_health) {
    TFixture fixture;
    auto version = fixture.Json("GET", "/version");
    ASSERT_EQ(version.At("etcdserver").Str(), "3.5.0");
    ASSERT_EQ(version.At("etcdcluster").Str(), "3.5.0");
    auto health = fixture.Json("GET", "/health?serializable=true");
    ASSERT_EQ(health.At("health").Str(), "true");
    auto routed = Route("GET", "/health", "", fixture.Options);
    auto& call = std::get<TCall>(routed);
    ASSERT_TRUE(call.Request->Flags & TCommandRequest::EConsistent);
    ASSERT_EQ(call.Answer(TCommandResponse::TimedOut, 0, "").Status, 503);
}

TEST(KvGateway, failed_calls_map_to_etcd_errors) {
    TFixture fixture;
    auto routed = Route("POST", "/v3/kv/put", R"({"key":")" + B("k") + "\"}", fixture.Options);
    auto& call = std::get<TCall>(routed);
    ASSERT_TRUE(call.Write);
    const auto check = [&](uint32_t errorCode, int status, std::string_view message) {
        const auto reply = call.Answer(errorCode, 0, "");
        EXPECT_EQ(reply.Status, status);
        EXPECT_EQ(TJsonParser(reply.Body).Parse().At("error").Str(), message);
    };
    check(TCommandResponse::TimedOut, 503, "etcdserver: request timed out");
    check(TCommandResponse::Failed, 503, "etcdserver: leader changed");
    check(TCommandResponse::Overloaded, 429, "etcdserver: too many requests");
}

TEST(KvGateway, http_heads_are_parsed_and_bounded) {
    using namespace NDetail;
    TOptions options;
    TRequest request;
    ASSERT_EQ(ParseHead("POST /v3/kv/put HTTP/1.1\r\nHost: x\r\nContent-Length: 5", options, request), EParse::Incomplete);
    ASSERT_EQ(ParseHead("POST /v3/kv/put HTTP/1.1\r\ncontent-length:  5 \r\nExpect: 100-continue\r\n\r\nhello", options, request),
              EParse::Done);
    ASSERT_EQ(request.Method, "POST");
    ASSERT_EQ(request.Target, "/v3/kv/put");
    ASSERT_EQ(request.BodyBytes, 5u);
    ASSERT_TRUE(request.KeepAlive);
    ASSERT_TRUE(request.ExpectContinue);
    TRequest closing;
    ASSERT_EQ(ParseHead("GET /version HTTP/1.1\r\nConnection: close\r\n\r\n", options, closing), EParse::Done);
    ASSERT_FALSE(closing.KeepAlive);
    TRequest old;
    ASSERT_EQ(ParseHead("GET /version HTTP/1.0\r\n\r\n", options, old), EParse::Done);
    ASSERT_FALSE(old.KeepAlive);
    TRequest bad;
    ASSERT_EQ(ParseHead("GARBAGE\r\n\r\n", options, bad), EParse::Bad);
    ASSERT_EQ(ParseHead("POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n", options, bad), EParse::LengthRequired);
    ASSERT_EQ(ParseHead("POST / HTTP/1.1\r\nContent-Length: 999999999\r\n\r\n", options, bad), EParse::TooLarge);
    ASSERT_EQ(ParseHead(std::string(options.MaxHeaderBytes + 1, 'x'), options, bad), EParse::TooLarge);
    const auto response = Response(TReply{404, "{}"}, false);
    ASSERT_EQ(response, "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: 2\r\n"
                        "Connection: close\r\n\r\n{}");
}

TEST(KvGateway, json_strings_and_base64) {
    ASSERT_EQ(TJsonParser(R"("a\u00e9\ud83d\ude00\n")").Parse().Str(), "a\xc3\xa9\xf0\x9f\x98\x80\n");
    ASSERT_EQ(NJson::Quote(std::string("q\"\\\x01", 4)), R"("q\"\\\u0001")");
    ASSERT_EQ(NJson::Unbase64("aGVsbG8"), "hello");       // No padding.
    ASSERT_EQ(NJson::Unbase64("-_8="), NJson::Unbase64("+/8="));  // URL-safe.
    EXPECT_THROW(NJson::Unbase64("a=b"), std::invalid_argument);
    std::string deep(100, '[');
    EXPECT_THROW(TJsonParser(deep).Parse(), std::invalid_argument);
}

TEST(KvGateway, leases_grant_keep_alive_and_revoke) {
    TFixture fixture;
    auto grant = fixture.Post("/v3/lease/grant", R"({"TTL":"30","ID":"0"})");
    const auto id = grant.At("ID").Str();
    ASSERT_EQ(grant.At("TTL").Str(), "30");
    ASSERT_EQ(fixture.Post("/v3/lease/grant", R"({"TTL":10,"ID":77})").At("ID").Str(), "77");
    auto exists = fixture.Post("/v3/lease/grant", R"({"TTL":10,"ID":77})", 400);
    ASSERT_EQ(exists.At("code").Int(), 9);
    ASSERT_EQ(exists.At("error").Str(), "etcdserver: lease already exists");
    fixture.Post("/v3/kv/put", R"({"key":")" + B("held") + R"(","value":")" + B("x") + R"(","lease":")" + id + "\"}");

    auto ttl = fixture.Post("/v3/lease/timetolive", R"({"ID":")" + id + R"(","keys":true})");
    ASSERT_EQ(ttl.At("ID").Str(), id);
    ASSERT_EQ(ttl.At("grantedTTL").Str(), "30");
    ASSERT_EQ(ttl.At("keys").Arr().at(0).Str(), B("held"));
    ASSERT_EQ(fixture.Post("/v3/kv/lease/timetolive", R"({"ID":5})").At("TTL").Str(), "-1");

    auto leases = fixture.Post("/v3/lease/leases", "{}");
    ASSERT_EQ(leases.At("leases").Arr().size(), 2u);
    ASSERT_EQ(fixture.Post("/v3/kv/lease/leases", "").At("leases").Arr().size(), 2u);

    // Keep-alive is a stream: one line for each object of the body; an
    // unknown lease has time to live 0, as in etcd.
    const auto lines = fixture.Call("POST", "/v3/lease/keepalive", R"({"ID":")" + id + R"("} {"ID":5} {"ID":-1})");
    ASSERT_EQ(lines.Status, 200);
    NJson::TJsonParser parser(lines.Body);
    auto first = parser.ParseNext();
    ASSERT_EQ(first.At("result").At("TTL").Str(), "30");
    ASSERT_EQ(first.At("result").At("ID").Str(), id);
    auto unknown = parser.ParseNext();
    ASSERT_FALSE(unknown.At("result").Find("TTL"));
    auto invalid = parser.ParseNext();
    ASSERT_EQ(invalid.At("error").At("grpc_code").Int(), 3);
    ASSERT_EQ(invalid.At("error").At("http_code").Int(), 400);
    ASSERT_EQ(invalid.At("error").At("message").Str(), "etcdserver: lease ID is invalid");
    ASSERT_TRUE(parser.AtEnd());
    ASSERT_EQ(fixture.Call("POST", "/v3/lease/keepalive", "").Status, 400);

    // Revoking deletes the lease's keys.
    fixture.Post("/v3/lease/revoke", R"({"ID":")" + id + "\"}");
    ASSERT_FALSE(fixture.Post("/v3/kv/range", R"({"key":")" + B("held") + R"("})").Find("kvs"));
    auto gone = fixture.Post("/v3/kv/lease/revoke", R"({"ID":")" + id + "\"}", 404);
    ASSERT_EQ(gone.At("code").Int(), 5);
    ASSERT_EQ(fixture.Post("/v3/lease/grant", R"({"TTL":0})", 400).At("code").Int(), 3);
}

TEST(KvGateway, watch_requests_open_kv_watches) {
    TFixture fixture;
    auto routed = Route("POST", "/v3/watch",
        R"({"create_request":{"key":")" + B("w/") + R"(","range_end":")" + B("w0") +
        R"(","start_revision":"7","prev_kv":true,"progress_notify":true,"filters":["NOPUT",1]}})"
        R"({"createRequest":{"key":")" + B("x") + R"(","watch_id":"9"}})"
        R"({"create_request":{"key":")" + B("y") + R"("}} {"cancel_request":{"watch_id":0}} {"create_request":{}})",
        fixture.Options);
    auto& watches = std::get<TWatches>(routed);
    ASSERT_EQ(watches.Items.size(), 5u);
    const auto& first = std::get<TWatchItem>(watches.Items[0]);
    ASSERT_EQ(first.WatchId, 0);
    ASSERT_EQ(first.Request->Flags, uint32_t(TCommandRequest::EStream));
    const auto request = NKvOps::DecodeWatchPayload(
        std::string_view(first.Request->Data, first.Request->Len - sizeof(TCommandRequest)));
    ASSERT_EQ(request.Key, "w/");
    ASSERT_EQ(request.RangeEnd, "w0");
    ASSERT_EQ(request.StartRevision, 7u);
    ASSERT_TRUE(request.PrevKv && request.ProgressNotify && request.NoPut && request.NoDelete);
    ASSERT_EQ(std::get<TWatchItem>(watches.Items[1]).WatchId, 9);
    ASSERT_EQ(std::get<TWatchItem>(watches.Items[2]).WatchId, 1);  // The next one picked.
    ASSERT_EQ(std::get<TReply>(watches.Items[3]).Code, 12);
    ASSERT_EQ(std::get<TReply>(watches.Items[4]).Code, 3);        // No key.
    auto empty = Route("POST", "/v3/watch", "", fixture.Options);
    ASSERT_EQ(std::get<TReply>(empty).Status, 400);
}

TEST(KvGateway, watch_frames_become_etcd_lines) {
    TOptions options{.MemberId = 2};
    bool last = true;
    const auto line = [&](const NKvOps::TWatchResponse& response, uint32_t errorCode = TCommandResponse::Success,
                          int64_t id = 3) {
        return TJsonParser(WatchLine(options, id, errorCode, NKvOps::EncodeWatchResponse(response), last)).Parse();
    };
    auto created = line({.Revision = 5, .Created = true});
    ASSERT_FALSE(last);
    ASSERT_TRUE(created.At("result").At("created").Bool());
    ASSERT_EQ(created.At("result").At("watch_id").Str(), "3");
    ASSERT_EQ(created.At("result").At("header").At("revision").Str(), "5");
    ASSERT_FALSE(line({.Revision = 5, .Created = true}, TCommandResponse::Success, 0).At("result").Find("watch_id"));

    NKvOps::TKeyValue kv{.Key = "k", .Value = "v", .CreateRevision = 6, .ModRevision = 6, .Version = 1};
    auto events = line({.Revision = 7, .Events = {
        {.Kv = kv},
        {.Type = NKvOps::TWatchEvent::EType::Delete, .Kv = {.Key = "k", .ModRevision = 7}, .PrevKv = kv}}});
    const auto& list = events.At("result").At("events").Arr();
    ASSERT_FALSE(list.at(0).Find("type"));  // PUT is etcd's default.
    ASSERT_EQ(list.at(0).At("kv").At("value").Str(), B("v"));
    ASSERT_EQ(list.at(1).At("type").Str(), "DELETE");
    ASSERT_EQ(list.at(1).At("prev_kv").At("value").Str(), B("v"));
    ASSERT_EQ(list.at(1).At("kv").At("mod_revision").Str(), "7");

    auto canceled = line({.Revision = 9, .Canceled = true, .CompactRevision = 4,
                          .CancelReason = "etcdserver: mvcc: required revision has been compacted"},
                         TCommandResponse::StreamEnded);
    ASSERT_TRUE(last);
    ASSERT_TRUE(canceled.At("result").At("canceled").Bool());
    ASSERT_EQ(canceled.At("result").At("compact_revision").Str(), "4");
    ASSERT_EQ(canceled.At("result").At("cancel_reason").Str(), "etcdserver: mvcc: required revision has been compacted");

    auto overflowed = TJsonParser(WatchLine(options, 3, TCommandResponse::Overloaded, "", last)).Parse();
    ASSERT_TRUE(last);
    ASSERT_EQ(overflowed.At("error").At("grpc_code").Int(), 8);
    ASSERT_EQ(overflowed.At("error").At("http_code").Int(), 429);
}

TEST(KvGateway, chunked_responses) {
    using namespace NDetail;
    ASSERT_EQ(Chunk("hello"), "5\r\nhello\r\n");
    ASSERT_EQ(Chunk(std::string(26, 'x')).substr(0, 4), "1a\r\n");
    ASSERT_EQ(Chunk(""), "0\r\n\r\n");
    ASSERT_EQ(ChunkedHead(true), "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n");
    ASSERT_NE(ChunkedHead(false).find("Connection: close\r\n"), std::string::npos);
}

TEST(KvGateway, membership_status_parses_as_kv_admin_reads_it) {
    auto status = ParseMembershipStatus("leader 2\nconfiguration 14 1,2,3\ntarget 12 1,2,3\n");
    ASSERT_EQ(status.Index, 14u);
    ASSERT_TRUE(status.Settled);
    ASSERT_EQ(status.Voters, (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(status.TargetIndex, 12u);
    ASSERT_EQ(status.TargetVoters, (std::vector<uint32_t>{1, 2, 3}));
    auto joint = ParseMembershipStatus("leader 1\nconfiguration 20 1,2,3->1,2,3,4\n");
    ASSERT_FALSE(joint.Settled);
    ASSERT_EQ(joint.Voters, (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_FALSE(ParseMembershipStatus("leader 1\nconfiguration 21 1,2,3 pending\n").Settled);
    ASSERT_THROW(ParseMembershipStatus("leader 1\n"), std::runtime_error);
}

TEST(KvGateway, member_changes_need_an_admin_and_build_kv_admin_targets) {
    TOptions options{.MemberId = 1, .PeerUrls = {{1, "http://10.0.0.1:2380"}, {2, "http://10.0.0.2:2380"},
                                                 {3, "http://10.0.0.3:2380"}}};
    const auto refused = Route("POST", "/v3/cluster/member/remove", R"({"ID":"3"})", options);
    ASSERT_EQ(std::get<TReply>(refused).Status, 403);
    ASSERT_EQ(TJsonParser(std::get<TReply>(refused).Body).Parse().At("code").Int(), 7);

    options.Admin = true;
    const TMembershipStatus status{.Index = 9, .Settled = true, .Voters = {1, 2, 3}};
    const TNodeInfo node{.Id = 1, .Term = 4, .Voters = {1, 2, 3}, .Learners = {5}};
    const auto plan = [&](std::string_view path, std::string_view body) {
        auto routed = Route("POST", path, body, options);
        auto& change = std::get<TMemberChange>(routed);
        return std::pair{change.Plan(status, node), change};
    };
    const auto refusal = [](const std::variant<TReply, TMembershipTarget>& planned) {
        return TJsonParser(std::get<TReply>(planned).Body).Parse().At("code").Int();
    };

    // add: the next free id (above the learner 5), as a voter with its address.
    auto [added, add] = plan("/v3/cluster/member/add", R"({"peerURLs":["http://10.0.0.6:2380"]})");
    const auto& addTarget = std::get<TMembershipTarget>(added);
    ASSERT_EQ(addTarget.Voters, (std::vector<uint32_t>{1, 2, 3, 6}));
    ASSERT_EQ(addTarget.Endpoints, (std::vector<TMembershipEndpoint>{{6, "10.0.0.6:2380"}}));
    auto reply = TJsonParser(add.Answer(addTarget, 15, node).Body).Parse();
    ASSERT_EQ(reply.At("member").At("ID").Str(), "6");
    ASSERT_EQ(reply.At("member").At("peerURLs").Arr().at(0).Str(), "http://10.0.0.6:2380");
    ASSERT_FALSE(reply.At("member").Find("isLearner"));
    ASSERT_EQ(reply.At("members").Arr().size(), 5u);
    ASSERT_EQ(reply.At("header").At("revision").Str(), "15");

    // add as a learner: the voters stay, the endpoint makes it a learner.
    auto [learner, addLearner] = plan("/v3/cluster/member/add",
                                      R"({"peerURLs":["https://[::1]:2380/"],"isLearner":true})");
    const auto& learnerTarget = std::get<TMembershipTarget>(learner);
    ASSERT_EQ(learnerTarget.Voters, (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(learnerTarget.Endpoints, (std::vector<TMembershipEndpoint>{{6, "[::1]:2380"}}));
    ASSERT_TRUE(TJsonParser(addLearner.Answer(learnerTarget, 15, node).Body).Parse()
                    .At("member").At("isLearner").Bool());

    // remove: out of the voters and retired; a learner can go too.
    auto [removed, remove] = plan("/v3/cluster/member/remove", R"({"ID":"3"})");
    const auto& removeTarget = std::get<TMembershipTarget>(removed);
    ASSERT_EQ(removeTarget.Voters, (std::vector<uint32_t>{1, 2}));
    ASSERT_EQ(removeTarget.Retire, (std::vector<uint32_t>{3}));
    ASSERT_EQ(TJsonParser(remove.Answer(removeTarget, 16, node).Body).Parse().At("members").Arr().size(), 3u);
    ASSERT_EQ(std::get<TMembershipTarget>(plan("/v3/cluster/member/remove", R"({"ID":5})").first).Retire,
              (std::vector<uint32_t>{5}));
    ASSERT_EQ(refusal(plan("/v3/cluster/member/remove", R"({"ID":"9"})").first), 5);

    // update: a new address for the same voters.
    auto [updated, update] = plan("/v3/cluster/member/update", R"({"ID":"2","peerURLs":["http://10.0.0.7:2380"]})");
    const auto& updateTarget = std::get<TMembershipTarget>(updated);
    ASSERT_EQ(updateTarget.Voters, (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(updateTarget.Endpoints, (std::vector<TMembershipEndpoint>{{2, "10.0.0.7:2380"}}));
    ASSERT_EQ(TJsonParser(update.Answer(updateTarget, 17, node).Body).Parse().At("members").Arr().at(1)
                  .At("peerURLs").Arr().at(0).Str(), "http://10.0.0.7:2380");

    // promote: only a learner.
    ASSERT_EQ(std::get<TMembershipTarget>(plan("/v3/cluster/member/promote", R"({"ID":"5"})").first).Voters,
              (std::vector<uint32_t>{1, 2, 3, 5}));
    ASSERT_EQ(refusal(plan("/v3/cluster/member/promote", R"({"ID":"2"})").first), 9);
    ASSERT_EQ(refusal(plan("/v3/cluster/member/promote", R"({"ID":"8"})").first), 5);

    // Malformed requests are refused before anything is sent.
    for (const auto* body : {R"({"peerURLs":[]})", R"({"peerURLs":["10.0.0.6:2380"]})",
                             R"({"peerURLs":["http://nope"]})"}) {
        auto routed = Route("POST", "/v3/cluster/member/add", body, options);
        ASSERT_EQ(TJsonParser(std::get<TReply>(routed).Body).Parse().At("code").Int(), 3) << body;
    }
    auto noId = Route("POST", "/v3/cluster/member/remove", "{}", options);
    ASSERT_EQ(TJsonParser(std::get<TReply>(noId).Body).Parse().At("code").Int(), 5);
}

TEST(KvGateway, member_list_status_and_authenticate) {
    TOptions options{.MemberId = 2, .PeerUrls = {{1, "http://10.0.0.1:2380"}, {2, "http://10.0.0.2:2380"},
                                                 {4, "http://10.0.0.4:2380"}},
                     .ClientUrls = {{1, "http://10.0.0.1:2379"}, {2, "http://10.0.0.2:2379"}}};
    const TNodeInfo node{.Id = 2, .LeaderId = 1, .Term = 7, .CommitIndex = 40, .AppliedIndex = 39,
                         .Voters = {2, 1}, .Learners = {4}};
    const auto info = [&](std::string_view path) {
        auto routed = Route("POST", path, "{}", options);
        const auto reply = std::get<TInfoCall>(routed).Answer(node);
        EXPECT_EQ(reply.Status, 200);
        return TJsonParser(reply.Body).Parse();
    };
    auto list = info("/v3/cluster/member/list");
    ASSERT_EQ(list.At("header").At("raft_term").Str(), "7");
    const auto& members = list.At("members").Arr();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_EQ(members[0].At("ID").Str(), "1");
    ASSERT_EQ(members[0].At("name").Str(), "node1");
    ASSERT_EQ(members[0].At("peerURLs").Arr().at(0).Str(), "http://10.0.0.1:2380");
    ASSERT_EQ(members[0].At("clientURLs").Arr().at(0).Str(), "http://10.0.0.1:2379");
    ASSERT_FALSE(members[0].Find("isLearner"));
    ASSERT_EQ(members[2].At("ID").Str(), "4");
    ASSERT_TRUE(members[2].At("isLearner").Bool());
    ASSERT_FALSE(members[2].Find("clientURLs"));  // No gateway URL known.

    // An address from the newest membership target wins over --node, and
    // gives one to a member --node never named.
    TNodeInfo moved = node;
    moved.Voters = {1, 2, 5};
    moved.TargetAddresses = {{1, "10.0.1.1:2380"}, {5, "10.0.0.5:2380"}};
    auto routedList = Route("POST", "/v3/cluster/member/list", "{}", options);
    const auto movedList = TJsonParser(std::get<TInfoCall>(routedList).Answer(moved).Body).Parse();
    const auto& movedMembers = movedList.At("members").Arr();
    ASSERT_EQ(movedMembers[0].At("peerURLs").Arr().at(0).Str(), "http://10.0.1.1:2380");
    ASSERT_EQ(movedMembers[1].At("peerURLs").Arr().at(0).Str(), "http://10.0.0.2:2380");
    ASSERT_EQ(movedMembers[3].At("ID").Str(), "5");
    ASSERT_EQ(movedMembers[3].At("peerURLs").Arr().at(0).Str(), "http://10.0.0.5:2380");

    // No alarms are ever raised, and defragmenting has nothing to do.
    for (const auto* body : {"{}", R"({"action":"GET"})", R"({"action":"DEACTIVATE","alarm":"NOSPACE"})"}) {
        auto routed = Route("POST", "/v3/maintenance/alarm", body, options);
        const auto alarms = TJsonParser(std::get<TInfoCall>(routed).Answer(node).Body).Parse();
        ASSERT_EQ(alarms.At("header").At("raft_term").Str(), "7") << body;
        ASSERT_FALSE(alarms.Find("alarms")) << body;
    }
    auto activate = Route("POST", "/v3/maintenance/alarm", R"({"action":"ACTIVATE","alarm":"NOSPACE"})", options);
    ASSERT_EQ(std::get<TReply>(activate).Code, 12);
    auto defragment = info("/v3/maintenance/defragment");
    ASSERT_EQ(defragment.At("header").At("member_id").Str(), "2");

    // The whole-store hash is the key hash: no history is kept.
    auto routedHash = Route("POST", "/v3/maintenance/hash", "{}", options);
    ASSERT_TRUE(std::get<TInfoCall>(routedHash).Hash);
    TNodeInfo hashed = node;
    hashed.Hash = 3735928559u;
    const auto hash = TJsonParser(std::get<TInfoCall>(routedHash).Answer(hashed).Body).Parse();
    ASSERT_EQ(hash.At("hash").Str(), "3735928559");
    ASSERT_EQ(hash.At("header").At("raft_term").Str(), "7");
    ASSERT_FALSE(hash.Find("hash_revision"));

    auto status = info("/v3/maintenance/status");
    ASSERT_EQ(status.At("version").Str(), "3.5.0");
    ASSERT_EQ(status.At("leader").Str(), "1");
    ASSERT_EQ(status.At("raftIndex").Str(), "40");
    ASSERT_EQ(status.At("raftTerm").Str(), "7");
    ASSERT_EQ(status.At("raftAppliedIndex").Str(), "39");
    ASSERT_FALSE(status.Find("isLearner"));
    ASSERT_FALSE(status.Find("leaderLeaseRemainingMs"));  // Zero, so left out.
    auto routedStatus = Route("POST", "/v3/maintenance/status", "{}", options);
    ASSERT_TRUE(std::get<TInfoCall>(routedStatus).Lease);
    ASSERT_FALSE(std::get<TInfoCall>(Route("POST", "/v3/cluster/member/list", "{}", options)).Lease);
    TNodeInfo leased = node;
    leased.LeaseMs = 870;
    const auto withLease = TJsonParser(std::get<TInfoCall>(routedStatus).Answer(leased).Body).Parse();
    ASSERT_EQ(withLease.At("leaderLeaseRemainingMs").Str(), "870");

    auto routed = Route("POST", "/v3/auth/authenticate", R"({"name":"patroni","password":"x"})", options);
    const auto& auth = std::get<TReply>(routed);
    ASSERT_EQ(auth.Status, 400);
    ASSERT_EQ(auth.Code, 9);
    ASSERT_EQ(auth.Message, "etcdserver: authentication is not enabled");
}

TEST(KvGateway, local_connections_queue_bound_and_close) {
    int signals = 0;
    TLocalConnection connection([&] { ++signals; });
    ASSERT_FALSE(connection.Ready());
    const auto frame = [](uint32_t cookie) {
        auto reply = NewHoldedMessage<TCommandResponse>();
        reply->Cookie = cookie;
        return TMessageHolder<TMessage>(reply);
    };
    connection.Send(frame(1));
    ASSERT_TRUE(connection.TrySend(frame(2)));
    ASSERT_TRUE(connection.Ready());
    ASSERT_GE(signals, 2);
    ASSERT_EQ(connection.Pop()->Cookie, 1u);
    ASSERT_EQ(connection.Pop()->Cookie, 2u);
    ASSERT_FALSE(connection.Ready());
    // Past MaxFrames TrySend refuses; Send marks the connection overflowed,
    // and once the queued frames are read it reports that.
    for (size_t i = 0; i < TLocalConnection::MaxFrames; ++i) ASSERT_TRUE(connection.TrySend(frame(3)));
    ASSERT_FALSE(connection.TrySend(frame(4)));
    connection.Send(frame(5));
    for (size_t i = 0; i < TLocalConnection::MaxFrames; ++i) ASSERT_EQ(connection.Pop()->Cookie, 3u);
    ASSERT_TRUE(connection.Ready());
    EXPECT_THROW(connection.Pop(), std::runtime_error);
    ASSERT_FALSE(connection.TrySend(frame(6)));

    TLocalConnection closing({});
    ASSERT_TRUE(closing.TrySend(frame(7)));
    closing.Close();
    ASSERT_TRUE(closing.Ready());
    EXPECT_THROW(closing.Pop(), std::runtime_error);
    ASSERT_FALSE(closing.TrySend(frame(8)));
}
