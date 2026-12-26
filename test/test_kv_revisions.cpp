#include "../examples/kv.h"
#include "../examples/kv_messages.h"
#include "../examples/kv_ops.h"

#include <miniraft/snapshot.h>
#include <miniraft/snapshot_codec.h>

#include <cstring>
#include <gtest/gtest.h>

using namespace NKvOps;

namespace {

TMessageHolder<TLogEntry> Entry(TKv& kv, const TMessageHolder<TCommandRequest>& command) {
    kv.Validate(command);
    return kv.Prepare(command);
}

TMessageHolder<TCommandRequest> Set(const std::string& key, const std::string& value) {
    auto command = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + key.size() + value.size());
    command->Flags = TCommandRequest::EWrite;
    command->KeySize = key.size();
    command->ValSize = value.size();
    memcpy(command->TKvEntry::Data, key.data(), key.size());
    memcpy(command->TKvEntry::Data + key.size(), value.data(), value.size());
    return command;
}

void Apply(TKv& kv, const std::string& key, const std::string& value, uint64_t index) {
    kv.Write(Entry(kv, Set(key, value)), index);
}

// Applies a transaction through the log entry path, as replicas do.
TTxnResult Txn(TKv& kv, const TTxn& txn, uint64_t index, uint32_t* error = nullptr, std::string* reason = nullptr) {
    auto reply = kv.Write(Entry(kv, MakeTxnRequest(txn)), index).Cast<TCommandResponse>();
    EXPECT_EQ(reply->Index, index);
    const std::string data(reply->Data, reply->Len - sizeof(TCommandResponse));
    if (error) *error = reply->ErrorCode;
    if (reply->ErrorCode != TCommandResponse::Success) {
        if (reason) *reason = data;
        return {};
    }
    return DecodeTxnResult(data);
}

TRangeResult Range(TKv& kv, TRangeOp range) {
    auto request = MakeRangeRequest(range);
    kv.Validate(request);
    auto reply = kv.Read(request, kv.LastAppliedIndex).Cast<TCommandResponse>();
    return DecodeRangeResult(std::string_view(reply->Data, reply->Len - sizeof(TCommandResponse)));
}

std::optional<TKeyValue> Get(TKv& kv, const std::string& key) {
    auto result = Range(kv, {.Key = key});
    if (result.Kvs.empty()) return std::nullopt;
    return result.Kvs.front();
}

TKeyValue Kv(std::string key, std::string value, uint64_t create, uint64_t mod, uint64_t version) {
    return {.Key = std::move(key), .Value = std::move(value), .CreateRevision = create, .ModRevision = mod,
            .Version = version};
}

TCompare CompareMod(const std::string& key, uint64_t revision) {
    return {.Target = ECompareTarget::Mod, .Result = ECompareResult::Equal, .Key = key, .Number = revision};
}

std::vector<std::string> Keys(const TRangeResult& result) {
    std::vector<std::string> keys;
    for (const auto& kv : result.Kvs) keys.push_back(kv.Key);
    return keys;
}

} // namespace

TEST(KvRevisions, legacy_writes_set_create_and_mod_revisions_and_version) {
    TKv kv;
    Apply(kv, "a", "1", 3);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "1", 3, 3, 1));
    Apply(kv, "a", "2", 5);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "2", 3, 5, 2));
    Apply(kv, "a", "", 6);  // An empty legacy value deletes.
    EXPECT_FALSE(Get(kv, "a"));
    Apply(kv, "a", "3", 9);  // Created again: a new create revision and version 1.
    EXPECT_EQ(Get(kv, "a"), Kv("a", "3", 9, 9, 1));
}

TEST(KvRevisions, compare_and_swap_on_mod_revision) {
    TKv kv;
    Apply(kv, "leader", "n1", 2);
    TTxn swap{.Compares = {CompareMod("leader", 2)},
              .Success = {TPutOp{.Key = "leader", .Value = "n2"}},
              .Failure = {TRangeOp{.Key = "leader"}}};
    auto first = Txn(kv, swap, 3);
    ASSERT_TRUE(first.Succeeded);
    EXPECT_EQ(Get(kv, "leader"), Kv("leader", "n2", 2, 3, 2));
    // The same compare now fails, and the failure branch reads the current value.
    auto second = Txn(kv, swap, 4);
    ASSERT_FALSE(second.Succeeded);
    ASSERT_EQ(second.Results.size(), 1u);
    EXPECT_EQ(std::get<TRangeResult>(second.Results[0]).Kvs, std::vector{Kv("leader", "n2", 2, 3, 2)});
    EXPECT_EQ(kv.LastAppliedIndex, 4u);
}

TEST(KvRevisions, create_if_absent_compares_create_revision_zero) {
    TKv kv;
    TTxn create{.Compares = {{.Target = ECompareTarget::Create, .Key = "lock", .Number = 0}},
                .Success = {TPutOp{.Key = "lock", .Value = "me"}}};
    EXPECT_TRUE(Txn(kv, create, 1).Succeeded);
    EXPECT_FALSE(Txn(kv, create, 2).Succeeded);
    EXPECT_EQ(Get(kv, "lock"), Kv("lock", "me", 1, 1, 1));
}

TEST(KvRevisions, compares_follow_etcd_for_missing_keys_and_ranges) {
    TKv kv;
    Apply(kv, "p/a", "1", 1);
    Apply(kv, "p/b", "2", 2);
    const auto holds = [&](TCompare compare) {
        return Txn(kv, {.Compares = {std::move(compare)}}, kv.LastAppliedIndex + 1).Succeeded;
    };
    // A missing key: a value compare is false, version and revisions are 0.
    EXPECT_FALSE(holds({.Target = ECompareTarget::Value, .Result = ECompareResult::NotEqual, .Key = "x", .Value = "v"}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Version, .Key = "x", .Number = 0}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Lease, .Key = "x", .Number = 0}));
    // Over a range, every key must satisfy it.
    EXPECT_TRUE(holds({.Target = ECompareTarget::Mod, .Result = ECompareResult::Less, .Key = "p/", .RangeEnd = "p0",
                       .Number = 3}));
    EXPECT_FALSE(holds({.Target = ECompareTarget::Mod, .Result = ECompareResult::Greater, .Key = "p/",
                        .RangeEnd = "p0", .Number = 1}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Value, .Result = ECompareResult::Greater, .Key = "p/b", .Value = "1"}));
    EXPECT_TRUE(holds({.Target = ECompareTarget::Version, .Result = ECompareResult::Equal, .Key = "p/a", .Number = 1}));
}

TEST(KvRevisions, txn_puts_and_deletes_share_one_revision_and_see_their_own_writes) {
    TKv kv;
    Apply(kv, "a", "old", 1);
    Apply(kv, "b", "gone", 2);
    auto result = Txn(kv, {.Success = {
        TPutOp{.Key = "a", .Value = "new", .PrevKv = true},
        TPutOp{.Key = "c", .Value = ""},  // Extended puts may store an empty value.
        TDeleteOp{.Key = "b", .PrevKv = true},
        TRangeOp{.Key = "a", .RangeEnd = std::string("\0", 1)},
    }}, 7);
    ASSERT_TRUE(result.Succeeded);
    ASSERT_EQ(result.Results.size(), 4u);
    EXPECT_EQ(std::get<TPutResult>(result.Results[0]).PrevKv, Kv("a", "old", 1, 1, 1));
    EXPECT_FALSE(std::get<TPutResult>(result.Results[1]).PrevKv);
    EXPECT_EQ(std::get<TDeleteResult>(result.Results[2]).Deleted, 1u);
    EXPECT_EQ(std::get<TDeleteResult>(result.Results[2]).PrevKvs, std::vector{Kv("b", "gone", 2, 2, 1)});
    EXPECT_EQ(std::get<TRangeResult>(result.Results[3]).Kvs,
              (std::vector{Kv("a", "new", 1, 7, 2), Kv("c", "", 7, 7, 1)}));
    EXPECT_EQ(Range(kv, {.Key = "a", .RangeEnd = "z"}).Kvs,
              (std::vector{Kv("a", "new", 1, 7, 2), Kv("c", "", 7, 7, 1)}));
}

TEST(KvRevisions, ranges_follow_etcd_range_end_limit_and_count) {
    TKv kv;
    uint64_t index = 0;
    for (std::string key : {"a", "b/1", "b/2", "b/3", "c"}) Apply(kv, key, "v" + key, ++index);
    EXPECT_EQ(Keys(Range(kv, {.Key = "b/", .RangeEnd = "b0"})), (std::vector<std::string>{"b/1", "b/2", "b/3"}));
    EXPECT_EQ(Keys(Range(kv, {.Key = "b/2", .RangeEnd = std::string("\0", 1)})),
              (std::vector<std::string>{"b/2", "b/3", "c"}));
    EXPECT_EQ(Range(kv, {.Key = std::string("\0", 1), .RangeEnd = std::string("\0", 1)}).Count, 5u);
    EXPECT_TRUE(Range(kv, {.Key = "c", .RangeEnd = "a"}).Kvs.empty());
    EXPECT_TRUE(Range(kv, {.Key = "zz", .RangeEnd = "a"}).Kvs.empty());
    auto limited = Range(kv, {.Key = "b/", .RangeEnd = "b0", .Limit = 2});
    EXPECT_EQ(Keys(limited), (std::vector<std::string>{"b/1", "b/2"}));
    EXPECT_TRUE(limited.More);
    EXPECT_EQ(limited.Count, 3u);
    auto counted = Range(kv, {.Key = "b/", .RangeEnd = "b0", .CountOnly = true});
    EXPECT_TRUE(counted.Kvs.empty());
    EXPECT_EQ(counted.Count, 3u);
    auto keysOnly = Range(kv, {.Key = "a", .KeysOnly = true});
    ASSERT_EQ(keysOnly.Kvs.size(), 1u);
    EXPECT_EQ(keysOnly.Kvs[0], Kv("a", "", 1, 1, 1));
}

TEST(KvRevisions, ranges_at_other_revisions_are_refused) {
    TKv kv;
    Apply(kv, "a", "1", 4);
    EXPECT_EQ(Range(kv, {.Key = "a", .Revision = 4}).Kvs.size(), 1u);
    EXPECT_THROW(Range(kv, {.Key = "a", .Revision = 3}), TMessageError);
    EXPECT_THROW(Range(kv, {.Key = "a", .Revision = 5}), TMessageError);
}

// The store's revision is the index of the last entry that changed a key: a
// new leader's or a configuration entry (applied by moving LastAppliedIndex,
// as TRequestProcessor does), a lease grant, a delete of nothing or a txn
// that writes nothing leave it, as etcd's revision.
TEST(KvRevisions, the_revision_moves_only_when_keys_change) {
    TKv kv;
    Apply(kv, "a", "1", 1);
    Apply(kv, "b", "1", 2);
    EXPECT_EQ(kv.CurrentRevision(), 2u);
    kv.LastAppliedIndex = 3;  // A new leader's entry.
    EXPECT_EQ(kv.CurrentRevision(), 2u);
    EXPECT_EQ(Range(kv, {.Key = "a"}).Revision, 2u);
    EXPECT_EQ(Range(kv, {.Key = "a", .Revision = 2}).Kvs.size(), 1u);
    EXPECT_THROW(Range(kv, {.Key = "a", .Revision = 3}), TMessageError);  // A future revision.
    kv.ApplyLease({.Kind = EKind::LeaseGrant, .Id = 7, .Ttl = 10}, 4);
    kv.LastAppliedIndex = 4;
    EXPECT_EQ(kv.CurrentRevision(), 2u);
    EXPECT_EQ(Txn(kv, {.Success = {TDeleteOp{.Key = "absent"}}}, 5).Revision, 2u);
    EXPECT_EQ(Txn(kv, {.Compares = {CompareMod("a", 9)}, .Success = {TPutOp{.Key = "a", .Value = "x"}}}, 6).Revision,
              2u);
    EXPECT_EQ(kv.CurrentRevision(), 2u);
    // A put moves it, so does a delete; the txn result carries the new one.
    EXPECT_EQ(Txn(kv, {.Success = {TPutOp{.Key = "a", .Value = "2"}}}, 7).Revision, 7u);
    EXPECT_EQ(Txn(kv, {.Success = {TDeleteOp{.Key = "b"}}}, 8).Revision, 8u);
    EXPECT_EQ(kv.CurrentRevision(), 8u);
    kv.LastAppliedIndex = 9;

    // The last change deleted a key, so no record's mod revision tells the
    // revision: the image says it (MRKV0004) on every capture path.
    const auto bytes = kv.SaveSnapshot();
    EXPECT_EQ(bytes.substr(0, 8), "MRKV0004");
    EXPECT_EQ(kv.SnapshotSizeUpperBound().value(), bytes.size());
    struct TSink : ISnapshotSink {
        std::string Data;
        void Write(std::span<const char> part) override { Data.append(part.data(), part.size()); }
    } streamed;
    kv.WriteSnapshot(9, streamed);
    EXPECT_EQ(streamed.Data, bytes);
    TStreamingKv streaming;
    streaming.LoadSnapshot(bytes, 9);
    streaming.EnableRetainedSnapshotSources();
    auto frozen = streaming.OpenSnapshotSource(9);
    ASSERT_TRUE(frozen);
    std::string read(frozen->Size(), '\0');
    ASSERT_EQ(frozen->Read(0, std::span<char>(read.data(), read.size())), read.size());
    EXPECT_EQ(read, bytes);
    TKv restored;
    restored.LoadSnapshot(bytes, 9);
    EXPECT_EQ(restored.CurrentRevision(), 8u);
    EXPECT_EQ(Range(restored, {.Key = "a"}).Revision, 8u);
    EXPECT_EQ(Get(restored, "a"), Kv("a", "2", 1, 7, 2));
    EXPECT_FALSE(Get(restored, "b"));
    EXPECT_EQ(restored.Leases().size(), 1u);
    // An image that claims a revision below a record's, or past its index, is refused.
    auto corrupt = bytes;
    const auto revisionAt = corrupt.size() - 16 - 16;  // Before the lease count and one lease.
    corrupt[revisionAt] = 6;
    EXPECT_ANY_THROW(TKv().LoadSnapshot(corrupt, 9));
    EXPECT_ANY_THROW(TKv().LoadSnapshot(bytes, 7));

    // Once a put is the newest change the older encoding serves, and its
    // newest mod revision is the revision on restore.
    Apply(restored, "c", "1", 10);
    const auto plain = restored.SaveSnapshot();
    EXPECT_EQ(plain.substr(0, 8), "MRKV0003");
    TKv again;
    again.LoadSnapshot(plain, 10);
    EXPECT_EQ(again.CurrentRevision(), 10u);
}

TEST(KvRevisions, the_key_hash_covers_every_field_and_survives_a_snapshot) {
    TKv kv;
    EXPECT_EQ(kv.HashKeys(), TKv().HashKeys());
    Apply(kv, "a", "1", 1);
    Apply(kv, "b", "2", 2);
    const auto hash = kv.HashKeys();
    TKv restored;
    restored.LoadSnapshot(kv.SaveSnapshot(), 2);
    EXPECT_EQ(restored.HashKeys(), hash);

    // The same keys and values written at other indexes: other revisions.
    TKv later;
    Apply(later, "a", "1", 1);
    Apply(later, "b", "2", 3);
    EXPECT_NE(later.HashKeys(), hash);
    // Another value, another version, a lease, a split between key and value.
    TKv other;
    Apply(other, "a", "1", 1);
    Apply(other, "b", "3", 2);
    EXPECT_NE(other.HashKeys(), hash);
    // An ignore_value put: the same value at mod revision 3 as a plain write
    // at 3 would give, but with create revision 2 and version 2, not 3 and 1.
    TKv bumped;
    Apply(bumped, "a", "1", 1);
    Apply(bumped, "b", "2", 2);
    EXPECT_EQ(bumped.HashKeys(), hash);
    Txn(bumped, {.Success = {TPutOp{.Key = "b", .IgnoreValue = true}}}, 3);
    TKv rewritten;
    Apply(rewritten, "a", "1", 1);
    Apply(rewritten, "b", "2", 3);
    EXPECT_NE(bumped.HashKeys(), rewritten.HashKeys());
    // A lease alone changes it.
    TKv leased, plain;
    for (auto* store : {&leased, &plain}) {
        store->ApplyLease({.Kind = EKind::LeaseGrant, .Id = 7, .Ttl = 10}, 1);
        store->LastAppliedIndex = 1;
    }
    Txn(leased, {.Success = {TPutOp{.Key = "a", .Value = "1", .Lease = 7}}}, 2);
    Txn(plain, {.Success = {TPutOp{.Key = "a", .Value = "1"}}}, 2);
    EXPECT_NE(leased.HashKeys(), plain.HashKeys());
    TKv split1, split2;
    Apply(split1, "ab", "c", 1);
    Apply(split2, "a", "bc", 1);
    EXPECT_NE(split1.HashKeys(), split2.HashKeys());
}

TEST(KvRevisions, a_rejected_txn_changes_nothing_and_consumes_its_index) {
    TKv kv;
    Apply(kv, "a", "1", 1);
    const auto before = kv.SaveSnapshot();
    uint32_t error = 0;
    std::string reason;
    // The first put would apply, but the second needs a key that is missing.
    Txn(kv, {.Success = {TPutOp{.Key = "a", .Value = "2"}, TPutOp{.Key = "missing", .IgnoreValue = true}}}, 2,
        &error, &reason);
    EXPECT_EQ(error, TCommandResponse::ApplicationRejected);
    EXPECT_EQ(reason, "etcdserver: key not found");
    EXPECT_EQ(kv.LastAppliedIndex, 2u);
    TKv expected;
    expected.LoadSnapshot(before, 1);
    EXPECT_EQ(Get(kv, "a"), Get(expected, "a"));
    EXPECT_EQ(Range(kv, {.Key = std::string("\0", 1), .RangeEnd = std::string("\0", 1)}).Count, 1u);
}

TEST(KvRevisions, ignore_value_keeps_the_value_and_bumps_the_version) {
    TKv kv;
    Apply(kv, "a", "keep", 1);
    ASSERT_TRUE(Txn(kv, {.Success = {TPutOp{.Key = "a", .IgnoreValue = true}}}, 2).Succeeded);
    EXPECT_EQ(Get(kv, "a"), Kv("a", "keep", 1, 2, 2));
}

TEST(KvRevisions, invalid_txns_are_refused_before_they_reach_the_log) {
    TKv kv;
    const auto refused = [&](TTxn txn) {
        EXPECT_THROW(MakeTxnRequest(txn), TMessageError);
        // A request built without the client-side check is refused by Validate too.
        auto request = NewHoldedMessage<TCommandRequest>(sizeof(TCommandRequest) + EncodeTxnPayload(txn).size());
        request->Flags = TCommandRequest::EWrite;
        const auto payload = EncodeTxnPayload(txn);
        memcpy(request->Data, payload.data(), payload.size());
        EXPECT_THROW(kv.Validate(request), TMessageError);
    };
    refused({.Success = {TPutOp{.Key = "a", .Value = "1"}, TPutOp{.Key = "a", .Value = "2"}}});
    refused({.Success = {TPutOp{.Key = "p/a", .Value = "1"}, TDeleteOp{.Key = "p/", .RangeEnd = "p0"}}});
    refused({.Success = {TPutOp{.Key = "", .Value = "1"}}});
    refused({.Success = {TPutOp{.Key = "a", .Value = std::string(MaxValueBytes + 1, 'x')}}});
    refused({.Success = {TPutOp{.Key = "a", .Value = "1", .Lease = uint64_t(-1)}}});
    TTxn many;
    for (size_t i = 0; i <= MaxTxnOps; ++i) many.Success.push_back(TPutOp{.Key = "k" + std::to_string(i)});
    refused(many);
    // The same key in different branches is fine.
    EXPECT_NO_THROW(MakeTxnRequest({.Success = {TPutOp{.Key = "a"}}, .Failure = {TPutOp{.Key = "a"}}}));
}

TEST(KvRevisions, encodings_round_trip_and_reject_truncation) {
    TTxn txn{.Compares = {{.Target = ECompareTarget::Value, .Result = ECompareResult::Less, .Key = "k",
                           .RangeEnd = "l", .Value = std::string("v\0", 2)},
                          CompareMod("m", 9)},
             .Success = {TPutOp{.Key = "k", .Value = "v", .PrevKv = true},
                         TDeleteOp{.Key = "d", .RangeEnd = "e", .PrevKv = true}},
             .Failure = {TRangeOp{.Key = "r", .RangeEnd = "s", .Limit = 3, .KeysOnly = true}}};
    const auto payload = EncodeTxnPayload(txn);
    ASSERT_TRUE(IsExtendedWrite(payload));
    ASSERT_FALSE(IsExtendedRead(payload));
    const auto decoded = DecodeTxnPayload(payload);
    EXPECT_EQ(EncodeTxnPayload(decoded), payload);
    for (size_t size = 0; size < payload.size(); ++size)
        EXPECT_ANY_THROW(DecodeTxnPayload(payload.substr(0, size))) << size;
    EXPECT_THROW(DecodeTxnPayload(payload + "x"), TMessageError);

    TTxnResult result{.Succeeded = true, .Results = {
        TRangeResult{.Kvs = {Kv("a", "1", 1, 2, 3)}, .More = true, .Count = 4},
        TPutResult{.PrevKv = Kv("b", "", 5, 6, 7)},
        TDeleteResult{.Deleted = 2, .PrevKvs = {Kv("c", "x", 1, 1, 1)}}}, .Revision = 9};
    const auto data = EncodeTxnResult(result);
    EXPECT_EQ(EncodeTxnResult(DecodeTxnResult(data)), data);
    EXPECT_EQ(DecodeTxnResult(data).Revision, 9u);
    // Without its last 8 bytes, the revision, it is what an older node sends.
    for (size_t size = 0; size < data.size(); ++size) {
        if (size == data.size() - 8) EXPECT_EQ(DecodeTxnResult(data.substr(0, size)).Revision, 0u);
        else EXPECT_ANY_THROW(DecodeTxnResult(data.substr(0, size))) << size;
    }
}

namespace {
TOp Nested(TTxn txn) { return TTxnOp{std::make_shared<const TTxn>(std::move(txn))}; }

const TTxnResult& NestedResult(const TOpResult& item) { return *std::get<TTxnOpResult>(item).Result; }

// Patroni's update_leader: keep the key if it is ours under the old lease,
// otherwise move it to the new lease if it is still ours, otherwise create it.
TTxn UpdateLeader(const std::string& name, uint64_t oldLease, uint64_t newLease) {
    const auto value = [&](ECompareResult result) {
        return TCompare{.Target = ECompareTarget::Value, .Result = result, .Key = "leader", .Value = name};
    };
    return {
        .Compares = {value(ECompareResult::Equal),
                     {.Target = ECompareTarget::Lease, .Result = ECompareResult::Equal, .Key = "leader",
                      .Number = oldLease}},
        .Success = {TRangeOp{.Key = "leader"}},
        .Failure = {Nested({
            .Compares = {value(ECompareResult::Equal)},
            .Success = {TPutOp{.Key = "leader", .Value = name, .Lease = newLease}},
            .Failure = {Nested({
                .Compares = {{.Target = ECompareTarget::Create, .Result = ECompareResult::Equal, .Key = "leader"}},
                .Success = {TPutOp{.Key = "leader", .Value = name, .Lease = newLease}}})}})}};
}
}

TEST(KvRevisions, nested_txns_choose_branches_on_what_earlier_operations_did) {
    TKv kv;
    kv.ApplyLease({.Kind = EKind::LeaseGrant, .Id = 1, .Ttl = 10}, 1);
    kv.ApplyLease({.Kind = EKind::LeaseGrant, .Id = 2, .Ttl = 10}, 2);
    Txn(kv, {.Success = {TPutOp{.Key = "leader", .Value = "a", .Lease = 1}}}, 3);

    // Ours under the old lease: the outer success branch.
    auto kept = Txn(kv, UpdateLeader("a", 1, 2), 4);
    ASSERT_TRUE(kept.Succeeded);
    ASSERT_EQ(std::get<TRangeResult>(kept.Results.at(0)).Kvs.at(0).Lease, 1u);

    // Ours under another lease: the nested txn moves it to the new lease.
    auto moved = Txn(kv, UpdateLeader("a", 7, 2), 5);
    ASSERT_FALSE(moved.Succeeded);
    const auto& inner = NestedResult(moved.Results.at(0));
    ASSERT_TRUE(inner.Succeeded);
    ASSERT_TRUE(std::holds_alternative<TPutResult>(inner.Results.at(0)));
    auto leader = Get(kv, "leader");
    ASSERT_EQ(leader->Lease, 2u);
    ASSERT_EQ(leader->ModRevision, 5u);

    // The key is gone: two levels down it is created.
    Txn(kv, {.Success = {TDeleteOp{.Key = "leader"}}}, 6);
    auto created = Txn(kv, UpdateLeader("a", 2, 2), 7);
    ASSERT_FALSE(created.Succeeded);
    ASSERT_FALSE(NestedResult(created.Results.at(0)).Succeeded);
    ASSERT_TRUE(NestedResult(NestedResult(created.Results.at(0)).Results.at(0)).Succeeded);
    ASSERT_EQ(Get(kv, "leader")->CreateRevision, 7u);
    ASSERT_EQ(kv.Leases().at(2).Keys.count("leader"), 1u);

    // Someone else's: nothing happens.
    Txn(kv, {.Success = {TPutOp{.Key = "leader", .Value = "b"}}}, 8);
    auto refused = Txn(kv, UpdateLeader("a", 2, 2), 9);
    ASSERT_FALSE(NestedResult(NestedResult(refused.Results.at(0)).Results.at(0)).Succeeded);
    ASSERT_EQ(Get(kv, "leader")->Value, "b");

    // A nested txn sees the outer branch's earlier writes, and its writes
    // share the outer revision.
    auto chained = Txn(kv, {.Success = {
        TPutOp{.Key = "x", .Value = "1"},
        Nested({.Compares = {{.Target = ECompareTarget::Value, .Key = "x", .Value = "1"}},
                .Success = {TPutOp{.Key = "y", .Value = "2"}, TRangeOp{.Key = "x"}}})}}, 10);
    const auto& seen = NestedResult(chained.Results.at(1));
    ASSERT_TRUE(seen.Succeeded);
    ASSERT_EQ(std::get<TRangeResult>(seen.Results.at(1)).Kvs.at(0).ModRevision, 10u);
    ASSERT_EQ(Get(kv, "y")->ModRevision, 10u);
}

TEST(KvRevisions, a_failing_nested_operation_rejects_the_whole_txn) {
    TKv kv;
    Apply(kv, "a", "1", 1);
    uint32_t error = 0;
    std::string reason;
    Txn(kv, {.Success = {TPutOp{.Key = "a", .Value = "2"},
                         Nested({.Success = {TPutOp{.Key = "b", .Value = "x", .Lease = 99}}})}}, 2, &error, &reason);
    ASSERT_EQ(error, TCommandResponse::ApplicationRejected);
    ASSERT_EQ(reason, "etcdserver: requested lease not found");
    ASSERT_EQ(Get(kv, "a")->Value, "1");
    ASSERT_FALSE(Get(kv, "b"));
}

TEST(KvRevisions, nested_txn_checks_follow_etcd) {
    const auto refused = [](const TTxn& txn) { EXPECT_THROW(MakeTxnRequest(txn), TMessageError); };
    const auto allowed = [](const TTxn& txn) { EXPECT_NO_THROW(MakeTxnRequest(txn)); };
    // A key put by the branch and by a nested txn in it.
    refused({.Success = {TPutOp{.Key = "a"}, Nested({.Success = {TPutOp{.Key = "a"}}})}});
    refused({.Success = {TPutOp{.Key = "a"}, Nested({.Failure = {TPutOp{.Key = "a"}}})}});
    // Two nested txns putting one key.
    refused({.Success = {Nested({.Success = {TPutOp{.Key = "a"}}}), Nested({.Success = {TPutOp{.Key = "a"}}})}});
    // A nested put inside the branch's delete, and a put inside a nested delete.
    refused({.Success = {TDeleteOp{.Key = "p/", .RangeEnd = "p0"}, Nested({.Success = {TPutOp{.Key = "p/x"}}})}});
    refused({.Success = {TPutOp{.Key = "p/x"}, Nested({.Failure = {TDeleteOp{.Key = "p/", .RangeEnd = "p0"}}})}});
    // Both branches of one nested txn may put a key: only one runs.
    allowed({.Success = {Nested({.Success = {TPutOp{.Key = "a"}}, .Failure = {TPutOp{.Key = "a"}}})}});
    // Checks reach nested operations.
    refused({.Success = {Nested({.Success = {TPutOp{.Key = ""}}})}});
    refused({.Success = {Nested({.Compares = {{.Key = ""}}})}});
    TTxn many;
    for (size_t i = 0; i <= MaxTxnOps; ++i) many.Success.push_back(TPutOp{.Key = "k" + std::to_string(i)});
    refused({.Success = {Nested(many)}});
    // MaxTxnDepth levels in all.
    TTxn deep{.Success = {TPutOp{.Key = "a"}}};
    for (size_t level = 1; level < MaxTxnDepth; ++level) deep = {.Success = {Nested(deep)}};
    allowed(deep);
    const TTxn tooDeep{.Success = {Nested(deep)}};
    refused(tooDeep);
    // Decoding refuses it too, before checks or recursion go further.
    EXPECT_THROW(DecodeTxnPayload(EncodeTxnPayload(tooDeep)), TMessageError);
    EXPECT_NO_THROW(DecodeTxnPayload(EncodeTxnPayload(deep)));
}

TEST(KvRevisions, nested_txn_encodings_round_trip_and_reject_truncation) {
    const TTxn txn{.Compares = {CompareMod("m", 3)},
                   .Success = {TPutOp{.Key = "k", .Value = "v"},
                               Nested({.Compares = {CompareMod("n", 4)},
                                       .Success = {TDeleteOp{.Key = "d"}},
                                       .Failure = {Nested({.Success = {TRangeOp{.Key = "r"}}})}})},
                   .Failure = {Nested({})}};
    const auto payload = EncodeTxnPayload(txn);
    EXPECT_EQ(EncodeTxnPayload(DecodeTxnPayload(payload)), payload);
    for (size_t size = 0; size < payload.size(); ++size)
        EXPECT_ANY_THROW(DecodeTxnPayload(payload.substr(0, size))) << size;

    auto innermost = std::make_shared<const TTxnResult>(TTxnResult{.Succeeded = true,
        .Results = {TRangeResult{.Kvs = {Kv("r", "1", 1, 1, 1)}, .Count = 1}}});
    const TTxnResult result{.Results = {TPutResult{}, TTxnOpResult{std::make_shared<const TTxnResult>(
        TTxnResult{.Results = {TTxnOpResult{innermost}, TDeleteResult{.Deleted = 1}}})}}};
    const auto data = EncodeTxnResult(result);
    EXPECT_EQ(EncodeTxnResult(DecodeTxnResult(data)), data);
    // Without its last 8 bytes, the revision, it is what an older node sends.
    for (size_t size = 0; size < data.size(); ++size) {
        if (size == data.size() - 8) EXPECT_EQ(DecodeTxnResult(data.substr(0, size)).Revision, 0u);
        else EXPECT_ANY_THROW(DecodeTxnResult(data.substr(0, size))) << size;
    }
}

TEST(KvRevisions, snapshots_keep_revisions_in_every_capture_and_install_path) {
    TStreamingKv kv;
    Apply(kv, "a", "1", 1);
    Apply(kv, "a", "2", 2);
    ASSERT_TRUE(Txn(kv, {.Success = {TPutOp{.Key = "b", .Value = ""}}}, 3).Succeeded);
    const auto bytes = kv.SaveSnapshot();
    ASSERT_EQ(bytes.substr(0, 8), "MRKV0002");
    ASSERT_EQ(kv.SnapshotSizeUpperBound().value(), bytes.size());

    struct TSink : ISnapshotSink {
        std::string Data;
        void Write(std::span<const char> bytes) override { Data.append(bytes.data(), bytes.size()); }
    } streamed;
    kv.WriteSnapshot(3, streamed);
    EXPECT_EQ(streamed.Data, bytes);

    kv.EnableRetainedSnapshotSources();
    auto frozen = kv.OpenSnapshotSource(3);
    ASSERT_TRUE(frozen);
    std::string read(frozen->Size(), '\0');
    for (size_t offset = 0; offset < read.size();) {
        const auto count = frozen->Read(offset, std::span<char>(read.data() + offset, std::min<size_t>(7, read.size() - offset)));
        ASSERT_GT(count, 0u);
        offset += count;
    }
    EXPECT_EQ(read, bytes);

    const auto check = [](TKv& restored) {
        EXPECT_EQ(Get(restored, "a"), Kv("a", "2", 1, 2, 2));
        EXPECT_EQ(Get(restored, "b"), Kv("b", "", 3, 3, 1));
        EXPECT_EQ(restored.LastAppliedIndex, 3u);
    };
    TKv loaded;
    loaded.LoadSnapshot(bytes, 3);
    check(loaded);
    TStreamingKv installed;
    struct TSource : TSnapshotDataSource {
        std::string Bytes;
        uint64_t Size() const override { return Bytes.size(); }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            const auto count = std::min<size_t>(destination.size(), Bytes.size() - offset);
            memcpy(destination.data(), Bytes.data() + offset, count);
            return count;
        }
    } source;
    source.Bytes = bytes;
    installed.PrepareSnapshotInstallation(source, 3)->Install();
    check(installed);
    // A revision past the image's index is invalid.
    TKv early;
    EXPECT_ANY_THROW(early.LoadSnapshot(bytes, 2));
}

TEST(KvRevisions, legacy_snapshots_load_with_the_image_index_as_revisions) {
    std::string legacy = "MRKV0001";
    NSnapshotCodec::Put(legacy, 1, 8);
    NSnapshotCodec::Put(legacy, 1, 4);
    NSnapshotCodec::Put(legacy, 3, 4);
    NSnapshotCodec::Append(legacy, "k");
    NSnapshotCodec::Append(legacy, "old");
    TKv kv;
    kv.LoadSnapshot(legacy, 12);
    EXPECT_EQ(Get(kv, "k"), Kv("k", "old", 12, 12, 1));
    Apply(kv, "k", "new", 13);
    EXPECT_EQ(Get(kv, "k"), Kv("k", "new", 12, 13, 2));
}
