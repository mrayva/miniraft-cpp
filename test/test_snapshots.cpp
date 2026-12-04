#include <miniraft/snapshot.h>
#include <miniraft/snapshot_codec.h>
#include <miniraft/raft.h>
#include <miniraft/durable.h>
#include <miniraft/persist.h>
#include "durable_snapshot_fixture.h"
#include "../examples/kv.h"
#include "../examples/kv_messages.h"
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <iterator>
#include <utility>
#ifdef __linux__
#include <sys/wait.h>
#include <unistd.h>
#endif
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
extern "C" {
#include <cmocka.h>
}

namespace {
template<class F> void Reject(F action) {
    bool rejected = false;
    try { action(); } catch (const std::exception&) { rejected = true; }
    assert_true(rejected);
}
struct TSink : INode { void Send(TMessageHolder<TMessage>) override {} void Drain() override {} };
TMessageHolder<TWriteKv> Command(const std::string& key, const std::string& value) {
    auto command = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + key.size() + value.size());
    command->Flags = TCommandRequest::EWrite;
    command->KeySize = key.size();
    command->ValSize = value.size();
    memcpy(command->TKvEntry::Data, key.data(), key.size());
    memcpy(command->TKvEntry::Data + key.size(), value.data(), value.size());
    return command;
}
std::string Read(TKv& kv, const std::string& key) {
    auto command = NewHoldedMessage<TReadKv>(sizeof(TReadKv) + key.size());
    command->KeySize = key.size();
    memcpy(command->Data, key.data(), key.size());
    auto reply = kv.Read(command, kv.LastAppliedIndex).Cast<TCommandResponse>();
    return std::string(reply->Data, reply->Len - sizeof(TCommandResponse));
}
void Apply(TKv& kv, const std::string& key, const std::string& value, uint64_t index) {
    kv.Write(kv.Prepare(Command(key, value)), index);
}
TSnapshot Sample() { return {2, 1, {1, 2, 3}, std::string("a\0b", 3)}; }
void test_snapshot_heap_bytes_include_retained_string_capacity(void**) {
    auto snapshot = Sample();
    snapshot.Data.reserve(1024);
    assert_int_equal(snapshot.HeapBytes(), snapshot.Data.capacity());
    assert_true(snapshot.HeapBytes() > snapshot.DataSize());
}

void test_raft_binds_custom_snapshot_budget_to_effective_process_root(void**) {
    auto snapshotBudget = std::make_shared<TSnapshotInstallBudget>();
    TRaft::TLogLimits limits;
    limits.SnapshotInstallBudget = snapshotBudget;
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1,
        TNodeDict{}, std::vector<uint32_t>{}, limits);

    assert_true(raft->ProcessMemoryBudget() == TProcessMemoryBudget::DefaultProcessBudget());
    assert_true(snapshotBudget->ProcessMemoryBudget() == raft->ProcessMemoryBudget());

    auto otherRoot = std::make_shared<TProcessMemoryBudget>();
    auto boundSnapshotBudget = std::make_shared<TSnapshotInstallBudget>(
        TSnapshotInstallBudget::DefaultMaxBytes, otherRoot);
    limits.SnapshotInstallBudget = boundSnapshotBudget;
    limits.ProcessMemoryBudget = TProcessMemoryBudget::DefaultProcessBudget();
    bool rejected = false;
    try {
        (void)TRaft(std::make_shared<TState>(), 1, TNodeDict{},
            std::vector<uint32_t>{}, limits);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    assert_true(rejected);
}
TSnapshot JointSample() {
    auto snapshot = Sample();
    snapshot.JointVoters = {3, 4, 5};
    snapshot.ConfigurationIndex = 1; snapshot.ConfigurationTerm = 1;
    return snapshot;
}
void FixChecksum(std::string& bytes) {
    bytes.resize(bytes.size() - 4);
    NSnapshotCodec::Put(bytes, NSnapshotCodec::Checksum(bytes), 4);
}
void test_crc32_ieee_golden_vector_and_incremental_updates(void**) {
    constexpr uint32_t expected = UINT32_C(0xcbf43926);
    assert_true(NSnapshotCodec::Checksum("123456789") == expected);
    NSnapshotCodec::TChecksum incremental;
    incremental.Update("1234");
    incremental.Update("56789");
    assert_true(incremental.Finish() == expected);
}
// The slicing-by-8 update matches the byte-wise table loop for every
// length, buffer alignment and split into updates, including lengths that
// leave a tail of fewer than eight bytes.
void test_crc32_slicing_matches_bytewise(void**) {
    const auto bytewise = [](uint32_t state, const uint8_t* bytes, size_t size) {
        for (size_t i = 0; i < size; ++i)
            state = (state >> 8) ^ NSnapshotCodec::Crc32Table[(state ^ bytes[i]) & 0xffu];
        return state;
    };
    std::vector<uint8_t> data(4096 + 16);
    uint64_t seed = 0x9e3779b97f4a7c15ull;
    for (auto& byte : data) {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
        byte = uint8_t(seed);
    }
    for (size_t offset = 0; offset < 8; ++offset)
        for (size_t length = 0; length <= 64; ++length) {
            NSnapshotCodec::TChecksum sliced;
            sliced.Update(data.data() + offset, length);
            assert_int_equal(sliced.State, bytewise(UINT32_MAX, data.data() + offset, length));
        }
    for (int round = 0; round < 200; ++round) {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
        const size_t offset = seed % 16;
        const size_t length = (seed >> 8) % 4096;
        const size_t split = length ? (seed >> 24) % (length + 1) : 0;
        NSnapshotCodec::TChecksum sliced;
        sliced.Update(data.data() + offset, split);
        sliced.Update(data.data() + offset + split, length - split);
        assert_int_equal(sliced.State, bytewise(UINT32_MAX, data.data() + offset, length));
    }
}
struct TFiles {
    std::filesystem::path Directory;
    std::string Name;
    TFiles() {
        static unsigned next = 0;
        Directory = std::filesystem::temp_directory_path() / ("miniraft-snapshot-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" + std::to_string(next++));
        assert_true(std::filesystem::create_directory(Directory));
        Name = (Directory / "raft").string();
    }
    ~TFiles() { std::error_code ignored; std::filesystem::remove_all(Directory, ignored); }
    std::string Image() const { return Name + ".snapshot.1"; }
};
void test_snapshot_codec_roundtrip_and_all_byte_corruption(void**) {
    const auto original = Sample();
    const auto encoded = EncodeSnapshot(original);
    assert_true(DecodeSnapshot(encoded) == original);
    auto ownedBytes = encoded;
    assert_true(DecodeSnapshotOwned(std::move(ownedBytes)) == original);
    assert_true(ownedBytes.empty());
    for (size_t i = 0; i < encoded.size(); ++i) {
        auto damaged = encoded;
        damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(encoded).substr(0, i)); });
    }
}
void test_snapshot_encoding_ranges_match_complete_wire_image(void**) {
    auto stable = Sample();
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 1;
    stable.ConfigurationTerm = 1;
    for (const auto& snapshot : {Sample(), JointSample(), stable}) {
        const auto expected = EncodeSnapshot(snapshot);
        const auto encoding = PrepareSnapshotEncoding(snapshot);
        assert_true(SnapshotEncodingSize(*encoding) == expected.size());
        std::string streamed(expected.size(), '\0');
        for (size_t offset = 0; offset < streamed.size(); offset += 7) {
            const auto count = std::min<size_t>(7, streamed.size() - offset);
            CopySnapshotEncodingRange(snapshot, *encoding, offset, streamed.data() + offset, count);
        }
        assert_true(streamed == expected);
        Reject([&] {
            CopySnapshotEncodingRange(snapshot, *encoding, expected.size(), streamed.data(), 1);
        });
    }
}
struct TManifestPayloadSource final : TSnapshotDataSource {
    std::string Bytes;
    size_t MaxReadBytes;
    TManifestPayloadSource(std::string bytes, size_t maxReadBytes = SIZE_MAX)
        : Bytes(std::move(bytes)), MaxReadBytes(maxReadBytes) { }
    uint64_t Size() const override { return Bytes.size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes.size() || destination.empty()) return 0;
        const auto count = std::min({destination.size(), MaxReadBytes, Bytes.size() - size_t(offset)});
        memcpy(destination.data(), Bytes.data() + size_t(offset), count);
        return count;
    }
};
void test_snapshot_transfer_manifest_separates_metadata_and_payload(void**) {
    auto stable = Sample();
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 1;
    stable.ConfigurationTerm = 1;
    for (auto snapshot : {Sample(), JointSample(), stable}) {
        const auto payload = snapshot.Data;
        snapshot.Data.clear();
        snapshot.DataSource = std::make_shared<TManifestPayloadSource>(payload, 2);

        const auto completeImage = EncodeSnapshot(snapshot);
        const auto manifest = PrepareSnapshotTransferManifest(snapshot);
        assert_int_equal(manifest.Version, TSnapshotTransferManifest::CurrentVersion);
        assert_int_equal(manifest.PayloadBytes, payload.size());
        assert_true(manifest.Metadata.size() + manifest.PayloadBytes + 4 == completeImage.size());
        assert_true(manifest.Metadata == completeImage.substr(0,
            completeImage.size() - payload.size() - 4));

        auto restored = DecodeSnapshotTransferManifest(manifest, snapshot.DataSource);
        assert_true(restored.Data.empty());
        assert_non_null(restored.DataSource.get());
        assert_true(restored == snapshot);
        assert_true(EncodeSnapshot(restored) == completeImage);

        auto damagedManifest = manifest;
        damagedManifest.Metadata[0] ^= 1;
        Reject([&] { DecodeSnapshotTransferManifest(damagedManifest, snapshot.DataSource); });

        auto damagedPayload = std::make_shared<TManifestPayloadSource>(payload, 1);
        damagedPayload->Bytes[0] ^= 1;
        Reject([&] { DecodeSnapshotTransferManifest(manifest, damagedPayload); });
        Reject([&] { DecodeSnapshotTransferManifest(manifest, {}); });

        auto badLength = manifest;
        --badLength.PayloadBytes;
        Reject([&] { DecodeSnapshotTransferManifest(badLength, snapshot.DataSource); });

        auto badVersion = manifest;
        ++badVersion.Version;
        Reject([&] { DecodeSnapshotTransferManifest(badVersion, snapshot.DataSource); });
    }

    auto emptyPayload = Sample();
    emptyPayload.Data.clear();
    const auto emptyManifest = PrepareSnapshotTransferManifest(emptyPayload);
    auto restoredEmpty = DecodeSnapshotTransferManifest(emptyManifest, {});
    assert_int_equal(restoredEmpty.DataSize(), 0);
    assert_true(restoredEmpty == emptyPayload);
}
void test_joint_snapshot_codec_roundtrip_and_corruption(void**) {
    auto fixed = EncodeSnapshot(Sample());
    // Golden v1 image, including the original CRC and embedded NUL byte.
    const std::string hex = "4d5246545330303102000000000000000100000000000000030000000300000000000000010000000200000003000000610062e0c541c6";
    std::string golden;
    for (size_t i = 0; i < hex.size(); i += 2) golden.push_back(char(std::stoul(hex.substr(i, 2), nullptr, 16)));
    assert_true(fixed == golden);
    assert_true(DecodeSnapshot(golden) == Sample());
    assert_false(DecodeSnapshot(fixed).IsJoint());
    const auto original = JointSample();
    const auto encoded = EncodeSnapshot(original);
    assert_true(encoded.substr(0, 8) == "MRFTS002");
    assert_true(DecodeSnapshot(encoded) == original);
    for (size_t i = 0; i < encoded.size(); ++i) {
        auto damaged = encoded; damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(encoded).substr(0, i)); });
    }
}
void test_history_snapshot_without_lineage_roundtrips(void**) {
    // Found by fuzz_snapshot_decode: a stable image with one configuration
    // transition but all-zero lineage. Every history format carries the
    // lineage fields; the encoder once left them out when the lineage was
    // empty, so its own output failed to decode.
    const std::string hex = "4d52465453303036140000000000000004000000000000000100000002000000"
        "0000000008000000000000000400000000000000000000000000000000000000000000000000000000000000"
        "0000000000000000000000000100000001000000020000000000000002000000000000000600000000000000"
        "0300000000000000080000000000000004000000000000000200000001000000010000000200000001000000"
        "323100000000";
    std::string image;
    for (size_t i = 0; i < hex.size(); i += 2) image.push_back(char(std::stoul(hex.substr(i, 2), nullptr, 16)));
    FixChecksum(image);
    const auto snapshot = DecodeSnapshot(image);
    assert_int_equal(snapshot.ConfigurationTransitions.size(), 1);
    assert_false(snapshot.HasConfigurationLineage());
    const auto encoded = EncodeSnapshot(snapshot);
    assert_true(encoded.substr(0, 8) == "MRFTS006");
    assert_true(DecodeSnapshot(encoded) == snapshot);
}
void test_stable_configuration_snapshot_codec_and_runtime_guards(void**) {
    auto snapshot = Sample(); snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 1; snapshot.ConfigurationTerm = 1;
    const auto encoded = EncodeSnapshot(snapshot);
    assert_true(encoded.substr(0, 8) == "MRFTS003");
    assert_true(DecodeSnapshot(encoded) == snapshot); assert_false(snapshot.IsJoint());
    for (size_t i = 0; i < encoded.size(); ++i) {
        auto damaged = encoded; damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(encoded).substr(0, i)); });
    }
    for (int mode = 0; mode < 6; ++mode) {
        auto bad = snapshot;
        if (mode == 0) bad.ConfigurationIndex = 0;
        if (mode == 1) bad.ConfigurationIndex = 3;
        if (mode == 2) bad.ConfigurationTerm = 0;
        if (mode == 3) bad.ConfigurationTerm = 2;
        if (mode == 4) { bad.Term = 2; bad.ConfigurationIndex = 2; bad.ConfigurationTerm = 1; }
        if (mode == 5) bad.JointVoters = {3, 4};
        Reject([&] { EncodeSnapshot(bad); });
    }
    for (size_t offset : {size_t(36), size_t(44)}) {
        auto damaged = encoded;
        for (size_t i = offset; i < offset + 8; ++i) damaged[i] = char(0xff);
        FixChecksum(damaged); Reject([&] { DecodeSnapshot(damaged); });
    }
    auto memory = std::make_shared<TState>();
    Reject([&] { memory->InstallSnapshot(snapshot); });
    memory->Snapshot = std::make_shared<const TSnapshot>(snapshot);
    Reject([&] { TRaft unsupported(memory, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    assert_true(memory->GetBoundVoters().empty());
    auto bound = std::make_shared<TState>();
    bound->BindVoters(snapshot.Voters);
    bound->InstallSnapshot(snapshot);
    TRaft recovered(bound, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    assert_int_equal(recovered.GetVolatileState()->CommitIndex, snapshot.Index);
    auto changedBinding = std::make_shared<TState>();
    changedBinding->BindVoters({1, 2, 4});
    changedBinding->CurrentTerm = snapshot.Term;
    changedBinding->Snapshot = std::make_shared<const TSnapshot>(snapshot);
    changedBinding->SnapshotIndex = changedBinding->LastLogIndex = snapshot.Index;
    changedBinding->SnapshotTerm = changedBinding->LastLogTerm = snapshot.Term;
    Reject([&] { TRaft invalid(changedBinding, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    assert_true(changedBinding->GetBoundVoters() == std::vector<uint32_t>({1, 2, 4}));
#ifdef __linux__
    TFiles files;
    { TSnapshotStore store(files.Name, 1); store.Save(snapshot); assert_true(store.Load().value() == snapshot); }
    { TDurableState state(files.Name, 1); Reject([&] { state.InstallSnapshot(snapshot); }); }
#endif
}
void test_transition_lineage_snapshot_codecs_and_stable_identity_guard(void**) {
    auto joint = JointSample();
    joint.PreviousVoters = joint.Voters;
    joint.PreviousJointIndex = joint.ConfigurationIndex;
    joint.PreviousJointTerm = joint.ConfigurationTerm;
    const auto jointBytes = EncodeSnapshot(joint);
    assert_true(jointBytes.substr(0, 8) == "MRFTS005");
    assert_true(DecodeSnapshot(jointBytes) == joint);
    for (size_t i = 0; i < jointBytes.size(); ++i) {
        auto damaged = jointBytes; damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(jointBytes).substr(0, i)); });
    }

    auto damagedJoint = jointBytes;
    damagedJoint[124] = 4; // Keep the prior voter list valid but different from the old set.
    FixChecksum(damagedJoint);
    Reject([&] { DecodeSnapshot(damagedJoint); });

    auto stable = Sample();
    stable.Voters = {1};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 2;
    stable.ConfigurationTerm = 1;
    stable.PreviousVoters = {1, 2, 3};
    stable.PreviousJointIndex = 1;
    stable.PreviousJointTerm = 1;
    const auto stableBytes = EncodeSnapshot(stable);
    assert_true(stableBytes.substr(0, 8) == "MRFTS004");
    assert_true(DecodeSnapshot(stableBytes) == stable);
    for (size_t i = 0; i < stableBytes.size(); ++i) {
        auto damaged = stableBytes; damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(stableBytes).substr(0, i)); });
    }

    auto chained = Sample();
    chained.Index = 7; chained.Term = 3; chained.Voters = {4}; chained.Data = "chain";
    chained.StableConfiguration = true;
    chained.ConfigurationIndex = 6; chained.ConfigurationTerm = 3;
    chained.PreviousVoters = {2, 3, 4};
    chained.PreviousConfigurationIndex = 3; chained.PreviousConfigurationTerm = 2;
    chained.PreviousJointIndex = 5; chained.PreviousJointTerm = 3;
    chained.ConfigurationTransitions = {
        {{1, 2, 3}, {2, 3, 4}, 0, 0, 2, 2, 3, 2},
        {{2, 3, 4}, {4}, 3, 2, 5, 3, 6, 3},
    };
    const auto chainedBytes = EncodeSnapshot(chained);
    assert_true(chainedBytes.substr(0, 8) == "MRFTS006");
    assert_true(DecodeSnapshot(chainedBytes) == chained);
    auto brokenChain = chainedBytes;
    brokenChain[188] = 2; // Second transition no longer follows the first stable identity.
    FixChecksum(brokenChain);
    Reject([&] { DecodeSnapshot(brokenChain); });

    auto differentLineage = stable;
    differentLineage.PreviousVoters = {2, 3, 4};
    Reject([&] { PreserveStableSnapshotIdentity(&stable, differentLineage); });

    auto oldStable = Sample();
    oldStable.StableConfiguration = true;
    oldStable.ConfigurationIndex = 1;
    oldStable.ConfigurationTerm = 1;
    Reject([&] { PreserveStableSnapshotIdentity(&oldStable, stable); });
}
void test_joint_snapshot_metadata_rejects_invalid_boundaries_and_voters(void**) {
    for (int mode = 0; mode < 10; ++mode) {
        auto bad = JointSample();
        if (mode == 0) bad.JointVoters.clear();
        if (mode == 1) bad.JointVoters = {0, 1};
        if (mode == 2) bad.JointVoters = {1, 1};
        if (mode == 3) bad.JointVoters = {2, 1};
        if (mode == 4) bad.JointVoters.resize(TSnapshot::MaxVoters + 1, 1);
        if (mode == 5) bad.ConfigurationIndex = 0;
        if (mode == 6) bad.ConfigurationIndex = bad.Index + 1;
        if (mode == 7) bad.ConfigurationTerm = 0;
        if (mode == 8) bad.ConfigurationTerm = bad.Term + 1;
        if (mode == 9) { bad.Term = 2; bad.ConfigurationIndex = bad.Index; bad.ConfigurationTerm = 1; }
        Reject([&] { EncodeSnapshot(bad); });
    }
    for (size_t offset : {size_t(36), size_t(44), size_t(52)}) {
        auto damaged = EncodeSnapshot(JointSample());
        const auto width = offset == 52 ? 4 : 8;
        for (size_t i = offset; i < offset + width; ++i) damaged[i] = char(0xff);
        FixChecksum(damaged); Reject([&] { DecodeSnapshot(damaged); });
    }
    auto empty = EncodeSnapshot(JointSample());
    for (size_t i = 36; i < 56; ++i) empty[i] = 0;
    FixChecksum(empty); Reject([&] { DecodeSnapshot(empty); });
    auto mismatch = EncodeSnapshot(JointSample());
    mismatch[16] = 2; // snapshot term
    mismatch[36] = 2; // configuration index equals the snapshot index
    FixChecksum(mismatch); Reject([&] { DecodeSnapshot(mismatch); });
}
void test_joint_snapshot_requires_matching_runtime_history_and_binding(void**) {
    auto snapshot = JointSample();
    auto state = std::make_shared<TState>();
    state->Append(NewHoldedMessage<TLogEntry>()); state->Append(NewHoldedMessage<TLogEntry>());
    const auto before = static_cast<TStateFields>(*state);
    Reject([&] { state->InstallSnapshot(snapshot); });
    assert_true(static_cast<TStateFields>(*state) == before);
    TRaft raft(state, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    TKv app;
    Reject([&] { RestoreSnapshot(snapshot, raft, app); });
    assert_int_equal(app.LastAppliedIndex, 0);
    auto recovered = std::make_shared<TState>();
    recovered->Snapshot = std::make_shared<const TSnapshot>(snapshot);
    Reject([&] { TRaft unsupported(recovered, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    assert_true(recovered->GetBoundVoters().empty());
}
void test_startup_rejects_inconsistent_snapshot_boundaries_before_binding(void**) {
    for (int mode = 0; mode < 11; ++mode) {
        auto state = std::make_shared<TState>(); state->CurrentTerm = 2;
        state->SnapshotIndex = state->LastLogIndex = 5;
        state->SnapshotTerm = state->LastLogTerm = 2;
        TSnapshot image{5, 2, {1, 2}, "opaque"};
        if (mode == 1) image.Index = 4;
        if (mode == 2) image.Term = 1;
        if (mode == 3) state->LastLogTerm = 1;
        if (mode == 4) state->CurrentTerm = 1;
        if (mode == 5) image.Voters = {1, 1};
        if (mode == 6 || mode == 7) {
            state->SnapshotIndex = state->LastLogIndex = 0;
            state->SnapshotTerm = mode == 6 ? 2 : 0; state->LastLogTerm = 0;
        }
        if (mode == 8) image.Voters = {1, 3};
        if (mode != 0 && mode != 6) state->Snapshot = std::make_shared<TSnapshot>(image);
        if (mode == 9 || mode == 10) {
            auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = mode == 9 ? 1 : 3;
            state->Log.push_back(std::move(entry));
            ++state->LastLogIndex;
            state->LastLogTerm = mode == 9 ? 1 : 3;
        }
        const auto before = static_cast<TStateFields>(*state);
        Reject([&] { TRaft invalid(state, 1, {{2, std::make_shared<TSink>()}}); });
        assert_true(static_cast<TStateFields>(*state) == before);
        assert_true(state->GetBoundVoters().empty());
    }
    auto valid = std::make_shared<TState>(); valid->CurrentTerm = 2;
    valid->SnapshotIndex = valid->LastLogIndex = 5; valid->SnapshotTerm = valid->LastLogTerm = 2;
    valid->Snapshot = std::make_shared<TSnapshot>(TSnapshot{5, 2, {1, 2}, "opaque"});
    TRaft raft(valid, 1, {{2, std::make_shared<TSink>()}});
    assert_int_equal(raft.GetVolatileState()->CommitIndex, 5);
    assert_true(valid->GetBoundVoters() == std::vector<uint32_t>({1, 2}));
    auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 2; valid->Append(entry);
    TRaft withSuffix(valid, 1, {{2, std::make_shared<TSink>()}});
    assert_int_equal(withSuffix.GetVolatileState()->CommitIndex, 5);
}
void test_startup_rejects_invalid_compacted_suffix_terms(void**) {
    for (int mode = 0; mode < 4; ++mode) {
        auto state = std::make_shared<TState>(); state->CurrentTerm = 3;
        state->SnapshotIndex = state->LastLogIndex = 5; state->SnapshotTerm = state->LastLogTerm = 2;
        state->Snapshot = std::make_shared<TSnapshot>(TSnapshot{5, 2, {1, 2}, "opaque"});
        auto first = NewHoldedMessage<TLogEntry>(); first->Term = mode == 0 ? 1 : mode == 2 ? 0 : mode == 3 ? 4 : 2;
        auto last = NewHoldedMessage<TLogEntry>(); last->Term = mode == 1 ? 3 : 2;
        state->Log.push_back(std::move(first));
        state->Log.push_back(std::move(last));
        state->LastLogIndex += 2;
        state->LastLogTerm = state->Log.back()->Term;
        if (mode == 1) state->LastLogTerm = 2; // in range but differs from the actual last entry
        const auto before = static_cast<TStateFields>(*state);
        Reject([&] { TRaft invalid(state, 1, {{2, std::make_shared<TSink>()}}); });
        assert_true(static_cast<TStateFields>(*state) == before); assert_true(state->GetBoundVoters().empty());
    }
    auto valid = std::make_shared<TState>(); valid->CurrentTerm = 3;
    valid->SnapshotIndex = valid->LastLogIndex = 5; valid->SnapshotTerm = valid->LastLogTerm = 2;
    valid->Snapshot = std::make_shared<TSnapshot>(TSnapshot{5, 2, {1, 2}, "opaque"});
    for (uint64_t term : {2, 2, 3}) { auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = term; valid->Append(entry); }
    TRaft raft(valid, 1, {{2, std::make_shared<TSink>()}});
    assert_int_equal(raft.GetVolatileState()->CommitIndex, 5);
}
void test_snapshot_metadata_and_declared_lengths_are_bounded(void**) {
    auto snapshot = Sample();
    for (uint64_t index : {uint64_t(0), UINT64_MAX}) {
        auto bad = snapshot; bad.Index = index;
        Reject([&] { EncodeSnapshot(bad); });
    }
    for (auto voters : {std::vector<uint32_t>{}, std::vector<uint32_t>{0, 1},
         std::vector<uint32_t>{1, 1}, std::vector<uint32_t>{2, 1}}) {
        auto bad = snapshot; bad.Voters = voters;
        Reject([&] { EncodeSnapshot(bad); });
    }
    auto bad = snapshot; bad.Term = 0;
    Reject([&] { EncodeSnapshot(bad); });
    for (size_t offset : {size_t(0), size_t(8), size_t(16), size_t(24), size_t(28)}) {
        auto damaged = EncodeSnapshot(snapshot);
        for (size_t i = offset; i < offset + (offset == 24 ? 4 : 8); ++i) damaged[i] = char(0xff);
        FixChecksum(damaged); // Exercise semantic validation, not just CRC rejection.
        if (offset == 16) {
            // Terms are full-width; UINT64_MAX is valid in the codec.
            assert_true(DecodeSnapshot(damaged).Term == UINT64_MAX);
        } else Reject([&] { DecodeSnapshot(damaged); });
    }
}
void test_kv_snapshot_is_canonical_and_binary_safe(void**) {
    TKv a, b;
    const std::string binary("a\0z", 3);
    Apply(a, "z", "last", 1); Apply(a, "a", binary, 2); Apply(a, "gone", "remove", 3); Apply(a, "gone", {}, 4);
    Apply(b, "a", binary, 1); Apply(b, "z", "last", 2);
    assert_true(a.SaveSnapshot() == b.SaveSnapshot());
    TKv restored;
    restored.LoadSnapshot(a.SaveSnapshot(), 4);
    assert_int_equal(restored.LastAppliedIndex, 4);
    assert_true(Read(restored, "a") == binary);
    assert_true(Read(restored, "z") == "last");
    assert_true(Read(restored, "gone").empty());
}
void test_kv_invalid_snapshot_preserves_existing_state_and_progress(void**) {
    TKv source, target;
    Apply(source, "a", "one", 1); Apply(source, "b", "two", 2);
    Apply(target, "old", "preserved", 1);
    const auto bytes = source.SaveSnapshot();
    for (size_t size = 0; size < bytes.size(); ++size) {
        Reject([&] { target.LoadSnapshot(std::string_view(bytes).substr(0, size), 2); });
        assert_true(Read(target, "old") == "preserved");
        assert_int_equal(target.LastAppliedIndex, 1);
    }
    auto trailing = bytes + "x";
    Reject([&] { target.LoadSnapshot(trailing, 2); });
    auto duplicate = bytes;
    duplicate[36] = 'a'; // second record's key; duplicate canonical key must fail
    Reject([&] { target.LoadSnapshot(duplicate, 2); });
    std::string oversized = "MRKV0001";
    NSnapshotCodec::Put(oversized, 1, 8);
    NSnapshotCodec::Put(oversized, 1, 4);
    NSnapshotCodec::Put(oversized, uint64_t(UINT16_MAX) + 1, 4);
    NSnapshotCodec::Append(oversized, "a");
    NSnapshotCodec::Append(oversized, std::string(size_t(UINT16_MAX) + 1, 'x'));
    Reject([&] { target.LoadSnapshot(oversized, 2); });
    assert_true(Read(target, "old") == "preserved");
    assert_int_equal(target.LastAppliedIndex, 1);
}
// Capture accepts limits up to the format maximum, but above
// MaxStreamedBytes only with a staging directory to write the image to.
void test_capture_limit_above_streamed_maximum_requires_staging(void**) {
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, {});
    TKv kv;
    auto entry = kv.Prepare(Command("a", "one"));
    state->Append(entry);
    kv.Write(entry, 1);
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 1;
    char directoryTemplate[] = "/tmp/miniraft-capture-limit-XXXXXX";
    assert_non_null(mkdtemp(directoryTemplate));
    const std::string staging = directoryTemplate;
    auto rejectsWith = [&](uint64_t limit, std::string_view directory, std::string_view reason) {
        try {
            CaptureSnapshot(raft, kv, std::make_shared<TSnapshotInstallBudget>(),
                std::make_shared<TSnapshotInstallBudget>(), directory, limit);
        } catch (const std::invalid_argument& error) {
            if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
            fail_msg("unexpected rejection: %s", error.what());
        }
        fail_msg("capture limit %llu accepted", (unsigned long long)limit);
    };
    rejectsWith(0, staging, "positive");
    rejectsWith(TSnapshot::MaxLargeBytes + 1, staging, "format maximum");
    rejectsWith(TSnapshot::MaxStreamedBytes + 1, "", "requires a staging directory");
    for (const uint64_t limit : {uint64_t(TSnapshot::MaxStreamedBytes), TSnapshot::MaxLargeBytes}) {
        const auto snapshot = CaptureSnapshot(raft, kv, std::make_shared<TSnapshotInstallBudget>(),
            std::make_shared<TSnapshotInstallBudget>(), limit > TSnapshot::MaxStreamedBytes ? staging : "",
            limit);
        assert_int_equal(snapshot.Index, 1);
    }
    std::filesystem::remove_all(staging);
}
void test_capture_requires_committed_applied_progress(void**) {
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, {});
    TKv kv;
    Reject([&] { CaptureSnapshot(raft, kv); });
    auto entry = kv.Prepare(Command("a", "one"));
    state->Append(entry);
    kv.Write(entry, 1);
    Reject([&] { CaptureSnapshot(raft, kv); });
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 1;
    const auto snapshot = CaptureSnapshot(raft, kv);
    assert_int_equal(snapshot.Index, 1);
    assert_int_equal(snapshot.Term, 1);
    assert_true(snapshot.Voters == std::vector<uint32_t>{1});
}
struct TRangeSnapshotSource : ISnapshotSource {
    std::string Bytes;
    mutable size_t ReadCalls = 0;
    mutable size_t MaxReadBytes = 0;
    mutable size_t MaxReturnBytes = 16 * 1024;
    explicit TRangeSnapshotSource(std::string bytes) : Bytes(std::move(bytes)) { }
    uint64_t Size() const override { return Bytes.size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset > Bytes.size() || destination.size() > Bytes.size() - size_t(offset))
            throw std::out_of_range("Snapshot source read outside its image");
        const auto count = std::min(destination.size(), MaxReturnBytes);
        if (!count) return 0;
        memcpy(destination.data(), Bytes.data() + size_t(offset), count);
        ++ReadCalls;
        MaxReadBytes = std::max(MaxReadBytes, destination.size());
        return count;
    }
};
struct TRangeSnapshotApplication : TKv, IStreamingSnapshotRsm {
    std::shared_ptr<const TRangeSnapshotSource> Source;
    std::optional<uint64_t> Bound;
    mutable size_t OpenCalls = 0;
    mutable size_t SaveCalls = 0;
    explicit TRangeSnapshotApplication(std::string bytes)
        : Source(std::make_shared<TRangeSnapshotSource>(std::move(bytes))), Bound(Source->Size()) { }
    std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t index) const override {
        if (index != LastAppliedIndex) throw std::logic_error("Snapshot source index mismatch");
        ++OpenCalls;
        return Source;
    }
    std::optional<uint64_t> SnapshotSizeUpperBound() const override { return Bound; }
    std::string SaveSnapshot() const override {
        ++SaveCalls;
        throw std::logic_error("Range-readable capture must not call SaveSnapshot");
    }
};
void test_capture_reads_immutable_snapshot_source_in_bounded_ranges(void**) {
    const std::string applicationImage(2 * 64 * 1024 + 17, 's');
    TRangeSnapshotApplication application(applicationImage);
    application.LastAppliedIndex = 1;

    auto state = std::make_shared<TState>();
    state->CurrentTerm = 1;
    auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 1;
    state->Append(entry);
    TRaft raft(state, 1, TNodeDict{});
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 1;

    const auto snapshot = CaptureSnapshot(raft, application);
    assert_int_equal(snapshot.Index, 1);
    assert_true(snapshot.Data.empty());
    assert_true(bool(snapshot.DataSource));
    assert_int_equal(snapshot.DataSize(), applicationImage.size());
    assert_int_equal(application.SaveCalls, 0);
    assert_int_equal(application.OpenCalls, 1);
    assert_int_equal(application.Source->ReadCalls, 9);

    std::string materialized(applicationImage.size(), '\0');
    for (size_t offset = 0; offset < materialized.size();) {
        const auto count = std::min<size_t>(64 * 1024, materialized.size() - offset);
        size_t copied = 0;
        while (copied < count) {
            const auto read = snapshot.ReadDataRange(offset + copied,
                std::span<char>(materialized.data() + offset + copied, count - copied));
            assert_true(read > 0 && read <= count - copied);
            copied += read;
        }
        offset += count;
    }
    assert_true(materialized == applicationImage);
    assert_int_equal(application.Source->ReadCalls, 18);
    assert_true(application.Source->MaxReadBytes <= 64 * 1024);

    const auto readsBeforeBoundViolation = application.Source->ReadCalls;
    application.Bound = application.Source->Size() - 1;
    Reject([&] { CaptureSnapshot(raft, application); });
    assert_int_equal(application.OpenCalls, 2);
    assert_int_equal(application.Source->ReadCalls, readsBeforeBoundViolation);

    application.Bound = application.Source->Size();
    application.Source->MaxReturnBytes = 0;
    Reject([&] { CaptureSnapshot(raft, application); });
    assert_int_equal(application.OpenCalls, 3);
}
void test_restore_rejects_mismatched_log_configuration_and_used_application(void**) {
    auto state = std::make_shared<TState>();
    TKv source;
    auto entry = source.Prepare(Command("a", "one"));
    state->Append(entry); source.Write(entry, 1);
    TRaft raft(state, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 1;
    auto snapshot = CaptureSnapshot(raft, source);
    for (int mode = 0; mode < 4; ++mode) {
        auto bad = snapshot;
        if (mode == 0) bad.Index = 2;
        if (mode == 1) bad.Term = 2;
        if (mode == 2) bad.Voters = {1, 2};
        if (mode == 3) bad.Data = "invalid KV data";
        TKv restored;
        Reject([&] { RestoreSnapshot(bad, raft, restored); });
        assert_int_equal(restored.LastAppliedIndex, 0);
        assert_true(Read(restored, "a").empty());
    }
    TKv restored;
    RestoreSnapshot(snapshot, raft, restored);
    Reject([&] { RestoreSnapshot(snapshot, raft, restored); });
    assert_true(Read(restored, "a") == "one");
}
void test_restore_rejects_checkpoint_with_conflicting_stable_identity(void**) {
    const std::vector<uint32_t> voters{1, 2, 3};
    auto state = std::make_shared<TState>();
    state->BindVoters(voters);
    TSnapshot authoritative{2, 1, voters, "authoritative"};
    authoritative.StableConfiguration = true;
    authoritative.ConfigurationIndex = 1;
    authoritative.ConfigurationTerm = 1;
    state->InstallSnapshot(authoritative);
    state->CurrentTerm = 2;
    auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 2;
    state->Append(entry);
    TRaft raft(state, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 3;

    TKv source; Apply(source, "a", "checkpoint value", 3);
    TSnapshot checkpoint{3, 2, voters, source.SaveSnapshot()};
    checkpoint.StableConfiguration = true;
    for (int mode = 0; mode < 2; ++mode) {
        auto conflicting = checkpoint;
        if (mode == 0) conflicting.ConfigurationIndex = 2;
        else conflicting.ConfigurationTerm = 2;
        TKv rejected;
        Reject([&] { RestoreSnapshot(conflicting, raft, rejected); });
        assert_int_equal(rejected.LastAppliedIndex, 0);
        assert_true(Read(rejected, "a").empty());
    }

    // Legacy checkpoints contain no identity; the local trusted identity is
    // still enough to accept their application image at a matching boundary.
    checkpoint.StableConfiguration = false;
    checkpoint.ConfigurationIndex = checkpoint.ConfigurationTerm = 0;
    TKv legacy;
    RestoreSnapshot(checkpoint, raft, legacy);
    assert_int_equal(legacy.LastAppliedIndex, 3);
    assert_true(Read(legacy, "a") == "checkpoint value");
}
void test_startup_restores_stale_application_from_durable_snapshot_boundary(void**) {
    auto state = std::make_shared<TState>();
    TKv source; Apply(source, "snapshot", "committed", 2);
    TSnapshot snapshot{2, 1, {1}, source.SaveSnapshot()};
    state->InstallSnapshot(snapshot);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});

    auto stale = std::make_shared<TKv>(); Apply(*stale, "stale", "must be replaced", 1);
    assert_int_equal(stale->LastAppliedIndex, 1);
    TRequestProcessor processor(raft, stale, {});
    assert_int_equal(stale->LastAppliedIndex, 2);
    assert_true(Read(*stale, "snapshot") == "committed");
    assert_true(Read(*stale, "stale").empty());
    assert_int_equal(raft->GetVolatileState()->CommitIndex, 2);
}
void CheckStableSnapshotIdentityContinuity(IState& state) {
    const std::vector<uint32_t> voters{1, 2, 3};
    state.BindVoters(voters);
    TSnapshot stable{2, 1, voters, "stable image"};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 1;
    stable.ConfigurationTerm = 1;
    state.InstallSnapshot(stable);

    TSnapshot legacy{3, 1, voters, "legacy refresh"};
    state.InstallSnapshot(legacy);
    auto preserved = legacy;
    preserved.StableConfiguration = true;
    preserved.ConfigurationIndex = stable.ConfigurationIndex;
    preserved.ConfigurationTerm = stable.ConfigurationTerm;
    assert_true(*state.GetSnapshot() == preserved);

    auto conflicting = TSnapshot{4, 1, voters, "conflicting stable image"};
    conflicting.StableConfiguration = true;
    conflicting.ConfigurationIndex = 2;
    conflicting.ConfigurationTerm = 1;
    const auto before = static_cast<TStateFields>(state);
    Reject([&] { state.InstallSnapshot(conflicting); });
    assert_true(static_cast<TStateFields>(state) == before);
    assert_true(*state.GetSnapshot() == preserved);
}
TSnapshot CheckConfigurationSnapshotTransitionContinuity(IState& state) {
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> active{2, 3, 4};
    const std::vector<uint32_t> next{3, 4, 5};
    state.BindVoters(original);

    TSnapshot stable{2, 1, active, "stable before transition"};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 1; stable.ConfigurationTerm = 1;
    state.InstallSnapshot(stable);

    // Neither a legacy refresh nor a stable image with the same identity may
    // silently restore the original or any other voter list.
    TSnapshot legacyWithOriginal{3, 1, original, "legacy stale membership"};
    Reject([&] { state.InstallSnapshot(legacyWithOriginal); });
    auto stableWithConflict = stable; stableWithConflict.Index = 3;
    stableWithConflict.Voters = original;
    Reject([&] { state.InstallSnapshot(stableWithConflict); });
    assert_true(*state.GetSnapshot() == stable);

    TSnapshot legacy{3, 1, active, "legacy refresh"};
    state.InstallSnapshot(legacy);
    stable.Index = legacy.Index; stable.Data = legacy.Data;
    assert_true(*state.GetSnapshot() == stable);

    state.CurrentTerm = 2; state.Commit();
    TSnapshot wrongJoint{4, 2, original, "wrong old set"};
    wrongJoint.JointVoters = next;
    wrongJoint.ConfigurationIndex = 4; wrongJoint.ConfigurationTerm = 2;
    Reject([&] { state.InstallSnapshot(wrongJoint); });
    TSnapshot staleJoint{4, 2, active, "configuration predates stable snapshot"};
    staleJoint.JointVoters = next;
    staleJoint.ConfigurationIndex = 3; staleJoint.ConfigurationTerm = 1;
    Reject([&] { state.InstallSnapshot(staleJoint); });
    assert_true(*state.GetSnapshot() == stable);

    TSnapshot joint{4, 2, active, "joint transition"};
    joint.JointVoters = next;
    joint.ConfigurationIndex = 4; joint.ConfigurationTerm = 2;
    state.InstallSnapshot(joint);
    auto conflictingJoint = joint; conflictingJoint.Index = 5;
    conflictingJoint.JointVoters = {3, 5, 6};
    Reject([&] { state.InstallSnapshot(conflictingJoint); });

    TSnapshot legacyDowngrade{5, 2, active, "cannot erase joint phase"};
    Reject([&] { state.InstallSnapshot(legacyDowngrade); });
    TSnapshot wrongStable{5, 2, active, "wrong stable set"};
    wrongStable.StableConfiguration = true;
    wrongStable.ConfigurationIndex = 5; wrongStable.ConfigurationTerm = 2;
    Reject([&] { state.InstallSnapshot(wrongStable); });
    TSnapshot regressedStable{5, 2, next, "configuration term predates joint snapshot"};
    regressedStable.StableConfiguration = true;
    regressedStable.ConfigurationIndex = 5; regressedStable.ConfigurationTerm = 1;
    Reject([&] { state.InstallSnapshot(regressedStable); });

    TSnapshot final{5, 2, next, "stable after transition"};
    final.StableConfiguration = true;
    final.ConfigurationIndex = 5; final.ConfigurationTerm = 2;
    state.InstallSnapshot(final);

    auto conflictingFinal = final; conflictingFinal.Index = 6;
    conflictingFinal.Voters = {3, 4, 6};
    Reject([&] { state.InstallSnapshot(conflictingFinal); });
    assert_true(*state.GetSnapshot() == final);
    assert_true(state.GetBoundVoters() == original);
    return final;
}
void test_memory_snapshot_storage_preserves_stable_configuration_identity(void**) {
    TState state;
    CheckStableSnapshotIdentityContinuity(state);
}
void test_memory_snapshot_storage_checks_configuration_transition_continuity(void**) {
    TState state;
    CheckConfigurationSnapshotTransitionContinuity(state);
}
#ifdef __linux__
void test_durable_snapshot_storage_preserves_stable_configuration_identity(void**) {
    TFiles files;
    {
        TDurableState state(files.Name, 1);
        CheckStableSnapshotIdentityContinuity(state);
    }
    TDurableState recovered(files.Name, 1);
    auto snapshot = recovered.GetSnapshot();
    assert_true(snapshot && snapshot->StableConfiguration);
    assert_int_equal(snapshot->Index, 3);
    assert_int_equal(snapshot->ConfigurationIndex, 1);
    assert_int_equal(snapshot->ConfigurationTerm, 1);
    assert_true(snapshot->Data.empty());
    assert_true(bool(snapshot->DataSource));
    assert_int_equal(snapshot->DataSize(), std::string("legacy refresh").size());
    assert_true(snapshot->MaterializeData() == "legacy refresh");
}
void test_durable_snapshot_storage_checks_configuration_transition_continuity(void**) {
    TFiles files;
    const std::vector<uint32_t> original{1, 2, 3};
    TSnapshot final;
    {
        TDurableState state(files.Name, 1);
        final = CheckConfigurationSnapshotTransitionContinuity(state);
    }
    TDurableState recovered(files.Name, 1);
    assert_true(recovered.GetBoundVoters() == original);
    assert_true(recovered.GetSnapshot() && *recovered.GetSnapshot() == final);
}
void test_stable_configuration_snapshot_durable_runtime_recovery_and_compaction(void**) {
    TFiles files;
    TKv source; Apply(source, "a", "one", 1); Apply(source, "b", "two", 2);
    TSnapshot snapshot{2, 1, {1, 2, 3}, source.SaveSnapshot()};
    snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 1; snapshot.ConfigurationTerm = 1;
    {
        TDurableState state(files.Name, 1);
        state.BindVoters(snapshot.Voters);
        state.InstallSnapshot(snapshot);
    }
    TSnapshot compacted;
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        assert_true(state->GetBoundVoters() == snapshot.Voters);
        assert_true(*state->GetSnapshot() == snapshot);
        auto raft = std::make_shared<TRaft>(state, 1,
            TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
        auto app = std::make_shared<TKv>();
        TRequestProcessor processor(raft, app, {});
        assert_int_equal(app->LastAppliedIndex, 2);
        assert_true(Read(*app, "a") == "one"); assert_true(Read(*app, "b") == "two");

        auto entry = app->Prepare(Command("tail", "after recovery")); entry->Term = 1;
        state->Append(entry); app->Write(entry, 3);
        auto* volatileState = const_cast<TVolatileState*>(raft->GetVolatileState());
        volatileState->CommitIndex = 3;
        // Model a follower that received the all-voter configuration barrier;
        // only the new application tail is local.
        volatileState->CompactionSafeConfigurationIndex = snapshot.ConfigurationIndex;
        volatileState->CompactionSafeConfigurationTerm = state->CurrentTerm;
        compacted = raft->Compact();
        assert_true(compacted.StableConfiguration);
        assert_int_equal(compacted.ConfigurationIndex, snapshot.ConfigurationIndex);
        assert_int_equal(compacted.ConfigurationTerm, snapshot.ConfigurationTerm);
        assert_int_equal(compacted.Index, 3);
    }
    auto state = std::make_shared<TDurableState>(files.Name, 1);
    assert_true(*state->GetSnapshot() == compacted);
    auto raft = std::make_shared<TRaft>(state, 1,
        TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    auto app = std::make_shared<TKv>(); TRequestProcessor processor(raft, app, {});
    assert_int_equal(app->LastAppliedIndex, compacted.Index);
    assert_true(Read(*app, "a") == "one"); assert_true(Read(*app, "b") == "two");
    assert_true(Read(*app, "tail") == "after recovery");
}
void test_unbound_durable_configuration_snapshot_recovery_fails_closed(void**) {
    TFiles files; const auto path = files.Name + ".durable.1";
    {
        TDurableState state(files.Name, 1);
        state.InstallSnapshot(Sample());
    }
    std::ifstream input(path, std::ios::binary);
    std::string bytes(std::istreambuf_iterator<char>(input), {}); input.close();
    auto snapshot = Sample(); snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 1; snapshot.ConfigurationTerm = 1;
    const auto image = EncodeSnapshot(snapshot);
    RebindDurableSnapshotFixture(bytes, image);
    { std::ofstream output(path, std::ios::binary | std::ios::trunc);
      output.write(bytes.data(), bytes.size()); assert_true(bool(output)); }
    const auto snapshotPath = path + ".snapshot." + std::to_string(snapshot.Index) + "." +
        std::to_string(snapshot.Term);
    { std::ofstream output(snapshotPath, std::ios::binary | std::ios::trunc);
      output.write(image.data(), image.size()); assert_true(bool(output)); }
    const auto snapshotBytes = [&] {
        std::ifstream sidecar(snapshotPath, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(sidecar), {});
    }();
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        assert_true(state->HasUnboundRecoveredState());
        std::string reason;
        assert_false(state->CanBindVotersFromTrustedBaseline({1, 2, 3}, &reason));
        assert_false(state->CanBindVotersFromTrustedHistory({1, 2, 3}, 2, &reason));
        Reject([&] { TRaft raft(state, 1,
            TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    }
    std::ifstream after(path, std::ios::binary);
    assert_true(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
    std::ifstream sidecarAfter(snapshotPath, std::ios::binary);
    assert_true(std::string(std::istreambuf_iterator<char>(sidecarAfter), {}) == snapshotBytes);
}
void test_joint_snapshot_export_and_durable_roundtrip_but_runtime_rejects(void**) {
    TFiles files;
    { TSnapshotStore exportStore(files.Name, 1); exportStore.Save(JointSample());
      assert_true(exportStore.Load().value() == JointSample()); }
    const auto path = files.Name + ".durable.1";
    {
        TDurableState state(files.Name, 1);
        state.BindVoters(JointSample().Voters);
        state.InstallSnapshot(JointSample());
    }
    std::string bytes;
    {
        TDurableState state(files.Name, 1);
        assert_true(state.GetBoundVoters() == JointSample().Voters);
        assert_true(*state.GetSnapshot() == JointSample());
        const auto before = static_cast<TStateFields>(state);
        // Legacy snapshots still cannot change the original voter binding.
        TSnapshot mismatched{3, 1, {1, 2, 4}, "legacy changed voters"};
        std::ifstream input(path, std::ios::binary);
        bytes.assign(std::istreambuf_iterator<char>(input), {});
        Reject([&] { state.InstallSnapshot(mismatched); });
        assert_true(static_cast<TStateFields>(state) == before);
        std::ifstream unchanged(path, std::ios::binary);
        assert_true(std::string(std::istreambuf_iterator<char>(unchanged), {}) == bytes);
    }
    Reject([&] { TRaft raft(std::make_shared<TDurableState>(files.Name, 1), 1,
                           {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    std::ifstream after(path, std::ios::binary);
    assert_true(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
}
void test_streamed_snapshot_format_above_complete_image_limit_roundtrips(void**) {
    struct TConstantSource final : TSnapshotDataSource {
        uint64_t Bytes;
        explicit TConstantSource(uint64_t bytes) : Bytes(bytes) { }
        uint64_t Size() const override { return Bytes; }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            if (offset >= Bytes || destination.empty()) return 0;
            const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes - offset));
            memset(destination.data(), 's', count);
            return count;
        }
    };

    TSnapshot snapshot;
    snapshot.Index = 1;
    snapshot.Term = 1;
    snapshot.Voters = {1};
    snapshot.DataSource = std::make_shared<TConstantSource>(TSnapshot::MaxBytes + 1);
    const auto manifest = PrepareSnapshotTransferManifest(snapshot);
    assert_true(manifest.Metadata.substr(0, 8) == "MRFTS012");
    const auto totalBytes = manifest.Metadata.size() + manifest.PayloadBytes + 4;
    assert_true(totalBytes > TSnapshot::MaxBytes);
    assert_true(totalBytes <= TSnapshot::MaxStreamedBytes);
    auto transferred = DecodeSnapshotTransferManifest(manifest, snapshot.DataSource);
    assert_true(transferred.DataSize() == snapshot.DataSize());
    std::array<char, 1> byte{};
    assert_int_equal(transferred.ReadDataRange(0, byte), 1);
    assert_int_equal(byte[0], 's');
    assert_int_equal(transferred.ReadDataRange(transferred.DataSize() - 1, byte), 1);
    assert_int_equal(byte[0], 's');
    Reject([&] { EncodeSnapshot(snapshot); });

    TFiles files;
    TSnapshotStore store(files.Name, 1);
    store.Save(snapshot);
    auto loaded = store.Load();
    assert_true(loaded.has_value());
    assert_int_equal(loaded->Index, snapshot.Index);
    assert_true(loaded->DataSize() == snapshot.DataSize());
    assert_true(bool(loaded->DataSource));
    assert_int_equal(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
    assert_int_equal(byte[0], 's');
}
void test_snapshot_checksum_derives_from_payload_checksum(void**) {
    // Crc32Combine matches a CRC over the concatenation, at every split.
    std::string bytes;
    for (unsigned i = 0; i < 1000; ++i) bytes.push_back(char((i * 131u + 7u) ^ (i >> 3)));
    for (size_t split : {size_t(0), size_t(1), size_t(7), size_t(500), size_t(999), bytes.size()}) {
        const auto first = std::string_view(bytes).substr(0, split);
        const auto second = std::string_view(bytes).substr(split);
        assert_int_equal(NSnapshotCodec::Crc32Combine(NSnapshotCodec::Checksum(first),
            NSnapshotCodec::Checksum(second), second.size()), NSnapshotCodec::Checksum(bytes));
    }

    struct TCountingSource final : TSnapshotDataSource {
        std::string Bytes;
        mutable uint64_t Reads = 0;
        explicit TCountingSource(std::string bytes) : Bytes(std::move(bytes)) { }
        uint64_t Size() const override { return Bytes.size(); }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            ++Reads;
            if (offset >= Bytes.size() || destination.empty()) return 0;
            const auto count = std::min<size_t>(destination.size(), Bytes.size() - size_t(offset));
            memcpy(destination.data(), Bytes.data() + offset, count);
            return count;
        }
    };
    TSnapshot snapshot;
    snapshot.Index = 5;
    snapshot.Term = 2;
    snapshot.Voters = {1, 2, 3};
    std::string payload(200 * 1024, '\0');
    for (size_t i = 0; i < payload.size(); ++i) payload[i] = char(i * 2654435761u >> 13);
    auto source = std::make_shared<TCountingSource>(payload);
    snapshot.DataSource = source;
    const auto payloadChecksum = SnapshotPayloadChecksum(snapshot);
    assert_int_equal(payloadChecksum, NSnapshotCodec::Checksum(payload));
    const auto readsAfterPayload = source->Reads;
    assert_true(readsAfterPayload > 0);
    for (const auto& [transitions, history] : {std::pair{TSnapshot::MaxConfigurationTransitions, true},
            std::pair{TSnapshot::MaxLegacyConfigurationTransitions, true},
            std::pair{size_t(0), true}, std::pair{size_t(0), false}}) {
        const auto before = source->Reads;
        const auto derived = PrepareSnapshotEncoding(snapshot, transitions, history, payloadChecksum);
        assert_int_equal(source->Reads, before);
        const auto full = PrepareSnapshotEncoding(snapshot, transitions, history);
        assert_int_equal(PrepareSnapshotTransferManifest(snapshot, *derived).Checksum,
            PrepareSnapshotTransferManifest(snapshot, *full).Checksum);
        // The derived image decodes: its checksum covers metadata and payload.
        std::string image(size_t(SnapshotEncodingSize(*derived)), '\0');
        CopySnapshotEncodingRange(snapshot, *derived, 0, image.data(), image.size());
        const auto decoded = DecodeSnapshot(image);
        assert_true(decoded.Data == payload);
    }
}
void test_streamed_snapshot_hard_limit_includes_metadata_and_checksum(void**) {
    struct TCountingSource final : TSnapshotDataSource {
        uint64_t Bytes;
        mutable uint64_t Reads = 0;
        explicit TCountingSource(uint64_t bytes) : Bytes(bytes) { }
        uint64_t Size() const override { return Bytes; }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            ++Reads;
            if (offset >= Bytes || destination.empty()) return 0;
            const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes - offset));
            memset(destination.data(), 'm', count);
            return count;
        }
    };

    TSnapshot snapshot;
    snapshot.Index = 1;
    snapshot.Term = 1;
    snapshot.Voters = {1};
    const auto emptyManifest = PrepareSnapshotTransferManifest(snapshot);
    // The format's hard limit is TSnapshot::MaxLargeBytes; nodes admit less
    // (MaxStreamedBytes outside large-image mode). An image above the old
    // 256 MiB format limit round-trips.
    const auto streamedPayload = TSnapshot::MaxStreamedBytes - emptyManifest.Metadata.size() - 4;
    auto aboveStreamedSource = std::make_shared<TCountingSource>(streamedPayload + (1 << 20));
    snapshot.DataSource = aboveStreamedSource;
    const auto manifest = PrepareSnapshotTransferManifest(snapshot);
    assert_int_equal(manifest.Metadata.size() + manifest.PayloadBytes + 4,
        TSnapshot::MaxStreamedBytes + (1 << 20));
    assert_true(manifest.Metadata.substr(0, 8) == "MRFTS012");
    auto decoded = DecodeSnapshotTransferManifest(manifest, aboveStreamedSource);
    assert_true(decoded.DataSize() == streamedPayload + (1 << 20));
    assert_true(aboveStreamedSource->Reads > 0);

    // One byte past the hard limit, counting metadata and checksum, is
    // rejected before the source is read.
    const auto maxPayload = TSnapshot::MaxLargeBytes - emptyManifest.Metadata.size() - 4;
    auto tooLargeSource = std::make_shared<TCountingSource>(maxPayload + 1);
    snapshot.DataSource = tooLargeSource;
    Reject([&] { PrepareSnapshotTransferManifest(snapshot); });
    assert_int_equal(tooLargeSource->Reads, 0);

    auto oversizedManifest = manifest;
    oversizedManifest.PayloadBytes = maxPayload + 1;
    Reject([&] { DecodeSnapshotTransferManifest(oversizedManifest, tooLargeSource); });
    assert_int_equal(tooLargeSource->Reads, 0);
}
void test_disk_backends_recover_versioned_large_snapshots(void**) {
    struct TConstantSource final : TSnapshotDataSource {
        uint64_t Bytes;
        explicit TConstantSource(uint64_t bytes) : Bytes(bytes) { }
        uint64_t Size() const override { return Bytes; }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            if (offset >= Bytes || destination.empty()) return 0;
            const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes - offset));
            memset(destination.data(), 'd', count);
            return count;
        }
    };
    TSnapshot snapshot;
    snapshot.Index = 1;
    snapshot.Term = 1;
    snapshot.Voters = {1};
    std::array<char, 1> byte{};
    // Above MaxStreamedBytes only a large-image mode follower installs such
    // an image, but either backend must reopen it after a restart.
    for (const uint64_t payloadBytes : {uint64_t(TSnapshot::MaxBytes) + 1,
            uint64_t(TSnapshot::MaxStreamedBytes) + (1 << 20)}) {
        snapshot.DataSource = std::make_shared<TConstantSource>(payloadBytes);
        {
            TFiles files;
            {
                TDurableState state(files.Name, 1);
                state.InstallSnapshot(snapshot);
            }
            TDurableState recovered(files.Name, 1);
            const auto loaded = recovered.GetSnapshot();
            assert_true(bool(loaded && loaded->DataSource));
            assert_true(loaded->DataSize() == snapshot.DataSize());
            assert_int_equal(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
            assert_int_equal(byte[0], 'd');
        }
        {
            TFiles files;
            {
                TDiskState state(files.Name, 1);
                state.InstallSnapshot(snapshot);
            }
            TDiskState recovered(files.Name, 1);
            const auto loaded = recovered.GetSnapshot();
            assert_true(bool(loaded && loaded->DataSource));
            assert_true(loaded->DataSize() == snapshot.DataSize());
            assert_int_equal(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
            assert_int_equal(byte[0], 'd');
        }
    }
}
void test_snapshot_store_rejects_oversized_files_and_temp_symlinks(void**) {
    TFiles files;
    TSnapshotStore store(files.Name, 1);
    store.Save(Sample());
    const auto saved = store.Load();
    std::filesystem::create_symlink(files.Image(), files.Image() + ".tmp");
    Reject([&] { store.Save(Sample()); });
    assert_true(store.Load() == saved);
    std::filesystem::resize_file(files.Image(), TSnapshot::MaxStreamedBytes + 1);
    Reject([&] { store.Load(); });
    assert_true(std::filesystem::file_size(files.Image()) == TSnapshot::MaxStreamedBytes + 1);
}
void test_snapshot_store_roundtrip_lock_and_corrupt_recovery(void**) {
    TFiles files;
    std::optional<TSnapshot> loaded;
    {
        TSnapshotStore store(files.Name, 1);
        assert_false(store.Load().has_value());
        Reject([&] { TSnapshotStore second(files.Name, 1); });
        store.Save(Sample());
        loaded = store.Load();
        assert_true(loaded.has_value());
        assert_true(loaded->Data.empty());
        assert_true(bool(loaded->DataSource));
        assert_true(*loaded == Sample());
        store.Save(JointSample()); // Atomic replacement must not invalidate a loaded image.
        assert_true(loaded->MaterializeData() == Sample().Data);
    }
    assert_true(loaded->MaterializeData() == Sample().Data);
    std::ifstream input(files.Image(), std::ios::binary);
    std::string bytes(std::istreambuf_iterator<char>(input), {});
    input.close();
    bytes.back() ^= 1;
    { std::ofstream out(files.Image(), std::ios::binary); out.write(bytes.data(), bytes.size()); }
    TSnapshotStore store(files.Name, 1);
    Reject([&] { store.Load(); });
    std::ifstream after(files.Image(), std::ios::binary);
    assert_true(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
}
void test_snapshot_crash_at_each_publication_boundary(void**) {
    using TStage = TSnapshotStore::EStage;
    for (bool initial : {false, true}) for (auto stage : {TStage::TempCreated, TStage::Written,
         TStage::FileSynced, TStage::Renamed, TStage::DirectorySynced}) {
        TFiles files;
        if (!initial) { TSnapshotStore store(files.Name, 1); store.Save(Sample()); }
        auto updated = Sample(); updated.Index = 3; updated.Data = "new committed state";
        const auto child = fork();
        assert_true(child >= 0);
        if (child == 0) {
            try {
                TSnapshotStore store(files.Name, 1, [&](auto point) { if (point == stage) _exit(90); });
                store.Save(updated);
            } catch (...) { _exit(91); }
            _exit(92);
        }
        int status = 0;
        assert_int_equal(waitpid(child, &status, 0), child);
        assert_true(WIFEXITED(status)); assert_int_equal(WEXITSTATUS(status), 90);
        TSnapshotStore store(files.Name, 1);
        auto selected = store.Load();
        if (stage >= TStage::Renamed) assert_true(selected == std::optional<TSnapshot>{updated});
        else if (initial) assert_false(selected.has_value());
        else assert_true(selected == std::optional<TSnapshot>{Sample()});
    }
}
void test_snapshot_publication_error_preserves_old_checkpoint(void**) {
    TFiles files;
    { TSnapshotStore store(files.Name, 1); store.Save(Sample()); }
    TSnapshotStore store(files.Name, 1, [](auto stage) {
        if (stage == TSnapshotStore::EStage::Written) throw std::runtime_error("injected checkpoint failure");
    });
    auto updated = Sample(); updated.Index = 3;
    Reject([&] { store.Save(updated); });
    assert_true(store.Load() == std::optional<TSnapshot>{Sample()});
}
void test_durable_kv_restart_restores_checkpoint_and_replays_only_tail(void**) {
    struct TCountingKv : TKv {
        size_t Applied = 0;
        TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> entry, uint64_t index) override {
            ++Applied; return TKv::Write(entry, index);
        }
    };
    TFiles files;
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto kv = std::make_shared<TKv>();
        TRequestProcessor processor(raft, kv, {});
        auto now = ITimeSource::Time{};
        raft->ProcessTimeout(now);
        auto write = [&](const std::string& key, const std::string& value) {
            processor.OnCommandRequest(Command(key, value), {});
            now += std::chrono::milliseconds(500);
            raft->ProcessTimeout(now); processor.ProcessCommitted();
        };
        write("a", "one");
        { TSnapshotStore store(files.Name, 1); store.Save(CaptureSnapshot(*raft, *kv)); }
        write("b", "tail");
        assert_int_equal(state->LastLogIndex, 3);
    }
    auto state = std::make_shared<TDurableState>(files.Name, 1);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto kv = std::make_shared<TCountingKv>();
    TSnapshotStore store(files.Name, 1);
    auto snapshot = store.Load(); assert_true(snapshot.has_value());
    RestoreSnapshot(*snapshot, *raft, *kv);
    assert_true(Read(*kv, "a") == "one"); assert_true(Read(*kv, "b").empty());
    TRequestProcessor processor(raft, kv, {});
    processor.ProcessCommitted(); assert_int_equal(kv->Applied, 1);
    assert_true(Read(*kv, "b") == "tail");
    raft->ProcessTimeout(ITimeSource::Time{}); processor.ProcessCommitted();
    assert_int_equal(kv->Applied, 1);
    assert_true(Read(*kv, "a") == "one"); assert_true(Read(*kv, "b") == "tail");
    assert_int_equal(kv->LastAppliedIndex, 4);
    assert_int_equal(state->LastLogIndex, 4); // no compaction: every entry is retained
}
#endif
}
int main() {
    const CMUnitTest tests[] = {
        cmocka_unit_test(test_crc32_ieee_golden_vector_and_incremental_updates),
        cmocka_unit_test(test_crc32_slicing_matches_bytewise),
        cmocka_unit_test(test_snapshot_heap_bytes_include_retained_string_capacity),
        cmocka_unit_test(test_raft_binds_custom_snapshot_budget_to_effective_process_root),
        cmocka_unit_test(test_snapshot_codec_roundtrip_and_all_byte_corruption),
        cmocka_unit_test(test_snapshot_encoding_ranges_match_complete_wire_image),
        cmocka_unit_test(test_snapshot_transfer_manifest_separates_metadata_and_payload),
        cmocka_unit_test(test_joint_snapshot_codec_roundtrip_and_corruption),
        cmocka_unit_test(test_history_snapshot_without_lineage_roundtrips),
        cmocka_unit_test(test_stable_configuration_snapshot_codec_and_runtime_guards),
        cmocka_unit_test(test_transition_lineage_snapshot_codecs_and_stable_identity_guard),
        cmocka_unit_test(test_joint_snapshot_metadata_rejects_invalid_boundaries_and_voters),
        cmocka_unit_test(test_joint_snapshot_requires_matching_runtime_history_and_binding),
        cmocka_unit_test(test_startup_rejects_inconsistent_snapshot_boundaries_before_binding),
        cmocka_unit_test(test_startup_rejects_invalid_compacted_suffix_terms),
        cmocka_unit_test(test_snapshot_metadata_and_declared_lengths_are_bounded),
        cmocka_unit_test(test_kv_snapshot_is_canonical_and_binary_safe),
        cmocka_unit_test(test_kv_invalid_snapshot_preserves_existing_state_and_progress),
        cmocka_unit_test(test_capture_limit_above_streamed_maximum_requires_staging),
        cmocka_unit_test(test_capture_requires_committed_applied_progress),
        cmocka_unit_test(test_capture_reads_immutable_snapshot_source_in_bounded_ranges),
        cmocka_unit_test(test_restore_rejects_mismatched_log_configuration_and_used_application),
        cmocka_unit_test(test_restore_rejects_checkpoint_with_conflicting_stable_identity),
        cmocka_unit_test(test_startup_restores_stale_application_from_durable_snapshot_boundary),
        cmocka_unit_test(test_memory_snapshot_storage_preserves_stable_configuration_identity),
        cmocka_unit_test(test_memory_snapshot_storage_checks_configuration_transition_continuity),
#ifdef __linux__
        cmocka_unit_test(test_durable_snapshot_storage_preserves_stable_configuration_identity),
        cmocka_unit_test(test_durable_snapshot_storage_checks_configuration_transition_continuity),
        cmocka_unit_test(test_stable_configuration_snapshot_durable_runtime_recovery_and_compaction),
        cmocka_unit_test(test_unbound_durable_configuration_snapshot_recovery_fails_closed),
        cmocka_unit_test(test_joint_snapshot_export_and_durable_roundtrip_but_runtime_rejects),
        cmocka_unit_test(test_streamed_snapshot_format_above_complete_image_limit_roundtrips),
        cmocka_unit_test(test_snapshot_checksum_derives_from_payload_checksum),
        cmocka_unit_test(test_streamed_snapshot_hard_limit_includes_metadata_and_checksum),
        cmocka_unit_test(test_disk_backends_recover_versioned_large_snapshots),
        cmocka_unit_test(test_snapshot_store_rejects_oversized_files_and_temp_symlinks),
        cmocka_unit_test(test_snapshot_store_roundtrip_lock_and_corrupt_recovery),
        cmocka_unit_test(test_snapshot_crash_at_each_publication_boundary),
        cmocka_unit_test(test_snapshot_publication_error_preserves_old_checkpoint),
        cmocka_unit_test(test_durable_kv_restart_restores_checkpoint_and_replays_only_tail),
#endif
    };
    return cmocka_run_group_tests(tests, nullptr, nullptr);
}
