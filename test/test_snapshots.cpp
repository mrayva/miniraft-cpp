#include <miniraft/snapshot.h>
#include <miniraft/snapshot_codec.h>
#include <miniraft/raft.h>
#include <miniraft/durable.h>
#include <miniraft/persist.h>
#include <miniraft/membership_target.h>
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
#include <gtest/gtest.h>
#include "failure_format.h"

namespace {
template<class F> void Reject(F action) {
    bool rejected = false;
    try { action(); } catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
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
TEST(Snapshots, snapshot_heap_bytes_include_retained_string_capacity) {
    auto snapshot = Sample();
    snapshot.Data.reserve(1024);
    ASSERT_EQ(snapshot.HeapBytes(), snapshot.Data.capacity());
    ASSERT_TRUE(snapshot.HeapBytes() > snapshot.DataSize());
}

TEST(Snapshots, raft_binds_custom_snapshot_budget_to_effective_process_root) {
    auto snapshotBudget = std::make_shared<TSnapshotInstallBudget>();
    TRaft::TLogLimits limits;
    limits.SnapshotInstallBudget = snapshotBudget;
    auto raft = std::make_shared<TRaft>(std::make_shared<TState>(), 1,
        TNodeDict{}, std::vector<uint32_t>{}, limits);

    ASSERT_TRUE(raft->ProcessMemoryBudget() == TProcessMemoryBudget::DefaultProcessBudget());
    ASSERT_TRUE(snapshotBudget->ProcessMemoryBudget() == raft->ProcessMemoryBudget());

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
    ASSERT_TRUE(rejected);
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
TEST(Snapshots, crc32_ieee_golden_vector_and_incremental_updates) {
    constexpr uint32_t expected = UINT32_C(0xcbf43926);
    ASSERT_TRUE(NSnapshotCodec::Checksum("123456789") == expected);
    NSnapshotCodec::TChecksum incremental;
    incremental.Update("1234");
    incremental.Update("56789");
    ASSERT_TRUE(incremental.Finish() == expected);
}
// The slicing-by-8 update matches the byte-wise table loop for every
// length, buffer alignment and split into updates, including lengths that
// leave a tail of fewer than eight bytes.
TEST(Snapshots, crc32_slicing_matches_bytewise) {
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
            ASSERT_EQ(sliced.State, bytewise(UINT32_MAX, data.data() + offset, length));
        }
    for (int round = 0; round < 200; ++round) {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
        const size_t offset = seed % 16;
        const size_t length = (seed >> 8) % 4096;
        const size_t split = length ? (seed >> 24) % (length + 1) : 0;
        NSnapshotCodec::TChecksum sliced;
        sliced.Update(data.data() + offset, split);
        sliced.Update(data.data() + offset + split, length - split);
        ASSERT_EQ(sliced.State, bytewise(UINT32_MAX, data.data() + offset, length));
    }
}
struct TFiles {
    std::filesystem::path Directory;
    std::string Name;
    TFiles() {
        static unsigned next = 0;
        Directory = std::filesystem::temp_directory_path() / ("miniraft-snapshot-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" + std::to_string(next++));
        EXPECT_TRUE(std::filesystem::create_directory(Directory));
        Name = (Directory / "raft").string();
    }
    ~TFiles() { std::error_code ignored; std::filesystem::remove_all(Directory, ignored); }
    std::string Image() const { return Name + ".snapshot.1"; }
};
TEST(Snapshots, snapshot_codec_roundtrip_and_all_byte_corruption) {
    const auto original = Sample();
    const auto encoded = EncodeSnapshot(original);
    ASSERT_TRUE(DecodeSnapshot(encoded) == original);
    auto ownedBytes = encoded;
    ASSERT_TRUE(DecodeSnapshotOwned(std::move(ownedBytes)) == original);
    ASSERT_TRUE(ownedBytes.empty());
    for (size_t i = 0; i < encoded.size(); ++i) {
        auto damaged = encoded;
        damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(encoded).substr(0, i)); });
    }
}
TEST(Snapshots, snapshot_encoding_ranges_match_complete_wire_image) {
    auto stable = Sample();
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 1;
    stable.ConfigurationTerm = 1;
    for (const auto& snapshot : {Sample(), JointSample(), stable}) {
        const auto expected = EncodeSnapshot(snapshot);
        const auto encoding = PrepareSnapshotEncoding(snapshot);
        ASSERT_TRUE(SnapshotEncodingSize(*encoding) == expected.size());
        std::string streamed(expected.size(), '\0');
        for (size_t offset = 0; offset < streamed.size(); offset += 7) {
            const auto count = std::min<size_t>(7, streamed.size() - offset);
            CopySnapshotEncodingRange(snapshot, *encoding, offset, streamed.data() + offset, count);
        }
        ASSERT_TRUE(streamed == expected);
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
TEST(Snapshots, snapshot_transfer_manifest_separates_metadata_and_payload) {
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
        ASSERT_EQ(manifest.Version, TSnapshotTransferManifest::CurrentVersion);
        ASSERT_EQ(manifest.PayloadBytes, payload.size());
        ASSERT_TRUE(manifest.Metadata.size() + manifest.PayloadBytes + 4 == completeImage.size());
        ASSERT_TRUE(manifest.Metadata == completeImage.substr(0,
            completeImage.size() - payload.size() - 4));

        auto restored = DecodeSnapshotTransferManifest(manifest, snapshot.DataSource);
        ASSERT_TRUE(restored.Data.empty());
        ASSERT_TRUE(restored.DataSource.get());
        ASSERT_TRUE(restored == snapshot);
        ASSERT_TRUE(EncodeSnapshot(restored) == completeImage);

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
    ASSERT_EQ(restoredEmpty.DataSize(), 0);
    ASSERT_TRUE(restoredEmpty == emptyPayload);
}
TEST(Snapshots, joint_snapshot_codec_roundtrip_and_corruption) {
    auto fixed = EncodeSnapshot(Sample());
    // Golden v1 image, including the original CRC and embedded NUL byte.
    const std::string hex = "4d5246545330303102000000000000000100000000000000030000000300000000000000010000000200000003000000610062e0c541c6";
    std::string golden;
    for (size_t i = 0; i < hex.size(); i += 2) golden.push_back(char(std::stoul(hex.substr(i, 2), nullptr, 16)));
    ASSERT_TRUE(fixed == golden);
    ASSERT_TRUE(DecodeSnapshot(golden) == Sample());
    ASSERT_FALSE(DecodeSnapshot(fixed).IsJoint());
    const auto original = JointSample();
    const auto encoded = EncodeSnapshot(original);
    ASSERT_TRUE(encoded.substr(0, 8) == "MRFTS002");
    ASSERT_TRUE(DecodeSnapshot(encoded) == original);
    for (size_t i = 0; i < encoded.size(); ++i) {
        auto damaged = encoded; damaged[i] ^= 1;
        Reject([&] { DecodeSnapshot(damaged); });
        Reject([&] { DecodeSnapshot(std::string_view(encoded).substr(0, i)); });
    }
}
TEST(Snapshots, history_snapshot_without_lineage_roundtrips) {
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
    ASSERT_EQ(snapshot.ConfigurationTransitions.size(), 1);
    ASSERT_FALSE(snapshot.HasConfigurationLineage());
    const auto encoded = EncodeSnapshot(snapshot);
    ASSERT_TRUE(encoded.substr(0, 8) == "MRFTS006");
    ASSERT_TRUE(DecodeSnapshot(encoded) == snapshot);
}
TEST(Snapshots, stable_configuration_snapshot_codec_and_runtime_guards) {
    auto snapshot = Sample(); snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 1; snapshot.ConfigurationTerm = 1;
    const auto encoded = EncodeSnapshot(snapshot);
    ASSERT_TRUE(encoded.substr(0, 8) == "MRFTS003");
    ASSERT_TRUE(DecodeSnapshot(encoded) == snapshot); ASSERT_FALSE(snapshot.IsJoint());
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
    ASSERT_TRUE(memory->GetBoundVoters().empty());
    auto bound = std::make_shared<TState>();
    bound->BindVoters(snapshot.Voters);
    bound->InstallSnapshot(snapshot);
    TRaft recovered(bound, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    ASSERT_EQ(recovered.GetVolatileState()->CommitIndex, snapshot.Index);
    auto changedBinding = std::make_shared<TState>();
    changedBinding->BindVoters({1, 2, 4});
    changedBinding->CurrentTerm = snapshot.Term;
    changedBinding->Snapshot = std::make_shared<const TSnapshot>(snapshot);
    changedBinding->SnapshotIndex = changedBinding->LastLogIndex = snapshot.Index;
    changedBinding->SnapshotTerm = changedBinding->LastLogTerm = snapshot.Term;
    Reject([&] { TRaft invalid(changedBinding, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    ASSERT_TRUE(changedBinding->GetBoundVoters() == std::vector<uint32_t>({1, 2, 4}));
#ifdef __linux__
    TFiles files;
    { TSnapshotStore store(files.Name, 1); store.Save(snapshot); ASSERT_TRUE(store.Load().value() == snapshot); }
    { TDurableState state(files.Name, 1); Reject([&] { state.InstallSnapshot(snapshot); }); }
#endif
}
TEST(Snapshots, transition_lineage_snapshot_codecs_and_stable_identity_guard) {
    auto joint = JointSample();
    joint.PreviousVoters = joint.Voters;
    joint.PreviousJointIndex = joint.ConfigurationIndex;
    joint.PreviousJointTerm = joint.ConfigurationTerm;
    const auto jointBytes = EncodeSnapshot(joint);
    ASSERT_TRUE(jointBytes.substr(0, 8) == "MRFTS005");
    ASSERT_TRUE(DecodeSnapshot(jointBytes) == joint);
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
    ASSERT_TRUE(stableBytes.substr(0, 8) == "MRFTS004");
    ASSERT_TRUE(DecodeSnapshot(stableBytes) == stable);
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
    ASSERT_TRUE(chainedBytes.substr(0, 8) == "MRFTS006");
    ASSERT_TRUE(DecodeSnapshot(chainedBytes) == chained);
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

    // An older peer sends a later image of the same stable configuration in
    // a format that carries its predecessor but not the transition chain.
    // The receiver keeps its validated chain rather than dropping it. No
    // test, simulation or harness run had sent that (tools/coverage.sh).
    auto tailOnly = chained;
    tailOnly.Index = 9; tailOnly.Data = "later";
    tailOnly.ConfigurationTransitions.clear();
    auto received = DecodeSnapshot(EncodeSnapshot(tailOnly));
    ASSERT_TRUE(received.ConfigurationTransitions.empty());
    ASSERT_TRUE(received.HasStablePredecessor());
    PreserveStableSnapshotIdentity(&chained, received);
    ASSERT_TRUE(received.ConfigurationTransitions == chained.ConfigurationTransitions);
    ASSERT_EQ(received.Index, 9u);
    ASSERT_TRUE(received.Data == "later");
    // A different predecessor is not the same tail: the chain is not
    // borrowed, and the changed lineage is refused.
    auto otherTail = tailOnly;
    otherTail.PreviousJointIndex = 4;
    Reject([&] { PreserveStableSnapshotIdentity(&chained, otherTail); });
}
TEST(Snapshots, joint_snapshot_metadata_rejects_invalid_boundaries_and_voters) {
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
TEST(Snapshots, joint_snapshot_requires_matching_runtime_history_and_binding) {
    auto snapshot = JointSample();
    auto state = std::make_shared<TState>();
    state->Append(NewHoldedMessage<TLogEntry>()); state->Append(NewHoldedMessage<TLogEntry>());
    const auto before = static_cast<TStateFields>(*state);
    Reject([&] { state->InstallSnapshot(snapshot); });
    ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
    TRaft raft(state, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    TKv app;
    Reject([&] { RestoreSnapshot(snapshot, raft, app); });
    ASSERT_EQ(app.LastAppliedIndex, 0);
    auto recovered = std::make_shared<TState>();
    recovered->Snapshot = std::make_shared<const TSnapshot>(snapshot);
    Reject([&] { TRaft unsupported(recovered, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    ASSERT_TRUE(recovered->GetBoundVoters().empty());
}
TEST(Snapshots, startup_rejects_inconsistent_snapshot_boundaries_before_binding) {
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
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before);
        ASSERT_TRUE(state->GetBoundVoters().empty());
    }
    auto valid = std::make_shared<TState>(); valid->CurrentTerm = 2;
    valid->SnapshotIndex = valid->LastLogIndex = 5; valid->SnapshotTerm = valid->LastLogTerm = 2;
    valid->Snapshot = std::make_shared<TSnapshot>(TSnapshot{5, 2, {1, 2}, "opaque"});
    TRaft raft(valid, 1, {{2, std::make_shared<TSink>()}});
    ASSERT_EQ(raft.GetVolatileState()->CommitIndex, 5);
    ASSERT_TRUE(valid->GetBoundVoters() == std::vector<uint32_t>({1, 2}));
    auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 2; valid->Append(entry);
    TRaft withSuffix(valid, 1, {{2, std::make_shared<TSink>()}});
    ASSERT_EQ(withSuffix.GetVolatileState()->CommitIndex, 5);
}
TEST(Snapshots, startup_rejects_invalid_compacted_suffix_terms) {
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
        ASSERT_TRUE(static_cast<TStateFields>(*state) == before); ASSERT_TRUE(state->GetBoundVoters().empty());
    }
    auto valid = std::make_shared<TState>(); valid->CurrentTerm = 3;
    valid->SnapshotIndex = valid->LastLogIndex = 5; valid->SnapshotTerm = valid->LastLogTerm = 2;
    valid->Snapshot = std::make_shared<TSnapshot>(TSnapshot{5, 2, {1, 2}, "opaque"});
    for (uint64_t term : {2, 2, 3}) { auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = term; valid->Append(entry); }
    TRaft raft(valid, 1, {{2, std::make_shared<TSink>()}});
    ASSERT_EQ(raft.GetVolatileState()->CommitIndex, 5);
}
TEST(Snapshots, snapshot_metadata_and_declared_lengths_are_bounded) {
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
            ASSERT_TRUE(DecodeSnapshot(damaged).Term == UINT64_MAX);
        } else Reject([&] { DecodeSnapshot(damaged); });
    }
}
TEST(Snapshots, kv_snapshot_is_canonical_and_binary_safe) {
    TKv a, b;
    const std::string binary("a\0z", 3);
    // Replicas apply the same entries at the same indexes, revisions included;
    // a deleted key leaves no trace.
    Apply(a, "z", "last", 1); Apply(a, "a", binary, 2); Apply(a, "gone", "remove", 3); Apply(a, "gone", {}, 4);
    Apply(b, "z", "last", 1); Apply(b, "a", binary, 2); Apply(b, "other", "x", 3); Apply(b, "other", {}, 4);
    ASSERT_TRUE(a.SaveSnapshot() == b.SaveSnapshot());
    TKv restored;
    restored.LoadSnapshot(a.SaveSnapshot(), 4);
    ASSERT_EQ(restored.LastAppliedIndex, 4);
    ASSERT_TRUE(Read(restored, "a") == binary);
    ASSERT_TRUE(Read(restored, "z") == "last");
    ASSERT_TRUE(Read(restored, "gone").empty());
}
TEST(Snapshots, kv_invalid_snapshot_preserves_existing_state_and_progress) {
    TKv source, target;
    Apply(source, "a", "one", 1); Apply(source, "b", "two", 2);
    Apply(target, "old", "preserved", 1);
    const auto bytes = source.SaveSnapshot();
    for (size_t size = 0; size < bytes.size(); ++size) {
        Reject([&] { target.LoadSnapshot(std::string_view(bytes).substr(0, size), 2); });
        ASSERT_TRUE(Read(target, "old") == "preserved");
        ASSERT_EQ(target.LastAppliedIndex, 1);
    }
    auto trailing = bytes + "x";
    Reject([&] { target.LoadSnapshot(trailing, 2); });
    auto duplicate = bytes;
    // The second record's key: MRKV0002's header is 16 bytes, each record's
    // 40, then "a" and "one".
    ASSERT_EQ(bytes.substr(100, 1), "b");
    duplicate[100] = 'a'; // a duplicate canonical key must fail
    Reject([&] { target.LoadSnapshot(duplicate, 2); });
    std::string oversized = "MRKV0001";
    NSnapshotCodec::Put(oversized, 1, 8);
    NSnapshotCodec::Put(oversized, 1, 4);
    NSnapshotCodec::Put(oversized, uint64_t(UINT16_MAX) + 1, 4);
    NSnapshotCodec::Append(oversized, "a");
    NSnapshotCodec::Append(oversized, std::string(size_t(UINT16_MAX) + 1, 'x'));
    Reject([&] { target.LoadSnapshot(oversized, 2); });
    ASSERT_TRUE(Read(target, "old") == "preserved");
    ASSERT_EQ(target.LastAppliedIndex, 1);
}
// Capture accepts limits up to the format maximum, but above
// MaxStreamedBytes only with a staging directory to write the image to.
TEST(Snapshots, capture_limit_above_streamed_maximum_requires_staging) {
    auto state = std::make_shared<TState>();
    TRaft raft(state, 1, {});
    TKv kv;
    auto entry = kv.Prepare(Command("a", "one"));
    state->Append(entry);
    kv.Write(entry, 1);
    const_cast<TVolatileState*>(raft.GetVolatileState())->CommitIndex = 1;
    char directoryTemplate[] = "/tmp/miniraft-capture-limit-XXXXXX";
    ASSERT_TRUE(mkdtemp(directoryTemplate));
    const std::string staging = directoryTemplate;
    auto rejectsWith = [&](uint64_t limit, std::string_view directory, std::string_view reason) {
        try {
            CaptureSnapshot(raft, kv, std::make_shared<TSnapshotInstallBudget>(),
                std::make_shared<TSnapshotInstallBudget>(), directory, limit);
        } catch (const std::invalid_argument& error) {
            if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
            FAIL() << FormatFailure("unexpected rejection: %s", error.what());
        }
        FAIL() << FormatFailure("capture limit %llu accepted", (unsigned long long)limit);
    };
    rejectsWith(0, staging, "positive");
    rejectsWith(TSnapshot::MaxLargeBytes + 1, staging, "format maximum");
    rejectsWith(TSnapshot::MaxStreamedBytes + 1, "", "requires a staging directory");
    for (const uint64_t limit : {uint64_t(TSnapshot::MaxStreamedBytes), TSnapshot::MaxLargeBytes}) {
        const auto snapshot = CaptureSnapshot(raft, kv, std::make_shared<TSnapshotInstallBudget>(),
            std::make_shared<TSnapshotInstallBudget>(), limit > TSnapshot::MaxStreamedBytes ? staging : "",
            limit);
        ASSERT_EQ(snapshot.Index, 1);
    }
    std::filesystem::remove_all(staging);
}
TEST(Snapshots, capture_requires_committed_applied_progress) {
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
    ASSERT_EQ(snapshot.Index, 1);
    ASSERT_EQ(snapshot.Term, 1);
    ASSERT_TRUE(snapshot.Voters == std::vector<uint32_t>{1});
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
TEST(Snapshots, capture_reads_immutable_snapshot_source_in_bounded_ranges) {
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
    ASSERT_EQ(snapshot.Index, 1);
    ASSERT_TRUE(snapshot.Data.empty());
    ASSERT_TRUE(bool(snapshot.DataSource));
    ASSERT_EQ(snapshot.DataSize(), applicationImage.size());
    ASSERT_EQ(application.SaveCalls, 0);
    ASSERT_EQ(application.OpenCalls, 1);
    ASSERT_EQ(application.Source->ReadCalls, 9);

    std::string materialized(applicationImage.size(), '\0');
    for (size_t offset = 0; offset < materialized.size();) {
        const auto count = std::min<size_t>(64 * 1024, materialized.size() - offset);
        size_t copied = 0;
        while (copied < count) {
            const auto read = snapshot.ReadDataRange(offset + copied,
                std::span<char>(materialized.data() + offset + copied, count - copied));
            ASSERT_TRUE(read > 0 && read <= count - copied);
            copied += read;
        }
        offset += count;
    }
    ASSERT_TRUE(materialized == applicationImage);
    ASSERT_EQ(application.Source->ReadCalls, 18);
    ASSERT_TRUE(application.Source->MaxReadBytes <= 64 * 1024);

    const auto readsBeforeBoundViolation = application.Source->ReadCalls;
    application.Bound = application.Source->Size() - 1;
    Reject([&] { CaptureSnapshot(raft, application); });
    ASSERT_EQ(application.OpenCalls, 2);
    ASSERT_EQ(application.Source->ReadCalls, readsBeforeBoundViolation);

    application.Bound = application.Source->Size();
    application.Source->MaxReturnBytes = 0;
    Reject([&] { CaptureSnapshot(raft, application); });
    ASSERT_EQ(application.OpenCalls, 3);
}
TEST(Snapshots, restore_rejects_mismatched_log_configuration_and_used_application) {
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
        ASSERT_EQ(restored.LastAppliedIndex, 0);
        ASSERT_TRUE(Read(restored, "a").empty());
    }
    TKv restored;
    RestoreSnapshot(snapshot, raft, restored);
    Reject([&] { RestoreSnapshot(snapshot, raft, restored); });
    ASSERT_TRUE(Read(restored, "a") == "one");
}
TEST(Snapshots, restore_rejects_checkpoint_with_conflicting_stable_identity) {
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
        ASSERT_EQ(rejected.LastAppliedIndex, 0);
        ASSERT_TRUE(Read(rejected, "a").empty());
    }

    // Legacy checkpoints contain no identity; the local trusted identity is
    // still enough to accept their application image at a matching boundary.
    checkpoint.StableConfiguration = false;
    checkpoint.ConfigurationIndex = checkpoint.ConfigurationTerm = 0;
    TKv legacy;
    RestoreSnapshot(checkpoint, raft, legacy);
    ASSERT_EQ(legacy.LastAppliedIndex, 3);
    ASSERT_TRUE(Read(legacy, "a") == "checkpoint value");
}
// A checkpoint exported after a whole membership change (joint and stable
// entries) is restored over a storage snapshot taken before that change: the
// committed log between them, not one-step snapshot continuity, vouches for
// its configuration. A checkpoint whose change the log does not hold is still
// refused. Found by tools/faults/kv_linearizability.py --membership --seed 11.
TEST(Snapshots, restore_checkpoint_across_a_whole_membership_change) {
    const std::vector<uint32_t> initial{1, 2, 3}, shrunk{1, 2};
    auto history = TConfigurationHistory::Stable(initial, 0, 0, 0, 0);
    std::vector<TMessageHolder<TLogEntry>> entries;
    auto append = [&](uint64_t index, TMessageHolder<TLogEntry> entry, bool configuration) {
        history = configuration ? history.Advance(index, entry) : history.Observe(index, entry);
        entries.push_back(entry);
    };
    auto ordinary = [] { auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 1; return entry; };
    append(1, ordinary(), false);
    append(2, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0, initial, shrunk}), true);
    append(3, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 2, 1, initial, shrunk}), true);
    append(4, ordinary(), false);
    TKv atStorage; Apply(atStorage, "a", "stored", 4);
    const auto storageSnapshot = history.MakeSnapshot(atStorage.SaveSnapshot());
    ASSERT_EQ(storageSnapshot.ConfigurationTransitions.size(), 1);

    const auto beforeSecondChange = history;
    append(5, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 3, 1, shrunk, initial}), true);
    append(6, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 5, 1, shrunk, initial}), true);
    append(7, ordinary(), false);
    TKv atCheckpoint; Apply(atCheckpoint, "a", "checkpoint", 7);
    const auto checkpoint = history.MakeSnapshot(atCheckpoint.SaveSnapshot());
    ASSERT_EQ(checkpoint.ConfigurationTransitions.size(), 2);

    // The same boundary with a different second change, which the log lacks.
    const std::vector<uint32_t> other{1, 2, 4};
    auto forged = beforeSecondChange
        .Advance(5, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 3, 1, shrunk, other}))
        .Advance(6, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 5, 1, shrunk, other}))
        .Observe(7, ordinary())
        .MakeSnapshot(atCheckpoint.SaveSnapshot());

    // Durable storage records the commit index; the retained second change
    // is committed.
    struct TPersistedCommitState : TState {
        bool SupportsCommitIndexPersistence() const override { return true; }
    };
    auto state = std::make_shared<TPersistedCommitState>();
    state->BindVoters(initial);
    state->CurrentTerm = 1;
    state->InstallSnapshot(storageSnapshot);
    for (size_t i = 4; i < entries.size(); ++i) state->Append(entries[i]);
    state->CommitIndex = 7;
    TRaft raft(state, 1, {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    ASSERT_EQ(raft.GetVolatileState()->CommitIndex, 7);

    TKv refused;
    Reject([&] { RestoreSnapshot(forged, raft, refused); });
    ASSERT_EQ(refused.LastAppliedIndex, 0);

    TKv restored;
    RestoreSnapshot(checkpoint, raft, restored);
    ASSERT_EQ(restored.LastAppliedIndex, 7);
    ASSERT_TRUE(Read(restored, "a") == "checkpoint");
}
// Migrating legacy disk state with a trusted configuration history (one
// derived from the log) accepts a snapshot only if its boundary, anchor,
// membership, lineage and transitions all agree with that history. Only the
// accepting path had run.
TEST(Snapshots, trusted_configuration_history_refuses_each_mismatched_snapshot_field) {
    const std::vector<uint32_t> initial{1, 2, 3}, shrunk{1, 2}, other{1, 2, 4};
    auto ordinary = [] { auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 1; return entry; };
    const auto history = TConfigurationHistory::Stable(initial, 0, 0, 0, 0)
        .Observe(1, ordinary())
        .Advance(2, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0, initial, shrunk}))
        .Advance(3, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 2, 1, initial, shrunk}))
        .Observe(4, ordinary());
    TKv kv; Apply(kv, "a", "b", 4);
    const auto snapshot = history.MakeSnapshot(kv.SaveSnapshot());
    ASSERT_TRUE(snapshot.HasConfigurationLineage());
    ASSERT_EQ(snapshot.ConfigurationTransitions.size(), 1);
    ASSERT_NO_THROW(ValidateSnapshotAgainstTrustedConfigurationHistory(snapshot, initial, history));

    auto refusedWith = [&](const TSnapshot& candidate, const std::vector<uint32_t>& voters,
            const TConfigurationHistory& trusted, std::string_view reason) {
        try {
            ValidateSnapshotAgainstTrustedConfigurationHistory(candidate, voters, trusted);
        } catch (const std::exception& error) {
            return std::string_view(error.what()).find(reason) != std::string_view::npos;
        }
        return false;
    };
    // A history that runs past the snapshot.
    ASSERT_TRUE(refusedWith(snapshot, initial, history.Observe(5, ordinary()),
        "does not match the snapshot boundary"));
    // A history without changes must start from the original voters.
    const auto unchanged = TConfigurationHistory::Stable(initial, 0, 0, 0, 0).Observe(1, ordinary());
    const auto unchangedSnapshot = unchanged.MakeSnapshot(kv.SaveSnapshot());
    ASSERT_NO_THROW(ValidateSnapshotAgainstTrustedConfigurationHistory(unchangedSnapshot, initial, unchanged));
    ASSERT_TRUE(refusedWith(unchangedSnapshot, other, unchanged, "not anchored to the original voter set"));
    // A legacy snapshot (no membership metadata) must hold the original voters.
    auto legacy = unchangedSnapshot;
    legacy.StableConfiguration = false;
    legacy.ConfigurationIndex = legacy.ConfigurationTerm = 0;
    ASSERT_NO_THROW(ValidateSnapshotAgainstTrustedConfigurationHistory(legacy, initial, unchanged));
    legacy.Voters = other;
    ASSERT_TRUE(refusedWith(legacy, initial, unchanged, "Legacy snapshot does not match"));
    // Snapshots of other, valid histories with the same boundary: other
    // voters; the same voters from another predecessor; and the same latest
    // change after an earlier one whose joint phase began elsewhere.
    const auto otherVoters = TConfigurationHistory::Stable(initial, 0, 0, 0, 0)
        .Observe(1, ordinary())
        .Advance(2, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0, initial, other}))
        .Advance(3, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 2, 1, initial, other}))
        .Observe(4, ordinary()).MakeSnapshot(kv.SaveSnapshot());
    ASSERT_TRUE(refusedWith(otherVoters, initial, history, "Snapshot membership does not match"));
    const auto otherPredecessor = TConfigurationHistory::Stable(other, 0, 0, 0, 0)
        .Observe(1, ordinary())
        .Advance(2, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0, other, shrunk}))
        .Advance(3, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 2, 1, other, shrunk}))
        .Observe(4, ordinary()).MakeSnapshot(kv.SaveSnapshot());
    ASSERT_TRUE(refusedWith(otherPredecessor, initial, history, "Snapshot lineage does not match"));
    const std::vector<uint32_t> grown{1, 2, 5};
    auto twoChanges = [&](uint64_t firstJoint) {
        auto result = TConfigurationHistory::Stable(initial, 0, 0, 0, 0);
        for (uint64_t index = 1; index < firstJoint; ++index) result = result.Observe(index, ordinary());
        result = result.Advance(firstJoint, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0, initial, shrunk}));
        for (uint64_t index = firstJoint + 1; index < 3; ++index) result = result.Observe(index, ordinary());
        return result
            .Advance(3, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, firstJoint, 1, initial, shrunk}))
            .Observe(4, ordinary())
            .Advance(5, EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 3, 1, shrunk, grown}))
            .Advance(6, EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, 5, 1, shrunk, grown}));
    };
    const auto laterHistory = twoChanges(2);
    const auto earlierFirstJoint = twoChanges(1).MakeSnapshot(kv.SaveSnapshot());
    ASSERT_NO_THROW(ValidateSnapshotAgainstTrustedConfigurationHistory(
        laterHistory.MakeSnapshot(kv.SaveSnapshot()), initial, laterHistory));
    ASSERT_TRUE(refusedWith(earlierFirstJoint, initial, laterHistory, "Snapshot transitions do not match"));
}
// A configuration history scan validates the flagged entries it passes over
// (idempotent, idempotency control, compaction certificate, membership
// target): a corrupt one fails the scan. No scan had met a flagged entry.
TEST(Snapshots, configuration_history_scan_rejects_corrupt_flagged_entries) {
    const std::vector<uint32_t> voters{1, 2, 3};
    const auto history = TConfigurationHistory::Stable(voters, 0, 0, 0, 0);
    const auto target = EncodeMembershipTargetLogEntry(TMembershipTarget{voters, {}, {}}, 1);
    ASSERT_EQ(history.Observe(1, target).ThroughIndex(), 1u);
    for (auto flags : {TLogEntry::EIdempotent, TLogEntry::EIdempotencyControl,
            TLogEntry::ECompactionCertificate, TLogEntry::EMembershipTarget}) {
        auto corrupt = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 4);
        corrupt->Term = 1;
        corrupt->Flags = flags;
        memcpy(corrupt->Data, "junk", 4);
        bool rejected = false;
        try { (void)history.Observe(1, corrupt); } catch (const std::exception&) { rejected = true; }
        ASSERT_TRUE(rejected) << "flags " << flags;
    }
}
// A snapshot whose membership history differs from the known one is refused,
// unless the only difference is that its last change completes the joint
// configuration the known history ends in. Neither side of that check ran in
// any test, simulation or fault-harness run (tools/coverage.sh).
TEST(Snapshots, diverging_configuration_history_is_refused_unless_it_completes_the_known_joint) {
    const std::vector<uint32_t> initial{1, 2, 3}, shrunk{1, 2}, grown{1, 2, 4};
    auto ordinary = [] { auto entry = NewHoldedMessage<TLogEntry>(); entry->Term = 1; return entry; };
    auto joint = [](uint64_t previousIndex, const std::vector<uint32_t>& from, const std::vector<uint32_t>& to) {
        return EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, previousIndex, previousIndex ? 1u : 0u, from, to});
    };
    auto stable = [](uint64_t jointIndex, const std::vector<uint32_t>& from, const std::vector<uint32_t>& to) {
        return EncodeConfigurationEntry({EConfigurationPhase::Stable, 1, jointIndex, 1, from, to});
    };
    TKv kv; Apply(kv, "a", "b", 1);
    // initial -> shrunk at 2-3, then shrunk -> grown at 5-6.
    const auto shrunkHistory = TConfigurationHistory::Stable(initial, 0, 0, 0, 0)
        .Observe(1, ordinary()).Advance(2, joint(0, initial, shrunk)).Advance(3, stable(2, initial, shrunk))
        .Observe(4, ordinary());
    const auto inJoint = shrunkHistory.Advance(5, joint(3, shrunk, grown));
    const auto known = inJoint.MakeSnapshot(kv.SaveSnapshot());
    ASSERT_TRUE(known.IsJoint());
    ASSERT_EQ(known.ConfigurationTransitions.size(), 2);
    const auto completed = inJoint.Advance(6, stable(5, shrunk, grown)).MakeSnapshot(kv.SaveSnapshot());
    ASSERT_EQ(completed.ConfigurationTransitions.size(), 2);

    // The last change is a different one: shrunk -> {1, 2, 5}.
    const auto otherChange = shrunkHistory.Advance(5, joint(3, shrunk, {1, 2, 5}))
        .Advance(6, stable(5, shrunk, {1, 2, 5})).MakeSnapshot(kv.SaveSnapshot());
    // The same last change after a different earlier history: initial -> shrunk at 1-2.
    const auto otherPast = TConfigurationHistory::Stable(initial, 0, 0, 0, 0)
        .Advance(1, joint(0, initial, shrunk)).Advance(2, stable(1, initial, shrunk))
        .Observe(3, ordinary()).Observe(4, ordinary())
        .Advance(5, joint(2, shrunk, grown)).Advance(6, stable(5, shrunk, grown)).MakeSnapshot(kv.SaveSnapshot());
    ASSERT_EQ(otherChange.ConfigurationTransitions.size(), 2);
    ASSERT_EQ(otherPast.ConfigurationTransitions.size(), 2);

    for (const auto* incoming : {&otherChange, &otherPast}) {
        auto state = std::make_shared<TState>();
        state->BindVoters(initial);
        state->InstallSnapshot(known);
        Reject([&] { state->InstallSnapshot(*incoming); });
        ASSERT_EQ(state->SnapshotIndex, 5);
    }
    auto state = std::make_shared<TState>();
    state->BindVoters(initial);
    state->InstallSnapshot(known);
    state->InstallSnapshot(completed);
    ASSERT_EQ(state->SnapshotIndex, 6);
    ASSERT_FALSE(state->GetSnapshot()->IsJoint());
}
TEST(Snapshots, startup_restores_stale_application_from_durable_snapshot_boundary) {
    auto state = std::make_shared<TState>();
    TKv source; Apply(source, "snapshot", "committed", 2);
    TSnapshot snapshot{2, 1, {1}, source.SaveSnapshot()};
    state->InstallSnapshot(snapshot);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});

    auto stale = std::make_shared<TKv>(); Apply(*stale, "stale", "must be replaced", 1);
    ASSERT_EQ(stale->LastAppliedIndex, 1);
    TRequestProcessor processor(raft, stale, {});
    ASSERT_EQ(stale->LastAppliedIndex, 2);
    ASSERT_TRUE(Read(*stale, "snapshot") == "committed");
    ASSERT_TRUE(Read(*stale, "stale").empty());
    ASSERT_EQ(raft->GetVolatileState()->CommitIndex, 2);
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
    ASSERT_TRUE(*state.GetSnapshot() == preserved);

    auto conflicting = TSnapshot{4, 1, voters, "conflicting stable image"};
    conflicting.StableConfiguration = true;
    conflicting.ConfigurationIndex = 2;
    conflicting.ConfigurationTerm = 1;
    const auto before = static_cast<TStateFields>(state);
    Reject([&] { state.InstallSnapshot(conflicting); });
    ASSERT_TRUE(static_cast<TStateFields>(state) == before);
    ASSERT_TRUE(*state.GetSnapshot() == preserved);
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
    EXPECT_TRUE(*state.GetSnapshot() == stable);

    TSnapshot legacy{3, 1, active, "legacy refresh"};
    state.InstallSnapshot(legacy);
    stable.Index = legacy.Index; stable.Data = legacy.Data;
    EXPECT_TRUE(*state.GetSnapshot() == stable);

    state.CurrentTerm = 2; state.Commit();
    TSnapshot wrongJoint{4, 2, original, "wrong old set"};
    wrongJoint.JointVoters = next;
    wrongJoint.ConfigurationIndex = 4; wrongJoint.ConfigurationTerm = 2;
    Reject([&] { state.InstallSnapshot(wrongJoint); });
    TSnapshot staleJoint{4, 2, active, "configuration predates stable snapshot"};
    staleJoint.JointVoters = next;
    staleJoint.ConfigurationIndex = 3; staleJoint.ConfigurationTerm = 1;
    Reject([&] { state.InstallSnapshot(staleJoint); });
    EXPECT_TRUE(*state.GetSnapshot() == stable);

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
    EXPECT_TRUE(*state.GetSnapshot() == final);
    EXPECT_TRUE(state.GetBoundVoters() == original);
    return final;
}
TEST(Snapshots, memory_snapshot_storage_preserves_stable_configuration_identity) {
    TState state;
    CheckStableSnapshotIdentityContinuity(state);
}
TEST(Snapshots, memory_snapshot_storage_checks_configuration_transition_continuity) {
    TState state;
    CheckConfigurationSnapshotTransitionContinuity(state);
}
#ifdef __linux__
TEST(Snapshots, durable_snapshot_storage_preserves_stable_configuration_identity) {
    TFiles files;
    {
        TDurableState state(files.Name, 1);
        CheckStableSnapshotIdentityContinuity(state);
    }
    TDurableState recovered(files.Name, 1);
    auto snapshot = recovered.GetSnapshot();
    ASSERT_TRUE(snapshot && snapshot->StableConfiguration);
    ASSERT_EQ(snapshot->Index, 3);
    ASSERT_EQ(snapshot->ConfigurationIndex, 1);
    ASSERT_EQ(snapshot->ConfigurationTerm, 1);
    ASSERT_TRUE(snapshot->Data.empty());
    ASSERT_TRUE(bool(snapshot->DataSource));
    ASSERT_EQ(snapshot->DataSize(), std::string("legacy refresh").size());
    ASSERT_TRUE(snapshot->MaterializeData() == "legacy refresh");
}
TEST(Snapshots, durable_snapshot_storage_checks_configuration_transition_continuity) {
    TFiles files;
    const std::vector<uint32_t> original{1, 2, 3};
    TSnapshot final;
    {
        TDurableState state(files.Name, 1);
        final = CheckConfigurationSnapshotTransitionContinuity(state);
    }
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetBoundVoters() == original);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == final);
}
TEST(Snapshots, stable_configuration_snapshot_durable_runtime_recovery_and_compaction) {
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
        ASSERT_TRUE(state->GetBoundVoters() == snapshot.Voters);
        ASSERT_TRUE(*state->GetSnapshot() == snapshot);
        auto raft = std::make_shared<TRaft>(state, 1,
            TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
        auto app = std::make_shared<TKv>();
        TRequestProcessor processor(raft, app, {});
        ASSERT_EQ(app->LastAppliedIndex, 2);
        ASSERT_TRUE(Read(*app, "a") == "one"); ASSERT_TRUE(Read(*app, "b") == "two");

        auto entry = app->Prepare(Command("tail", "after recovery")); entry->Term = 1;
        state->Append(entry); app->Write(entry, 3);
        auto* volatileState = const_cast<TVolatileState*>(raft->GetVolatileState());
        volatileState->CommitIndex = 3;
        // Model a follower that received the all-voter configuration barrier;
        // only the new application tail is local.
        volatileState->CompactionSafeConfigurationIndex = snapshot.ConfigurationIndex;
        volatileState->CompactionSafeConfigurationTerm = state->CurrentTerm;
        compacted = raft->Compact();
        ASSERT_TRUE(compacted.StableConfiguration);
        ASSERT_EQ(compacted.ConfigurationIndex, snapshot.ConfigurationIndex);
        ASSERT_EQ(compacted.ConfigurationTerm, snapshot.ConfigurationTerm);
        ASSERT_EQ(compacted.Index, 3);
    }
    auto state = std::make_shared<TDurableState>(files.Name, 1);
    ASSERT_TRUE(*state->GetSnapshot() == compacted);
    auto raft = std::make_shared<TRaft>(state, 1,
        TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}});
    auto app = std::make_shared<TKv>(); TRequestProcessor processor(raft, app, {});
    ASSERT_EQ(app->LastAppliedIndex, compacted.Index);
    ASSERT_TRUE(Read(*app, "a") == "one"); ASSERT_TRUE(Read(*app, "b") == "two");
    ASSERT_TRUE(Read(*app, "tail") == "after recovery");
}
TEST(Snapshots, unbound_durable_configuration_snapshot_recovery_fails_closed) {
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
      output.write(bytes.data(), bytes.size()); ASSERT_TRUE(bool(output)); }
    const auto snapshotPath = path + ".snapshot." + std::to_string(snapshot.Index) + "." +
        std::to_string(snapshot.Term);
    { std::ofstream output(snapshotPath, std::ios::binary | std::ios::trunc);
      output.write(image.data(), image.size()); ASSERT_TRUE(bool(output)); }
    const auto snapshotBytes = [&] {
        std::ifstream sidecar(snapshotPath, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(sidecar), {});
    }();
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        ASSERT_TRUE(state->HasUnboundRecoveredState());
        std::string reason;
        ASSERT_FALSE(state->CanBindVotersFromTrustedBaseline({1, 2, 3}, &reason));
        ASSERT_FALSE(state->CanBindVotersFromTrustedHistory({1, 2, 3}, 2, &reason));
        Reject([&] { TRaft raft(state, 1,
            TNodeDict{{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    }
    std::ifstream after(path, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
    std::ifstream sidecarAfter(snapshotPath, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(sidecarAfter), {}) == snapshotBytes);
}
TEST(Snapshots, joint_snapshot_export_and_durable_roundtrip_but_runtime_rejects) {
    TFiles files;
    { TSnapshotStore exportStore(files.Name, 1); exportStore.Save(JointSample());
      ASSERT_TRUE(exportStore.Load().value() == JointSample()); }
    const auto path = files.Name + ".durable.1";
    {
        TDurableState state(files.Name, 1);
        state.BindVoters(JointSample().Voters);
        state.InstallSnapshot(JointSample());
    }
    std::string bytes;
    {
        TDurableState state(files.Name, 1);
        ASSERT_TRUE(state.GetBoundVoters() == JointSample().Voters);
        ASSERT_TRUE(*state.GetSnapshot() == JointSample());
        const auto before = static_cast<TStateFields>(state);
        // Legacy snapshots still cannot change the original voter binding.
        TSnapshot mismatched{3, 1, {1, 2, 4}, "legacy changed voters"};
        std::ifstream input(path, std::ios::binary);
        bytes.assign(std::istreambuf_iterator<char>(input), {});
        Reject([&] { state.InstallSnapshot(mismatched); });
        ASSERT_TRUE(static_cast<TStateFields>(state) == before);
        std::ifstream unchanged(path, std::ios::binary);
        ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(unchanged), {}) == bytes);
    }
    Reject([&] { TRaft raft(std::make_shared<TDurableState>(files.Name, 1), 1,
                           {{2, std::make_shared<TSink>()}, {3, std::make_shared<TSink>()}}); });
    std::ifstream after(path, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
}
TEST(Snapshots, streamed_snapshot_format_above_complete_image_limit_roundtrips) {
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
    ASSERT_TRUE(manifest.Metadata.substr(0, 8) == "MRFTS012");
    const auto totalBytes = manifest.Metadata.size() + manifest.PayloadBytes + 4;
    ASSERT_TRUE(totalBytes > TSnapshot::MaxBytes);
    ASSERT_TRUE(totalBytes <= TSnapshot::MaxStreamedBytes);
    auto transferred = DecodeSnapshotTransferManifest(manifest, snapshot.DataSource);
    ASSERT_TRUE(transferred.DataSize() == snapshot.DataSize());
    std::array<char, 1> byte{};
    ASSERT_EQ(transferred.ReadDataRange(0, byte), 1);
    ASSERT_EQ(byte[0], 's');
    ASSERT_EQ(transferred.ReadDataRange(transferred.DataSize() - 1, byte), 1);
    ASSERT_EQ(byte[0], 's');
    Reject([&] { EncodeSnapshot(snapshot); });

    TFiles files;
    TSnapshotStore store(files.Name, 1);
    store.Save(snapshot);
    auto loaded = store.Load();
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded->Index, snapshot.Index);
    ASSERT_TRUE(loaded->DataSize() == snapshot.DataSize());
    ASSERT_TRUE(bool(loaded->DataSource));
    ASSERT_EQ(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
    ASSERT_EQ(byte[0], 's');
}
// Every membership format has a streamed variant for images above the
// complete-image limit. Only images without membership metadata had been
// that large in a test, simulation or harness run (tools/coverage.sh); a
// cluster that changed membership writes the others.
TEST(Snapshots, streamed_formats_carry_membership_metadata) {
    struct TConstantSource final : TSnapshotDataSource {
        uint64_t Bytes;
        explicit TConstantSource(uint64_t bytes) : Bytes(bytes) { }
        uint64_t Size() const override { return Bytes; }
        size_t Read(uint64_t offset, std::span<char> destination) const override {
            if (offset >= Bytes || destination.empty()) return 0;
            const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes - offset));
            memset(destination.data(), 'm', count);
            return count;
        }
    };
    std::vector<TSnapshot> samples;
    samples.push_back(JointSample());
    {
        auto stable = Sample();
        stable.StableConfiguration = true;
        stable.ConfigurationIndex = 2; stable.ConfigurationTerm = 1;
        samples.push_back(stable);
        stable.Voters = {1};
        stable.PreviousVoters = {1, 2, 3};
        stable.PreviousJointIndex = 1; stable.PreviousJointTerm = 1;
        samples.push_back(stable);
    }
    {
        auto chained = Sample();
        chained.Index = 7; chained.Term = 3; chained.Voters = {4};
        chained.StableConfiguration = true;
        chained.ConfigurationIndex = 6; chained.ConfigurationTerm = 3;
        chained.PreviousVoters = {2, 3, 4};
        chained.PreviousConfigurationIndex = 3; chained.PreviousConfigurationTerm = 2;
        chained.PreviousJointIndex = 5; chained.PreviousJointTerm = 3;
        chained.ConfigurationTransitions = {
            {{1, 2, 3}, {2, 3, 4}, 0, 0, 2, 2, 3, 2},
            {{2, 3, 4}, {4}, 3, 2, 5, 3, 6, 3},
        };
        samples.push_back(chained);
    }
    std::set<std::string> streamedMagics;
    for (auto snapshot : samples) {
        const auto complete = EncodeSnapshot(snapshot).substr(0, 8);
        snapshot.Data.clear();
        snapshot.DataSource = std::make_shared<TConstantSource>(TSnapshot::MaxBytes + 1);
        const auto manifest = PrepareSnapshotTransferManifest(snapshot);
        const auto magic = manifest.Metadata.substr(0, 8);
        ASSERT_TRUE(magic >= "MRFTS012" && magic <= "MRFTS022");
        ASSERT_TRUE(magic != complete);
        streamedMagics.insert(magic);
        const auto transferred = DecodeSnapshotTransferManifest(manifest, snapshot.DataSource);
        ASSERT_TRUE(transferred.DataSize() == snapshot.DataSize());
        ASSERT_TRUE(transferred.Voters == snapshot.Voters);
        ASSERT_TRUE(transferred.JointVoters == snapshot.JointVoters);
        ASSERT_EQ(transferred.StableConfiguration, snapshot.StableConfiguration);
        ASSERT_EQ(transferred.ConfigurationIndex, snapshot.ConfigurationIndex);
        ASSERT_EQ(transferred.ConfigurationTerm, snapshot.ConfigurationTerm);
        ASSERT_TRUE(transferred.PreviousVoters == snapshot.PreviousVoters);
        ASSERT_EQ(transferred.PreviousConfigurationIndex, snapshot.PreviousConfigurationIndex);
        ASSERT_EQ(transferred.PreviousJointIndex, snapshot.PreviousJointIndex);
        ASSERT_TRUE(transferred.ConfigurationTransitions == snapshot.ConfigurationTransitions);
    }
    ASSERT_EQ(streamedMagics.size(), samples.size());
}
TEST(Snapshots, snapshot_checksum_derives_from_payload_checksum) {
    // Crc32Combine matches a CRC over the concatenation, at every split.
    std::string bytes;
    for (unsigned i = 0; i < 1000; ++i) bytes.push_back(char((i * 131u + 7u) ^ (i >> 3)));
    for (size_t split : {size_t(0), size_t(1), size_t(7), size_t(500), size_t(999), bytes.size()}) {
        const auto first = std::string_view(bytes).substr(0, split);
        const auto second = std::string_view(bytes).substr(split);
        ASSERT_EQ(NSnapshotCodec::Crc32Combine(NSnapshotCodec::Checksum(first),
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
    ASSERT_EQ(payloadChecksum, NSnapshotCodec::Checksum(payload));
    const auto readsAfterPayload = source->Reads;
    ASSERT_TRUE(readsAfterPayload > 0);
    for (const auto& [transitions, history] : {std::pair{TSnapshot::MaxConfigurationTransitions, true},
            std::pair{TSnapshot::MaxLegacyConfigurationTransitions, true},
            std::pair{size_t(0), true}, std::pair{size_t(0), false}}) {
        const auto before = source->Reads;
        const auto derived = PrepareSnapshotEncoding(snapshot, transitions, history, payloadChecksum);
        ASSERT_EQ(source->Reads, before);
        const auto full = PrepareSnapshotEncoding(snapshot, transitions, history);
        ASSERT_EQ(PrepareSnapshotTransferManifest(snapshot, *derived).Checksum,
            PrepareSnapshotTransferManifest(snapshot, *full).Checksum);
        // The derived image decodes: its checksum covers metadata and payload.
        std::string image(size_t(SnapshotEncodingSize(*derived)), '\0');
        CopySnapshotEncodingRange(snapshot, *derived, 0, image.data(), image.size());
        const auto decoded = DecodeSnapshot(image);
        ASSERT_TRUE(decoded.Data == payload);
    }
}
TEST(Snapshots, streamed_snapshot_hard_limit_includes_metadata_and_checksum) {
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
    ASSERT_EQ(manifest.Metadata.size() + manifest.PayloadBytes + 4,
        TSnapshot::MaxStreamedBytes + (1 << 20));
    ASSERT_TRUE(manifest.Metadata.substr(0, 8) == "MRFTS012");
    auto decoded = DecodeSnapshotTransferManifest(manifest, aboveStreamedSource);
    ASSERT_TRUE(decoded.DataSize() == streamedPayload + (1 << 20));
    ASSERT_TRUE(aboveStreamedSource->Reads > 0);

    // One byte past the hard limit, counting metadata and checksum, is
    // rejected before the source is read.
    const auto maxPayload = TSnapshot::MaxLargeBytes - emptyManifest.Metadata.size() - 4;
    auto tooLargeSource = std::make_shared<TCountingSource>(maxPayload + 1);
    snapshot.DataSource = tooLargeSource;
    Reject([&] { PrepareSnapshotTransferManifest(snapshot); });
    ASSERT_EQ(tooLargeSource->Reads, 0);

    auto oversizedManifest = manifest;
    oversizedManifest.PayloadBytes = maxPayload + 1;
    Reject([&] { DecodeSnapshotTransferManifest(oversizedManifest, tooLargeSource); });
    ASSERT_EQ(tooLargeSource->Reads, 0);
}
TEST(Snapshots, disk_backends_recover_versioned_large_snapshots) {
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
            ASSERT_TRUE(bool(loaded && loaded->DataSource));
            ASSERT_TRUE(loaded->DataSize() == snapshot.DataSize());
            ASSERT_EQ(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
            ASSERT_EQ(byte[0], 'd');
        }
        {
            TFiles files;
            {
                TDiskState state(files.Name, 1);
                state.InstallSnapshot(snapshot);
            }
            TDiskState recovered(files.Name, 1);
            const auto loaded = recovered.GetSnapshot();
            ASSERT_TRUE(bool(loaded && loaded->DataSource));
            ASSERT_TRUE(loaded->DataSize() == snapshot.DataSize());
            ASSERT_EQ(loaded->ReadDataRange(loaded->DataSize() - 1, byte), 1);
            ASSERT_EQ(byte[0], 'd');
        }
    }
}
TEST(Snapshots, snapshot_store_rejects_oversized_files_and_temp_symlinks) {
    TFiles files;
    TSnapshotStore store(files.Name, 1);
    store.Save(Sample());
    const auto saved = store.Load();
    std::filesystem::create_symlink(files.Image(), files.Image() + ".tmp");
    Reject([&] { store.Save(Sample()); });
    ASSERT_TRUE(store.Load() == saved);
    std::filesystem::resize_file(files.Image(), TSnapshot::MaxStreamedBytes + 1);
    Reject([&] { store.Load(); });
    ASSERT_TRUE(std::filesystem::file_size(files.Image()) == TSnapshot::MaxStreamedBytes + 1);
}
TEST(Snapshots, snapshot_store_roundtrip_lock_and_corrupt_recovery) {
    TFiles files;
    std::optional<TSnapshot> loaded;
    {
        TSnapshotStore store(files.Name, 1);
        ASSERT_FALSE(store.Load().has_value());
        Reject([&] { TSnapshotStore second(files.Name, 1); });
        store.Save(Sample());
        loaded = store.Load();
        ASSERT_TRUE(loaded.has_value());
        ASSERT_TRUE(loaded->Data.empty());
        ASSERT_TRUE(bool(loaded->DataSource));
        ASSERT_TRUE(*loaded == Sample());
        store.Save(JointSample()); // Atomic replacement must not invalidate a loaded image.
        ASSERT_TRUE(loaded->MaterializeData() == Sample().Data);
    }
    ASSERT_TRUE(loaded->MaterializeData() == Sample().Data);
    std::ifstream input(files.Image(), std::ios::binary);
    std::string bytes(std::istreambuf_iterator<char>(input), {});
    input.close();
    bytes.back() ^= 1;
    { std::ofstream out(files.Image(), std::ios::binary); out.write(bytes.data(), bytes.size()); }
    TSnapshotStore store(files.Name, 1);
    Reject([&] { store.Load(); });
    std::ifstream after(files.Image(), std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == bytes);
}
// A checkpoint export renamed into place after a sync that did not happen:
// LazyFS's power loss leaves it empty (docs/kv-linearizability.md), and a
// device that drops some pages leaves it at full length with zeroes. Load
// must refuse both, so kv stops ("Cannot open checkpoint export") instead of
// restoring partial state, and must leave the file as it found it.
TEST(Snapshots, snapshot_store_rejects_empty_and_zeroed_page_exports) {
    TFiles files;
    const TSnapshot snapshot{5, 2, {1, 2, 3}, std::string(16384, 'k')};
    { TSnapshotStore store(files.Name, 1); store.Save(snapshot); }
    const auto read = [&] {
        std::ifstream input(files.Image(), std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), {});
    };
    const auto original = read();
    ASSERT_GT(original.size(), size_t(8192));
    auto zeroed = original;
    std::fill(zeroed.begin() + 4096, zeroed.end(), '\0'); // Only the first page reached the disk.
    for (const auto& [damaged, expected] : {std::pair{std::string(), "Invalid snapshot file type/size"},
                                            std::pair{zeroed, "Snapshot checksum mismatch"}}) {
        { std::ofstream output(files.Image(), std::ios::binary | std::ios::trunc); output << damaged; }
        TSnapshotStore store(files.Name, 1);
        std::string error;
        try { store.Load(); } catch (const std::exception& e) { error = e.what(); }
        ASSERT_TRUE(error.find(expected) != std::string::npos) << error;
        ASSERT_TRUE(read() == damaged);
    }
    { std::ofstream output(files.Image(), std::ios::binary | std::ios::trunc); output << original; }
    TSnapshotStore store(files.Name, 1);
    ASSERT_TRUE(store.Load().value() == snapshot);
}
TEST(Snapshots, snapshot_crash_at_each_publication_boundary) {
    using TStage = TSnapshotStore::EStage;
    for (bool initial : {false, true}) for (auto stage : {TStage::TempCreated, TStage::Written,
         TStage::FileSynced, TStage::Renamed, TStage::DirectorySynced}) {
        TFiles files;
        if (!initial) { TSnapshotStore store(files.Name, 1); store.Save(Sample()); }
        auto updated = Sample(); updated.Index = 3; updated.Data = "new committed state";
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TSnapshotStore store(files.Name, 1, [&](auto point) { if (point == stage) _exit(90); });
                store.Save(updated);
            } catch (...) { _exit(91); }
            _exit(92);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status)); ASSERT_EQ(WEXITSTATUS(status), 90);
        TSnapshotStore store(files.Name, 1);
        auto selected = store.Load();
        if (stage >= TStage::Renamed) ASSERT_TRUE(selected == std::optional<TSnapshot>{updated});
        else if (initial) ASSERT_FALSE(selected.has_value());
        else ASSERT_TRUE(selected == std::optional<TSnapshot>{Sample()});
    }
}
TEST(Snapshots, snapshot_publication_error_preserves_old_checkpoint) {
    TFiles files;
    { TSnapshotStore store(files.Name, 1); store.Save(Sample()); }
    TSnapshotStore store(files.Name, 1, [](auto stage) {
        if (stage == TSnapshotStore::EStage::Written) throw std::runtime_error("injected checkpoint failure");
    });
    auto updated = Sample(); updated.Index = 3;
    Reject([&] { store.Save(updated); });
    ASSERT_TRUE(store.Load() == std::optional<TSnapshot>{Sample()});
}
TEST(Snapshots, durable_kv_restart_restores_checkpoint_and_replays_only_tail) {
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
        ASSERT_EQ(state->LastLogIndex, 3);
    }
    auto state = std::make_shared<TDurableState>(files.Name, 1);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto kv = std::make_shared<TCountingKv>();
    TSnapshotStore store(files.Name, 1);
    auto snapshot = store.Load(); ASSERT_TRUE(snapshot.has_value());
    RestoreSnapshot(*snapshot, *raft, *kv);
    ASSERT_TRUE(Read(*kv, "a") == "one"); ASSERT_TRUE(Read(*kv, "b").empty());
    TRequestProcessor processor(raft, kv, {});
    processor.ProcessCommitted(); ASSERT_EQ(kv->Applied, 1);
    ASSERT_TRUE(Read(*kv, "b") == "tail");
    raft->ProcessTimeout(ITimeSource::Time{}); processor.ProcessCommitted();
    ASSERT_EQ(kv->Applied, 1);
    ASSERT_TRUE(Read(*kv, "a") == "one"); ASSERT_TRUE(Read(*kv, "b") == "tail");
    ASSERT_EQ(kv->LastAppliedIndex, 4);
    ASSERT_EQ(state->LastLogIndex, 4); // no compaction: every entry is retained
}
#endif
}
