#include <miniraft/persist.h>
#include <miniraft/configuration.h>
#include <miniraft/raft.h>
#include <miniraft/snapshot_codec.h>
#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <map>
#include <iterator>
#include <exception>
#ifndef _WIN32
#include <csignal>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif
#include <gtest/gtest.h>

namespace {
namespace fs = std::filesystem;
struct TFiles {
    fs::path Directory;
    std::string Name;
    TFiles() {
        static unsigned counter = 0;
        Directory = fs::temp_directory_path() /
            ("miniraft-recovery-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) +
             "-" + std::to_string(counter++));
        EXPECT_TRUE(fs::create_directory(Directory));
        Name = (Directory / "raft").string();
    }
    ~TFiles() { std::error_code ignored; fs::remove_all(Directory, ignored); }
    fs::path Path(const std::string& kind) const { return Name + "." + kind + ".1"; }
    void DowngradeRecords(uint64_t lastIndex) {
        std::ifstream entriesInput(Path("entries"), std::ios::binary);
        std::string encodedEntries{std::istreambuf_iterator<char>(entriesInput), std::istreambuf_iterator<char>()};
        std::string legacyEntries;
        size_t entryOffset = 0;
        for (uint64_t i = 0; i < lastIndex; ++i) {
            ASSERT_TRUE(entryOffset + sizeof(TLogEntry) <= encodedEntries.size());
            uint32_t len = 0;
            memcpy(&len, encodedEntries.data() + entryOffset + sizeof(uint32_t), sizeof(len));
            ASSERT_TRUE(entryOffset + len + sizeof(uint32_t) <= encodedEntries.size());
            legacyEntries.append(encodedEntries, entryOffset, len);
            entryOffset += size_t(len) + sizeof(uint32_t);
        }
        entriesInput.close();
        Rewrite("entries", legacyEntries);

        std::ifstream indexInput(Path("index"), std::ios::binary);
        std::string encodedIndex{std::istreambuf_iterator<char>(indexInput), std::istreambuf_iterator<char>()};
        std::string legacyIndex;
        for (uint64_t i = 0; i < lastIndex; ++i) {
            ASSERT_TRUE((i + 1) * 12 <= encodedIndex.size());
            uint64_t offset = 0;
            memcpy(&offset, encodedIndex.data() + size_t(i) * 12, sizeof(offset));
            offset -= i * sizeof(uint32_t); // Remove each prior entry's CRC trailer.
            legacyIndex.append(reinterpret_cast<const char*>(&offset), sizeof(offset));
        }
        indexInput.close();
        Rewrite("index", legacyIndex);
    }
    void WriteLegacyMetadata(uint64_t lastIndex, uint64_t term, uint32_t vote) {
        DowngradeRecords(lastIndex);

        std::ofstream file(Path("state"), std::ios::binary | std::ios::trunc);
        file.write(reinterpret_cast<const char*>(&lastIndex), sizeof(lastIndex));
        file.write(reinterpret_cast<const char*>(&term), sizeof(term));
        file.write(reinterpret_cast<const char*>(&vote), sizeof(vote));
        file.flush();
        ASSERT_TRUE(bool(file));
    }
    void WritePriorVersionedMetadata(uint64_t lastIndex, uint64_t term, uint32_t vote,
            uint64_t commitIndex, const std::vector<uint32_t>& voters) {
        DowngradeRecords(lastIndex);
        std::string metadata;
        NSnapshotCodec::Append(metadata, "MRFTL001");
        NSnapshotCodec::Put(metadata, 1, 4);
        NSnapshotCodec::Put(metadata, lastIndex, 8);
        NSnapshotCodec::Put(metadata, term, 8);
        NSnapshotCodec::Put(metadata, vote, 4);
        NSnapshotCodec::Put(metadata, commitIndex, 8);
        NSnapshotCodec::Put(metadata, voters.size(), 4);
        NSnapshotCodec::Put(metadata, 1, 4); // Trusted commit boundary; no record CRC flag existed yet.
        for (auto id : voters) NSnapshotCodec::Put(metadata, id, 4);
        NSnapshotCodec::Put(metadata, NSnapshotCodec::Checksum(metadata), 4);
        Rewrite("state", metadata);
    }
    void RepairMetadataChecksum() {
        std::ifstream input(Path("state"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        if (bytes.size() < 4 ||
            (bytes.substr(0, 8) != "MRFTL001" && bytes.substr(0, 8) != "MRFTL002" &&
                bytes.substr(0, 8) != "MRFTL003" && bytes.substr(0, 8) != "MRFTL004" &&
                bytes.substr(0, 8) != "MRFTL006" && bytes.substr(0, 8) != "MRFTL007")) return;
        const auto checksum = NSnapshotCodec::Checksum(std::string_view(bytes).substr(0, bytes.size() - 4));
        for (unsigned i = 0; i < 4; ++i) bytes[bytes.size() - 4 + i] = char(checksum >> (8 * i));
        input.close();
        std::ofstream output(Path("state"), std::ios::binary | std::ios::trunc);
        output.write(bytes.data(), bytes.size());
        output.flush();
        ASSERT_TRUE(bool(output));
    }
    void ClearCurrentMetadataVoterBinding() {
        std::ifstream input(Path("state"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), {}};
        ASSERT_TRUE(bytes.size() >= 92);
        ASSERT_TRUE(bytes.substr(0, 8) == "MRFTL007");
        uint32_t voterCount = 0;
        for (unsigned i = 0; i < 4; ++i)
            voterCount |= uint32_t(uint8_t(bytes[40 + i])) << (8 * i);
        // No generation reference and no compaction certificate.
        ASSERT_EQ(bytes.size(), 100 + 4 * voterCount);
        bytes.erase(88, 4 * voterCount);
        std::fill(bytes.begin() + 40, bytes.begin() + 44, '\0');
        Rewrite("state", bytes);
        RepairMetadataChecksum();
    }
    void Rewrite(const std::string& kind, const std::string& bytes) {
        std::ofstream output(Path(kind), std::ios::binary | std::ios::trunc);
        output.write(bytes.data(), bytes.size());
        output.flush();
        ASSERT_TRUE(bool(output));
    }
    void OverwriteEntry(uint64_t entryIndex, size_t fieldOffset, const void* value, size_t valueSize) {
        std::ifstream input(Path("entries"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        size_t recordOffset = 0;
        for (uint64_t i = 0; i < entryIndex; ++i) {
            uint32_t len = 0;
            ASSERT_TRUE(recordOffset + sizeof(uint32_t) * 2 <= bytes.size());
            memcpy(&len, bytes.data() + recordOffset + sizeof(uint32_t), sizeof(len));
            ASSERT_TRUE(len >= sizeof(TLogEntry));
            recordOffset += size_t(len) + sizeof(uint32_t);
            ASSERT_TRUE(recordOffset <= bytes.size());
        }
        uint32_t len = 0;
        ASSERT_TRUE(recordOffset + sizeof(uint32_t) * 2 <= bytes.size());
        memcpy(&len, bytes.data() + recordOffset + sizeof(uint32_t), sizeof(len));
        ASSERT_TRUE(len >= sizeof(TLogEntry) && recordOffset + len + sizeof(uint32_t) <= bytes.size());
        ASSERT_TRUE(fieldOffset <= len && valueSize <= len - fieldOffset);
        memcpy(bytes.data() + recordOffset + fieldOffset, value, valueSize);
        const auto checksum = NSnapshotCodec::Checksum(std::string_view(bytes).substr(recordOffset, len));
        for (unsigned i = 0; i < 4; ++i) bytes[recordOffset + len + i] = char(checksum >> (8 * i));
        input.close();
        Rewrite("entries", bytes);
    }
    template<class T> void OverwriteEntry(uint64_t entryIndex, size_t fieldOffset, T value) {
        OverwriteEntry(entryIndex, fieldOffset, &value, sizeof(value));
    }
    void OverwriteIndexOffset(uint64_t recordIndex, uint64_t offset) {
        std::ifstream input(Path("index"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        const auto start = size_t(recordIndex) * 12;
        ASSERT_TRUE(start + 12 <= bytes.size());
        memcpy(bytes.data() + start, &offset, sizeof(offset));
        const auto checksum = NSnapshotCodec::Checksum(std::string_view(bytes).substr(start, sizeof(offset)));
        for (unsigned i = 0; i < 4; ++i) bytes[start + sizeof(offset) + i] = char(checksum >> (8 * i));
        input.close();
        Rewrite("index", bytes);
    }
    void CorruptEntryChecksum(uint64_t entryIndex) {
        std::ifstream input(Path("entries"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        size_t recordOffset = 0;
        for (uint64_t i = 0; i < entryIndex; ++i) {
            uint32_t len = 0;
            memcpy(&len, bytes.data() + recordOffset + sizeof(uint32_t), sizeof(len));
            recordOffset += size_t(len) + sizeof(uint32_t);
        }
        uint32_t len = 0;
        memcpy(&len, bytes.data() + recordOffset + sizeof(uint32_t), sizeof(len));
        const auto checksumByte = recordOffset + len;
        ASSERT_TRUE(checksumByte < bytes.size());
        bytes[checksumByte] ^= 0x40;
        input.close();
        Rewrite("entries", bytes);
    }
    void CorruptIndexChecksum(uint64_t recordIndex) {
        std::ifstream input(Path("index"), std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        const auto checksumByte = size_t(recordIndex) * 12 + sizeof(uint64_t);
        ASSERT_TRUE(checksumByte < bytes.size());
        bytes[checksumByte] ^= 0x40;
        input.close();
        Rewrite("index", bytes);
    }
    void CorruptMetadataChecksum() {
        std::fstream file(Path("state"), std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(0, std::ios::end);
        auto size = file.tellg();
        ASSERT_TRUE(size >= std::streamoff(4));
        file.seekg(size - std::streamoff(1));
        char byte = 0;
        ASSERT_TRUE(bool(file.read(&byte, 1)));
        byte ^= 0x40;
        file.seekp(size - std::streamoff(1));
        file.write(&byte, 1);
        file.flush();
        ASSERT_TRUE(bool(file));
    }
    void Seed() {
        TDiskState state(Name, 1);
        state.CurrentTerm = 7;
        state.VotedFor = 2;
        for (uint64_t term : {2, 5}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            state.Append(entry);
        }
    }
    template<class T> void Overwrite(const std::string& kind, uint64_t offset, T value) {
        std::fstream file(Path(kind), std::ios::in | std::ios::out | std::ios::binary);
        file.seekp(offset);
        file.write(reinterpret_cast<const char*>(&value), sizeof(value));
        file.flush();
        ASSERT_TRUE(bool(file));
        file.close();
        if (kind == "state") RepairMetadataChecksum();
    }
    void RejectRecovery() {
        auto contents = [&] {
            std::map<std::string, std::string> result;
            for (auto& file : fs::directory_iterator(Directory)) {
                std::ifstream input(file.path(), std::ios::binary);
                result[file.path().filename().string()] =
                    std::string(std::istreambuf_iterator<char>(input), {});
            }
            return result;
        };
        const auto before = contents();
        bool rejected = false;
        try { TDiskState state(Name, 1); }
        catch (const std::runtime_error&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(before == contents());
    }
};

TEST(PersistRecovery, truncated_metadata_is_not_reset) {
    for (uint64_t size : {0, 1, 8, 16, 19}) {
        TFiles files;
        files.Seed();
        fs::resize_file(files.Path("state"), size);
        files.RejectRecovery();
        ASSERT_EQ(fs::file_size(files.Path("state")), size);
    }
}
TEST(PersistRecovery, oversized_metadata_is_rejected) {
    TFiles files;
    files.Seed();
    fs::resize_file(files.Path("state"), 21);
    files.RejectRecovery();
    ASSERT_EQ(fs::file_size(files.Path("state")), 21);
}
TEST(PersistRecovery, versioned_metadata_checksum_is_verified) {
    TFiles files;
    files.Seed();
    files.CorruptMetadataChecksum();
    files.RejectRecovery();
}
TEST(PersistRecovery, checksums_detect_log_and_index_record_corruption) {
    {
        TFiles files;
        files.Seed();
        std::ifstream metadata(files.Path("state"), std::ios::binary);
        std::string magic(8, '\0');
        ASSERT_TRUE(bool(metadata.read(magic.data(), magic.size())));
        ASSERT_TRUE(magic == "MRFTL007");
        uint32_t flags = 0;
        metadata.seekg(44);
        ASSERT_TRUE(bool(metadata.read(reinterpret_cast<char*>(&flags), sizeof(flags))));
        ASSERT_TRUE(flags & (1u << 1));
        files.CorruptEntryChecksum(0);
        files.RejectRecovery();
    }
    {
        TFiles files;
        files.Seed();
        files.CorruptIndexChecksum(0);
        files.RejectRecovery();
    }
}
TEST(PersistRecovery, versioned_metadata_persists_commit_and_voter_baseline) {
    TFiles fresh;
    auto freshState = std::make_shared<TDiskState>(fresh.Name, 1);
    {
        TRaft raft(freshState, 1, TNodeDict{});
        ASSERT_TRUE(freshState->GetBoundVoters() == (std::vector<uint32_t>{1}));
    }

    TFiles oldEmpty;
    { TDiskState state(oldEmpty.Name, 1); }
    oldEmpty.WriteLegacyMetadata(0, 1, 0);
    auto oldEmptyState = std::make_shared<TDiskState>(oldEmpty.Name, 1);
    {
        TRaft raft(oldEmptyState, 1, TNodeDict{});
        ASSERT_TRUE(oldEmptyState->GetBoundVoters() == (std::vector<uint32_t>{1}));
        ASSERT_TRUE(oldEmptyState->HasTrustedCommitIndex());
    }

    TFiles files;
    files.Seed();
    files.WriteLegacyMetadata(2, 7, 2);
    {
        TDiskState state(files.Name, 1);
        ASSERT_TRUE(state.SupportsCommitIndexPersistence());
        ASSERT_TRUE(state.SupportsVoterBinding());
        ASSERT_TRUE(state.HasUnboundRecoveredState());
        ASSERT_EQ(state.CommitIndex, 0); // Old metadata had no commit boundary.
        ASSERT_EQ(state.Get(1)->Term, 2); // Old entries and offsets remain readable.
        bool directBindRejected = false;
        try { state.BindVoters({1, 2, 3}); }
        catch (const std::exception&) { directBindRejected = true; }
        ASSERT_TRUE(directBindRejected);
        const auto beforePreflight = static_cast<TStateFields>(state);
        std::ifstream metadataBeforeInput(files.Path("state"), std::ios::binary);
        const std::string metadataBefore(std::istreambuf_iterator<char>(metadataBeforeInput), {});
        std::string reason = "stale diagnostic";
        ASSERT_FALSE(state.CanBindVotersFromTrustedBaseline({1, 3}, 1, &reason));
        ASSERT_TRUE(!reason.empty());
        ASSERT_TRUE(static_cast<TStateFields>(state) == beforePreflight);
        ASSERT_TRUE(state.GetBoundVoters().empty());
        std::ifstream metadataAfterRejectedInput(files.Path("state"), std::ios::binary);
        ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(metadataAfterRejectedInput), {}) == metadataBefore);

        reason = "stale diagnostic";
        ASSERT_TRUE(state.CanBindVotersFromTrustedBaseline({1, 2, 3}, 1, &reason));
        ASSERT_TRUE(reason.empty());
        ASSERT_TRUE(static_cast<TStateFields>(state) == beforePreflight);
        ASSERT_TRUE(state.GetBoundVoters().empty());
        std::ifstream metadataAfterPreflightInput(files.Path("state"), std::ios::binary);
        ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(metadataAfterPreflightInput), {}) == metadataBefore);

        state.BindVotersFromTrustedBaseline({1, 2, 3}, 1);
        ASSERT_EQ(state.CommitIndex, 1);
        ASSERT_TRUE(state.GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_FALSE(state.HasUnboundRecoveredState());
    }
    {
        TDiskState state(files.Name, 1);
        ASSERT_EQ(state.CommitIndex, 1);
        ASSERT_TRUE(state.GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_FALSE(state.HasUnboundRecoveredState());
    }

    TFiles priorVersioned;
    priorVersioned.Seed();
    priorVersioned.WritePriorVersionedMetadata(2, 7, 2, 1, {1, 2, 3});
    {
        TDiskState state(priorVersioned.Name, 1);
        ASSERT_EQ(state.CommitIndex, 1);
        ASSERT_TRUE(state.GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_EQ(state.Get(1)->Term, 2);
        ASSERT_EQ(state.Get(2)->Term, 5);
    }

    TFiles configured;
    {
        TDiskState state(configured.Name, 1);
        state.Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 1, 0, 0,
            {1, 2}, {1, 3}}));
    }
    {
        TDiskState state(configured.Name, 1);
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedBaseline({1, 2}, 0, &reason));
        ASSERT_TRUE(reason.find("configuration entries") != std::string::npos);
        ASSERT_TRUE(state.GetBoundVoters().empty());
    }

    TFiles unsupportedFlags;
    unsupportedFlags.Seed();
    unsupportedFlags.OverwriteEntry(0, sizeof(TMessage) + sizeof(uint64_t), uint64_t(1) << 40);
    unsupportedFlags.WriteLegacyMetadata(2, 7, 2);
    {
        TDiskState state(unsupportedFlags.Name, 1);
        std::ifstream metadataInput(unsupportedFlags.Path("state"), std::ios::binary);
        const std::string metadataBefore(std::istreambuf_iterator<char>(metadataInput), {});
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedBaseline({1, 2, 3}, 1, &reason));
        ASSERT_TRUE(reason.find("unsupported entry flags") != std::string::npos);
        ASSERT_TRUE(state.GetBoundVoters().empty());
        bool bindingRejected = false;
        try { state.BindVotersFromTrustedBaseline({1, 2, 3}, 1); }
        catch (const std::invalid_argument&) { bindingRejected = true; }
        ASSERT_TRUE(bindingRejected);
        std::ifstream metadataAfterInput(unsupportedFlags.Path("state"), std::ios::binary);
        ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(metadataAfterInput), {}) == metadataBefore);
    }
}
TEST(PersistRecovery, disk_legacy_membership_history_can_be_bound_and_recovered) {
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> active{2, 3, 4};
    {
        TFiles files;
        TStateFields before;
        {
            TDiskState state(files.Name, 1);
            state.CurrentTerm = 3;
            state.VotedFor = 4; // Added voters remain valid historical vote holders.
            state.Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0,
                original, active}));
            state.Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 2,
                original, active}));
            state.CommitIndex = 2;
            state.Commit();
            before = state;
        }

        {
            TDiskState state(files.Name, 1);
            std::string reason;
            ASSERT_FALSE(state.CanBindVotersFromTrustedHistory({1, 2, 5}, 2, &reason));
            ASSERT_TRUE(!reason.empty());
            ASSERT_TRUE(static_cast<TStateFields>(state) == before);
            ASSERT_TRUE(state.GetBoundVoters().empty());
            ASSERT_TRUE(state.CanBindVotersFromTrustedHistory(original, 2, &reason));
            ASSERT_TRUE(reason.empty());
            ASSERT_TRUE(static_cast<TStateFields>(state) == before);
            ASSERT_TRUE(state.GetBoundVoters().empty());

            state.BindVotersFromTrustedHistory(original, 2);
            ASSERT_TRUE(state.GetBoundVoters() == original);
            ASSERT_EQ(state.CommitIndex, 2);
            ASSERT_TRUE(state.HasTrustedCommitIndex());
        }

        TDiskState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.GetBoundVoters() == original);
        const auto scan = ScanConfigurationHistory(recovered,
            TConfigurationHistory::Stable(original, 0, 0, 0, 0), 2);
        ASSERT_TRUE(scan.Committed.OldVoters() == active);
        ASSERT_FALSE(scan.Committed.IsJoint());
    }

    {
        TFiles files;
        {
            TDiskState state(files.Name, 1);
            state.BindVoters(original);
            state.CurrentTerm = 3;
            state.Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0,
                original, active}));
            state.Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 2,
                original, active}));
            state.CommitIndex = 2;
            state.Commit();

            TSnapshot snapshot{2, 3, active, "compacted membership image"};
            snapshot.StableConfiguration = true;
            snapshot.ConfigurationIndex = 2;
            snapshot.ConfigurationTerm = 3;
            snapshot.PreviousVoters = original;
            snapshot.PreviousJointIndex = 1;
            snapshot.PreviousJointTerm = 2;
            snapshot.ConfigurationTransitions.push_back({original, active, 0, 0, 1, 2, 2, 3});
            state.InstallSnapshot(snapshot);
            state.VotedFor = 4;
            state.Commit();
        }

        TDiskState state(files.Name, 1);
        ASSERT_TRUE(state.GetBoundVoters() == original);
        ASSERT_EQ(state.VotedFor, 4);
        ASSERT_TRUE(state.GetSnapshot() && state.GetSnapshot()->StableConfiguration);
        ASSERT_TRUE(state.GetSnapshot()->Voters == active);
        const auto scan = ScanConfigurationHistory(state,
            TConfigurationHistory::FromStableSnapshot(*state.GetSnapshot()), 2);
        ASSERT_TRUE(scan.Committed.OldVoters() == active);
        ASSERT_FALSE(scan.Committed.IsJoint());
    }
}
TEST(PersistRecovery, disk_truncated_snapshot_history_can_use_trusted_external_anchor) {
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> active{2, 3, 4};
    auto trustedHistory = TConfigurationHistory::Stable(original, 0, 0, 0, 0);
    trustedHistory = trustedHistory.Advance(1, EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, original, active}));
    trustedHistory = trustedHistory.Advance(2, EncodeConfigurationEntry({
        EConfigurationPhase::Stable, 3, 1, 2, original, active}));

    TSnapshot truncated{2, 3, active, "truncated snapshot history"};
    truncated.StableConfiguration = true;
    truncated.ConfigurationIndex = 2;
    truncated.ConfigurationTerm = 3;
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        state.BindVoters(original);
        state.CurrentTerm = 3;
        state.VotedFor = 1;
        state.Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0,
            original, active}));
        state.Append(EncodeConfigurationEntry({EConfigurationPhase::Stable, 3, 1, 2,
            original, active}));
        state.CommitIndex = 2;
        state.Commit();
        state.InstallSnapshot(truncated);
        auto tail = NewHoldedMessage<TLogEntry>();
        tail->Term = 3;
        state.Append(tail);
        state.CommitIndex = 3;
        state.Commit();
    }
    files.ClearCurrentMetadataVoterBinding();

    {
        TDiskState state(files.Name, 1);
        ASSERT_TRUE(state.GetBoundVoters().empty());
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory(original, 3, &reason));
        ASSERT_TRUE(!reason.empty());
        ASSERT_TRUE(state.CanBindVotersFromTrustedHistory(original, 3, trustedHistory, &reason));
        ASSERT_TRUE(reason.empty());
        ASSERT_TRUE(state.GetBoundVoters().empty());

        state.BindVotersFromTrustedHistory(original, 3, trustedHistory);
        ASSERT_TRUE(state.GetBoundVoters() == original);
        ASSERT_TRUE(state.GetSnapshot()->ConfigurationTransitions ==
            trustedHistory.ConfigurationTransitions());
    }

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetBoundVoters() == original);
    const auto baseline = TConfigurationHistory::FromStableSnapshot(*recovered.GetSnapshot());
    const auto scan = ScanCommittedConfigurationHistory(recovered, baseline);
    ASSERT_TRUE(scan.Committed.OldVoters() == active);
    ASSERT_FALSE(scan.Committed.IsJoint());
    ASSERT_FALSE(scan.HasUncommittedConfiguration());
}
TEST(PersistRecovery, disk_vote_outside_original_binding_requires_a_known_peer) {
    // A node may vote for any up-to-date candidate, including a peer that
    // only a configuration it has not received makes a voter. Raft accepts
    // the stored vote when it names a configured peer and rejects any other.
    struct TNull : INode {
        void Send(TMessageHolder<TMessage>) override {}
        void Drain() override {}
    };
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        state.BindVoters({1, 2, 3});
        state.CurrentTerm = 2;
        state.VotedFor = 4;
        state.Commit();
    }
    auto voters = TNodeDict{{2, std::make_shared<TNull>()}, {3, std::make_shared<TNull>()}};
    {
        auto recovered = std::make_shared<TDiskState>(files.Name, 1);
        bool rejected = false;
        try { TRaft raft(recovered, 1, voters); }
        catch (const std::exception&) { rejected = true; }
        ASSERT_TRUE(rejected);
    }
    auto withPeer = voters;
    withPeer.emplace(4, std::make_shared<TNull>());
    auto recovered = std::make_shared<TDiskState>(files.Name, 1);
    TRaft raft(recovered, 1, withPeer, std::vector<uint32_t>{4});
    ASSERT_EQ(recovered->VotedFor, 4);
}
TEST(PersistRecovery, disk_snapshot_generation_recovers_suffix_and_replaces_conflict) {
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        ASSERT_TRUE(state.SupportsSnapshots());
        ASSERT_TRUE(state.SupportsInstallSnapshot());
        state.BindVoters({1, 2, 3});
        state.CurrentTerm = 7;
        state.VotedFor = 2;
        for (uint64_t term : {2, 5}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            state.Append(entry);
        }
        state.CommitIndex = 1;
        state.Commit();
        TSnapshot first{1, 2, {2, 3}, "first image"};
        first.StableConfiguration = true;
        first.ConfigurationIndex = 1;
        first.ConfigurationTerm = 2;
        state.InstallSnapshot(first);
        ASSERT_EQ(state.SnapshotIndex, 1);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.LogTerm(1), 2);
        ASSERT_FALSE(state.Get(1));
        ASSERT_EQ(state.Get(2)->Term, 5);
        ASSERT_EQ(fs::file_size(files.Path("entries")), 0);
        ASSERT_EQ(fs::file_size(files.Path("index")), 0);
        ASSERT_EQ(fs::file_size(files.Name + ".entries.1.g1"), sizeof(TLogEntry) + sizeof(uint32_t));
        std::ifstream storedSnapshot(files.Name + ".state.1.snapshot.g1", std::ios::binary);
        const std::string storedBytes{std::istreambuf_iterator<char>(storedSnapshot),
            std::istreambuf_iterator<char>()};
        ASSERT_TRUE(storedBytes == EncodeSnapshot(first));
    }
    {
        TDiskState state(files.Name, 1);
        TSnapshot expectedFirst{1, 2, {2, 3}, "first image"};
        expectedFirst.StableConfiguration = true;
        expectedFirst.ConfigurationIndex = 1;
        expectedFirst.ConfigurationTerm = 2;
        const auto recoveredSnapshot = state.GetSnapshot();
        ASSERT_TRUE(recoveredSnapshot && *recoveredSnapshot == expectedFirst);
#ifdef __linux__
        ASSERT_TRUE(recoveredSnapshot->Data.empty());
        ASSERT_TRUE(bool(recoveredSnapshot->DataSource));
#endif
        ASSERT_TRUE(state.GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
        ASSERT_EQ(state.LastLogTerm, 5);
        state.RemoveLast();
        ASSERT_EQ(state.LastLogIndex, 1);
        ASSERT_EQ(state.LastLogTerm, 2);
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = 7;
        state.Append(entry);
        ASSERT_EQ(state.Get(2)->Term, 7);
        TSnapshot replacement{2, 5, {2, 3}, "replacement image"};
        replacement.StableConfiguration = true;
        replacement.ConfigurationIndex = 1;
        replacement.ConfigurationTerm = 2;
        state.InstallSnapshot(replacement);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.LastLogTerm, 5);
        ASSERT_FALSE(state.Get(2));
    }
    TDiskState recovered(files.Name, 1);
    TSnapshot expectedReplacement{2, 5, {2, 3}, "replacement image"};
    expectedReplacement.StableConfiguration = true;
    expectedReplacement.ConfigurationIndex = 1;
    expectedReplacement.ConfigurationTerm = 2;
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == expectedReplacement);
    ASSERT_TRUE(recovered.GetBoundVoters() == (std::vector<uint32_t>{1, 2, 3}));
    ASSERT_EQ(recovered.SnapshotIndex, 2);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_EQ(recovered.LogTerm(2), 5);
    ASSERT_FALSE(recovered.Get(2));
    auto afterSnapshot = NewHoldedMessage<TLogEntry>();
    afterSnapshot->Term = 7;
    recovered.Append(afterSnapshot);
    ASSERT_EQ(recovered.LastLogIndex, 3);
    ASSERT_EQ(recovered.Get(3)->Term, 7);
    TDiskState afterAppend(files.Name, 1);
    ASSERT_EQ(afterAppend.SnapshotIndex, 2);
    ASSERT_EQ(afterAppend.LastLogIndex, 3);
    ASSERT_EQ(afterAppend.LastLogTerm, 7);
    ASSERT_EQ(afterAppend.Get(3)->Term, 7);
}
TEST(PersistRecovery, disk_suffix_replacement_publishes_one_generation) {
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        state.CurrentTerm = 7;
        state.VotedFor = 2;
        for (uint64_t term : {2, 5}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            state.Append(entry);
        }
        state.CommitIndex = 1;
        state.Commit();
    }

    std::array<uint32_t, 7> stageCounts{};
    {
        TDiskState state(files.Name, 1, [&](TDiskState::ECommitStage stage) {
            ++stageCounts.at(static_cast<size_t>(stage));
        });
        std::vector<TMessageHolder<TLogEntry>> replacement;
        for (uint64_t term : {6, 7}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            replacement.push_back(std::move(entry));
        }
        state.ReplaceSuffixAndAppendBatch(2, replacement, 3);
        ASSERT_EQ(state.LastLogIndex, 3);
        ASSERT_EQ(state.LastLogTerm, 7);
        ASSERT_EQ(state.CommitIndex, 3);
        ASSERT_EQ(state.Get(1)->Term, 2);
        ASSERT_EQ(state.Get(2)->Term, 6);
        ASSERT_EQ(state.Get(3)->Term, 7);
    }
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::EntriesPublished)], 1);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::SnapshotIndexPublished)], 1);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::SnapshotImagePublished)], 0);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::LogFilesSynced)], 1);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::MetadataFileSynced)], 1);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::MetadataRenamed)], 1);
    ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::DirectorySynced)], 1);

    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 3);
    ASSERT_EQ(recovered.LastLogTerm, 7);
    ASSERT_EQ(recovered.CommitIndex, 3);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 6);
    ASSERT_EQ(recovered.Get(3)->Term, 7);
    ASSERT_FALSE(bool(recovered.GetSnapshot()));
}
// A follower's ordinary append arrives as a replacement starting at the log end.
// It removes nothing, so it must not rewrite the retained log or snapshot.
TEST(PersistRecovery, disk_append_at_log_end_does_not_rewrite_generation) {
    for (const bool compacted : {false, true}) {
        TFiles files;
        std::array<size_t, 7> stageCounts{};
        bool counting = false;
        {
            TDiskState state(files.Name, 1, [&](TDiskState::ECommitStage stage) {
                if (counting) ++stageCounts.at(static_cast<size_t>(stage));
            });
            state.CurrentTerm = 7;
            for (uint64_t term : {2, 5}) {
                auto entry = NewHoldedMessage<TLogEntry>();
                entry->Term = term;
                state.Append(entry);
            }
            if (compacted) {
                state.CommitIndex = 1;
                state.Commit();
                state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "retained checkpoint"});
            }
            counting = true;
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = 7;
            state.ReplaceSuffixAndAppendBatch(3, {entry}, 2);
            ASSERT_EQ(state.LastLogIndex, 3);
            ASSERT_EQ(state.CommitIndex, 2);
        }
        ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::EntriesPublished)], 0);
        ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::SnapshotImagePublished)], 0);
        ASSERT_EQ(stageCounts[static_cast<size_t>(TDiskState::ECommitStage::DirectorySynced)], 1);

        TDiskState recovered(files.Name, 1);
        ASSERT_EQ(recovered.LastLogIndex, 3);
        ASSERT_EQ(recovered.LastLogTerm, 7);
        ASSERT_EQ(recovered.CommitIndex, 2);
        ASSERT_EQ(recovered.Get(2)->Term, 5);
        ASSERT_EQ(recovered.Get(3)->Term, 7);
        ASSERT_EQ(bool(recovered.GetSnapshot()), compacted);
    }
}
TEST(PersistRecovery, disk_suffix_replacement_preserves_installed_snapshot) {
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        state.CurrentTerm = 7;
        state.VotedFor = 2;
        for (uint64_t term : {2, 5}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            state.Append(entry);
        }
        state.CommitIndex = 1;
        state.Commit();
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "retained checkpoint"});
        std::vector<TMessageHolder<TLogEntry>> replacement;
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = 7;
        replacement.push_back(std::move(entry));
        state.ReplaceSuffixAndAppendBatch(2, replacement, 2);
        ASSERT_EQ(state.SnapshotIndex, 1);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.CommitIndex, 2);
        ASSERT_EQ(state.Get(2)->Term, 7);
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(bool(recovered.GetSnapshot()));
    ASSERT_EQ(recovered.GetSnapshot()->Index, 1);
    ASSERT_TRUE(recovered.GetSnapshot()->MaterializeData() == "retained checkpoint");
    ASSERT_EQ(recovered.SnapshotIndex, 1);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 7);
}
TEST(PersistRecovery, disk_snapshot_generation_rejects_corrupt_image_without_rewriting) {
    TFiles files;
    files.Seed();
    {
        TDiskState state(files.Name, 1);
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
    }
    fs::resize_file(files.Name + ".state.1.snapshot.g1", 4);
    files.RejectRecovery();
}
#ifndef _WIN32
TEST(PersistRecovery, snapshot_generation_temp_symlinks_do_not_modify_targets) {
    for (const std::string kind : {"entries", "index", "snapshot"}) {
        TFiles files;
        files.Seed();
        const auto victimPath = files.Directory / "symlink-target";
        const std::string originalContents = "leave this file untouched";
        {
            std::ofstream victim(victimPath, std::ios::binary);
            victim.write(originalContents.data(), originalContents.size());
            ASSERT_TRUE(bool(victim));
        }
        const auto tempPath = kind == "entries" ? files.Name + ".entries.1.g1.tmp" :
            kind == "index" ? files.Name + ".index.1.g1.tmp" : files.Name + ".state.1.snapshot.g1.tmp";
        fs::create_symlink(victimPath, tempPath);

        const TSnapshot expected{1, 2, {1, 2}, "safe image"};
        {
            TDiskState state(files.Name, 1);
            state.InstallSnapshot(expected);
        }

        std::ifstream victim(victimPath, std::ios::binary);
        const std::string actualContents{std::istreambuf_iterator<char>(victim), {}};
        ASSERT_TRUE(actualContents == originalContents);
        ASSERT_FALSE(fs::is_symlink(files.Name + ".entries.1.g1"));
        ASSERT_FALSE(fs::is_symlink(files.Name + ".index.1.g1"));
        ASSERT_FALSE(fs::is_symlink(files.Name + ".state.1.snapshot.g1"));

        TDiskState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == expected);
        ASSERT_EQ(recovered.SnapshotIndex, 1);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        ASSERT_EQ(recovered.Get(2)->Term, 5);
    }
}

TEST(PersistRecovery, snapshot_reclaim_does_not_truncate_symlinked_base_log) {
    TFiles files;
    files.Seed();
    const auto entriesPath = files.Path("entries");
    const auto victimPath = files.Directory / "base-log-target";
    fs::copy_file(entriesPath, victimPath);
    std::ifstream original(victimPath, std::ios::binary);
    const std::string originalContents{std::istreambuf_iterator<char>(original), {}};

    const TSnapshot snapshot{3, 7, {1, 2}, "safe image"};
    {
        TDiskState state(files.Name, 1);
        // Replace the path after the state has opened its original log handle
        // to exercise the reclamation check independently of startup checks.
        fs::remove(entriesPath);
        fs::create_symlink(victimPath, entriesPath);
        state.InstallSnapshot(snapshot);
    }

    std::ifstream victim(victimPath, std::ios::binary);
    const std::string actualContents{std::istreambuf_iterator<char>(victim), {}};
    ASSERT_TRUE(actualContents == originalContents);
    ASSERT_TRUE(fs::is_symlink(entriesPath));
    fs::remove(entriesPath);
    std::ofstream replacement(entriesPath, std::ios::binary);
    ASSERT_TRUE(bool(replacement));
    replacement.close();
    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
    ASSERT_EQ(recovered.SnapshotIndex, 3);
    ASSERT_EQ(recovered.LastLogIndex, 3);
}

TEST(PersistRecovery, disk_storage_rejects_symlinked_paths) {
    for (const std::string kind : {"entries", "index", "state"}) {
        TFiles files;
        files.Seed();
        const auto storagePath = files.Path(kind);
        const auto victimPath = files.Directory / (kind + "-target");
        fs::copy_file(storagePath, victimPath);
        std::ifstream original(victimPath, std::ios::binary);
        const std::string originalContents{std::istreambuf_iterator<char>(original), {}};
        fs::remove(storagePath);
        fs::create_symlink(victimPath, storagePath);

        bool rejected = false;
        try { TDiskState state(files.Name, 1); }
        catch (const std::runtime_error&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(fs::is_symlink(storagePath));
        std::ifstream victim(victimPath, std::ios::binary);
        const std::string actualContents{std::istreambuf_iterator<char>(victim), {}};
        ASSERT_TRUE(actualContents == originalContents);
    }

    TFiles fresh;
    const auto danglingPath = fresh.Path("entries");
    const auto absentTarget = fresh.Directory / "not-created";
    fs::create_symlink(absentTarget, danglingPath);
    bool rejected = false;
    try { TDiskState state(fresh.Name, 1); }
    catch (const std::runtime_error&) { rejected = true; }
    ASSERT_TRUE(rejected);
    ASSERT_TRUE(fs::is_symlink(danglingPath));
    ASSERT_FALSE(fs::exists(absentTarget));

    TFiles snapshotFiles;
    snapshotFiles.Seed();
    {
        TDiskState state(snapshotFiles.Name, 1);
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "stored image"});
    }
    const auto snapshotPath = snapshotFiles.Name + ".state.1.snapshot.g1";
    const auto snapshotVictim = snapshotFiles.Directory / "snapshot-target";
    fs::copy_file(snapshotPath, snapshotVictim);
    std::ifstream originalSnapshot(snapshotVictim, std::ios::binary);
    const std::string originalSnapshotContents{
        std::istreambuf_iterator<char>(originalSnapshot), {}};
    fs::remove(snapshotPath);
    fs::create_symlink(snapshotVictim, snapshotPath);
    rejected = false;
    try { TDiskState recovered(snapshotFiles.Name, 1); }
    catch (const std::runtime_error&) { rejected = true; }
    ASSERT_TRUE(rejected);
    ASSERT_TRUE(fs::is_symlink(snapshotPath));
    std::ifstream snapshotTarget(snapshotVictim, std::ios::binary);
    const std::string actualSnapshotContents{
        std::istreambuf_iterator<char>(snapshotTarget), {}};
    ASSERT_TRUE(actualSnapshotContents == originalSnapshotContents);
}
#endif
TEST(PersistRecovery, disk_compacted_entries_keep_record_checksums) {
    TFiles files;
    files.Seed();
    {
        TDiskState state(files.Name, 1);
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "compacted image"});
    }
    const auto entriesPath = files.Name + ".entries.1.g1";
    std::fstream entries(entriesPath, std::ios::in | std::ios::out | std::ios::binary);
    entries.seekg(sizeof(TLogEntry));
    char checksumByte = 0;
    ASSERT_TRUE(bool(entries.read(&checksumByte, 1)));
    checksumByte ^= 0x20;
    entries.seekp(sizeof(TLogEntry));
    ASSERT_TRUE(bool(entries.write(&checksumByte, 1)));
    entries.flush();
    ASSERT_TRUE(bool(entries));
    entries.close();
    files.RejectRecovery();
}
TEST(PersistRecovery, previous_snapshot_metadata_version_remains_readable) {
    TFiles files;
    files.Seed();
    std::ifstream originalInput(files.Path("entries"), std::ios::binary);
    std::string originalEntries{std::istreambuf_iterator<char>(originalInput), std::istreambuf_iterator<char>()};
    {
        TDiskState state(files.Name, 1);
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "MRFTL003 snapshot"});
    }
    files.Rewrite("entries", originalEntries);
    const uint64_t retainedOffset = sizeof(TLogEntry) + sizeof(uint32_t);
    std::string previousIndex;
    previousIndex.append(reinterpret_cast<const char*>(&retainedOffset), sizeof(retainedOffset));
    NSnapshotCodec::Put(previousIndex,
        NSnapshotCodec::Checksum(std::string_view(reinterpret_cast<const char*>(&retainedOffset), sizeof(retainedOffset))),
        sizeof(uint32_t));
    {
        std::ofstream index(files.Name + ".index.1.g1", std::ios::binary | std::ios::trunc);
        index.write(previousIndex.data(), previousIndex.size());
        ASSERT_TRUE(bool(index));
    }
    std::string metadata;
    NSnapshotCodec::Append(metadata, "MRFTL003");
    NSnapshotCodec::Put(metadata, 3, 4);
    NSnapshotCodec::Put(metadata, 2, 8); // Last log index.
    NSnapshotCodec::Put(metadata, 7, 8); // Current term.
    NSnapshotCodec::Put(metadata, 2, 4); // Voted for.
    NSnapshotCodec::Put(metadata, 1, 8); // Commit index.
    NSnapshotCodec::Put(metadata, 0, 4); // No voter binding.
    NSnapshotCodec::Put(metadata, 3, 4); // Trusted commit + checksummed records.
    NSnapshotCodec::Put(metadata, 1, 8); // Index generation.
    NSnapshotCodec::Put(metadata, 2, 8); // First retained index.
    NSnapshotCodec::Put(metadata, 1, 8); // Snapshot index.
    NSnapshotCodec::Put(metadata, 2, 8); // Snapshot term.
    NSnapshotCodec::Put(metadata, NSnapshotCodec::Checksum(metadata), 4);
    files.Rewrite("state", metadata);

    TDiskState recovered(files.Name, 1);
    const TSnapshot expected{1, 2, {1, 2}, "MRFTL003 snapshot"};
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == expected);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
}
TEST(PersistRecovery, mrtfl004_metadata_remains_readable) {
    TFiles files;
    files.Seed();
    std::ifstream originalInput(files.Path("entries"), std::ios::binary);
    std::string originalEntries{std::istreambuf_iterator<char>(originalInput), std::istreambuf_iterator<char>()};
    {
        TDiskState state(files.Name, 1);
        state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "MRFTL004 snapshot"});
    }
    files.Rewrite("entries", originalEntries);
    const uint64_t retainedOffset = sizeof(TLogEntry) + sizeof(uint32_t);
    std::string previousIndex;
    previousIndex.append(reinterpret_cast<const char*>(&retainedOffset), sizeof(retainedOffset));
    NSnapshotCodec::Put(previousIndex,
        NSnapshotCodec::Checksum(std::string_view(reinterpret_cast<const char*>(&retainedOffset), sizeof(retainedOffset))),
        sizeof(uint32_t));
    {
        std::ofstream index(files.Name + ".index.1.g1", std::ios::binary | std::ios::trunc);
        index.write(previousIndex.data(), previousIndex.size());
        ASSERT_TRUE(bool(index));
    }
    std::string metadata;
    NSnapshotCodec::Append(metadata, "MRFTL004");
    NSnapshotCodec::Put(metadata, 4, 4);
    NSnapshotCodec::Put(metadata, 2, 8); // Last log index.
    NSnapshotCodec::Put(metadata, 7, 8); // Current term.
    NSnapshotCodec::Put(metadata, 2, 4); // Voted for.
    NSnapshotCodec::Put(metadata, 1, 8); // Commit index.
    NSnapshotCodec::Put(metadata, 0, 4); // No voter binding.
    NSnapshotCodec::Put(metadata, 3, 4); // Trusted commit + checksummed records.
    NSnapshotCodec::Put(metadata, 0, 8); // MRFTL004 has no entries generation.
    NSnapshotCodec::Put(metadata, 1, 8); // Index/snapshot generation.
    NSnapshotCodec::Put(metadata, 2, 8); // First retained index.
    NSnapshotCodec::Put(metadata, 1, 8); // Snapshot index.
    NSnapshotCodec::Put(metadata, 2, 8); // Snapshot term.
    NSnapshotCodec::Put(metadata, NSnapshotCodec::Checksum(metadata), 4);
    files.Rewrite("state", metadata);

    TDiskState recovered(files.Name, 1);
    const TSnapshot expected{1, 2, {1, 2}, "MRFTL004 snapshot"};
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == expected);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
}
// MRFTL006 is MRFTL007 without the trailing compaction-certificate field.
TEST(PersistRecovery, mrftl006_metadata_recovers_without_certificate_and_upgrades) {
    TFiles files;
    files.Seed();
    const TSnapshot snapshot{1, 2, {1, 2}, "MRFTL006 snapshot"};
    {
        TDiskState state(files.Name, 1);
        state.InstallSnapshot(snapshot);
    }
    std::string current;
    { std::ifstream input(files.Path("state"), std::ios::binary); current.assign(std::istreambuf_iterator<char>(input), {}); }
    ASSERT_TRUE(current.substr(0, 8) == "MRFTL007");
    ASSERT_TRUE(current.substr(current.size() - 8, 4) == std::string(4, '\0')); // No certificate.
    const auto downgrade = [&](bool keepMarker) {
        std::string bytes = current.substr(0, current.size() - (keepMarker ? 4 : 8));
        bytes.replace(0, 8, "MRFTL006");
        for (unsigned i = 0; i < 4; ++i) bytes[8 + i] = char(i == 0 ? 6 : 0);
        NSnapshotCodec::Put(bytes, NSnapshotCodec::Checksum(bytes), 4);
        return bytes;
    };
    files.Rewrite("state", downgrade(false));
    {
        TDiskState state(files.Name, 1);
        ASSERT_TRUE(state.GetSnapshot() && *state.GetSnapshot() == snapshot);
        ASSERT_FALSE(state.GetSnapshotCompactionCertificate().has_value());
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.Get(2)->Term, 5);
        state.Commit();
    }
    std::string upgraded;
    { std::ifstream input(files.Path("state"), std::ios::binary); upgraded.assign(std::istreambuf_iterator<char>(input), {}); }
    ASSERT_TRUE(upgraded == current);
    // The previous version with the new field appended is not valid.
    files.Rewrite("state", downgrade(true));
    files.RejectRecovery();
}
TEST(PersistRecovery, disk_append_rejects_invalid_or_nonmonotonic_terms_before_mutation) {
    TFiles files;
    files.Seed();
    TDiskState state(files.Name, 1);
    for (uint64_t term : {uint64_t(0), uint64_t(4), uint64_t(8)}) {
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = term;
        bool rejected = false;
        try { state.Append(entry); }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.LastLogTerm, 5);
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
}
TEST(PersistRecovery, disk_append_batch_publishes_once_and_recovers_commit_boundary) {
    TFiles files;
    files.Seed();
    std::vector<TDiskState::ECommitStage> stages;
    {
        TDiskState state(files.Name, 1, [&](auto stage) { stages.push_back(stage); });
        stages.clear();
        std::vector<TMessageHolder<TLogEntry>> entries;
        for (unsigned i = 0; i < 3; ++i) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = 7;
            entries.push_back(entry);
        }
        state.AppendBatchAndCommit(entries, 3);
        ASSERT_EQ(state.LastLogIndex, 5);
        ASSERT_EQ(state.CommitIndex, 3);
        ASSERT_TRUE((stages == std::vector<TDiskState::ECommitStage>{
            TDiskState::ECommitStage::LogFilesSynced,
            TDiskState::ECommitStage::MetadataFileSynced,
            TDiskState::ECommitStage::MetadataRenamed,
            TDiskState::ECommitStage::DirectorySynced}));
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 5);
    ASSERT_EQ(recovered.CommitIndex, 3);
    for (uint64_t index = 3; index <= 5; ++index)
        ASSERT_EQ(recovered.Get(index)->Term, 7);
}
#ifndef _WIN32
TEST(PersistRecovery, disk_append_batch_crash_publishes_old_or_new_prefix) {
    const TDiskState::ECommitStage stages[] = {
        TDiskState::ECommitStage::LogFilesSynced,
        TDiskState::ECommitStage::MetadataFileSynced,
        TDiskState::ECommitStage::MetadataRenamed,
        TDiskState::ECommitStage::DirectorySynced,
    };
    for (const auto stage : stages) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDiskState state(files.Name, 1, [stage](auto reached) {
                    if (reached == stage) _exit(80 + static_cast<int>(stage));
                });
                std::vector<TMessageHolder<TLogEntry>> entries;
                for (unsigned i = 0; i < 2; ++i) {
                    auto entry = NewHoldedMessage<TLogEntry>();
                    entry->Term = 7;
                    entries.push_back(entry);
                }
                state.AppendBatchAndCommit(entries, 3);
            } catch (...) { _exit(90); }
            _exit(91);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 80 + static_cast<int>(stage));

        TDiskState recovered(files.Name, 1);
        const bool published = stage == TDiskState::ECommitStage::MetadataRenamed ||
            stage == TDiskState::ECommitStage::DirectorySynced;
        ASSERT_EQ(recovered.LastLogIndex, published ? 4 : 2);
        ASSERT_EQ(recovered.CommitIndex, published ? 3 : 0);
        ASSERT_EQ(recovered.LastLogTerm, published ? 7 : 5);
        if (published) {
            ASSERT_EQ(recovered.Get(3)->Term, 7);
            ASSERT_EQ(recovered.Get(4)->Term, 7);
        }
    }
}

TEST(PersistRecovery, snapshot_generation_crashes_publish_old_or_new_complete_image) {
    const TDiskState::ECommitStage stages[] = {
        TDiskState::ECommitStage::EntriesPublished,
        TDiskState::ECommitStage::SnapshotIndexPublished,
        TDiskState::ECommitStage::SnapshotImagePublished,
        TDiskState::ECommitStage::LogFilesSynced,
        TDiskState::ECommitStage::MetadataFileSynced,
        TDiskState::ECommitStage::MetadataRenamed,
        TDiskState::ECommitStage::DirectorySynced,
    };
    for (const bool replacing : {false, true}) for (const auto stage : stages) {
        TFiles files;
        files.Seed();
        const TSnapshot previous{1, 2, {1, 2}, "previous durable image"};
        const TSnapshot replacement = replacing
            ? TSnapshot{2, 5, {1, 2}, "replacement durable image"}
            : TSnapshot{1, 2, {1, 2}, "durable image"};
        {
            TDiskState state(files.Name, 1);
            auto suffix = NewHoldedMessage<TLogEntry>();
            suffix->Term = 7;
            state.Append(suffix);
            state.CommitIndex = 2;
            state.Commit();
            if (replacing) state.InstallSnapshot(previous);
        }
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDiskState state(files.Name, 1, [stage](TDiskState::ECommitStage reached) {
                    if (reached == stage) _exit(120 + static_cast<int>(stage));
                });
                state.InstallSnapshot(replacement);
            } catch (...) { _exit(130); }
            _exit(131);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 120 + static_cast<int>(stage));
        const bool published = stage == TDiskState::ECommitStage::MetadataRenamed ||
            stage == TDiskState::ECommitStage::DirectorySynced;
        const auto generation = replacing ? 2 : 1;
        const auto uncommittedEntries = files.Name + ".entries.1.g" + std::to_string(generation);
        const auto uncommittedIndex = files.Name + ".index.1.g" + std::to_string(generation);
        const auto uncommittedSnapshot = files.Name + ".state.1.snapshot.g" + std::to_string(generation);
        const auto metadataTemp = files.Name + ".state.1.tmp";
        if (!published) {
            // Offline inspection validates the selected image but must leave
            // interrupted publication artifacts untouched.
            TDiskState inspection(files.Name, 1, {}, false);
            ASSERT_TRUE(fs::exists(uncommittedEntries));
        }
        TDiskState recovered(files.Name, 1);
        ASSERT_FALSE(fs::exists(metadataTemp));
        ASSERT_FALSE(fs::exists(uncommittedEntries + ".tmp"));
        ASSERT_FALSE(fs::exists(uncommittedIndex + ".tmp"));
        ASSERT_FALSE(fs::exists(uncommittedSnapshot + ".tmp"));
        if (published) {
            ASSERT_TRUE(fs::exists(uncommittedEntries));
            ASSERT_TRUE(fs::exists(uncommittedIndex));
            ASSERT_TRUE(fs::exists(uncommittedSnapshot));
        } else {
            ASSERT_FALSE(fs::exists(uncommittedEntries));
            ASSERT_FALSE(fs::exists(uncommittedIndex));
            ASSERT_FALSE(fs::exists(uncommittedSnapshot));
        }
        const auto expectedSnapshot = published ? &replacement : replacing ? &previous : nullptr;
        ASSERT_EQ(recovered.SnapshotIndex,
            expectedSnapshot ? expectedSnapshot->Index : 0);
        ASSERT_EQ(recovered.LastLogIndex, 3);
        ASSERT_EQ(recovered.LastLogTerm, 7);
        ASSERT_EQ(recovered.CommitIndex, 2);
        if (expectedSnapshot) ASSERT_TRUE(*recovered.GetSnapshot() == *expectedSnapshot);
        else ASSERT_FALSE(bool(recovered.GetSnapshot()));
        if (!replacing && !published) ASSERT_EQ(recovered.Get(1)->Term, 2);
        else ASSERT_FALSE(bool(recovered.Get(1)));
        if (replacing && published) ASSERT_FALSE(bool(recovered.Get(2)));
        else ASSERT_EQ(recovered.Get(2)->Term, 5);
        ASSERT_EQ(recovered.Get(3)->Term, 7);
    }
}

TEST(PersistRecovery, disk_suffix_generation_crashes_recover_old_or_new_complete_log) {
    const TDiskState::ECommitStage stages[] = {
        TDiskState::ECommitStage::EntriesPublished,
        TDiskState::ECommitStage::SnapshotIndexPublished,
        TDiskState::ECommitStage::LogFilesSynced,
        TDiskState::ECommitStage::MetadataFileSynced,
        TDiskState::ECommitStage::MetadataRenamed,
        TDiskState::ECommitStage::DirectorySynced,
    };
    for (const auto stage : stages) {
        TFiles files;
        files.Seed();
        {
            TDiskState state(files.Name, 1);
            state.CommitIndex = 1;
            state.Commit();
        }
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDiskState state(files.Name, 1, [stage](TDiskState::ECommitStage reached) {
                    if (reached == stage) _exit(120 + static_cast<int>(stage));
                });
                std::vector<TMessageHolder<TLogEntry>> replacement;
                for (uint64_t term : {6, 7}) {
                    auto entry = NewHoldedMessage<TLogEntry>();
                    entry->Term = term;
                    replacement.push_back(std::move(entry));
                }
                state.ReplaceSuffixAndAppendBatch(2, replacement, 3);
            } catch (...) { _exit(130); }
            _exit(131);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 120 + static_cast<int>(stage));

        TDiskState recovered(files.Name, 1);
        const bool replacementPublished = stage == TDiskState::ECommitStage::MetadataRenamed ||
            stage == TDiskState::ECommitStage::DirectorySynced;
        ASSERT_EQ(recovered.LastLogIndex, replacementPublished ? 3 : 2);
        ASSERT_EQ(recovered.CommitIndex, replacementPublished ? 3 : 1);
        ASSERT_EQ(recovered.Get(1)->Term, 2);
        ASSERT_EQ(recovered.Get(2)->Term, replacementPublished ? 6 : 5);
        if (replacementPublished) ASSERT_EQ(recovered.Get(3)->Term, 7);
        ASSERT_FALSE(bool(recovered.GetSnapshot()));
    }
}
#endif
// Staged entries share one publication and are absent after recovery until then.
TEST(PersistRecovery, tdiskstate_staged_entries_publish_together) {
    TFiles files;
    int publications = 0;
    const auto entry = [](uint64_t term) {
        auto value = NewHoldedMessage<TLogEntry>();
        value->Term = term;
        return value;
    };
    const auto hook = [&](auto stage) { if (stage == TDiskState::ECommitStage::MetadataRenamed) ++publications; };
    {
        TDiskState state(files.Name, 1, hook);
        state.CurrentTerm = 3;
        state.Append(entry(1));
        publications = 0;
        ASSERT_TRUE(state.SupportsDeferredSync());
        for (uint64_t term : {2, 2, 3}) state.AppendDeferred(entry(term));
        ASSERT_EQ(publications, 0);
        ASSERT_EQ(state.LastLogIndex, 4);
        ASSERT_EQ(state.DurableIndex(), 1);
        ASSERT_EQ(state.Get(4)->Term, 3);
    }
    {
        TDiskState state(files.Name, 1, hook);
        ASSERT_EQ(state.LastLogIndex, 1);
        ASSERT_EQ(state.DurableIndex(), 1);
        for (uint64_t term : {2, 2, 3}) state.AppendDeferred(entry(term));
        publications = 0;
        state.Flush();
        state.Flush();
        ASSERT_EQ(publications, 1);
        ASSERT_EQ(state.DurableIndex(), 4);
        state.AppendDeferred(entry(3));
        state.CommitIndex = 2;
        state.Commit(); // A commit publication also makes staged entries durable.
        ASSERT_EQ(state.DurableIndex(), 5);
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 5);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_EQ(recovered.Get(4)->Term, 3);
}

TEST(PersistRecovery, tdiskstate_crash_during_flush_keeps_complete_log) {
    for (const auto crashAt : {TDiskState::ECommitStage::MetadataFileSynced, TDiskState::ECommitStage::MetadataRenamed}) {
        TFiles files;
        {
            TDiskState state(files.Name, 1);
            state.CurrentTerm = 3;
            state.Commit();
        }
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            bool flushing = false;
            TDiskState state(files.Name, 1, [&](auto stage) { if (flushing && stage == crashAt) _exit(77); });
            for (int i = 0; i < 3; ++i) {
                auto value = NewHoldedMessage<TLogEntry>();
                value->Term = 3;
                state.AppendDeferred(value);
            }
            flushing = true;
            state.Flush();
            _exit(1);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 77);
        TDiskState recovered(files.Name, 1);
        ASSERT_EQ(recovered.LastLogIndex, crashAt == TDiskState::ECommitStage::MetadataRenamed ? 3 : 0);
    }
}

TEST(PersistRecovery, missing_storage_is_not_recreated) {
    for (const std::string kind : {"state", "index", "entries"}) {
        TFiles files;
        files.Seed();
        fs::remove(files.Path(kind));
        files.RejectRecovery();
        ASSERT_FALSE(fs::exists(files.Path(kind)));
    }
}
TEST(PersistRecovery, short_index_is_rejected) {
    TFiles files;
    files.Seed();
    fs::resize_file(files.Path("index"), sizeof(uint64_t));
    files.RejectRecovery();
}
TEST(PersistRecovery, short_entry_is_rejected) {
    TFiles files;
    files.Seed();
    fs::resize_file(files.Path("entries"), sizeof(TLogEntry) + 4);
    files.RejectRecovery();
}
TEST(PersistRecovery, invalid_entry_header_is_rejected) {
    for (uint32_t len : {0u, 7u, 8u, uint32_t(sizeof(TLogEntry) - 1), UINT32_MAX}) {
        TFiles files;
        files.Seed();
        files.OverwriteEntry(0, sizeof(uint32_t), len);
        files.RejectRecovery();
    }
    TFiles files;
    files.Seed();
    files.OverwriteEntry(0, 0, uint32_t(EMessageType::COMMAND_REQUEST));
    files.RejectRecovery();
}
TEST(PersistRecovery, invalid_offsets_are_rejected) {
    for (uint64_t offset : {uint64_t(0), uint64_t(1), UINT64_MAX}) {
        TFiles files;
        files.Seed();
        files.OverwriteIndexOffset(1, offset);
        files.RejectRecovery();
    }
}
TEST(PersistRecovery, invalid_term_is_rejected) {
    TFiles files;
    files.Seed();
    files.Overwrite("state", 20, uint64_t(0));
    files.RejectRecovery();
}
TEST(PersistRecovery, invalid_log_count_is_rejected) {
    TFiles files;
    files.Seed();
    files.Overwrite("state", 12, UINT64_MAX);
    files.RejectRecovery();
}
TEST(PersistRecovery, truncate_updates_last_term_and_restarts) {
    TFiles files;
    files.Seed();
    {
        TDiskState state(files.Name, 1);
        state.RemoveLast();
        ASSERT_EQ(state.LastLogIndex, 1);
        ASSERT_EQ(state.LastLogTerm, 2);
    }
    {
        TDiskState state(files.Name, 1);
        ASSERT_EQ(state.CurrentTerm, 7);
        ASSERT_EQ(state.VotedFor, 2);
        ASSERT_EQ(state.LastLogTerm, 2);
        state.RemoveLast();
        ASSERT_EQ(state.LastLogIndex, 0);
        ASSERT_EQ(state.LastLogTerm, 0);
    }
    {
        // Logical truncation leaves a suffix on disk. Reopen it as an empty
        // log, then ensure the replacement really starts at byte zero.
        TDiskState state(files.Name, 1);
        ASSERT_EQ(state.LastLogIndex, 0);
        ASSERT_EQ(state.LastLogTerm, 0);
        auto entry = NewHoldedMessage<TLogEntry>();
        entry->Term = 7;
        state.Append(entry);
        ASSERT_EQ(state.Get(1)->Term, 7);
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 1);
    ASSERT_EQ(recovered.LastLogTerm, 7);
    ASSERT_EQ(recovered.Get(1)->Term, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    // Also replace an empty log without reopening: the shared stream position
    // is still at the end of the removed entry, rather than at byte zero.
    recovered.RemoveLast();
    auto replacement = NewHoldedMessage<TLogEntry>();
    replacement->Term = 6;
    recovered.Append(replacement);
    ASSERT_EQ(recovered.Get(1)->Term, 6);
    ASSERT_EQ(recovered.LastLogTerm, 6);
}
TEST(PersistRecovery, zero_log_entry_terms_are_rejected_without_mutation) {
    for (uint64_t index : {0, 1}) {
        TFiles files;
        files.Seed();
        files.OverwriteEntry(index, sizeof(TMessage), uint64_t(0));
        files.RejectRecovery();
    }
}
TEST(PersistRecovery, log_terms_newer_than_current_term_are_rejected) {
    for (uint64_t term : {uint64_t(8), UINT64_MAX}) {
        TFiles files;
        files.Seed();
        files.OverwriteEntry(1, sizeof(TMessage), term);
        files.RejectRecovery();
    }
    TFiles files;
    files.Seed();
    files.Overwrite("state", 20, uint64_t(4));
    files.RejectRecovery();
}
TEST(PersistRecovery, decreasing_log_terms_are_rejected) {
    for (uint64_t index : {0, 1}) {
        TFiles files;
        files.Seed();
        files.OverwriteEntry(index, sizeof(TMessage), uint64_t(index == 0 ? 6 : 1));
        files.RejectRecovery();
    }
}
TEST(PersistRecovery, equal_and_skipped_terms_and_full_width_current_term_recover) {
    TFiles files;
    {
        TDiskState state(files.Name, 1);
        state.CurrentTerm = UINT64_MAX;
        state.VotedFor = 2;
        for (uint64_t term : {uint64_t(1), uint64_t(1), uint64_t(5), UINT64_MAX, UINT64_MAX}) {
            auto entry = NewHoldedMessage<TLogEntry>();
            entry->Term = term;
            state.Append(entry);
        }
    }
    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.CurrentTerm == UINT64_MAX);
    ASSERT_TRUE(recovered.LastLogTerm == UINT64_MAX);
    ASSERT_EQ(recovered.LastLogIndex, 5);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_EQ(recovered.Get(1)->Term, 1);
    ASSERT_EQ(recovered.Get(2)->Term, 1);
    ASSERT_EQ(recovered.Get(3)->Term, 5);
}
TEST(PersistRecovery, invalid_terms_in_logically_removed_suffix_are_ignored) {
    TFiles files;
    files.Seed();
    {
        TDiskState state(files.Name, 1);
        state.RemoveLast();
    }
    files.OverwriteEntry(1, sizeof(TMessage), uint64_t(0));
    TDiskState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 1);
    ASSERT_EQ(recovered.LastLogTerm, 2);
    auto entry = NewHoldedMessage<TLogEntry>();
    entry->Term = 7;
    recovered.Append(entry);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 7);
}

#ifndef _WIN32
TEST(PersistRecovery, crash_during_metadata_publication_recovers_complete_log_prefix) {
    const TDiskState::ECommitStage stages[] = {
        TDiskState::ECommitStage::LogFilesSynced,
        TDiskState::ECommitStage::MetadataFileSynced,
        TDiskState::ECommitStage::MetadataRenamed,
        TDiskState::ECommitStage::DirectorySynced,
    };
    for (const auto stage : stages) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDiskState state(files.Name, 1, [stage](TDiskState::ECommitStage reached) {
                    if (reached == stage) _exit(80 + static_cast<int>(stage));
                });
                auto entry = NewHoldedMessage<TLogEntry>();
                entry->Term = 7;
                state.Append(entry);
            } catch (...) { _exit(90); }
            _exit(91);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 80 + static_cast<int>(stage));

        TDiskState recovered(files.Name, 1);
        const bool metadataWasPublished = stage == TDiskState::ECommitStage::MetadataRenamed ||
            stage == TDiskState::ECommitStage::DirectorySynced;
        ASSERT_EQ(recovered.LastLogIndex, metadataWasPublished ? 3 : 2);
        ASSERT_EQ(recovered.LastLogTerm, metadataWasPublished ? 7 : 5);
        ASSERT_EQ(recovered.Get(1)->Term, 2);
        ASSERT_EQ(recovered.Get(2)->Term, 5);
        if (metadataWasPublished) ASSERT_EQ(recovered.Get(3)->Term, 7);
        ASSERT_EQ(recovered.CurrentTerm, 7);
        ASSERT_EQ(recovered.VotedFor, 2);
    }
}

TEST(PersistRecovery, trusted_voter_binding_is_atomic_at_each_metadata_stage) {
    const TDiskState::ECommitStage stages[] = {
        TDiskState::ECommitStage::LogFilesSynced,
        TDiskState::ECommitStage::MetadataFileSynced,
        TDiskState::ECommitStage::MetadataRenamed,
        TDiskState::ECommitStage::DirectorySynced,
    };
    for (const auto stage : stages) {
        TFiles files;
        files.Seed();
        files.WriteLegacyMetadata(2, 7, 2);
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDiskState state(files.Name, 1, [stage](TDiskState::ECommitStage reached) {
                    if (reached == stage) _exit(100 + static_cast<int>(stage));
                });
                state.ValidateTrustedLegacyVoterBaseline({1, 2, 3}, 1);
            } catch (...) { _exit(110); }
            _exit(111);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 100 + static_cast<int>(stage));

        TDiskState recovered(files.Name, 1);
        const bool metadataWasPublished = stage == TDiskState::ECommitStage::MetadataRenamed ||
            stage == TDiskState::ECommitStage::DirectorySynced;
        ASSERT_EQ(recovered.CommitIndex, metadataWasPublished ? 1 : 0);
        ASSERT_TRUE(recovered.GetBoundVoters() == (metadataWasPublished
            ? std::vector<uint32_t>{1, 2, 3} : std::vector<uint32_t>{}));
        ASSERT_TRUE(recovered.HasUnboundRecoveredState() == !metadataWasPublished);
    }
}

TEST(PersistRecovery, disk_snapshot_write_failure_preserves_previous_generation) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1, [](TDiskState::ECommitStage stage) {
                if (stage != TDiskState::ECommitStage::SnapshotIndexPublished) return;
                struct rlimit limit{};
                if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
                limit.rlim_cur = 1;
                if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(77);
                std::signal(SIGXFSZ, SIG_IGN);
            });
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);

    ASSERT_TRUE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".state.1.snapshot.g1"));
    const auto partialSnapshotPath = files.Name + ".state.1.snapshot.g1.tmp";
    ASSERT_TRUE(fs::exists(partialSnapshotPath));
    ASSERT_EQ(fs::file_size(partialSnapshotPath), 1);

    // The new log/index generations exist, but metadata still selects the
    // original log because the snapshot image could not be written.
    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(!recovered.GetSnapshot());
    ASSERT_EQ(recovered.SnapshotIndex, 0);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_EQ(recovered.CurrentTerm, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_FALSE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(partialSnapshotPath));
}

TEST(PersistRecovery, disk_compacted_log_write_failure_preserves_previous_generation) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1);
            struct rlimit limit{};
            if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
            limit.rlim_cur = 1;
            if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(77);
            std::signal(SIGXFSZ, SIG_IGN);
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);

    const auto partialEntriesPath = files.Name + ".entries.1.g1.tmp";
    ASSERT_TRUE(fs::exists(partialEntriesPath));
    ASSERT_EQ(fs::file_size(partialEntriesPath), 1);
    ASSERT_FALSE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".state.1.snapshot.g1"));

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(!recovered.GetSnapshot());
    ASSERT_EQ(recovered.SnapshotIndex, 0);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_EQ(recovered.CurrentTerm, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_FALSE(fs::exists(partialEntriesPath));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1.tmp"));
}

TEST(PersistRecovery, disk_snapshot_metadata_write_failure_preserves_previous_generation) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1, [](TDiskState::ECommitStage stage) {
                if (stage != TDiskState::ECommitStage::LogFilesSynced) return;
                struct rlimit limit{};
                if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
                limit.rlim_cur = 1;
                if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(77);
                std::signal(SIGXFSZ, SIG_IGN);
            });
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);

    ASSERT_TRUE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".state.1.snapshot.g1"));
    const auto partialMetadataPath = files.Name + ".state.1.tmp";
    ASSERT_TRUE(fs::exists(partialMetadataPath));
    ASSERT_EQ(fs::file_size(partialMetadataPath), 1);

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(!recovered.GetSnapshot());
    ASSERT_EQ(recovered.SnapshotIndex, 0);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_EQ(recovered.CommitIndex, 0);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_EQ(recovered.CurrentTerm, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_FALSE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".state.1.snapshot.g1"));
    ASSERT_FALSE(fs::exists(partialMetadataPath));
}

TEST(PersistRecovery, disk_snapshot_metadata_rename_failure_preserves_previous_generation) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1, [&files](TDiskState::ECommitStage stage) {
                if (stage != TDiskState::ECommitStage::MetadataFileSynced) return;
                std::error_code error;
                if (!fs::remove(files.Name + ".state.1.tmp", error) || error) _exit(76);
            });
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);

    ASSERT_FALSE(fs::exists(files.Name + ".state.1.tmp"));
    ASSERT_TRUE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".state.1.snapshot.g1"));

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(!recovered.GetSnapshot());
    ASSERT_EQ(recovered.SnapshotIndex, 0);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_EQ(recovered.CommitIndex, 0);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_EQ(recovered.CurrentTerm, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_FALSE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".state.1.snapshot.g1"));
}

TEST(PersistRecovery, disk_snapshot_directory_sync_failure_recovers_published_generation) {
    TFiles files;
    files.Seed();
    const auto displacedDirectory = fs::path(files.Directory.string() + ".sync-failure");
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1, [directory = files.Directory, displacedDirectory]
                    (TDiskState::ECommitStage stage) {
                if (stage != TDiskState::ECommitStage::MetadataRenamed) return;
                std::error_code error;
                fs::rename(directory, displacedDirectory, error);
                if (error) _exit(76);
            });
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);
    ASSERT_FALSE(fs::exists(files.Directory));
    ASSERT_TRUE(fs::exists(displacedDirectory));

    std::error_code error;
    fs::rename(displacedDirectory, files.Directory, error);
    ASSERT_FALSE(bool(error));

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(bool(recovered.GetSnapshot()));
    ASSERT_EQ(recovered.SnapshotIndex, 1);
    ASSERT_EQ(recovered.CommitIndex, 1);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_TRUE(recovered.GetSnapshot()->MaterializeData() == "durable image");
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_FALSE(fs::exists(files.Name + ".state.1.tmp"));
}

TEST(PersistRecovery, disk_snapshot_image_rename_failure_preserves_previous_generation) {
    TFiles files;
    files.Seed();
    const auto snapshotPath = files.Name + ".state.1.snapshot.g1";
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1, [&snapshotPath](TDiskState::ECommitStage stage) {
                if (stage != TDiskState::ECommitStage::SnapshotIndexPublished) return;
                std::error_code error;
                if (!fs::create_directory(snapshotPath, error) || error) _exit(76);
            });
            state.InstallSnapshot(TSnapshot{1, 2, {1, 2}, "durable image"});
        } catch (...) { _exit(74); }
        _exit(75);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);

    ASSERT_TRUE(fs::is_directory(snapshotPath));
    const auto partialSnapshotPath = snapshotPath + ".tmp";
    ASSERT_TRUE(fs::is_regular_file(partialSnapshotPath));
    ASSERT_TRUE(fs::file_size(partialSnapshotPath) > 1);
    ASSERT_TRUE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_TRUE(fs::exists(files.Name + ".index.1.g1"));

    std::error_code error;
    ASSERT_TRUE(fs::remove(snapshotPath, error));
    ASSERT_FALSE(bool(error));

    TDiskState recovered(files.Name, 1);
    ASSERT_TRUE(!recovered.GetSnapshot());
    ASSERT_EQ(recovered.SnapshotIndex, 0);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 5);
    ASSERT_EQ(recovered.CommitIndex, 0);
    ASSERT_EQ(recovered.Get(1)->Term, 2);
    ASSERT_EQ(recovered.Get(2)->Term, 5);
    ASSERT_EQ(recovered.CurrentTerm, 7);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_FALSE(fs::exists(files.Name + ".entries.1.g1"));
    ASSERT_FALSE(fs::exists(files.Name + ".index.1.g1"));
    ASSERT_FALSE(fs::exists(partialSnapshotPath));
}

TEST(PersistRecovery, live_storage_failure_is_fatal) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDiskState state(files.Name, 1);
            fs::resize_file(files.Path("entries"), 0);
            state.Get(1);
        } catch (...) { _exit(74); }
        _exit(75);
    }
    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 73);
}
// Term lookups are answered from memory, so every log change must update them.
TEST(PersistRecovery, disk_term_lookups_follow_log_changes) {
    TFiles files;
    const auto entry = [](uint64_t term) {
        auto value = NewHoldedMessage<TLogEntry>();
        value->Term = term;
        return value;
    };
    const auto check = [](const TDiskState& state, const std::vector<uint64_t>& terms) {
        ASSERT_EQ(state.LastLogIndex, state.SnapshotIndex + terms.size());
        for (size_t i = 0; i < terms.size(); ++i) {
            const auto index = state.SnapshotIndex + 1 + i;
            ASSERT_EQ(state.LogTerm(index), terms[i]);
            ASSERT_EQ(state.Get(index)->Term, terms[i]);
        }
        ASSERT_EQ(state.LogTerm(state.LastLogIndex + 1), 0);
    };
    {
        TDiskState state(files.Name, 1);
        state.CurrentTerm = 9;
        state.AppendBatch({entry(1), entry(1), entry(2), entry(3)});
        state.AppendDeferred(entry(3));
        check(state, {1, 1, 2, 3, 3});
        state.ReplaceSuffixAndAppendBatch(3, {entry(4), entry(5)}, 0);
        check(state, {1, 1, 4, 5});
        state.RemoveLast();
        state.RemoveLast();
        check(state, {1, 1});
        state.Append(entry(6));
        check(state, {1, 1, 6});
        state.ReplaceSuffixAndAppendBatch(2, {}, 0);
        state.AppendBatch({entry(7), entry(7), entry(8)});
        check(state, {1, 7, 7, 8});
    }
    {
        TDiskState state(files.Name, 1);
        check(state, {1, 7, 7, 8});
        state.InstallSnapshot(TSnapshot{2, 7, {1}, "retains the suffix"});
        check(state, {7, 8});
        ASSERT_EQ(state.LogTerm(2), 7);
        state.InstallSnapshot(TSnapshot{3, 9, {1}, "discards the suffix"});
        check(state, {});
        state.Append(entry(9));
        check(state, {9});
    }
    {
        TDiskState state(files.Name, 1);
        check(state, {9});
    }
    // A lookup does not touch the stored record.
    TFiles fresh;
    TDiskState state(fresh.Name, 1);
    state.CurrentTerm = 2;
    state.Append(entry(2));
    fresh.OverwriteEntry(0, sizeof(TMessage), uint64_t(0));
    ASSERT_EQ(state.LogTerm(1), 2);
}

TEST(PersistRecovery, live_invalid_log_term_is_fatal) {
    for (uint64_t term : {uint64_t(0), uint64_t(8)}) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            std::set_terminate([] { _exit(73); });
            try {
                TDiskState state(files.Name, 1);
                files.OverwriteEntry(0, sizeof(TMessage), term);
                state.Get(1);
            } catch (...) { _exit(74); }
            _exit(75);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 73);
    }
}

#endif
}
