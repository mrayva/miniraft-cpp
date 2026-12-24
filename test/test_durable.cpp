#include <miniraft/durable.h>
#include <miniraft/configuration.h>
#include <miniraft/persist.h>
#include <miniraft/raft.h>
#include <miniraft/snapshot_codec.h>
#include "../examples/idempotent_kv_rsm.h"
#include "../examples/kv_messages.h"
#include <thread>
#include <mutex>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <algorithm>
#include <deque>
#include <functional>
#include <iterator>
#include <memory>
#include <set>
#include <tuple>
#include <sys/wait.h>
#include <sys/resource.h>
#include <csignal>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <cstring>
#include <gtest/gtest.h>
#include "failure_format.h"
extern "C" {
#include <map>
#include <sys/syscall.h>

// Power-loss emulation (test_async_compaction_power_loss_keeps_log_recoverable).
// The store calls fsync and fdatasync; these definitions in the test binary
// take over those calls from the static library, and while recording note
// each synced regular file's size by inode before making the real call.
// After a crash, truncating every file to its last synced size leaves what
// a power loss would: renames persist (as on LazyFS), unsynced data does not.
namespace {
std::atomic<bool> RecordSyncs{false};
std::mutex SyncedSizesMutex;
std::map<std::pair<dev_t, ino_t>, off_t> SyncedSizes;
void RecordSyncedSize(int fd) {
    if (!RecordSyncs.load()) return;
    struct stat info;
    if (fstat(fd, &info) != 0 || !S_ISREG(info.st_mode)) return;
    std::lock_guard lock(SyncedSizesMutex);
    SyncedSizes[{info.st_dev, info.st_ino}] = info.st_size;
}
}
extern "C" int fsync(int fd) {
    RecordSyncedSize(fd);
    return int(syscall(SYS_fsync, fd));
}
extern "C" int fdatasync(int fd) {
    RecordSyncedSize(fd);
    return int(syscall(SYS_fdatasync, fd));
}
}

namespace {
namespace fs = std::filesystem;
using TStage = TDurableState::EStage;
struct TFiles {
    fs::path Directory;
    std::string Name;
    TFiles() {
        static unsigned next = 0;
        Directory = fs::temp_directory_path() / ("miniraft-durable-" +
            std::to_string(getpid()) + "-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" +
            std::to_string(next++));
        EXPECT_TRUE(fs::create_directory(Directory));
        Name = (Directory / "raft").string();
    }
    ~TFiles() { std::error_code ignored; fs::remove_all(Directory, ignored); }
    fs::path Image() const { return Name + ".durable.1"; }
    void Seed();
};
void Put(std::string& bytes, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes.push_back(char(value >> (8 * i)));
}
uint32_t Crc32(std::string_view bytes) {
    uint32_t crc = UINT32_MAX;
    for (unsigned char byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0xedb88320u & (0u - (crc & 1u)));
    }
    return ~crc;
}
std::string LegacyImage(std::string_view magic, bool hasSnapshot, bool configured,
        const TSnapshot* replacementSnapshot = nullptr, uint32_t votedFor = 1,
        const std::vector<TMessageHolder<TLogEntry>>* replacementEntries = nullptr) {
    std::string payload;
    Put(payload, 3, 8); // current term
    Put(payload, votedFor, 4);
    Put(payload, replacementEntries ? replacementEntries->size() : 1, 8); // retained entry count
    if (configured) {
        Put(payload, 2, 4); Put(payload, 1, 4); Put(payload, 2, 4);
    }
    if (hasSnapshot) {
        const auto image = EncodeSnapshot(replacementSnapshot ? *replacementSnapshot :
            TSnapshot{1, 2, {1, 2}, "legacy snapshot"});
        Put(payload, image.size(), 8); payload.append(image);
    }
    if (replacementEntries) {
        for (const auto& entry : *replacementEntries) {
            const auto dataSize = entry->Len - sizeof(TLogEntry);
            Put(payload, entry->Term, 8);
            Put(payload, entry->Flags, 8);
            Put(payload, dataSize, 4);
            payload.append(entry->Data, dataSize);
        }
    } else {
        Put(payload, 3, 8); Put(payload, 0, 8); Put(payload, 4, 4); payload.append("tail");
    }
    std::string checksumInput;
    if (magic != "MRFTD001") checksumInput.append(magic);
    checksumInput.append(payload);
    std::string bytes(magic);
    Put(bytes, payload.size(), 8); Put(bytes, Crc32(checksumInput), 4); bytes.append(payload);
    return bytes;
}
TMessageHolder<TLogEntry> Entry(uint64_t term, const std::string& data) {
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + data.size());
    entry->Term = term;
    memcpy(entry->Data, data.data(), data.size());
    return entry;
}
struct TDurableControlRsm : IIdempotentRsm {
    TIdempotencySnapshot State;
    size_t IdempotentApplicationCalls = 0;
    uint64_t LastIdempotentResultIndex = 0;
    uint32_t LastIdempotentResultError = TCommandResponse::Success;
    std::string LastIdempotentResultData;

    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t index) override {
        return NewHoldedMessage(TCommandResponse{.Index = index});
    }
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry>, uint64_t index) override {
        LastAppliedIndex = index;
        State.LastAppliedIndex = index;
        return NewHoldedMessage(TCommandResponse{.Index = index});
    }
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override {
        return NewHoldedMessage<TLogEntry>();
    }
    void ValidateIdempotent(TMessageHolder<TIdempotentCommandRequest> request) const override {
        if (request->Epoch != State.Epoch)
            throw std::invalid_argument("Unexpected durable test epoch");
        const auto session = std::find_if(State.Sessions.begin(), State.Sessions.end(),
            [&](const auto& record) {
                return record.SessionIdHigh == request->SessionIdHigh &&
                    record.SessionIdLow == request->SessionIdLow;
            });
        if (session != State.Sessions.end() && session->Closed)
            throw std::invalid_argument("Durable test session is closed");
    }
    uint64_t CachedResponseDataUpperBound(
            TMessageHolder<TIdempotentCommandRequest>) const override { return 32; }
    TMessageHolder<TLogEntry> PrepareIdempotent(
            TMessageHolder<TIdempotentCommandRequest> request) override {
        const auto payloadSize = request->Len - sizeof(TIdempotentCommandRequest);
        auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + payloadSize);
        if (payloadSize) memcpy(entry->Data, request->Data, payloadSize);
        return entry;
    }
    TIdempotentWriteResult WriteIdempotent(TMessageHolder<TLogEntry> command, uint64_t index,
            const TIdempotentOperationIdentity& identity) override {
        const auto session = std::find_if(State.Sessions.begin(), State.Sessions.end(),
            [&](const auto& record) {
                return record.SessionIdHigh == identity.SessionIdHigh &&
                    record.SessionIdLow == identity.SessionIdLow;
            });
        if (session != State.Sessions.end()) {
            if (session->Closed)
                return {.Index = session->LogIndex, .ErrorCode = TCommandResponse::AlreadyCompleted};
            if (identity.Epoch != State.Epoch || identity.Sequence != session->HighestSequence ||
                identity.PayloadDigest != session->PayloadDigest)
                throw std::invalid_argument("Unexpected durable test duplicate");
            State.LastAppliedIndex = index;
            LastAppliedIndex = index;
            LastIdempotentResultIndex = session->LogIndex;
            LastIdempotentResultError = session->ErrorCode;
            LastIdempotentResultData = session->ResponseData;
            return {.Index = LastIdempotentResultIndex, .ErrorCode = LastIdempotentResultError,
                .Data = LastIdempotentResultData};
        }

        ++IdempotentApplicationCalls;
        State.ApplicationData.assign(command->Data, command->Len - sizeof(TLogEntry));
        State.Sessions.push_back({
            .SessionIdHigh = identity.SessionIdHigh,
            .SessionIdLow = identity.SessionIdLow,
            .HighestSequence = identity.Sequence,
            .PayloadDigest = identity.PayloadDigest,
            .LogIndex = index,
            .ErrorCode = TCommandResponse::Success,
            .ResponseData = "durable-result",
        });
        LastAppliedIndex = index;
        State.LastAppliedIndex = index;
        LastIdempotentResultIndex = index;
        LastIdempotentResultError = TCommandResponse::Success;
        LastIdempotentResultData = "durable-result";
        return {.Index = index, .ErrorCode = TCommandResponse::Success,
            .Data = "durable-result"};
    }
    void ValidateIdempotencyControl(const TIdempotencyControlOperation& operation) const override {
        ValidateIdempotencyControlOperation(operation);
        if (operation.Kind == EIdempotencyControlKind::AdvanceEpoch && State.Epoch != operation.Epoch)
            throw std::invalid_argument("Unexpected durable test epoch");
        if (operation.Kind == EIdempotencyControlKind::CloseSession) {
            if (State.Epoch != operation.Epoch)
                throw std::invalid_argument("Unexpected durable test session epoch");
            const auto session = std::find_if(State.Sessions.begin(), State.Sessions.end(),
                [&](const auto& record) {
                    return record.SessionIdHigh == operation.SessionIdHigh &&
                        record.SessionIdLow == operation.SessionIdLow;
                });
            if (session == State.Sessions.end())
                throw std::invalid_argument("Cannot close an unknown durable test session");
        }
    }
    TMessageHolder<TLogEntry> PrepareIdempotencyControl(
            const TIdempotencyControlOperation&) override {
        return NewHoldedMessage<TLogEntry>();
    }
    void ApplyIdempotencyControl(const TIdempotencyControlOperation& operation,
            TMessageHolder<TLogEntry> applicationEntry, uint64_t index) override {
        if (operation.Kind == EIdempotencyControlKind::AdvanceEpoch) {
            State.ApplicationData.assign(applicationEntry->Data,
                applicationEntry->Len - sizeof(TLogEntry));
            State.Epoch = operation.NewEpoch;
        } else if (operation.Kind == EIdempotencyControlKind::CloseSession) {
            const auto session = std::find_if(State.Sessions.begin(), State.Sessions.end(),
                [&](const auto& record) {
                    return record.SessionIdHigh == operation.SessionIdHigh &&
                        record.SessionIdLow == operation.SessionIdLow;
                });
            if (session == State.Sessions.end())
                throw std::logic_error("Committed close-session control lost its session");
            session->Closed = true;
            session->ErrorCode = TCommandResponse::Success;
            session->ResponseData.clear();
        }
        State.LastAppliedIndex = index;
        LastAppliedIndex = index;
    }
    TIdempotencySnapshot CaptureIdempotencySnapshot() const override { return State; }
    void ValidateIdempotencySnapshot(const TIdempotencySnapshot& snapshot,
            uint64_t index) const override {
        ::ValidateIdempotencySnapshot(snapshot, SnapshotLimits);
        if (snapshot.LastAppliedIndex != index)
            throw std::invalid_argument("Durable test snapshot boundary mismatch");
    }
    void RestoreIdempotencySnapshot(TIdempotencySnapshot snapshot, uint64_t index) override {
        State = std::move(snapshot);
        LastAppliedIndex = index;
    }
};
std::string Data(TDurableState& state, int64_t index);

TEST(Durable, v1_v2_v3_images_recover_conservatively_and_upgrade_on_publish) {
    for (const auto [magic, hasSnapshot, configured] : {
        std::tuple<std::string_view, bool, bool>{"MRFTD001", false, false},
        {"MRFTD002", true, false},
        {"MRFTD003", true, true},
    }) {
        TFiles files;
        const auto legacy = LegacyImage(magic, hasSnapshot, configured);
        { std::ofstream output(files.Image(), std::ios::binary); output.write(legacy.data(), legacy.size()); }
        {
            TDurableState state(files.Name, 1);
            ASSERT_EQ(state.CurrentTerm, 3);
            ASSERT_EQ(state.SnapshotIndex, hasSnapshot ? 1 : 0);
            ASSERT_EQ(state.CommitIndex, state.SnapshotIndex);
            ASSERT_EQ(state.LastLogIndex, hasSnapshot ? 2 : 1);
            if (!configured) state.BindVotersFromTrustedBaseline({1, 2});
            ASSERT_TRUE((state.GetBoundVoters() == std::vector<uint32_t>{1, 2}));
            ASSERT_TRUE(state.SupportsCommitIndexPersistence());
            if (hasSnapshot) ASSERT_TRUE(state.GetSnapshot()->MaterializeData() == "legacy snapshot");
            ASSERT_STREQ(Data(state, state.LastLogIndex).c_str(), "tail");
            state.Commit();
        }
        std::ifstream upgraded(files.Image(), std::ios::binary);
        std::string published(8, '\0'); upgraded.read(published.data(), published.size());
        ASSERT_TRUE(published == "MRFTD009");
    }
}
TEST(Durable, v4_inline_snapshot_recovers_and_upgrades_to_sidecar) {
    TFiles files;
    const TSnapshot snapshot{1, 2, {1, 2}, "v4 inline snapshot"};
    const auto encodedSnapshot = EncodeSnapshot(snapshot);
    std::string payload;
    Put(payload, 3, 8); // current term
    Put(payload, 1, 4); // vote
    Put(payload, 1, 8); // retained entry count
    Put(payload, 1, 8); // commit index
    Put(payload, 2, 4); Put(payload, 1, 4); Put(payload, 2, 4); // bound voters
    Put(payload, encodedSnapshot.size(), 8); payload.append(encodedSnapshot);
    Put(payload, 3, 8); Put(payload, 0, 8); Put(payload, 4, 4); payload.append("tail");
    std::string checksumInput("MRFTD004"); checksumInput.append(payload);
    std::string image("MRFTD004");
    Put(image, payload.size(), 8); Put(image, Crc32(checksumInput), 4); image.append(payload);
    { std::ofstream output(files.Image(), std::ios::binary); output.write(image.data(), image.size()); }

    const auto sidecarPath = files.Image().string() + ".snapshot.1.2";
    {
        TDurableState state(files.Name, 1);
        ASSERT_EQ(state.CurrentTerm, 3);
        ASSERT_EQ(state.CommitIndex, 1);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_TRUE(state.GetBoundVoters() == (std::vector<uint32_t>{1, 2}));
        ASSERT_TRUE(state.GetSnapshot() && *state.GetSnapshot() == snapshot);
        ASSERT_STREQ(Data(state, 2).c_str(), "tail");
        state.Commit();
    }
    {
        std::ifstream manifest(files.Image(), std::ios::binary);
        std::string magic(8, '\0'); manifest.read(magic.data(), magic.size());
        ASSERT_TRUE(magic == "MRFTD009");
        std::ifstream sidecar(sidecarPath, std::ios::binary);
        ASSERT_TRUE(bool(sidecar));
        TDurableState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        ASSERT_STREQ(Data(recovered, 2).c_str(), "tail");
    }
}
TEST(Durable, v5_sidecar_is_bound_on_next_manifest_publication) {
    TFiles files;
    const TSnapshot snapshot{1, 1, {1}, "legacy sidecar"};
    const auto encodedSnapshot = EncodeSnapshot(snapshot);
    const auto sidecar = files.Image().string() + ".snapshot.1.1";
    { std::ofstream output(sidecar, std::ios::binary); output << encodedSnapshot; }
    std::string payload;
    Put(payload, 1, 8); // current term
    Put(payload, 0, 4); // vote
    Put(payload, 0, 8); // retained entries
    Put(payload, 1, 8); // commit index
    Put(payload, 1, 4); Put(payload, 1, 4); // bound voters
    Put(payload, 1, 8); Put(payload, 1, 8); // snapshot boundary
    std::string legacy("MRFTD005");
    Put(legacy, payload.size(), 8);
    Put(legacy, Crc32("MRFTD005" + payload), 4);
    legacy += payload;
    { std::ofstream output(files.Image(), std::ios::binary); output << legacy; }
    {
        TDurableState state(files.Name, 1, [](auto stage) {
            ASSERT_TRUE(stage != TStage::SnapshotTempCreated);
        });
        ASSERT_TRUE(state.GetSnapshot() && *state.GetSnapshot() == snapshot);
        state.Commit();
    }
    std::ifstream manifest(files.Image(), std::ios::binary);
    std::string magic(8, '\0'); manifest.read(magic.data(), magic.size());
    ASSERT_TRUE(magic == "MRFTD009");
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
}

// MRFTD008 is MRFTD009 without the trailing compaction-certificate field.
TEST(Durable, v8_manifest_recovers_without_certificate_and_upgrades) {
    TFiles files;
    const TSnapshot snapshot{1, 1, {1}, "v8 snapshot"};
    {
        TDurableState state(files.Name, 1);
        state.InstallSnapshot(snapshot);
        auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + 4);
        entry->Term = 1; memcpy(entry->Data, "tail", 4);
        state.Append(entry);
        state.CommitIndex = 2; state.Commit();
    }
    std::string image;
    { std::ifstream input(files.Image(), std::ios::binary); image.assign(std::istreambuf_iterator<char>(input), {}); }
    ASSERT_TRUE(image.substr(0, 8) == "MRFTD009");
    ASSERT_TRUE(image.substr(image.size() - 4) == std::string(4, '\0')); // No certificate.
    const auto payload = image.substr(20, image.size() - 24);
    std::string legacy("MRFTD008");
    Put(legacy, payload.size(), 8);
    Put(legacy, Crc32("MRFTD008" + payload), 4);
    legacy += payload;
    { std::ofstream output(files.Image(), std::ios::binary | std::ios::trunc); output << legacy; }
    {
        TDurableState state(files.Name, 1);
        ASSERT_TRUE(state.GetSnapshot() && *state.GetSnapshot() == snapshot);
        ASSERT_FALSE(state.GetSnapshotCompactionCertificate().has_value());
        ASSERT_EQ(state.CommitIndex, 2);
        ASSERT_STREQ(Data(state, 2).c_str(), "tail");
        state.Commit();
    }
    std::string upgraded;
    { std::ifstream input(files.Image(), std::ios::binary); upgraded.assign(std::istreambuf_iterator<char>(input), {}); }
    ASSERT_TRUE(upgraded == image);
    // The previous version with the new field appended is not valid.
    std::string mixed("MRFTD008");
    const auto extended = payload + std::string(4, '\0');
    Put(mixed, extended.size(), 8);
    Put(mixed, Crc32("MRFTD008" + extended), 4);
    mixed += extended;
    { std::ofstream output(files.Image(), std::ios::binary | std::ios::trunc); output << mixed; }
    bool rejected = false;
    try { TDurableState state(files.Name, 1); } catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
TEST(Durable, durable_manifest_rejects_valid_snapshot_with_wrong_payload) {
    TFiles files;
    const TSnapshot snapshot{1, 1, {1}, "original"};
    {
        TDurableState state(files.Name, 1);
        state.BindVoters({1});
        state.InstallSnapshot(snapshot);
    }
    const auto sidecar = files.Image().string() + ".snapshot.1.1";
    auto replacement = snapshot;
    replacement.Data = "replaced"; // Same boundary, voters, and encoded length.
    const auto wrongImage = EncodeSnapshot(replacement);
    { std::ofstream output(sidecar, std::ios::binary); output << wrongImage; }
    std::string error;
    try { TDurableState state(files.Name, 1); }
    catch (const std::exception& e) { error = e.what(); }
    ASSERT_TRUE(error.find("digest does not match its manifest") != std::string::npos);
    { std::ofstream output(sidecar, std::ios::binary); output << EncodeSnapshot(snapshot); }
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
}
// A device that drops some of a renamed sidecar's unsynced pages leaves it at
// full length with zeroes where data was (LazyFS empties the whole file
// instead, see docs/kv-linearizability.md). Recovery must refuse it on the
// manifest's digest and leave every file as it was.
TEST(Durable, durable_manifest_rejects_full_length_snapshot_with_zeroed_pages) {
    TFiles files;
    const TSnapshot snapshot{3, 2, {1}, std::string(16384, 'x')};
    {
        TDurableState state(files.Name, 1);
        state.BindVoters({1});
        state.CurrentTerm = 2;
        state.InstallSnapshot(snapshot);
    }
    const auto sidecar = files.Image().string() + ".snapshot.3.2";
    const auto read = [](const fs::path& path) {
        std::ifstream input(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), {});
    };
    const auto contents = [&] {
        std::map<std::string, std::string> result;
        for (const auto& entry : fs::directory_iterator(files.Directory))
            result[entry.path().filename().string()] = read(entry.path());
        return result;
    };
    const auto original = read(sidecar);
    ASSERT_GT(original.size(), 8192u);
    auto damaged = original;
    // Keep the first page (header and boundary); zero the rest, as if only
    // the first page had reached the disk.
    std::fill(damaged.begin() + 4096, damaged.end(), '\0');
    { std::ofstream output(sidecar, std::ios::binary | std::ios::trunc); output << damaged; }
    ASSERT_EQ(fs::file_size(sidecar), original.size());
    const auto before = contents();
    std::string error;
    try { TDurableState state(files.Name, 1); }
    catch (const std::exception& e) { error = e.what(); }
    ASSERT_TRUE(error.find("External durable snapshot digest does not match its manifest") != std::string::npos)
        << error;
    ASSERT_TRUE(contents() == before);
    { std::ofstream output(sidecar, std::ios::binary | std::ios::trunc); output << original; }
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
}

TEST(Durable, legacy_configuration_snapshot_migration_requires_complete_trusted_history) {
    const std::vector<uint32_t> originalVoters{1, 2, 3};
    const std::vector<uint32_t> newVoters{2, 3, 4};
    auto history = TConfigurationHistory::Stable(originalVoters, 0, 0, 0, 0);
    history = history.Advance(1, EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, originalVoters, newVoters}));
    auto snapshot = history.MakeSnapshot("legacy snapshot");

    TFiles files;
    const auto legacy = LegacyImage("MRFTD002", true, false, &snapshot);
    { std::ofstream output(files.Image(), std::ios::binary); output.write(legacy.data(), legacy.size()); }
    {
        TDurableState state(files.Name, 1);
        ASSERT_TRUE(state.HasUnboundRecoveredState());
        ASSERT_TRUE(state.GetSnapshot()->IsJoint());
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedBaseline(originalVoters, &reason));
        ASSERT_TRUE(!reason.empty());
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory({1, 2, 4}, 2, &reason));
        ASSERT_TRUE(!reason.empty());
        ASSERT_TRUE(state.CanBindVotersFromTrustedHistory(originalVoters, 2, &reason));
        ASSERT_TRUE(reason.empty());
        state.BindVotersFromTrustedHistory(originalVoters, 2);
        ASSERT_FALSE(state.HasUnboundRecoveredState());
        ASSERT_EQ(state.CommitIndex, 2);
    }
    {
        TDurableState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.GetBoundVoters() == originalVoters);
        const auto scan = ScanCommittedConfigurationHistory(recovered,
            TConfigurationHistory::FromJointSnapshot(*recovered.GetSnapshot()));
        ASSERT_TRUE(scan.Committed.IsJoint());
        ASSERT_TRUE(scan.Committed.NewVoters() == newVoters);
        ASSERT_FALSE(scan.HasUncommittedConfiguration());
    }

    auto stableHistory = TConfigurationHistory::Stable(originalVoters, 0, 0, 0, 0);
    stableHistory = stableHistory.Advance(1, EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, originalVoters, newVoters}));
    stableHistory = stableHistory.Advance(2, EncodeConfigurationEntry({
        EConfigurationPhase::Stable, 3, 1, 2, originalVoters, newVoters}));
    auto stableSnapshot = stableHistory.MakeSnapshot("stable legacy snapshot");
    TFiles stableFiles;
    const auto stableLegacy = LegacyImage("MRFTD002", true, false, &stableSnapshot);
    { std::ofstream output(stableFiles.Image(), std::ios::binary); output.write(stableLegacy.data(), stableLegacy.size()); }
    {
        TDurableState state(stableFiles.Name, 1);
        state.BindVotersFromTrustedHistory(originalVoters, 3);
    }
    {
        TDurableState recovered(stableFiles.Name, 1);
        const auto scan = ScanCommittedConfigurationHistory(recovered,
            TConfigurationHistory::FromStableSnapshot(*recovered.GetSnapshot()));
        ASSERT_FALSE(scan.Committed.IsJoint());
        ASSERT_TRUE(scan.Committed.OldVoters() == newVoters);
        ASSERT_EQ(scan.Committed.ConfigurationIndex(), 2);
        ASSERT_FALSE(scan.HasUncommittedConfiguration());
    }

    auto unanchored = TSnapshot{1, 2, newVoters, "legacy snapshot"};
    unanchored.JointVoters = {3, 4};
    unanchored.ConfigurationIndex = 1;
    unanchored.ConfigurationTerm = 2;
    TFiles untrustedFiles;
    const auto untrusted = LegacyImage("MRFTD002", true, false, &unanchored);
    { std::ofstream output(untrustedFiles.Image(), std::ios::binary); output.write(untrusted.data(), untrusted.size()); }
    {
        TDurableState state(untrustedFiles.Name, 1);
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory(originalVoters, 2, &reason));
        ASSERT_TRUE(!reason.empty());
        bool rejected = false;
        try { state.BindVotersFromTrustedHistory(originalVoters, 2); }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(state.HasUnboundRecoveredState());
    }

    auto trustedStableHistory = TConfigurationHistory::Stable(originalVoters, 0, 0, 0, 0);
    trustedStableHistory = trustedStableHistory.Advance(1, EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, originalVoters, newVoters}));
    trustedStableHistory = trustedStableHistory.Advance(2, EncodeConfigurationEntry({
        EConfigurationPhase::Stable, 3, 1, 2, originalVoters, newVoters}));
    TSnapshot truncatedStable{2, 3, newVoters, "externally anchored snapshot"};
    truncatedStable.StableConfiguration = true;
    truncatedStable.ConfigurationIndex = 2;
    truncatedStable.ConfigurationTerm = 3;
    TFiles externallyAnchoredFiles;
    const auto externallyAnchoredImage = LegacyImage(
        "MRFTD002", true, false, &truncatedStable, 1);
    { std::ofstream output(externallyAnchoredFiles.Image(), std::ios::binary);
      output.write(externallyAnchoredImage.data(), externallyAnchoredImage.size()); }
    {
        TDurableState state(externallyAnchoredFiles.Name, 1);
        std::string reason;
        const std::vector<uint32_t> wrongOriginal{1, 2, 5};
        auto wrongHistory = TConfigurationHistory::Stable(wrongOriginal, 0, 0, 0, 0);
        wrongHistory = wrongHistory.Advance(1, EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 2, 0, 0, wrongOriginal, newVoters}));
        wrongHistory = wrongHistory.Advance(2, EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 3, 1, 2, wrongOriginal, newVoters}));
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory(originalVoters, 3, &reason));
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory(
            originalVoters, 3, wrongHistory, &reason));
        ASSERT_TRUE(!reason.empty());
        ASSERT_TRUE(state.GetBoundVoters().empty());
        ASSERT_TRUE(state.CanBindVotersFromTrustedHistory(
            originalVoters, 3, trustedStableHistory, &reason));
        ASSERT_TRUE(reason.empty());
        ASSERT_TRUE(state.GetBoundVoters().empty()); // Dry run leaves storage unbound.
        state.BindVotersFromTrustedHistory(originalVoters, 3, trustedStableHistory);
        ASSERT_TRUE(state.GetSnapshot()->ConfigurationTransitions ==
            trustedStableHistory.ConfigurationTransitions());
    }
    {
        TDurableState recovered(externallyAnchoredFiles.Name, 1);
        ASSERT_TRUE(recovered.GetBoundVoters() == originalVoters);
        const auto recoveredHistory = TConfigurationHistory::FromStableSnapshot(*recovered.GetSnapshot());
        const auto scan = ScanCommittedConfigurationHistory(recovered, recoveredHistory);
        ASSERT_FALSE(scan.Committed.IsJoint());
        ASSERT_TRUE(scan.Committed.OldVoters() == newVoters);
        ASSERT_FALSE(scan.HasUncommittedConfiguration());
    }
}
TEST(Durable, legacy_vote_cannot_be_justified_by_uncommitted_membership) {
    const std::vector<uint32_t> originalVoters{1, 2, 3};
    const std::vector<uint32_t> newVoters{2, 3, 4};
    std::vector<TMessageHolder<TLogEntry>> entries;
    entries.push_back(EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, originalVoters, newVoters}));

    TFiles files;
    const auto legacy = LegacyImage("MRFTD001", false, false, nullptr, 4, &entries);
    { std::ofstream output(files.Image(), std::ios::binary); output.write(legacy.data(), legacy.size()); }
    {
        TDurableState state(files.Name, 1);
        ASSERT_TRUE(state.HasUnboundRecoveredState());
        std::string reason;
        ASSERT_FALSE(state.CanBindVotersFromTrustedHistory(originalVoters, 0, &reason));
        ASSERT_TRUE(reason.find("Stored vote is outside") != std::string::npos);

        bool rejected = false;
        try { state.BindVotersFromTrustedHistory(originalVoters, 0); }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_TRUE(state.HasUnboundRecoveredState());
        ASSERT_TRUE(state.GetBoundVoters().empty());
        ASSERT_EQ(state.CommitIndex, 0);

        std::string persisted(legacy.size(), '\0');
        std::ifstream input(files.Image(), std::ios::binary);
        ASSERT_TRUE(bool(input.read(persisted.data(), std::streamsize(persisted.size()))));
        ASSERT_TRUE(persisted == legacy);
    }
}
// Staged entries share one publication and are absent after recovery until then.
TEST(Durable, tdurablestate_staged_entries_publish_together) {
    TFiles files;
    int publications = 0;
    const auto entry = [](uint64_t term) {
        auto value = NewHoldedMessage<TLogEntry>();
        value->Term = term;
        return value;
    };
    const auto hook = [&](auto stage) { if (stage == TDurableState::EStage::Renamed) ++publications; };
    {
        TDurableState state(files.Name, 1, hook);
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
        TDurableState state(files.Name, 1, hook);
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
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 5);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_EQ(recovered.Get(4)->Term, 3);
}

TEST(Durable, tdurablestate_crash_during_flush_keeps_complete_log) {
    for (const auto crashAt : {TDurableState::EStage::FileSynced, TDurableState::EStage::Renamed}) {
        TFiles files;
        {
            TDurableState state(files.Name, 1);
            state.CurrentTerm = 3;
            state.Commit();
        }
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            bool flushing = false;
            TDurableState state(files.Name, 1, [&](auto stage) { if (flushing && stage == crashAt) _exit(77); });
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
        TDurableState recovered(files.Name, 1);
        ASSERT_EQ(recovered.LastLogIndex, crashAt == TDurableState::EStage::Renamed ? 3 : 0);
    }
}

void TFiles::Seed() {
    TDurableState state(Name, 1);
    state.CurrentTerm = 3;
    state.VotedFor = 2;
    state.Append(Entry(1, "first"));
    state.Append(Entry(2, "second"));
}
std::string Data(TDurableState& state, int64_t index) {
    auto entry = state.Get(index);
    return std::string(entry->Data, entry->Len - sizeof(TLogEntry));
}
enum class EOperation { Append, Truncate, Vote, Replace, CommitIndex };
void Operate(TDurableState& state, EOperation operation) {
    if (operation == EOperation::Truncate) state.RemoveLast();
    else if (operation == EOperation::CommitIndex) {
        state.CommitIndex = 1;
        state.Commit();
    }
    else if (operation == EOperation::Vote) {
        state.CurrentTerm = 4;
        state.VotedFor = 3;
        state.Commit();
    } else state.Append(Entry(3, "replacement"));
}
void Check(TDurableState& state, EOperation operation, bool updated) {
    ASSERT_EQ(state.CurrentTerm, updated && operation == EOperation::Vote ? 4 : 3);
    ASSERT_EQ(state.VotedFor, updated && operation == EOperation::Vote ? 3 : 2);
    const auto oldCount = operation == EOperation::Replace ? 1 : 2;
    const auto count = !updated ? oldCount : operation == EOperation::Truncate ? 1 :
        operation == EOperation::Vote || operation == EOperation::CommitIndex ? 2 : oldCount + 1;
    ASSERT_EQ(state.LastLogIndex, count);
    ASSERT_EQ(state.CommitIndex, updated && operation == EOperation::CommitIndex ? 1 : 0);
    ASSERT_STREQ(Data(state, 1).c_str(), "first");
    if (count >= 2) {
        const bool replaced = updated && operation == EOperation::Replace;
        ASSERT_STREQ(Data(state, 2).c_str(), replaced ? "replacement" : "second");
        ASSERT_EQ(state.Get(2)->Term, replaced ? 3 : 2);
    }
    if (count == 3) ASSERT_STREQ(Data(state, 3).c_str(), "replacement");
    ASSERT_EQ(state.LastLogTerm, state.Get(count)->Term);
}
void Wait(pid_t child, int expected) {
    int status;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), expected);
}

// A log keeps growing while compaction is deferred (a voter is down, or its
// size limit is too small). Publish() lets the log sidecar grow to the
// platform offset limit, so reopening must accept a log above the 256 MiB
// that once bounded every mapped file; a restarted node otherwise aborts.
TEST(Durable, tdurablestate_reopens_log_above_streamed_maximum) {
    TFiles files;
    constexpr size_t entryBytes = 60000;
    constexpr uint64_t entries = (uint64_t(TSnapshot::MaxStreamedBytes) + (16 << 20)) / entryBytes;
    {
        TDurableState state(files.Name, 1);
        state.CurrentTerm = 1;
        for (uint64_t i = 0; i < entries; ++i) {
            auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + entryBytes);
            entry->Term = 1;
            memset(entry->Data, 'l', entryBytes);
            state.Append(entry);
        }
        state.CommitIndex = entries;
        state.Commit();
    }
    uint64_t logBytes = 0;
    for (const auto& file : fs::directory_iterator(files.Directory))
        if (file.path().filename().string().find(".log.") != std::string::npos)
            logBytes = std::max<uint64_t>(logBytes, file.file_size());
    ASSERT_TRUE(logBytes > TSnapshot::MaxStreamedBytes);
    TDurableState reopened(files.Name, 1);
    ASSERT_EQ(reopened.LastLogIndex, entries);
    ASSERT_EQ(reopened.CommitIndex, entries);
    ASSERT_EQ(reopened.LogTerm(entries), 1);
}
TEST(Durable, crash_at_every_publication_boundary) {
    for (auto operation : {EOperation::Append, EOperation::Truncate, EOperation::Vote, EOperation::Replace, EOperation::CommitIndex}) {
        for (auto stage : {TStage::TempCreated, TStage::PayloadStarted, TStage::Written, TStage::FileSynced,
                           TStage::Renamed, TStage::DirectorySynced}) {
            TFiles files;
            files.Seed();
            const auto child = fork();
            ASSERT_TRUE(child >= 0);
            if (child == 0) {
                try {
                    bool armed = false;
                    TDurableState state(files.Name, 1, [&](auto point) {
                        if (armed && point == stage) _exit(90);
                    });
                    if (operation == EOperation::Replace) state.RemoveLast();
                    armed = true;
                    Operate(state, operation);
                } catch (...) { _exit(2); }
                _exit(3);
            }
            Wait(child, 90);
            TDurableState recovered(files.Name, 1);
            Check(recovered, operation, stage >= TStage::Renamed);
        }
    }
}

TEST(Durable, snapshot_install_crash_at_every_publication_boundary) {
    const std::array<std::pair<TStage, bool>, 16> crashStages{{
        {TStage::SnapshotTempCreated, false},
        {TStage::SnapshotWritten, false},
        {TStage::SnapshotFileSynced, false},
        {TStage::SnapshotRenamed, false},
        {TStage::SnapshotDirectorySynced, false},
        {TStage::LogTempCreated, false},
        {TStage::LogWritten, false},
        {TStage::LogFileSynced, false},
        {TStage::LogRenamed, false},
        {TStage::LogDirectorySynced, false},
        {TStage::TempCreated, false},
        {TStage::PayloadStarted, false},
        {TStage::Written, false},
        {TStage::FileSynced, false},
        {TStage::Renamed, true},
        {TStage::DirectorySynced, true},
    }};
    const TSnapshot installed{2, 2, {1, 2}, "installed checkpoint"};
    for (const auto& [stage, updated] : crashStages) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                bool armed = false;
                TDurableState state(files.Name, 1, [&](auto point) {
                    if (armed && point == stage) _exit(90);
                });
                armed = true;
                state.InstallSnapshot(installed);
            } catch (...) { _exit(2); }
            _exit(3);
        }
        Wait(child, 90);

        TDurableState recovered(files.Name, 1);
        const auto imageBase = files.Image().string();
        ASSERT_EQ(recovered.CurrentTerm, 3);
        ASSERT_EQ(recovered.VotedFor, 2);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        if (updated) {
            ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == installed);
            ASSERT_EQ(recovered.SnapshotIndex, 2);
            ASSERT_EQ(recovered.CommitIndex, 2);
        } else {
            ASSERT_FALSE(bool(recovered.GetSnapshot()));
            ASSERT_EQ(recovered.CommitIndex, 0);
            ASSERT_STREQ(Data(recovered, 1).c_str(), "first");
            ASSERT_STREQ(Data(recovered, 2).c_str(), "second");
            ASSERT_FALSE(fs::exists(imageBase + ".snapshot.2.2"));
            ASSERT_FALSE(fs::exists(imageBase + ".snapshot.2.2.tmp"));
            ASSERT_FALSE(fs::exists(imageBase + ".log.2"));
            ASSERT_FALSE(fs::exists(imageBase + ".log.2.tmp"));
        }
    }
}

// A staged snapshot payload: an unnamed file written once, with its CRC, as
// a capture produces it (ISnapshotDataFile and ISnapshotDataChecksum).
class TStagedPayload final : public TSnapshotDataSource, public ISnapshotDataChecksum,
        public ISnapshotDataFile {
public:
    TStagedPayload(const fs::path& directory, std::string bytes)
        : Fd(open(directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600)), Bytes(std::move(bytes)) {
        EXPECT_TRUE(Fd >= 0);
        EXPECT_EQ(write(Fd, Bytes.data(), Bytes.size()), Bytes.size());
    }
    ~TStagedPayload() override { close(Fd); }
    uint64_t Size() const override { return Bytes.size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes.size()) return 0;
        const auto count = std::min<size_t>(destination.size(), Bytes.size() - offset);
        memcpy(destination.data(), Bytes.data() + offset, count);
        return count;
    }
    uint32_t PayloadChecksum() const override { return Crc32(Bytes); }
    int FileDescriptor() const override { return Fd; }
    ino_t Inode() const {
        struct stat info;
        EXPECT_EQ(fstat(Fd, &info), 0);
        return info.st_ino;
    }
private:
    int Fd;
    std::string Bytes;
};
std::string PayloadPattern(size_t size, unsigned seed) {
    std::string bytes(size, '\0');
    uint32_t state = seed * 2654435761u + 1;
    for (auto& byte : bytes) {
        state = state * 1664525u + 1013904223u;
        byte = char(state >> 24);
    }
    return bytes;
}
TSnapshot StagedSnapshot(const fs::path& directory, uint64_t index, uint64_t term, const std::string& payload) {
    TSnapshot snapshot{index, term, {1, 2}, {}};
    snapshot.DataSource = std::make_shared<TStagedPayload>(directory, payload);
    return snapshot;
}
std::string SnapshotPayload(const TSnapshot& snapshot) {
    std::string bytes(snapshot.DataSize(), '\0');
    for (size_t offset = 0; offset < bytes.size();) {
        const auto read = snapshot.ReadDataRange(offset, std::span<char>(bytes.data() + offset, bytes.size() - offset));
        EXPECT_TRUE(read > 0);
        offset += read;
    }
    return bytes;
}
std::string ManifestMagic(const TFiles& files) {
    std::ifstream in(files.Image(), std::ios::binary);
    std::string magic(8, '\0');
    in.read(magic.data(), magic.size());
    return magic;
}
TDurableState::TOptions AdoptingOptions(bool copy = false) {
    TDurableState::TOptions options;
    options.AdoptSnapshotPayload = true;
    options.CopySnapshotPayload = copy;
    return options;
}

// With AdoptSnapshotPayload, a staged payload is linked into the state
// directory (the same inode), the sidecar holds only metadata, and the
// manifest binds the payload by length and CRC-32 (MRFTD010). The store
// reopens without the option. Copying gives the same store with a file of
// its own; without the option nothing changes.
TEST(Durable, durable_adopts_staged_snapshot_payload) {
    const auto payload = PayloadPattern(300000, 1);
    for (const auto mode : {0, 1, 2}) {  // link, copy, option off
        TFiles files;
        files.Seed();
        const auto base = files.Image().string();
        ino_t sourceInode = 0;
        {
            TDurableState state(files.Name, 1, mode == 2 ? TDurableState::TOptions{} : AdoptingOptions(mode == 1));
            auto snapshot = StagedSnapshot(files.Directory, 2, 2, payload);
            sourceInode = static_cast<const TStagedPayload&>(*snapshot.DataSource).Inode();
            state.InstallSnapshot(snapshot);
        }
        if (mode == 2) {
            ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
            ASSERT_TRUE(fs::file_size(base + ".snapshot.2.2") > payload.size());
            ASSERT_STREQ(ManifestMagic(files).c_str(), "MRFTD009");
        } else {
            ASSERT_TRUE(fs::exists(base + ".payload.2.2"));
            ASSERT_EQ(fs::file_size(base + ".payload.2.2"), payload.size());
            ASSERT_TRUE(fs::file_size(base + ".snapshot.2.2") < 4096);
            ASSERT_STREQ(ManifestMagic(files).c_str(), "MRFTD010");
            struct stat info;
            ASSERT_EQ(stat((base + ".payload.2.2").c_str(), &info), 0);
            ASSERT_TRUE(mode == 0 ? info.st_ino == sourceInode : info.st_ino != sourceInode);
        }
        TDurableState recovered(files.Name, 1);
        ASSERT_EQ(recovered.SnapshotIndex, 2);
        ASSERT_EQ(recovered.CommitIndex, 2);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        ASSERT_TRUE(bool(recovered.GetSnapshot()));
        ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == payload);
    }
}

// Each snapshot publication records where it spent its time: the adopted
// payload's sync and link, the sidecar, the manifest and the removal of the
// replaced files, in both publication modes. Log-only publications leave
// the record alone.
TEST(Durable, durable_snapshot_publication_timings) {
    for (const bool async : {false, true}) {
        TFiles files;
        files.Seed();
        auto options = AdoptingOptions();
        options.AsyncPublication = async;
        TDurableState state(files.Name, 1, options);
        state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, PayloadPattern(40000, 1)));
        using EStage = TDurableState::EStage;
        const auto first = state.LastSnapshotPublicationTimings();
        ASSERT_EQ(first.Index, 2);
        for (const auto stage : {EStage::PayloadFileSynced, EStage::PayloadRenamed, EStage::SnapshotFileSynced,
                EStage::FileSynced, EStage::DirectorySynced})
            ASSERT_TRUE(first.Stages[size_t(stage)].count() > 0);
        ASSERT_TRUE(first.RemoveReplaced.count() > 0);
        ASSERT_TRUE(first.Total() >= first.Stages[size_t(EStage::PayloadFileSynced)]);
        state.Append(Entry(2, "third"));
        state.CommitIndex = 3;
        state.Commit();
        state.WaitDurable();
        const auto after = state.LastSnapshotPublicationTimings();
        ASSERT_EQ(after.Index, 2);
        ASSERT_TRUE(after.Total() == first.Total());
        state.InstallSnapshot(StagedSnapshot(files.Directory, 3, 2, PayloadPattern(40000, 2)));
        ASSERT_EQ(state.LastSnapshotPublicationTimings().Index, 3);
    }
}

// With asynchronous publication, the files a snapshot replaced (payload,
// sidecar, log generation) are removed on the publisher thread: still there
// when the install returns, gone once the queued removal runs. The removal
// is not a write and completes no ticket. Reopening after a crash in
// between removes them as orphans.
TEST(Durable, durable_async_removes_replaced_snapshot_files_on_publisher) {
    for (const bool crash : {false, true}) {
        TFiles files;
        files.Seed();
        const auto base = files.Image().string();
        auto options = AdoptingOptions();
        options.AsyncPublication = true;
        options.ManualExecution = true;
        {
            TDurableState state(files.Name, 1, options);
            state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, PayloadPattern(40000, 1)));
            while (state.ExecuteQueuedPublication()) { }
            ASSERT_TRUE(fs::exists(base + ".payload.2.2"));
            state.Append(Entry(2, "third"));
            state.CommitIndex = 3;
            state.Commit();
            while (state.ExecuteQueuedPublication()) { }
            std::vector<std::string> logs;
            for (const auto& entry : fs::directory_iterator(files.Directory))
                if (entry.path().string().find(".log.") != std::string::npos) logs.push_back(entry.path().string());
            ASSERT_EQ(logs.size(), 1);
            const auto ticket = state.DurableTicket();
            state.InstallSnapshot(StagedSnapshot(files.Directory, 3, 2, PayloadPattern(40000, 2)));
            ASSERT_TRUE(state.LastSnapshotPublicationTimings().RemoveReplaced < std::chrono::milliseconds(50));
            ASSERT_TRUE(fs::exists(base + ".payload.2.2"));
            ASSERT_TRUE(fs::exists(base + ".snapshot.2.2"));
            ASSERT_TRUE(fs::exists(logs.front()));
            ASSERT_TRUE(fs::exists(base + ".payload.3.2"));
            if (crash) {
                // Abandon the queued removal, as a crash would.
                const auto copy = files.Directory.string() + ".crash";
                fs::copy(files.Directory, copy, fs::copy_options::recursive);
                while (state.ExecuteQueuedPublication()) { }
                fs::remove_all(files.Directory);
                fs::rename(copy, files.Directory);
            } else {
                const auto beforeWrites = state.PublicationWrites();
                ASSERT_TRUE(state.ExecuteQueuedPublication());
                ASSERT_FALSE(state.ExecuteQueuedPublication());
                ASSERT_EQ(state.PublicationWrites(), beforeWrites);
                ASSERT_EQ(state.DurableTicket(), ticket + 1);
            }
            if (!crash) {
                ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
                ASSERT_FALSE(fs::exists(base + ".snapshot.2.2"));
                ASSERT_FALSE(fs::exists(logs.front()));
            }
        }
        TDurableState recovered(files.Name, 1);
        ASSERT_EQ(recovered.SnapshotIndex, 3);
        ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
        ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
        ASSERT_FALSE(fs::exists(base + ".snapshot.2.2"));
    }
}

// With asynchronous publication, a snapshot's payload and sidecar are
// written before the queue drains: they come before a queued log append's
// stages, and the log generation and manifest come after them. The result
// recovers like any other publication.
TEST(Durable, durable_async_writes_snapshot_files_before_queue_drain) {
    using EStage = TDurableState::EStage;
    TFiles files;
    files.Seed();
    std::vector<EStage> stages;
    auto options = AdoptingOptions();
    options.AsyncPublication = true;
    options.ManualExecution = true;
    {
        TDurableState state(files.Name, 1, options, [&](EStage stage) { stages.push_back(stage); });
        state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, PayloadPattern(40000, 1)));
        while (state.ExecuteQueuedPublication()) { }
        state.Append(Entry(2, "third"));
        state.CommitIndex = 3;
        state.Commit();
        stages.clear();
        state.InstallSnapshot(StagedSnapshot(files.Directory, 3, 2, PayloadPattern(40000, 2)));
        const auto at = [&](EStage stage) {
            return size_t(std::find(stages.begin(), stages.end(), stage) - stages.begin());
        };
        ASSERT_TRUE(at(EStage::LogAppendStarted) < stages.size());
        ASSERT_TRUE(at(EStage::PayloadRenamed) < at(EStage::LogAppendStarted));
        ASSERT_TRUE(at(EStage::SnapshotRenamed) < at(EStage::LogAppendStarted));
        ASSERT_TRUE(at(EStage::LogTempCreated) > at(EStage::LogAppendFileSynced));
        ASSERT_EQ(stages.back(), EStage::DirectorySynced);
        // The drain is timed apart from the stages.
        const auto& timings = state.LastSnapshotPublicationTimings();
        ASSERT_EQ(timings.Index, 3);
        ASSERT_TRUE(timings.Stages[size_t(EStage::PayloadFileSynced)].count() > 0);
        ASSERT_TRUE(timings.Stages[size_t(EStage::DirectorySynced)].count() > 0);
        while (state.ExecuteQueuedPublication()) { }
    }
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.SnapshotIndex, 3);
    ASSERT_EQ(recovered.LastLogIndex, 3);
    ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
}

// A later snapshot replaces the payload file and removes the previous one;
// a snapshot that is not adoptable (a materialized payload) goes back into
// the sidecar, removes the payload file and the manifest returns to MRFTD009.
TEST(Durable, durable_adopted_payload_follows_snapshot_replacement) {
    TFiles files;
    files.Seed();
    const auto base = files.Image().string();
    const auto second = PayloadPattern(50000, 2);
    {
        TDurableState state(files.Name, 1, AdoptingOptions());
        state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, PayloadPattern(40000, 1)));
        state.Append(Entry(3, "third"));
        state.CommitIndex = 3;
        state.Commit();
        state.InstallSnapshot(StagedSnapshot(files.Directory, 3, 3, second));
        ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
        ASSERT_FALSE(fs::exists(base + ".snapshot.2.2"));
        ASSERT_TRUE(fs::exists(base + ".payload.3.3"));
    }
    {
        TDurableState reopened(files.Name, 1, AdoptingOptions());
        ASSERT_TRUE(SnapshotPayload(*reopened.GetSnapshot()) == second);
        reopened.Append(Entry(3, "fourth"));
        reopened.CommitIndex = 4;
        reopened.Commit();
        reopened.InstallSnapshot(TSnapshot{4, 3, {1, 2}, "materialized"});
        ASSERT_FALSE(fs::exists(base + ".payload.3.3"));
    }
    ASSERT_STREQ(ManifestMagic(files).c_str(), "MRFTD009");
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == "materialized");
    ASSERT_FALSE(fs::exists(base + ".payload.3.3"));
}

// Recovery checks the payload file against the manifest: a missing file, a
// wrong length or one changed byte each refuse to open, with its own message.
TEST(Durable, durable_rejects_damaged_adopted_payload) {
    const auto payload = PayloadPattern(70000, 3);
    const std::vector<std::pair<std::string, std::function<void(const std::string&)>>> damages{
        {"missing", [](const std::string& path) { ASSERT_EQ(unlink(path.c_str()), 0); }},
        {"length", [](const std::string& path) { fs::resize_file(path, fs::file_size(path) - 1); }},
        {"length", [](const std::string& path) { fs::resize_file(path, fs::file_size(path) + 1); }},
        {"checksum", [](const std::string& path) {
            const int fd = open(path.c_str(), O_RDWR);
            ASSERT_TRUE(fd >= 0);
            char byte = 0;
            ASSERT_EQ(pread(fd, &byte, 1, 12345), 1);
            byte ^= 0x20;
            ASSERT_EQ(pwrite(fd, &byte, 1, 12345), 1);
            close(fd);
        }},
    };
    for (const auto& [expected, damage] : damages) {
        TFiles files;
        files.Seed();
        {
            TDurableState state(files.Name, 1, AdoptingOptions());
            state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, payload));
        }
        damage(files.Image().string() + ".payload.2.2");
        try {
            TDurableState recovered(files.Name, 1);
            FAIL() << FormatFailure("a damaged payload (%s) was accepted", expected.c_str());
        } catch (const std::runtime_error& error) {
            if (!strstr(error.what(), expected.c_str()))
                FAIL() << FormatFailure("expected '%s' in: %s", expected.c_str(), error.what());
        }
    }
}

// A crash at any boundary of an adopted publication recovers either the
// previous state, with no payload or sidecar left behind, or the new
// snapshot with its payload, never a manifest naming a missing payload.
TEST(Durable, adopted_payload_crash_at_every_publication_boundary) {
    const std::vector<std::pair<TStage, bool>> crashStages{
        {TStage::PayloadFileSynced, false},
        {TStage::PayloadRenamed, false},
        {TStage::SnapshotTempCreated, false},
        {TStage::SnapshotWritten, false},
        {TStage::SnapshotFileSynced, false},
        {TStage::SnapshotRenamed, false},
        {TStage::SnapshotDirectorySynced, false},
        {TStage::LogDirectorySynced, false},
        {TStage::TempCreated, false},
        {TStage::Written, false},
        {TStage::FileSynced, false},
        {TStage::Renamed, true},
        {TStage::DirectorySynced, true},
    };
    const auto payload = PayloadPattern(120000, 4);
    for (const bool copy : {false, true}) {
        for (const auto& [stage, updated] : crashStages) {
            TFiles files;
            files.Seed();
            const auto child = fork();
            ASSERT_TRUE(child >= 0);
            if (child == 0) {
                try {
                    bool armed = false;
                    TDurableState state(files.Name, 1, AdoptingOptions(copy), [&](auto point) {
                        if (armed && point == stage) _exit(90);
                    });
                    auto snapshot = StagedSnapshot(files.Directory, 2, 2, payload);
                    armed = true;
                    state.InstallSnapshot(snapshot);
                } catch (...) { _exit(2); }
                _exit(3);
            }
            Wait(child, 90);
            TDurableState recovered(files.Name, 1);
            const auto base = files.Image().string();
            ASSERT_EQ(recovered.CurrentTerm, 3);
            if (updated) {
                ASSERT_TRUE(bool(recovered.GetSnapshot()));
                ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == payload);
                ASSERT_TRUE(fs::exists(base + ".payload.2.2"));
            } else {
                ASSERT_FALSE(bool(recovered.GetSnapshot()));
                ASSERT_STREQ(Data(recovered, 2).c_str(), "second");
                ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
                ASSERT_FALSE(fs::exists(base + ".payload.2.2.tmp"));
                ASSERT_FALSE(fs::exists(base + ".snapshot.2.2"));
            }
        }
    }
}

TEST(Durable, crash_before_manifest_publication_discards_unpublished_log_changes) {
    const auto generationStages = {TStage::LogTempCreated, TStage::LogWritten, TStage::LogFileSynced,
        TStage::LogRenamed, TStage::LogDirectorySynced};
    for (auto stage : generationStages) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                bool armed = false;
                TDurableState state(files.Name, 1, [&](auto point) {
                    if (armed && point == stage) _exit(90);
                });
                armed = true;
                state.RemoveLast();
            } catch (...) { _exit(2); }
            _exit(3);
        }
        Wait(child, 90);
        TDurableState recovered(files.Name, 1);
        Check(recovered, EOperation::Truncate, false);
        ASSERT_FALSE(fs::exists(files.Name + ".durable.1.log.2"));
        ASSERT_FALSE(fs::exists(files.Name + ".durable.1.log.2.tmp"));
    }

    for (auto stage : {TStage::LogAppendStarted, TStage::LogAppendWritten, TStage::LogAppendFileSynced}) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                bool armed = false;
                TDurableState state(files.Name, 1, [&](auto point) {
                    if (armed && point == stage) _exit(90);
                });
                armed = true;
                state.Append(Entry(3, "unpublished"));
            } catch (...) { _exit(2); }
            _exit(3);
        }
        Wait(child, 90);
        TDurableState recovered(files.Name, 1);
        Check(recovered, EOperation::Append, false);
    }
}

TEST(Durable, acknowledged_updates_survive_immediate_exit) {
    for (auto operation : {EOperation::Append, EOperation::Truncate, EOperation::Vote, EOperation::Replace, EOperation::CommitIndex}) {
        TFiles files;
        files.Seed();
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDurableState state(files.Name, 1);
                if (operation == EOperation::Replace) state.RemoveLast();
                Operate(state, operation);
                _exit(0); // No destructors or stream flushing after acknowledgement.
            } catch (...) { _exit(2); }
        }
        Wait(child, 0);
        TDurableState recovered(files.Name, 1);
        Check(recovered, operation, true);
    }
}

struct TEndpoint : INode {
    std::vector<TMessageHolder<TMessage>> Sent;
    std::vector<std::string>* Events = nullptr;
    void Send(TMessageHolder<TMessage> message) override {
        Sent.push_back(std::move(message));
        if (Events) Events->push_back("ack");
    }
    void Drain() override {}
};

TEST(Durable, follower_persists_commit_before_ack_and_recovers_it) {
    TFiles files;
    std::vector<std::string> events;
    auto peer = std::make_shared<TEndpoint>();
    peer->Events = &events;
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, [&](auto stage) {
            if (stage == TStage::DirectorySynced) events.push_back("durable");
        });
        TRaft raft(state, 1, {{2, peer}});
        events.clear(); // Ignore initial image and voter-binding publications.
        auto request = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 1},
            TAppendEntriesRequest{.PrevLogIndex = 0, .PrevLogTerm = 0, .LeaderCommit = 1,
                                  .LeaderId = 2, .Nentries = 1});
        request.InitPayload(1);
        request.Payload[0] = Entry(1, "committed");
        raft.Process(ITimeSource::Time{}, request);
        ASSERT_EQ(state->CommitIndex, 1);
        ASSERT_EQ(peer->Sent.size(), 1);
        ASSERT_TRUE(peer->Sent.back().Cast<TAppendEntriesResponse>()->Success);
        ASSERT_TRUE((events == std::vector<std::string>{"durable", "ack"}));
    }
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.CommitIndex, 1);
    ASSERT_EQ(recovered.LastLogIndex, 1);
    bool protectedEntry = false;
    try { recovered.RemoveLast(); }
    catch (const std::logic_error&) { protectedEntry = true; }
    ASSERT_TRUE(protectedEntry);
    ASSERT_EQ(recovered.LastLogIndex, 1);
}

TDurableState::TOptions AsyncCompactionOptions(bool manual);
// TOptions::AsyncCompaction through Raft: CompactShared returns before the
// snapshot files are written, and a one-voter leader's next entry commits
// once its own publication is durable, without phase 1.
TEST(Durable, leader_commits_during_async_compaction) {
    TFiles files;
    const auto options = AsyncCompactionOptions(true);
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, options);
        state->CurrentTerm = 1;
        state->BindVoters({1});
        while (state->ExecuteQueuedPublication()) { }
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto rsm = std::make_shared<TDurableControlRsm>();
        rsm->State.Epoch = 1;
        TRequestProcessor processor(raft, rsm, {});
        raft->Become(EState::LEADER);
        const auto append = [&](const std::string& data) {
            (void)raft->Append(Entry(1, data));
        };
        const auto settle = [&] {
            while (state->ExecuteQueuedPublication()) { }
            raft->ReleaseDurableMessages();
            processor.ProcessCommitted();
        };
        settle();
        for (const auto* data : {"one", "two", "three"}) append(data);
        settle();
        const auto base = state->CommitIndex;
        ASSERT_TRUE(base >= 3);
        ASSERT_EQ(rsm->LastAppliedIndex, base);

        const auto snapshot = raft->CompactShared();
        ASSERT_EQ(snapshot->Index, base);
        ASSERT_EQ(state->SnapshotIndex, base);
        ASSERT_TRUE(state->HasPendingCompaction());

        append("four");
        ASSERT_EQ(state->CommitIndex, base);  // Not durable yet.
        settle();
        ASSERT_EQ(state->CommitIndex, base + 1);
        ASSERT_EQ(rsm->LastAppliedIndex, base + 1);
        ASSERT_TRUE(state->HasPendingCompaction());  // Phase 1 has not run.

        ASSERT_TRUE(state->ExecutePendingCompactionFiles());
        append("five");
        ASSERT_FALSE(state->HasPendingCompaction());
        settle();
        ASSERT_EQ(state->CommitIndex, base + 2);
    }
    TDurableState recovered(files.Name, 1);
    ASSERT_TRUE(recovered.SnapshotIndex >= 3);
    ASSERT_TRUE(Data(recovered, recovered.LastLogIndex) == "five");
    ASSERT_TRUE(Data(recovered, recovered.LastLogIndex - 1) == "four");
}

TEST(Durable, follower_batches_durable_append_before_ack) {
    TFiles files;
    std::vector<std::string> events;
    auto peer = std::make_shared<TEndpoint>();
    peer->Events = &events;
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, [&](auto stage) {
            if (stage == TDurableState::EStage::DirectorySynced) events.push_back("durable");
        });
        TRaft raft(state, 1, {{2, peer}});
        events.clear();

        auto request = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 1},
            TAppendEntriesRequest{.PrevLogIndex = 0, .PrevLogTerm = 0, .LeaderCommit = 2,
                                  .LeaderId = 2, .Nentries = 3});
        request.InitPayload(3);
        request.Payload[0] = Entry(1, "first");
        request.Payload[1] = Entry(1, "second");
        request.Payload[2] = Entry(1, "third");
        raft.Process(ITimeSource::Time{}, request);

        ASSERT_EQ(state->LastLogIndex, 3);
        ASSERT_EQ(state->CommitIndex, 2);
        ASSERT_EQ(peer->Sent.size(), 1);
        const auto response = peer->Sent.back().Cast<TAppendEntriesResponse>();
        ASSERT_TRUE(response->Success);
        ASSERT_EQ(response->MatchIndex, 3);
        ASSERT_TRUE((events == std::vector<std::string>{"durable", "ack"}));
    }

    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 3);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_STREQ(Data(recovered, 1).c_str(), "first");
    ASSERT_STREQ(Data(recovered, 2).c_str(), "second");
    ASSERT_STREQ(Data(recovered, 3).c_str(), "third");
}

TEST(Durable, durable_append_rejects_invalid_terms_before_mutation) {
    TFiles files;
    files.Seed();
    auto readImage = [&] {
        std::ifstream input(files.Image(), std::ios::binary);
        return std::string{std::istreambuf_iterator<char>(input), {}};
    };
    const auto originalImage = readImage();
    {
        TDurableState state(files.Name, 1);
        auto rejectsInvalid = [&](auto operation) {
            bool rejected = false;
            try { operation(); }
            catch (const std::invalid_argument&) { rejected = true; }
            ASSERT_TRUE(rejected);
            ASSERT_EQ(state.LastLogIndex, 2);
            ASSERT_EQ(state.LastLogTerm, 2);
            ASSERT_EQ(state.CommitIndex, 0);
            ASSERT_STREQ(Data(state, 1).c_str(), "first");
            ASSERT_STREQ(Data(state, 2).c_str(), "second");
        };

        rejectsInvalid([&] { state.Append(Entry(0, "zero term")); });
        rejectsInvalid([&] { state.Append(Entry(1, "decreasing term")); });
        rejectsInvalid([&] { state.Append(Entry(4, "future term")); });

        std::vector<TMessageHolder<TLogEntry>> invalidBatch{
            Entry(3, "valid first"), Entry(2, "decreasing second")};
        rejectsInvalid([&] { state.AppendBatch(invalidBatch); });

        std::vector<TMessageHolder<TLogEntry>> invalidReplacement{
            Entry(2, "valid replacement"), Entry(1, "decreasing replacement")};
        rejectsInvalid([&] { state.ReplaceSuffixAndAppendBatch(2, invalidReplacement, 0); });
    }
    ASSERT_TRUE(readImage() == originalImage);
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.LastLogTerm, 2);
    ASSERT_EQ(recovered.CommitIndex, 0);
    ASSERT_STREQ(Data(recovered, 1).c_str(), "first");
    ASSERT_STREQ(Data(recovered, 2).c_str(), "second");
}

TEST(Durable, in_memory_state_rejects_invalid_terms_before_mutation) {
    std::vector<TMessageHolder<TLogEntry>> original{Entry(1, "first"), Entry(2, "second")};
    TState state(3, 0, original);
    auto rejectsInvalid = [&](auto operation) {
        bool rejected = false;
        try { operation(); }
        catch (const std::invalid_argument&) { rejected = true; }
        ASSERT_TRUE(rejected);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.LastLogTerm, 2);
        ASSERT_EQ(state.CommitIndex, 0);
        auto first = state.Get(1);
        auto second = state.Get(2);
        ASSERT_STREQ(std::string(first->Data, first->Len - sizeof(TLogEntry)).c_str(), "first");
        ASSERT_STREQ(std::string(second->Data, second->Len - sizeof(TLogEntry)).c_str(), "second");
    };

    rejectsInvalid([&] { state.Append(Entry(0, "zero term")); });
    rejectsInvalid([&] { state.Append(Entry(1, "decreasing term")); });
    rejectsInvalid([&] { state.Append(Entry(4, "future term")); });

    std::vector<TMessageHolder<TLogEntry>> invalidBatch{
        Entry(3, "valid first"), Entry(2, "decreasing second")};
    rejectsInvalid([&] { state.AppendBatch(invalidBatch); });
    rejectsInvalid([&] { state.AppendBatchAndCommit(invalidBatch, 3); });

    std::vector<TMessageHolder<TLogEntry>> invalidReplacement{
        Entry(2, "valid replacement"), Entry(1, "decreasing replacement")};
    rejectsInvalid([&] { state.ReplaceSuffixAndAppendBatch(2, invalidReplacement, 0); });

    bool rejected = false;
    try { TState malformed(3, 0, {Entry(1, "first"), Entry(0, "zero term")}); }
    catch (const std::invalid_argument&) { rejected = true; }
    ASSERT_TRUE(rejected);
}

TEST(Durable, follower_replaces_durable_suffix_in_one_publish) {
    TFiles files;
    std::vector<std::string> events;
    auto peer = std::make_shared<TEndpoint>();
    peer->Events = &events;
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, [&](auto stage) {
            if (stage == TDurableState::EStage::DirectorySynced) events.push_back("durable");
        });
        state->CurrentTerm = 2;
        state->Commit();
        state->Append(Entry(1, "first"));
        state->Append(Entry(1, "old-second"));
        state->Append(Entry(2, "old-third"));
        TRaft raft(state, 1, {{2, peer}});
        events.clear();

        auto request = NewHoldedMessage(TMessageEx{.Src = 2, .Dst = 1, .Term = 2},
            TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 1, .LeaderCommit = 2,
                                  .LeaderId = 2, .Nentries = 2});
        request.InitPayload(2);
        request.Payload[0] = Entry(2, "new-second");
        request.Payload[1] = Entry(2, "new-third");
        raft.Process(ITimeSource::Time{}, request);

        ASSERT_EQ(state->LastLogIndex, 3);
        ASSERT_EQ(state->CommitIndex, 2);
        ASSERT_TRUE((events == std::vector<std::string>{"durable", "ack"}));
    }

    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.LastLogIndex, 3);
    ASSERT_EQ(recovered.CommitIndex, 2);
    ASSERT_STREQ(Data(recovered, 1).c_str(), "first");
    ASSERT_STREQ(Data(recovered, 2).c_str(), "new-second");
    ASSERT_STREQ(Data(recovered, 3).c_str(), "new-third");
}

TEST(Durable, publication_order) {
    TFiles files;
    files.Seed();
    std::vector<TStage> stages;
    TDurableState state(files.Name, 1, [&](auto stage) { stages.push_back(stage); });
    state.CurrentTerm = 4;
    state.Commit();
    const std::vector<TStage> expected{TStage::TempCreated, TStage::PayloadStarted, TStage::Written,
                                      TStage::FileSynced, TStage::Renamed, TStage::DirectorySynced};
    ASSERT_TRUE(stages == expected);
}

// Asynchronous publication (TDurableState::TOptions::AsyncPublication):
// tickets in order, completions in ticket order, everything durable once
// waited for, and on disk after a reopen.
TEST(Durable, async_publication_completes_in_ticket_order) {
    TFiles files;
    std::vector<uint64_t> completed;
    std::mutex completedMutex;
    {
        TDurableState state(files.Name, 1, TDurableState::TOptions{.AsyncPublication = true});
        ASSERT_TRUE(state.PublishesAsynchronously());
        state.SetCompletionCallback([&](uint64_t ticket) {
            std::lock_guard lock(completedMutex);
            completed.push_back(ticket);
        });
        state.CurrentTerm = 2;
        state.Commit();
        for (int i = 0; i < 50; ++i) state.Append(Entry(2, "entry " + std::to_string(i)));
        state.WaitDurable();
        ASSERT_EQ(state.DurableTicket(), state.MutationTicket());
        ASSERT_EQ(state.DurableIndex(), 50);
        ASSERT_EQ(state.PendingPublications(), 0);
    }
    ASSERT_TRUE(std::is_sorted(completed.begin(), completed.end()));
    ASSERT_TRUE(std::adjacent_find(completed.begin(), completed.end()) == completed.end());
    ASSERT_EQ(completed.back(), 51);  // One commit, then 50 appends.
    TDurableState reopened(files.Name, 1);
    ASSERT_EQ(reopened.LastLogIndex, 50);
    ASSERT_TRUE(Data(reopened, 1) == "entry 0");
    ASSERT_TRUE(Data(reopened, 50) == "entry 49");
}

// Until the I/O thread has written a publication, its ticket and log index
// are not reported durable.
TEST(Durable, async_publication_reports_durability_late) {
    TFiles files;
    std::atomic<bool> hold{false};
    TDurableState state(files.Name, 1, TDurableState::TOptions{.AsyncPublication = true}, [&](auto stage) {
        if (stage == TStage::Written)
            while (hold.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    });
    state.CurrentTerm = 2;
    state.Commit();
    state.WaitDurable();
    hold = true;
    state.Append(Entry(2, "held"));
    ASSERT_EQ(state.LastLogIndex, 1);
    ASSERT_TRUE(state.DurableTicket() < state.MutationTicket());
    ASSERT_EQ(state.DurableIndex(), 0);
    hold = false;
    state.WaitDurable();
    ASSERT_EQ(state.DurableTicket(), state.MutationTicket());
    ASSERT_EQ(state.DurableIndex(), 1);
}

// Destroying the store drains the queue: every prepared entry is on disk.
TEST(Durable, async_publication_drains_on_shutdown) {
    TFiles files;
    {
        TDurableState state(files.Name, 1, TDurableState::TOptions{.AsyncPublication = true});
        state.CurrentTerm = 3;
        state.Commit();
        for (int i = 0; i < 200; ++i) state.Append(Entry(3, std::to_string(i)));
    }
    TDurableState reopened(files.Name, 1);
    ASSERT_EQ(reopened.LastLogIndex, 200);
    ASSERT_TRUE(Data(reopened, 200) == "199");
}

// A full queue blocks mutations: with room for one publication and a slow
// disk, at most two are pending (one queued, one being written).
TEST(Durable, async_publication_applies_backpressure) {
    TFiles files;
    TDurableState::TOptions options{.AsyncPublication = true, .MaxQueuedPublications = 1};
    TDurableState state(files.Name, 1, options, [](auto stage) {
        if (stage == TStage::Written) std::this_thread::sleep_for(std::chrono::milliseconds(20));
    });
    state.CurrentTerm = 2;
    state.Commit();
    state.WaitDurable();
    const auto started = std::chrono::steady_clock::now();
    size_t maxPending = 0;
    for (int i = 0; i < 6; ++i) {
        state.Append(Entry(2, std::to_string(i)));
        maxPending = std::max(maxPending, state.PendingPublications());
    }
    const auto elapsed = std::chrono::steady_clock::now() - started;
    ASSERT_TRUE(maxPending <= 2);
    // Six publications of at least 20 ms each, at most two in flight when
    // the loop ends: the appends waited for at least four.
    ASSERT_TRUE(elapsed >= std::chrono::milliseconds(80));
    state.WaitDurable();
    ASSERT_EQ(state.DurableIndex(), 6);
}

// Holds the I/O thread inside the first append's write, so the appends made
// meanwhile queue up behind it and are coalesced into the next write.
struct TAppendGate {
    std::atomic<bool> Hold{true}, Entered{false};
    std::atomic<int> Appends{0};
    std::function<void(TStage, int)> OnStage;
    TDurableState::THook Hook() {
        return [this](TStage stage) {
            if (stage == TStage::LogAppendStarted) ++Appends;
            if (OnStage) OnStage(stage, Appends.load());
            if (stage == TStage::LogAppendWritten && Appends.load() == 1) {
                Entered = true;
                while (Hold.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
    }
    // One held append, then count more that queue behind it.
    void Fill(TDurableState& state, int count) {
        state.Append(Entry(2, "first"));
        while (!Entered.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        for (int i = 0; i < count; ++i) state.Append(Entry(2, "queued " + std::to_string(i)));
        Hold = false;
    }
};

TEST(Durable, async_publication_coalesces_queued_appends) {
    TFiles files;
    TAppendGate gate;
    std::vector<uint64_t> completed;
    std::mutex completedMutex;
    {
        TDurableState state(files.Name, 1, TDurableState::TOptions{.AsyncPublication = true}, gate.Hook());
        state.CurrentTerm = 2;
        state.Commit();
        state.WaitDurable();
        state.SetCompletionCallback([&](uint64_t ticket) {
            std::lock_guard lock(completedMutex);
            completed.push_back(ticket);
        });
        const auto writesBefore = state.PublicationWrites();
        gate.Fill(state, 9);
        state.WaitDurable();
        // The held append, then one write for the nine queued behind it.
        ASSERT_EQ(state.PublicationWrites() - writesBefore, 2);
        ASSERT_EQ(gate.Appends.load(), 2);
        ASSERT_EQ(state.DurableTicket(), state.MutationTicket());
        ASSERT_EQ(state.DurableIndex(), 10);
        // Later appends extend the same generation.
        state.Append(Entry(2, "after"));
        state.WaitDurable();
    }
    ASSERT_TRUE((completed == std::vector<uint64_t>{2, 11, 12}));
    TDurableState reopened(files.Name, 1);
    ASSERT_EQ(reopened.LastLogIndex, 11);
    ASSERT_TRUE(Data(reopened, 1) == "first");
    ASSERT_TRUE(Data(reopened, 2) == "queued 0");
    ASSERT_TRUE(Data(reopened, 10) == "queued 8");
    ASSERT_TRUE(Data(reopened, 11) == "after");
}

// A process crash at each stage of a coalesced write leaves either the state
// before the batch or all of it, never part.
TEST(Durable, async_publication_coalesced_crash_recovers) {
    const TStage stages[] = {TStage::LogAppendStarted, TStage::LogAppendWritten, TStage::LogAppendFileSynced,
        TStage::TempCreated, TStage::PayloadStarted, TStage::Written, TStage::FileSynced,
        TStage::Renamed, TStage::DirectorySynced};
    for (const auto crashAt : stages) {
        TFiles files;
        {
            TDurableState state(files.Name, 1);
            state.CurrentTerm = 2;
            state.Commit();
        }
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            TAppendGate gate;
            gate.OnStage = [crashAt](TStage stage, int appends) {
                if (appends == 2 && stage == crashAt) _exit(0);
            };
            TDurableState state(files.Name, 1, TDurableState::TOptions{.AsyncPublication = true}, gate.Hook());
            gate.Fill(state, 9);
            state.WaitDurable();
            _exit(75);  // The crash stage was never reached.
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 0);
        TDurableState reopened(files.Name, 1);
        // Once the manifest is renamed, the batch survives a process crash.
        const bool published = crashAt == TStage::Renamed || crashAt == TStage::DirectorySynced;
        ASSERT_EQ(reopened.LastLogIndex, published ? 10 : 1);
        ASSERT_TRUE(Data(reopened, 1) == "first");
        if (published) ASSERT_TRUE(Data(reopened, 10) == "queued 8");
        // The store keeps working after recovery.
        reopened.Append(Entry(2, "later"));
        ASSERT_TRUE(Data(reopened, reopened.LastLogIndex) == "later");
    }
}

// TOptions::ManualExecution: nothing is written until the caller executes
// it, queued appends coalesce, and destroying the store loses the queue.
TEST(Durable, async_publication_manual_execution) {
    TFiles files;
    TDurableState::TOptions options{.AsyncPublication = true, .ManualExecution = true};
    {
        TDurableState state(files.Name, 1, options);
        state.CurrentTerm = 2;
        state.Commit();
        ASSERT_EQ(state.PendingPublications(), 1);
        ASSERT_TRUE(state.ExecuteQueuedPublication());
        ASSERT_FALSE(state.ExecuteQueuedPublication());
        for (int i = 0; i < 5; ++i) state.Append(Entry(2, std::to_string(i)));
        ASSERT_EQ(state.DurableIndex(), 0);
        ASSERT_TRUE(state.ExecuteQueuedPublication());  // All five at once.
        ASSERT_EQ(state.PendingPublications(), 0);
        ASSERT_EQ(state.DurableIndex(), 5);
        ASSERT_EQ(state.DurableTicket(), state.MutationTicket());
        state.Append(Entry(2, "lost"));
        state.CurrentTerm = 3;
        state.Commit();
        ASSERT_EQ(state.PendingPublications(), 2);
    }
    TDurableState reopened(files.Name, 1);
    ASSERT_EQ(reopened.LastLogIndex, 5);
    ASSERT_EQ(reopened.CurrentTerm, 2);
    ASSERT_TRUE(Data(reopened, 5) == "4");
}

// TOptions::AsyncCompaction (docs/large-snapshot-design.md). A store with a
// published snapshot at 2/2 and entries 3..6 of term 3, all durable.
TDurableState::TOptions AsyncCompactionOptions(bool manual) {
    auto options = AdoptingOptions();
    options.AsyncPublication = true;
    options.ManualExecution = manual;
    options.AsyncCompaction = true;
    return options;
}
void PrepareCompactionStore(TFiles& files, const TDurableState::TOptions& options) {
    files.Seed();
    TDurableState state(files.Name, 1, options);
    state.InstallSnapshot(StagedSnapshot(files.Directory, 2, 2, PayloadPattern(40000, 1)));
    for (int i = 3; i <= 6; ++i) state.Append(Entry(3, "entry " + std::to_string(i)));
    state.CommitIndex = 6;
    state.Commit();
    if (options.ManualExecution) while (state.ExecuteQueuedPublication()) { }
    else state.WaitDurable();
}
std::shared_ptr<const TSnapshot> LocalCompaction(TFiles& files, uint64_t index, unsigned seed) {
    return std::make_shared<const TSnapshot>(StagedSnapshot(files.Directory, index, 3, PayloadPattern(40000, seed)));
}
// What a crash now would recover, from a copy of the directory.
template <typename TCheck>
void RecoverCopy(TFiles& files, TCheck check) {
    const auto copy = files.Directory.string() + ".copy";
    fs::remove_all(copy);
    fs::copy(files.Directory, copy, fs::copy_options::recursive);
    {
        TDurableState recovered((fs::path(copy) / fs::path(files.Name).filename()).string(), 1);
        check(recovered);
    }
    fs::remove_all(copy);
}
void CheckFullLog(TDurableState& state, uint64_t last) {
    ASSERT_EQ(state.LastLogIndex, last);
    for (uint64_t i = std::max<uint64_t>(state.SnapshotIndex + 1, 3); i <= std::min<uint64_t>(last, 6); ++i)
        ASSERT_TRUE(Data(state, i) == "entry " + std::to_string(i));
}

// Phase 1 writes nothing the manifest names: the current view has the new
// snapshot at once, appends complete their tickets without waiting for the
// files, and the next publication after they are written switches to them.
TEST(Durable, async_compaction_switches_with_next_publication) {
    TFiles files;
    const auto options = AsyncCompactionOptions(true);
    PrepareCompactionStore(files, options);
    const auto base = files.Image().string();
    {
        TDurableState state(files.Name, 1, options);
        state.InstallLocalCompaction(LocalCompaction(files, 4, 2));
        ASSERT_TRUE(state.HasPendingCompaction());
        ASSERT_EQ(state.SnapshotIndex, 4);
        ASSERT_EQ(state.GetSnapshot()->Index, 4);
        ASSERT_EQ(state.LastLogIndex, 6);
        ASSERT_EQ(state.DurableIndex(), 6);
        ASSERT_FALSE(fs::exists(base + ".snapshot.4.3"));
        state.Append(Entry(3, "seven"));
        ASSERT_TRUE(state.ExecuteQueuedPublication());
        ASSERT_FALSE(state.ExecuteQueuedPublication());
        ASSERT_EQ(state.DurableIndex(), 7);
        ASSERT_EQ(state.DurableTicket(), state.MutationTicket());
        RecoverCopy(files, [](TDurableState& recovered) {
            ASSERT_EQ(recovered.SnapshotIndex, 2);
            CheckFullLog(recovered, 7);
            ASSERT_TRUE(Data(recovered, 7) == "seven");
        });
        ASSERT_TRUE(state.ExecutePendingCompactionFiles());
        ASSERT_FALSE(state.ExecutePendingCompactionFiles());
        ASSERT_TRUE(fs::exists(base + ".snapshot.4.3"));
        ASSERT_TRUE(fs::exists(base + ".payload.4.3"));
        ASSERT_TRUE(state.HasPendingCompaction());
        // Written but not switched: a crash recovers the previous snapshot.
        RecoverCopy(files, [](TDurableState& recovered) {
            ASSERT_EQ(recovered.SnapshotIndex, 2);
            CheckFullLog(recovered, 7);
        });
        state.Append(Entry(3, "eight"));
        ASSERT_FALSE(state.HasPendingCompaction());
        while (state.ExecuteQueuedPublication()) { }
        ASSERT_EQ(state.DurableIndex(), 8);
        ASSERT_FALSE(fs::exists(base + ".snapshot.2.2"));
        ASSERT_FALSE(fs::exists(base + ".payload.2.2"));
        state.Append(Entry(3, "nine"));
        while (state.ExecuteQueuedPublication()) { }
    }
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.SnapshotIndex, 4);
    ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
    CheckFullLog(recovered, 9);
    ASSERT_TRUE(Data(recovered, 8) == "eight");
    ASSERT_TRUE(Data(recovered, 9) == "nine");
}

// A background compaction whose files fail to write or sync (an fsync error,
// injected after the sidecar is synced and before it is renamed) is a storage
// failure: the store stops instead of switching the manifest to files that
// are not durable. kv's checkpoint loop catches compaction errors and carries
// on; the next publication must not then switch to the failed image and drop
// the compacted entries from the log. What is on disk keeps them.
TEST(Durable, failed_async_compaction_files_stop_the_store) {
    for (const auto stage : {TStage::PayloadFileSynced, TStage::SnapshotWritten, TStage::SnapshotFileSynced}) {
        TFiles files;
        const auto options = AsyncCompactionOptions(true);
        PrepareCompactionStore(files, options);
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                bool armed = false;
                TDurableState state(files.Name, 1, options, [&](auto point) {
                    if (armed && point == stage) {
                        armed = false;
                        errno = EIO;
                        throw std::system_error(EIO, std::generic_category(), "injected fsync failure");
                    }
                });
                state.InstallLocalCompaction(LocalCompaction(files, 4, 2));
                armed = true;
                try { state.ExecutePendingCompactionFiles(); } catch (...) { }  // As kv's checkpoint loop.
                state.Append(Entry(3, "seven"));
                while (state.ExecuteQueuedPublication()) { }
                state.PublishPendingSnapshot();
                while (state.ExecuteQueuedPublication()) { }
            } catch (...) { _exit(2); }
            _exit(0);
        }
        int status;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
        TDurableState recovered(files.Name, 1);
        ASSERT_EQ(recovered.SnapshotIndex, 2);
        CheckFullLog(recovered, 6);
    }
}

// The switch also comes with PublishPendingSnapshot() on an idle store, and
// first with a second compaction, a suffix replacement, a received snapshot
// or the destructor.
TEST(Durable, async_compaction_completes_before_other_changes) {
    enum class EWay { Publish, Second, Suffix, Received, Destructor };
    for (const auto way : {EWay::Publish, EWay::Second, EWay::Suffix, EWay::Received, EWay::Destructor}) {
        TFiles files;
        const bool manual = way != EWay::Destructor;
        const auto options = AsyncCompactionOptions(manual);
        PrepareCompactionStore(files, options);
        uint64_t snapshot = 4, last = 6;
        {
            TDurableState state(files.Name, 1, options);
            state.InstallLocalCompaction(LocalCompaction(files, 4, 2));
            ASSERT_TRUE(state.HasPendingCompaction());
            if (way == EWay::Publish) {
                state.PublishPendingSnapshot();  // Files not written yet: nothing to switch.
                ASSERT_TRUE(state.HasPendingCompaction());
                ASSERT_TRUE(state.ExecutePendingCompactionFiles());
                state.PublishPendingSnapshot();
                ASSERT_FALSE(state.HasPendingCompaction());
            } else if (way == EWay::Second) {
                state.InstallLocalCompaction(LocalCompaction(files, 5, 3));
                ASSERT_TRUE(state.HasPendingCompaction());
                ASSERT_EQ(state.SnapshotIndex, 5);
                RecoverCopy(files, [](TDurableState&) {});
                while (state.ExecuteQueuedPublication()) { }
                RecoverCopy(files, [](TDurableState& recovered) {
                    ASSERT_EQ(recovered.SnapshotIndex, 4);
                    ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
                    CheckFullLog(recovered, 6);
                });
                ASSERT_TRUE(state.ExecutePendingCompactionFiles());
                state.PublishPendingSnapshot();
                snapshot = 5;
            } else if (way == EWay::Suffix) {
                state.Append(Entry(3, "seven"));  // A plain append leaves it pending.
                ASSERT_TRUE(state.HasPendingCompaction());
                state.ReplaceSuffixAndAppendBatch(7, {Entry(3, "replaced")}, 6);
                ASSERT_FALSE(state.HasPendingCompaction());
                ASSERT_TRUE(Data(state, 7) == "replaced");
                last = 7;
            } else if (way == EWay::Received) {
                state.InstallSnapshot(StagedSnapshot(files.Directory, 6, 3, PayloadPattern(40000, 4)));
                ASSERT_FALSE(state.HasPendingCompaction());
                snapshot = 6;
            }
            if (manual) while (state.ExecuteQueuedPublication()) { }
        }
        TDurableState recovered(files.Name, 1);
        ASSERT_EQ(recovered.SnapshotIndex, snapshot);
        CheckFullLog(recovered, last);
        if (way == EWay::Suffix) ASSERT_TRUE(Data(recovered, 7) == "replaced");
        if (way == EWay::Received)
            ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 4));
        else if (snapshot == 4)
            ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
    }
}

// A crash at every stage of phase 1 and of the switch, with an append in
// flight, recovers one of the two snapshots with the full log.
TEST(Durable, async_compaction_crash_recovers_either_snapshot) {
    bool sawOld = false, sawNew = false;
    for (int crashAt = 1;; ++crashAt) {
        TFiles files;
        const auto options = AsyncCompactionOptions(false);
        PrepareCompactionStore(files, options);
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            std::atomic<int> seen{0};
            auto state = std::make_unique<TDurableState>(files.Name, 1, options, [&](TDurableState::EStage) {
                if (++seen == crashAt) _exit(0);
            });
            state->InstallLocalCompaction(LocalCompaction(files, 4, 2));
            state->Append(Entry(3, "seven"));
            state->WaitDurable();
            state.reset();  // The destructor completes the compaction.
            _exit(75);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        TDurableState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.SnapshotIndex == 2 || recovered.SnapshotIndex == 4);
        (recovered.SnapshotIndex == 2 ? sawOld : sawNew) = true;
        ASSERT_TRUE(recovered.LastLogIndex == 6 || recovered.LastLogIndex == 7);
        CheckFullLog(recovered, recovered.LastLogIndex);
        if (recovered.SnapshotIndex == 4)
            ASSERT_TRUE(SnapshotPayload(*recovered.GetSnapshot()) == PayloadPattern(40000, 2));
        if (WEXITSTATUS(status) == 75) {
            ASSERT_EQ(recovered.SnapshotIndex, 4);
            ASSERT_EQ(recovered.LastLogIndex, 7);
            ASSERT_TRUE(crashAt > 10);
            break;
        }
        ASSERT_EQ(WEXITSTATUS(status), 0);
        ASSERT_TRUE(crashAt < 200);
    }
    ASSERT_TRUE(sawOld && sawNew);
}

// Twice in CI (run 47463197563, large-image power-loss jobs) a server that lost
// power with an asynchronous compaction pending failed recovery with "Invalid
// durable log entry". Crash at every stage of two back-to-back compactions of
// held captures, with appends, a term change and a suffix replacement between
// them, then lose every unsynced byte: recovery must load a consistent log.
class THeldPayload final : public TSnapshotDataSource, public ISnapshotDataChecksum,
        public ISnapshotDataHeldCapture {
public:
    explicit THeldPayload(std::string bytes) : Bytes(std::move(bytes)) { }
    uint64_t Size() const override { return Bytes.size(); }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes.size()) return 0;
        const auto count = std::min<size_t>(destination.size(), Bytes.size() - offset);
        memcpy(destination.data(), Bytes.data() + offset, count);
        return count;
    }
    uint32_t PayloadChecksum() const override { return Crc32(Bytes); }
    std::optional<uint32_t> KnownPayloadChecksum() const override {
        std::lock_guard lock(Mutex);
        return Checksum;
    }
    void RecordPayloadChecksum(uint32_t checksum) const override {
        std::lock_guard lock(Mutex);
        if (Checksum && *Checksum != checksum) throw std::logic_error("Conflicting payload checksum");
        Checksum = checksum;
    }
private:
    std::string Bytes;
    mutable std::mutex Mutex;
    mutable std::optional<uint32_t> Checksum;
};
std::shared_ptr<const TSnapshot> HeldCompaction(uint64_t index, uint64_t term) {
    TSnapshot snapshot{index, term, {1, 2}, {}};
    snapshot.DataSource = std::make_shared<THeldPayload>(PayloadPattern(40000, unsigned(index)));
    return std::make_shared<const TSnapshot>(std::move(snapshot));
}
// Truncate each file to what a power loss keeps: its last synced size, its
// size before the crashed process started if never synced since, or nothing.
void LosePower(const fs::path& directory, const std::map<std::pair<dev_t, ino_t>, off_t>& before,
        const std::map<std::pair<dev_t, ino_t>, off_t>& synced) {
    for (const auto& entry : fs::directory_iterator(directory)) {
        struct stat info;
        if (lstat(entry.path().c_str(), &info) != 0 || !S_ISREG(info.st_mode)) continue;
        const std::pair key{info.st_dev, info.st_ino};
        off_t keep = 0;
        if (auto found = synced.find(key); found != synced.end()) keep = found->second;
        else if (auto old = before.find(key); old != before.end()) keep = old->second;
        if (info.st_size > keep) ASSERT_EQ(truncate(entry.path().c_str(), keep), 0);
    }
}
std::map<std::pair<dev_t, ino_t>, off_t> FileSizes(const fs::path& directory) {
    std::map<std::pair<dev_t, ino_t>, off_t> sizes;
    for (const auto& entry : fs::directory_iterator(directory)) {
        struct stat info;
        if (lstat(entry.path().c_str(), &info) == 0 && S_ISREG(info.st_mode))
            sizes[{info.st_dev, info.st_ino}] = info.st_size;
    }
    return sizes;
}
TEST(Durable, async_compaction_power_loss_keeps_log_recoverable) {
    std::set<uint64_t> snapshotsSeen;
    for (int crashAt = 1;; ++crashAt) {
        TFiles files;
        const auto options = AsyncCompactionOptions(false);
        PrepareCompactionStore(files, options);
        const auto before = FileSizes(files.Directory);
        const auto syncedFile = files.Directory.string() + ".synced";
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            std::atomic<int> seen{0};
            RecordSyncs = true;
            auto crash = [&] {
                std::lock_guard lock(SyncedSizesMutex);
                std::ofstream out(syncedFile, std::ios::trunc);
                for (const auto& [key, size] : SyncedSizes)
                    out << key.first << ' ' << key.second << ' ' << size << '\n';
                out.close();
                _exit(0);
            };
            auto state = std::make_unique<TDurableState>(files.Name, 1, options, [&](TDurableState::EStage) {
                if (++seen == crashAt) crash();
            });
            state->InstallLocalCompaction(HeldCompaction(4, 3));
            state->Append(Entry(3, "entry 7"));
            state->CommitIndex = 7;
            state->Commit();
            state->CurrentTerm = 4;
            state->Commit();
            state->Append(Entry(4, "entry 8"));
            state->Append(Entry(4, "entry 9"));
            state->Append(Entry(4, "entry 10"));
            state->CommitIndex = 9;
            state->Commit();
            state->WaitDurable();
            state->InstallLocalCompaction(HeldCompaction(8, 4));
            // A new leader replaces the uncommitted entry 10 while the
            // second compaction is pending.
            state->ReplaceSuffixAndAppendBatch(10, {Entry(4, "entry 10b"), Entry(4, "entry 11")}, 9);
            state->WaitDurable();
            state.reset();  // The destructor completes the compaction.
            _exit(75);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        std::map<std::pair<dev_t, ino_t>, off_t> synced;
        if (WEXITSTATUS(status) == 0) {
            std::ifstream in(syncedFile);
            unsigned long long device, inode;
            long long size;
            while (in >> device >> inode >> size) synced[{dev_t(device), ino_t(inode)}] = off_t(size);
            LosePower(files.Directory, before, synced);
        }
        fs::remove(syncedFile);
        try {
            TDurableState recovered(files.Name, 1);
            const auto index = recovered.SnapshotIndex;
            if (index != 2 && index != 4 && index != 8)
                FAIL() << FormatFailure("crash at stage %d: snapshot at %llu", crashAt, (unsigned long long)index);
            snapshotsSeen.insert(index);
            if (SnapshotPayload(*recovered.GetSnapshot()) != PayloadPattern(40000, index == 2 ? 1 : unsigned(index)))
                FAIL() << FormatFailure("crash at stage %d: wrong payload for snapshot %llu", crashAt, (unsigned long long)index);
            for (uint64_t i = index + 1; i <= recovered.LastLogIndex; ++i) {
                const auto data = Data(recovered, int64_t(i));
                const auto term = recovered.RetainedLogTerm(int64_t(i));
                const bool ok = i == 10 ? (data == "entry 10" || data == "entry 10b") && term == 4 :
                    data == "entry " + std::to_string(i) && term == (i <= 7 ? 3u : 4u);
                if (!ok)
                    FAIL() << FormatFailure("crash at stage %d: entry %llu is \"%s\" of term %llu", crashAt,
                        (unsigned long long)i, data.c_str(), (unsigned long long)term);
            }
        } catch (const std::exception& error) {
            FAIL() << FormatFailure("crash at stage %d: recovery failed: %s", crashAt, error.what());
        }
        if (WEXITSTATUS(status) == 75) break;
        ASSERT_EQ(WEXITSTATUS(status), 0);
        ASSERT_TRUE(crashAt < 400);
    }
    ASSERT_TRUE(snapshotsSeen.contains(2) && snapshotsSeen.contains(8));
}

// The same power-loss emulation over random operation sequences: at least
// four compactions of held captures, mixed with appends, commits, term
// changes, suffix replacements of uncommitted entries, received snapshots
// (staged payloads, as a follower installs them) and waits. The unit
// test runs four seeds; MINIRAFT_POWER_LOSS_SEEDS=N runs N, starting at
// MINIRAFT_POWER_LOSS_FIRST_SEED (default 1).
struct TPowerLossOp {
    enum EKind { OpAppend, OpCommit, OpTerm, OpCompact, OpReplace, OpReceive, OpWait } Kind;
    uint64_t Index = 0, Term = 0, Commit = 0;
    std::vector<std::pair<uint64_t, std::string>> Entries;  // term, data
};
struct TPowerLossPlan {
    std::vector<TPowerLossOp> Ops;
    std::map<uint64_t, std::set<std::pair<uint64_t, std::string>>> Written;  // index -> (term, data)
    // Snapshot index -> its payload's size and pattern seed.
    std::map<uint64_t, std::pair<size_t, unsigned>> Snapshots{{2, {40000, 1}}};
};
// Received snapshots' payloads differ from compactions' at the same index.
constexpr unsigned ReceivedPayloadSeed = 100000;
TPowerLossPlan MakePowerLossPlan(unsigned seed) {
    // The store PrepareCompactionStore leaves: snapshot 2/2, entries 3..6 of term 3.
    TPowerLossPlan plan;
    uint64_t snapshot = 2, last = 6, commit = 6, term = 3, version = 0;
    std::map<uint64_t, uint64_t> terms;
    for (uint64_t i = 3; i <= 6; ++i) {
        terms[i] = 3;
        plan.Written[i].insert({3, "entry " + std::to_string(i)});
    }
    uint64_t state = seed * 2654435761u + 7;
    auto next = [&](uint64_t bound) {
        state = state * 6364136223846793005ull + 1442695040888963407ull;
        return bound ? (state >> 33) % bound : 0;
    };
    auto entries = [&](uint64_t first, uint64_t count) {
        std::vector<std::pair<uint64_t, std::string>> made;
        for (uint64_t i = first; i < first + count; ++i) {
            const auto data = std::to_string(i) + "/" + std::to_string(term) + "/" + std::to_string(++version);
            made.push_back({term, data});
            plan.Written[i].insert({term, data});
            terms[i] = term;
        }
        return made;
    };
    unsigned compactions = 0;
    for (unsigned step = 0; step < 80 && (step < 24 || compactions < 4); ++step) {
        TPowerLossOp op;
        // Past step 24, work toward the fourth compaction: compact when
        // something committed is past the snapshot, else commit, else append.
        const bool catchUp = step >= 24;
        auto roll = next(100);
        if (catchUp) roll = last > commit ? 55 : 30;
        const bool forceCompaction = (step % 6 == 5 || catchUp) && commit > snapshot;
        if (forceCompaction || (roll < 20 && commit > snapshot)) {
            op.Kind = TPowerLossOp::OpCompact;
            op.Index = snapshot + 1 + next(commit - snapshot);
            op.Term = terms[op.Index];
            snapshot = op.Index;
            plan.Snapshots[snapshot] = {4000, unsigned(snapshot)};
            ++compactions;
        } else if (roll < 50) {
            op.Kind = TPowerLossOp::OpAppend;
            op.Entries = entries(last + 1, 1 + next(2));
            last += op.Entries.size();
        } else if (roll < 65 && last > commit) {
            op.Kind = TPowerLossOp::OpCommit;
            commit += 1 + next(last - commit);
            op.Commit = commit;
        } else if (roll < 75) {
            op.Kind = TPowerLossOp::OpTerm;
            op.Term = ++term;
        } else if (roll < 95 && roll >= 88) {
            // A received snapshot: past the log (which it replaces), or at an
            // uncommitted entry, matching its term (the log after it stays)
            // or not (the log goes).
            op.Kind = TPowerLossOp::OpReceive;
            const auto variant = last > commit ? next(3) : 0;
            if (variant == 0) {
                op.Index = last + 1 + next(3);
                op.Term = term;
            } else {
                op.Index = commit + 1 + next(last - commit);
                op.Term = variant == 1 || terms[op.Index] == term ? terms[op.Index] : term;
            }
            const bool keepsLog = op.Index <= last && terms[op.Index] == op.Term;
            if (!keepsLog) {
                terms.erase(terms.upper_bound(snapshot), terms.end());
                last = op.Index;
            }
            for (auto i = terms.begin(); i != terms.end();)
                i = i->first <= op.Index ? terms.erase(i) : std::next(i);
            snapshot = op.Index;
            commit = std::max(commit, snapshot);
            plan.Snapshots[snapshot] = {4000, unsigned(snapshot) + ReceivedPayloadSeed};
        } else if (roll < 88 && last > commit) {
            op.Kind = TPowerLossOp::OpReplace;
            op.Index = commit + 1 + next(last - commit);
            op.Entries = entries(op.Index, 1 + next(2));
            op.Commit = commit;
            for (auto i = op.Index + op.Entries.size(); i <= last; ++i) terms.erase(i);
            last = op.Index + op.Entries.size() - 1;
        } else {
            op.Kind = TPowerLossOp::OpWait;
        }
        plan.Ops.push_back(std::move(op));
    }
    EXPECT_TRUE(compactions >= 4);
    return plan;
}
// Returns how many compactions were left pending, that is, took the
// asynchronous path rather than installing synchronously.
unsigned RunPowerLossPlan(TDurableState& state, const TPowerLossPlan& plan, const fs::path& Directory) {
    unsigned pending = 0;
    for (const auto& op : plan.Ops) {
        switch (op.Kind) {
        case TPowerLossOp::OpAppend:
            for (const auto& [term, data] : op.Entries) state.Append(Entry(term, data));
            break;
        case TPowerLossOp::OpCommit:
            state.CommitIndex = op.Commit;
            state.Commit();
            break;
        case TPowerLossOp::OpTerm:
            state.CurrentTerm = op.Term;
            state.Commit();
            break;
        case TPowerLossOp::OpCompact: {
            TSnapshot snapshot{op.Index, op.Term, {1, 2}, {}};
            snapshot.DataSource = std::make_shared<THeldPayload>(PayloadPattern(4000, unsigned(op.Index)));
            state.InstallLocalCompaction(std::make_shared<const TSnapshot>(std::move(snapshot)));
            pending += state.HasPendingCompaction();
            break;
        }
        case TPowerLossOp::OpReplace: {
            std::vector<TMessageHolder<TLogEntry>> entries;
            for (const auto& [term, data] : op.Entries) entries.push_back(Entry(term, data));
            state.ReplaceSuffixAndAppendBatch(op.Index, entries, op.Commit);
            break;
        }
        case TPowerLossOp::OpReceive:
            state.InstallSnapshot(StagedSnapshot(Directory, op.Index, op.Term,
                PayloadPattern(4000, unsigned(op.Index) + ReceivedPayloadSeed)));
            break;
        case TPowerLossOp::OpWait:
            state.WaitDurable();
            break;
        }
    }
    state.WaitDurable();
    return pending;
}
void CheckPowerLossRecovery(TDurableState& recovered, const TPowerLossPlan& plan, unsigned seed, int crashAt) {
    const auto index = recovered.SnapshotIndex;
    const auto made = plan.Snapshots.find(index);
    if (made == plan.Snapshots.end())
        FAIL() << FormatFailure("seed %u, crash at stage %d: snapshot at %llu", seed, crashAt, (unsigned long long)index);
    if (SnapshotPayload(*recovered.GetSnapshot()) != PayloadPattern(made->second.first, made->second.second))
        FAIL() << FormatFailure("seed %u, crash at stage %d: wrong payload for snapshot %llu", seed, crashAt,
            (unsigned long long)index);
    for (uint64_t i = index + 1; i <= recovered.LastLogIndex; ++i) {
        const std::pair written{recovered.RetainedLogTerm(int64_t(i)), Data(recovered, int64_t(i))};
        const auto found = plan.Written.find(i);
        if (found == plan.Written.end() || !found->second.contains(written))
            FAIL() << FormatFailure("seed %u, crash at stage %d: entry %llu is \"%s\" of term %llu, never written",
                seed, crashAt, (unsigned long long)i, written.second.c_str(), (unsigned long long)written.first);
    }
}
TEST(Durable, async_compaction_power_loss_random_sequences) {
    unsigned seeds = 4;
    if (const char* value = getenv("MINIRAFT_POWER_LOSS_SEEDS")) seeds = unsigned(std::max(1, atoi(value)));
    unsigned first = 1;
    if (const char* value = getenv("MINIRAFT_POWER_LOSS_FIRST_SEED")) first = unsigned(std::max(1, atoi(value)));
    unsigned receives = 0;
    for (unsigned seed = first; seed < first + seeds; ++seed) {
        const auto plan = MakePowerLossPlan(seed);
        for (const auto& op : plan.Ops)
            receives += op.Kind == TPowerLossOp::OpReceive;
        {
            // Without a crash, most compactions must stay pending, or the
            // sequence would not test the state the CI failures shared.
            TFiles files;
            const auto options = AsyncCompactionOptions(false);
            PrepareCompactionStore(files, options);
            TDurableState state(files.Name, 1, options);
            const auto pending = RunPowerLossPlan(state, plan, files.Directory);
            if (pending < 2) FAIL() << FormatFailure("seed %u: only %u compactions were left pending", seed, pending);
        }
        for (int crashAt = 1;; ++crashAt) {
            TFiles files;
            const auto options = AsyncCompactionOptions(false);
            PrepareCompactionStore(files, options);
            const auto before = FileSizes(files.Directory);
            const auto syncedFile = files.Directory.string() + ".synced";
            const auto child = fork();
            ASSERT_TRUE(child >= 0);
            if (child == 0) {
                std::atomic<int> seen{0};
                RecordSyncs = true;
                auto crash = [&] {
                    std::lock_guard lock(SyncedSizesMutex);
                    std::ofstream out(syncedFile, std::ios::trunc);
                    for (const auto& [key, size] : SyncedSizes)
                        out << key.first << ' ' << key.second << ' ' << size << '\n';
                    out.close();
                    _exit(0);
                };
                try {
                    auto state = std::make_unique<TDurableState>(files.Name, 1, options,
                        [&](TDurableState::EStage) { if (++seen == crashAt) crash(); });
                    RunPowerLossPlan(*state, plan, files.Directory);
                    state.reset();
                } catch (const std::exception& error) {
                    fprintf(stderr, "seed %u: the plan failed before any crash: %s\n", seed, error.what());
                    _exit(76);
                }
                _exit(75);
            }
            int status = 0;
            ASSERT_EQ(waitpid(child, &status, 0), child);
            ASSERT_TRUE(WIFEXITED(status));
            if (WEXITSTATUS(status) == 76) FAIL() << FormatFailure("seed %u: the plan is invalid for the store", seed);
            if (WEXITSTATUS(status) == 0) {
                std::map<std::pair<dev_t, ino_t>, off_t> synced;
                std::ifstream in(syncedFile);
                unsigned long long device, inode;
                long long size;
                while (in >> device >> inode >> size) synced[{dev_t(device), ino_t(inode)}] = off_t(size);
                LosePower(files.Directory, before, synced);
            }
            fs::remove(syncedFile);
            try {
                TDurableState recovered(files.Name, 1);
                CheckPowerLossRecovery(recovered, plan, seed, crashAt);
            } catch (const std::exception& error) {
                FAIL() << FormatFailure("seed %u, crash at stage %d: recovery failed: %s", seed, crashAt, error.what());
            }
            if (WEXITSTATUS(status) == 75) break;
            ASSERT_EQ(WEXITSTATUS(status), 0);
            ASSERT_TRUE(crashAt < 2000);
        }
    }
    if (!receives) FAIL() << FormatFailure("no seed generated a received snapshot");
}

// A log record that recovery rejects is named in the error, with the
// manifest it was checked against: after a power loss in the fault harness
// the files may be gone before anyone can look at them.
TEST(Durable, invalid_log_record_error_names_record_and_manifest) {
    TFiles files;
    {
        TDurableState state(files.Name, 1);
        state.CurrentTerm = 3;
        for (int i = 1; i <= 3; ++i) state.Append(Entry(3, "entry " + std::to_string(i)));
        state.Commit();
    }
    fs::path logFile;
    for (const auto& entry : fs::directory_iterator(files.Directory)) {
        const auto name = entry.path().filename().string();
        if (name.find(".log.") != std::string::npos && !name.ends_with(".tmp")) logFile = entry.path();
    }
    ASSERT_FALSE(logFile.empty());
    {
        // The second record's term (header 20 bytes, then term, flags and
        // length before each record's data) becomes 9, past the current term.
        std::fstream log(logFile, std::ios::in | std::ios::out | std::ios::binary);
        const auto secondRecord = 20 + (20 + std::string("entry 1").size());
        log.seekp(std::streamoff(secondRecord));
        const char term[8] = {9, 0, 0, 0, 0, 0, 0, 0};
        log.write(term, sizeof(term));
        ASSERT_TRUE(bool(log));
    }
    try {
        TDurableState recovered(files.Name, 1);
        FAIL() << FormatFailure("recovery accepted a log record of a future term");
    } catch (const std::runtime_error& error) {
        const std::string message = error.what();
        for (const char* part : {"Invalid durable log entry: record 2 of 3 (index 2)", "term 9",
                "previous term 3", "current term 3", "snapshot 0/0", "log generation "}) {
            if (message.find(part) == std::string::npos)
                FAIL() << FormatFailure("missing \"%s\" in: %s", part, message.c_str());
        }
    }
}

TEST(Durable, live_publication_failure_is_fatal) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDurableState state(files.Name, 1, [](auto stage) {
                if (stage == TStage::FileSynced) throw std::runtime_error("injected failure");
            });
            state.CurrentTerm = 4;
            state.Commit();
        } catch (...) { _exit(74); }
        _exit(75);
    }
    Wait(child, 73);
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.CurrentTerm, 3);
    ASSERT_EQ(recovered.VotedFor, 2);
}

TEST(Durable, mid_payload_failure_is_fatal_and_preserves_image) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDurableState state(files.Name, 1, [](auto stage) {
                if (stage == TStage::PayloadStarted) throw std::runtime_error("injected failure");
            });
            state.CurrentTerm = 4;
            state.Commit();
        } catch (...) { _exit(74); }
        _exit(75);
    }
    Wait(child, 73);
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.CurrentTerm, 3);
    ASSERT_EQ(recovered.VotedFor, 2);
}

TEST(Durable, write_error_is_fatal_and_preserves_image) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDurableState state(files.Name, 1);
            struct rlimit limit;
            if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
            limit.rlim_cur = 1;
            if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
            std::signal(SIGXFSZ, SIG_IGN);
            state.Append(Entry(3, "must not be acknowledged"));
        } catch (...) { _exit(74); }
        _exit(75);
    }
    Wait(child, 73);
    TDurableState recovered(files.Name, 1);
    Check(recovered, EOperation::Append, false);
}

TEST(Durable, snapshot_install_write_error_is_fatal_and_preserves_old_state) {
    TFiles files;
    files.Seed();
    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        std::set_terminate([] { _exit(73); });
        try {
            TDurableState state(files.Name, 1);
            struct rlimit limit;
            if (getrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
            limit.rlim_cur = 1;
            if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(76);
            std::signal(SIGXFSZ, SIG_IGN);
            state.InstallSnapshot(TSnapshot{2, 2, {1, 2}, "failed snapshot"});
        } catch (...) { _exit(74); }
        _exit(75);
    }
    Wait(child, 73);
    TDurableState recovered(files.Name, 1);
    ASSERT_EQ(recovered.CurrentTerm, 3);
    ASSERT_EQ(recovered.VotedFor, 2);
    ASSERT_EQ(recovered.LastLogIndex, 2);
    ASSERT_EQ(recovered.CommitIndex, 0);
    ASSERT_FALSE(bool(recovered.GetSnapshot()));
    ASSERT_STREQ(Data(recovered, 1).c_str(), "first");
    ASSERT_STREQ(Data(recovered, 2).c_str(), "second");
    const auto imageBase = files.Image().string();
    ASSERT_FALSE(fs::exists(imageBase + ".snapshot.2.2"));
    ASSERT_FALSE(fs::exists(imageBase + ".snapshot.2.2.tmp"));
}

TEST(Durable, interrupted_initialization_is_not_reset) {
    for (auto stage : {TStage::TempCreated, TStage::PayloadStarted, TStage::Written, TStage::FileSynced,
                       TStage::Renamed, TStage::DirectorySynced}) {
        TFiles files;
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            try {
                TDurableState state(files.Name, 1, [&](auto point) {
                    if (point == stage) _exit(90);
                });
            } catch (...) { _exit(2); }
            _exit(3);
        }
        Wait(child, 90);
        bool rejected = false;
        try {
            TDurableState recovered(files.Name, 1);
            ASSERT_EQ(recovered.CurrentTerm, 1);
            ASSERT_EQ(recovered.VotedFor, 0);
            ASSERT_EQ(recovered.LastLogIndex, 0);
        } catch (const std::runtime_error&) { rejected = true; }
        ASSERT_EQ(rejected, stage < TStage::Renamed);
    }
}

void Reject(const TFiles& files) {
    bool rejected = false;
    try { TDurableState state(files.Name, 1); }
    catch (const std::runtime_error&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
TEST(Durable, corrupt_images_are_rejected) {
    for (const auto offset : {0, 8, 16, 20, 30, 45}) {
        TFiles files;
        files.Seed();
        std::fstream file(files.Image(), std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(offset);
        char byte;
        file.read(&byte, 1);
        byte ^= 1;
        file.seekp(offset);
        file.write(&byte, 1);
        file.close();
        Reject(files);
    }
    for (const auto size : {0, 7, 19, 21, 40}) {
        TFiles files;
        files.Seed();
        fs::resize_file(files.Image(), size);
        Reject(files);
    }
}
TEST(Durable, single_writer_lock) {
    TFiles files;
    files.Seed();
    {
        TDurableState writer(files.Name, 1);
        Reject(files);
    }
    TDurableState afterClose(files.Name, 1);
    ASSERT_EQ(afterClose.CurrentTerm, 3);
}
TEST(Durable, missing_image_is_not_recreated) {
    TFiles files;
    files.Seed();
    fs::remove(files.Image());
    Reject(files);
    ASSERT_FALSE(fs::exists(files.Image()));
}
TEST(Durable, legacy_store_is_not_silently_migrated) {
    TFiles files;
    { TDiskState legacy(files.Name, 1); }
    Reject(files);
    ASSERT_FALSE(fs::exists(files.Image()));
}
TEST(Durable, split_legacy_disk_state_migration_requires_trusted_baselines) {
    TFiles files;
    const auto legacy = (files.Directory / "legacy").string();
    const auto durable = (files.Directory / "durable").string();
    const std::vector<uint32_t> voters{1, 2, 3};
    {
        TDiskState source(legacy, 2);
        source.CurrentTerm = 4;
        source.VotedFor = 3;
        source.Commit();
        source.Append(Entry(2, "committed"));
        source.Append(Entry(4, "tail"));
        source.CommitIndex = 1;
        source.Commit();
    }
    const auto bytesBefore = [&](const std::string& suffix) {
        std::ifstream input(legacy + suffix + ".2", std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    };
    const auto entriesBefore = bytesBefore(".entries");
    const auto indexBefore = bytesBefore(".index");
    const auto stateBefore = bytesBefore(".state");

    const auto checked = CheckLegacyDiskStateMigration(legacy, 2, voters, 1);
    ASSERT_EQ(checked.CurrentTerm, 4);
    ASSERT_EQ(checked.VotedFor, 3);
    ASSERT_EQ(checked.LastLogIndex, 2);
    ASSERT_EQ(checked.LastLogTerm, 4);
    ASSERT_EQ(checked.CommitIndex, 1);
    ASSERT_TRUE(bytesBefore(".entries") == entriesBefore);
    ASSERT_TRUE(bytesBefore(".index") == indexBefore);
    ASSERT_TRUE(bytesBefore(".state") == stateBefore);

    const auto migrated = MigrateLegacyDiskState(legacy, durable, 2, voters, 1);
    ASSERT_EQ(migrated.LastLogIndex, 2);
    {
        TDurableState state(durable, 2);
        ASSERT_EQ(state.CurrentTerm, 4);
        ASSERT_EQ(state.VotedFor, 3);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.LastLogTerm, 4);
        ASSERT_EQ(state.CommitIndex, 1);
        ASSERT_TRUE(state.GetBoundVoters() == voters);
        ASSERT_STREQ(Data(state, 1).c_str(), "committed");
        ASSERT_STREQ(Data(state, 2).c_str(), "tail");
    }
    ASSERT_TRUE(bytesBefore(".entries") == entriesBefore);
    ASSERT_TRUE(bytesBefore(".index") == indexBefore);
    ASSERT_TRUE(bytesBefore(".state") == stateBefore);

    const auto rejectedOutput = (files.Directory / "rejected").string();
    bool invalidCommitRejected = false;
    try { MigrateLegacyDiskState(legacy, rejectedOutput, 2, voters, 3); }
    catch (const std::exception&) { invalidCommitRejected = true; }
    ASSERT_TRUE(invalidCommitRejected);
    ASSERT_FALSE(std::filesystem::exists(rejectedOutput + ".durable.2"));

    const auto configuredLegacy = (files.Directory / "configured-legacy").string();
    const std::vector<uint32_t> newVoters{2, 3, 4};
    {
        TDiskState source(configuredLegacy, 2);
        source.CurrentTerm = 5;
        source.VotedFor = 4; // A valid vote for a voter introduced by the history.
        source.Commit();
        source.Append(Entry(2, "before joint"));
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 3, 0, 0, voters, newVoters}));
        source.Append(Entry(3, "in joint"));
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 4, 2, 3, voters, newVoters}));
        source.CommitIndex = 2;
        source.Commit();
    }
    const auto configDurable = (files.Directory / "configured-durable").string();
    const auto configInfo = MigrateLegacyDiskState(configuredLegacy, configDurable, 2, voters, 2);
    ASSERT_EQ(configInfo.CommitIndex, 2);
    {
        TDurableState state(configDurable, 2);
        ASSERT_EQ(state.VotedFor, 4);
        ASSERT_TRUE(state.GetBoundVoters() == voters);
        const auto history = ScanCommittedConfigurationHistory(
            state, TConfigurationHistory::Stable(voters, 0, 0, 0, 0));
        ASSERT_TRUE(history.Committed.IsJoint());
        ASSERT_TRUE(history.Committed.OldVoters() == voters);
        ASSERT_TRUE(history.Committed.NewVoters() == newVoters);
        ASSERT_FALSE(history.Latest.IsJoint());
        ASSERT_TRUE(history.Latest.OldVoters() == newVoters);
    }

    // An uncommitted configuration suffix must not be used to justify a
    // persisted vote for a voter outside the committed membership history.
    const auto uncommittedVoteLegacy = (files.Directory / "uncommitted-vote-legacy").string();
    {
        TDiskState source(uncommittedVoteLegacy, 2);
        source.CurrentTerm = 3;
        source.VotedFor = 4;
        source.Commit();
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 2, 0, 0, voters, newVoters}));
        source.Commit(); // The joint entry remains beyond the zero commit boundary.
    }
    bool uncommittedVoteRejected = false;
    try { CheckLegacyDiskStateMigration(uncommittedVoteLegacy, 2, voters, 0); }
    catch (const std::exception&) { uncommittedVoteRejected = true; }
    ASSERT_TRUE(uncommittedVoteRejected);
    const auto uncommittedVoteDurable = (files.Directory / "uncommitted-vote-durable").string();
    bool uncommittedVoteMigrationRejected = false;
    try { MigrateLegacyDiskState(uncommittedVoteLegacy, uncommittedVoteDurable, 2, voters, 0); }
    catch (const std::exception&) { uncommittedVoteMigrationRejected = true; }
    ASSERT_TRUE(uncommittedVoteMigrationRejected);
    ASSERT_FALSE(fs::exists(uncommittedVoteDurable + ".durable.2"));

    const auto invalidConfig = (files.Directory / "invalid-config").string();
    {
        TDiskState source(invalidConfig, 2);
        source.CurrentTerm = 2;
        source.Commit();
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 1, 0, 0, {7, 8}, {8, 9}}));
        source.CommitIndex = 1;
        source.Commit();
    }
    bool configHistoryRejected = false;
    try { CheckLegacyDiskStateMigration(invalidConfig, 2, voters, 1); }
    catch (const std::exception&) { configHistoryRejected = true; }
    ASSERT_TRUE(configHistoryRejected);

    const auto missingLegacy = (files.Directory / "missing-legacy").string();
    bool missingRejected = false;
    try { CheckLegacyDiskStateMigration(missingLegacy, 2, voters, 0); }
    catch (const std::exception&) { missingRejected = true; }
    ASSERT_TRUE(missingRejected);
    ASSERT_FALSE(fs::exists(missingLegacy + ".entries.2"));
    ASSERT_FALSE(fs::exists(missingLegacy + ".index.2"));
    ASSERT_FALSE(fs::exists(missingLegacy + ".state.2"));
}
// Binding attaches history to a snapshot whose boundary does not change. The
// replacement image must survive restarts, and a crash while publishing it
// must leave the old or the new store.
TEST(Durable, external_history_binding_republishes_the_snapshot) {
    const std::vector<uint32_t> original{1, 2, 3}, active{2, 3, 4};
    auto history = TConfigurationHistory::Stable(original, 0, 0, 0, 0);
    history = history.Advance(1, EncodeConfigurationEntry({
        EConfigurationPhase::Joint, 2, 0, 0, original, active}));
    history = history.Advance(2, EncodeConfigurationEntry({
        EConfigurationPhase::Stable, 3, 1, 2, original, active}));
    const auto seed = [&](const std::string& name) {
        TDurableState state(name, 1);
        state.CurrentTerm = 3;
        state.InstallSnapshot(TSnapshot{2, 3, original, "legacy image"});
    };
    const auto bound = [&](const TDurableState& state) {
        ASSERT_TRUE(state.GetBoundVoters() == original);
        ASSERT_TRUE(state.GetSnapshot()->Voters == active);
        ASSERT_TRUE(state.GetSnapshot()->ConfigurationTransitions == history.ConfigurationTransitions());
        ASSERT_TRUE(state.GetSnapshot()->MaterializeData() == "legacy image");
    };
    {
        TFiles files;
        seed(files.Name);
        {
            TDurableState state(files.Name, 1);
            state.BindVotersFromTrustedHistory(original, 2, history);
            bound(state);
        }
        {
            TDurableState state(files.Name, 1);
            bound(state);
            state.VotedFor = 2;
            state.Commit(); // Later publications keep the selected image.
        }
        TDurableState state(files.Name, 1);
        bound(state);
        size_t images = 0;
        for (const auto& file : fs::directory_iterator(files.Directory))
            images += file.path().filename().string().find(".snapshot.") != std::string::npos;
        ASSERT_EQ(images, 1);
    }
#ifdef __linux__
    using EStage = TDurableState::EStage;
    for (const auto crashAt : {EStage::SnapshotTempCreated, EStage::SnapshotRenamed,
            EStage::SnapshotDirectorySynced, EStage::FileSynced, EStage::Renamed}) {
        TFiles files;
        seed(files.Name);
        const auto child = fork();
        ASSERT_TRUE(child >= 0);
        if (child == 0) {
            bool armed = false;
            TDurableState state(files.Name, 1, [&](auto stage) { if (armed && stage == crashAt) _exit(77); });
            armed = true;
            state.BindVotersFromTrustedHistory(original, 2, history);
            _exit(1);
        }
        int status = 0;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 77);
        {
            TDurableState state(files.Name, 1);
            if (crashAt == EStage::Renamed) bound(state);
            else {
                // Recovery reclaims the unreferenced replacement image.
                for (const auto& file : fs::directory_iterator(files.Directory))
                    ASSERT_TRUE(file.path().filename().string().find(".alt") == std::string::npos);
                ASSERT_TRUE(state.GetBoundVoters().empty());
                ASSERT_TRUE(state.GetSnapshot()->Voters == original);
                state.BindVotersFromTrustedHistory(original, 2, history);
            }
        }
        TDurableState state(files.Name, 1);
        bound(state);
    }
#endif
}
TEST(Durable, split_legacy_disk_state_migration_keeps_idempotency_records) {
    TFiles files;
    const auto legacy = (files.Directory / "legacy").string();
    const auto durable = (files.Directory / "durable").string();
    const std::vector<uint32_t> voters{1, 2, 3};
    const TIdempotentOperationIdentity identity{1, 1, 1, 1, ComputeIdempotentPayloadDigest("command")};
    std::vector<TMessageHolder<TLogEntry>> entries{
        EncodeIdempotentLogEntry(identity, Entry(2, "command")),
        EncodeIdempotencyControlLogEntry(
            {.Kind = EIdempotencyControlKind::AdvanceEpoch, .Epoch = 1, .NewEpoch = 2}, Entry(2, "command"))};
    {
        TDiskState source(legacy, 2);
        source.CurrentTerm = 2;
        source.Commit();
        for (const auto& entry : entries) source.Append(entry);
        source.CommitIndex = 1;
        source.Commit();
    }
    ASSERT_EQ(CheckLegacyDiskStateMigration(legacy, 2, voters, 1).LastLogIndex, 2);
    MigrateLegacyDiskState(legacy, durable, 2, voters, 1);
    TDurableState state(durable, 2);
    ASSERT_EQ(state.LastLogIndex, 2);
    for (size_t i = 0; i < entries.size(); ++i) {
        const auto migrated = state.Get(int64_t(i + 1));
        ASSERT_EQ(migrated->Len, entries[i]->Len);
        ASSERT_EQ(0, std::memcmp(migrated.Mes, entries[i].Mes, entries[i]->Len));
    }
}
TEST(Durable, compacted_legacy_disk_state_migration_preserves_snapshot_and_suffix) {
    TFiles files;
    const auto legacy = (files.Directory / "compacted-legacy").string();
    const auto durable = (files.Directory / "compacted-durable").string();
    const std::vector<uint32_t> original{1, 2, 3};
    const std::vector<uint32_t> intermediate{2, 3, 4};
    const std::vector<uint32_t> finalVoters{3, 4, 5};
    const TSnapshotConfigurationTransition anchor{original, intermediate, 0, 0, 6, 3, 7, 3};

    TSnapshot snapshot{7, 3, intermediate, "compacted application"};
    snapshot.StableConfiguration = true;
    snapshot.ConfigurationIndex = 7;
    snapshot.ConfigurationTerm = 3;
    snapshot.PreviousVoters = original;
    snapshot.PreviousConfigurationIndex = 0;
    snapshot.PreviousConfigurationTerm = 0;
    snapshot.PreviousJointIndex = 6;
    snapshot.PreviousJointTerm = 3;
    snapshot.ConfigurationTransitions = {anchor};
    {
        TDiskState source(legacy, 2);
        source.BindVoters(original);
        source.CurrentTerm = 5;
        source.VotedFor = 5;
        source.Commit();
        for (uint64_t term : {1, 2, 2, 3, 3}) source.Append(Entry(term, "prefix"));
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 3, 0, 0, original, intermediate}));
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 3, 6, 3, original, intermediate}));
        source.CommitIndex = 7;
        source.Commit();
        source.InstallSnapshot(snapshot);
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Joint, 4, 7, 3, intermediate, finalVoters}));
        source.Append(EncodeConfigurationEntry({
            EConfigurationPhase::Stable, 4, 8, 4, intermediate, finalVoters}));
        source.Append(Entry(4, "retained suffix"));
        source.CommitIndex = 9;
        source.Commit();
    }

    const auto info = CheckLegacyDiskStateMigration(legacy, 2, original, 9);
    ASSERT_EQ(info.SnapshotIndex, 7);
    ASSERT_EQ(info.SnapshotTerm, 3);
    ASSERT_EQ(info.LastLogIndex, 10);
    ASSERT_EQ(info.CommitIndex, 9);
    const auto migrated = MigrateLegacyDiskState(legacy, durable, 2, original, 9);
    ASSERT_EQ(migrated.SnapshotIndex, snapshot.Index);

    TDurableState recovered(durable, 2);
    ASSERT_TRUE(recovered.GetBoundVoters() == original);
    ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
    ASSERT_EQ(recovered.SnapshotIndex, snapshot.Index);
    ASSERT_EQ(recovered.SnapshotTerm, snapshot.Term);
    ASSERT_EQ(recovered.LastLogIndex, 10);
    ASSERT_EQ(recovered.LastLogTerm, 4);
    ASSERT_EQ(recovered.CommitIndex, 9);
    ASSERT_EQ(recovered.VotedFor, 5);
    ASSERT_STREQ(Data(recovered, 10).c_str(), "retained suffix");
    const auto membership = ScanConfigurationHistory(recovered,
        TConfigurationHistory::FromStableSnapshot(snapshot), recovered.CommitIndex);
    ASSERT_TRUE(membership.Committed.OldVoters() == finalVoters);
    ASSERT_FALSE(membership.Committed.IsJoint());

    const auto occupiedBase = (files.Directory / "occupied-destination").string();
    {
        TDurableState occupied(occupiedBase, 2);
        occupied.BindVoters(original);
        occupied.Append(Entry(1, "existing destination"));
    }
    const auto occupiedImagePath = occupiedBase + ".durable.2";
    auto readImage = [](const std::string& path) {
        std::ifstream input(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    };
    const auto occupiedBytes = readImage(occupiedImagePath);
    bool occupiedDestinationRejected = false;
    try { MigrateLegacyDiskState(legacy, occupiedBase, 2, original, 9); }
    catch (const std::exception&) { occupiedDestinationRejected = true; }
    ASSERT_TRUE(occupiedDestinationRejected);
    ASSERT_TRUE(readImage(occupiedImagePath) == occupiedBytes);

    const auto collidingBase = (files.Directory / "colliding-destination").string();
    const auto collidingImagePath = collidingBase + ".durable.2";
    {
        std::ofstream collision(collidingImagePath, std::ios::binary);
        collision << "preserve this pre-existing image";
        ASSERT_TRUE(bool(collision));
    }
    const auto collidingBytes = readImage(collidingImagePath);
    bool collidingDestinationRejected = false;
    try { MigrateLegacyDiskState(legacy, collidingBase, 2, original, 9); }
    catch (const std::exception&) { collidingDestinationRejected = true; }
    ASSERT_TRUE(collidingDestinationRejected);
    ASSERT_TRUE(readImage(collidingImagePath) == collidingBytes);
    ASSERT_FALSE(fs::exists(collidingImagePath + ".lock"));

    // A migration interrupted after it linked the snapshot and log sidecars,
    // but before the manifest link that commits it, is run again. The rerun
    // finds its sidecars already published: identical ones are kept, and a
    // different one is refused without committing. No test, simulation or
    // harness run had rerun a migration (tools/coverage.sh).
    const auto resumedBase = (files.Directory / "resumed-destination").string();
    const auto resumedImagePath = resumedBase + ".durable.2";
    const auto resumedSnapshotPath = resumedImagePath + ".snapshot.7.3";
    MigrateLegacyDiskState(legacy, resumedBase, 2, original, 9);
    std::vector<std::string> resumedLogs;
    for (const auto& entry : fs::directory_iterator(files.Directory))
        if (entry.path().filename().string().starts_with("resumed-destination.durable.2.log."))
            resumedLogs.push_back(entry.path().string());
    ASSERT_EQ(resumedLogs.size(), 1u);
    ASSERT_TRUE(fs::exists(resumedSnapshotPath));
    ASSERT_FALSE(fs::exists(resumedImagePath + ".lock"));
    ASSERT_TRUE(fs::remove(resumedImagePath));
    MigrateLegacyDiskState(legacy, resumedBase, 2, original, 9);
    {
        TDurableState resumed(resumedBase, 2);
        ASSERT_TRUE(resumed.GetSnapshot() && *resumed.GetSnapshot() == snapshot);
        ASSERT_EQ(resumed.LastLogIndex, 10);
        ASSERT_EQ(resumed.CommitIndex, 9);
        ASSERT_EQ(resumed.VotedFor, 5);
        ASSERT_STREQ(Data(resumed, 10).c_str(), "retained suffix");
    }
    for (const auto& conflicting : {resumedLogs.front(), resumedSnapshotPath}) {
        ASSERT_TRUE(fs::remove(resumedImagePath));
        fs::remove(resumedImagePath + ".lock");
        const auto publishedBytes = readImage(conflicting);
        auto changed = publishedBytes;
        changed.back() ^= 1;
        fs::remove(conflicting); // Sidecars are read-only; replace the file.
        {
            std::ofstream output(conflicting, std::ios::binary);
            output << changed;
            ASSERT_TRUE(bool(output));
        }
        bool conflictRejected = false;
        try { MigrateLegacyDiskState(legacy, resumedBase, 2, original, 9); }
        catch (const std::runtime_error& error) {
            conflictRejected = std::string(error.what()).starts_with("Conflicting durable");
        }
        ASSERT_TRUE(conflictRejected);
        ASSERT_FALSE(fs::exists(resumedImagePath));
        ASSERT_TRUE(readImage(conflicting) == changed);
        fs::remove(conflicting);
        {
            std::ofstream output(conflicting, std::ios::binary);
            output << publishedBytes;
            ASSERT_TRUE(bool(output));
        }
        MigrateLegacyDiskState(legacy, resumedBase, 2, original, 9);
        ASSERT_TRUE(fs::exists(resumedImagePath));
    }

    const auto unanchoredLegacy = (files.Directory / "unanchored-legacy").string();
    const auto rejectedDurable = (files.Directory / "unanchored-durable").string();
    const std::vector<uint32_t> unknownOriginal{7, 8, 9};
    TSnapshot unanchored{3, 2, intermediate, "unanchored snapshot"};
    unanchored.StableConfiguration = true;
    unanchored.ConfigurationIndex = 3;
    unanchored.ConfigurationTerm = 2;
    unanchored.PreviousVoters = unknownOriginal;
    unanchored.PreviousJointIndex = 2;
    unanchored.PreviousJointTerm = 2;
    unanchored.ConfigurationTransitions = {
        {unknownOriginal, intermediate, 0, 0, 2, 2, 3, 2}};
    {
        TDiskState source(unanchoredLegacy, 2);
        source.BindVoters(original);
        source.CurrentTerm = 3;
        source.Commit();
        source.Append(Entry(1, "prefix"));
        source.Append(Entry(2, "prefix"));
        source.Append(Entry(2, "prefix"));
        source.CommitIndex = 3;
        source.Commit();
        source.InstallSnapshot(unanchored);
    }
    bool unanchoredRejected = false;
    try { CheckLegacyDiskStateMigration(unanchoredLegacy, 2, original, 3); }
    catch (const std::exception&) { unanchoredRejected = true; }
    ASSERT_TRUE(unanchoredRejected);
    bool unanchoredMigrationRejected = false;
    try { MigrateLegacyDiskState(unanchoredLegacy, rejectedDurable, 2, original, 3); }
    catch (const std::exception&) { unanchoredMigrationRejected = true; }
    ASSERT_TRUE(unanchoredMigrationRejected);
    ASSERT_FALSE(fs::exists(rejectedDurable + ".durable.2"));
    ASSERT_FALSE(fs::exists(rejectedDurable + ".durable.2.lock"));
}
TEST(Durable, durable_snapshot_sidecar_is_not_rewritten_with_log_updates) {
    TFiles files;
    std::vector<TDurableState::EStage> stages;
    const auto snapshotData = std::string(256 * 1024, 's');
    const TSnapshot snapshot{1, 1, {1, 2}, snapshotData};
    const auto snapshotPath = files.Image().string() + ".snapshot.1.1";
    auto readFile = [](const std::string& path) {
        std::ifstream input(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), {});
    };
    std::string snapshotImage;
    {
        TDurableState state(files.Name, 1, [&](auto stage) { stages.push_back(stage); });
        state.CurrentTerm = 2;
        state.Append(Entry(1, "covered"));
        state.CommitIndex = 1;
        state.Commit();
        state.InstallSnapshot(snapshot);
        snapshotImage = readFile(snapshotPath);
        ASSERT_TRUE(!snapshotImage.empty());
        ASSERT_TRUE(readFile(files.Image()).find(snapshotData) == std::string::npos);

        stages.clear();
        state.Append(Entry(2, "retained tail"));
        ASSERT_TRUE(std::none_of(stages.begin(), stages.end(), [](auto stage) {
            return stage == TDurableState::EStage::SnapshotTempCreated ||
                stage == TDurableState::EStage::SnapshotWritten ||
                stage == TDurableState::EStage::SnapshotFileSynced ||
                stage == TDurableState::EStage::SnapshotRenamed ||
                stage == TDurableState::EStage::SnapshotDirectorySynced;
        }));
        ASSERT_TRUE(readFile(snapshotPath) == snapshotImage);
    }
    {
        std::vector<TDurableState::EStage> recoveredStages;
        TDurableState recovered(files.Name, 1,
            [&](auto stage) { recoveredStages.push_back(stage); });
        ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == snapshot);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        ASSERT_STREQ(Data(recovered, 2).c_str(), "retained tail");
        recovered.Append(Entry(2, "post-restart tail"));
        ASSERT_TRUE(std::none_of(recoveredStages.begin(), recoveredStages.end(), [](auto stage) {
            return stage == TDurableState::EStage::SnapshotTempCreated ||
                stage == TDurableState::EStage::SnapshotWritten ||
                stage == TDurableState::EStage::SnapshotFileSynced ||
                stage == TDurableState::EStage::SnapshotRenamed ||
                stage == TDurableState::EStage::SnapshotDirectorySynced;
        }));
        ASSERT_TRUE(readFile(snapshotPath) == snapshotImage);
    }
}
TEST(Durable, durable_recovery_reclaims_unreferenced_snapshot_files) {
    TFiles files;
    const TSnapshot selected{1, 1, {1, 2}, "selected snapshot"};
    const TSnapshot orphan{2, 2, {1, 2}, "orphan snapshot"};
    const auto selectedPath = files.Image().string() + ".snapshot.1.1";
    const auto orphanPath = files.Image().string() + ".snapshot.2.2";
    const auto temporaryPath = files.Image().string() + ".snapshot.3.3.tmp";
    {
        TDurableState state(files.Name, 1);
        state.CurrentTerm = 3;
        state.Append(Entry(1, "covered"));
        state.CommitIndex = 1;
        state.Commit();
        state.InstallSnapshot(selected);
        state.Append(Entry(2, "retained tail"));
        state.CommitIndex = 2;
        state.Commit();
    }

    const auto child = fork();
    ASSERT_TRUE(child >= 0);
    if (child == 0) {
        try {
            TDurableState state(files.Name, 1, [](auto stage) {
                if (stage == TDurableState::EStage::SnapshotDirectorySynced) _exit(90);
            });
            state.InstallSnapshot(orphan);
        } catch (...) { _exit(2); }
        _exit(3);
    }
    Wait(child, 90);
    ASSERT_TRUE(fs::exists(orphanPath));
    { std::ofstream temporary(temporaryPath, std::ios::binary); temporary << "incomplete"; }

    {
        TDurableState recovered(files.Name, 1);
        ASSERT_TRUE(recovered.GetSnapshot() && *recovered.GetSnapshot() == selected);
        ASSERT_EQ(recovered.LastLogIndex, 2);
        ASSERT_STREQ(Data(recovered, 2).c_str(), "retained tail");
    }
    ASSERT_TRUE(fs::exists(selectedPath));
    ASSERT_FALSE(fs::exists(orphanPath));
    ASSERT_FALSE(fs::exists(temporaryPath));
}
TEST(Durable, fresh_durable_state_refuses_snapshot_sidecar_without_manifest) {
    TFiles files;
    const auto sidecarPath = files.Image().string() + ".snapshot.1.1";
    { std::ofstream sidecar(sidecarPath, std::ios::binary); sidecar << "possibly migrated snapshot"; }
    bool rejected = false;
    try { TDurableState fresh(files.Name, 1); }
    catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
    ASSERT_TRUE(fs::exists(sidecarPath));
    ASSERT_FALSE(fs::exists(files.Image()));
}
TEST(Durable, fresh_durable_state_refuses_log_sidecar_without_manifest) {
    TFiles files;
    const auto sidecarPath = files.Image().string() + ".log.1";
    { std::ofstream sidecar(sidecarPath, std::ios::binary); sidecar << "possibly migrated log"; }
    bool rejected = false;
    try { TDurableState fresh(files.Name, 1); }
    catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
    ASSERT_TRUE(fs::exists(sidecarPath));
    ASSERT_FALSE(fs::exists(files.Image()));
}
TEST(Durable, durable_log_corruption_is_rejected_without_rewriting) {
    TFiles files;
    files.Seed();
    const auto logPath = files.Image().string() + ".log.1";
    std::ifstream input(logPath, std::ios::binary);
    std::string corrupted(std::istreambuf_iterator<char>(input), {});
    input.close();
    ASSERT_TRUE(corrupted.size() > 20);
    corrupted.back() ^= 1;
    { std::ofstream output(logPath, std::ios::binary); output.write(corrupted.data(), corrupted.size()); }

    bool rejected = false;
    try { TDurableState invalid(files.Name, 1); }
    catch (const std::exception&) { rejected = true; }
    ASSERT_TRUE(rejected);
    std::ifstream after(logPath, std::ios::binary);
    ASSERT_TRUE(std::string(std::istreambuf_iterator<char>(after), {}) == corrupted);
}
TEST(Durable, get_and_append_do_not_share_mutable_entries) {
    TFiles files;
    {
        TDurableState state(files.Name, 1);
        auto entry = Entry(1, "data");
        state.Append(entry);
        entry->Term = 100;
        auto result = state.Get(1);
        ASSERT_EQ(result->Term, 1);
        result->Term = 99;
        ASSERT_EQ(state.Get(1)->Term, 1);
        state.Commit();
    }
    TDurableState state(files.Name, 1);
    ASSERT_EQ(state.Get(1)->Term, 1);
}
TEST(Durable, initial_voters_bind_a_new_store_in_its_first_publication) {
    // A node stopped after its store was created and before Raft's own
    // binding was durable (asynchronous publication on a loaded disk; kv soak
    // seed 11000158) left an unbound store, which Raft rejects without voter
    // proof. With InitialVoters the binding is in the store from the start.
    TFiles files;
    {
        TDurableState created(files.Name, 1, TDurableState::TOptions{
            .AsyncPublication = true, .Open = TDurableState::EOpen::CreateNew, .InitialVoters = {1}});
        ASSERT_TRUE(created.GetBoundVoters() == std::vector<uint32_t>{1});
    }   // Stopped before Raft ran.
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, TDurableState::TOptions{
            .AsyncPublication = true, .Open = TDurableState::EOpen::OpenExisting});
        ASSERT_FALSE(state->HasUnboundRecoveredState());
        ASSERT_TRUE(state->GetBoundVoters() == std::vector<uint32_t>{1});
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        ASSERT_TRUE(raft->GetVoterIds() == std::vector<uint32_t>{1});
    }
    // An existing store keeps its binding; Raft checks it against its peers.
    {
        auto state = std::make_shared<TDurableState>(files.Name, 1, TDurableState::TOptions{
            .InitialVoters = {1, 2, 3}});
        ASSERT_TRUE(state->GetBoundVoters() == std::vector<uint32_t>{1});
    }
    // Without them the same stop leaves an unbound store that needs proof.
    TFiles unbound;
    { TDurableState created(unbound.Name, 1, TDurableState::TOptions{.Open = TDurableState::EOpen::CreateNew}); }
    auto state = std::make_shared<TDurableState>(unbound.Name, 1);
    ASSERT_TRUE(state->HasUnboundRecoveredState());
    ASSERT_THROW(std::make_shared<TRaft>(state, 1, TNodeDict{}), std::invalid_argument);
    // Invalid voters are refused before the store is published.
    TFiles invalid;
    ASSERT_THROW(TDurableState(invalid.Name, 1, TDurableState::TOptions{.InitialVoters = {2, 1}}),
        std::invalid_argument);
}

TEST(Durable, raft_election_and_application_replay_after_restart) {
    TFiles files;
    uint64_t term = 0, index = 0;
    for (int restart = 0; restart < 2; ++restart) {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        raft->ProcessTimeout(ITimeSource::Time{});
        ASSERT_EQ(raft->CurrentStateName(), EState::LEADER);
        ASSERT_TRUE(state->CurrentTerm > term);
        term = state->CurrentTerm;
        if (restart == 0) {
            index = raft->Append(Entry(term, "application-command"));
            raft->ProcessTimeout(ITimeSource::Time{});
        }
        ASSERT_TRUE(raft->GetVolatileState()->CommitIndex >= index);
        ASSERT_STREQ(Data(*state, index).c_str(), "application-command");
        auto rsm = std::make_shared<TDummyRsm>();
        TRequestProcessor processor(raft, rsm, {});
        processor.ProcessCommitted();
        ASSERT_EQ(rsm->LastAppliedIndex, state->LastLogIndex);
    }
}
TEST(Durable, idempotency_control_survives_durable_restart_and_replays_atomically) {
    TFiles files;
    const TIdempotencyControlOperation operation{
        .Kind = EIdempotencyControlKind::AdvanceEpoch,
        .Epoch = 2,
        .NewEpoch = 3,
    };
    auto control = EncodeIdempotencyControlLogEntry(operation, Entry(1, "durable-control"));
    {
        TDurableState state(files.Name, 1);
        state.CurrentTerm = 1;
        state.BindVoters({1});
        state.AppendBatchAndCommit({control}, 1);
    }

    auto state = std::make_shared<TDurableState>(files.Name, 1);
    ASSERT_EQ(state->LastLogIndex, 1);
    ASSERT_EQ(state->CommitIndex, 1);
    ASSERT_EQ(state->Get(1)->Flags, TLogEntry::EIdempotencyControl);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto rsm = std::make_shared<TDurableControlRsm>();
    rsm->State.Epoch = 2;
    TRequestProcessor processor(raft, rsm, {});
    processor.ProcessCommitted();

    ASSERT_EQ(rsm->LastAppliedIndex, 1);
    ASSERT_EQ(rsm->State.LastAppliedIndex, 1);
    ASSERT_EQ(rsm->State.Epoch, 3);
    ASSERT_TRUE(rsm->State.ApplicationData == "durable-control");
}
TEST(Durable, duplicate_idempotent_records_apply_once_after_durable_restart) {
    TFiles files;
    TIdempotentOperationIdentity identity;
    identity.Epoch = 1;
    identity.SessionIdHigh = 11;
    identity.SessionIdLow = 12;
    identity.Sequence = 1;
    identity.PayloadDigest = ComputeIdempotentPayloadDigest("client-payload");
    auto record = EncodeIdempotentLogEntry(identity, Entry(1, "durable-command"));
    {
        TDurableState state(files.Name, 1);
        state.CurrentTerm = 1;
        state.BindVoters({1});
        state.AppendBatchAndCommit({record, record}, 2);
    }

    auto state = std::make_shared<TDurableState>(files.Name, 1);
    ASSERT_EQ(state->LastLogIndex, 2);
    ASSERT_EQ(state->CommitIndex, 2);
    ASSERT_EQ(state->Get(1)->Flags, TLogEntry::EIdempotent);
    ASSERT_EQ(state->Get(2)->Flags, TLogEntry::EIdempotent);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto rsm = std::make_shared<TDurableControlRsm>();
    rsm->State.Epoch = identity.Epoch;
    TRequestProcessor processor(raft, rsm, {});
    processor.ProcessCommitted();

    ASSERT_EQ(rsm->LastAppliedIndex, 2);
    ASSERT_EQ(rsm->State.LastAppliedIndex, 2);
    ASSERT_EQ(rsm->IdempotentApplicationCalls, 1);
    ASSERT_TRUE(rsm->State.ApplicationData == "durable-command");
    ASSERT_EQ(rsm->State.Sessions.size(), 1);
    ASSERT_EQ(rsm->State.Sessions.front().LogIndex, 1);
    ASSERT_TRUE(rsm->State.Sessions.front().ResponseData == "durable-result");
    ASSERT_EQ(rsm->LastIdempotentResultIndex, 1);
    ASSERT_EQ(rsm->LastIdempotentResultError, TCommandResponse::Success);
    ASSERT_TRUE(rsm->LastIdempotentResultData == "durable-result");
}

TEST(Durable, idempotent_retry_after_durable_snapshot_restart_returns_cached_result) {
    TFiles files;
    const auto makeRequest = [](uint32_t cookie) {
        constexpr std::string_view payload = "client-payload";
        auto request = NewHoldedMessage<TIdempotentCommandRequest>(
            sizeof(TIdempotentCommandRequest) + payload.size());
        request->Epoch = 1;
        request->SessionIdHigh = 11;
        request->SessionIdLow = 12;
        request->Sequence = 1;
        request->Cookie = cookie;
        memcpy(request->Data, payload.data(), payload.size());
        return request;
    };

    {
        auto state = std::make_shared<TDurableState>(files.Name, 1);
        state->CurrentTerm = 1;
        state->BindVoters({1});
        auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
        auto rsm = std::make_shared<TDurableControlRsm>();
        rsm->State.Epoch = 1;
        TRequestProcessor processor(raft, rsm, {});
        raft->Become(EState::LEADER);

        auto client = std::make_shared<TEndpoint>();
        processor.OnIdempotentCommandRequest(makeRequest(61), client);
        ASSERT_EQ(state->LastLogIndex, 1);
        raft->ProcessTimeout(ITimeSource::Time{});
        processor.ProcessCommitted();
        ASSERT_EQ(state->CommitIndex, 1);
        ASSERT_EQ(rsm->IdempotentApplicationCalls, 1);
        ASSERT_TRUE(rsm->State.ApplicationData == "client-payload");
        ASSERT_EQ(client->Sent.size(), 1);
        auto response = client->Sent.back().Cast<TIdempotentCommandResponse>();
        ValidateIdempotentCommandResponse(response);
        ASSERT_EQ(response->ErrorCode, TCommandResponse::Success);
        ASSERT_EQ(response->Index, 1);
        ASSERT_TRUE(std::string(response->Data,
            response->Len - sizeof(TIdempotentCommandResponse)) == "durable-result");

        const auto snapshot = raft->CompactShared();
        ASSERT_EQ(snapshot->Index, 1);
        ASSERT_EQ(state->SnapshotIndex, 1);
        ASSERT_TRUE(state->GetSnapshot()->MaterializeData() == snapshot->MaterializeData());
    }

    auto state = std::make_shared<TDurableState>(files.Name, 1);
    ASSERT_EQ(state->SnapshotIndex, 1);
    ASSERT_EQ(state->CommitIndex, 1);
    auto raft = std::make_shared<TRaft>(state, 1, TNodeDict{});
    auto rsm = std::make_shared<TDurableControlRsm>();
    TRequestProcessor processor(raft, rsm, {}); // Restores app data and dedup state from Raft's durable snapshot.
    ASSERT_EQ(rsm->LastAppliedIndex, 1);
    ASSERT_TRUE(rsm->State.ApplicationData == "client-payload");
    ASSERT_EQ(rsm->State.Sessions.size(), 1);
    ASSERT_EQ(rsm->State.Sessions.front().HighestSequence, 1);
    ASSERT_EQ(rsm->State.Sessions.front().LogIndex, 1);
    ASSERT_TRUE(rsm->State.Sessions.front().PayloadDigest ==
        ComputeIdempotentPayloadDigest("client-payload"));
    ASSERT_TRUE(rsm->State.Sessions.front().ResponseData == "durable-result");

    // Elect a fresh leader process from the recovered durable image. Its retry
    // is logged and committed, but replay returns the cached original response
    // without a second application mutation.
    const auto restartTime = ITimeSource::Time{} + std::chrono::seconds(30);
    raft->ProcessTimeout(restartTime);
    ASSERT_EQ(raft->CurrentStateName(), EState::LEADER);
    auto retryClient = std::make_shared<TEndpoint>();
    processor.OnIdempotentCommandRequest(makeRequest(62), retryClient);
    ASSERT_EQ(state->LastLogIndex, 3); // New-term leader stub plus the retry.
    raft->ProcessTimeout(restartTime + std::chrono::milliseconds(500));
    processor.ProcessCommitted();

    ASSERT_EQ(state->CommitIndex, 3);
    ASSERT_EQ(rsm->LastAppliedIndex, 3);
    ASSERT_EQ(rsm->IdempotentApplicationCalls, 0);
    ASSERT_TRUE(rsm->State.ApplicationData == "client-payload");
    ASSERT_EQ(rsm->State.Sessions.size(), 1);
    ASSERT_EQ(rsm->State.Sessions.front().HighestSequence, 1);
    ASSERT_EQ(rsm->State.Sessions.front().LogIndex, 1);
    ASSERT_EQ(retryClient->Sent.size(), 1);
    auto response = retryClient->Sent.back().Cast<TIdempotentCommandResponse>();
    ValidateIdempotentCommandResponse(response);
    ASSERT_EQ(response->Cookie, 62);
    ASSERT_EQ(response->ErrorCode, TCommandResponse::Success);
    ASSERT_EQ(response->Index, 1);
    ASSERT_TRUE(std::string(response->Data,
        response->Len - sizeof(TIdempotentCommandResponse)) == "durable-result");
}

struct TDurableIdempotencyPeer : INode {
    std::vector<TMessageHolder<TMessage>> Sent;
    void Send(TMessageHolder<TMessage> message) override { Sent.push_back(std::move(message)); }
    void Drain() override { }
};

struct TDurableQueuedPeer : INode {
    std::function<void(TMessageHolder<TMessage>)> Deliver;
    explicit TDurableQueuedPeer(std::function<void(TMessageHolder<TMessage>)> deliver)
        : Deliver(std::move(deliver)) { }
    void Send(TMessageHolder<TMessage> message) override { Deliver(std::move(message)); }
    void Drain() override { }
};

struct TDurableManualTimeSource : ITimeSource {
    Time Value{};
    Time Now() override { return Value; }
};

struct TDurableIdempotencyCluster {
    TFiles& Files;
    std::vector<std::shared_ptr<TDurableState>> States;
    std::vector<std::shared_ptr<TRaft>> Rafts;
    std::vector<std::shared_ptr<TDurableControlRsm>> Applications;
    std::vector<std::shared_ptr<TRequestProcessor>> Processors;
    std::deque<TMessageHolder<TMessage>> Packets;
    std::set<uint32_t> Isolated;
    std::shared_ptr<TDurableManualTimeSource> Clock =
        std::make_shared<TDurableManualTimeSource>();

    explicit TDurableIdempotencyCluster(TFiles& files, bool reopen)
        : Files(files) {
        constexpr std::vector<uint32_t>::size_type NodeCount = 3;
        std::vector<TNodeDict> peers(NodeCount);
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            auto state = std::make_shared<TDurableState>(Files.Name, id);
            if (!reopen) {
                state->CurrentTerm = 1;
                state->BindVoters({1, 2, 3});
            } else {
                EXPECT_TRUE((state->GetBoundVoters() == std::vector<uint32_t>{1, 2, 3}));
            }
            States.push_back(std::move(state));
        }
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            for (uint32_t dst = 1; dst <= NodeCount; ++dst) {
                if (dst != id) {
                    peers[id - 1][dst] = std::make_shared<TDurableQueuedPeer>(
                        [this](auto message) { Packets.push_back(std::move(message)); });
                }
            }
        }
        for (uint32_t id = 1; id <= NodeCount; ++id) {
            TRaft::TLogLimits limits;
            limits.CompactionCertificateMaxTermAge = 0; // These tests count log entries.
            auto raft = std::make_shared<TRaft>(States[id - 1], id, peers[id - 1],
                std::vector<uint32_t>{}, limits);
            auto application = std::make_shared<TDurableControlRsm>();
            application->State.Epoch = 1;
            auto processor = std::make_shared<TRequestProcessor>(raft, application, peers[id - 1],
                TRequestProcessor::TAdmissionLimits{}, Clock);
            Rafts.push_back(std::move(raft));
            Applications.push_back(std::move(application));
            Processors.push_back(std::move(processor));
        }
    }

    void Drain() {
        size_t budget = 50000;
        while (!Packets.empty()) {
            ASSERT_TRUE(budget-- > 0);
            auto message = std::move(Packets.front());
            Packets.pop_front();
            auto rpc = message.Cast<TMessageEx>();
            if (Isolated.count(rpc->Src) || Isolated.count(rpc->Dst)) continue;
            const auto index = size_t(rpc->Dst - 1);
            Rafts.at(index)->Process(Clock->Value, message);
            Processors.at(index)->CheckStateChange();
            Processors.at(index)->ProcessCommitted();
            Processors.at(index)->ProcessWaiting();
        }
    }

    void Elect(uint32_t id) {
        Drain();
        Clock->Value += std::chrono::seconds(30);
        auto& raft = Rafts.at(id - 1);
        for (int attempt = 0; attempt < 3; ++attempt) {
            raft->ProcessTimeout(Clock->Value);
            Drain();
        }
        ASSERT_EQ(raft->CurrentStateName(), EState::LEADER);
    }

    void Replicate(uint32_t id, int rounds = 12) {
        auto& raft = Rafts.at(id - 1);
        for (int round = 0; round < rounds; ++round) {
            Clock->Value += std::chrono::milliseconds(500);
            raft->ProcessTimeout(Clock->Value);
            Drain();
        }
    }
};

TEST(Durable, idempotent_retry_after_multi_voter_durable_snapshot_restart) {
    TFiles files;
    const auto makeRequest = [](uint32_t cookie) {
        constexpr std::string_view payload = "client-payload";
        auto request = NewHoldedMessage<TIdempotentCommandRequest>(
            sizeof(TIdempotentCommandRequest) + payload.size());
        request->Epoch = 1;
        request->SessionIdHigh = 11;
        request->SessionIdLow = 12;
        request->Sequence = 1;
        request->Cookie = cookie;
        memcpy(request->Data, payload.data(), payload.size());
        return request;
    };

    {
        TDurableIdempotencyCluster cluster(files, false);
        cluster.Elect(1);
        cluster.Replicate(1);
        ASSERT_TRUE(cluster.Rafts[0]->CanAppendIdempotentLogEntries());

        // Voter 2 misses the committed write and is brought current by the
        // snapshot. The client has no reply route, modeling a lost response.
        cluster.Isolated.insert(2);
        cluster.Processors[0]->OnIdempotentCommandRequest(makeRequest(71), {});
        cluster.Replicate(1);
        ASSERT_EQ(cluster.States[0]->CommitIndex, 2);
        ASSERT_EQ(cluster.States[2]->CommitIndex, 2);
        ASSERT_EQ(cluster.Applications[0]->IdempotentApplicationCalls, 1);
        ASSERT_EQ(cluster.Applications[2]->IdempotentApplicationCalls, 1);

        const auto snapshot = cluster.Rafts[0]->CompactShared();
        ASSERT_EQ(snapshot->Index, 2);
        cluster.Isolated.erase(2);
        cluster.Replicate(1);
        ASSERT_EQ(cluster.States[1]->SnapshotIndex, 2);
        ASSERT_EQ(cluster.Applications[1]->LastAppliedIndex, 2);
        ASSERT_TRUE(cluster.Applications[1]->State.ApplicationData == "client-payload");
    }

    {
        TDurableIdempotencyCluster cluster(files, true);
        ASSERT_EQ(cluster.States[0]->SnapshotIndex, 2);
        ASSERT_EQ(cluster.States[1]->SnapshotIndex, 2);
        ASSERT_EQ(cluster.Applications[0]->LastAppliedIndex, 2);
        ASSERT_EQ(cluster.Applications[1]->LastAppliedIndex, 2);
        ASSERT_EQ(cluster.Applications[1]->State.Sessions.size(), 1);
        ASSERT_EQ(cluster.Applications[1]->State.Sessions.front().HighestSequence, 1);
        ASSERT_EQ(cluster.Applications[1]->State.Sessions.front().LogIndex, 2);
        ASSERT_TRUE(cluster.Applications[1]->State.Sessions.front().PayloadDigest ==
            ComputeIdempotentPayloadDigest("client-payload"));
        ASSERT_TRUE(cluster.Applications[1]->State.Sessions.front().ResponseData == "durable-result");

        // Voter 2 recovers the combined snapshot, wins a new term, and commits
        // a retry. Voter 3 recovers the same history by replaying its durable log.
        cluster.Elect(2);
        cluster.Replicate(2);
        ASSERT_TRUE(cluster.Rafts[1]->CanAppendIdempotentLogEntries());
        auto retryClient = std::make_shared<TDurableIdempotencyPeer>();
        cluster.Processors[1]->OnIdempotentCommandRequest(makeRequest(72), retryClient);
        cluster.Replicate(2);

        ASSERT_EQ(retryClient->Sent.size(), 1);
        auto response = retryClient->Sent.back().Cast<TIdempotentCommandResponse>();
        ValidateIdempotentCommandResponse(response);
        ASSERT_EQ(response->Cookie, 72);
        ASSERT_EQ(response->ErrorCode, TCommandResponse::Success);
        ASSERT_EQ(response->Index, 2);
        ASSERT_TRUE(std::string(response->Data,
            response->Len - sizeof(TIdempotentCommandResponse)) == "durable-result");

        for (size_t i = 0; i < cluster.States.size(); ++i) {
            ASSERT_EQ(cluster.States[i]->CommitIndex, 4);
            ASSERT_EQ(cluster.Applications[i]->LastAppliedIndex, 4);
            ASSERT_TRUE(cluster.Applications[i]->State.ApplicationData == "client-payload");
            ASSERT_EQ(cluster.Applications[i]->State.Sessions.size(), 1);
            ASSERT_EQ(cluster.Applications[i]->State.Sessions.front().HighestSequence, 1);
            ASSERT_EQ(cluster.Applications[i]->State.Sessions.front().LogIndex, 2);
            ASSERT_TRUE(cluster.Applications[i]->State.Sessions.front().ResponseData == "durable-result");
        }
        ASSERT_EQ(cluster.Applications[0]->IdempotentApplicationCalls, 0);
        ASSERT_EQ(cluster.Applications[1]->IdempotentApplicationCalls, 0);
        ASSERT_EQ(cluster.Applications[2]->IdempotentApplicationCalls, 1);
    }
}

TEST(Durable, closed_idempotent_session_survives_durable_snapshot_restart) {
    TFiles files;
    const auto makeRequest = [](uint32_t cookie) {
        constexpr std::string_view payload = "client-payload";
        auto request = NewHoldedMessage<TIdempotentCommandRequest>(
            sizeof(TIdempotentCommandRequest) + payload.size());
        request->Epoch = 1;
        request->SessionIdHigh = 11;
        request->SessionIdLow = 12;
        request->Sequence = 1;
        request->Cookie = cookie;
        memcpy(request->Data, payload.data(), payload.size());
        return request;
    };
    const TIdempotencyControlOperation closeSession{
        .Kind = EIdempotencyControlKind::CloseSession,
        .Epoch = 1,
        .SessionIdHigh = 11,
        .SessionIdLow = 12,
    };

    {
        TDurableIdempotencyCluster cluster(files, false);
        cluster.Elect(1);
        cluster.Replicate(1);
        ASSERT_TRUE(cluster.Rafts[0]->CanAppendIdempotentLogEntries());
        ASSERT_TRUE(cluster.Rafts[0]->CanAppendIdempotencyControlEntries());

        cluster.Isolated.insert(2);
        cluster.Processors[0]->OnIdempotentCommandRequest(makeRequest(81), {});
        cluster.Replicate(1);
        ASSERT_EQ(cluster.States[0]->CommitIndex, 2);
        ASSERT_EQ(cluster.States[2]->CommitIndex, 2);

        const auto closeIndex = cluster.Processors[0]->ProposeIdempotencyControl(closeSession);
        ASSERT_EQ(closeIndex, 3);
        cluster.Replicate(1);
        ASSERT_EQ(cluster.States[0]->CommitIndex, 3);
        ASSERT_EQ(cluster.States[2]->CommitIndex, 3);
        for (size_t node : {size_t(0), size_t(2)}) {
            const auto& session = cluster.Applications[node]->State.Sessions.front();
            ASSERT_TRUE(session.Closed);
            ASSERT_EQ(session.HighestSequence, 1);
            ASSERT_EQ(session.LogIndex, 2);
            ASSERT_TRUE(session.ResponseData.empty());
            ASSERT_EQ(session.ErrorCode, TCommandResponse::Success);
            ASSERT_TRUE(cluster.Applications[node]->State.ApplicationData == "client-payload");
        }

        const auto snapshot = cluster.Rafts[0]->CompactShared();
        ASSERT_EQ(snapshot->Index, 3);
        cluster.Isolated.erase(2);
        cluster.Replicate(1);
        ASSERT_EQ(cluster.States[1]->SnapshotIndex, 3);
        ASSERT_TRUE(cluster.Applications[1]->State.Sessions.front().Closed);
        ASSERT_TRUE(cluster.Applications[1]->State.ApplicationData == "client-payload");
    }

    {
        TDurableIdempotencyCluster cluster(files, true);
        ASSERT_EQ(cluster.States[0]->SnapshotIndex, 3);
        ASSERT_EQ(cluster.States[1]->SnapshotIndex, 3);
        for (size_t node : {size_t(0), size_t(1)}) {
            const auto& session = cluster.Applications[node]->State.Sessions.front();
            ASSERT_TRUE(session.Closed);
            ASSERT_EQ(session.HighestSequence, 1);
            ASSERT_TRUE(session.ResponseData.empty());
            ASSERT_TRUE(cluster.Applications[node]->State.ApplicationData == "client-payload");
        }

        cluster.Elect(2);
        cluster.Replicate(2);
        ASSERT_TRUE(cluster.Rafts[1]->CanAppendIdempotentLogEntries());
        ASSERT_TRUE(cluster.Rafts[1]->CanAppendIdempotencyControlEntries());
        const auto lastLogIndex = cluster.States[1]->LastLogIndex;
        auto retryClient = std::make_shared<TDurableIdempotencyPeer>();
        bool rejected = false;
        try {
            cluster.Processors[1]->OnIdempotentCommandRequest(makeRequest(82), retryClient);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }

        ASSERT_TRUE(rejected);
        ASSERT_TRUE(retryClient->Sent.empty());
        ASSERT_EQ(cluster.States[1]->LastLogIndex, lastLogIndex);
        ASSERT_EQ(cluster.Applications[1]->IdempotentApplicationCalls, 0);
        ASSERT_EQ(cluster.Applications[1]->State.Sessions.size(), 1);
        ASSERT_TRUE(cluster.Applications[1]->State.Sessions.front().Closed);
        ASSERT_TRUE(cluster.Applications[1]->State.Sessions.front().ResponseData.empty());
        for (size_t node = 0; node < cluster.States.size(); ++node) {
            ASSERT_TRUE(cluster.Applications[node]->State.Sessions.front().Closed);
            ASSERT_TRUE(cluster.Applications[node]->State.Sessions.front().ResponseData.empty());
            ASSERT_TRUE(cluster.Applications[node]->State.ApplicationData == "client-payload");
        }
    }
}

TEST(Durable, reference_kv_idempotency_replays_from_durable_snapshot_and_log) {
    TFiles files;
    auto request = NewHoldedMessage<TIdempotentCommandRequest>(
        sizeof(TIdempotentCommandRequest) + sizeof(TKvEntry) + 3 + 3);
    request->Epoch = 1;
    request->SessionIdLow = 91;
    request->Sequence = 1;
    const uint16_t keySize = 3, valueSize = 3;
    memcpy(request->Data, &keySize, sizeof(keySize));
    memcpy(request->Data + sizeof(keySize), &valueSize, sizeof(valueSize));
    memcpy(request->Data + sizeof(TKvEntry), "keyone", 6);

    const TIdempotentOperationIdentity identity{
        .Epoch = 1,
        .SessionIdLow = 91,
        .Sequence = 1,
        .PayloadDigest = ComputeIdempotentPayloadDigest(std::string_view(
            request->Data, request->Len - sizeof(TIdempotentCommandRequest))),
    };
    TSnapshot raftSnapshot;
    {
        TIdempotentKvRsm application;
        auto prepared = application.PrepareIdempotent(request);
        prepared->Term = 1;
        const auto result = application.ApplyIdempotentLogRecord(
            EncodeIdempotentLogEntry(identity, std::move(prepared)), 1);
        ASSERT_EQ(result.ErrorCode, TCommandResponse::Success);
        ASSERT_EQ(result.Index, 1);
        raftSnapshot = TSnapshot{1, 1, {1}, application.SaveSnapshot()};

        TDurableState state(files.Name, 1);
        state.BindVoters({1});
        state.InstallSnapshot(raftSnapshot);
    }

    // Reopen the durable snapshot, restore the real application RSM, then
    // persist a retry as a committed retained log entry.
    {
        TDurableState state(files.Name, 1);
        const auto savedSnapshot = state.GetSnapshot();
        ASSERT_TRUE(savedSnapshot && *savedSnapshot == raftSnapshot);
        TIdempotentKvRsm application;
        application.LoadSnapshot(savedSnapshot->MaterializeData(), savedSnapshot->Index);
        auto retry = application.PrepareIdempotent(request);
        retry->Term = state.CurrentTerm;
        std::vector<TMessageHolder<TLogEntry>> suffix;
        suffix.push_back(EncodeIdempotentLogEntry(identity, std::move(retry)));
        state.AppendBatchAndCommit(suffix, 2);
    }

    // A second process restart recovers both the snapshot and committed retry.
    // Replaying the log entry returns the cached original result at index 1.
    {
        TDurableState state(files.Name, 1);
        ASSERT_EQ(state.SnapshotIndex, 1);
        ASSERT_EQ(state.LastLogIndex, 2);
        ASSERT_EQ(state.CommitIndex, 2);
        const auto savedSnapshot = state.GetSnapshot();
        ASSERT_TRUE(bool(savedSnapshot));
        TIdempotentKvRsm application;
        application.LoadSnapshot(savedSnapshot->MaterializeData(), savedSnapshot->Index);
        const auto result = application.ApplyIdempotentLogRecord(state.Get(2), 2);
        ASSERT_EQ(result.ErrorCode, TCommandResponse::Success);
        ASSERT_EQ(result.Index, 1);
        ASSERT_TRUE(result.Data == "one");
        ASSERT_EQ(application.LastAppliedIndex, 2);

        auto read = NewHoldedMessage<TReadKv>(sizeof(TReadKv) + 3);
        read->KeySize = 3;
        memcpy(read->Data, "key", 3);
        const auto response = application.Read(read, 2).Cast<TCommandResponse>();
        ASSERT_TRUE(std::string(response->Data,
            response->Len - sizeof(TCommandResponse)) == "one");
    }
}

// A voter that comes back under its ID with an empty store has forgotten its
// votes and acknowledged entries (docs/durable-state.md, "Lost storage").
TEST(Durable, open_existing_refuses_a_missing_store_without_creating_files) {
    TFiles files;
    TDurableState::TOptions options;
    options.Open = TDurableState::EOpen::OpenExisting;
    ASSERT_FALSE(TDurableState::StoreExists(files.Name, 1));
    try {
        TDurableState state(files.Name, 1, options);
        FAIL() << "a missing store was created";
    } catch (const std::runtime_error& error) {
        EXPECT_NE(std::string(error.what()).find("No durable state for node 1"), std::string::npos) << error.what();
    }
    EXPECT_TRUE(fs::is_empty(files.Directory));
}

TEST(Durable, create_new_then_open_existing_and_refusals_after_a_wipe) {
    TFiles files;
    TDurableState::TOptions create, open;
    create.Open = TDurableState::EOpen::CreateNew;
    open.Open = TDurableState::EOpen::OpenExisting;
    {
        TDurableState state(files.Name, 1, create);
        state.CurrentTerm = 4;
        state.VotedFor = 2;
        state.Commit();
    }
    ASSERT_TRUE(TDurableState::StoreExists(files.Name, 1));
    ASSERT_FALSE(TDurableState::StoreExists(files.Name, 2));  // Another node's store is separate.
    EXPECT_THROW(TDurableState(files.Name, 1, create), std::runtime_error);
    {
        TDurableState state(files.Name, 1, open);
        EXPECT_EQ(state.CurrentTerm, 4u);
        EXPECT_EQ(state.VotedFor, 2u);
    }
    // The disk is replaced: the node must not come back with term 0 and no vote.
    for (const auto& entry : fs::directory_iterator(files.Directory)) fs::remove(entry.path());
    EXPECT_FALSE(TDurableState::StoreExists(files.Name, 1));
    EXPECT_THROW(TDurableState(files.Name, 1, open), std::runtime_error);
    EXPECT_TRUE(fs::is_empty(files.Directory));
}

TEST(Durable, create_new_refuses_any_file_of_an_existing_store) {
    TDurableState::TOptions create;
    create.Open = TDurableState::EOpen::CreateNew;
    // A lone lock (an interrupted first start), a log generation, a temporary
    // image and a legacy TDiskState file each mean the node has run before.
    for (const auto* suffix : {".durable.1.lock", ".durable.1.log.1", ".durable.1.tmp", ".state.1"}) {
        TFiles files;
        { std::ofstream output(files.Name + suffix); }
        EXPECT_TRUE(TDurableState::StoreExists(files.Name, 1)) << suffix;
        EXPECT_THROW(TDurableState(files.Name, 1, create), std::runtime_error) << suffix;
    }
    // A store of node 11 is not node 1's.
    TFiles files;
    { std::ofstream output(files.Name + ".durable.11"); }
    EXPECT_FALSE(TDurableState::StoreExists(files.Name, 1));
    TDurableState state(files.Name, 1, create);
}
}
