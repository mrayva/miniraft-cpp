// InstallSnapshot requests into a follower in one of several membership
// states: the RPC checks, the snapshot metadata probe and installation, which
// decide what a peer may make a node accept.
//
// Input: scenario, leader id, term offset, snapshot index (2 bytes), snapshot
// term, flags, then the image (its trailing CRC32 is repaired).
#include "common.h"
#include <miniraft/configuration.h>
#include <miniraft/durable.h>
#include <miniraft/raft.h>
#include <miniraft/snapshot.h>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <unistd.h>
#include <string>

namespace {

struct TNullNode : INode {
    void Send(TMessageHolder<TMessage>) override {}
    void Drain() override {}
};

struct TImageRsm : IRsm {
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest>, uint64_t) override { return {}; }
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry>, uint64_t index) override {
        LastAppliedIndex = index;
        return {};
    }
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest>) override {
        throw std::logic_error("unused");
    }
    std::string SaveSnapshot() const override { return std::to_string(LastAppliedIndex); }
    void ValidateSnapshot(std::string_view, uint64_t) const override {}
    void LoadSnapshot(std::string_view, uint64_t index) override { LastAppliedIndex = index; }
    bool SupportsApplicationSnapshotInstall() const override { return true; }
};

TMessageHolder<TLogEntry> Ordinary(uint64_t term) {
    auto entry = NewHoldedMessage<TLogEntry>();
    entry->Term = term;
    return entry;
}

// Durable storage persists the commit index that membership changes need.
// Keep it in memory-backed /dev/shm, fresh for every input.
std::string StoragePath() {
    static const auto dir = [] {
        const auto path = std::filesystem::path("/dev/shm") /
            ("miniraft-fuzz-install-snapshot-" + std::to_string(getpid()));
        std::filesystem::create_directories(path);
        return path;
    }();
    std::error_code ignored;
    for (const auto& entry : std::filesystem::directory_iterator(dir, ignored))
        std::filesystem::remove_all(entry.path(), ignored);
    return (dir / "raft").string();
}

// Node 2 of original voters {1, 2, 3}, with learners 4 and 5 configured.
std::shared_ptr<TDurableState> MakeState(uint8_t scenario) {
    auto state = std::make_shared<TDurableState>(StoragePath(), 2);
    state->BindVoters({1, 2, 3});
    state->CurrentTerm = 3;
    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}};
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.PreviousIndex = 1;
    stable.PreviousTerm = 2;
    switch (scenario % 4) {
    case 0:  // Bootstrap configuration only.
        for (int i = 0; i < 3; ++i) state->Append(Ordinary(2));
        state->CommitIndex = 3;
        break;
    case 1:  // A pending joint entry.
        state->Append(Ordinary(2));
        state->Append(EncodeConfigurationEntry({EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}}));
        state->Append(Ordinary(2));
        state->CommitIndex = 1;
        break;
    case 2:  // A committed joint entry, its successor pending.
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(EncodeConfigurationEntry(stable));
        state->CommitIndex = 1;
        break;
    default:  // A finalized change.
        state->Append(EncodeConfigurationEntry(joint));
        state->Append(EncodeConfigurationEntry(stable));
        state->Append(Ordinary(2));
        state->CommitIndex = 3;
        break;
    }
    state->Commit();
    return state;
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 8 || size > (1 << 16)) return 0;
    const uint8_t scenario = data[0];
    const uint32_t leader = 1 + data[1] % 5;
    const uint64_t termOffset = data[2] % 3;
    const uint64_t snapshotIndex = 1 + (uint64_t(data[3]) | uint64_t(data[4]) << 8) % 512;
    const uint64_t snapshotTerm = 1 + data[5] % 6;
    const uint8_t flags = data[6];
    const auto image = NFuzz::WithChecksum(data + 7, size - 7);
    if (image.empty()) return 0;

    std::shared_ptr<TDurableState> state;
    std::shared_ptr<TRaft> raft;
    std::shared_ptr<TImageRsm> application;
    std::shared_ptr<TRequestProcessor> processor;
    TNodeDict peers;
    for (uint32_t id : {1u, 3u, 4u, 5u}) peers.emplace(id, std::make_shared<TNullNode>());
    try {
        state = MakeState(scenario);
        raft = std::make_shared<TRaft>(state, 2, peers, std::vector<uint32_t>{4, 5});
        application = std::make_shared<TImageRsm>();
        processor = std::make_shared<TRequestProcessor>(raft, application, peers);
        processor->ProcessCommitted();
    } catch (const std::exception&) {
        std::abort();  // Every scenario must start.
    }

    auto request = NewHoldedMessage<TInstallSnapshotRequest>(sizeof(TInstallSnapshotRequest) + image.size());
    request->Seqno = 1;
    request->Src = leader;
    request->Dst = 2;
    request->Term = state->CurrentTerm + termOffset;
    request->SnapshotIndex = snapshotIndex;
    request->SnapshotTerm = snapshotTerm;
    request->Offset = 0;
    request->TotalBytes = image.size();
    request->Done = TInstallSnapshotRequest::DoneFlag |
        ((flags & 1) ? TInstallSnapshotRequest::JointElectionFenceLeader : 0u);
    request->LeaderId = leader;
    memcpy(request->Data, image.data(), image.size());
    try {
        raft->Process(ITimeSource::Time{}, request);
        processor->ProcessCommitted();
    } catch (const std::exception&) {
        return 0;
    }

    // Whatever was accepted must leave a consistent node.
    if (raft->GetVolatileState()->CommitIndex > state->LastLogIndex) std::abort();
    if (raft->GetVoterIds().empty()) std::abort();
    if (state->SnapshotIndex) {
        const auto snapshot = state->GetSnapshot();
        if (!snapshot) std::abort();
        try {
            ValidateSnapshot(*snapshot);
        } catch (const std::exception&) {
            std::abort();
        }
    }
    return 0;
}
