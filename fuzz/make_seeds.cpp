// Writes valid inputs of each kind into the fuzz corpora:
//   fuzz_make_seeds <corpus root>
// creates snapshot_decode/, configuration_entry/, install_snapshot/ and
// message_reader/ under it.
#include <miniraft/configuration.h>
#include <miniraft/messages.h>
#include <miniraft/snapshot.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace {

void Write(const std::filesystem::path& dir, const std::string& name, const std::string& bytes) {
    std::filesystem::create_directories(dir);
    std::ofstream(dir / name, std::ios::binary) << bytes;
}

std::vector<std::pair<std::string, TSnapshot>> Images() {
    std::vector<std::pair<std::string, TSnapshot>> images;
    images.emplace_back("legacy", TSnapshot{10, 3, {1, 2, 3}, "10"});

    TSnapshot stable{10, 3, {1, 2}, "10"};
    stable.StableConfiguration = true;
    stable.ConfigurationIndex = 2; stable.ConfigurationTerm = 2;
    stable.PreviousVoters = {1, 2, 3};
    stable.PreviousJointIndex = 1; stable.PreviousJointTerm = 2;
    stable.ConfigurationTransitions = {{{1, 2, 3}, {1, 2}, 0, 0, 1, 2, 2, 2}};
    images.emplace_back("stable-history", stable);

    TSnapshot joint{10, 3, {1, 2, 3}, "10"};
    joint.JointVoters = {2, 3};
    joint.ConfigurationIndex = 1; joint.ConfigurationTerm = 2;
    joint.PreviousVoters = {1, 2, 3};
    joint.PreviousJointIndex = 1; joint.PreviousJointTerm = 2;
    joint.ConfigurationTransitions = {{{1, 2, 3}, {2, 3}, 0, 0, 1, 2, 0, 0}};
    images.emplace_back("joint-history", joint);

    TSnapshot twoChanges{20, 4, {1}, "20"};
    twoChanges.StableConfiguration = true;
    twoChanges.ConfigurationIndex = 8; twoChanges.ConfigurationTerm = 4;
    twoChanges.PreviousVoters = {1, 2};
    twoChanges.PreviousConfigurationIndex = 2; twoChanges.PreviousConfigurationTerm = 2;
    twoChanges.PreviousJointIndex = 6; twoChanges.PreviousJointTerm = 3;
    twoChanges.ConfigurationTransitions = {
        {{1, 2, 3}, {1, 2}, 0, 0, 1, 2, 2, 2},
        {{1, 2}, {1}, 2, 2, 6, 3, 8, 4},
    };
    images.emplace_back("two-changes", twoChanges);
    return images;
}

std::string Bytes(const TMessageHolder<TMessage>& message) {
    return std::string(reinterpret_cast<const char*>(message.Mes), message->Len);
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: fuzz_make_seeds <corpus root>\n";
        return 2;
    }
    const std::filesystem::path root(argv[1]);

    for (const auto& [name, image] : Images()) {
        const auto encoded = EncodeSnapshot(image);
        Write(root / "snapshot_decode", name, encoded);
        // Every scenario, with and without the fence flag, a newer term and
        // the image's own boundary.
        for (uint8_t scenario = 0; scenario < 4; ++scenario) {
            const std::string header{char(scenario), char(1), char(1),
                char(image.Index & 0xff), char(image.Index >> 8), char(image.Term - 1), char(1)};
            Write(root / "install_snapshot", name + "-" + std::to_string(scenario), header + encoded);
        }
    }

    const TConfigurationRecord joint{EConfigurationPhase::Joint, 2, 0, 0, {1, 2, 3}, {1, 2}};
    auto stable = joint;
    stable.Phase = EConfigurationPhase::Stable;
    stable.PreviousIndex = 1;
    stable.PreviousTerm = 2;
    for (const auto& [name, record] : {std::pair{"joint", joint}, std::pair{"stable", stable}}) {
        const auto entry = EncodeConfigurationEntry(record);
        Write(root / "configuration_entry", name, std::string(entry->Data, entry->Len - sizeof(TLogEntry)));
    }

    auto append = NewHoldedMessage(TMessageEx{.Src = 1, .Dst = 2, .Term = 3, .Seqno = 1},
        TAppendEntriesRequest{.PrevLogIndex = 1, .PrevLogTerm = 2, .LeaderCommit = 1, .LeaderId = 1,
            .Nentries = 1});
    append.InitPayload(1);
    append.Payload[0] = EncodeConfigurationEntry(joint);
    std::string appendBytes = Bytes(append);
    appendBytes += std::string(reinterpret_cast<const char*>(append.Payload[0].Mes), append.Payload[0]->Len);
    Write(root / "message_reader", "append-entries", appendBytes);
    Write(root / "message_reader", "request-vote", Bytes(NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 2, .Term = 3},
        TRequestVoteRequest{.LastLogIndex = 1, .LastLogTerm = 2, .CandidateId = 1})));
    Write(root / "message_reader", "pre-vote", Bytes(NewHoldedMessage(
        TMessageEx{.Src = 1, .Dst = 2, .Term = 3, .Seqno = 1},
        TPreVoteRequest{.ProspectiveTerm = 4, .LastLogIndex = 1, .LastLogTerm = 2, .CandidateId = 1})));
    std::cout << "seeds written under " << root << "\n";
    return 0;
}
