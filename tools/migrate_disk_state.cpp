#include <miniraft/durable.h>
#include <miniraft/persist.h>
#include <algorithm>
#include <charconv>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#ifdef __linux__
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace {
void Usage(std::ostream& out) {
    out << "Usage: miniraft-migrate-disk-state --input-base PREFIX --output-base PREFIX "
           "--node-id ID --voters ID,ID,... --commit-index INDEX [--dry-run]\n"
        << "The complete original voter set and commit index must come from "
           "independently trusted records.\n"
        << "Offline TDiskState logs and snapshots can be migrated when retained membership "
           "history is anchored to the supplied original voter set.\n"
        << "Usage: miniraft-migrate-disk-state --bind-durable --durable-base PREFIX "
           "--node-id ID --voters ID,ID,... [--commit-index INDEX] [--dry-run]\n"
        << "Omit --commit-index for an unconfigured legacy log or legacy snapshot; "
           "include it to validate a configuration-bearing snapshot history.\n"
        << "Usage: miniraft-migrate-disk-state --bind-disk-state --disk-base PREFIX "
           "--node-id ID --voters ID,ID,... --commit-index INDEX [--dry-run]\n"
        << "Split-format stores require a trusted commit index; retained membership "
           "history and compacted snapshot history are validated before binding.\n"
        << "Every mode accepts --generation-directory DIR [--generation-suffix SUFFIX] for a "
           "snapshot whose payload is an application generation, read from DIR/ID SUFFIX; "
           "for the SQL example use DIR = DATABASE.generations and SUFFIX = .sqlite.\n";
}

#ifdef __linux__
// An application generation file, read in place. Its reference's size and
// digest are checked against these bytes before any store uses them.
class TGenerationFile final : public TSnapshotDataSource {
public:
    explicit TGenerationFile(const std::string& path) {
        File = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (File < 0) throw std::runtime_error("Cannot open application snapshot generation: " + path);
        struct stat info{};
        if (fstat(File, &info) != 0 || !S_ISREG(info.st_mode) || info.st_size < 0) {
            close(File);
            throw std::runtime_error("Application snapshot generation is not a regular file: " + path);
        }
        SizeBytes = uint64_t(info.st_size);
    }
    ~TGenerationFile() override { close(File); }
    TGenerationFile(const TGenerationFile&) = delete;
    TGenerationFile& operator=(const TGenerationFile&) = delete;
    uint64_t Size() const override { return SizeBytes; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        const auto read = pread(File, destination.data(), count, off_t(offset));
        if (read <= 0) throw std::runtime_error("Cannot read application snapshot generation");
        return size_t(read);
    }

private:
    int File = -1;
    uint64_t SizeBytes = 0;
};
#endif

TApplicationSnapshotGenerationResolver GenerationResolver(
        const std::map<std::string, std::string>& values) {
    if (!values.contains("--generation-directory")) {
        if (values.contains("--generation-suffix"))
            throw std::invalid_argument("--generation-suffix requires --generation-directory");
        return {};
    }
#ifndef __linux__
    throw std::invalid_argument("Application snapshot generations currently require Linux");
#else
    const std::filesystem::path directory = values.at("--generation-directory");
    if (directory.empty()) throw std::invalid_argument("Generation directory must not be empty");
    const auto suffix = values.contains("--generation-suffix")
        ? values.at("--generation-suffix") : std::string{};
    if (suffix.find('/') != std::string::npos)
        throw std::invalid_argument("Generation suffix must not contain '/'");
    return [directory, suffix](const TApplicationSnapshotGenerationReference& reference)
            -> std::shared_ptr<const TSnapshotDataSource> {
        if (!reference.IsValid())
            throw std::invalid_argument("Invalid application snapshot generation reference");
        return std::make_shared<TGenerationFile>((directory / (reference.Id + suffix)).string());
    };
#endif
}

uint64_t ParseUnsigned(std::string_view text, const char* name) {
    uint64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (text.empty() || error != std::errc{} || end != text.data() + text.size())
        throw std::invalid_argument(std::string("Invalid ") + name);
    return value;
}

std::vector<uint32_t> ParseVoters(std::string_view text) {
    if (text.empty() || text.back() == ',')
        throw std::invalid_argument("Invalid voter list");
    std::vector<uint32_t> voters;
    size_t start = 0;
    while (start < text.size()) {
        const auto comma = text.find(',', start);
        const auto end = comma == std::string_view::npos ? text.size() : comma;
        const auto id = ParseUnsigned(text.substr(start, end - start), "voter ID");
        if (!id || id > std::numeric_limits<uint32_t>::max())
            throw std::invalid_argument("Voter IDs must be positive 32-bit integers");
        voters.push_back(uint32_t(id));
        if (comma == std::string_view::npos) break;
        start = comma + 1;
    }
    if (voters.empty()) throw std::invalid_argument("The voter set must not be empty");
    std::sort(voters.begin(), voters.end());
    if (std::adjacent_find(voters.begin(), voters.end()) != voters.end())
        throw std::invalid_argument("The voter set contains duplicate IDs");
    return voters;
}

void PrintInfo(const TLegacyDiskStateMigrationInfo& info) {
    std::cout << "current term: " << info.CurrentTerm << '\n'
              << "voted for: " << info.VotedFor << '\n'
              << "last log index: " << info.LastLogIndex << '\n'
              << "last log term: " << info.LastLogTerm << '\n'
              << "commit index: " << info.CommitIndex << '\n'
              << "snapshot index: " << info.SnapshotIndex << '\n'
              << "snapshot term: " << info.SnapshotTerm << '\n';
}

void RequireExistingRegularFiles(const std::vector<std::string>& paths) {
    for (const auto& path : paths) {
        std::error_code error;
        const auto status = std::filesystem::symlink_status(path, error);
        if (error || !std::filesystem::is_regular_file(status))
            throw std::invalid_argument("Expected an existing regular store file: " + path);
    }
}
}

int main(int argc, char** argv) {
    try {
        std::map<std::string, std::string> values;
        bool dryRun = false;
        bool bindDurable = false;
        bool bindDiskState = false;
        for (int i = 1; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--help" || option == "-h") {
                Usage(std::cout);
                return 0;
            }
            if (option == "--dry-run") {
                if (dryRun) throw std::invalid_argument("Duplicate --dry-run option");
                dryRun = true;
                continue;
            }
            if (option == "--bind-durable") {
                if (bindDurable) throw std::invalid_argument("Duplicate --bind-durable option");
                bindDurable = true;
                continue;
            }
            if (option == "--bind-disk-state") {
                if (bindDiskState) throw std::invalid_argument("Duplicate --bind-disk-state option");
                bindDiskState = true;
                continue;
            }
            if (option != "--input-base" && option != "--output-base" && option != "--node-id" &&
                option != "--voters" && option != "--commit-index" && option != "--durable-base" &&
                option != "--disk-base" && option != "--generation-directory" &&
                option != "--generation-suffix")
                throw std::invalid_argument("Unknown option: " + option);
            if (i + 1 == argc) throw std::invalid_argument("Missing value for " + option);
            if (!values.emplace(option, argv[++i]).second)
                throw std::invalid_argument("Duplicate option: " + option);
        }
        if (bindDurable && bindDiskState)
            throw std::invalid_argument("Choose only one voter binding mode");
        if (bindDurable || bindDiskState) {
            const auto* requiredBase = bindDurable ? "--durable-base" : "--disk-base";
            for (const auto* required : {requiredBase, "--node-id", "--voters"})
                if (!values.contains(required)) throw std::invalid_argument(std::string("Missing ") + required);
            if (values.contains("--input-base") || values.contains("--output-base") ||
                values.contains(bindDurable ? "--disk-base" : "--durable-base"))
                throw std::invalid_argument("Voter binding cannot be combined with other storage paths");
            if (bindDiskState && !values.contains("--commit-index"))
                throw std::invalid_argument("--bind-disk-state requires --commit-index");
            if (values.at(requiredBase).empty())
                throw std::invalid_argument("Store base path must not be empty");
        } else {
            for (const auto* required : {"--input-base", "--output-base", "--node-id", "--voters", "--commit-index"})
                if (!values.contains(required)) throw std::invalid_argument(std::string("Missing ") + required);
            if (values.contains("--durable-base") || values.contains("--disk-base"))
                throw std::invalid_argument("Storage binding paths require a binding mode");
            if (values.at("--input-base").empty() || values.at("--output-base").empty())
                throw std::invalid_argument("Store base paths must not be empty");
        }

        const auto rawNodeId = ParseUnsigned(values.at("--node-id"), "node ID");
        if (!rawNodeId || rawNodeId > std::numeric_limits<uint32_t>::max())
            throw std::invalid_argument("Node ID must be a positive 32-bit integer");
        const auto voters = ParseVoters(values.at("--voters"));
        const auto nodeId = uint32_t(rawNodeId);
        const auto resolver = GenerationResolver(values);

        TLegacyDiskStateMigrationInfo info;
        if (bindDurable) {
            const auto base = values.at("--durable-base");
            RequireExistingRegularFiles({base + ".durable." + std::to_string(nodeId)});
            const bool useTrustedHistory = values.contains("--commit-index");
            const auto commitIndex = useTrustedHistory
                ? ParseUnsigned(values.at("--commit-index"), "commit index") : uint64_t{0};
            uint64_t snapshotIndex = 0;
            uint64_t snapshotTerm = 0;
            {
                TDurableState state(values.at("--durable-base"), nodeId, {}, resolver);
                info = {state.CurrentTerm, state.VotedFor, state.LastLogIndex,
                    state.LastLogTerm, state.CommitIndex, state.SnapshotIndex, state.SnapshotTerm};
                snapshotIndex = state.SnapshotIndex;
                snapshotTerm = state.SnapshotTerm;
                std::string reason;
                const bool valid = useTrustedHistory
                    ? state.CanBindVotersFromTrustedHistory(voters, commitIndex, &reason)
                    : state.CanBindVotersFromTrustedBaseline(voters, &reason);
                if (!valid) throw std::invalid_argument("Trusted voter binding refused: " + reason);
                if (!dryRun) {
                    if (useTrustedHistory) state.BindVotersFromTrustedHistory(voters, commitIndex);
                    else state.BindVotersFromTrustedBaseline(voters);
                }
            }
            if (!dryRun) {
                TDurableState verified(values.at("--durable-base"), nodeId, {}, resolver);
                const auto expectedCommitIndex = useTrustedHistory ? commitIndex : info.CommitIndex;
                if (verified.GetBoundVoters() != voters || verified.CurrentTerm != info.CurrentTerm ||
                    verified.VotedFor != info.VotedFor || verified.LastLogIndex != info.LastLogIndex ||
                    verified.LastLogTerm != info.LastLogTerm || verified.CommitIndex != expectedCommitIndex ||
                    verified.SnapshotIndex != snapshotIndex || verified.SnapshotTerm != snapshotTerm)
                    throw std::runtime_error("Durable voter binding failed reopen verification");
                info = {verified.CurrentTerm, verified.VotedFor, verified.LastLogIndex,
                    verified.LastLogTerm, verified.CommitIndex,
                    verified.SnapshotIndex, verified.SnapshotTerm};
                std::cout << "trusted voter binding completed\n";
            } else {
                std::cout << "dry run passed; no store was written\n";
            }
        } else if (bindDiskState) {
            const auto base = values.at("--disk-base");
            const auto suffix = "." + std::to_string(nodeId);
            RequireExistingRegularFiles({base + ".entries" + suffix,
                base + ".index" + suffix, base + ".state" + suffix});
            const auto commitIndex = ParseUnsigned(values.at("--commit-index"), "commit index");
            uint64_t snapshotIndex = 0;
            uint64_t snapshotTerm = 0;
            std::shared_ptr<const TSnapshot> snapshot;
            {
                // Opening split stores can reclaim a previous generation. Keep
                // validation read-only; successful publication is verified by
                // a normal reopen after the metadata commit.
                TDiskState state(base, nodeId, {}, false, resolver);
                info = {state.CurrentTerm, state.VotedFor, state.LastLogIndex,
                    state.LastLogTerm, state.CommitIndex, state.SnapshotIndex, state.SnapshotTerm};
                snapshotIndex = state.SnapshotIndex;
                snapshotTerm = state.SnapshotTerm;
                snapshot = state.GetSnapshot();
                std::string reason;
                if (!state.CanBindVotersFromTrustedHistory(voters, commitIndex, &reason))
                    throw std::invalid_argument("Trusted voter binding refused: " + reason);
                if (!dryRun) state.BindVotersFromTrustedHistory(voters, commitIndex);
            }
            if (!dryRun) {
                TDiskState verified(values.at("--disk-base"), nodeId, {}, true, resolver);
                const auto verifiedSnapshot = verified.GetSnapshot();
                if (verified.GetBoundVoters() != voters || verified.CurrentTerm != info.CurrentTerm ||
                    verified.VotedFor != info.VotedFor || verified.LastLogIndex != info.LastLogIndex ||
                    verified.LastLogTerm != info.LastLogTerm || verified.CommitIndex != commitIndex ||
                    verified.SnapshotIndex != snapshotIndex || verified.SnapshotTerm != snapshotTerm ||
                    bool(verifiedSnapshot) != bool(snapshot) ||
                    (snapshot && *verifiedSnapshot != *snapshot))
                    throw std::runtime_error("Split disk-state voter binding failed reopen verification");
                info = {verified.CurrentTerm, verified.VotedFor, verified.LastLogIndex,
                    verified.LastLogTerm, verified.CommitIndex,
                    verified.SnapshotIndex, verified.SnapshotTerm};
                std::cout << "trusted voter binding completed\n";
            } else {
                std::cout << "dry run passed; no store was written\n";
            }
        } else {
            const auto commitIndex = ParseUnsigned(values.at("--commit-index"), "commit index");
            if (dryRun) {
                info = CheckLegacyDiskStateMigration(values.at("--input-base"), nodeId, voters,
                    commitIndex, resolver);
                std::cout << "dry run passed; no store was written\n";
            } else {
                info = MigrateLegacyDiskState(values.at("--input-base"), values.at("--output-base"),
                    nodeId, voters, commitIndex, resolver);
                std::cout << "migration completed to " << values.at("--output-base") << "\n";
            }
        }
        PrintInfo(info);
        std::cout << "The tool records the supplied voter set and commit index when provided; "
                     "it cannot verify their historical completeness.\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Migration refused: " << error.what() << '\n';
        Usage(std::cerr);
        return 2;
    }
}
