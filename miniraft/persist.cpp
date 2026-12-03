#include "persist.h"
#include "configuration.h"
#include "idempotency.h"
#include "compaction_certificate.h"
#include "membership_target.h"
#include "snapshot_codec.h"
#include <filesystem>
#include <stdexcept>
#include <exception>
#include <iostream>
#include <array>
#include <algorithm>
#include <cstdio>
#include <cstring>
#include <limits>
#include <string_view>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/mman.h>
#endif
#endif

namespace {
constexpr std::string_view PreviousDiskMetadataMagic = "MRFTL001";
constexpr std::string_view ChecksummedDiskMetadataMagic = "MRFTL002";
constexpr std::string_view SnapshotDiskMetadataMagic = "MRFTL003";
constexpr std::string_view EntriesGenerationDiskMetadataMagic = "MRFTL004";
constexpr std::string_view PreviousCurrentDiskMetadataMagic = "MRFTL005";
constexpr std::string_view PreviousGenerationDiskMetadataMagic = "MRFTL006";
// MRFTL006 plus the compaction certificate stored with the snapshot boundary.
constexpr std::string_view DiskMetadataMagic = "MRFTL007";
constexpr uint32_t PreviousDiskMetadataVersion = 1;
constexpr uint32_t ChecksummedDiskMetadataVersion = 2;
constexpr uint32_t SnapshotDiskMetadataVersion = 3;
constexpr uint32_t EntriesGenerationDiskMetadataVersion = 4;
constexpr uint32_t PreviousCurrentDiskMetadataVersion = 5;
constexpr uint32_t PreviousGenerationDiskMetadataVersion = 6;
constexpr uint32_t DiskMetadataVersion = 7;
constexpr uint32_t DiskMetadataCommitIndexTrusted = 1u << 0;
constexpr uint32_t DiskMetadataChecksummedRecords = 1u << 1;
constexpr size_t LegacyDiskMetadataSize = sizeof(uint64_t) + sizeof(uint64_t) + sizeof(uint32_t);
constexpr size_t ChecksummedDiskMetadataFixedSize = 52;
constexpr size_t SnapshotDiskMetadataFixedSize = 84;
constexpr size_t PreviousCurrentDiskMetadataFixedSize = 92;
constexpr size_t DiskMetadataFixedSize = 96;
constexpr size_t DiskMetadataGenerationFixedSize = 52;

struct TDiskMetadata {
    uint64_t LastLogIndex = 0, CurrentTerm = 1, CommitIndex = 0;
    uint64_t EntriesGeneration = 0, IndexGeneration = 0, IndexBaseIndex = 1;
    uint64_t SnapshotIndex = 0, SnapshotTerm = 0;
    uint32_t VotedFor = 0;
    std::vector<uint32_t> Voters;
    std::optional<TApplicationSnapshotGenerationReference> SnapshotGenerationReference;
    std::optional<TSnapshotCompactionCertificate> SnapshotCertificate;
    bool CommitIndexTrusted = false, ChecksummedRecords = false;
};

TDiskMetadata DecodeDiskMetadata(std::string_view bytes) {
    TDiskMetadata metadata;
    if (bytes.size() == LegacyDiskMetadataSize) {
        size_t offset = 0;
        auto take = [&](auto& value) {
            memcpy(&value, bytes.data() + offset, sizeof(value));
            offset += sizeof(value);
        };
        take(metadata.LastLogIndex);
        take(metadata.CurrentTerm);
        take(metadata.VotedFor);
        return metadata; // Old split stores did not persist commit or voters.
    }

    if (bytes.size() < ChecksummedDiskMetadataFixedSize) throw std::runtime_error("Truncated Raft metadata");
    NSnapshotCodec::TReader reader{bytes};
    const auto magic = reader.Read(DiskMetadataMagic.size());
    const auto version = reader.Take(4);
    const bool previousFormat = magic == PreviousDiskMetadataMagic && version == PreviousDiskMetadataVersion;
    const bool checksummedFormat = magic == ChecksummedDiskMetadataMagic && version == ChecksummedDiskMetadataVersion;
    const bool snapshotFormat = magic == SnapshotDiskMetadataMagic && version == SnapshotDiskMetadataVersion;
    const bool entriesGenerationFormat = magic == EntriesGenerationDiskMetadataMagic &&
        version == EntriesGenerationDiskMetadataVersion;
    const bool previousCurrentFormat = magic == PreviousCurrentDiskMetadataMagic &&
        version == PreviousCurrentDiskMetadataVersion;
    const bool certificateFormat = magic == DiskMetadataMagic && version == DiskMetadataVersion;
    const bool currentFormat = certificateFormat ||
        (magic == PreviousGenerationDiskMetadataMagic && version == PreviousGenerationDiskMetadataVersion);
    const bool generationFormat = previousCurrentFormat || currentFormat;
    if (!previousFormat && !checksummedFormat && !snapshotFormat && !entriesGenerationFormat &&
        !previousCurrentFormat && !currentFormat)
        throw std::runtime_error("Unknown Raft metadata format");
    metadata.LastLogIndex = reader.Take(8);
    metadata.CurrentTerm = reader.Take(8);
    metadata.VotedFor = reader.Take(4);
    metadata.CommitIndex = reader.Take(8);
    const auto voterCount = reader.Take(4);
    const auto flags = reader.Take(4);
    const auto allowedFlags = DiskMetadataCommitIndexTrusted |
        ((checksummedFormat || snapshotFormat || entriesGenerationFormat || previousCurrentFormat || currentFormat)
            ? DiskMetadataChecksummedRecords : 0u);
    if (voterCount > TSnapshot::MaxVoters || (flags & ~allowedFlags))
        throw std::runtime_error("Invalid Raft metadata dimensions");
    if (snapshotFormat || entriesGenerationFormat || previousCurrentFormat || currentFormat) {
        if (entriesGenerationFormat || previousCurrentFormat || currentFormat)
            metadata.EntriesGeneration = reader.Take(8);
        metadata.IndexGeneration = reader.Take(8);
        metadata.IndexBaseIndex = reader.Take(8);
        metadata.SnapshotIndex = reader.Take(8);
        metadata.SnapshotTerm = reader.Take(8);
    }
    if (reader.Input.size() < voterCount * sizeof(uint32_t) + sizeof(uint32_t))
        throw std::runtime_error("Invalid Raft metadata dimensions");
    for (uint32_t i = 0; i < voterCount; ++i)
        metadata.Voters.push_back(static_cast<uint32_t>(reader.Take(4)));
    if (currentFormat) {
        const auto hasGeneration = reader.Take(4);
        if (hasGeneration > 1) throw std::runtime_error("Invalid application snapshot generation marker");
        if (hasGeneration) {
            TApplicationSnapshotGenerationReference reference;
            reference.SnapshotIndex = reader.Take(8);
            reference.DataBytes = reader.Take(8);
            for (auto& byte : reference.DataSha256) byte = static_cast<uint8_t>(reader.Take(1));
            const auto idBytes = reader.Take(4);
            if (!idBytes || idBytes > TApplicationSnapshotGenerationReference::MaxIdBytes)
                throw std::runtime_error("Invalid application snapshot generation ID length");
            reference.Id.assign(reader.Read(size_t(idBytes)));
            if (!reference.IsValid() || reference.SnapshotIndex != metadata.SnapshotIndex)
                throw std::runtime_error("Invalid application snapshot generation reference");
            metadata.SnapshotGenerationReference = std::move(reference);
        }
    }
    if (certificateFormat) {
        metadata.SnapshotCertificate = TakeSnapshotCompactionCertificate(reader.Input);
        if (metadata.SnapshotCertificate) {
            try {
                ValidateSnapshotCompactionCertificate(*metadata.SnapshotCertificate,
                    metadata.SnapshotIndex, metadata.SnapshotTerm);
            } catch (const std::invalid_argument&) {
                throw std::runtime_error("Invalid Raft metadata compaction certificate");
            }
        }
    }
    if (reader.Input.size() != sizeof(uint32_t))
        throw std::runtime_error("Invalid Raft metadata dimensions");
    const auto checksum = static_cast<uint32_t>(reader.Take(4));
    if (!reader.Input.empty() ||
        NSnapshotCodec::Checksum(bytes.substr(0, bytes.size() - sizeof(uint32_t))) != checksum)
        throw std::runtime_error("Raft metadata checksum mismatch");
    metadata.CommitIndexTrusted = flags & DiskMetadataCommitIndexTrusted;
    metadata.ChecksummedRecords =
        (checksummedFormat || snapshotFormat || entriesGenerationFormat || previousCurrentFormat || currentFormat) &&
        (flags & DiskMetadataChecksummedRecords);
    if (!metadata.CurrentTerm || metadata.LastLogIndex > uint64_t(INT64_MAX) ||
        metadata.CommitIndex > metadata.LastLogIndex ||
        metadata.IndexBaseIndex != metadata.SnapshotIndex + 1 ||
        metadata.SnapshotIndex > metadata.LastLogIndex ||
        ((metadata.SnapshotIndex == 0) != (metadata.SnapshotTerm == 0)) ||
        metadata.SnapshotTerm > metadata.CurrentTerm ||
        metadata.CommitIndex < metadata.SnapshotIndex ||
        ((!generationFormat && ((metadata.IndexGeneration == 0) != (metadata.SnapshotIndex == 0))) ||
            (generationFormat && !metadata.IndexGeneration && metadata.SnapshotIndex)) ||
        (metadata.EntriesGeneration && metadata.EntriesGeneration != metadata.IndexGeneration) ||
        (metadata.SnapshotGenerationReference && !metadata.SnapshotIndex) ||
        (!metadata.Voters.empty() && !metadata.CommitIndexTrusted))
        throw std::runtime_error("Invalid Raft metadata bounds");
    if (!metadata.Voters.empty()) {
        try { ValidateFixedVoters(metadata.Voters); }
        catch (const std::invalid_argument&) { throw std::runtime_error("Invalid Raft metadata voter binding"); }
        // VotedFor may name a voter added after this original storage binding;
        // membership-aware validation runs after the snapshot and log recover.
    }
    return metadata;
}

std::string EncodeDiskMetadata(uint64_t lastLogIndex, uint64_t currentTerm, uint32_t votedFor,
        uint64_t commitIndex, const std::vector<uint32_t>& voters, bool commitIndexTrusted,
        bool checksummedRecords, uint64_t entriesGeneration, uint64_t indexGeneration, uint64_t indexBaseIndex,
        uint64_t snapshotIndex, uint64_t snapshotTerm,
        const std::optional<TApplicationSnapshotGenerationReference>& snapshotGenerationReference,
        const std::optional<TSnapshotCompactionCertificate>& snapshotCertificate) {
    if (!currentTerm || lastLogIndex > uint64_t(INT64_MAX) || commitIndex > lastLogIndex ||
        indexBaseIndex != snapshotIndex + 1 || snapshotIndex > lastLogIndex ||
        ((snapshotIndex == 0) != (snapshotTerm == 0)) || snapshotTerm > currentTerm ||
        commitIndex < snapshotIndex || (!indexGeneration && snapshotIndex) ||
        (entriesGeneration && entriesGeneration != indexGeneration))
        throw std::logic_error("Invalid Raft metadata bounds");
    if (!voters.empty()) {
        ValidateFixedVoters(voters);
        if (!commitIndexTrusted) throw std::logic_error("Voter binding requires a trusted commit boundary");
        // Do not compare votedFor with this original voter set. Runtime
        // membership changes can make a later voter a valid election target.
    }
    if (snapshotGenerationReference)
        ValidateApplicationSnapshotGenerationReference(*snapshotGenerationReference, snapshotIndex);
    if (snapshotCertificate)
        ValidateSnapshotCompactionCertificate(*snapshotCertificate, snapshotIndex, snapshotTerm);
    std::string bytes;
    NSnapshotCodec::Append(bytes, DiskMetadataMagic);
    NSnapshotCodec::Put(bytes, DiskMetadataVersion, 4);
    NSnapshotCodec::Put(bytes, lastLogIndex, 8);
    NSnapshotCodec::Put(bytes, currentTerm, 8);
    NSnapshotCodec::Put(bytes, votedFor, 4);
    NSnapshotCodec::Put(bytes, commitIndex, 8);
    NSnapshotCodec::Put(bytes, voters.size(), 4);
    const uint32_t flags = (commitIndexTrusted ? DiskMetadataCommitIndexTrusted : 0) |
        (checksummedRecords ? DiskMetadataChecksummedRecords : 0);
    NSnapshotCodec::Put(bytes, flags, 4);
    NSnapshotCodec::Put(bytes, entriesGeneration, 8);
    NSnapshotCodec::Put(bytes, indexGeneration, 8);
    NSnapshotCodec::Put(bytes, indexBaseIndex, 8);
    NSnapshotCodec::Put(bytes, snapshotIndex, 8);
    NSnapshotCodec::Put(bytes, snapshotTerm, 8);
    for (auto id : voters) NSnapshotCodec::Put(bytes, id, 4);
    NSnapshotCodec::Put(bytes, snapshotGenerationReference.has_value(), 4);
    if (snapshotGenerationReference) {
        const auto& reference = *snapshotGenerationReference;
        NSnapshotCodec::Put(bytes, reference.SnapshotIndex, 8);
        NSnapshotCodec::Put(bytes, reference.DataBytes, 8);
        for (const auto byte : reference.DataSha256) NSnapshotCodec::Put(bytes, byte, 1);
        NSnapshotCodec::Put(bytes, reference.Id.size(), 4);
        NSnapshotCodec::Append(bytes, reference.Id);
    }
    AppendSnapshotCompactionCertificate(bytes, snapshotCertificate);
    NSnapshotCodec::Put(bytes, NSnapshotCodec::Checksum(bytes), 4);
    return bytes;
}

class TSafeTempFile {
public:
    ~TSafeTempFile() { (void)Close(); }

    bool Open(const std::string& path) {
#ifdef _WIN32
        if (!DeleteFileA(path.c_str())) {
            const auto error = GetLastError();
            if (error != ERROR_FILE_NOT_FOUND && error != ERROR_PATH_NOT_FOUND) return false;
        }
        File = CreateFileA(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (File == INVALID_HANDLE_VALUE) return false;
        BY_HANDLE_FILE_INFORMATION info{};
        if (!GetFileInformationByHandle(File, &info) ||
            (info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY))) {
            (void)Close();
            return false;
        }
        return true;
#else
        if (unlink(path.c_str()) != 0 && errno != ENOENT) return false;
#ifdef O_NOFOLLOW
        const int flags = O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW
#ifdef O_NONBLOCK
            | O_NONBLOCK
#endif
            ;
        File = open(path.c_str(), flags, 0600);
        if (File < 0) return false;
        struct stat info{};
        if (fstat(File, &info) != 0 || !S_ISREG(info.st_mode)) {
            (void)Close();
            return false;
        }
        return true;
#else
        // Fail closed on platforms without a way to forbid following the final
        // path component.
        return false;
#endif
#endif
    }

    bool Write(const char* data, size_t size) {
        size_t offset = 0;
        while (offset < size) {
#ifdef _WIN32
            const auto count = static_cast<DWORD>(std::min<size_t>(size - offset, MAXDWORD));
            DWORD written = 0;
            if (!WriteFile(File, data + offset, count, &written, nullptr) || !written) return false;
            offset += written;
#else
            const auto count = std::min<size_t>(size - offset,
                static_cast<size_t>(std::numeric_limits<ssize_t>::max()));
            const auto written = write(File, data + offset, count);
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) return false;
            offset += static_cast<size_t>(written);
#endif
        }
        return true;
    }

    bool SyncAndClose() {
#ifdef _WIN32
        const bool synced = File != INVALID_HANDLE_VALUE && FlushFileBuffers(File) != 0;
#else
        bool synced = false;
        if (File >= 0) {
            int result;
            do { result = fsync(File); } while (result != 0 && errno == EINTR);
            synced = result == 0;
        }
#endif
        return Close() && synced;
    }

private:
    bool Close() {
#ifdef _WIN32
        if (File == INVALID_HANDLE_VALUE) return true;
        const auto file = File;
        File = INVALID_HANDLE_VALUE;
        return CloseHandle(file) != 0;
#else
        if (File < 0) return true;
        const auto file = File;
        File = -1;
        return close(file) == 0;
#endif
    }

#ifdef _WIN32
    HANDLE File = INVALID_HANDLE_VALUE;
#else
    int File = -1;
#endif
};

bool SyncFile(const std::string& path) {
#ifdef _WIN32
    HANDLE file = CreateFileA(path.c_str(), GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
        FILE_ATTRIBUTE_NORMAL, nullptr);
    if (file == INVALID_HANDLE_VALUE) return false;
    const bool synced = FlushFileBuffers(file) != 0;
    return CloseHandle(file) != 0 && synced;
#else
    const int file = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (file < 0) return false;
    const bool synced = fsync(file) == 0;
    return close(file) == 0 && synced;
#endif
}

bool TruncateAndSyncRegularFileNoFollow(const std::string& path) {
#ifdef _WIN32
    HANDLE file = CreateFileA(path.c_str(), GENERIC_WRITE, 0, nullptr, OPEN_EXISTING,
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (file == INVALID_HANDLE_VALUE) return false;
    BY_HANDLE_FILE_INFORMATION info{};
    bool ok = GetFileInformationByHandle(file, &info) != 0 &&
        !(info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY));
    LARGE_INTEGER beginning{};
    if (ok) ok = SetFilePointerEx(file, beginning, nullptr, FILE_BEGIN) != 0 && SetEndOfFile(file) != 0;
    if (ok) ok = FlushFileBuffers(file) != 0;
    return CloseHandle(file) != 0 && ok;
#else
#ifdef O_NOFOLLOW
    int flags = O_WRONLY | O_CLOEXEC | O_NOFOLLOW;
#ifdef O_NONBLOCK
    flags |= O_NONBLOCK;
#endif
    const int file = open(path.c_str(), flags);
    if (file < 0) return false;
    struct stat info{};
    bool ok = fstat(file, &info) == 0 && S_ISREG(info.st_mode) && ftruncate(file, 0) == 0;
    if (ok) {
        int result;
        do { result = fsync(file); } while (result != 0 && errno == EINTR);
        ok = result == 0;
    }
    return close(file) == 0 && ok;
#else
    return false;
#endif
#endif
}

bool IsRegularFileNoFollow(const std::string& path) {
#ifdef _WIN32
    const auto attributes = GetFileAttributesA(path.c_str());
    return attributes != INVALID_FILE_ATTRIBUTES &&
        !(attributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY));
#else
    struct stat info{};
    return lstat(path.c_str(), &info) == 0 && S_ISREG(info.st_mode);
#endif
}

#ifdef __linux__
class TSnapshotGenerationMap final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    explicit TSnapshotGenerationMap(const std::string& path) {
        const int file = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
        if (file < 0) throw std::runtime_error("Cannot open Raft snapshot: " + path);
        try {
            struct stat info{};
            // Mapped, not read, so the format ceiling applies. The non-Linux
            // fallback below reads the file into memory and keeps
            // MaxStreamedBytes.
            if (fstat(file, &info) != 0 || !S_ISREG(info.st_mode) || info.st_size < 44 ||
                uint64_t(info.st_size) > TSnapshot::MaxLargeBytes || uint64_t(info.st_size) > SIZE_MAX)
                throw std::runtime_error("Invalid Raft snapshot file type or size: " + path);
            const auto size = size_t(info.st_size);
            void* mapping = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, file, 0);
            if (mapping == MAP_FAILED)
                throw std::runtime_error("Cannot map Raft snapshot: " + path);
            if (!mapping) {
                munmap(mapping, size);
                throw std::runtime_error("Invalid Raft snapshot mapping address: " + path);
            }
            File = file;
            Mapping = mapping;
            SizeBytes = size;
        } catch (...) {
            close(file);
            throw;
        }
    }

    ~TSnapshotGenerationMap() override {
        if (Mapping != MAP_FAILED) munmap(Mapping, SizeBytes);
        if (File >= 0) close(File);
    }
    TSnapshotGenerationMap(const TSnapshotGenerationMap&) = delete;
    TSnapshotGenerationMap& operator=(const TSnapshotGenerationMap&) = delete;

    std::string_view Bytes() const {
        return {static_cast<const char*>(Mapping), SizeBytes};
    }
    uint64_t Size() const override { return SizeBytes; }
    uint64_t HeapBytes() const override { return 0; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        memcpy(destination.data(), static_cast<const char*>(Mapping) + size_t(offset), count);
        return count;
    }

private:
    int File = -1;
    void* Mapping = MAP_FAILED;
    size_t SizeBytes = 0;
};
#endif

bool WriteAndSyncFile(const std::string& path, const char* data, size_t size) {
    TSafeTempFile output;
    return output.Open(path) && output.Write(data, size) && output.SyncAndClose();
}

bool ReplaceFile(const std::string& source, const std::string& target) {
#ifdef _WIN32
    return MoveFileExA(source.c_str(), target.c_str(),
        MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
#else
    return std::rename(source.c_str(), target.c_str()) == 0;
#endif
}

bool SyncDirectory(const std::string& path) {
#ifdef _WIN32
    // MoveFileEx with MOVEFILE_WRITE_THROUGH makes the replacement operation
    // wait for the move to reach disk on Windows.
    (void)path;
    return true;
#else
    const auto parent = std::filesystem::path(path).parent_path();
    const auto directory = parent.empty() ? std::string(".") : parent.string();
    int flags = O_RDONLY | O_CLOEXEC;
#ifdef O_DIRECTORY
    flags |= O_DIRECTORY;
#endif
    const int fd = open(directory.c_str(), flags);
    if (fd < 0) return false;
    const bool synced = fsync(fd) == 0;
    return close(fd) == 0 && synced;
#endif
}
}

TDiskState::TDiskState(const std::string& name, uint32_t id, TCommitHook commitHook)
    : TDiskState(name, id, std::move(commitHook), true, {})
{ }

TDiskState::TDiskState(const std::string& name, uint32_t id, TCommitHook commitHook,
        bool reclaimUnselectedGenerationsOnRecovery)
    : TDiskState(name, id, std::move(commitHook), reclaimUnselectedGenerationsOnRecovery, {})
{ }

TDiskState::TDiskState(const std::string& name, uint32_t id, TCommitHook commitHook,
        bool reclaimUnselectedGenerationsOnRecovery,
        TApplicationSnapshotGenerationResolver generationResolver)
    : ReclaimUnselectedGenerationsOnRecovery(reclaimUnselectedGenerationsOnRecovery)
    , CommitHook(std::move(commitHook))
    , SnapshotGenerationResolver(std::move(generationResolver))
{
    const auto suffix = "." + std::to_string(id);
    EntriesBasePath = name + ".entries" + suffix;
    EntriesPath = EntriesBasePath;
    IndexBasePath = name + ".index" + suffix;
    IndexPath = IndexBasePath;
    StatePath = name + ".state" + suffix;
    const int existing = std::filesystem::exists(EntriesPath) +
        std::filesystem::exists(IndexPath) + std::filesystem::exists(StatePath);
    // Never turn a partially missing store into a fresh Raft voter.
    if (existing != 0 && existing != 3) {
        throw std::runtime_error("Incomplete Raft storage: " + name);
    }
    const bool fresh = existing == 0;
    Entries = Open(EntriesPath, fresh);
    Index = Open(IndexPath, fresh);
    State = Open(StatePath, fresh);
    if (fresh) {
        Commit();
        Recovering = false;
        return;
    }

    State.seekg(0, std::ios::end);
    const auto size = State.tellg();
    constexpr auto maxMetadataSize = std::streamoff(DiskMetadataFixedSize +
        TSnapshot::MaxVoters * sizeof(uint32_t) + DiskMetadataGenerationFixedSize +
        MaxSnapshotCompactionCertificateBytes +
        TApplicationSnapshotGenerationReference::MaxIdBytes);
    if (size < 0 || (size != std::streamoff(LegacyDiskMetadataSize) &&
        (size < std::streamoff(ChecksummedDiskMetadataFixedSize) || size > maxMetadataSize)))
        throw std::runtime_error("Invalid Raft metadata size: " + StatePath);
    std::string encodedMetadata(static_cast<size_t>(size), '\0');
    State.seekg(0);
    if (!State.read(encodedMetadata.data(), size))
        throw std::runtime_error("Cannot read Raft metadata: " + StatePath);
    const auto metadata = DecodeDiskMetadata(encodedMetadata);
    LastLogIndex = metadata.LastLogIndex;
    CurrentTerm = metadata.CurrentTerm;
    VotedFor = metadata.VotedFor;
    CommitIndex = metadata.CommitIndex;
    Voters = metadata.Voters;
    CommitIndexTrusted = metadata.CommitIndexTrusted;
    ChecksummedRecords = metadata.ChecksummedRecords;
    EntriesGeneration = metadata.EntriesGeneration;
    IndexGeneration = metadata.IndexGeneration;
    IndexBaseIndex = metadata.IndexBaseIndex;
    SnapshotIndex = metadata.SnapshotIndex;
    SnapshotTerm = metadata.SnapshotTerm;
    SnapshotGenerationReference = metadata.SnapshotGenerationReference;
    SnapshotCertificate = metadata.SnapshotCertificate;
    if (EntriesGeneration) {
        Entries.close();
        if (Entries.fail()) throw std::runtime_error("Cannot close base Raft log file: " + EntriesBasePath);
        EntriesPath = EntryGenerationPath(EntriesGeneration);
        Entries = Open(EntriesPath, false);
    }
    if (IndexGeneration) {
        Index.close();
        IndexPath = GenerationPath(IndexGeneration);
        Index = Open(IndexPath, false);
        SnapshotFilePath = SnapshotPath(IndexGeneration);
        if (SnapshotIndex) {
            if (!IsRegularFileNoFollow(SnapshotFilePath))
                throw std::runtime_error("Missing or invalid Raft snapshot: " + SnapshotFilePath);
            TSnapshot loadedSnapshot;
#ifdef __linux__
            auto snapshotMap = std::make_shared<TSnapshotGenerationMap>(SnapshotFilePath);
            loadedSnapshot = DecodeSnapshotBacked(snapshotMap->Bytes(), snapshotMap);
#else
            std::ifstream snapshotFile(SnapshotFilePath, std::ios::binary);
            if (!snapshotFile) throw std::runtime_error("Cannot open Raft snapshot: " + SnapshotFilePath);
            snapshotFile.seekg(0, std::ios::end);
            const auto snapshotSize = static_cast<std::streamoff>(snapshotFile.tellg());
            if (snapshotSize < 44 || snapshotSize > std::streamoff(TSnapshot::MaxStreamedBytes))
                throw std::runtime_error("Invalid Raft snapshot file size: " + SnapshotFilePath);
            std::string encodedSnapshot(size_t(snapshotSize), '\0');
            snapshotFile.seekg(0);
            if (!snapshotFile.read(encodedSnapshot.data(), std::streamsize(snapshotSize)))
                throw std::runtime_error("Cannot read Raft snapshot: " + SnapshotFilePath);
            loadedSnapshot = DecodeSnapshotOwned(std::move(encodedSnapshot));
#endif
            if (loadedSnapshot.Index != SnapshotIndex || loadedSnapshot.Term != SnapshotTerm)
                throw std::runtime_error("Raft snapshot boundary disagrees with metadata: " + SnapshotFilePath);
            if (SnapshotGenerationReference) {
                const auto& reference = *SnapshotGenerationReference;
                if (loadedSnapshot.DataSize() == 0 && reference.DataBytes > 0) {
                    if (!SnapshotGenerationResolver)
                        throw std::runtime_error(
                            "Disk snapshot payload is external; a generation resolver is required");
                    auto source = SnapshotGenerationResolver(reference);
                    if (!source)
                        throw std::runtime_error("Cannot resolve disk application snapshot generation");
                    loadedSnapshot.DataSource = std::move(source);
                }
                ValidateApplicationSnapshotGenerationReference(reference, loadedSnapshot);
            }
            Snapshot = std::make_shared<const TSnapshot>(std::move(loadedSnapshot));
        } else if (SnapshotTerm) {
            throw std::runtime_error("Raft snapshot term has no snapshot boundary: " + StatePath);
        } else {
            SnapshotFilePath.clear();
        }
    }
    if (SnapshotGenerationReference && !Snapshot)
        throw std::runtime_error("Application snapshot generation has no Raft snapshot");
    RecoveredStore = true;
    if (!CurrentTerm) throw std::runtime_error("Invalid Raft metadata term: " + StatePath);

    Index.seekg(0, std::ios::end);
    const auto indexSize = Index.tellg();
    const auto retainedCount = LastLogIndex - SnapshotIndex;
    if (indexSize < 0 || retainedCount > uint64_t(indexSize) / IndexRecordSize()) {
        throw std::runtime_error("Truncated Raft index: " + IndexPath);
    }
    // Validate the entire selected prefix, not only its last entry. Trailing
    // bytes can be left by logical truncation and are deliberately ignored.
    LastLogTerm = SnapshotTerm;
    uint64_t expectedOffset = retainedCount ? ReadOffset(IndexBaseIndex) : 0;
    for (uint64_t i = IndexBaseIndex; i <= LastLogIndex; ++i) {
        const auto offset = ReadOffset(i);
        if (offset != expectedOffset) {
            throw std::runtime_error("Invalid Raft log offset: " + IndexPath);
        }
        auto entry = Get(i);
        if (entry->Term < LastLogTerm) {
            throw std::runtime_error("Decreasing Raft log terms: " + EntriesPath);
        }
        expectedOffset += entry->Len + (ChecksummedRecords ? sizeof(uint32_t) : 0);
        LastLogTerm = entry->Term;
        RecordTerm(i, entry->Term);
    }
    ValidateStoredVoteMembershipHistory();
    PublishedLastIndex = LastLogIndex;
    Recovering = false;
    if (ReclaimUnselectedGenerationsOnRecovery) {
        ReclaimUncommittedGeneration();
        if (EntriesGeneration && EntriesGeneration == IndexGeneration)
            ReclaimPreviousGeneration(EntriesGeneration - 1, IndexGeneration - 1);
    }
}

std::string TDiskState::GenerationPath(uint64_t generation) const {
    return IndexBasePath + ".g" + std::to_string(generation);
}

std::string TDiskState::EntryGenerationPath(uint64_t generation) const {
    return EntriesBasePath + ".g" + std::to_string(generation);
}

std::string TDiskState::SnapshotPath(uint64_t generation) const {
    return StatePath + ".snapshot.g" + std::to_string(generation);
}

std::fstream TDiskState::Open(const std::string& name, bool create)
{
#ifdef _WIN32
    const auto attributes = GetFileAttributesA(name.c_str());
    bool missing = false;
    if (attributes == INVALID_FILE_ATTRIBUTES) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) missing = true;
        else throw std::runtime_error("Cannot inspect Raft storage path: " + name);
    } else if (attributes & FILE_ATTRIBUTE_REPARSE_POINT) {
        throw std::runtime_error("Raft storage path cannot be a reparse point: " + name);
    } else if (attributes & FILE_ATTRIBUTE_DIRECTORY) {
        throw std::runtime_error("Raft storage path must be a regular file: " + name);
    }
#else
    std::error_code statusError;
    const auto status = std::filesystem::symlink_status(name, statusError);
    if (statusError && statusError != std::errc::no_such_file_or_directory)
        throw std::runtime_error("Cannot inspect Raft storage path: " + name);
    const bool missing = status.type() == std::filesystem::file_type::not_found ||
        status.type() == std::filesystem::file_type::none ||
        statusError == std::errc::no_such_file_or_directory;
    if (!missing && std::filesystem::is_symlink(status))
        throw std::runtime_error("Raft storage path cannot be a symlink: " + name);
    if (!missing && !std::filesystem::is_regular_file(status))
        throw std::runtime_error("Raft storage path must be a regular file: " + name);
#endif
    if (create) {
        if (!missing) throw std::runtime_error("Raft storage file already exists: " + name);
        TSafeTempFile file;
        if (!file.Open(name) || !file.SyncAndClose())
            throw std::runtime_error("Cannot safely create file: " + name);
    } else if (missing) {
        throw std::runtime_error("Cannot open file: " + name);
    }
    std::fstream file(name, std::ios::in | std::ios::out | std::ios::binary);
    // An open failure must never fall back to truncating an existing file.
    if (!file) throw std::runtime_error("Cannot open file: " + name);
    return file;
}

[[noreturn]] void TDiskState::Fail(const char* message) const
{
    if (Recovering) throw std::runtime_error(message);
    // The network layer catches ordinary exceptions and keeps the node alive.
    // Continuing after a live storage failure could acknowledge unpersisted
    // votes or logs. Fail-stop instead; startup validation remains catchable.
    std::cerr << "Fatal Raft storage error: " << message << '\n';
    std::terminate();
}

TMessageHolder<TMessage> TDiskState::Read() const
{
    const auto start = Entries.tellg();
    Entries.seekg(0, std::ios::end);
    const auto end = Entries.tellg();
    if (start < 0 || end < start || end - start < std::streamoff(sizeof(TLogEntry))) {
        Fail("Truncated Raft log entry");
    }
    Entries.seekg(start);
    uint32_t type, len;
    if (!Entries.read(reinterpret_cast<char*>(&type), sizeof(type)) ||
        !Entries.read(reinterpret_cast<char*>(&len), sizeof(len)) ||
        type != uint32_t(EMessageType::LOG_ENTRY) || len < sizeof(TLogEntry) ||
        uint64_t(len) + (ChecksummedRecords ? sizeof(uint32_t) : 0) > uint64_t(end - start)) {
        Fail("Invalid Raft log entry header");
    }
    // Bound the allocation and subtraction by the validated file extent.
    auto message = NewHoldedMessage<TMessage>(type, len);
    if (!Entries.read(reinterpret_cast<char*>(message->Value), len - sizeof(TMessage))) {
        Fail("Cannot read Raft log entry");
    }
    if (ChecksummedRecords) {
        char checksumBytes[sizeof(uint32_t)];
        if (!Entries.read(checksumBytes, sizeof(checksumBytes))) Fail("Cannot read Raft log checksum");
        NSnapshotCodec::TReader reader{std::string_view(checksumBytes, sizeof(checksumBytes))};
        const auto expected = static_cast<uint32_t>(reader.Take(4));
        const auto actual = NSnapshotCodec::Checksum(std::string_view(
            reinterpret_cast<const char*>(message.Mes), len));
        if (actual != expected) Fail("Raft log entry checksum mismatch");
    }
    const auto term = message.Cast<TLogEntry>()->Term;
    if (!term || term > CurrentTerm) {
        Fail("Raft log term outside current term range");
    }
    return message;
}

void TDiskState::Write(TMessageHolder<TMessage> message)
{
    if (!message.HasValidExtent()) Fail("Invalid Raft log entry buffer");
    if (!Entries.write(reinterpret_cast<const char*>(message.Mes), message->Len)) {
        Fail("Cannot write Raft log entry");
    }
    if (ChecksummedRecords) {
        const auto checksum = NSnapshotCodec::Checksum(std::string_view(
            reinterpret_cast<const char*>(message.Mes), message->Len));
        std::string encoded;
        NSnapshotCodec::Put(encoded, checksum, sizeof(uint32_t));
        if (!Entries.write(encoded.data(), encoded.size())) Fail("Cannot write Raft log checksum");
    }
}

uint64_t TDiskState::ReadOffset(uint64_t index) const {
    if (index < IndexBaseIndex || index > LastLogIndex ||
        index - IndexBaseIndex > uint64_t(INT64_MAX) / IndexRecordSize())
        Fail("Raft index position overflow");
    const auto position = std::streamoff((index - IndexBaseIndex) * IndexRecordSize());
    Index.seekg(position);
    std::array<char, sizeof(uint64_t)> offsetBytes{};
    if (!Index.read(offsetBytes.data(), offsetBytes.size())) Fail("Cannot read Raft log index");
    uint64_t offset;
    memcpy(&offset, offsetBytes.data(), sizeof(offset));
    if (ChecksummedRecords) {
        char checksumBytes[sizeof(uint32_t)];
        if (!Index.read(checksumBytes, sizeof(checksumBytes))) Fail("Cannot read Raft index checksum");
        NSnapshotCodec::TReader reader{std::string_view(checksumBytes, sizeof(checksumBytes))};
        const auto expected = static_cast<uint32_t>(reader.Take(4));
        if (NSnapshotCodec::Checksum(std::string_view(offsetBytes.data(), offsetBytes.size())) != expected)
            Fail("Raft index checksum mismatch");
    }
    return offset;
}

void TDiskState::WriteOffset(uint64_t index, uint64_t offset) {
    if (index < SnapshotIndex || index - SnapshotIndex > uint64_t(INT64_MAX) / IndexRecordSize())
        Fail("Raft index position overflow");
    const auto position = std::streamoff((index - SnapshotIndex) * IndexRecordSize());
    Index.seekp(position);
    std::array<char, sizeof(uint64_t)> offsetBytes{};
    memcpy(offsetBytes.data(), &offset, sizeof(offset));
    if (!Index.write(offsetBytes.data(), offsetBytes.size())) Fail("Cannot write Raft log index");
    if (ChecksummedRecords) {
        std::string checksum;
        NSnapshotCodec::Put(checksum,
            NSnapshotCodec::Checksum(std::string_view(offsetBytes.data(), offsetBytes.size())), sizeof(uint32_t));
        if (!Index.write(checksum.data(), checksum.size())) Fail("Cannot write Raft index checksum");
    }
}

void TDiskState::RemoveLast()
{
    if (LastLogIndex > SnapshotIndex) {
        if (LastLogIndex <= CommitIndex)
            throw std::logic_error("Cannot remove a committed log entry");
        const auto previousTerm = LastLogIndex - 1 == SnapshotIndex
            ? SnapshotTerm : Get(LastLogIndex - 1)->Term;
        --LastLogIndex;
        LastLogTerm = previousTerm;
        Commit();
    }
}

void TDiskState::Append(TMessageHolder<TLogEntry> entry)
{
    std::vector<TMessageHolder<TLogEntry>> entries;
    entries.push_back(std::move(entry));
    AppendBatchAndCommit(entries, CommitIndex);
}

void TDiskState::AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries)
{
    AppendBatchAndCommit(entries, CommitIndex);
}

void TDiskState::AppendBatchAndCommit(
        const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex)
{
    if (LastLogIndex > uint64_t(INT64_MAX) ||
        entries.size() > uint64_t(INT64_MAX) - LastLogIndex)
        throw std::overflow_error("Raft log index exhausted");
    const auto newLastLogIndex = LastLogIndex + entries.size();
    const auto commitFloor = std::max(CommitIndex, SnapshotIndex);
    if (commitIndex < commitFloor || commitIndex > newLastLogIndex)
        throw std::logic_error("Invalid batched Raft commit boundary");

    if (entries.empty() && commitIndex == CommitIndex) return;
    WriteEntries(entries);
    CommitIndex = commitIndex;
    Commit();
}

void TDiskState::AppendDeferred(TMessageHolder<TLogEntry> entry)
{
    std::vector<TMessageHolder<TLogEntry>> entries;
    entries.push_back(std::move(entry));
    WriteEntries(entries);
}

void TDiskState::Flush()
{
    if (DurableIndex() < LastLogIndex) Commit();
}

void TDiskState::WriteEntries(const std::vector<TMessageHolder<TLogEntry>>& entries)
{
    if (LastLogIndex > uint64_t(INT64_MAX) ||
        entries.size() > uint64_t(INT64_MAX) - LastLogIndex)
        throw std::overflow_error("Raft log index exhausted");
    auto previousTerm = LastLogTerm;
    for (const auto& entry : entries) {
        if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
            entry->Len < sizeof(TLogEntry))
            throw std::invalid_argument("Invalid Raft log entry");
        if (!entry->Term || entry->Term < previousTerm || entry->Term > CurrentTerm)
            throw std::invalid_argument("Raft log entry term outside current log range");
        previousTerm = entry->Term;
    }
    uint64_t offset = 0;
    if (!entries.empty()) {
        if (LastLogIndex > SnapshotIndex && Get(LastLogIndex)) {
            const auto end = Entries.tellg();
            if (end < 0) Fail("Cannot determine Raft log end");
            offset = uint64_t(end);
        } else {
            Entries.seekg(0, std::ios::end);
            const auto end = Entries.tellg();
            if (end < 0) Fail("Cannot determine Raft log end");
            offset = uint64_t(end);
        }

        auto index = LastLogIndex;
        for (const auto& entry : entries) {
            const auto recordBytes = uint64_t(entry->Len) +
                (ChecksummedRecords ? sizeof(uint32_t) : 0);
            if (offset > uint64_t(INT64_MAX) - recordBytes)
                throw std::overflow_error("Raft log file size exhausted");
            Entries.seekp(std::streamoff(offset));
            Write(entry);
            WriteOffset(index, offset);
            const auto end = Entries.tellp();
            if (end < 0) Fail("Cannot determine Raft log end");
            offset = uint64_t(end);
            ++index;
        }
    }

    for (const auto& entry : entries) RecordTerm(++LastLogIndex, entry->Term);
    LastLogTerm = previousTerm;
}

void TDiskState::ReplaceSuffixAndAppendBatch(uint64_t firstIndex,
        const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex)
{
    if (LastLogIndex > uint64_t(INT64_MAX))
        throw std::overflow_error("Raft log index exhausted");
    const auto commitFloor = std::max(CommitIndex, SnapshotIndex);
    if (firstIndex <= commitFloor || firstIndex > LastLogIndex + 1)
        throw std::logic_error("Invalid Raft suffix replacement boundary");
    const auto retainedLastIndex = firstIndex - 1;
    if (entries.size() > uint64_t(INT64_MAX) - retainedLastIndex)
        throw std::overflow_error("Raft log index exhausted");
    const auto newLastLogIndex = retainedLastIndex + entries.size();
    if (commitIndex < commitFloor || commitIndex > newLastLogIndex)
        throw std::logic_error("Invalid Raft suffix replacement commit boundary");
    // An ordinary replicated append starts at the log end and removes nothing,
    // so it does not need a replacement generation of the whole log.
    if (firstIndex == LastLogIndex + 1) {
        AppendBatchAndCommit(entries, commitIndex);
        return;
    }
    if (EntriesGeneration && EntriesGeneration != IndexGeneration)
        throw std::logic_error("Inconsistent Raft log generations");
    const auto currentGeneration = std::max(EntriesGeneration, IndexGeneration);
    if (currentGeneration == UINT64_MAX)
        throw std::overflow_error("Disk log generation exhausted");

    uint64_t previousTerm = SnapshotTerm;
    if (retainedLastIndex > SnapshotIndex) {
        auto retained = Get(static_cast<int64_t>(retainedLastIndex));
        if (!retained) Fail("Missing retained entry before Raft suffix replacement");
        previousTerm = retained->Term;
    }
    for (const auto& entry : entries) {
        if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
            entry->Len < sizeof(TLogEntry))
            throw std::invalid_argument("Invalid Raft log entry");
        if (!entry->Term || entry->Term < previousTerm || entry->Term > CurrentTerm)
            throw std::invalid_argument("Raft log entry term outside current log range");
        previousTerm = entry->Term;
    }

    const auto previousEntriesGeneration = EntriesGeneration;
    const auto previousIndexGeneration = IndexGeneration;
    const auto nextGeneration = currentGeneration + 1;
    const auto nextEntriesPath = EntryGenerationPath(nextGeneration);
    const auto nextIndexPath = GenerationPath(nextGeneration);
    uint64_t nextLastTerm = SnapshotTerm;
    const auto retainedCount = WriteCompactedLogGeneration(nextEntriesPath, nextIndexPath,
        SnapshotIndex + 1, retainedLastIndex, nextLastTerm, entries);
    const auto nextSnapshotPath = SnapshotPath(nextGeneration);
    if (Snapshot) {
        WriteSnapshotGenerationFile(nextSnapshotPath, *Snapshot);
        if (CommitHook) CommitHook(ECommitStage::SnapshotImagePublished);
    }

    Entries.close();
    if (Entries.fail()) Fail("Cannot close previous Raft log file");
    Index.close();
    if (Index.fail()) Fail("Cannot close previous Raft log index");
    EntriesGeneration = nextGeneration;
    EntriesPath = nextEntriesPath;
    try { Entries = Open(EntriesPath, false); }
    catch (...) { Fail("Cannot open replacement Raft log generation"); }
    IndexGeneration = nextGeneration;
    IndexBaseIndex = SnapshotIndex + 1;
    IndexPath = nextIndexPath;
    try { Index = Open(IndexPath, false); }
    catch (...) { Fail("Cannot open replacement Raft log index"); }
    SnapshotFilePath = Snapshot ? nextSnapshotPath : std::string{};
    LastLogIndex = SnapshotIndex + retainedCount;
    if (LastLogIndex != newLastLogIndex)
        Fail("Replacement Raft log generation has an invalid length");
    LastLogTerm = nextLastTerm;
    // Retained entries keep their terms; only the new suffix changes.
    auto appendedIndex = retainedLastIndex;
    for (const auto& entry : entries) RecordTerm(++appendedIndex, entry->Term);
    CommitIndex = commitIndex;
    Commit();
    ReclaimPreviousGeneration(previousEntriesGeneration, previousIndexGeneration);
}

void TDiskState::RecordTerm(uint64_t index, uint64_t term)
{
    while (!TermRuns.empty() && TermRuns.back().first >= index) TermRuns.pop_back();
    if (TermRuns.empty() || TermRuns.back().second != term) TermRuns.emplace_back(index, term);
}

uint64_t TDiskState::RetainedLogTerm(int64_t index) const
{
    if (index > LastLogIndex || index < 1 || uint64_t(index) <= SnapshotIndex) return 0;
    const auto after = std::upper_bound(TermRuns.begin(), TermRuns.end(), uint64_t(index),
        [](uint64_t wanted, const auto& run) { return wanted < run.first; });
    if (after == TermRuns.begin()) Fail("Missing Raft log term");
    return std::prev(after)->second;
}

TMessageHolder<TLogEntry> TDiskState::Get(int64_t index) const
{
    if (index > LastLogIndex || index < 1 || uint64_t(index) <= SnapshotIndex) return {};
    const auto offset = ReadOffset(uint64_t(index));
    Entries.seekg(0, std::ios::end);
    const auto end = Entries.tellg();
    if (end < 0 || offset > uint64_t(end)) {
        Fail("Raft log offset outside file");
    }
    Entries.seekg(offset);
    return Read().Cast<TLogEntry>();
}

void TDiskState::InstallSnapshot(const TSnapshot& snapshot) {
    InstallSnapshotImpl(snapshot, false);
}

void TDiskState::InstallRaftSnapshot(const TSnapshot& snapshot,
        const TRaftInstallSnapshotPermit&) {
    InstallSnapshotImpl(snapshot, true);
}

void TDiskState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit&) {
    InstallSnapshotImpl(std::move(snapshot));
}

void TDiskState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation) {
    if (!snapshot) throw std::invalid_argument("Missing Raft snapshot");
    if (generation && !permit.VerifiedGeneration(*generation, *snapshot))
        ValidateApplicationSnapshotGenerationReference(*generation, *snapshot);
    ValidateSnapshot(*snapshot);
    InstallValidatedSnapshot(std::move(snapshot), false, std::move(generation));
}

void TDiskState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    if (!snapshot) throw std::invalid_argument("Missing Raft snapshot");
    if (generation && !permit.VerifiedGeneration(*generation, *snapshot))
        ValidateApplicationSnapshotGenerationReference(*generation, *snapshot);
    if (certificate) ValidateSnapshotCompactionCertificate(*certificate, snapshot->Index, snapshot->Term);
    ValidateSnapshot(*snapshot);
    InstallValidatedSnapshot(std::move(snapshot), false, std::move(generation), std::move(certificate));
}

void TDiskState::InstallSnapshotImpl(const TSnapshot& snapshot, bool configurationHistoryValidated) {
    ValidateSnapshot(snapshot);
    TSnapshot image = snapshot;
    if (!configurationHistoryValidated) PreserveStableSnapshotIdentity(Snapshot.get(), image);
    ValidateSnapshot(image);
    InstallValidatedSnapshot(std::make_shared<const TSnapshot>(std::move(image)));
}

void TDiskState::InstallSnapshotImpl(std::shared_ptr<const TSnapshot> snapshot) {
    if (!snapshot) throw std::invalid_argument("Missing Raft snapshot");
    ValidateSnapshot(*snapshot);
    InstallValidatedSnapshot(std::move(snapshot));
}

void TDiskState::InstallValidatedSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        bool allowSameBoundary,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    if (!SnapshotCompatibleWithVoterBinding(*snapshot, Voters))
        throw std::invalid_argument("Snapshot is incompatible with the persisted voter binding");
    const bool sameBoundary = allowSameBoundary && snapshot->Index == SnapshotIndex &&
        snapshot->Term == SnapshotTerm;
    // Both callers with a generation validated it against this snapshot.
    if ((!sameBoundary && snapshot->Index <= SnapshotIndex) || snapshot->Term < SnapshotTerm ||
        snapshot->Term > CurrentTerm)
        throw std::invalid_argument("Obsolete or future disk snapshot");
    if (snapshot->Index <= CommitIndex &&
        (snapshot->Index > LastLogIndex || LogTerm(snapshot->Index) != snapshot->Term))
        throw std::invalid_argument("Snapshot would discard committed log entries");

    const bool retainSuffix = snapshot->Index <= LastLogIndex &&
        LogTerm(snapshot->Index) == snapshot->Term;
    if (IndexGeneration == UINT64_MAX) throw std::overflow_error("Disk snapshot generation exhausted");
    const auto previousEntriesGeneration = EntriesGeneration;
    const auto previousIndexGeneration = IndexGeneration;
    const auto nextGeneration = IndexGeneration + 1;
    uint64_t nextLastTerm = snapshot->Term;
    const auto nextEntriesPath = EntryGenerationPath(nextGeneration);
    const auto nextIndexPath = GenerationPath(nextGeneration);
    const auto nextLastIndex = retainSuffix ? LastLogIndex : snapshot->Index;
    std::optional<TSnapshot> metadataOnlySnapshot;
    const TSnapshot* snapshotToPersist = snapshot.get();
    if (SnapshotGenerationResolver && generation && generation->DataBytes > 0) {
        auto source = SnapshotGenerationResolver(*generation);
        if (!source)
            throw std::runtime_error("Cannot resolve application snapshot generation before disk publication");
        auto resolvedSnapshot = SnapshotMetadataOnly(*snapshot);
        resolvedSnapshot.DataSource = std::move(source);
        ValidateApplicationSnapshotGenerationReference(*generation, resolvedSnapshot);
        metadataOnlySnapshot.emplace(SnapshotMetadataOnly(*snapshot));
        snapshotToPersist = &*metadataOnlySnapshot;
    }
    const auto suffixCount = WriteCompactedLogGeneration(nextEntriesPath, nextIndexPath,
        snapshot->Index + 1, nextLastIndex, nextLastTerm);
    const auto nextSnapshotPath = SnapshotPath(nextGeneration);
    WriteSnapshotGenerationFile(nextSnapshotPath, *snapshotToPersist);
    if (CommitHook) CommitHook(ECommitStage::SnapshotImagePublished);

    Entries.close();
    if (Entries.fail()) Fail("Cannot close previous Raft log file");
    Index.close();
    if (Index.fail()) Fail("Cannot close previous Raft log index");
    EntriesGeneration = nextGeneration;
    EntriesPath = nextEntriesPath;
    try { Entries = Open(EntriesPath, false); }
    catch (...) { Fail("Cannot open new Raft log generation"); }
    IndexGeneration = nextGeneration;
    IndexBaseIndex = snapshot->Index + 1;
    IndexPath = nextIndexPath;
    try { Index = Open(IndexPath, false); }
    catch (...) { Fail("Cannot open new Raft log index"); }
    SnapshotFilePath = nextSnapshotPath;
    Snapshot = std::move(snapshot);
    if (!sameBoundary || generation) SnapshotGenerationReference = std::move(generation);
    if (!sameBoundary || certificate) SnapshotCertificate = std::move(certificate);
    SnapshotIndex = Snapshot->Index;
    SnapshotTerm = Snapshot->Term;
    LastLogIndex = SnapshotIndex + suffixCount;
    LastLogTerm = nextLastTerm;
    CommitIndex = std::max(CommitIndex, SnapshotIndex);
    Commit();
    // Metadata now selects the complete replacement. Reclaiming prior files
    // before this commit would make a crash lose the only selected log image.
    ReclaimPreviousGeneration(previousEntriesGeneration, previousIndexGeneration);
}

void TDiskState::WriteSnapshotGenerationFile(const std::string& path, const TSnapshot& snapshot) {
    const auto encoding = PrepareSnapshotEncoding(snapshot);
    const auto totalBytes = SnapshotEncodingSize(*encoding);
    const auto tempPath = path + ".tmp";
    TSafeTempFile output;
    if (!output.Open(tempPath)) Fail("Cannot create Raft snapshot generation file");
    std::array<char, 64 * 1024> buffer{};
    for (uint64_t offset = 0; offset < totalBytes;) {
        const auto length = std::min<uint64_t>(buffer.size(), totalBytes - offset);
        CopySnapshotEncodingRange(snapshot, *encoding, offset, buffer.data(), size_t(length));
        if (!output.Write(buffer.data(), size_t(length)))
            Fail("Cannot write Raft snapshot generation file");
        offset += length;
    }
    if (!output.SyncAndClose() || !ReplaceFile(tempPath, path) || !SyncDirectory(path))
        Fail("Cannot publish Raft snapshot generation file");
}

uint64_t TDiskState::WriteCompactedLogGeneration(const std::string& entriesPath,
        const std::string& indexPath, uint64_t firstIndex, uint64_t lastIndex, uint64_t& lastTerm,
        const std::vector<TMessageHolder<TLogEntry>>& appended) {
    const auto entriesTempPath = entriesPath + ".tmp";
    const auto indexTempPath = indexPath + ".tmp";
    TSafeTempFile entriesOutput;
    TSafeTempFile indexOutput;
    if (!entriesOutput.Open(entriesTempPath) || !indexOutput.Open(indexTempPath))
        Fail("Cannot create compacted Raft log generation");

    uint64_t count = 0;
    uint64_t offset = 0;
    auto writeEntry = [&](const auto& entry) {
        const auto checksumBytes = ChecksummedRecords ? sizeof(uint32_t) : 0;
        if (offset > uint64_t(INT64_MAX) - entry->Len - checksumBytes)
            Fail("Replacement Raft log exceeds supported file size");
        if (!entriesOutput.Write(reinterpret_cast<const char*>(entry.Mes), entry->Len))
            Fail("Cannot write replacement Raft log entry");
        if (ChecksummedRecords) {
            std::string checksum;
            NSnapshotCodec::Put(checksum, NSnapshotCodec::Checksum(std::string_view(
                reinterpret_cast<const char*>(entry.Mes), entry->Len)), sizeof(uint32_t));
            if (!entriesOutput.Write(checksum.data(), checksum.size()))
                Fail("Cannot write replacement Raft log checksum");
        }

        std::array<char, sizeof(offset)> offsetBytes{};
        memcpy(offsetBytes.data(), &offset, sizeof(offset));
        if (!indexOutput.Write(offsetBytes.data(), offsetBytes.size()))
            Fail("Cannot write replacement Raft log index");
        if (ChecksummedRecords) {
            std::string checksum;
            NSnapshotCodec::Put(checksum,
                NSnapshotCodec::Checksum(std::string_view(offsetBytes.data(), offsetBytes.size())), sizeof(uint32_t));
            if (!indexOutput.Write(checksum.data(), checksum.size()))
                Fail("Cannot write replacement Raft index checksum");
        }
        offset += entry->Len + checksumBytes;
        ++count;
        lastTerm = entry->Term;
    };
    for (uint64_t index = firstIndex; index <= lastIndex; ++index) {
        auto entry = Get(index);
        if (!entry) Fail("Missing retained entry while replacing Raft log suffix");
        writeEntry(entry);
    }
    for (const auto& entry : appended) writeEntry(entry);

    if (!entriesOutput.SyncAndClose() || !indexOutput.SyncAndClose() ||
        !ReplaceFile(entriesTempPath, entriesPath) || !SyncDirectory(entriesPath))
        Fail("Cannot publish compacted Raft entries generation");
    if (CommitHook) CommitHook(ECommitStage::EntriesPublished);
    if (!ReplaceFile(indexTempPath, indexPath) || !SyncDirectory(indexPath))
        Fail("Cannot publish compacted Raft index generation");
    if (CommitHook) CommitHook(ECommitStage::SnapshotIndexPublished);
    return count;
}

void TDiskState::ReclaimPreviousGeneration(uint64_t previousEntriesGeneration,
        uint64_t previousIndexGeneration) {
    bool changed = false;
    std::error_code ignored;
    if (previousEntriesGeneration) {
        changed |= std::filesystem::remove(EntryGenerationPath(previousEntriesGeneration), ignored);
        ignored.clear();
    } else {
        changed |= TruncateAndSyncRegularFileNoFollow(EntriesBasePath);
    }
    if (previousIndexGeneration) {
        changed |= std::filesystem::remove(GenerationPath(previousIndexGeneration), ignored);
        ignored.clear();
        changed |= std::filesystem::remove(SnapshotPath(previousIndexGeneration), ignored);
    } else {
        changed |= TruncateAndSyncRegularFileNoFollow(IndexBasePath);
    }
    if (changed) (void)SyncDirectory(StatePath);
}

void TDiskState::ReclaimUncommittedGeneration() {
    bool changed = false;
    std::error_code ignored;
    auto remove = [&](const std::string& path) {
        ignored.clear();
        changed |= std::filesystem::remove(path, ignored);
    };
    if (IndexGeneration != UINT64_MAX) {
        const auto uncommitted = IndexGeneration + 1;
        const auto entries = EntryGenerationPath(uncommitted);
        const auto index = GenerationPath(uncommitted);
        const auto snapshot = SnapshotPath(uncommitted);
        remove(entries);
        remove(entries + ".tmp");
        remove(index);
        remove(index + ".tmp");
        remove(snapshot);
        remove(snapshot + ".tmp");
    }
    // A crash after syncing the candidate metadata but before its rename leaves
    // this file behind. The selected metadata remains authoritative on restart.
    remove(StatePath + ".tmp");
    if (changed) (void)SyncDirectory(StatePath);
}

void TDiskState::Commit()
{
    // Persist log payload and indexes before atomically publishing the metadata
    // that makes those entries visible during recovery.
    Entries.flush();
    Index.flush();
    if (!Entries || !Index) Fail("Cannot flush Raft log");
    if (!SyncFile(EntriesPath) || !SyncFile(IndexPath)) Fail("Cannot sync Raft log");
    if (CommitHook) CommitHook(ECommitStage::LogFilesSynced);

    if (State.is_open()) {
        State.close();
        if (State.fail()) Fail("Cannot close Raft metadata");
    }
    auto metadata = EncodeDiskMetadata(LastLogIndex, CurrentTerm, VotedFor,
        CommitIndex, Voters, CommitIndexTrusted, ChecksummedRecords,
        EntriesGeneration, IndexGeneration, IndexBaseIndex, SnapshotIndex, SnapshotTerm,
        SnapshotGenerationReference, SnapshotCertificate);

    // The backend requires one process per node, as before. Reusing one
    // same-directory temporary file also makes interrupted writes recoverable
    // without accumulating orphaned temp files across restarts.
    const auto tempPath = StatePath + ".tmp";
    if (!WriteAndSyncFile(tempPath, metadata.data(), metadata.size()))
        Fail("Cannot write and sync Raft metadata");
    if (CommitHook) CommitHook(ECommitStage::MetadataFileSynced);
    if (!ReplaceFile(tempPath, StatePath)) Fail("Cannot atomically publish Raft metadata");
    if (CommitHook) CommitHook(ECommitStage::MetadataRenamed);
    if (!SyncDirectory(StatePath)) Fail("Cannot sync Raft metadata directory");
    PublishedLastIndex = LastLogIndex;
    if (CommitHook) CommitHook(ECommitStage::DirectorySynced);
}

bool TDiskState::HasUnboundRecoveredState() const {
    const bool emptyBootstrap = CurrentTerm == 1 && !VotedFor && !LastLogIndex && !CommitIndex;
    return RecoveredStore && Voters.empty() && !emptyBootstrap;
}

std::vector<uint32_t> TDiskState::GetBoundVoters() const { return Voters; }

namespace {
TConfigurationHistory TrustedDiskSnapshotHistory(const TSnapshot& snapshot,
        const std::vector<uint32_t>& voters) {
    if (!snapshot.HasConfigurationMetadata()) {
        if (snapshot.Voters != voters)
            throw std::invalid_argument("Legacy snapshot does not match the trusted voter baseline");
        return TConfigurationHistory::Stable(voters, 0, 0, snapshot.Index, snapshot.Term);
    }

    auto history = snapshot.IsJoint()
        ? TConfigurationHistory::FromJointSnapshot(snapshot)
        : TConfigurationHistory::FromStableSnapshot(snapshot);
    const auto& transitions = history.ConfigurationTransitions();
    if (transitions.empty() || transitions.front().PreviousConfigurationIndex != 0 ||
        transitions.front().PreviousConfigurationTerm != 0 || transitions.front().OldVoters != voters)
        throw std::invalid_argument("Snapshot membership history is not anchored to the trusted original voter set");
    return history;
}

TConfigurationHistory StoredDiskSnapshotHistory(const TSnapshot& snapshot,
        const std::vector<uint32_t>& voters) {
    if (!snapshot.HasConfigurationMetadata()) {
        if (snapshot.Voters != voters)
            throw std::invalid_argument("Legacy snapshot does not match the stored voter binding");
        return TConfigurationHistory::Stable(voters, 0, 0, snapshot.Index, snapshot.Term);
    }
    return snapshot.IsJoint()
        ? TConfigurationHistory::FromJointSnapshot(snapshot)
        : TConfigurationHistory::FromStableSnapshot(snapshot);
}

void AddDiskSnapshotVoters(const TConfigurationHistory& history, std::vector<uint32_t>& voters) {
    for (const auto& transition : history.ConfigurationTransitions()) {
        voters.insert(voters.end(), transition.OldVoters.begin(), transition.OldVoters.end());
        voters.insert(voters.end(), transition.NewVoters.begin(), transition.NewVoters.end());
    }
    voters.insert(voters.end(), history.OldVoters().begin(), history.OldVoters().end());
    voters.insert(voters.end(), history.NewVoters().begin(), history.NewVoters().end());
}
}

void TDiskState::BindVoters(const std::vector<uint32_t>& voters) {
    ValidateVoterBinding(*this, Voters, voters);
    if (Voters == voters) return;
    const bool pristine = CurrentTerm == 1 && !VotedFor && !LastLogIndex && !CommitIndex;
    if (RecoveredStore && Voters.empty()) {
        if (!pristine)
            throw std::logic_error("Recovered unbound state requires a trusted baseline before binding voters");
        CommitIndexTrusted = true; // The empty legacy store has no unknown commit history.
    }
    Voters = voters;
    Commit();
}

void TDiskState::CheckTrustedLegacyVoterBaseline(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) const {
    ValidateFixedVoters(voters);
    if (RaftStarted)
        throw std::invalid_argument("Trusted legacy voter migration must happen before Raft startup");
    if (!Voters.empty()) {
        if (Voters == voters && CommitIndex == commitIndex && CommitIndexTrusted) return;
        throw std::invalid_argument("Disk-state voter binding already exists");
    }
    if (!RecoveredStore)
        throw std::invalid_argument("Trusted legacy baseline is only for recovered state");
    if (SnapshotIndex || SnapshotTerm)
        throw std::invalid_argument("Legacy disk state cannot validate compacted voter history");
    if (commitIndex > LastLogIndex)
        throw std::invalid_argument("Trusted commit boundary exceeds the retained log");
    if (CommitIndexTrusted && CommitIndex != commitIndex)
        throw std::invalid_argument("Trusted commit boundary differs from persisted metadata");
    if (VotedFor && !std::binary_search(voters.begin(), voters.end(), VotedFor))
        throw std::invalid_argument("Stored vote is outside the trusted voter baseline");
    for (uint64_t index = 1; index <= LastLogIndex; ++index) {
        auto entry = Get(index);
        if (!entry) throw std::invalid_argument("Missing legacy log entry");
        if (entry->Flags & TLogEntry::EConfiguration)
            throw std::invalid_argument("Legacy disk voter binding requires a log without configuration entries");
        if (entry->Flags == TLogEntry::EIdempotent)
            (void)DecodeIdempotentLogEntry(entry);
        else if (entry->Flags == TLogEntry::EIdempotencyControl)
            (void)DecodeIdempotencyControlLogEntry(entry);
        else if (entry->Flags == TLogEntry::ECompactionCertificate)
            (void)DecodeCompactionCertificateLogEntry(entry);
        else if (entry->Flags == TLogEntry::EMembershipTarget)
            (void)DecodeMembershipTargetLogEntry(entry);
        else if (entry->Flags != TLogEntry::ENone && entry->Flags != TLogEntry::EStub)
            throw std::invalid_argument("Legacy disk log contains unsupported entry flags");
    }
}

bool TDiskState::CanBindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, std::string* reason) const {
    if (reason) reason->clear();
    try {
        CheckTrustedLegacyVoterBaseline(voters, commitIndex);
        return true;
    } catch (const std::exception& error) {
        if (reason) *reason = error.what();
        return false;
    } catch (...) {
        if (reason) *reason = "Unknown trusted legacy voter baseline validation failure";
        return false;
    }
}

void TDiskState::BindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) {
    CheckTrustedLegacyVoterBaseline(voters, commitIndex);
    if (Voters == voters) return;
    Voters = voters;
    CommitIndex = commitIndex;
    CommitIndexTrusted = true;
    Commit();
}

void TDiskState::ValidateTrustedLegacyVoterBaseline(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) {
    BindVotersFromTrustedBaseline(voters, commitIndex);
}

void TDiskState::ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) const {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex, nullptr);
}

void TDiskState::ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory* trustedHistory) const {
    ValidateFixedVoters(voters);
    if (RaftStarted)
        throw std::invalid_argument("Trusted legacy history migration must happen before Raft startup");
    if (!Voters.empty())
        throw std::invalid_argument("Trusted legacy history migration requires an unbound store");
    if (!RecoveredStore)
        throw std::invalid_argument("Trusted legacy history migration is only for recovered state");
    if (!CurrentTerm || LastLogIndex > uint64_t(INT64_MAX) || SnapshotIndex > LastLogIndex ||
        commitIndex < SnapshotIndex || commitIndex > LastLogIndex || commitIndex < CommitIndex)
        throw std::invalid_argument("Invalid trusted history migration boundaries");
    if (CommitIndexTrusted && CommitIndex != commitIndex)
        throw std::invalid_argument("Trusted commit boundary differs from persisted metadata");

    auto baseline = TConfigurationHistory::Stable(voters, 0, 0, SnapshotIndex, SnapshotTerm);
    auto historicalVoters = voters;
    TSnapshot trustedBoundary;
    bool hasTrustedBoundary = false;
    if (Snapshot) {
        ValidateSnapshot(*Snapshot);
        if (Snapshot->Index != SnapshotIndex || Snapshot->Term != SnapshotTerm ||
            Snapshot->Term > CurrentTerm)
            throw std::invalid_argument("Legacy snapshot boundary mismatch");
        if (trustedHistory) {
            ValidateSnapshotAgainstTrustedConfigurationHistory(*Snapshot, voters, *trustedHistory);
            baseline = *trustedHistory;
            trustedBoundary = trustedHistory->MakeSnapshot({});
            hasTrustedBoundary = true;
        } else {
            baseline = TrustedDiskSnapshotHistory(*Snapshot, voters);
        }
        AddDiskSnapshotVoters(baseline, historicalVoters);
    } else if (SnapshotIndex || SnapshotTerm) {
        throw std::invalid_argument("Legacy compacted state is missing its snapshot");
    } else if (trustedHistory) {
        throw std::invalid_argument("External trusted history requires a compacted snapshot boundary");
    }

    auto previousTerm = SnapshotTerm;
    for (uint64_t index = SnapshotIndex + 1; index <= LastLogIndex; ++index) {
        const auto entry = Get(static_cast<int64_t>(index));
        if (!entry) throw std::invalid_argument("Missing retained legacy log entry");
        ValidateMessageTree(entry);
        if (entry->Flags == TLogEntry::EIdempotent) {
            (void)DecodeIdempotentLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EIdempotencyControl) {
            (void)DecodeIdempotencyControlLogEntry(entry);
        } else if (entry->Flags == TLogEntry::ECompactionCertificate) {
            (void)DecodeCompactionCertificateLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EMembershipTarget) {
            (void)DecodeMembershipTargetLogEntry(entry);
        } else if (entry->Flags != TLogEntry::EConfiguration && entry->Flags != TLogEntry::ENone &&
            entry->Flags != TLogEntry::EStub) {
            throw std::invalid_argument("Legacy log contains unsupported entry flags");
        }
        if (!entry->Term || entry->Term < previousTerm || entry->Term > CurrentTerm)
            throw std::invalid_argument("Invalid legacy log term sequence");
        previousTerm = entry->Term;
    }
    if (LastLogTerm != previousTerm)
        throw std::invalid_argument("Legacy log last term mismatch");

    const auto configuration = hasTrustedBoundary
        ? ScanConfigurationHistoryWithTrustedSnapshotBoundary(*this, baseline, commitIndex, trustedBoundary)
        : ScanConfigurationHistory(*this, baseline, commitIndex);
    for (const auto& transition : configuration.Committed.ConfigurationTransitions()) {
        historicalVoters.insert(historicalVoters.end(), transition.OldVoters.begin(), transition.OldVoters.end());
        historicalVoters.insert(historicalVoters.end(), transition.NewVoters.begin(), transition.NewVoters.end());
    }
    historicalVoters.insert(historicalVoters.end(), configuration.Committed.OldVoters().begin(),
        configuration.Committed.OldVoters().end());
    historicalVoters.insert(historicalVoters.end(), configuration.Committed.NewVoters().begin(),
        configuration.Committed.NewVoters().end());
    std::sort(historicalVoters.begin(), historicalVoters.end());
    historicalVoters.erase(std::unique(historicalVoters.begin(), historicalVoters.end()), historicalVoters.end());
    if (VotedFor && !std::binary_search(historicalVoters.begin(), historicalVoters.end(), VotedFor))
        throw std::invalid_argument("Stored vote is outside the validated membership history");
}

void TDiskState::ValidateStoredVoteMembershipHistory() const {
    if (!VotedFor || Voters.empty() || std::binary_search(Voters.begin(), Voters.end(), VotedFor)) return;

    // The original voter binding alone cannot validate a vote after membership
    // changes. Reconstruct committed membership before deciding whether it is
    // safe to recover this persisted vote.
    auto baseline = TConfigurationHistory::Stable(Voters, 0, 0, SnapshotIndex, SnapshotTerm);
    std::vector<uint32_t> historicalVoters = Voters;
    if (Snapshot) {
        ValidateSnapshot(*Snapshot);
        if (Snapshot->Index != SnapshotIndex || Snapshot->Term != SnapshotTerm ||
            Snapshot->Term > CurrentTerm)
            throw std::invalid_argument("Stored vote membership snapshot boundary mismatch");
        baseline = StoredDiskSnapshotHistory(*Snapshot, Voters);
        AddDiskSnapshotVoters(baseline, historicalVoters);
    } else if (SnapshotIndex || SnapshotTerm) {
        throw std::invalid_argument("Stored vote membership snapshot is missing");
    }

    const auto configuration = ScanConfigurationHistory(*this, baseline, CommitIndex);
    // The retained uncommitted suffix counts too: joint consensus lets a
    // voter that only it adds campaign, and others may have voted for it
    // (randomized simulation, seed 1757).
    for (const auto* history : {&configuration.Committed, &configuration.Latest}) {
        for (const auto& transition : history->ConfigurationTransitions()) {
            historicalVoters.insert(historicalVoters.end(), transition.OldVoters.begin(), transition.OldVoters.end());
            historicalVoters.insert(historicalVoters.end(), transition.NewVoters.begin(), transition.NewVoters.end());
        }
        historicalVoters.insert(historicalVoters.end(), history->OldVoters().begin(), history->OldVoters().end());
        historicalVoters.insert(historicalVoters.end(), history->NewVoters().begin(), history->NewVoters().end());
    }
    // Which peer the vote names is checked by TRaft, which knows the
    // configured peers: a node may vote for any up-to-date candidate, even one
    // its own log does not name (randomized simulation, seed 439).
    (void)historicalVoters;
}

bool TDiskState::CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, std::string* reason) const {
    if (reason) reason->clear();
    try {
        ValidateTrustedLegacyVoterHistory(voters, commitIndex);
        return true;
    } catch (const std::exception& error) {
        if (reason) *reason = error.what();
        return false;
    } catch (...) {
        if (reason) *reason = "Unknown trusted legacy history validation failure";
        return false;
    }
}

void TDiskState::BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex);
    Voters = voters;
    CommitIndex = commitIndex;
    CommitIndexTrusted = true;
    Commit();
}

bool TDiskState::CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory& history, std::string* reason) const {
    if (reason) reason->clear();
    try {
        ValidateTrustedLegacyVoterHistory(voters, commitIndex, &history);
        return true;
    } catch (const std::exception& error) {
        if (reason) *reason = error.what();
        return false;
    } catch (...) {
        if (reason) *reason = "Unknown trusted history migration validation failure";
        return false;
    }
}

void TDiskState::BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory& history) {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex, &history);
    auto enriched = SnapshotWithTrustedConfigurationHistory(*Snapshot, voters, history);
    Voters = voters;
    CommitIndex = commitIndex;
    CommitIndexTrusted = true;
    InstallValidatedSnapshot(std::make_shared<const TSnapshot>(std::move(enriched)), true);
}
