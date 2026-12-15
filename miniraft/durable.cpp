#include <deque>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <set>
#include <thread>
#ifdef __linux__
#include <pthread.h>
#endif
#include "durable.h"
#include "persist.h"
#include "configuration.h"
#include "idempotency.h"
#include "compaction_certificate.h"
#include "membership_target.h"
#include "snapshot_codec.h"
#include <array>
#include <climits>
#include <algorithm>
#include <filesystem>
#include <stdexcept>
#include <exception>
#include <iostream>
#include <span>
#include <cstdlib>
#ifdef __linux__
#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <system_error>
#endif

namespace {
constexpr std::array<uint8_t, 8> Magic{'M','R','F','T','D','0','0','1'};
constexpr std::array<uint8_t, 8> SnapshotMagic{'M','R','F','T','D','0','0','2'};
constexpr std::array<uint8_t, 8> ConfigurationMagic{'M','R','F','T','D','0','0','3'};
constexpr std::array<uint8_t, 8> CommitMagic{'M','R','F','T','D','0','0','4'};
constexpr std::array<uint8_t, 8> ExternalSnapshotMagic{'M','R','F','T','D','0','0','5'};
constexpr std::array<uint8_t, 8> BoundSnapshotMagic{'M','R','F','T','D','0','0','6'};
constexpr std::array<uint8_t, 8> ExternalLogMagic{'M','R','F','T','D','0','0','7'};
constexpr std::array<uint8_t, 8> ApplicationGenerationMagic{'M','R','F','T','D','0','0','8'};
// MRFTD008 plus the compaction certificate stored with the snapshot boundary.
constexpr std::array<uint8_t, 8> CompactionCertificateMagic{'M','R','F','T','D','0','0','9'};
// MRFTD009 followed by a snapshot payload record (length, CRC-32) for a
// payload kept in its own file. Written only while such a file is in use.
constexpr std::array<uint8_t, 8> PayloadFileMagic{'M','R','F','T','D','0','1','0'};
constexpr std::array<uint8_t, 8> DurableLogMagic{'M','R','F','T','L','0','0','1'};
constexpr size_t DurableLogHeaderSize = 20;
using TSnapshotDigest = std::array<uint8_t, 32>;
std::string SnapshotImageName(const std::string& stateFile, uint64_t index, uint64_t term) {
    return stateFile + ".snapshot." + std::to_string(index) + "." + std::to_string(term);
}
// The payload file adopted with a snapshot sidecar: the same identity and
// alternate suffix under ".payload.".
std::string PayloadNameFor(const std::string& stateFile, const std::string& sidecar) {
    const auto prefix = stateFile + ".snapshot.";
    if (!sidecar.starts_with(prefix)) throw std::logic_error("Invalid durable snapshot sidecar name");
    return stateFile + ".payload." + sidecar.substr(prefix.size());
}
// A snapshot replaced at an unchanged boundary takes the other of two names,
// so that the published manifest's image survives until the new manifest does.
constexpr std::string_view AlternateSuffix = ".alt";
std::string LogImageName(const std::string& stateFile, uint64_t generation) {
    return stateFile + ".log." + std::to_string(generation);
}
std::string LogTempName(const std::string& stateFile, uint64_t generation) {
    return LogImageName(stateFile, generation) + ".tmp";
}
void AppendInteger(std::string& bytes, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes.push_back(char(value >> (8 * i)));
}
std::string EncodeDurableLogRecord(const TLogEntry& entry) {
    const auto dataBytes = entry.Len - sizeof(TLogEntry);
    std::string record;
    record.reserve(20 + dataBytes);
    AppendInteger(record, entry.Term, 8);
    AppendInteger(record, entry.Flags, 8);
    AppendInteger(record, dataBytes, 4);
    record.append(entry.Data, dataBytes);
    return record;
}
uint64_t Take(std::span<const uint8_t> bytes, size_t& position, unsigned width) {
    if (position > bytes.size() || width > bytes.size() - position)
        throw std::runtime_error("Truncated durable state");
    uint64_t value = 0;
    for (unsigned i = 0; i < width; ++i) value |= uint64_t(bytes[position++]) << (8 * i);
    return value;
}
uint32_t Checksum(std::span<const uint8_t> bytes, size_t start,
        const std::array<uint8_t, 8>* version = nullptr) {
    NSnapshotCodec::TChecksum checksum;
    if (version) checksum.Update(version->data(), version->size());
    if (start < bytes.size()) checksum.Update(bytes.data() + start, bytes.size() - start);
    return checksum.Finish();
}
std::array<uint8_t, DurableLogHeaderSize> MakeDurableLogHeader(uint64_t generation) {
    std::array<uint8_t, DurableLogHeaderSize> header{};
    std::copy(DurableLogMagic.begin(), DurableLogMagic.end(), header.begin());
    for (unsigned i = 0; i < 8; ++i) header[8 + i] = uint8_t(generation >> (8 * i));
    const auto checksum = Checksum(std::span<const uint8_t>(header.data(), 16), 0);
    for (unsigned i = 0; i < 4; ++i) header[16 + i] = uint8_t(checksum >> (8 * i));
    return header;
}
TMessageHolder<TLogEntry> Clone(TMessageHolder<TLogEntry> entry) {
    if (!entry.HasValidExtent() || entry->Len < sizeof(TLogEntry) || entry->Type != uint32_t(EMessageType::LOG_ENTRY))
        throw std::runtime_error("Invalid durable log entry");
    auto copy = NewHoldedMessage<TLogEntry>(entry->Len);
    memcpy(copy.Mes, entry.Mes, entry->Len);
    return copy;
}
#ifdef __linux__
struct TFd {
    int Value = -1;
    TFd() = default;
    explicit TFd(int fd) : Value(fd) {}
    ~TFd() { if (Value >= 0) close(Value); }
    TFd(const TFd&) = delete;
    TFd& operator=(const TFd&) = delete;
};
struct TDir {
    DIR* Value = nullptr;
    explicit TDir(DIR* directory) : Value(directory) {}
    ~TDir() { if (Value) closedir(Value); }
    TDir(const TDir&) = delete;
    TDir& operator=(const TDir&) = delete;
};
void Require(bool ok, const char* operation) {
    if (!ok) throw std::system_error(errno, std::generic_category(), operation);
}
void Sync(int fd) {
    int result;
    do { result = fsync(fd); } while (result < 0 && errno == EINTR);
    Require(result == 0, "fsync durable state");
}
void SyncFileData(int fd) {
    int result;
    do { result = fdatasync(fd); } while (result < 0 && errno == EINTR);
    Require(result == 0, "fdatasync durable log");
}
void WriteAll(int fd, const void* data, size_t size) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t done = 0;
    while (done < size) {
        auto n = write(fd, bytes + done, size - done);
        if (n < 0 && errno == EINTR) continue;
        Require(n > 0, "write durable state");
        done += size_t(n);
    }
}
void WriteAtAll(int fd, const void* data, size_t size, off_t offset) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t done = 0;
    while (done < size) {
        auto n = pwrite(fd, bytes + done, size - done, offset + off_t(done));
        if (n < 0 && errno == EINTR) continue;
        Require(n > 0, "patch durable header");
        done += size_t(n);
    }
}
bool IsPositiveDecimal(std::string_view value, uint64_t limit) {
    if (value.empty() || value.size() > 20 || value.front() == '0') return false;
    uint64_t parsed = 0;
    for (const auto ch : value) {
        if (ch < '0' || ch > '9') return false;
        const auto digit = uint64_t(ch - '0');
        if (parsed > (limit - digit) / 10) return false;
        parsed = parsed * 10 + digit;
    }
    return parsed != 0;
}
bool IsSnapshotSidecarOrTemp(std::string_view name, std::string_view prefix) {
    if (!name.starts_with(prefix)) return false;
    auto identity = name.substr(prefix.size());
    if (identity.ends_with(".tmp")) identity.remove_suffix(4);
    if (identity.ends_with(AlternateSuffix)) identity.remove_suffix(AlternateSuffix.size());
    const auto separator = identity.find('.');
    return separator != std::string_view::npos &&
        identity.find('.', separator + 1) == std::string_view::npos &&
        IsPositiveDecimal(identity.substr(0, separator), uint64_t(INT64_MAX)) &&
        IsPositiveDecimal(identity.substr(separator + 1), UINT64_MAX);
}
bool IsLogGenerationOrTemp(std::string_view name, std::string_view prefix) {
    if (!name.starts_with(prefix)) return false;
    auto generation = name.substr(prefix.size());
    if (generation.ends_with(".tmp")) generation.remove_suffix(4);
    return IsPositiveDecimal(generation, UINT64_MAX);
}
bool HasSnapshotSidecarWithoutManifest(int directory, const std::string& stateFile,
        std::string_view kind = ".snapshot.") {
    TFd scanFd(openat(directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(scanFd.Value >= 0, "open durable directory for snapshot check");
    auto* rawStream = fdopendir(scanFd.Value);
    Require(rawStream != nullptr, "read durable directory for snapshot check");
    scanFd.Value = -1;
    TDir stream(rawStream);
    const auto prefix = stateFile + std::string(kind);
    for (;;) {
        errno = 0;
        const auto* entry = readdir(stream.Value);
        if (!entry) {
            if (errno) Require(false, "read durable directory for snapshot check");
            return false;
        }
        const std::string name(entry->d_name);
        if (!IsSnapshotSidecarOrTemp(name, prefix) ||
            std::string_view(name).ends_with(".tmp")) continue;
        struct stat info;
        if (fstatat(directory, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) return true;
        if (errno != ENOENT) Require(false, "inspect snapshot without durable manifest");
    }
}
bool HasLogSidecarWithoutManifest(int directory, const std::string& stateFile) {
    TFd scanFd(openat(directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(scanFd.Value >= 0, "open durable directory for log check");
    auto* rawStream = fdopendir(scanFd.Value);
    Require(rawStream != nullptr, "read durable directory for log check");
    scanFd.Value = -1;
    TDir stream(rawStream);
    const auto prefix = stateFile + ".log.";
    for (;;) {
        errno = 0;
        const auto* entry = readdir(stream.Value);
        if (!entry) {
            if (errno) Require(false, "read durable directory for log check");
            return false;
        }
        const std::string name(entry->d_name);
        if (!IsLogGenerationOrTemp(name, prefix) || std::string_view(name).ends_with(".tmp")) continue;
        struct stat info;
        if (fstatat(directory, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) return true;
        if (errno != ENOENT) Require(false, "inspect log without durable manifest");
    }
}
// Removes sidecars (kind ".snapshot.") or payload files (".payload.") other
// than the referenced one, with their temps.
void RemoveOrphanedSnapshotFiles(int directory, const std::string& stateFile,
        const std::string& referencedSnapshotFile, std::string_view kind = ".snapshot.") {
    TFd scanFd(openat(directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(scanFd.Value >= 0, "open durable directory for snapshot cleanup");
    auto* rawStream = fdopendir(scanFd.Value);
    Require(rawStream != nullptr, "read durable directory for snapshot cleanup");
    scanFd.Value = -1; // fdopendir owns the descriptor now.
    TDir stream(rawStream);
    const auto prefix = stateFile + std::string(kind);
    bool removed = false;
    for (;;) {
        errno = 0;
        const auto* entry = readdir(stream.Value);
        if (!entry) {
            if (errno) Require(false, "read durable directory for snapshot cleanup");
            break;
        }
        const std::string name(entry->d_name);
        if (name == referencedSnapshotFile || !IsSnapshotSidecarOrTemp(name, prefix)) continue;
        struct stat info;
        if (fstatat(directory, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) < 0) {
            if (errno == ENOENT) continue;
            Require(false, "inspect orphaned durable snapshot");
        }
        if (!S_ISREG(info.st_mode)) continue;
        if (unlinkat(directory, name.c_str(), 0) < 0) {
            if (errno == ENOENT) continue;
            Require(false, "remove orphaned durable snapshot");
        }
        removed = true;
    }
    if (removed) Sync(directory);
}
void RemoveOrphanedLogFiles(int directory, const std::string& stateFile,
        const std::string& referencedLogFile) {
    TFd scanFd(openat(directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(scanFd.Value >= 0, "open durable directory for log cleanup");
    auto* rawStream = fdopendir(scanFd.Value);
    Require(rawStream != nullptr, "read durable directory for log cleanup");
    scanFd.Value = -1;
    TDir stream(rawStream);
    const auto prefix = stateFile + ".log.";
    bool removed = false;
    for (;;) {
        errno = 0;
        const auto* entry = readdir(stream.Value);
        if (!entry) {
            if (errno) Require(false, "read durable directory for log cleanup");
            break;
        }
        const std::string name(entry->d_name);
        if (name == referencedLogFile || !IsLogGenerationOrTemp(name, prefix)) continue;
        struct stat info;
        if (fstatat(directory, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) < 0) {
            if (errno == ENOENT) continue;
            Require(false, "inspect orphaned durable log");
        }
        if (!S_ISREG(info.st_mode)) continue;
        if (unlinkat(directory, name.c_str(), 0) < 0) {
            if (errno == ENOENT) continue;
            Require(false, "remove orphaned durable log");
        }
        removed = true;
    }
    if (removed) Sync(directory);
}
class TReadOnlyMap final : public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    // Mapped, not read: maxBytes bounds address space, not heap. Snapshot
    // images pass the format ceiling (TSnapshot::MaxLargeBytes). The state
    // file and log sidecars default to the platform offset limit, which is
    // what Publish() lets them grow to: a log that grows while compaction is
    // deferred must still reopen after a restart.
    explicit TReadOnlyMap(int fd, uint64_t maxBytes = uint64_t(INT64_MAX), uint64_t minBytes = 20) {
        struct stat info;
        Require(fstat(fd, &info) == 0, "stat durable state");
        if (!S_ISREG(info.st_mode) || info.st_size < off_t(std::max<uint64_t>(minBytes, 1)) ||
            uint64_t(info.st_size) > maxBytes || uint64_t(info.st_size) > SIZE_MAX)
            throw std::runtime_error("Invalid durable state file size/type");
        SizeBytes = size_t(info.st_size);
        Address = mmap(nullptr, SizeBytes, PROT_READ, MAP_PRIVATE, fd, 0);
        if (Address == MAP_FAILED) Require(false, "map durable state");
        if (!Address) {
            munmap(Address, SizeBytes);
            Address = MAP_FAILED;
            throw std::runtime_error("Invalid durable state mapping address");
        }
    }
    ~TReadOnlyMap() override { if (Address != MAP_FAILED) munmap(Address, SizeBytes); }
    TReadOnlyMap(const TReadOnlyMap&) = delete;
    TReadOnlyMap& operator=(const TReadOnlyMap&) = delete;
    std::span<const uint8_t> Bytes() const {
        return {static_cast<const uint8_t*>(Address), SizeBytes};
    }
    uint64_t Size() const override { return SizeBytes; }
    uint64_t HeapBytes() const override { return 0; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= SizeBytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), SizeBytes - offset));
        memcpy(destination.data(), static_cast<const char*>(Address) + size_t(offset), count);
        return count;
    }
private:
    void* Address = MAP_FAILED;
    size_t SizeBytes = 0;
};
// A snapshot payload kept in its own file, mapped. It reports the checksum
// the manifest bound it with (verified on open) and its descriptor, so a
// republication can link it again rather than copy it.
class TPayloadFileSource final : public TSnapshotDataSource, public ISnapshotDataHeapUsage,
        public ISnapshotDataChecksum, public ISnapshotDataFile {
public:
    TPayloadFileSource(int fd, uint32_t checksum)
        : File(fd), Map(File.Value, TSnapshot::MaxLargeBytes, 1), Crc(checksum) { }
    std::span<const uint8_t> Bytes() const { return Map.Bytes(); }
    uint64_t Size() const override { return Map.Size(); }
    uint64_t HeapBytes() const override { return 0; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        return Map.Read(offset, destination);
    }
    uint32_t PayloadChecksum() const override { return Crc; }
    int FileDescriptor() const override { return File.Value; }
private:
    TFd File;
    TReadOnlyMap Map;
    uint32_t Crc;
};
bool HasImage(int directory, const std::string& name, uint64_t bytes, const TSnapshotDigest& digest) {
    TFd file(openat(directory, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
    if (file.Value < 0) {
        Require(errno == ENOENT, "open external durable snapshot");
        return false;
    }
    TReadOnlyMap map(file.Value, TSnapshot::MaxLargeBytes);
    const auto image = map.Bytes();
    return image.size() == bytes && ComputeIdempotentPayloadDigest(std::string_view(
        reinterpret_cast<const char*>(image.data()), image.size())) == digest;
}
#endif
}

#ifdef __linux__
struct TDurableState::TPublication {
    // Snapshot image: written only when its file changes.
    std::shared_ptr<const TSnapshot> Snapshot;  // What to persist (possibly metadata only).
    std::string PreviousSnapshotFile, SnapshotFile;
    bool WriteSnapshot = false;
    uint64_t ImageBytes = 0;
    TSnapshotDigest ImageDigest{};
    // Payload file (TOptions::AdoptSnapshotPayload): empty when the sidecar
    // holds the payload. PayloadSource is set when it must be written.
    std::string PreviousPayloadFile, PayloadFile;
    std::shared_ptr<const TSnapshotDataSource> PayloadSource;
    uint64_t PayloadBytes = 0;
    uint32_t PayloadChecksum = 0;
    // Log: a new generation (header and every record) or an append.
    std::string PreviousLogFile;
    bool RewriteLog = false, AppendLog = false;
    uint64_t LogGeneration = 0;
    uint64_t LogBytesBefore = 0;  // The file length an append expects.
    std::string LogRecords;       // Bytes to write (with the header for a new generation).
    uint64_t LogBytes = 0;
    uint32_t LogChecksumState = 0;
    // Manifest fields.
    uint64_t CurrentTerm = 0, LogCount = 0, CommitIndex = 0, SnapshotIndex = 0, SnapshotTerm = 0;
    uint32_t VotedFor = 0;
    std::vector<uint32_t> Voters;
    std::optional<TApplicationSnapshotGenerationReference> GenerationReference;
    std::string Certificate;
    // Asynchronous mode: the ticket, the log index durable once it is
    // written, and its size for backpressure.
    uint64_t Ticket = 0, DurableLastIndex = 0;
    size_t Bytes = 0;
    // Asynchronous mode: only remove the files a snapshot publication
    // replaced, off the caller's thread. Writes nothing, has no ticket, and
    // never folds with other publications. The next snapshot publication
    // drains the queue first, so a removal runs before any later
    // publication could reuse a name it removes; recovery removes whatever
    // a crash leaves behind.
    bool RemovalOnly = false;
    // WriteSnapshotFiles already ran (asynchronous mode, before the drain).
    bool SnapshotFilesWritten = false;
    // TOptions::AsyncCompaction. Switch: this publication moves the manifest
    // to a pending compaction whose files are written. DroppedEntries: while
    // one is pending, the entries its snapshot covers that the manifest
    // still counts (LogCount includes them; the in-memory log does not).
    bool Switch = false;
    size_t DroppedEntries = 0;
    // A new log generation that replaces a suffix (not a switch alone).
    bool ReplacesSuffix = false;
};
#endif

struct TDurableState::TImpl {
    std::vector<TMessageHolder<TLogEntry>> Log;
    uint64_t LogGeneration = 0;
    uint64_t LogBytes = 0;
    uint32_t LogChecksum = 0;
    uint32_t LogChecksumState = UINT32_MAX;
    size_t PublishedLogCount = 0;
    bool ForceLogGeneration = true;
    std::shared_ptr<const TSnapshot> Snapshot;
    std::optional<TApplicationSnapshotGenerationReference> SnapshotGenerationReference;
    std::optional<TSnapshotCompactionCertificate> SnapshotCertificate;
    TApplicationSnapshotGenerationResolver SnapshotGenerationResolver;
    uint64_t PublishedSnapshotBytes = 0;
    TSnapshotDigest PublishedSnapshotDigest{};
    std::string PublishedSnapshotFile;
    std::string PublishedPayloadFile;
    uint64_t PublishedPayloadBytes = 0;
    uint32_t PublishedPayloadChecksum = 0;
    bool AdoptPayload = false, CopyPayload = false;
    // TOptions::AsyncCompaction: a local compaction whose manifest switch is
    // not yet prepared. Manifests name Published*; the in-memory state
    // (Snapshot, SnapshotIndex, Log) is already the compaction's.
    bool AsyncCompaction = false;
    struct TPendingCompaction {
        std::shared_ptr<const TSnapshot> PublishedSnapshot;
        uint64_t PublishedIndex = 0, PublishedTerm = 0;
        std::optional<TSnapshotCompactionCertificate> PublishedCertificate;
        std::optional<TApplicationSnapshotGenerationReference> PublishedGenerationReference;
        size_t DroppedEntries = 0;
        std::exception_ptr Error;
        TPublication Files;
        std::thread Writer;
        std::atomic<bool> Ready{false};
    };
    std::unique_ptr<TPendingCompaction> Pending;
    // The snapshot changed without moving its boundary.
    bool ReplaceSnapshotImage = false;
    // Original trusted voter set; configuration snapshots can carry a later
    // active set without rewriting this binding.
    std::vector<uint32_t> Voters;
    bool Recovered = false;
    bool RaftStarted = false;
    THook Hook;
    std::string File, Temp;
#ifdef __linux__
    TFd Directory, Lock;
    // Asynchronous publication (TOptions::AsyncPublication).
    bool Async = false;
    size_t MaxQueuedBytes = 0, MaxQueuedPublications = 0;
    mutable std::mutex QueueMutex;
    std::condition_variable QueueChanged;
    std::deque<TPublication> Queue;
    size_t QueuedBytes = 0;
    bool Executing = false, Stopping = false, Manual = false;
    std::thread Publisher;
    uint64_t NextTicket = 0;
    std::atomic<uint64_t> Durable{0}, DurableLastIndex{0}, Writes{0};
    std::function<void(uint64_t)> OnDurable;
#endif
    // Names that queued removal-only items will remove; guarded by
    // QueueMutex. A snapshot publication reusing one of them drains the
    // queue before writing it.
    std::multiset<std::string> PendingRemovals;
    // Set while a snapshot publication runs; only that thread's stages count
    // (the publisher thread may stage queued publications meanwhile).
    std::atomic<std::thread::id> TimingThread;
    std::atomic<bool> TimeStages{false};
    std::chrono::steady_clock::time_point StageMark;
    TSnapshotPublicationTimings Timings;
    void Stage(EStage stage) {
        if (TimeStages && std::this_thread::get_id() == TimingThread) {
            const auto now = std::chrono::steady_clock::now();
            Timings.Stages[size_t(stage)] += now - StageMark;
            StageMark = now;
        }
        if (Hook) Hook(stage);
    }
};

bool TDurableState::StoreExists(const std::string& name, uint32_t id) {
    const auto base = std::filesystem::path(name);
    auto directory = base.parent_path();
    if (directory.empty()) directory = ".";
    const auto suffix = "." + std::to_string(id);
    const auto file = base.filename().string() + ".durable" + suffix;
    for (const auto* kind : {"entries", "index", "state"})
        if (std::filesystem::exists(directory / (base.filename().string() + "." + kind + suffix)))
            return true;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const auto entryName = entry.path().filename().string();
        if (entryName == file || entryName.starts_with(file + ".")) return true;
    }
    return false;
}

TDurableState::TDurableState(const std::string& name, uint32_t id, THook hook,
        TApplicationSnapshotGenerationResolver generationResolver)
    : TDurableState(name, id, EOpen::CreateIfMissing, std::move(hook), std::move(generationResolver))
{ }

TDurableState::TDurableState(const std::string& name, uint32_t id, EOpen openMode, THook hook,
        TApplicationSnapshotGenerationResolver generationResolver, const std::vector<uint32_t>& initialVoters)
    : Impl(std::make_unique<TImpl>())
{
#ifndef __linux__
    (void)openMode;
    (void)initialVoters;
    throw std::runtime_error("TDurableState currently requires Linux");
#else
    if (openMode != EOpen::CreateIfMissing) {
        const bool exists = StoreExists(name, id);
        if (openMode == EOpen::OpenExisting && !exists)
            throw std::runtime_error("No durable state for node " + std::to_string(id) + " at " + name +
                ". If this node has run before, its storage is lost: it must not rejoin under ID " +
                std::to_string(id) + ". Remove that ID from the cluster and add the node under a new ID "
                "(docs/durable-state.md, \"Lost storage\"). Create the store only for a node that never ran.");
        if (openMode == EOpen::CreateNew && exists)
            throw std::runtime_error("Durable state for node " + std::to_string(id) + " already exists at " +
                name + "; refusing to initialize over it");
    }
    const auto base = std::filesystem::path(name);
    auto directory = base.parent_path();
    if (directory.empty()) directory = ".";
    Impl->File = base.filename().string() + ".durable." + std::to_string(id);
    Impl->Temp = Impl->File + ".tmp";
    Impl->Hook = std::move(hook);
    Impl->SnapshotGenerationResolver = std::move(generationResolver);
    Impl->Directory.Value = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    Require(Impl->Directory.Value >= 0, "open durable directory");
    // Never interpret a legacy store as a fresh node. Migration must be explicit.
    for (const auto* kind : {"entries", "index", "state"}) {
        if (std::filesystem::exists(name + "." + kind + "." + std::to_string(id)))
            throw std::runtime_error("Legacy storage exists; durable migration is not automatic");
    }
    const auto lockName = Impl->File + ".lock";
    Impl->Lock.Value = openat(Impl->Directory.Value, lockName.c_str(),
                            O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    const bool newLock = Impl->Lock.Value >= 0;
    if (!newLock && errno == EEXIST)
        Impl->Lock.Value = openat(Impl->Directory.Value, lockName.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    Require(Impl->Lock.Value >= 0, "open durable lock");
    Require(flock(Impl->Lock.Value, LOCK_EX | LOCK_NB) == 0, "lock durable state");
    TFd file(openat(Impl->Directory.Value, Impl->File.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
    if (file.Value < 0) {
        Require(errno == ENOENT, "open durable state");
        if (!newLock) throw std::runtime_error("Published durable state is missing");
        if (HasSnapshotSidecarWithoutManifest(Impl->Directory.Value, Impl->File) ||
            HasSnapshotSidecarWithoutManifest(Impl->Directory.Value, Impl->File, ".payload."))
            throw std::runtime_error("Snapshot sidecar exists without a durable manifest");
        if (HasLogSidecarWithoutManifest(Impl->Directory.Value, Impl->File))
            throw std::runtime_error("Log sidecar exists without a durable manifest");
        if (!initialVoters.empty()) {
            ValidateVoterBinding(*this, Impl->Voters, initialVoters);
            Impl->Voters = initialVoters;
        }
        Publish();
        return;
    }
    TReadOnlyMap mapped(file.Value);
    const auto bytes = mapped.Bytes();
    if (bytes.size() < Magic.size()) throw std::runtime_error("Truncated durable state magic");
    const bool payloadRecord = std::equal(PayloadFileMagic.begin(), PayloadFileMagic.end(), bytes.begin());
    const bool compactionCertificate = payloadRecord || std::equal(
        CompactionCertificateMagic.begin(), CompactionCertificateMagic.end(), bytes.begin());
    const bool applicationGeneration = compactionCertificate || std::equal(
        ApplicationGenerationMagic.begin(), ApplicationGenerationMagic.end(), bytes.begin());
    const bool externalLog = applicationGeneration ||
        std::equal(ExternalLogMagic.begin(), ExternalLogMagic.end(), bytes.begin());
    const bool boundSnapshot = externalLog ||
        std::equal(BoundSnapshotMagic.begin(), BoundSnapshotMagic.end(), bytes.begin());
    const bool externalSnapshot = boundSnapshot ||
        std::equal(ExternalSnapshotMagic.begin(), ExternalSnapshotMagic.end(), bytes.begin());
    const bool commitAware = externalSnapshot || std::equal(CommitMagic.begin(), CommitMagic.end(), bytes.begin());
    const bool configured = std::equal(ConfigurationMagic.begin(), ConfigurationMagic.end(), bytes.begin());
    const bool compacted = std::equal(SnapshotMagic.begin(), SnapshotMagic.end(), bytes.begin());
    const auto* version = payloadRecord ? &PayloadFileMagic : compactionCertificate ? &CompactionCertificateMagic :
        applicationGeneration ? &ApplicationGenerationMagic :
        externalLog ? &ExternalLogMagic : boundSnapshot ? &BoundSnapshotMagic : externalSnapshot ? &ExternalSnapshotMagic :
        commitAware ? &CommitMagic : configured ? &ConfigurationMagic : compacted ? &SnapshotMagic : nullptr;
    if (!version && !std::equal(Magic.begin(), Magic.end(), bytes.begin()))
        throw std::runtime_error("Unknown durable state format");
    size_t position = Magic.size();
    const auto length = Take(bytes, position, 8);
    const auto crc = Take(bytes, position, 4);
    if (length != bytes.size() - position || crc != Checksum(bytes, position, version))
        throw std::runtime_error("Durable state length/checksum mismatch");
    CurrentTerm = Take(bytes, position, 8);
    VotedFor = Take(bytes, position, 4);
    const auto count = Take(bytes, position, 8);
    if (commitAware) CommitIndex = Take(bytes, position, 8);
    if (configured || externalSnapshot) {
        const auto voters = Take(bytes, position, 4);
        if ((configured && !voters) || voters > TSnapshot::MaxVoters || voters > (bytes.size() - position) / 4)
            throw std::runtime_error("Invalid durable voter count");
        for (uint32_t i = 0; i < voters; ++i) Impl->Voters.push_back(Take(bytes, position, 4));
        if (voters) {
            try { ValidateFixedVoters(Impl->Voters); }
            catch (const std::invalid_argument&) { throw std::runtime_error("Invalid durable voter configuration"); }
        }
    }
    if (externalSnapshot) {
        SnapshotIndex = Take(bytes, position, 8);
        SnapshotTerm = Take(bytes, position, 8);
        if ((SnapshotIndex == 0) != (SnapshotTerm == 0) || SnapshotIndex > uint64_t(INT64_MAX))
            throw std::runtime_error("Invalid external durable snapshot reference");
        uint64_t expectedBytes = 0;
        TSnapshotDigest expectedDigest{};
        if (boundSnapshot) {
            expectedBytes = Take(bytes, position, 8);
            for (auto& byte : expectedDigest) byte = Take(bytes, position, 1);
            if ((!SnapshotIndex && (expectedBytes || expectedDigest != TSnapshotDigest{})) ||
                (SnapshotIndex && (!expectedBytes || expectedBytes > TSnapshot::MaxLargeBytes)))
                throw std::runtime_error("Invalid durable snapshot identity");
        }
        if (externalLog) {
            Impl->LogGeneration = Take(bytes, position, 8);
            Impl->LogBytes = Take(bytes, position, 8);
            Impl->LogChecksum = static_cast<uint32_t>(Take(bytes, position, 4));
            if (!Impl->LogGeneration || Impl->LogBytes < DurableLogHeaderSize)
                throw std::runtime_error("Invalid durable log identity");
        }
        if (applicationGeneration) {
            const auto hasGeneration = Take(bytes, position, 4);
            if (hasGeneration > 1)
                throw std::runtime_error("Invalid application snapshot generation marker");
            if (hasGeneration) {
                TApplicationSnapshotGenerationReference reference;
                reference.SnapshotIndex = Take(bytes, position, 8);
                reference.DataBytes = Take(bytes, position, 8);
                for (auto& byte : reference.DataSha256) byte = static_cast<uint8_t>(Take(bytes, position, 1));
                const auto idBytes = Take(bytes, position, 4);
                if (!idBytes || idBytes > TApplicationSnapshotGenerationReference::MaxIdBytes)
                    throw std::runtime_error("Invalid application snapshot generation ID length");
                if (idBytes > bytes.size() - position)
                    throw std::runtime_error("Truncated application snapshot generation ID");
                reference.Id.assign(reinterpret_cast<const char*>(bytes.data() + position), size_t(idBytes));
                position += size_t(idBytes);
                if (!SnapshotIndex || !reference.IsValid() || reference.SnapshotIndex != SnapshotIndex)
                    throw std::runtime_error("Invalid application snapshot generation reference");
                Impl->SnapshotGenerationReference = std::move(reference);
            }
        }
        if (compactionCertificate) {
            std::string_view rest(reinterpret_cast<const char*>(bytes.data() + position), bytes.size() - position);
            const auto before = rest.size();
            Impl->SnapshotCertificate = TakeSnapshotCompactionCertificate(rest);
            position += before - rest.size();
            if (Impl->SnapshotCertificate) {
                try {
                    ValidateSnapshotCompactionCertificate(*Impl->SnapshotCertificate, SnapshotIndex, SnapshotTerm);
                } catch (const std::invalid_argument&) {
                    throw std::runtime_error("Invalid durable snapshot compaction certificate");
                }
            }
        }
        uint64_t payloadBytes = 0;
        uint32_t payloadChecksum = 0;
        if (payloadRecord) {
            payloadBytes = Take(bytes, position, 8);
            payloadChecksum = uint32_t(Take(bytes, position, 4));
            if (!SnapshotIndex || !payloadBytes || payloadBytes > TSnapshot::MaxLargeBytes ||
                Impl->SnapshotGenerationReference)
                throw std::runtime_error("Invalid durable snapshot payload record");
        }
        if (SnapshotIndex) {
            auto snapshotFileName = SnapshotImageName(Impl->File, SnapshotIndex, SnapshotTerm);
            const auto alternateName = snapshotFileName + std::string(AlternateSuffix);
            if (boundSnapshot && HasImage(Impl->Directory.Value, alternateName, expectedBytes, expectedDigest))
                snapshotFileName = alternateName;
            TFd snapshotFile(openat(Impl->Directory.Value, snapshotFileName.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            Require(snapshotFile.Value >= 0, "open external durable snapshot");
            auto snapshotMap = std::make_shared<TReadOnlyMap>(snapshotFile.Value, TSnapshot::MaxLargeBytes);
            const auto snapshotBytes = snapshotMap->Bytes();
            if (snapshotBytes.size() > TSnapshot::MaxLargeBytes)
                throw std::runtime_error("External durable snapshot exceeds size limit");
            const std::string_view image(reinterpret_cast<const char*>(snapshotBytes.data()), snapshotBytes.size());
            if (boundSnapshot && image.size() != expectedBytes)
                throw std::runtime_error("External durable snapshot length does not match its manifest");
            const auto digest = ComputeIdempotentPayloadDigest(image);
            if (boundSnapshot && digest != expectedDigest)
                throw std::runtime_error("External durable snapshot digest does not match its manifest");
            auto snapshot = DecodeSnapshotBacked(image, snapshotMap);
            if (payloadRecord) {
                if (snapshot.DataSize())
                    throw std::runtime_error("Durable snapshot sidecar holds a payload its manifest keeps apart");
                const auto payloadName = PayloadNameFor(Impl->File, snapshotFileName);
                const int payloadFd = openat(Impl->Directory.Value, payloadName.c_str(),
                    O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
                if (payloadFd < 0) {
                    Require(errno == ENOENT, "open durable snapshot payload");
                    throw std::runtime_error("Durable snapshot payload file is missing");
                }
                struct stat payloadInfo;
                if (fstat(payloadFd, &payloadInfo) != 0 || !S_ISREG(payloadInfo.st_mode) ||
                        uint64_t(payloadInfo.st_size) != payloadBytes) {
                    close(payloadFd);
                    throw std::runtime_error("Durable snapshot payload length does not match its manifest");
                }
                auto payload = std::make_shared<TPayloadFileSource>(payloadFd, payloadChecksum);
                NSnapshotCodec::TChecksum check;
                check.Update(payload->Bytes().data(), payload->Bytes().size());
                if (check.Finish() != payloadChecksum)
                    throw std::runtime_error("Durable snapshot payload checksum does not match its manifest");
                snapshot.DataSource = std::move(payload);
                Impl->PublishedPayloadFile = payloadName;
                Impl->PublishedPayloadBytes = payloadBytes;
                Impl->PublishedPayloadChecksum = payloadChecksum;
            }
            if (snapshot.Index != SnapshotIndex || snapshot.Term != SnapshotTerm || snapshot.Term > CurrentTerm ||
                (!Impl->Voters.empty() && !SnapshotCompatibleWithVoterBinding(snapshot, Impl->Voters)))
                throw std::runtime_error("External durable snapshot does not match its manifest");
            if (Impl->SnapshotGenerationReference) {
                const auto& reference = *Impl->SnapshotGenerationReference;
                if (snapshot.DataSize() == 0 && reference.DataBytes > 0) {
                    if (!Impl->SnapshotGenerationResolver)
                        throw std::runtime_error(
                            "Durable snapshot payload is external; a generation resolver is required");
                    auto source = Impl->SnapshotGenerationResolver(reference);
                    if (!source)
                        throw std::runtime_error("Cannot resolve durable application snapshot generation");
                    snapshot.DataSource = std::move(source);
                }
                ValidateApplicationSnapshotGenerationReference(reference, snapshot);
            }
            LastLogTerm = SnapshotTerm;
            Impl->Snapshot = std::make_shared<const TSnapshot>(std::move(snapshot));
            Impl->PublishedSnapshotFile = snapshotFileName;
            Impl->PublishedSnapshotBytes = image.size();
            Impl->PublishedSnapshotDigest = digest;
        }
    } else if (commitAware) {
        const auto voters = Take(bytes, position, 4);
        if (voters > TSnapshot::MaxVoters || voters > (bytes.size() - position) / 4)
            throw std::runtime_error("Invalid durable voter count");
        for (uint32_t i = 0; i < voters; ++i) Impl->Voters.push_back(Take(bytes, position, 4));
        if (voters) {
            try { ValidateFixedVoters(Impl->Voters); }
            catch (const std::invalid_argument&) { throw std::runtime_error("Invalid durable voter configuration"); }
        }
        const auto length = Take(bytes, position, 8);
        if (length > TSnapshot::MaxBytes || length > bytes.size() - position)
            throw std::runtime_error("Invalid embedded snapshot size");
        if (length) {
            auto snapshot = DecodeSnapshot(std::string_view(reinterpret_cast<const char*>(bytes.data() + position), size_t(length)));
            if (!Impl->Voters.empty() && !SnapshotCompatibleWithVoterBinding(snapshot, Impl->Voters))
                throw std::runtime_error("Durable snapshot is incompatible with the persisted voter binding");
            if (snapshot.Term > CurrentTerm) throw std::runtime_error("Future durable snapshot term");
            position += size_t(length);
            SnapshotIndex = snapshot.Index;
            SnapshotTerm = snapshot.Term;
            LastLogTerm = SnapshotTerm;
            Impl->Snapshot = std::make_shared<const TSnapshot>(std::move(snapshot));
        }
    } else if (compacted || configured) {
        const auto length = Take(bytes, position, 8);
        if (length > TSnapshot::MaxBytes || length > bytes.size() - position)
            throw std::runtime_error("Invalid embedded snapshot size");
        if (!length && compacted) throw std::runtime_error("Missing embedded snapshot");
        if (length) {
            auto snapshot = DecodeSnapshot(std::string_view(reinterpret_cast<const char*>(bytes.data() + position), size_t(length)));
            if (snapshot.Term > CurrentTerm) throw std::runtime_error("Future durable snapshot term");
            if (configured && !SnapshotCompatibleWithVoterBinding(snapshot, Impl->Voters))
                throw std::runtime_error("Durable snapshot is incompatible with the persisted voter binding");
            position += size_t(length);
            SnapshotIndex = snapshot.Index;
            SnapshotTerm = snapshot.Term;
            LastLogTerm = SnapshotTerm;
            Impl->Snapshot = std::make_shared<const TSnapshot>(std::move(snapshot));
        }
    }
    if (!commitAware) CommitIndex = SnapshotIndex;
    if (!CurrentTerm || count > uint64_t(INT64_MAX) - SnapshotIndex)
        throw std::runtime_error("Invalid durable state metadata");
    auto parseLogRecords = [&](std::span<const uint8_t> logBytes, size_t& logPosition,
            NSnapshotCodec::TChecksum* checksum) {
        for (uint64_t i = 0; i < count; ++i) {
            const auto recordStart = logPosition;
            const auto term = Take(logBytes, logPosition, 8);
            const auto flags = Take(logBytes, logPosition, 8);
            const auto length = Take(logBytes, logPosition, 4);
            if (length > logBytes.size() - logPosition || length > UINT32_MAX - sizeof(TLogEntry) ||
                !term || term < LastLogTerm || term > CurrentTerm) {
                // Name the record and the manifest it was checked against:
                // after a power loss the files may be gone before anyone can
                // look at them.
                throw std::runtime_error("Invalid durable log entry: record " + std::to_string(i + 1) +
                    " of " + std::to_string(count) + " (index " + std::to_string(SnapshotIndex + i + 1) +
                    ") at byte " + std::to_string(recordStart) + " of " + std::to_string(logBytes.size()) +
                    ", term " + std::to_string(term) + ", length " + std::to_string(length) +
                    "; previous term " + std::to_string(LastLogTerm) + ", current term " +
                    std::to_string(CurrentTerm) + ", snapshot " + std::to_string(SnapshotIndex) + "/" +
                    std::to_string(SnapshotTerm) + ", " + (externalLog
                        ? "log generation " + std::to_string(Impl->LogGeneration)
                        : std::string("inline log")));
            }
            auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + length);
            entry->Term = term;
            entry->Flags = flags;
            memcpy(entry->Data, logBytes.data() + logPosition, length);
            logPosition += size_t(length);
            if (checksum) checksum->Update(logBytes.data() + recordStart, logPosition - recordStart);
            Impl->Log.push_back(entry);
            LastLogTerm = term;
        }
    };
    bool truncateLogTail = false;
    uint64_t logFileSize = 0;
    TFd externalLogFile;
    if (externalLog) {
        if (position != bytes.size() || Impl->LogBytes > uint64_t(INT64_MAX))
            throw std::runtime_error("Invalid external durable log metadata");
        const auto logFileName = LogImageName(Impl->File, Impl->LogGeneration);
        externalLogFile.Value = openat(Impl->Directory.Value, logFileName.c_str(),
            O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        Require(externalLogFile.Value >= 0, "open external durable log");
        struct stat logInfo;
        Require(fstat(externalLogFile.Value, &logInfo) == 0, "stat external durable log");
        if (!S_ISREG(logInfo.st_mode) || logInfo.st_size < 0 ||
            uint64_t(logInfo.st_size) < Impl->LogBytes)
            throw std::runtime_error("External durable log size does not match its manifest");
        logFileSize = uint64_t(logInfo.st_size);
        truncateLogTail = logFileSize > Impl->LogBytes;
        {
            TReadOnlyMap logMap(externalLogFile.Value);
            const auto image = logMap.Bytes();
            if (Impl->LogBytes > image.size() || image.size() < DurableLogHeaderSize)
                throw std::runtime_error("Truncated external durable log");
            const auto logImage = image.first(size_t(Impl->LogBytes));
            if (!std::equal(DurableLogMagic.begin(), DurableLogMagic.end(), logImage.begin()))
                throw std::runtime_error("Unknown external durable log format");
            size_t headerPosition = DurableLogMagic.size();
            if (Take(logImage, headerPosition, 8) != Impl->LogGeneration ||
                Take(logImage, headerPosition, 4) != Checksum(logImage.first(16), 0))
                throw std::runtime_error("External durable log header mismatch");
            NSnapshotCodec::TChecksum logChecksum;
            size_t logPosition = DurableLogHeaderSize;
            parseLogRecords(logImage, logPosition, &logChecksum);
            if (logPosition != logImage.size() || logChecksum.Finish() != Impl->LogChecksum)
                throw std::runtime_error("External durable log length/checksum mismatch");
            Impl->LogChecksumState = logChecksum.State;
            Impl->PublishedLogCount = Impl->Log.size();
            Impl->ForceLogGeneration = false;
        }
    } else {
        if (count > (bytes.size() - position) / 20)
            throw std::runtime_error("Invalid durable state metadata");
        parseLogRecords(bytes, position, nullptr);
        Impl->ForceLogGeneration = true;
    }
    if (position != bytes.size()) throw std::runtime_error("Trailing durable state data");
    LastLogIndex = SnapshotIndex + count;
    if (CommitIndex < SnapshotIndex || CommitIndex > LastLogIndex)
        throw std::runtime_error("Invalid durable commit index");
    // A crash after rename but before directory fsync may leave a visible new
    // image. Stabilize the selected image and its name before serving requests.
    Sync(file.Value);
    Sync(Impl->Directory.Value);
    if (truncateLogTail) {
        // Bytes past the manifest's length were never published: an append
        // interrupted before its manifest update, possibly torn mid-record.
        Require(ftruncate(externalLogFile.Value, off_t(Impl->LogBytes)) == 0,
            "truncate uncommitted durable log tail");
        Sync(externalLogFile.Value);
        std::cerr << "Durable log: discarded " << (logFileSize - Impl->LogBytes)
                  << " unpublished tail bytes\n";
    }
    RemoveOrphanedSnapshotFiles(Impl->Directory.Value, Impl->File, Impl->PublishedSnapshotFile);
    RemoveOrphanedSnapshotFiles(Impl->Directory.Value, Impl->File, Impl->PublishedPayloadFile, ".payload.");
    RemoveOrphanedLogFiles(Impl->Directory.Value, Impl->File,
        externalLog ? LogImageName(Impl->File, Impl->LogGeneration) : std::string{});
    Impl->Recovered = true;
    // A leftover manifest temp is never a recovery candidate, even if checksummed.
#endif
}

TDurableState::TDurableState(const std::string& name, uint32_t id, TOptions options, THook hook,
        TApplicationSnapshotGenerationResolver generationResolver)
    : TDurableState(name, id, options.Open, std::move(hook), std::move(generationResolver), options.InitialVoters)
{
#ifdef __linux__
    Impl->AdoptPayload = options.AdoptSnapshotPayload;
    Impl->CopyPayload = options.CopySnapshotPayload;
    if (options.AsyncCompaction && !options.AsyncPublication)
        throw std::invalid_argument("AsyncCompaction requires AsyncPublication");
    Impl->AsyncCompaction = options.AsyncCompaction;
    if (!options.AsyncPublication) return;
    if (!options.MaxQueuedBytes || !options.MaxQueuedPublications)
        throw std::invalid_argument("Durable publication queue limits must be positive");
    // Recovery above ran synchronously: everything so far is on disk.
    Impl->DurableLastIndex = LastLogIndex;
    Impl->MaxQueuedBytes = options.MaxQueuedBytes;
    Impl->MaxQueuedPublications = options.MaxQueuedPublications;
    Impl->Async = true;
    Impl->Manual = options.ManualExecution;
    if (!Impl->Manual) Impl->Publisher = std::thread([this] {
#ifdef __linux__
        pthread_setname_np(pthread_self(), "raft-publish");
#endif
        PublisherLoop();
    });
#endif
}

TDurableState::~TDurableState()
{
#ifdef __linux__
    // A pending compaction is finished and switched, then drained below.
    // With ManualExecution it is abandoned, as a crash would.
    if (Impl && Impl->Pending && !Impl->Manual) {
        try { CompletePendingCompaction(); } catch (...) { std::terminate(); }
    }
    if (Impl && Impl->Pending && Impl->Pending->Writer.joinable()) Impl->Pending->Writer.join();
    if (Impl && Impl->Publisher.joinable()) {
        {
            std::lock_guard lock(Impl->QueueMutex);
            Impl->Stopping = true;
        }
        Impl->QueueChanged.notify_all();
        Impl->Publisher.join();  // It drains the queue first.
    }
#endif
}

uint64_t TDurableState::MutationTicket() const
{
#ifdef __linux__
    return Impl->Async ? Impl->NextTicket : 0;
#else
    return 0;
#endif
}

uint64_t TDurableState::DurableTicket() const
{
#ifdef __linux__
    return Impl->Async ? Impl->Durable.load() : 0;
#else
    return 0;
#endif
}

bool TDurableState::PublishesAsynchronously() const
{
#ifdef __linux__
    return Impl->Async;
#else
    return false;
#endif
}

void TDurableState::SetCompletionCallback(std::function<void(uint64_t)> callback)
{
#ifdef __linux__
    std::lock_guard lock(Impl->QueueMutex);
    Impl->OnDurable = std::move(callback);
#else
    (void)callback;
#endif
}

void TDurableState::WaitDurable()
{
#ifdef __linux__
    if (!Impl->Async) return;
    if (Impl->Manual) {
        while (RunQueuedPublication(false)) { }
        return;
    }
    std::unique_lock lock(Impl->QueueMutex);
    Impl->QueueChanged.wait(lock, [&] { return Impl->Queue.empty() && !Impl->Executing; });
#endif
}

uint64_t TDurableState::PublicationWrites() const
{
#ifdef __linux__
    return Impl->Writes.load();
#else
    return 0;
#endif
}

size_t TDurableState::PendingPublications() const
{
#ifdef __linux__
    std::lock_guard lock(Impl->QueueMutex);
    return Impl->Queue.size() + (Impl->Executing ? 1 : 0);
#else
    return 0;
#endif
}

#ifdef __linux__
// The I/O thread: publications in ticket order. A failure is fatal, as for a
// synchronous publication: the in-memory state no longer matches the disk.
//
// Coalescing: the queued publications that follow the one taken, and only
// append to its log generation, are folded into it: their records are
// appended to its bytes, and the newest manifest fields replace its own. The
// result is the same append, sync and manifest a single later publication
// would make, so a crash at any stage leaves the manifest before or after all
// of them, and every folded ticket completes together.
bool TDurableState::RunQueuedPublication(bool wait)
{
    const auto absorb = [](TPublication& into, TPublication&& next) {
        if (!into.RewriteLog && !into.AppendLog && next.AppendLog)
            into.LogBytesBefore = next.LogBytesBefore;
        into.AppendLog = into.AppendLog || (next.AppendLog && !into.RewriteLog);
        into.LogRecords += next.LogRecords;
        into.LogBytes = next.LogBytes;
        into.LogChecksumState = next.LogChecksumState;
        into.SnapshotFile = std::move(next.SnapshotFile);
        into.ImageBytes = next.ImageBytes;
        into.ImageDigest = next.ImageDigest;
        into.PayloadFile = std::move(next.PayloadFile);
        into.PayloadBytes = next.PayloadBytes;
        into.PayloadChecksum = next.PayloadChecksum;
        into.CurrentTerm = next.CurrentTerm;
        into.VotedFor = next.VotedFor;
        into.LogCount = next.LogCount;
        into.CommitIndex = next.CommitIndex;
        into.SnapshotIndex = next.SnapshotIndex;
        into.SnapshotTerm = next.SnapshotTerm;
        into.Voters = std::move(next.Voters);
        into.GenerationReference = std::move(next.GenerationReference);
        into.Certificate = std::move(next.Certificate);
        into.Ticket = next.Ticket;
        into.DurableLastIndex = next.DurableLastIndex;
        into.Bytes += next.Bytes;
    };
    TPublication publication;
    std::function<void(uint64_t)> onDurable;
    {
        std::unique_lock lock(Impl->QueueMutex);
        if (wait) Impl->QueueChanged.wait(lock, [&] { return Impl->Stopping || !Impl->Queue.empty(); });
        if (Impl->Queue.empty()) return false;  // Nothing queued (stopping, and drained).
        publication = std::move(Impl->Queue.front());
        Impl->Queue.pop_front();
        // Snapshot images are never queued; a new log generation starts a
        // batch but is never folded into one.
        while (!publication.RemovalOnly && !Impl->Queue.empty() && !Impl->Queue.front().RemovalOnly &&
               !Impl->Queue.front().WriteSnapshot &&
               !Impl->Queue.front().RewriteLog &&
               Impl->Queue.front().LogGeneration == publication.LogGeneration) {
            absorb(publication, std::move(Impl->Queue.front()));
            Impl->Queue.pop_front();
        }
        Impl->Executing = true;
        onDurable = Impl->OnDurable;
    }
    try {
        if (!publication.RemovalOnly) ExecutePublication(publication);
        RemoveReplacedFiles(publication);
    } catch (const std::exception& error) {
        std::cerr << "Fatal durable storage error: " << error.what() << '\n';
        std::terminate();
    } catch (...) { std::terminate(); }
    if (publication.RemovalOnly) {
        {
            std::lock_guard lock(Impl->QueueMutex);
            for (const auto* name : {&publication.PreviousSnapshotFile, &publication.PreviousPayloadFile})
                if (!name->empty()) Impl->PendingRemovals.erase(Impl->PendingRemovals.find(*name));
            Impl->Executing = false;
        }
        Impl->QueueChanged.notify_all();
        return true;
    }
    Impl->DurableLastIndex = publication.DurableLastIndex;
    Impl->Durable = publication.Ticket;
    ++Impl->Writes;
    {
        std::lock_guard lock(Impl->QueueMutex);
        Impl->QueuedBytes -= publication.Bytes;
        Impl->Executing = false;
    }
    Impl->QueueChanged.notify_all();
    if (onDurable) onDurable(publication.Ticket);
    return true;
}

void TDurableState::PublisherLoop()
{
    while (RunQueuedPublication(true)) { }
}

bool TDurableState::ExecuteQueuedPublication()
{
    if (!Impl->Manual) throw std::logic_error("ExecuteQueuedPublication needs TOptions::ManualExecution");
    return RunQueuedPublication(false);
}
#endif


#ifdef __linux__
// Once a capture held in memory has been written to its payload file, serve
// the snapshot from that file, as recovery would: the memory, and its charge
// on the snapshot heap budget, go when no transfer or export still holds it.
void TDurableState::ServeHeldCaptureFromPayloadFile(const TPublication& files)
{
    const auto& source = files.PayloadSource;
    if (!source || !dynamic_cast<const ISnapshotDataHeldCapture*>(source.get()) ||
            !Impl->Snapshot || Impl->Snapshot->DataSource != source)
        return;
    const int fd = openat(Impl->Directory.Value, files.PayloadFile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    Require(fd >= 0, "open written snapshot payload");
    auto payload = std::make_shared<TPayloadFileSource>(fd, files.PayloadChecksum);
    if (payload->Size() != files.PayloadBytes)
        throw std::runtime_error("Written snapshot payload length does not match its publication");
    auto snapshot = SnapshotMetadataOnly(*Impl->Snapshot);
    snapshot.DataSource = std::move(payload);
    Impl->Snapshot = std::make_shared<const TSnapshot>(std::move(snapshot));
}
#endif

void TDurableState::Publish()
{
#ifndef __linux__
    throw std::runtime_error("TDurableState currently requires Linux");
#else
    // A new log generation while a compaction is pending also carries its
    // switch: both describe the in-memory log, which no longer holds the
    // compacted entries.
    // Wait for (or, if they failed, stop on) the pending compaction's files
    // before a switch to them is prepared: a new log generation carries the
    // switch, and so does any publication once the files are ready.
    if (Impl->Pending && (Impl->ForceLogGeneration || Impl->Pending->Ready)) WaitPendingCompactionFiles();
    auto publication = PreparePublication();
    if (publication.Switch) {
        if (Impl->Pending->Writer.joinable()) Impl->Pending->Writer.join();
        ServeHeldCaptureFromPayloadFile(Impl->Pending->Files);
        Impl->Pending.reset();
    }
    if (!Impl->Async) {
        ExecutePublication(publication);
        ApplyPublication(publication);
        return;
    }
    publication.Ticket = ++Impl->NextTicket;
    publication.DurableLastIndex = publication.SnapshotIndex + publication.LogCount;
    if (publication.WriteSnapshot) {
        // Snapshot images stay synchronous. The payload and sidecar depend
        // on no queued publication, so they are written while the queue
        // drains, unless a queued removal would remove one of their names;
        // the log generation and the manifest follow the drain.
        bool reused = false;
        {
            std::lock_guard lock(Impl->QueueMutex);
            reused = Impl->PendingRemovals.contains(publication.SnapshotFile) ||
                (!publication.PayloadFile.empty() && Impl->PendingRemovals.contains(publication.PayloadFile));
        }
        BeginSnapshotTimings(publication);
        if (!reused) WriteSnapshotFiles(publication);
        const auto drainBegan = std::chrono::steady_clock::now();
        WaitDurable();
        const auto drained = std::chrono::steady_clock::now() - drainBegan;
        // The drain is not a stage.
        Impl->StageMark = std::chrono::steady_clock::now();
        ExecutePublication(publication);
        Impl->Timings.QueueDrain = drained;
        ApplyCounters(publication);
        // The replaced files go on the publisher thread; unlinking a large
        // payload can take a while under disk contention.
        const auto began = std::chrono::steady_clock::now();
        TPublication removal;
        removal.RemovalOnly = true;
        removal.PreviousSnapshotFile = publication.PreviousSnapshotFile;
        removal.SnapshotFile = publication.SnapshotFile;
        removal.PreviousPayloadFile = publication.PreviousPayloadFile;
        removal.PayloadFile = publication.PayloadFile;
        removal.PreviousLogFile = publication.PreviousLogFile;
        removal.LogGeneration = publication.LogGeneration;
        {
            std::lock_guard lock(Impl->QueueMutex);
            for (const auto* name : {&removal.PreviousSnapshotFile, &removal.PreviousPayloadFile})
                if (!name->empty()) Impl->PendingRemovals.insert(*name);
            Impl->Queue.push_back(std::move(removal));
        }
        Impl->QueueChanged.notify_all();
        Impl->Timings.RemoveReplaced = std::chrono::steady_clock::now() - began;
        Impl->DurableLastIndex = publication.DurableLastIndex;
        Impl->Durable = publication.Ticket;
        std::function<void(uint64_t)> onDurable;
        {
            std::lock_guard lock(Impl->QueueMutex);
            onDurable = Impl->OnDurable;
        }
        if (onDurable) onDurable(publication.Ticket);
        return;
    }
    if (publication.RewriteLog && publication.ReplacesSuffix) {
        // A new log generation (a suffix replacement): entries reported
        // durable may be among those replaced. Drain the queue, so no earlier
        // publication can raise the durable index again, then count nothing
        // past the snapshot as durable until this one is written.
        WaitDurable();
        Impl->DurableLastIndex = std::min<uint64_t>(Impl->DurableLastIndex.load(), publication.SnapshotIndex);
    }
    // The next mutation prepares on top of this one.
    ApplyCounters(publication);
    publication.Bytes = publication.LogRecords.size() + publication.Certificate.size() + 4096;
    {
        std::unique_lock lock(Impl->QueueMutex);
        // Backpressure: wait while the queue is full, unless it is empty (a
        // single oversized publication still goes through).
        Impl->QueueChanged.wait(lock, [&] {
            return Impl->Manual || (Impl->Queue.empty() && !Impl->Executing) ||
                (Impl->Queue.size() < Impl->MaxQueuedPublications &&
                 Impl->QueuedBytes + publication.Bytes <= Impl->MaxQueuedBytes);
        });
        Impl->QueuedBytes += publication.Bytes;
        Impl->Queue.push_back(std::move(publication));
    }
    Impl->QueueChanged.notify_all();
#endif
}

#ifdef __linux__
TDurableState::TPublication TDurableState::PreparePublication() const
{
    if (!CurrentTerm || LastLogTerm > CurrentTerm || LastLogIndex > uint64_t(INT64_MAX) ||
        LastLogIndex != SnapshotIndex + Impl->Log.size() ||
        CommitIndex < SnapshotIndex || CommitIndex > LastLogIndex ||
        LastLogTerm != (Impl->Log.empty() ? SnapshotTerm : Impl->Log.back()->Term) ||
        (Impl->Snapshot ? (Impl->Snapshot->Index != SnapshotIndex || Impl->Snapshot->Term != SnapshotTerm ||
            SnapshotTerm > CurrentTerm) : (SnapshotIndex != 0 || SnapshotTerm != 0)))
        throw std::runtime_error("Invalid durable state fields");
    if (Impl->Snapshot && !SnapshotCompatibleWithVoterBinding(*Impl->Snapshot, Impl->Voters))
        throw std::runtime_error("Durable snapshot is incompatible with the persisted voter binding");
    if (!Impl->Voters.empty()) {
        ValidateFixedVoters(Impl->Voters);
    }
    if (Impl->SnapshotGenerationReference)
        ValidateApplicationSnapshotGenerationReference(*Impl->SnapshotGenerationReference, SnapshotIndex);
    // Recovery and trusted migration validate the complete log. Online appends
    // and suffix replacement validate new entries against the retained prefix;
    // snapshot installation retains only a matching suffix, and RemoveLast only
    // shortens it. Get() returns a clone, so callers cannot mutate stored entries.
    // Rechecking the whole suffix here would make each normal append linear in
    // the log length.
    TPublication publication;
    // A pending compaction (TOptions::AsyncCompaction): manifests name the
    // published snapshot until its files are ready, then this publication
    // switches to them.
    const auto* pending = Impl->Pending.get();
    const bool switching = pending && pending->Ready.load();
    publication.PreviousSnapshotFile = Impl->PublishedSnapshotFile;
    if (pending) {
        publication.SnapshotFile = Impl->PublishedSnapshotFile;
    } else if (Impl->Snapshot) {
        const auto primary = SnapshotImageName(Impl->File, SnapshotIndex, SnapshotTerm);
        const auto alternate = primary + std::string(AlternateSuffix);
        publication.SnapshotFile = primary;
        // An unchanged boundary keeps its image unless the content changed.
        const auto& previous = publication.PreviousSnapshotFile;
        if (previous == primary || previous == alternate) {
            publication.SnapshotFile = previous;
            if (Impl->ReplaceSnapshotImage)
                publication.SnapshotFile = previous == primary ? alternate : primary;
        }
    }
    publication.ImageBytes = Impl->PublishedSnapshotBytes;
    publication.ImageDigest = Impl->PublishedSnapshotDigest;
    publication.PreviousPayloadFile = Impl->PublishedPayloadFile;
    publication.PayloadFile = Impl->PublishedPayloadFile;
    publication.PayloadBytes = Impl->PublishedPayloadBytes;
    publication.PayloadChecksum = Impl->PublishedPayloadChecksum;
    if (switching) {
        const auto& files = pending->Files;
        publication.Switch = true;
        publication.SnapshotFile = files.SnapshotFile;
        publication.ImageBytes = files.ImageBytes;
        publication.ImageDigest = files.ImageDigest;
        publication.PayloadFile = files.PayloadFile;
        publication.PayloadBytes = files.PayloadBytes;
        publication.PayloadChecksum = files.PayloadChecksum;
    } else if (pending) {
        publication.DroppedEntries = pending->DroppedEntries;
    }
    if (!pending && Impl->Snapshot && publication.SnapshotFile != publication.PreviousSnapshotFile) {
        publication.WriteSnapshot = true;
        publication.Snapshot = Impl->Snapshot;
        publication.PayloadFile.clear();
        publication.PayloadBytes = 0;
        publication.PayloadChecksum = 0;
        const auto& source = Impl->Snapshot->DataSource;
        const auto* payloadFile = dynamic_cast<const ISnapshotDataFile*>(source.get());
        const auto* payloadChecksum = dynamic_cast<const ISnapshotDataChecksum*>(source.get());
        const bool held = dynamic_cast<const ISnapshotDataHeldCapture*>(source.get());
        if (Impl->AdoptPayload && !Impl->SnapshotGenerationReference && (payloadFile || held) &&
                payloadChecksum && source->Size() > 0) {
            // The payload keeps a file of its own; the sidecar holds metadata.
            publication.PayloadSource = source;
            publication.PayloadFile = PayloadNameFor(Impl->File, publication.SnapshotFile);
            publication.PayloadBytes = source->Size();
            publication.PayloadChecksum = payloadChecksum->PayloadChecksum();
            publication.Snapshot = std::make_shared<const TSnapshot>(SnapshotMetadataOnly(*Impl->Snapshot));
        } else if (Impl->SnapshotGenerationResolver && Impl->SnapshotGenerationReference &&
            Impl->SnapshotGenerationReference->DataBytes > 0) {
            const auto& reference = *Impl->SnapshotGenerationReference;
            auto source = Impl->SnapshotGenerationResolver(reference);
            if (!source)
                throw std::runtime_error("Cannot resolve application snapshot generation before publication");
            auto resolvedSnapshot = SnapshotMetadataOnly(*Impl->Snapshot);
            resolvedSnapshot.DataSource = std::move(source);
            ValidateApplicationSnapshotGenerationReference(reference, resolvedSnapshot);
            publication.Snapshot = std::make_shared<const TSnapshot>(SnapshotMetadataOnly(*Impl->Snapshot));
        }
    }

    const auto previousLogGeneration = Impl->LogGeneration;
    publication.PreviousLogFile = previousLogGeneration
        ? LogImageName(Impl->File, previousLogGeneration) : std::string{};
    publication.LogGeneration = Impl->LogGeneration;
    publication.LogBytes = Impl->LogBytes;
    publication.LogChecksumState = Impl->LogChecksumState;
    publication.ReplacesSuffix = Impl->ForceLogGeneration || !publication.LogGeneration;
    // The switch writes the retained suffix into a new generation, so the
    // compacted entries leave the log files with the previous snapshot.
    publication.RewriteLog = publication.ReplacesSuffix || switching;
    if (publication.RewriteLog) {
        if (publication.LogGeneration == UINT64_MAX)
            throw std::overflow_error("Durable log generation exhausted");
        ++publication.LogGeneration;
        const auto logHeader = MakeDurableLogHeader(publication.LogGeneration);
        publication.LogRecords.assign(reinterpret_cast<const char*>(logHeader.data()), logHeader.size());
        uint64_t logBytes = logHeader.size();
        NSnapshotCodec::TChecksum logChecksum;
        for (const auto& entry : Impl->Log) {
            auto record = EncodeDurableLogRecord(*entry.Mes);
            if (record.size() > UINT64_MAX - logBytes)
                throw std::length_error("Durable log generation exceeds format size limit");
            publication.LogRecords += record;
            logChecksum.Update(reinterpret_cast<const uint8_t*>(record.data()), record.size());
            logBytes += record.size();
            if (logBytes > uint64_t(INT64_MAX))
                throw std::length_error("Durable log generation exceeds platform offset limit");
        }
        publication.LogBytes = logBytes;
        publication.LogChecksumState = logChecksum.State;
    } else if (Impl->Log.size() > Impl->PublishedLogCount) {
        publication.AppendLog = true;
        publication.LogBytesBefore = publication.LogBytes;
        auto logBytes = publication.LogBytes;
        auto logChecksumState = publication.LogChecksumState;
        for (size_t i = Impl->PublishedLogCount; i < Impl->Log.size(); ++i) {
            auto record = EncodeDurableLogRecord(*Impl->Log[i].Mes);
            if (record.size() > UINT64_MAX - logBytes || logBytes + record.size() > uint64_t(INT64_MAX))
                throw std::length_error("Durable log exceeds platform offset limit");
            publication.LogRecords += record;
            NSnapshotCodec::TChecksum update;
            update.State = logChecksumState;
            update.Update(reinterpret_cast<const uint8_t*>(record.data()), record.size());
            logChecksumState = update.State;
            logBytes += record.size();
        }
        publication.LogBytes = logBytes;
        publication.LogChecksumState = logChecksumState;
    } else if (Impl->Log.size() != Impl->PublishedLogCount) {
        throw std::logic_error("Durable log changed without a replacement generation");
    }

    publication.CurrentTerm = CurrentTerm;
    publication.VotedFor = VotedFor;
    publication.LogCount = Impl->Log.size() + publication.DroppedEntries;
    publication.CommitIndex = CommitIndex;
    publication.Voters = Impl->Voters;
    const bool publishedView = pending && !switching;
    publication.SnapshotIndex = publishedView ? pending->PublishedIndex : SnapshotIndex;
    publication.SnapshotTerm = publishedView ? pending->PublishedTerm : SnapshotTerm;
    publication.GenerationReference = publishedView
        ? pending->PublishedGenerationReference : Impl->SnapshotGenerationReference;
    AppendSnapshotCompactionCertificate(publication.Certificate,
        publishedView ? pending->PublishedCertificate : Impl->SnapshotCertificate);
    return publication;
}

// Puts an adopted payload under its final name, durably, before the sidecar
// and manifest that name it. A capture's file is linked; it was written once
// and its checksum computed as it was. A source on another filesystem, or
// TOptions::CopySnapshotPayload, is copied, and the copy is checked against
// that checksum.
void TDurableState::WriteSnapshotPayload(TPublication& publication) const
{
    const auto& source = *publication.PayloadSource;
    const auto* file = dynamic_cast<const ISnapshotDataFile*>(&source);
    const auto* held = dynamic_cast<const ISnapshotDataHeldCapture*>(&source);
    if ((!file && !held) || source.Size() != publication.PayloadBytes)
        throw std::logic_error("Snapshot payload source changed before publication");
    const auto temp = publication.PayloadFile + ".tmp";
    if (unlinkat(Impl->Directory.Value, temp.c_str(), 0) < 0)
        Require(errno == ENOENT, "remove stale snapshot payload temp");
    bool linked = false;
    // A capture held in memory has no file to link: it is copied.
    if (file && !Impl->CopyPayload) {
        Sync(file->FileDescriptor());
        const auto path = "/proc/self/fd/" + std::to_string(file->FileDescriptor());
        linked = linkat(AT_FDCWD, path.c_str(), Impl->Directory.Value, temp.c_str(), AT_SYMLINK_FOLLOW) == 0;
        if (!linked && errno != EXDEV && errno != ENOENT && errno != EPERM && errno != EACCES)
            Require(false, "link snapshot payload");
    }
    if (!linked) {
        TFd copy(openat(Impl->Directory.Value, temp.c_str(),
            O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
        Require(copy.Value >= 0, "create snapshot payload copy");
        std::vector<char> chunk(size_t(1) << 20);
        NSnapshotCodec::TChecksum checksum;
        for (uint64_t offset = 0; offset < publication.PayloadBytes;) {
            const auto count = size_t(std::min<uint64_t>(chunk.size(), publication.PayloadBytes - offset));
            size_t copied = 0;
            while (copied < count) {
                const auto read = source.Read(offset + copied, std::span<char>(chunk.data() + copied, count - copied));
                if (!read || read > count - copied) throw std::runtime_error("Snapshot payload source ended early");
                copied += read;
            }
            checksum.Update(reinterpret_cast<const uint8_t*>(chunk.data()), count);
            WriteAll(copy.Value, chunk.data(), count);
            offset += count;
        }
        const auto copiedChecksum = checksum.Finish();
        if (held) {
            // Known if a transfer computed it first; then the copy must match.
            held->RecordPayloadChecksum(copiedChecksum);
            publication.PayloadChecksum = copiedChecksum;
        } else if (copiedChecksum != publication.PayloadChecksum) {
            throw std::runtime_error("Snapshot payload does not match its checksum");
        }
        Sync(copy.Value);
    }
    struct stat info;
    Require(fstatat(Impl->Directory.Value, temp.c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0,
        "stat snapshot payload");
    if (!S_ISREG(info.st_mode) || info.st_size < 0 || uint64_t(info.st_size) != publication.PayloadBytes)
        throw std::runtime_error("Unexpected snapshot payload length before publication");
    Impl->Stage(EStage::PayloadFileSynced);
    Require(renameat(Impl->Directory.Value, temp.c_str(),
        Impl->Directory.Value, publication.PayloadFile.c_str()) == 0, "publish snapshot payload");
    Impl->Stage(EStage::PayloadRenamed);
    // The sidecar's rename follows, and one directory sync covers both.
}

void TDurableState::BeginSnapshotTimings(const TPublication& publication) const
{
    Impl->Timings = {};
    Impl->Timings.Index = publication.SnapshotIndex;
    Impl->TimingThread = std::this_thread::get_id();
    Impl->StageMark = std::chrono::steady_clock::now();
    Impl->TimeStages = true;
}

void TDurableState::WriteSnapshotFiles(TPublication& publication) const
{
    if (publication.PayloadSource) WriteSnapshotPayload(publication);
    const auto& snapshotToPersist = *publication.Snapshot;
    const auto snapshotEncoding = PrepareSnapshotEncoding(snapshotToPersist);
    publication.ImageBytes = SnapshotEncodingSize(*snapshotEncoding);
    const auto snapshotTemp = publication.SnapshotFile + ".tmp";
    TFd snapshot(openat(Impl->Directory.Value, snapshotTemp.c_str(),
        O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
    Require(snapshot.Value >= 0, "create durable snapshot image");
    struct stat snapshotInfo;
    Require(fstat(snapshot.Value, &snapshotInfo) == 0, "stat durable snapshot image");
    if (!S_ISREG(snapshotInfo.st_mode)) throw std::runtime_error("Invalid durable snapshot image type");
    Impl->Stage(EStage::SnapshotTempCreated);
    std::array<char, 64 * 1024> chunk{};
    TSha256DigestBuilder snapshotDigest;
    for (uint64_t offset = 0; offset < publication.ImageBytes;) {
        const auto count = size_t(std::min<uint64_t>(chunk.size(), publication.ImageBytes - offset));
        CopySnapshotEncodingRange(snapshotToPersist, *snapshotEncoding, offset, chunk.data(), count);
        snapshotDigest.Update(std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(chunk.data()), count));
        WriteAll(snapshot.Value, chunk.data(), count);
        offset += count;
    }
    Require(fstat(snapshot.Value, &snapshotInfo) == 0, "stat completed durable snapshot image");
    if (!S_ISREG(snapshotInfo.st_mode) || snapshotInfo.st_size < 0 ||
        uint64_t(snapshotInfo.st_size) != publication.ImageBytes)
        throw std::runtime_error("Unexpected durable snapshot length after write");
    Impl->Stage(EStage::SnapshotWritten);
    publication.ImageDigest = snapshotDigest.Finish();
    Sync(snapshot.Value);
    Impl->Stage(EStage::SnapshotFileSynced);
    Require(renameat(Impl->Directory.Value, snapshotTemp.c_str(),
        Impl->Directory.Value, publication.SnapshotFile.c_str()) == 0, "publish durable snapshot image");
    Impl->Stage(EStage::SnapshotRenamed);
    publication.SnapshotFilesWritten = true;
}

void TDurableState::ExecutePublication(TPublication& publication) const
{
    const bool snapshotDirectoryChanged = publication.WriteSnapshot;
    bool logDirectoryChanged = false;
    if (publication.WriteSnapshot && !publication.SnapshotFilesWritten) {
        BeginSnapshotTimings(publication);
        WriteSnapshotFiles(publication);
    }

    if (publication.RewriteLog) {
        const auto logTemp = LogTempName(Impl->File, publication.LogGeneration);
        const auto logFile = LogImageName(Impl->File, publication.LogGeneration);
        TFd log(openat(Impl->Directory.Value, logTemp.c_str(),
            O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
        Require(log.Value >= 0, "create durable log generation");
        struct stat logInfo;
        Require(fstat(log.Value, &logInfo) == 0, "stat durable log generation");
        if (!S_ISREG(logInfo.st_mode)) throw std::runtime_error("Invalid durable log generation type");
        Impl->Stage(EStage::LogTempCreated);
        WriteAll(log.Value, publication.LogRecords.data(), publication.LogRecords.size());
        Impl->Stage(EStage::LogWritten);
        Sync(log.Value);
        Impl->Stage(EStage::LogFileSynced);
        Require(renameat(Impl->Directory.Value, logTemp.c_str(),
            Impl->Directory.Value, logFile.c_str()) == 0, "publish durable log generation");
        Impl->Stage(EStage::LogRenamed);
        logDirectoryChanged = true;
    } else if (publication.AppendLog) {
        const auto logFile = LogImageName(Impl->File, publication.LogGeneration);
        TFd log(openat(Impl->Directory.Value, logFile.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC | O_NOFOLLOW));
        Require(log.Value >= 0, "open durable log for append");
        struct stat logInfo;
        Require(fstat(log.Value, &logInfo) == 0, "stat durable log for append");
        if (!S_ISREG(logInfo.st_mode) || logInfo.st_size < 0 ||
            uint64_t(logInfo.st_size) != publication.LogBytesBefore)
            throw std::runtime_error("Durable log length changed before append");
        Impl->Stage(EStage::LogAppendStarted);
        WriteAll(log.Value, publication.LogRecords.data(), publication.LogRecords.size());
        Impl->Stage(EStage::LogAppendWritten);
        // The generation already exists and only its appended bytes and length
        // changed. Keep full fsync for newly-created files and namespace changes.
        SyncFileData(log.Value);
        Impl->Stage(EStage::LogAppendFileSynced);
    }
    // Persist all renamed sidecars together, before the manifest can refer to
    // them. This needs one directory sync even when both were replaced.
    if (snapshotDirectoryChanged || logDirectoryChanged) {
        Sync(Impl->Directory.Value);
        if (snapshotDirectoryChanged) Impl->Stage(EStage::SnapshotDirectorySynced);
        if (logDirectoryChanged) Impl->Stage(EStage::LogDirectorySynced);
    }
    const auto logChecksumValue = ~publication.LogChecksumState;

    TFd temp(openat(Impl->Directory.Value, Impl->Temp.c_str(),
                    O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600));
    Require(temp.Value >= 0, "create durable temporary image");
    Impl->Stage(EStage::TempCreated);
    constexpr size_t PayloadOffset = CommitMagic.size() + 8 + 4;
    std::array<uint8_t, PayloadOffset> header{};
    const auto& magic = publication.PayloadFile.empty() ? CompactionCertificateMagic : PayloadFileMagic;
    std::copy(magic.begin(), magic.end(), header.begin());
    WriteAll(temp.Value, header.data(), header.size());

    NSnapshotCodec::TChecksum checksum;
    auto updateChecksum = [&](const uint8_t* data, size_t size) {
        checksum.Update(data, size);
    };
    updateChecksum(magic.data(), magic.size());
    uint64_t payloadLength = 0;
    bool payloadStarted = false;
    auto writePayload = [&](const void* data, size_t size) {
        if (size > UINT64_MAX - payloadLength)
            throw std::length_error("Durable state image exceeds format size limit");
        WriteAll(temp.Value, data, size);
        updateChecksum(static_cast<const uint8_t*>(data), size);
        payloadLength += size;
        if (!payloadStarted && size) {
            payloadStarted = true;
            Impl->Stage(EStage::PayloadStarted);
        }
    };
    auto writeInteger = [&](uint64_t value, unsigned width) {
        uint8_t encoded[8];
        for (unsigned i = 0; i < width; ++i) encoded[i] = uint8_t(value >> (8 * i));
        writePayload(encoded, width);
    };

    writeInteger(publication.CurrentTerm, 8);
    writeInteger(publication.VotedFor, 4);
    writeInteger(publication.LogCount, 8);
    writeInteger(publication.CommitIndex, 8);
    writeInteger(publication.Voters.size(), 4);
    for (auto id : publication.Voters) writeInteger(id, 4);
    writeInteger(publication.SnapshotIndex, 8);
    writeInteger(publication.SnapshotTerm, 8);
    writeInteger(publication.ImageBytes, 8);
    writePayload(publication.ImageDigest.data(), publication.ImageDigest.size());
    writeInteger(publication.LogGeneration, 8);
    writeInteger(publication.LogBytes, 8);
    writeInteger(logChecksumValue, 4);
    writeInteger(publication.GenerationReference.has_value(), 4);
    if (publication.GenerationReference) {
        const auto& reference = *publication.GenerationReference;
        writeInteger(reference.SnapshotIndex, 8);
        writeInteger(reference.DataBytes, 8);
        writePayload(reference.DataSha256.data(), reference.DataSha256.size());
        writeInteger(reference.Id.size(), 4);
        writePayload(reference.Id.data(), reference.Id.size());
    }
    writePayload(publication.Certificate.data(), publication.Certificate.size());
    if (!publication.PayloadFile.empty()) {
        // Its name follows the sidecar's; length and CRC-32 bind it.
        writeInteger(publication.PayloadBytes, 8);
        writeInteger(publication.PayloadChecksum, 4);
    }

    std::array<uint8_t, 12> encodedHeader{};
    for (unsigned i = 0; i < 8; ++i) encodedHeader[i] = uint8_t(payloadLength >> (8 * i));
    const auto checksumValue = checksum.Finish();
    for (unsigned i = 0; i < 4; ++i) encodedHeader[8 + i] = uint8_t(checksumValue >> (8 * i));
    WriteAtAll(temp.Value, encodedHeader.data(), encodedHeader.size(), off_t(CompactionCertificateMagic.size()));
    Impl->Stage(EStage::Written);
    Sync(temp.Value);
    Impl->Stage(EStage::FileSynced);
    Require(renameat(Impl->Directory.Value, Impl->Temp.c_str(),
                     Impl->Directory.Value, Impl->File.c_str()) == 0, "publish durable image");
    Impl->Stage(EStage::Renamed);
    Sync(Impl->Directory.Value);
    Impl->Stage(EStage::DirectorySynced);
    if (publication.WriteSnapshot) Impl->TimeStages = false;
}

void TDurableState::ApplyPublication(const TPublication& publication)
{
    ApplyCounters(publication);
    const auto began = std::chrono::steady_clock::now();
    RemoveReplacedFiles(publication);
    if (publication.WriteSnapshot) Impl->Timings.RemoveReplaced = std::chrono::steady_clock::now() - began;
}


void TDurableState::ApplyCounters(const TPublication& publication)
{
    Impl->PublishedSnapshotFile = publication.SnapshotFile;
    Impl->ReplaceSnapshotImage = false;
    Impl->PublishedSnapshotBytes = publication.ImageBytes;
    Impl->PublishedSnapshotDigest = publication.ImageDigest;
    Impl->PublishedPayloadFile = publication.PayloadFile;
    Impl->PublishedPayloadBytes = publication.PayloadBytes;
    Impl->PublishedPayloadChecksum = publication.PayloadChecksum;
    Impl->LogGeneration = publication.LogGeneration;
    Impl->LogBytes = publication.LogBytes;
    Impl->LogChecksum = ~publication.LogChecksumState;
    Impl->LogChecksumState = publication.LogChecksumState;
    Impl->PublishedLogCount = publication.LogCount - publication.DroppedEntries;
    Impl->ForceLogGeneration = false;
}

void TDurableState::RemoveReplacedFiles(const TPublication& publication) const
{
    const auto& previousSnapshotFile = publication.PreviousSnapshotFile;
    if (!previousSnapshotFile.empty() && previousSnapshotFile != publication.SnapshotFile &&
        unlinkat(Impl->Directory.Value, previousSnapshotFile.c_str(), 0) == 0)
        Sync(Impl->Directory.Value);
    const auto& previousPayloadFile = publication.PreviousPayloadFile;
    if (!previousPayloadFile.empty() && previousPayloadFile != publication.PayloadFile &&
        unlinkat(Impl->Directory.Value, previousPayloadFile.c_str(), 0) == 0)
        Sync(Impl->Directory.Value);
    const auto& previousLogFile = publication.PreviousLogFile;
    if (!previousLogFile.empty() && previousLogFile != LogImageName(Impl->File, publication.LogGeneration) &&
        unlinkat(Impl->Directory.Value, previousLogFile.c_str(), 0) == 0)
        Sync(Impl->Directory.Value);
}
#endif
const TDurableState::TSnapshotPublicationTimings& TDurableState::LastSnapshotPublicationTimings() const
{
    return Impl->Timings;
}

void TDurableState::Commit()
{
    try { Publish(); }
    catch (const std::exception& error) {
        std::cerr << "Fatal durable storage error: " << error.what() << '\n';
        std::terminate();
    } catch (...) { std::terminate(); }
}

void TDurableState::Append(TMessageHolder<TLogEntry> entry)
{
    Stage(std::move(entry));
    Commit();
}

void TDurableState::AppendDeferred(TMessageHolder<TLogEntry> entry)
{
    // Publish() appends every record past PublishedLogCount with one sync.
    Stage(std::move(entry));
}

uint64_t TDurableState::DurableIndex() const
{
#ifdef __linux__
    if (Impl->Async) return std::min<uint64_t>(Impl->DurableLastIndex.load(), LastLogIndex);
#endif
    return std::min<uint64_t>(SnapshotIndex + Impl->PublishedLogCount, LastLogIndex);
}

uint64_t TDurableState::PreparedIndex() const
{
    return std::min<uint64_t>(SnapshotIndex + Impl->PublishedLogCount, LastLogIndex);
}

void TDurableState::Flush()
{
    // Asynchronously, prepared entries are on their way: publish only what is
    // not prepared yet, or a caller waiting for durability would spin.
    if (SnapshotIndex + Impl->PublishedLogCount < LastLogIndex) Commit();
}

void TDurableState::Stage(TMessageHolder<TLogEntry> entry)
{
    if (LastLogIndex >= uint64_t(INT64_MAX)) throw std::overflow_error("Raft log index exhausted");
    auto cloned = Clone(std::move(entry));
    if (!cloned->Term || cloned->Term < LastLogTerm || cloned->Term > CurrentTerm)
        throw std::invalid_argument("Raft log entry term outside current log range");
    Impl->Log.push_back(std::move(cloned));
    LastLogIndex = SnapshotIndex + Impl->Log.size();
    LastLogTerm = Impl->Log.back()->Term;
}

void TDurableState::AppendBatch(const std::vector<TMessageHolder<TLogEntry>>& entries)
{
    AppendBatchAndCommit(entries, CommitIndex);
}

void TDurableState::AppendBatchAndCommit(
        const std::vector<TMessageHolder<TLogEntry>>& entries, uint64_t commitIndex)
{
    if (LastLogIndex > uint64_t(INT64_MAX))
        throw std::overflow_error("Raft log index exhausted");
    ReplaceSuffixAndAppendBatch(LastLogIndex + 1, entries, commitIndex);
}

void TDurableState::ReplaceSuffixAndAppendBatch(uint64_t firstIndex,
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
    if (firstIndex > LastLogIndex && entries.empty() && commitIndex == CommitIndex) return;

    const auto prefixSize = size_t(firstIndex - SnapshotIndex - 1);
    if (prefixSize > Impl->Log.size())
        throw std::logic_error("Invalid durable Raft suffix replacement index");
    if (entries.size() > Impl->Log.max_size() - prefixSize)
        throw std::length_error("Durable log is too large for this platform");

    std::vector<TMessageHolder<TLogEntry>> cloned;
    cloned.reserve(entries.size());
    auto previousTerm = prefixSize ? Impl->Log[prefixSize - 1]->Term : SnapshotTerm;
    for (const auto& entry : entries) {
        auto copy = Clone(entry);
        if (!copy->Term || copy->Term < previousTerm || copy->Term > CurrentTerm)
            throw std::invalid_argument("Raft log entry term outside current log range");
        previousTerm = copy->Term;
        cloned.push_back(std::move(copy));
    }
    ReserveForAppend(Impl->Log, prefixSize + cloned.size());
    Impl->Log.resize(prefixSize);
    for (auto& entry : cloned) Impl->Log.push_back(std::move(entry));

    if (firstIndex <= LastLogIndex) Impl->ForceLogGeneration = true;
    LastLogIndex = SnapshotIndex + Impl->Log.size();
    LastLogTerm = Impl->Log.empty() ? SnapshotTerm : Impl->Log.back()->Term;
    CommitIndex = commitIndex;
    Commit();
}

void TDurableState::RemoveLast()
{
    if (Impl->Log.empty()) return;
    if (LastLogIndex <= CommitIndex)
        throw std::logic_error("Cannot remove a committed log entry");
    Impl->Log.pop_back();
    Impl->ForceLogGeneration = true;
    LastLogIndex = SnapshotIndex + Impl->Log.size();
    LastLogTerm = Impl->Log.empty() ? SnapshotTerm : Impl->Log.back()->Term;
    Commit();
}

TMessageHolder<TLogEntry> TDurableState::Get(int64_t index) const
{
    if (index < 1 || uint64_t(index) <= SnapshotIndex || uint64_t(index) > LastLogIndex) return {};
    return Clone(Impl->Log[index - SnapshotIndex - 1]);
}

uint64_t TDurableState::RetainedLogTerm(int64_t index) const {
    if (index < 1 || uint64_t(index) <= SnapshotIndex || uint64_t(index) > LastLogIndex) return 0;
    return Impl->Log[index - SnapshotIndex - 1]->Term;
}
uint64_t TDurableState::RetainedLogFlags(int64_t index) const {
    if (index < 1 || uint64_t(index) <= SnapshotIndex || uint64_t(index) > LastLogIndex)
        throw std::out_of_range("Missing retained log entry");
    return Impl->Log[index - SnapshotIndex - 1]->Flags;
}

std::shared_ptr<const TSnapshot> TDurableState::GetSnapshot() const { return Impl->Snapshot; }

std::optional<TApplicationSnapshotGenerationReference>
TDurableState::GetApplicationSnapshotGenerationReference() const {
    return Impl->SnapshotGenerationReference;
}

std::optional<TSnapshotCompactionCertificate> TDurableState::GetSnapshotCompactionCertificate() const {
    return Impl->SnapshotCertificate;
}

void TDurableState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    if (!snapshot) throw std::invalid_argument("Missing Raft snapshot");
    if (generation && !permit.VerifiedGeneration(*generation, *snapshot))
        ValidateApplicationSnapshotGenerationReference(*generation, *snapshot);
    if (permit.LocalCompaction() && !generation) {
        InstallLocalCompaction(std::move(snapshot), std::move(certificate));
        return;
    }
    if (certificate) ValidateSnapshotCompactionCertificate(*certificate, snapshot->Index, snapshot->Term);
    ValidateSnapshot(*snapshot);
    InstallValidatedSnapshot(std::move(snapshot), std::move(generation), std::move(certificate));
}

void TDurableState::InstallSnapshot(const TSnapshot& snapshot) {
    InstallSnapshotImpl(snapshot, false);
}

void TDurableState::InstallRaftSnapshot(const TSnapshot& snapshot,
        const TRaftInstallSnapshotPermit&) {
    InstallSnapshotImpl(snapshot, true);
}

void TDurableState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit&) {
    InstallSnapshotImpl(std::move(snapshot));
}

void TDurableState::InstallRaftSnapshot(std::shared_ptr<const TSnapshot> snapshot,
        const TRaftInstallSnapshotPermit& permit,
        std::optional<TApplicationSnapshotGenerationReference> generation) {
    if (!snapshot) throw std::invalid_argument("Missing Raft snapshot");
    if (generation && !permit.VerifiedGeneration(*generation, *snapshot))
        ValidateApplicationSnapshotGenerationReference(*generation, *snapshot);
    ValidateSnapshot(*snapshot);
    InstallValidatedSnapshot(std::move(snapshot), std::move(generation));
}

void TDurableState::InstallSnapshotImpl(const TSnapshot& snapshot, bool configurationHistoryValidated) {
    ValidateSnapshot(snapshot);
    TSnapshot image = snapshot;
    if (!configurationHistoryValidated) PreserveStableSnapshotIdentity(Impl->Snapshot.get(), image);
    ValidateSnapshot(image);
    InstallValidatedSnapshot(std::make_shared<const TSnapshot>(std::move(image)));
}

void TDurableState::InstallSnapshotImpl(std::shared_ptr<const TSnapshot> saved,
        std::optional<TApplicationSnapshotGenerationReference> generation) {
    if (!saved) throw std::invalid_argument("Missing Raft snapshot");
    if (generation) ValidateApplicationSnapshotGenerationReference(*generation, *saved);
    ValidateSnapshot(*saved);
    InstallValidatedSnapshot(std::move(saved), std::move(generation));
}

void TDurableState::InstallValidatedSnapshot(std::shared_ptr<const TSnapshot> saved,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    // Anything but a local compaction publishes a pending one first: its
    // switch must not carry another snapshot's state.
    if (Impl->Pending) CompletePendingCompaction();
    ApplyValidatedSnapshot(std::move(saved), std::move(generation), std::move(certificate));
    Commit(); // Atomically publishes hard state, snapshot and the selected suffix.
}

void TDurableState::ApplyValidatedSnapshot(std::shared_ptr<const TSnapshot> saved,
        std::optional<TApplicationSnapshotGenerationReference> generation,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    if (!SnapshotCompatibleWithVoterBinding(*saved, Impl->Voters))
        throw std::invalid_argument("Snapshot is incompatible with the persisted voter binding");
    if (saved->Index <= SnapshotIndex || saved->Term < SnapshotTerm || saved->Term > CurrentTerm)
        throw std::invalid_argument("Obsolete or future durable snapshot");
    if (saved->Index <= CommitIndex &&
        (saved->Index > LastLogIndex || LogTerm(saved->Index) != saved->Term))
        throw std::invalid_argument("Snapshot would discard committed log entries");
    std::vector<TMessageHolder<TLogEntry>> suffix;
    if (saved->Index <= LastLogIndex && LogTerm(saved->Index) == saved->Term)
        suffix.assign(Impl->Log.begin() + (saved->Index - SnapshotIndex), Impl->Log.end());
    Impl->Log.swap(suffix);
    Impl->ForceLogGeneration = true;
    Impl->Snapshot = std::move(saved);
    Impl->SnapshotGenerationReference = std::move(generation);
    Impl->SnapshotCertificate = std::move(certificate);
    SnapshotIndex = Impl->Snapshot->Index;
    SnapshotTerm = Impl->Snapshot->Term;
    LastLogIndex = SnapshotIndex + Impl->Log.size();
    LastLogTerm = Impl->Log.empty() ? SnapshotTerm : Impl->Log.back()->Term;
    CommitIndex = std::max(CommitIndex, SnapshotIndex);
}

void TDurableState::InstallLocalCompaction(std::shared_ptr<const TSnapshot> saved,
        std::optional<TSnapshotCompactionCertificate> certificate) {
    if (!saved) throw std::invalid_argument("Missing Raft snapshot");
    if (certificate) ValidateSnapshotCompactionCertificate(*certificate, saved->Index, saved->Term);
    ValidateSnapshot(*saved);
#ifdef __linux__
    if (Impl->Pending) CompletePendingCompaction();
    // Background publication needs a compaction of retained, already
    // prepared entries, files of new names, and no full log rewrite due.
    const bool retained = saved->Index > SnapshotIndex && saved->Index <= LastLogIndex &&
        LogTerm(saved->Index) == saved->Term && saved->Index - SnapshotIndex <= Impl->PublishedLogCount;
    bool async = Impl->AsyncCompaction && retained && !Impl->ForceLogGeneration;
    TPublication files;
    if (async) {
        files.SnapshotFile = SnapshotImageName(Impl->File, saved->Index, saved->Term);
        if (files.SnapshotFile == Impl->PublishedSnapshotFile) async = false;
    }
    if (async) {
        std::lock_guard lock(Impl->QueueMutex);
        async = !Impl->PendingRemovals.contains(files.SnapshotFile);
    }
    if (!async) {
        InstallValidatedSnapshot(std::move(saved), {}, std::move(certificate));
        return;
    }
    auto pending = std::make_unique<TImpl::TPendingCompaction>();
    pending->PublishedSnapshot = Impl->Snapshot;
    pending->PublishedIndex = SnapshotIndex;
    pending->PublishedTerm = SnapshotTerm;
    pending->PublishedCertificate = Impl->SnapshotCertificate;
    pending->PublishedGenerationReference = Impl->SnapshotGenerationReference;
    pending->DroppedEntries = size_t(saved->Index - SnapshotIndex);
    ApplyValidatedSnapshot(saved, {}, std::move(certificate));
    // The published log generation still holds the compacted entries.
    Impl->ForceLogGeneration = false;
    Impl->PublishedLogCount -= pending->DroppedEntries;
    files.WriteSnapshot = true;
    files.SnapshotIndex = saved->Index;
    files.Snapshot = saved;
    const auto& source = saved->DataSource;
    const auto* payloadFile = dynamic_cast<const ISnapshotDataFile*>(source.get());
    const auto* payloadChecksum = dynamic_cast<const ISnapshotDataChecksum*>(source.get());
    // A capture held in memory (ISnapshotDataHeldCapture) is written to its
    // payload file by the writer thread below, off the Raft worker.
    const bool held = dynamic_cast<const ISnapshotDataHeldCapture*>(source.get());
    if (Impl->AdoptPayload && (payloadFile || held) && payloadChecksum && source->Size() > 0) {
        files.PayloadSource = source;
        files.PayloadFile = PayloadNameFor(Impl->File, files.SnapshotFile);
        files.PayloadBytes = source->Size();
        // A held capture's checksum is computed as the writer thread copies it.
        if (!held) files.PayloadChecksum = payloadChecksum->PayloadChecksum();
        files.Snapshot = std::make_shared<const TSnapshot>(SnapshotMetadataOnly(*saved));
    }
    pending->Files = std::move(files);
    Impl->Pending = std::move(pending);
    if (!Impl->Manual) {
        auto* job = Impl->Pending.get();
        job->Writer = std::thread([this, job] {
#ifdef __linux__
            pthread_setname_np(pthread_self(), "raft-snapshot");
#endif
            try { WriteSnapshotFiles(job->Files); }
            catch (...) { job->Error = std::current_exception(); }
            job->Ready = true;
        });
    }
#else
    InstallValidatedSnapshot(std::move(saved), {}, std::move(certificate));
#endif
}

bool TDurableState::HasPendingCompaction() const {
#ifdef __linux__
    return bool(Impl->Pending);
#else
    return false;
#endif
}

#ifdef __linux__
void TDurableState::WaitPendingCompactionFiles() {
    auto& pending = *Impl->Pending;
    if (pending.Writer.joinable()) pending.Writer.join();
    else if (!pending.Ready) {
        try { WriteSnapshotFiles(pending.Files); }
        catch (...) { pending.Error = std::current_exception(); }
        pending.Ready = true;
    }
    // The files of a compaction failed to write or sync. The store cannot
    // switch to them, and the in-memory state already dropped the compacted
    // entries, so it cannot continue either: stop, like any storage error.
    // Retrying is not safe after a failed fsync (the kernel may have dropped
    // the dirty pages); what is on disk still holds the previous snapshot.
    if (pending.Error) {
        try { std::rethrow_exception(pending.Error); }
        catch (const std::exception& error) {
            std::cerr << "Fatal durable storage error: " << error.what() << '\n';
        } catch (...) { }
        std::terminate();
    }
}

void TDurableState::CompletePendingCompaction() {
    WaitPendingCompactionFiles();
    Commit();  // Folds the switch in.
}
#else
void TDurableState::WaitPendingCompactionFiles() {}
void TDurableState::CompletePendingCompaction() {}
#endif

bool TDurableState::ExecutePendingCompactionFiles() {
#ifdef __linux__
    if (!Impl->Manual) throw std::logic_error("ExecutePendingCompactionFiles needs TOptions::ManualExecution");
    if (!Impl->Pending || Impl->Pending->Ready) return false;
    WaitPendingCompactionFiles();
    return true;
#else
    return false;
#endif
}

void TDurableState::PublishPendingSnapshot() {
#ifdef __linux__
    if (Impl->Pending && Impl->Pending->Ready) Commit();
#endif
}

std::vector<uint32_t> TDurableState::GetBoundVoters() const { return Impl->Voters; }

bool TDurableState::HasUnboundRecoveredState() const {
    return Impl->Recovered && Impl->Voters.empty();
}

void TDurableState::MarkRaftStarted() { Impl->RaftStarted = true; }

void TDurableState::BindVoters(const std::vector<uint32_t>& voters) {
    ValidateVoterBinding(*this, Impl->Voters, voters);
    if (Impl->Voters == voters) return;
    Impl->Voters = voters;
    Commit(); // Bind before acknowledging any vote/replication traffic.
}

void TDurableState::ValidateTrustedLegacyVoterBaseline(const std::vector<uint32_t>& voters) const {
    ValidateFixedVoters(voters);
    if (Impl->RaftStarted)
        throw std::invalid_argument("Trusted legacy voter migration must happen before Raft startup");
    if (!Impl->Voters.empty()) {
        if (Impl->Voters == voters) return;
        throw std::invalid_argument("Durable voter binding already exists");
    }
    if (!CurrentTerm || LastLogIndex > uint64_t(INT64_MAX) || SnapshotIndex > LastLogIndex ||
        LastLogIndex - SnapshotIndex != Impl->Log.size())
        throw std::invalid_argument("Invalid legacy state bounds");
    if (!Impl->Recovered)
        throw std::invalid_argument("Trusted legacy baseline is only for recovered state");
    if (VotedFor && !std::binary_search(voters.begin(), voters.end(), VotedFor))
        throw std::invalid_argument("Stored vote is outside the trusted voter baseline");

    if (Impl->Snapshot) {
        const auto& snapshot = *Impl->Snapshot;
        ValidateSnapshot(snapshot);
        if (snapshot.HasConfigurationMetadata() || snapshot.Index != SnapshotIndex ||
            snapshot.Term != SnapshotTerm || snapshot.Term > CurrentTerm || snapshot.Voters != voters)
            throw std::invalid_argument("Legacy snapshot does not match the trusted voter baseline");
    } else if (SnapshotIndex || SnapshotTerm) {
        throw std::invalid_argument("Legacy compacted state is missing its snapshot");
    }

    auto previousTerm = SnapshotTerm;
    for (uint64_t index = SnapshotIndex + 1; index <= LastLogIndex; ++index) {
        if (RetainedLogFlags(index) & TLogEntry::EConfiguration)
            throw std::invalid_argument("Configuration log migration requires an explicit history baseline");
        const auto term = RetainedLogTerm(index);
        if (!term || term < previousTerm || term > CurrentTerm)
            throw std::invalid_argument("Invalid legacy log term sequence");
        previousTerm = term;
    }
    if (LastLogTerm != previousTerm)
        throw std::invalid_argument("Legacy log last term mismatch");
}

bool TDurableState::CanBindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters,
        std::string* reason) const {
    if (reason) reason->clear();
    try {
        ValidateTrustedLegacyVoterBaseline(voters);
        return true;
    } catch (const std::exception& error) {
        if (reason) *reason = error.what();
        return false;
    } catch (...) {
        if (reason) *reason = "Unknown trusted legacy voter baseline validation failure";
        return false;
    }
}

void TDurableState::BindVotersFromTrustedBaseline(const std::vector<uint32_t>& voters) {
    ValidateTrustedLegacyVoterBaseline(voters);
    if (Impl->Voters == voters) return;

    // Persist the operator-supplied baseline before Raft can serve votes or
    // install configuration snapshots against it.
    Impl->Voters = voters;
    Commit();
}

namespace {
TConfigurationHistory TrustedSnapshotHistory(const TSnapshot& snapshot,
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

void AddSnapshotVoters(const TConfigurationHistory& history, std::vector<uint32_t>& voters) {
    for (const auto& transition : history.ConfigurationTransitions()) {
        voters.insert(voters.end(), transition.OldVoters.begin(), transition.OldVoters.end());
        voters.insert(voters.end(), transition.NewVoters.begin(), transition.NewVoters.end());
    }
    voters.insert(voters.end(), history.OldVoters().begin(), history.OldVoters().end());
    voters.insert(voters.end(), history.NewVoters().begin(), history.NewVoters().end());
}
}

void TDurableState::ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) const {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex, nullptr);
}

void TDurableState::ValidateTrustedLegacyVoterHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory* trustedHistory) const {
    ValidateFixedVoters(voters);
    if (Impl->RaftStarted)
        throw std::invalid_argument("Trusted legacy history migration must happen before Raft startup");
    if (!Impl->Voters.empty())
        throw std::invalid_argument("Trusted legacy history migration requires an unbound store");
    if (!Impl->Recovered)
        throw std::invalid_argument("Trusted legacy history migration is only for recovered state");
    if (!CurrentTerm || LastLogIndex > uint64_t(INT64_MAX) || SnapshotIndex > LastLogIndex ||
        LastLogIndex - SnapshotIndex != Impl->Log.size() || commitIndex < SnapshotIndex ||
        commitIndex > LastLogIndex || commitIndex < CommitIndex)
        throw std::invalid_argument("Invalid trusted history migration boundaries");

    TConfigurationHistory baseline = TConfigurationHistory::Stable(
        voters, 0, 0, SnapshotIndex, SnapshotTerm);
    std::vector<uint32_t> historicalVoters = voters;
    TSnapshot trustedBoundary;
    bool hasTrustedBoundary = false;
    if (Impl->Snapshot) {
        const auto& snapshot = *Impl->Snapshot;
        ValidateSnapshot(snapshot);
        if (snapshot.Index != SnapshotIndex || snapshot.Term != SnapshotTerm || snapshot.Term > CurrentTerm)
            throw std::invalid_argument("Legacy snapshot boundary mismatch");
        if (trustedHistory) {
            ValidateSnapshotAgainstTrustedConfigurationHistory(snapshot, voters, *trustedHistory);
            baseline = *trustedHistory;
            trustedBoundary = trustedHistory->MakeSnapshot({});
            hasTrustedBoundary = true;
        } else {
            baseline = TrustedSnapshotHistory(snapshot, voters);
        }
        AddSnapshotVoters(baseline, historicalVoters);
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
        if (entry->Flags == TLogEntry::EConfiguration) {
            (void)DecodeConfigurationEntry(entry);
        } else if (entry->Flags == TLogEntry::EIdempotent) {
            (void)DecodeIdempotentLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EIdempotencyControl) {
            (void)DecodeIdempotencyControlLogEntry(entry);
        } else if (entry->Flags == TLogEntry::ECompactionCertificate) {
            (void)DecodeCompactionCertificateLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EMembershipTarget) {
            (void)DecodeMembershipTargetLogEntry(entry);
        } else if (entry->Flags != TLogEntry::ENone && entry->Flags != TLogEntry::EStub) {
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

bool TDurableState::CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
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

void TDurableState::BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex) {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex);
    Impl->Voters = voters;
    CommitIndex = commitIndex;
    Commit();
}

bool TDurableState::CanBindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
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

void TDurableState::BindVotersFromTrustedHistory(const std::vector<uint32_t>& voters,
        uint64_t commitIndex, const TConfigurationHistory& history) {
    ValidateTrustedLegacyVoterHistory(voters, commitIndex, &history);
#ifdef __linux__
    if (Impl->Pending) CompletePendingCompaction();
#endif
    auto enriched = SnapshotWithTrustedConfigurationHistory(*Impl->Snapshot, voters, history);
    Impl->Snapshot = std::make_shared<const TSnapshot>(std::move(enriched));
    Impl->ReplaceSnapshotImage = true;
    Impl->Voters = voters;
    CommitIndex = commitIndex;
    Commit();
}

namespace {
void RequireExistingLegacyDiskFiles(const std::string& base, uint32_t nodeId) {
    const auto suffix = "." + std::to_string(nodeId);
    const std::array<std::string, 3> paths{
        base + ".entries" + suffix, base + ".index" + suffix, base + ".state" + suffix};
    const auto existing = std::count_if(paths.begin(), paths.end(),
        [](const auto& path) { return std::filesystem::exists(path); });
    if (existing != 3)
        throw std::runtime_error(existing ? "Incomplete legacy TDiskState files" : "Legacy TDiskState store does not exist");
}

TLegacyDiskStateMigrationInfo InspectLegacyDiskState(const IState& source, uint32_t nodeId,
        const std::vector<uint32_t>& voters, uint64_t commitIndex) {
    ValidateFixedVoters(voters);
    if (!nodeId || !std::binary_search(voters.begin(), voters.end(), nodeId))
        throw std::invalid_argument("The migrated node must belong to the trusted voter set");
    if (!source.CurrentTerm || source.LastLogIndex > uint64_t(INT64_MAX) ||
        source.SnapshotIndex > source.LastLogIndex || source.SnapshotTerm > source.CurrentTerm ||
        source.LastLogTerm > source.CurrentTerm || commitIndex < source.SnapshotIndex ||
        commitIndex > source.LastLogIndex)
        throw std::invalid_argument("Invalid legacy disk state migration boundaries");
    if (source.HasTrustedCommitIndex() && source.CommitIndex != commitIndex)
        throw std::invalid_argument("Supplied commit boundary differs from versioned disk metadata");
    const auto boundVoters = source.GetBoundVoters();
    if (!boundVoters.empty() && boundVoters != voters)
        throw std::invalid_argument("Supplied voter baseline differs from versioned disk metadata");

    auto baseline = TConfigurationHistory::Stable(voters, 0, 0, 0, 0);
    std::vector<uint32_t> historicalVoters = voters;
    const auto snapshot = source.GetSnapshot();
    if (snapshot) {
        ValidateSnapshot(*snapshot);
        if (snapshot->Index != source.SnapshotIndex || snapshot->Term != source.SnapshotTerm ||
            snapshot->Term > source.CurrentTerm)
            throw std::invalid_argument("Legacy snapshot boundary mismatch");
        baseline = TrustedSnapshotHistory(*snapshot, voters);
        AddSnapshotVoters(baseline, historicalVoters);
    } else if (source.SnapshotIndex || source.SnapshotTerm) {
        throw std::invalid_argument("Compacted legacy state is missing its snapshot");
    }

    uint64_t previousTerm = source.SnapshotTerm;
    for (uint64_t index = source.SnapshotIndex + 1; index <= source.LastLogIndex; ++index) {
        const auto entry = source.Get(static_cast<int64_t>(index));
        if (!entry) throw std::invalid_argument("Missing legacy log entry");
        ValidateMessageTree(entry);
        if (entry->Flags == TLogEntry::EConfiguration) {
            (void)DecodeConfigurationEntry(entry);
        } else if (entry->Flags == TLogEntry::EIdempotent) {
            (void)DecodeIdempotentLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EIdempotencyControl) {
            (void)DecodeIdempotencyControlLogEntry(entry);
        } else if (entry->Flags == TLogEntry::ECompactionCertificate) {
            (void)DecodeCompactionCertificateLogEntry(entry);
        } else if (entry->Flags == TLogEntry::EMembershipTarget) {
            (void)DecodeMembershipTargetLogEntry(entry);
        } else if (entry->Flags != TLogEntry::ENone && entry->Flags != TLogEntry::EStub) {
            throw std::invalid_argument("Legacy log contains unsupported entry flags");
        }
        if (!entry->Term || entry->Term < previousTerm || entry->Term > source.CurrentTerm)
            throw std::invalid_argument("Invalid legacy log term sequence");
        previousTerm = entry->Term;
    }
    if (source.LastLogTerm != previousTerm)
        throw std::invalid_argument("Legacy last-log term does not match its entries");

    // A vote can name a voter introduced or removed by a retained membership
    // transition, but only committed membership history is trusted here. An
    // uncommitted suffix must not legitimize a persisted vote during migration.
    const auto configuration = ScanConfigurationHistory(source, baseline, commitIndex);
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
    if (source.VotedFor && !std::binary_search(historicalVoters.begin(), historicalVoters.end(), source.VotedFor))
        throw std::invalid_argument("Stored vote is outside the validated membership history");

    return {source.CurrentTerm, source.VotedFor, source.LastLogIndex, source.LastLogTerm,
        commitIndex, source.SnapshotIndex, source.SnapshotTerm};
}

std::filesystem::path NormalizedBase(const std::string& base) {
    if (base.empty()) throw std::invalid_argument("Store base path must not be empty");
    auto path = std::filesystem::absolute(base).lexically_normal();
    auto parent = path.parent_path();
    if (parent.empty()) parent = ".";
    return std::filesystem::weakly_canonical(parent) / path.filename();
}
}

TLegacyDiskStateMigrationInfo CheckLegacyDiskStateMigration(const std::string& legacyBase,
        uint32_t nodeId, const std::vector<uint32_t>& trustedVoters, uint64_t commitIndex,
        TApplicationSnapshotGenerationResolver generationResolver) {
    (void)NormalizedBase(legacyBase);
    RequireExistingLegacyDiskFiles(legacyBase, nodeId);
    TDiskState source(legacyBase, nodeId, {}, false, std::move(generationResolver));
    return InspectLegacyDiskState(source, nodeId, trustedVoters, commitIndex);
}

TLegacyDiskStateMigrationInfo MigrateLegacyDiskState(const std::string& legacyBase,
        const std::string& durableBase, uint32_t nodeId,
        const std::vector<uint32_t>& trustedVoters, uint64_t commitIndex,
        TApplicationSnapshotGenerationResolver generationResolver) {
    const auto finalBase = NormalizedBase(durableBase);
    if (NormalizedBase(legacyBase) == finalBase)
        throw std::invalid_argument("Legacy and durable stores must use different base paths");
    const auto finalBaseName = finalBase.string();
    for (const auto* kind : {"entries", "index", "state"})
        if (std::filesystem::exists(finalBaseName + "." + kind + "." + std::to_string(nodeId)))
            throw std::runtime_error("Legacy storage exists at the migration destination");

    RequireExistingLegacyDiskFiles(legacyBase, nodeId);
    TDiskState source(legacyBase, nodeId, {}, false, generationResolver);
    const auto info = InspectLegacyDiskState(source, nodeId, trustedVoters, commitIndex);
    const auto generation = source.GetApplicationSnapshotGenerationReference();
    std::vector<TMessageHolder<TLogEntry>> entries;
    const auto retainedCount = info.LastLogIndex - info.SnapshotIndex;
    if (retainedCount > entries.max_size())
        throw std::length_error("Legacy log is too large for this platform");
    entries.reserve(size_t(retainedCount));
    for (uint64_t index = info.SnapshotIndex + 1; index <= info.LastLogIndex; ++index)
        entries.push_back(Clone(source.Get(static_cast<int64_t>(index))));

#ifndef __linux__
    throw std::runtime_error("Legacy disk-state migration currently requires Linux");
#else
    auto pattern = (finalBase.parent_path() /
        (finalBase.filename().string() + ".migration.XXXXXX")).string();
    pattern.push_back('\0');
    const auto* createdDirectory = mkdtemp(pattern.data());
    Require(createdDirectory != nullptr, "create migration staging directory");
    const std::filesystem::path stagingDirectory(createdDirectory);
    struct TStagingDirectoryCleanup {
        std::filesystem::path Path;
        ~TStagingDirectoryCleanup() {
            std::error_code ignored;
            std::filesystem::remove_all(Path, ignored);
        }
    } stagingCleanup{stagingDirectory};
    const auto stagingBase = (stagingDirectory / finalBase.filename()).string();
    const auto stagingFile = std::filesystem::path(stagingBase).filename().string() +
        ".durable." + std::to_string(nodeId);

    uint64_t stagingLogGeneration = 0;
    {
        TDurableState destination(stagingBase, nodeId, {}, generationResolver);
        if (destination.Impl->Recovered || !destination.Impl->Log.empty() ||
            destination.Impl->Snapshot || !destination.Impl->Voters.empty() ||
            destination.LastLogIndex || destination.SnapshotIndex || destination.CommitIndex ||
            destination.CurrentTerm != 1 || destination.VotedFor)
            throw std::invalid_argument("Migration destination is not a fresh durable store");
        destination.Impl->Voters = trustedVoters;
        destination.Impl->Snapshot = source.GetSnapshot();
        destination.Impl->SnapshotGenerationReference = generation;
        destination.Impl->SnapshotCertificate = source.GetSnapshotCompactionCertificate();
        destination.SnapshotIndex = info.SnapshotIndex;
        destination.SnapshotTerm = info.SnapshotTerm;
        destination.Impl->Log = std::move(entries);
        destination.CurrentTerm = info.CurrentTerm;
        destination.VotedFor = info.VotedFor;
        destination.LastLogIndex = info.LastLogIndex;
        destination.LastLogTerm = info.LastLogTerm;
        destination.CommitIndex = info.CommitIndex;
        destination.Publish();
        stagingLogGeneration = destination.Impl->LogGeneration;
    }
    {
        TDurableState verified(stagingBase, nodeId, {}, generationResolver);
        if (verified.GetApplicationSnapshotGenerationReference() != generation ||
            verified.CurrentTerm != info.CurrentTerm || verified.VotedFor != info.VotedFor ||
            verified.LastLogIndex != info.LastLogIndex || verified.LastLogTerm != info.LastLogTerm ||
            verified.CommitIndex != info.CommitIndex || verified.GetBoundVoters() != trustedVoters ||
            verified.SnapshotIndex != info.SnapshotIndex || verified.SnapshotTerm != info.SnapshotTerm ||
            bool(verified.GetSnapshot()) != bool(source.GetSnapshot()) ||
            (source.GetSnapshot() && *verified.GetSnapshot() != *source.GetSnapshot()))
            throw std::runtime_error("Migrated durable metadata failed reopen verification");
        for (uint64_t index = info.SnapshotIndex + 1; index <= info.LastLogIndex; ++index) {
            const auto oldEntry = source.Get(static_cast<int64_t>(index));
            const auto newEntry = verified.Get(static_cast<int64_t>(index));
            if (!newEntry || oldEntry->Len != newEntry->Len ||
                memcmp(oldEntry.Mes, newEntry.Mes, oldEntry->Len) != 0)
                throw std::runtime_error("Migrated durable log failed reopen verification");
        }
    }

    const auto finalDirectory = finalBase.parent_path();
    TFd directory(open(finalDirectory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(directory.Value >= 0, "open migration destination directory");
    const auto finalFile = finalBase.filename().string() + ".durable." + std::to_string(nodeId);
    struct stat existing;
    if (fstatat(directory.Value, finalFile.c_str(), &existing, AT_SYMLINK_NOFOLLOW) == 0)
        throw std::runtime_error("Durable storage exists at the migration destination");
    if (errno != ENOENT) Require(false, "inspect migration destination image");
    const auto lockName = finalFile + ".lock";
    if (fstatat(directory.Value, lockName.c_str(), &existing, AT_SYMLINK_NOFOLLOW) == 0)
        throw std::runtime_error("Durable storage lock exists at the migration destination");
    if (errno != ENOENT) Require(false, "inspect migration destination lock");
    // The final store name is linked only after the complete image has been
    // published and reopened from the private staging directory. Its immutable
    // snapshot sidecar is linked first; the manifest link is the commit point.
    TFd staging(open(stagingDirectory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    Require(staging.Value >= 0, "open migration staging directory");
    if (const auto snapshot = source.GetSnapshot()) {
        const auto snapshotFile = SnapshotImageName(finalFile, snapshot->Index, snapshot->Term);
        if (linkat(staging.Value, snapshotFile.c_str(), directory.Value, snapshotFile.c_str(), 0) < 0) {
            Require(errno == EEXIST, "publish migrated durable snapshot");
            TFd stagedSnapshot(openat(staging.Value, snapshotFile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            Require(stagedSnapshot.Value >= 0, "open staged migration snapshot");
            TFd existingSnapshot(openat(directory.Value, snapshotFile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
            Require(existingSnapshot.Value >= 0, "open existing migration snapshot");
            TReadOnlyMap stagedMap(stagedSnapshot.Value, TSnapshot::MaxLargeBytes),
                existingMap(existingSnapshot.Value, TSnapshot::MaxLargeBytes);
            const auto stagedBytes = stagedMap.Bytes();
            const auto existingBytes = existingMap.Bytes();
            if (stagedBytes.size() != existingBytes.size() ||
                !std::equal(stagedBytes.begin(), stagedBytes.end(), existingBytes.begin()))
                throw std::runtime_error("Conflicting durable snapshot exists at migration destination");
        }
        Sync(directory.Value);
    }
    const auto logFile = LogImageName(finalFile, stagingLogGeneration);
    if (linkat(staging.Value, logFile.c_str(), directory.Value, logFile.c_str(), 0) < 0) {
        Require(errno == EEXIST, "publish migrated durable log");
        TFd stagedLog(openat(staging.Value, logFile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
        Require(stagedLog.Value >= 0, "open staged migration log");
        TFd existingLog(openat(directory.Value, logFile.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
        Require(existingLog.Value >= 0, "open existing migration log");
        TReadOnlyMap stagedMap(stagedLog.Value), existingMap(existingLog.Value);
        const auto stagedBytes = stagedMap.Bytes();
        const auto existingBytes = existingMap.Bytes();
        if (stagedBytes.size() != existingBytes.size() ||
            !std::equal(stagedBytes.begin(), stagedBytes.end(), existingBytes.begin()))
            throw std::runtime_error("Conflicting durable log exists at migration destination");
    }
    Sync(directory.Value);
    Require(linkat(staging.Value, stagingFile.c_str(), directory.Value, finalFile.c_str(), 0) == 0,
        "publish migrated durable image");
    Sync(directory.Value);
    return info;
#endif
}
