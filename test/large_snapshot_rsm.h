#pragma once

// A synthetic, file-backed streaming RSM for large-snapshot measurements and
// tests (docs/large-snapshot-design.md, phase 1). Linux only.
//
// Commands are ordinary KV writes (TKv), so the RSM drives a normal Raft log,
// but its snapshot is a separate image file of any size whose bytes are a
// deterministic function of the offset. Capture serves that file as an
// immutable range source with no heap charge; installation copies the
// received source into a new image file (validating it on the way) and
// switches to it; the optional generation lifecycle publishes images under
// immutable IDs for a durable backend's resolver.
//
// Every snapshot callback adds its wall time to AppNanoseconds, so a caller can
// split a Raft call's duration into the application's share and Raft's own.

#include "../examples/kv.h"

#include <miniraft/idempotency.h>
#include <miniraft/snapshot.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace NLargeSnapshot {

inline constexpr size_t BlockBytes = 1 << 20;

// Byte at an image offset: the little-endian bytes of offset / 8 mixed with a
// seed, so images are incompressible enough and every range is checkable.
inline void Fill(uint64_t seed, uint64_t offset, std::span<char> out) {
    for (size_t i = 0; i < out.size(); ++i) {
        const uint64_t at = offset + i;
        const uint64_t word = (at / 8) * 0x9E3779B97F4A7C15ull ^ seed;
        out[i] = char(word >> (8 * (at % 8)));
    }
}

inline void SyncDirectory(const std::filesystem::path& directory) {
    const int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) throw std::runtime_error("cannot open " + directory.string());
    const bool synced = fsync(fd) == 0;
    close(fd);
    if (!synced) throw std::runtime_error("cannot sync " + directory.string());
}

class TFile {
public:
    TFile(const std::filesystem::path& path, int flags, mode_t mode = 0600)
        : Fd(open(path.c_str(), flags | O_CLOEXEC, mode)) {
        if (Fd < 0) throw std::runtime_error("cannot open " + path.string() + ": " + strerror(errno));
    }
    ~TFile() { if (Fd >= 0) close(Fd); }
    TFile(const TFile&) = delete;
    TFile& operator=(const TFile&) = delete;
    int Get() const { return Fd; }
    void WriteAll(uint64_t offset, std::span<const char> bytes) const {
        while (!bytes.empty()) {
            const auto written = pwrite(Fd, bytes.data(), bytes.size(), off_t(offset));
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) throw std::runtime_error(std::string("write failed: ") + strerror(errno));
            bytes = bytes.subspan(size_t(written));
            offset += uint64_t(written);
        }
    }
    void Sync() const { if (fsync(Fd) != 0) throw std::runtime_error("fsync failed"); }

private:
    int Fd;
};

// Read-only file range source, usable both as an application capture source
// and as a durable backend's resolved generation payload.
// Payload bytes read through every TFileSource in this process, so tests can
// count how often Raft reads an image.
inline std::atomic<uint64_t> SourceBytesRead{0};

class TFileSource final : public ISnapshotSource, public ISnapshotSourceHeapUsage,
        public TSnapshotDataSource, public ISnapshotDataHeapUsage {
public:
    explicit TFileSource(const std::filesystem::path& path)
        : File(path, O_RDONLY) {
        struct stat info{};
        if (fstat(File.Get(), &info) != 0) throw std::runtime_error("cannot stat " + path.string());
        Bytes = uint64_t(info.st_size);
    }
    uint64_t Size() const override { return Bytes; }
    size_t Read(uint64_t offset, std::span<char> destination) const override {
        if (offset >= Bytes || destination.empty()) return 0;
        const auto count = size_t(std::min<uint64_t>(destination.size(), Bytes - offset));
        for (;;) {
            const auto read = pread(File.Get(), destination.data(), count, off_t(offset));
            if (read < 0 && errno == EINTR) continue;
            if (read < 0) throw std::runtime_error("snapshot image read failed");
            SourceBytesRead += uint64_t(read);
            return size_t(read);
        }
    }
    uint64_t HeapBytes() const override { return 0; }

private:
    TFile File;
    uint64_t Bytes = 0;
};

class TLargeSnapshotRsm : public TKv, public IStreamingSnapshotRsm,
        public IStreamingSnapshotInstallRsm {
public:
    // Directory holds this node's images; Seed selects the image contents.
    TLargeSnapshotRsm(std::filesystem::path directory, uint64_t seed)
        : Directory(std::move(directory)), Seed(seed) {
        std::filesystem::create_directories(Directory);
    }

    // Write a SizeBytes image for the current applied state, outside any timing.
    void CreateImage(uint64_t sizeBytes) {
        const auto path = Directory / ("image-" + std::to_string(++NextImage));
        {
            TFile file(path, O_WRONLY | O_CREAT | O_TRUNC);
            std::vector<char> block(BlockBytes);
            for (uint64_t offset = 0; offset < sizeBytes; offset += block.size()) {
                const auto count = size_t(std::min<uint64_t>(block.size(), sizeBytes - offset));
                Fill(Seed, offset, std::span(block.data(), count));
                file.WriteAll(offset, std::span<const char>(block.data(), count));
            }
            file.Sync();
        }
        SyncDirectory(Directory);
        ActiveImage = path;
        ActiveBytes = sizeBytes;
        ActiveDigest = Digest(TFileSource(path));
    }

    // Generation IDs resolve to files in Directory.
    TApplicationSnapshotGenerationResolver Resolver() const {
        auto directory = Directory;
        return [directory](const TApplicationSnapshotGenerationReference& reference)
                -> std::shared_ptr<const TSnapshotDataSource> {
            return std::make_shared<TFileSource>(directory / reference.Id);
        };
    }

    uint64_t ImageBytes() const { return ActiveBytes; }
    const std::filesystem::path& Image() const { return ActiveImage; }

    // Capture: the image as an immutable range source, with no heap charge.
    std::optional<uint64_t> SnapshotSizeUpperBound() const override { return ActiveBytes; }
    std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t index) const override {
        if (index != LastAppliedIndex) throw std::logic_error("snapshot source index mismatch");
        if (ActiveImage.empty()) throw std::logic_error("no snapshot image");
        return std::make_shared<TFileSource>(ActiveImage);
    }
    std::string SaveSnapshot() const override {
        throw std::logic_error("the large snapshot RSM captures from its image source");
    }
    void WriteSnapshot(uint64_t, ISnapshotSink&) const override {
        throw std::logic_error("the large snapshot RSM captures from its image source");
    }
    void ValidateSnapshot(std::string_view, uint64_t) const override {
        throw std::logic_error("the large snapshot RSM installs from a range source only");
    }
    void LoadSnapshot(std::string_view, uint64_t) override {
        throw std::logic_error("the large snapshot RSM installs from a range source only");
    }

    // Install: copy and check the received payload into a new image, then
    // switch to it once Raft has published the snapshot. Compaction validates
    // the image this node just captured, which is its own current image: a
    // real application would check its header and trailer rather than copy
    // it, so this checks the size and the first and last blocks and installs
    // nothing new.
    std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
            const TSnapshotDataSource& source, uint64_t index) override {
        TTimer timer(AppNanoseconds);
        if (index == LastAppliedIndex && !ActiveImage.empty() && source.Size() == ActiveBytes) {
            CheckBlock(source, 0);
            if (ActiveBytes > BlockBytes) CheckBlock(source, ActiveBytes - BlockBytes);
            return std::make_unique<TInstallation>(*this, ActiveImage, ActiveBytes, index);
        }
        auto path = Directory / ("installed-" + std::to_string(++NextImage));
        CopyAndCheck(source, path, nullptr);
        return std::make_unique<TInstallation>(*this, std::move(path), source.Size(), index);
    }

    // Wall time spent in this RSM's snapshot callbacks.
    std::atomic<uint64_t> AppNanoseconds{0};

protected:
    // Generations (TLargeSnapshotGenerationRsm). On the node that captured the
    // image, the generation is a hard link to it and its digest is the one
    // computed when it was written; elsewhere the payload is copied, checked
    // and hashed in one pass.
    std::unique_ptr<IStagedApplicationSnapshotGeneration> PrepareGeneration(const TSnapshot& snapshot) {
        TTimer timer(AppNanoseconds);
        TApplicationSnapshotGenerationReference reference;
        reference.Id = "generation-" + std::to_string(++NextImage);
        reference.SnapshotIndex = snapshot.Index;
        const auto path = Directory / reference.Id;
        if (snapshot.Index == LastAppliedIndex && !ActiveImage.empty() &&
                snapshot.DataSize() == ActiveBytes) {
            if (link(ActiveImage.c_str(), path.c_str()) != 0)
                throw std::runtime_error("cannot link snapshot generation");
            reference.DataBytes = ActiveBytes;
            reference.DataSha256 = ActiveDigest;
        } else {
            if (!snapshot.DataSource) throw std::logic_error("generation needs a payload source");
            TSha256DigestBuilder digest;
            CopyAndCheck(*snapshot.DataSource, path, &digest);
            reference.DataBytes = snapshot.DataSource->Size();
            reference.DataSha256 = digest.Finish();
        }
        return std::make_unique<TGeneration>(*this, std::move(reference));
    }
    void ValidateGeneration(const TApplicationSnapshotGenerationReference& reference,
            uint64_t index) const {
        if (reference.SnapshotIndex != index ||
                std::filesystem::file_size(Directory / reference.Id) != reference.DataBytes)
            throw std::runtime_error("snapshot generation does not match its reference");
    }
    void RestoreGeneration(const TApplicationSnapshotGenerationReference& reference, uint64_t index) {
        ValidateGeneration(reference, index);
        ActiveImage = Directory / reference.Id;
        ActiveBytes = reference.DataBytes;
        ActiveDigest = reference.DataSha256;
        LastAppliedIndex = index;
    }

    struct TTimer {
        std::atomic<uint64_t>& Total;
        std::chrono::steady_clock::time_point Start = std::chrono::steady_clock::now();
        explicit TTimer(std::atomic<uint64_t>& total) : Total(total) { }
        ~TTimer() {
            Total += uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - Start).count());
        }
    };

    struct TInstallation final : IStagedSnapshotInstallation {
        TLargeSnapshotRsm& Rsm;
        std::filesystem::path Path;
        uint64_t Bytes, Index;
        TInstallation(TLargeSnapshotRsm& rsm, std::filesystem::path path, uint64_t bytes, uint64_t index)
            : Rsm(rsm), Path(std::move(path)), Bytes(bytes), Index(index) { }
        void Install() override {
            Rsm.ActiveImage = Path;
            Rsm.ActiveBytes = Bytes;
            Rsm.LastAppliedIndex = Index;
        }
    };

    struct TGeneration final : IStagedApplicationSnapshotGeneration {
        TLargeSnapshotRsm& Rsm;
        TApplicationSnapshotGenerationReference Ref;
        TGeneration(TLargeSnapshotRsm& rsm, TApplicationSnapshotGenerationReference reference)
            : Rsm(rsm), Ref(std::move(reference)) { }
        const TApplicationSnapshotGenerationReference& Reference() const override { return Ref; }
        void Publish() override {
            TTimer timer(Rsm.AppNanoseconds);
            TFile(Rsm.Directory / Ref.Id, O_RDONLY).Sync();
            SyncDirectory(Rsm.Directory);
        }
        void Activate() override {
            Rsm.ActiveImage = Rsm.Directory / Ref.Id;
            Rsm.ActiveBytes = Ref.DataBytes;
            Rsm.ActiveDigest = Ref.DataSha256;
            Rsm.LastAppliedIndex = Ref.SnapshotIndex;
        }
    };

    template <class TSource>
    static std::array<uint8_t, 32> Digest(const TSource& source) {
        TSha256DigestBuilder digest;
        std::vector<char> block(BlockBytes);
        for (uint64_t offset = 0; offset < source.Size();) {
            const auto read = source.Read(offset, std::span(block.data(),
                size_t(std::min<uint64_t>(block.size(), source.Size() - offset))));
            if (!read) throw std::runtime_error("truncated snapshot image");
            digest.Update(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(block.data()), read));
            offset += read;
        }
        return digest.Finish();
    }

    // Copy source to path in 1 MiB blocks, checking every byte against the
    // expected image, then sync the file and directory.
    void CheckBlock(const TSnapshotDataSource& source, uint64_t offset) const {
        const auto want = size_t(std::min<uint64_t>(BlockBytes, source.Size() - offset));
        std::vector<char> block(want), expected(want);
        for (size_t got = 0; got < want;) {
            const auto read = source.Read(offset + got, std::span(block.data() + got, want - got));
            if (!read || read > want - got) throw std::runtime_error("truncated snapshot payload");
            got += read;
        }
        Fill(Seed, offset, std::span(expected.data(), want));
        if (block != expected) throw std::runtime_error("snapshot payload does not match the image");
    }
    void CopyAndCheck(const TSnapshotDataSource& source, const std::filesystem::path& path,
            TSha256DigestBuilder* digest) const {
        TFile file(path, O_WRONLY | O_CREAT | O_EXCL);
        std::vector<char> block(BlockBytes), expected(BlockBytes);
        for (uint64_t offset = 0; offset < source.Size();) {
            const auto want = size_t(std::min<uint64_t>(block.size(), source.Size() - offset));
            size_t got = 0;
            while (got < want) {
                const auto read = source.Read(offset + got, std::span(block.data() + got, want - got));
                if (!read || read > want - got) throw std::runtime_error("truncated snapshot payload");
                got += read;
            }
            Fill(Seed, offset, std::span(expected.data(), want));
            if (memcmp(block.data(), expected.data(), want) != 0)
                throw std::runtime_error("snapshot payload does not match the image");
            if (digest) digest->Update(std::span<const uint8_t>(
                reinterpret_cast<const uint8_t*>(block.data()), want));
            file.WriteAll(offset, std::span<const char>(block.data(), want));
            offset += want;
        }
        file.Sync();
        SyncDirectory(Directory);
    }

    std::filesystem::path Directory;
    uint64_t Seed;
    uint64_t NextImage = 0;
    std::filesystem::path ActiveImage;
    uint64_t ActiveBytes = 0;
    std::array<uint8_t, 32> ActiveDigest{};
};

// The same RSM with the durable application-generation lifecycle, for durable
// backends constructed with Resolver(): their snapshot sidecars then hold only
// metadata.
class TLargeSnapshotGenerationRsm final : public TLargeSnapshotRsm,
        public IApplicationSnapshotGenerationRsm {
public:
    using TLargeSnapshotRsm::TLargeSnapshotRsm;
    std::unique_ptr<IStagedApplicationSnapshotGeneration> PrepareSnapshotGeneration(
            const TSnapshot& snapshot) override {
        return PrepareGeneration(snapshot);
    }
    void ValidateSnapshotGeneration(const TApplicationSnapshotGenerationReference& reference,
            uint64_t index) const override {
        ValidateGeneration(reference, index);
    }
    void RestoreSnapshotGeneration(const TApplicationSnapshotGenerationReference& reference,
            uint64_t index) override {
        RestoreGeneration(reference, index);
    }
};

} // namespace NLargeSnapshot
