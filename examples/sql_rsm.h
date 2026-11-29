#pragma once
#include <sqlite3.h>
#include <miniraft/raft.h>

struct TSqlEntry {
    uint32_t QuerySize = 0;
    char Query[0];
};

struct TSqlLogEntry: public TLogEntry, public TSqlEntry
{
};

struct TWriteSql: public TCommandRequest, public TSqlEntry
{
};

struct TReadSql: public TCommandRequest, public TSqlEntry
{
};

struct TSqlReadLimits {
    // Approximate SQLite VM instruction budget, checked at intervals <= 1000.
    uint32_t MaxVmSteps = 1'000'000;
    size_t MaxResultBytes = TMessageLimits{}.MaxFrameBytes - sizeof(TCommandResponse);
};

class TSql: public IRsm, public IStreamingSnapshotRsm, public IStagedSnapshotRsm,
        public IStreamingSnapshotInstallRsm
#ifdef __linux__
        , public IApplicationSnapshotGenerationRsm
#endif
        {
public:
    // Approximate SQLite VM instructions one replicated write may run, a few
    // million rows of simple work. Deliberately not configurable per replica:
    // replicas with different budgets would apply different results.
    static constexpr uint32_t MaxWriteVmSteps = 50'000'000;

    void Validate(TMessageHolder<TCommandRequest> message) const override;
    TSql(const std::string& path, int serverId, TSqlReadLimits readLimits = {});
    ~TSql();

    // select
    TMessageHolder<TMessage> Read(TMessageHolder<TCommandRequest> message, uint64_t index) override;
    // insert, update, create
    TMessageHolder<TMessage> Write(TMessageHolder<TLogEntry> message, uint64_t index) override;
    // convert request to log message
    TMessageHolder<TLogEntry> Prepare(TMessageHolder<TCommandRequest> message) override;
    std::string SaveSnapshot() const override;
    std::optional<uint64_t> SnapshotSizeUpperBound() const override;
    std::shared_ptr<const ISnapshotSource> OpenSnapshotSource(uint64_t index) const override;
    std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
        std::string_view bytes, uint64_t index) override;
    std::unique_ptr<IStagedSnapshotInstallation> PrepareSnapshotInstallation(
        const TSnapshotDataSource& source, uint64_t index) override;
#ifdef __linux__
    std::unique_ptr<IStagedApplicationSnapshotGeneration> PrepareSnapshotGeneration(
        const TSnapshot& snapshot) override;
    void ValidateSnapshotGeneration(
        const TApplicationSnapshotGenerationReference& reference, uint64_t index) const override;
    void RestoreSnapshotGeneration(
        const TApplicationSnapshotGenerationReference& reference, uint64_t index) override;
    void ReconcileSnapshotGenerations(
        std::optional<TApplicationSnapshotGenerationReference> selected);
    std::shared_ptr<const TSnapshotDataSource> ResolveSnapshotGeneration(
        const TApplicationSnapshotGenerationReference& reference) const;
#endif
    void ValidateSnapshot(std::string_view bytes, uint64_t index) const override;
    void LoadSnapshot(std::string_view bytes, uint64_t index) override;
    bool SupportsApplicationSnapshotInstall() const override { return true; }

private:
    int Execute(const std::string& q);
    void RequireExecute(const std::string& q);
    std::string ExecuteRead(const std::string& q);
    TMessageHolder<TMessage> Reply(const std::string& ans, uint64_t index,
        uint32_t errorCode = TCommandResponse::Success);

    TSqlReadLimits ReadLimits;
    std::string LastError;
    std::string SnapshotGenerationDirectory;
    std::string ActiveSnapshotGeneration;
    bool RemoveSnapshotGenerationDirectoryOnDestruction = false;
    sqlite3* Db = nullptr;
};

