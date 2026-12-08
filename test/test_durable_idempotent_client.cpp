#include "../miniraft/idempotent_client.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <stdexcept>
#include <system_error>
#include <vector>
#include <sys/stat.h>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;

struct TFiles {
    fs::path Directory;
    fs::path State;

    TFiles() {
        char pattern[] = "/tmp/miniraft-client-state-XXXXXX";
        char* directory = mkdtemp(pattern);
        EXPECT_TRUE(directory);
        Directory = directory;
        State = Directory / "client.state";
    }
    ~TFiles() { std::error_code error; fs::remove_all(Directory, error); }
};

TIdempotentClientSessionState InitialState() {
    TIdempotentClientSessionState state;
    state.Initialized = true;
    state.Epoch = 7;
    state.SessionIdHigh = 0x1234;
    state.SessionIdLow = 0x5678;
    state.NextSequence = 1;
    return state;
}

TMessageHolder<TIdempotentCommandResponse> Success(
        const TMessageHolder<TIdempotentCommandRequest>& request) {
    auto response = NewHoldedMessage<TIdempotentCommandResponse>();
    response->Epoch = request->Epoch;
    response->SessionIdHigh = request->SessionIdHigh;
    response->SessionIdLow = request->SessionIdLow;
    response->Sequence = request->Sequence;
    response->Index = 9;
    response->ErrorCode = TCommandResponse::Success;
    return response;
}

TEST(DurableIdempotentClient, durable_client_session_survives_restart_and_completion) {
    TFiles files;
    {
        auto store = std::make_shared<TDurableIdempotentClientStateStore>(files.State.string());
        ASSERT_FALSE(store->Load().has_value());
        TIdempotentClientSession client(store);
        client.StartSession(7, 0x1234, 0x5678);
        auto request = client.BeginWrite("persist-before-send");
        ASSERT_EQ(request->Sequence, 1);
        ASSERT_TRUE(client.State().HasPending);
    }

    {
        auto store = std::make_shared<TDurableIdempotentClientStateStore>(files.State.string());
        const auto recovered = store->Load();
        ASSERT_TRUE(recovered.has_value());
        ASSERT_TRUE(recovered->HasPending);
        ASSERT_STREQ(recovered->PendingPayload.c_str(), "persist-before-send");

        TIdempotentClientSession client(store);
        auto retry = client.RetryPending(44);
        ASSERT_EQ(retry->Epoch, 7);
        ASSERT_EQ(retry->SessionIdHigh, 0x1234);
        ASSERT_EQ(retry->SessionIdLow, 0x5678);
        ASSERT_EQ(retry->Sequence, 1);
        ASSERT_EQ(retry->Cookie, 44);
        ASSERT_TRUE(client.Complete(Success(retry)));
    }

    TDurableIdempotentClientStateStore recovered(files.State.string());
    const auto completed = recovered.Load();
    ASSERT_TRUE(completed.has_value());
    ASSERT_FALSE(completed->HasPending);
    ASSERT_EQ(completed->NextSequence, 2);
}

TEST(DurableIdempotentClient, durable_client_state_publication_is_old_or_new_on_failure) {
    const std::vector<TDurableIdempotentClientStateStore::EStage> stages = {
        TDurableIdempotentClientStateStore::EStage::TempCreated,
        TDurableIdempotentClientStateStore::EStage::Written,
        TDurableIdempotentClientStateStore::EStage::FileSynced,
        TDurableIdempotentClientStateStore::EStage::Renamed,
        TDurableIdempotentClientStateStore::EStage::DirectorySynced,
    };
    for (const auto failureStage : stages) {
        TFiles files;
        auto previous = InitialState();
        auto next = previous;
        next.HasPending = true;
        next.PendingPayload = "new operation";
        {
            TDurableIdempotentClientStateStore store(files.State.string());
            store.Save(previous);
        }
        {
            TDurableIdempotentClientStateStore store(files.State.string(), [failureStage](auto stage) {
                if (stage == failureStage) throw std::runtime_error("injected publish failure");
            });
            bool threw = false;
            try { store.Save(next); } catch (const std::runtime_error&) { threw = true; }
            ASSERT_TRUE(threw);
        }

        TDurableIdempotentClientStateStore recovered(files.State.string());
        const auto state = recovered.Load();
        ASSERT_TRUE(state.has_value());
        const bool afterRename = failureStage == TDurableIdempotentClientStateStore::EStage::Renamed ||
            failureStage == TDurableIdempotentClientStateStore::EStage::DirectorySynced;
        ASSERT_TRUE(*state == (afterRename ? next : previous));
        recovered.Save(next); // A pre-rename failure leaves no stale temp blocking recovery.
    }
}

TEST(DurableIdempotentClient, durable_client_state_rejects_corruption_and_second_writer) {
    TFiles files;
    auto store = std::make_unique<TDurableIdempotentClientStateStore>(files.State.string());
    store->Save(InitialState());
    bool locked = false;
    try {
        TDurableIdempotentClientStateStore second(files.State.string());
    } catch (const std::system_error&) {
        locked = true;
    }
    ASSERT_TRUE(locked);
    store.reset();

    ASSERT_EQ(chmod(files.State.c_str(), 0644), 0);
    {
        TDurableIdempotentClientStateStore permissions(files.State.string());
        bool rejected = false;
        try { (void)permissions.Load(); } catch (const std::runtime_error&) { rejected = true; }
        ASSERT_TRUE(rejected);
    }
    ASSERT_EQ(chmod(files.State.c_str(), 0600), 0);

    std::fstream file(files.State, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(file.good());
    file.seekg(-1, std::ios::end);
    char byte = 0;
    file.read(&byte, 1);
    ASSERT_TRUE(file.good());
    byte ^= 0x40;
    file.seekp(-1, std::ios::end);
    file.write(&byte, 1);
    file.close();

    TDurableIdempotentClientStateStore corrupted(files.State.string());
    bool rejected = false;
    try { (void)corrupted.Load(); } catch (const std::runtime_error&) { rejected = true; }
    ASSERT_TRUE(rejected);
}
}
