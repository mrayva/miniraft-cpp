#pragma once

#include <cerrno>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <system_error>
#include <utility>

#include <coroio/all.hpp>
#ifdef __linux__
#include <sys/eventfd.h>
#include <unistd.h>

// Resumes poller coroutines when the Raft worker finishes their jobs, through
// an eventfd. Everything except Signal() belongs to the poller thread.
//
// Waiters must be registered in the order their jobs complete, which the FIFO
// worker guarantees for coroutines that wait right after submitting.
class TWorkerCompletion {
public:
    explicit TWorkerCompletion(NNet::TPollerBase& poller)
        : TWorkerCompletion(Create(), poller) { }

    TWorkerCompletion(const TWorkerCompletion&) = delete;
    TWorkerCompletion& operator=(const TWorkerCompletion&) = delete;

    // Call from the worker thread after a job's result has become visible.
    void Signal() noexcept {
        const uint64_t one = 1;
        while (::write(Descriptor, &one, sizeof(one)) < 0) {
            // EAGAIN means the counter is already far from zero, which wakes
            // the reader just as well. Anything else would strand waiters.
            if (errno == EAGAIN) return;
            if (errno != EINTR) std::terminate();
        }
    }

    class TAwaiter {
    public:
        TAwaiter(std::shared_ptr<TWorkerCompletion> completion, std::function<bool()> ready)
            : Completion(std::move(completion)), Ready(std::move(ready)) { }
        TAwaiter(const TAwaiter&) = delete;
        TAwaiter& operator=(const TAwaiter&) = delete;
        // A destroyed coroutine must not be resumed.
        ~TAwaiter() { if (Id) Completion->Waiters.erase(Id); }

        bool await_ready() const { return Ready(); }
        void await_suspend(std::coroutine_handle<> handle) {
            Id = ++Completion->LastId;
            Completion->Waiters.emplace(Id, TWaiter{handle, Ready});
            if (!Completion->Reading) {
                Completion->Reading = true;
                Read(Completion); // Suspends before it can resume any waiter.
            }
        }
        void await_resume() const noexcept { }

    private:
        std::shared_ptr<TWorkerCompletion> Completion;
        std::function<bool()> Ready;
        uint64_t Id = 0;
    };

private:
    struct TWaiter {
        std::coroutine_handle<> Handle;
        std::function<bool()> Ready;
    };

    TWorkerCompletion(int descriptor, NNet::TPollerBase& poller)
        : Event(descriptor, poller), Descriptor(descriptor) { }

    static int Create() {
        const int descriptor = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (descriptor < 0) throw std::system_error(errno, std::generic_category(), "eventfd");
        return descriptor;
    }

    // Runs only while there are waiters. It owns a reference so that resuming a
    // waiter may destroy the server.
    static NNet::TVoidTask Read(std::shared_ptr<TWorkerCompletion> self) {
        try {
            while (!self->Waiters.empty()) {
                uint64_t signals = 0;
                // Always yields to the poller first, even if already signalled.
                co_await self->Event.ReadSomeYield(&signals, sizeof(signals));
                self->ResumeReady();
            }
        } catch (const std::exception& error) {
            std::cerr << "Fatal Raft worker completion error: " << error.what() << "\n";
            std::terminate();
        }
        self->Reading = false;
    }

    void ResumeReady() {
        // Waiters added while resuming are left for their own signal, so a busy
        // connection cannot keep the poller from timers and other sockets.
        const auto last = LastId;
        while (!Waiters.empty()) {
            const auto first = Waiters.begin();
            if (first->first > last || !first->second.Ready()) break;
            const auto handle = first->second.Handle;
            Waiters.erase(first);
            handle.resume();
        }
    }

    NNet::TFileHandle Event;
    const int Descriptor;
    std::map<uint64_t, TWaiter> Waiters; // Ordered by registration.
    uint64_t LastId = 0;
    bool Reading = false;
};
#endif
