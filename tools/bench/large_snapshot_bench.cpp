// Large-snapshot baseline (docs/large-snapshot-design.md, phase 1).
//
// Three in-process TRaft nodes on TDurableState, each with the synthetic
// file-backed NLargeSnapshot::TLargeSnapshotRsm. Node 3 is isolated while the
// leader (node 1) compacts an image of the requested size; then node 3
// rejoins and receives it over the negotiated manifest transfer into its
// staging directory. Messages are delivered one at a time on one thread, and
// every Raft call is timed, which is what a TRaftServer worker would be busy
// for. As in TRaftServer, every delivered message is followed by a tick. Each image size runs in a forked child so peak RSS is per run.
//
//   large_snapshot_bench --workdir ~/.cache/miniraft-large-snapshot \
//       --sizes-mib 32,64,128,255 --storage sidecar,generation --rtt-ms 0,10,50
//
// --storage sidecar: TDurableState copies the payload into its snapshot sidecar.
// --storage generation: the RSM publishes immutable generations and the store
//   keeps only metadata, with the RSM's resolver.
//
// Transfer time at an RTT is modelled from the measured processing time P and
// the N range requests. With --window 1 (stop-and-wait) it is P + N * RTT,
// exact for that sender. With a window of W ranges (the default, 128) ranges are
// pipelined, so it is max(P, N * RTT / W) + RTT: a round trip carries W ranges
// and processing overlaps the network. The run itself has no network delay. Images are written just before the run
// and so are read from the page cache.

#include "../../test/large_snapshot_rsm.h"
#include "../../examples/kv_messages.h"

#include <miniraft/durable.h>
#include <miniraft/raft.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {

// Peak anonymous (heap and other private) memory, sampled every millisecond:
// ru_maxrss also counts touched pages of mapped files.
class TAnonSampler {
public:
    TAnonSampler() : Thread([this] {
        while (!Stop.load()) {
            Peak = std::max(Peak.load(), Read());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }) { }
    ~TAnonSampler() { Stop = true; Thread.join(); }
    uint64_t PeakKiB() const { return std::max(Peak.load(), Read()); }

private:
    static uint64_t Read() {
        FILE* file = fopen("/proc/self/status", "r");
        if (!file) return 0;
        char line[256];
        uint64_t kib = 0;
        while (fgets(line, sizeof(line), file))
            if (sscanf(line, "RssAnon: %llu", (unsigned long long*)&kib) == 1) break;
        fclose(file);
        return kib;
    }
    std::atomic<bool> Stop{false};
    std::atomic<uint64_t> Peak{0};
    std::thread Thread;
};

using NLargeSnapshot::TLargeSnapshotRsm;
using TClock = std::chrono::steady_clock;

uint32_t TransferWindow = TRaft::TLogLimits{}.SnapshotTransferWindow;

struct TEndpoint final : INode, ISnapshotTransferResumeNode {
    std::function<void(TMessageHolder<TMessage>)> SendTo;
    explicit TEndpoint(std::function<void(TMessageHolder<TMessage>)> send) : SendTo(std::move(send)) { }
    void Send(TMessageHolder<TMessage> message) override { SendTo(std::move(message)); }
    void Drain() override { }
    bool SupportsSnapshotTransferManifest() const override { return true; }
    bool SupportsSnapshotTransferResume() const override { return true; }
    bool SupportsSnapshotTransferWindow() const override { return TransferWindow > 1; }
};

TMessageHolder<TWriteKv> Command(const std::string& key, const std::string& value) {
    auto message = NewHoldedMessage<TWriteKv>(sizeof(TWriteKv) + key.size() + value.size());
    message->Flags = TCommandRequest::EWrite;
    message->KeySize = key.size();
    message->ValSize = value.size();
    memcpy(message->TKvEntry::Data, key.data(), key.size());
    memcpy(message->TKvEntry::Data + key.size(), value.data(), value.size());
    return message;
}

double Ms(uint64_t ns) { return double(ns) / 1e6; }

struct TCallStats {
    uint64_t Calls = 0, TotalNs = 0, MaxNs = 0;
    uint32_t MaxType = 0; // message type delivered in the longest call, 0 for a tick
    void Add(uint64_t ns, uint32_t type = 0) {
        ++Calls;
        TotalNs += ns;
        if (ns > MaxNs) { MaxNs = ns; MaxType = type; }
    }
};

struct TResult {
    uint64_t ImageBytes = 0;
    uint64_t CaptureNs = 0, CaptureAppNs = 0;
    TCallStats Leader, Receiver, Other;
    uint64_t InstallNs = 0, InstallAppNs = 0;
    uint64_t RangeRequests = 0, PayloadBytes = 0, Ticks = 0, Rejections = 0;
    long PeakRssKiB = 0;
    uint64_t PeakAnonKiB = 0;
};

class TBench {
public:
    TBench(const std::filesystem::path& directory, bool generations) : Generations(generations) {
        for (uint32_t id = 1; id <= Count; ++id) {
            const auto node = directory / ("n" + std::to_string(id));
            std::filesystem::create_directories(node / "staging");
            auto app = generations
                ? std::make_shared<NLargeSnapshot::TLargeSnapshotGenerationRsm>(node / "app", 0x5EED)
                : std::make_shared<TLargeSnapshotRsm>(node / "app", 0x5EED);
            auto state = std::make_shared<TDurableState>((node / "raft").string(), id,
                TDurableState::THook{}, generations ? app->Resolver() : TApplicationSnapshotGenerationResolver{});
            TNodeDict peers;
            for (uint32_t dst = 1; dst <= Count; ++dst) if (dst != id)
                peers[dst] = std::make_shared<TEndpoint>([this](auto message) { Packets.push_back(std::move(message)); });
            TRaft::TLogLimits limits;
            limits.MaxSnapshotImageBytes = TSnapshot::MaxStreamedBytes;
            limits.SnapshotStagingDirectory = (node / "staging").string();
            limits.SnapshotStagingNamespace = "bench";
            // The default staging quota is process-wide; separate processes
            // would each have their own.
            limits.SnapshotStagingBudget = std::make_shared<TSnapshotInstallBudget>();
            limits.SnapshotTransferWindow = TransferWindow;
            auto raft = std::make_shared<TRaft>(state, id, peers, std::vector<uint32_t>{}, limits);
            Apps.push_back(app);
            Nodes.push_back(raft);
            Processors.push_back(std::make_unique<TRequestProcessor>(raft, app, peers));
        }
    }

    TResult Run(uint64_t imageBytes) {
        Elect();
        Pump(40);
        Isolated = {3};
        for (int i = 0; i < 3; ++i) {
            Processors[0]->OnCommandRequest(Command("k" + std::to_string(i), std::string(1000, 'v')), {});
            Pump(10);
        }
        Apps[0]->CreateImage(imageBytes);

        TResult result;
        result.ImageBytes = imageBytes;
        {
            const auto appBefore = Apps[0]->AppNanoseconds.load();
            const auto start = TClock::now();
            Nodes[0]->CompactShared();
            result.CaptureNs = Elapsed(start);
            result.CaptureAppNs = Apps[0]->AppNanoseconds.load() - appBefore;
        }
        Packets.clear();
        Isolated.clear();

        bool installed = false;
        for (uint64_t steps = 0; !installed; ++steps) {
            if (steps > 2'000'000 || result.Rejections > 1000)
                throw std::runtime_error("transfer did not finish: " + std::to_string(result.Rejections) +
                    " rejected acknowledgements, last at offset " + std::to_string(LastRejectedOffset) +
                    "; messages to the receiver by type:" + TypeCounts());
            if (Packets.empty()) {
                Now += std::chrono::milliseconds(100);
                ++result.Ticks;
                const auto start = TClock::now();
                Nodes[0]->ProcessTimeout(Now);
                result.Leader.Add(Elapsed(start));
                continue;
            }
            auto message = Packets.front();
            Packets.pop_front();
            const auto header = message.Cast<TMessageEx>();
            const auto src = header->Src, dst = header->Dst;
            if (dst == 3) ++ReceiverTypes[header->Type];
            bool finalPhase = false;
            if (dst == 3 && header->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RANGE_REQUEST)) {
                const auto range = message.Cast<TInstallSnapshotRangeRequest>();
                ++result.RangeRequests;
                if (range->Phase == uint32_t(TInstallSnapshotRangeRequest::EPhase::Payload))
                    result.PayloadBytes += range->Len - sizeof(TInstallSnapshotRangeRequest);
                finalPhase = range->Phase == uint32_t(TInstallSnapshotRangeRequest::EPhase::Checksum);
            }
            if (src == 3 && header->Type == uint32_t(EMessageType::INSTALL_SNAPSHOT_RESPONSE)) {
                const auto response = message.Cast<TInstallSnapshotResponse>();
                if (response->Installed) installed = true;
                if (!response->Success) { ++result.Rejections; LastRejectedOffset = response->NextOffset; }
            }
            const auto appBefore = Apps[dst - 1]->AppNanoseconds.load();
            const auto start = TClock::now();
            Deliver(message);
            const auto ns = Elapsed(start);
            (dst == 1 ? result.Leader : dst == 3 ? result.Receiver : result.Other).Add(ns, header->Type);
            if (finalPhase) {
                result.InstallNs += ns;
                result.InstallAppNs += Apps[dst - 1]->AppNanoseconds.load() - appBefore;
            }
        }
        if (Apps[2]->LastAppliedIndex != Nodes[0]->GetState()->SnapshotIndex)
            throw std::runtime_error("receiver did not install the snapshot");
        struct rusage usage{};
        getrusage(RUSAGE_SELF, &usage);
        result.PeakRssKiB = usage.ru_maxrss;
        return result;
    }

private:
    static uint64_t Elapsed(TClock::time_point start) {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(TClock::now() - start).count());
    }
    // Like TRaftServer's inbound job: process, then tick (so a leader sends
    // the next snapshot range as soon as an acknowledgement arrives), apply.
    void Deliver(TMessageHolder<TMessage> message) {
        const auto dst = message.Cast<TMessageEx>()->Dst;
        Nodes[dst - 1]->Process(Now, message);
        Nodes[dst - 1]->ProcessTimeout(Now);
        Processors[dst - 1]->ProcessCommitted();
        Processors[dst - 1]->ProcessWaiting();
    }
    void Drain() {
        while (!Packets.empty()) {
            auto message = Packets.front();
            Packets.pop_front();
            const auto header = message.Cast<TMessageEx>();
            if (!Isolated.contains(header->Src) && !Isolated.contains(header->Dst)) Deliver(message);
        }
    }
    void Elect() {
        Now += std::chrono::seconds(30);
        for (int i = 0; i < 3; ++i) { Nodes[0]->ProcessTimeout(Now); Drain(); }
        if (Nodes[0]->CurrentStateName() != EState::LEADER) throw std::runtime_error("node 1 did not win");
    }
    void Pump(int rounds) {
        for (int i = 0; i < rounds; ++i) {
            Now += std::chrono::milliseconds(100);
            Nodes[0]->ProcessTimeout(Now);
            Drain();
            for (auto& processor : Processors) { processor->ProcessCommitted(); processor->ProcessWaiting(); }
        }
    }

    static constexpr uint32_t Count = 3;
    bool Generations;
    ITimeSource::Time Now{};
    std::vector<std::shared_ptr<TLargeSnapshotRsm>> Apps;
    std::vector<std::shared_ptr<TRaft>> Nodes;
    std::vector<std::unique_ptr<TRequestProcessor>> Processors;
    std::deque<TMessageHolder<TMessage>> Packets;
    std::set<uint32_t> Isolated;
    uint64_t LastRejectedOffset = 0;
    std::map<uint32_t, uint64_t> ReceiverTypes;
    std::string TypeCounts() const {
        std::string out;
        for (const auto& [type, count] : ReceiverTypes) out += " " + std::to_string(type) + "=" + std::to_string(count);
        return out;
    }
};

std::vector<uint64_t> Numbers(const std::string& list) {
    std::vector<uint64_t> values;
    std::stringstream stream(list);
    for (std::string item; std::getline(stream, item, ',');) values.push_back(std::stoull(item));
    return values;
}

std::vector<std::string> Words(const std::string& list) {
    std::vector<std::string> values;
    std::stringstream stream(list);
    for (std::string item; std::getline(stream, item, ',');) values.push_back(item);
    return values;
}

} // namespace

int main(int argc, char** argv) {
    std::filesystem::path workdir = std::filesystem::temp_directory_path() / "miniraft-large-snapshot";
    std::string sizes = "32,64,128,255", storage = "sidecar,generation", rtts = "0,10,50";
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto value = [&]() -> std::string {
            if (i + 1 >= argc) { std::cerr << arg << " needs a value\n"; std::exit(2); }
            return argv[++i];
        };
        if (arg == "--workdir") workdir = value();
        else if (arg == "--sizes-mib") sizes = value();
        else if (arg == "--storage") storage = value();
        else if (arg == "--rtt-ms") rtts = value();
        else if (arg == "--window") TransferWindow = uint32_t(std::stoul(value()));
        else {
            std::cerr << "usage: " << argv[0]
                      << " [--workdir DIR] [--sizes-mib 32,64,128,255] [--storage sidecar,generation]"
                         " [--rtt-ms 0,10,50] [--window 32]\n";
            return 2;
        }
    }
    const auto rttList = Numbers(rtts);

    std::cout << "| Storage | Image MiB | Capture ms (app) | Leader max call ms | Receiver max call ms"
                 " | Install call ms (app) | Range requests | Timer ticks | Leader s | Receiver s | Processing s";
    for (auto rtt : rttList) std::cout << " | MB/s at " << rtt << " ms";
    std::cout << " | Peak RSS MiB | Peak anonymous MiB |\n| --- | ---:";
    for (size_t i = 0; i < 11 + rttList.size(); ++i) std::cout << " | ---:";
    std::cout << " |\n" << std::flush;

    for (const auto& mode : Words(storage)) {
        if (mode != "sidecar" && mode != "generation") { std::cerr << "unknown storage " << mode << "\n"; return 2; }
        for (const auto mib : Numbers(sizes)) {
            const auto directory = workdir / (mode + "-" + std::to_string(mib));
            std::filesystem::remove_all(directory);
            const pid_t child = fork();
            if (child < 0) { perror("fork"); return 1; }
            if (child == 0) {
                try {
                    TAnonSampler sampler;
                    TBench bench(directory, mode == "generation");
                    auto r = bench.Run(mib << 20);
                    r.PeakAnonKiB = sampler.PeakKiB();
                    const auto processingNs = r.Leader.TotalNs + r.Receiver.TotalNs + r.Other.TotalNs;
                    char line[1024];
                    int n = snprintf(line, sizeof(line), "| %s | %llu | %.0f (%.0f) | %.1f | %.1f | %.0f (%.0f) | %llu | %llu | %.2f | %.2f | %.2f",
                        mode.c_str(), (unsigned long long)mib, Ms(r.CaptureNs), Ms(r.CaptureAppNs),
                        Ms(r.Leader.MaxNs), Ms(r.Receiver.MaxNs), Ms(r.InstallNs), Ms(r.InstallAppNs),
                        (unsigned long long)r.RangeRequests, (unsigned long long)r.Ticks,
                        double(r.Leader.TotalNs) / 1e9, double(r.Receiver.TotalNs) / 1e9,
                        double(processingNs) / 1e9);
                    std::string out(line, size_t(n));
                    for (auto rtt : rttList) {
                        const double processing = double(processingNs) / 1e9;
                        const double network = double(r.RangeRequests) * double(rtt) / 1e3;
                        const double seconds = TransferWindow <= 1 ? processing + network
                            : std::max(processing, network / TransferWindow) + double(rtt) / 1e3;
                        snprintf(line, sizeof(line), " | %.1f", double(r.ImageBytes) / 1e6 / seconds);
                        out += line;
                    }
                    snprintf(line, sizeof(line), " | %ld | %llu |\n", r.PeakRssKiB / 1024,
                        (unsigned long long)(r.PeakAnonKiB / 1024));
                    out += line;
                    std::cout << out << std::flush;
                    std::filesystem::remove_all(directory);
                    _exit(0);
                } catch (const std::exception& error) {
                    std::cerr << mode << " " << mib << " MiB: " << error.what() << "\n";
                    _exit(1);
                }
            }
            int status = 0;
            waitpid(child, &status, 0);
            if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) return 1;
        }
    }
    return 0;
}
