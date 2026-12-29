#include "bench_framework.hpp"
#include "concurrency/MPSCQueue.hpp"
#include "concurrency/MutexQueue.hpp"
#include "concurrency/RingBuffer.hpp"
#include "network/Protocol.hpp"

#include <atomic>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

using namespace trading;
using namespace trading::bench;
using namespace trading::concurrency;
using namespace trading::monitoring;
using namespace trading::net;

static BenchmarkResult benchSpsc1P1C(uint64_t totalEvents) {
    SPSCRingBuffer<MarketEvent> q(65536);
    LatencyTracker lat(totalEvents);
    const uint64_t t0 = nowMonotonicNs();

    std::thread prod([&]() {
        for (uint64_t i = 1; i <= totalEvents; ++i) {
            MarketEvent ev{};
            ev.sequenceNumber     = i;
            ev.receiveTimestampNs = nowMonotonicNs();
            while (!q.tryPush(ev)) {}
        }
    });
    std::thread cons([&]() {
        MarketEvent ev{};
        uint64_t c = 0;
        while (c < totalEvents) {
            if (q.tryPop(ev)) {
                uint64_t now = nowMonotonicNs();
                if (now >= ev.receiveTimestampNs) lat.record(now - ev.receiveTimestampNs);
                ++c;
            }
        }
    });
    prod.join();
    cons.join();

    const double elapsed = static_cast<double>(nowMonotonicNs() - t0) / 1e9;
    return BenchmarkResult{"SPSC (1P/1C)", "v1_queues", totalEvents, elapsed,
                           static_cast<double>(totalEvents) / elapsed, lat.computeStats()};
}

template <typename QueueType>
static BenchmarkResult benchMultiProducer(const std::string& name, int numProducers, uint64_t totalEvents) {
    const uint64_t perProd = totalEvents / static_cast<uint64_t>(numProducers);
    const uint64_t actualTotal = perProd * static_cast<uint64_t>(numProducers);

    QueueType q(65536);
    LatencyTracker lat(actualTotal);
    const uint64_t t0 = nowMonotonicNs();

    std::thread cons([&]() {
        MarketEvent ev{};
        uint64_t c = 0;
        while (c < actualTotal) {
            if (q.tryPop(ev)) {
                uint64_t now = nowMonotonicNs();
                if (now >= ev.receiveTimestampNs) lat.record(now - ev.receiveTimestampNs);
                ++c;
            }
        }
    });

    std::vector<std::thread> prods;
    for (int p = 0; p < numProducers; ++p) {
        prods.emplace_back([&, p]() {
            for (uint64_t i = 1; i <= perProd; ++i) {
                MarketEvent ev{};
                ev.sequenceNumber     = static_cast<uint64_t>(p) * perProd + i;
                ev.receiveTimestampNs = nowMonotonicNs();
                while (!q.tryPush(ev)) {}
            }
        });
    }

    for (auto& t : prods) t.join();
    cons.join();

    const double elapsed = static_cast<double>(nowMonotonicNs() - t0) / 1e9;
    return BenchmarkResult{name, "v1_queues", actualTotal, elapsed,
                           static_cast<double>(actualTotal) / elapsed, lat.computeStats()};
}

static BenchmarkResult benchSpscMesh3P1C(uint64_t totalEvents) {
    constexpr int NUM_Q = 3;
    const uint64_t perProd = totalEvents / NUM_Q;
    const uint64_t actualTotal = perProd * NUM_Q;

    std::vector<std::unique_ptr<SPSCRingBuffer<MarketEvent>>> queues;
    for (int i = 0; i < NUM_Q; ++i) {
        queues.push_back(std::make_unique<SPSCRingBuffer<MarketEvent>>(65536));
    }

    LatencyTracker lat(actualTotal);
    const uint64_t t0 = nowMonotonicNs();

    std::thread cons([&]() {
        MarketEvent ev{};
        uint64_t c = 0;
        while (c < actualTotal) {
            for (int i = 0; i < NUM_Q; ++i) {
                if (queues[i]->tryPop(ev)) {
                    uint64_t now = nowMonotonicNs();
                    if (now >= ev.receiveTimestampNs) lat.record(now - ev.receiveTimestampNs);
                    ++c;
                }
            }
        }
    });

    std::vector<std::thread> prods;
    for (int p = 0; p < NUM_Q; ++p) {
        prods.emplace_back([&, p]() {
            for (uint64_t i = 1; i <= perProd; ++i) {
                MarketEvent ev{};
                ev.sequenceNumber     = i;
                ev.receiveTimestampNs = nowMonotonicNs();
                while (!queues[p]->tryPush(ev)) {}
            }
        });
    }

    for (auto& t : prods) t.join();
    cons.join();

    const double elapsed = static_cast<double>(nowMonotonicNs() - t0) / 1e9;
    return BenchmarkResult{"SPSC Queue Mesh (3xSPSC/1C)", "v1_queues", actualTotal, elapsed,
                           static_cast<double>(actualTotal) / elapsed, lat.computeStats()};
}

int main(int argc, char** argv) {
    std::string outPath = "results/bench_v1_queues.json";
    uint64_t N = 240000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    std::vector<BenchmarkResult> results;
    results.push_back(benchSpsc1P1C(N));
    results.push_back(benchMultiProducer<MPSCQueue<MarketEvent>>("MPSC (1P/1C)", 1, N));
    results.push_back(benchMultiProducer<MPSCQueue<MarketEvent>>("MPSC (3P/1C - V1 Active)", 3, N));
    results.push_back(benchMultiProducer<MPSCQueue<MarketEvent>>("MPSC (6P/1C - High Contention)", 6, N));
    results.push_back(benchMultiProducer<MutexQueue<MarketEvent>>("MutexQueue (Baseline 3P/1C)", 3, N));
    results.push_back(benchSpscMesh3P1C(N));

    for (const auto& r : results) {
        printResult(r);
    }

    writeBenchmarkJson(outPath, results);
    return 0;
}

