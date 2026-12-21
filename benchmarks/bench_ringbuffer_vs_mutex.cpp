#include "bench_framework.hpp"
#include "concurrency/MutexQueue.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "network/Protocol.hpp"

#include <atomic>
#include <iostream>
#include <thread>

using namespace trading;
using namespace trading::bench;
using namespace trading::concurrency;
using namespace trading::monitoring;
using namespace trading::net;

template <typename QueueType>
BenchmarkResult runQueueBench(const std::string& name, uint64_t N) {
    QueueType q(65536);
    LatencyTracker lat(N);

    const uint64_t startNs = nowMonotonicNs();

    std::thread producer([&]() {
        ThreadManager::pinCurrentThreadToCpu(0);
        for (uint64_t i = 1; i <= N; ++i) {
            MarketEvent ev{};
            ev.sequenceNumber     = i;
            ev.receiveTimestampNs = nowMonotonicNs();
            while (!q.tryPush(ev)) {
                // spin
            }
        }
    });

    std::thread consumer([&]() {
        ThreadManager::pinCurrentThreadToCpu(1);
        MarketEvent ev{};
        uint64_t count = 0;
        while (count < N) {
            if (q.tryPop(ev)) {
                uint64_t now = nowMonotonicNs();
                if (now >= ev.receiveTimestampNs) {
                    lat.record(now - ev.receiveTimestampNs);
                }
                ++count;
            }
        }
    });

    producer.join();
    consumer.join();

    const uint64_t endNs = nowMonotonicNs();
    const double elapsed = static_cast<double>(endNs - startNs) / 1e9;

    BenchmarkResult res{};
    res.name                = name;
    res.category            = "concurrency";
    res.iterations          = N;
    res.elapsedSec          = elapsed;
    res.throughputOpsPerSec = static_cast<double>(N) / elapsed;
    res.latency             = lat.computeStats();
    return res;
}

int main(int argc, char** argv) {
    std::string outPath = "results/bench_concurrency.json";
    uint64_t N = 300000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    auto mutexRes = runQueueBench<MutexQueue<MarketEvent>>("MutexQueue (Baseline)", N);
    auto spscRes  = runQueueBench<SPSCRingBuffer<MarketEvent>>("SPSCRingBuffer (Lock-Free)", N);

    printResult(mutexRes);
    printResult(spscRes);

    double speedup = spscRes.throughputOpsPerSec / mutexRes.throughputOpsPerSec;
    std::cout << "=> SPSC RingBuffer speedup over MutexQueue: " << std::fixed << std::setprecision(2)
              << speedup << "x throughput\n";

    writeBenchmarkJson(outPath, {mutexRes, spscRes});
    return 0;
}

