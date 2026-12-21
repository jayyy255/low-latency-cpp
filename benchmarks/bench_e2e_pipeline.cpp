#include "bench_framework.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/FeedHandler.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <iostream>
#include <thread>
#include <vector>

using namespace trading;
using namespace trading::bench;
using namespace trading::concurrency;
using namespace trading::market_data;
using namespace trading::monitoring;
using namespace trading::net;
using namespace trading::orderbook;

int main(int argc, char** argv) {
    std::string outPath = "results/bench_pipeline.json";
    uint64_t N = 200000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    // Pre-build raw wire packets
    std::vector<MarketDataPacket> rawPkts(N);
    for (uint64_t i = 0; i < N; ++i) {
        auto& p = rawPkts[i];
        p.sequenceNumber      = i + 1;
        p.exchangeTimestampNs = 0;
        p.symbolId            = 0;
        p.side                = static_cast<uint8_t>(i & 1U);
        p.price               = (p.side == 0) ? (10000 - static_cast<int64_t>(i % 40))
                                              : (10005 + static_cast<int64_t>(i % 40));
        p.quantity            = 50 + static_cast<uint32_t>(i % 100);
        if (i < 10000) {
            p.eventType = static_cast<uint8_t>(EventType::NewOrder);
            p.orderId   = i + 1;
        } else {
            p.eventType = static_cast<uint8_t>(EventType::ModifyOrder);
            p.orderId   = (i % 10000) + 1;
        }
        finalizeMarketDataPacket(p);
    }

    SPSCRingBuffer<MarketEvent> ring(65536);
    FeedHandler fh(ring, nullptr);
    OrderBook book(0, 65536, 1024);
    LatencyTracker lat(N);

    std::atomic<bool> done{false};
    const uint64_t startNs = nowMonotonicNs();

    std::thread producer([&]() {
        ThreadManager::pinCurrentThreadToCpu(0);
        for (uint64_t i = 0; i < N; ++i) {
            uint64_t ts = nowMonotonicNs();
            while (!fh.processRawPacket(reinterpret_cast<const uint8_t*>(&rawPkts[i]), sizeof(MarketDataPacket), ts)) {
                // backpressure spin if ring full
            }
        }
        done.store(true, std::memory_order_release);
    });

    std::thread consumer([&]() {
        ThreadManager::pinCurrentThreadToCpu(1);
        MarketEvent ev{};
        uint64_t count = 0;
        while (count < N) {
            if (ring.tryPop(ev)) {
                book.applyEvent(ev);
                uint64_t endTs = nowMonotonicNs();
                if (endTs >= ev.receiveTimestampNs) {
                    lat.record(endTs - ev.receiveTimestampNs);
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
    res.name                = "E2E Pipeline (Parse->SPSC->Book)";
    res.category            = "pipeline";
    res.iterations          = N;
    res.elapsedSec          = elapsed;
    res.throughputOpsPerSec = static_cast<double>(N) / elapsed;
    res.latency             = lat.computeStats();

    printResult(res);
    writeBenchmarkJson(outPath, {res});
    return 0;
}

