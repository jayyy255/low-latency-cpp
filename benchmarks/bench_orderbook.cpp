#include "bench_framework.hpp"
#include "orderbook/OrderBook.hpp"

#include <iostream>
#include <vector>

using namespace trading;
using namespace trading::bench;
using namespace trading::monitoring;
using namespace trading::net;
using namespace trading::orderbook;

static std::vector<MarketEvent> generateWorkload(uint64_t N) {
    std::vector<MarketEvent> events;
    events.reserve(N);

    uint64_t rng = 0x123456789ABCDEF0ULL;
    auto nextRand = [&]() -> uint64_t {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        return rng;
    };

    uint64_t nextId = 1;
    std::vector<uint64_t> active;
    active.reserve(2048);

    for (uint64_t i = 0; i < N; ++i) {
        MarketEvent ev{};
        ev.sequenceNumber = i + 1;
        uint64_t r = nextRand();
        ev.side = (r & 1U) ? Side::Bid : Side::Ask;
        int64_t offset = static_cast<int64_t>((r >> 8) % 60);
        ev.price = (ev.side == Side::Bid) ? (10000 - offset) : (10005 + offset);
        ev.quantity = 10 + static_cast<uint32_t>((r >> 16) % 200);

        uint64_t pick = (r >> 24) % 10;
        if (active.size() < 1024 && (pick < 5 || active.empty())) {
            ev.eventType = EventType::NewOrder;
            ev.orderId   = nextId++;
            active.push_back(ev.orderId);
        } else if (pick < 8 && !active.empty()) {
            std::size_t idx = static_cast<std::size_t>((r >> 32) % active.size());
            ev.eventType = EventType::ModifyOrder;
            ev.orderId   = active[idx];
        } else {
            std::size_t idx = static_cast<std::size_t>((r >> 32) % active.size());
            ev.eventType = EventType::CancelOrder;
            ev.orderId   = active[idx];
            active[idx]  = active.back();
            active.pop_back();
        }
        events.push_back(ev);
    }
    return events;
}

template <typename BookType>
BenchmarkResult runBookBench(const std::string& name, const std::vector<MarketEvent>& events) {
    BookType book(0);
    LatencyTracker lat(events.size());

    const uint64_t startNs = nowMonotonicNs();
    for (const auto& ev : events) {
        uint64_t t0 = nowMonotonicNs();
        book.applyEvent(ev);
        uint64_t t1 = nowMonotonicNs();
        lat.record(t1 - t0);
    }
    const uint64_t endNs = nowMonotonicNs();
    const double elapsed = static_cast<double>(endNs - startNs) / 1e9;

    BenchmarkResult res{};
    res.name                = name;
    res.category            = "orderbook";
    res.iterations          = events.size();
    res.elapsedSec          = elapsed;
    res.throughputOpsPerSec = static_cast<double>(events.size()) / elapsed;
    res.latency             = lat.computeStats();
    return res;
}

int main(int argc, char** argv) {
    std::string outPath = "results/bench_orderbook.json";
    uint64_t N = 200000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    auto workload = generateWorkload(N);
    auto baseRes  = runBookBench<BaselineOrderBook>("OrderBook (Baseline std::map)", workload);
    auto optRes   = runBookBench<OrderBook>("OrderBook (Optimized Pool+Flat)", workload);

    printResult(baseRes);
    printResult(optRes);

    double speedup = optRes.throughputOpsPerSec / baseRes.throughputOpsPerSec;
    std::cout << "=> Optimized OrderBook speedup over Baseline: " << std::fixed << std::setprecision(2)
              << speedup << "x throughput\n";

    writeBenchmarkJson(outPath, {baseRes, optRes});
    return 0;
}

