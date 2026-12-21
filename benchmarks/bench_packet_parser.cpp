#include "bench_framework.hpp"
#include "market_data/PacketParser.hpp"
#include "network/Protocol.hpp"

#include <iostream>
#include <vector>

using namespace trading;
using namespace trading::bench;
using namespace trading::market_data;
using namespace trading::monitoring;
using namespace trading::net;

int main(int argc, char** argv) {
    std::string outPath = "results/bench_parser.json";
    uint64_t N = 300000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    MarketDataPacket pkt{};
    pkt.sequenceNumber      = 1;
    pkt.exchangeTimestampNs = 1000;
    pkt.orderId             = 42;
    pkt.symbolId            = 1;
    pkt.price               = 10050;
    pkt.quantity            = 100;
    pkt.side                = 0;
    pkt.eventType           = 1;
    finalizeMarketDataPacket(pkt);

    LatencyTracker lat(N);
    MarketEvent ev{};
    uint64_t okCount = 0;

    const uint64_t startNs = nowMonotonicNs();
    for (uint64_t i = 0; i < N; ++i) {
        uint64_t t0 = nowMonotonicNs();
        auto err = PacketParser::parseMarketData(
            reinterpret_cast<const uint8_t*>(&pkt), sizeof(pkt), ev, t0);
        uint64_t t1 = nowMonotonicNs();
        if (err == ParseError::None) ++okCount;
        lat.record(t1 - t0);
    }
    const uint64_t endNs = nowMonotonicNs();
    const double elapsed = static_cast<double>(endNs - startNs) / 1e9;

    BenchmarkResult res{};
    res.name                = "PacketParser (Binary+FNV1a)";
    res.category            = "parser";
    res.iterations          = okCount;
    res.elapsedSec          = elapsed;
    res.throughputOpsPerSec = static_cast<double>(okCount) / elapsed;
    res.latency             = lat.computeStats();

    printResult(res);
    writeBenchmarkJson(outPath, {res});
    return 0;
}

