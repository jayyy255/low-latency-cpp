#include "common/Config.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/FeedHandler.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "monitoring/Metrics.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {
std::atomic<bool> g_running{true};

void signalHandler(int) {
    g_running.store(false, std::memory_order_relaxed);
}
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    std::string configPath = "config/trading_system.conf";
    std::string subId      = "sub1";
    std::string metricsOut = "";
    uint64_t    maxEvents  = 0;
    uint16_t    overridePort = 0;
    int         idleTimeoutSec = 0;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (arg == "--id" && i + 1 < argc) subId = argv[++i];
        else if (arg == "--metrics-out" && i + 1 < argc) metricsOut = argv[++i];
        else if (arg == "--max-events" && i + 1 < argc) maxEvents = std::stoull(argv[++i]);
        else if (arg == "--mcast-port" && i + 1 < argc) overridePort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--idle-timeout" && i + 1 < argc) idleTimeoutSec = std::stoi(argv[++i]);
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    std::string logDir     = cfg.getString("log_dir", "logs");
    std::string resultsDir = cfg.getString("results_dir", "results");
    if (metricsOut.empty()) {
        metricsOut = resultsDir + "/" + subId + "_metrics.json";
    }

    const std::string mcastGroup = cfg.getString("multicast_group", "239.255.0.1");
    const uint16_t    mcastPort  = overridePort ? overridePort
                                                : static_cast<uint16_t>(cfg.getUint("multicast_port", 30001));
    const std::string mcastIface = cfg.getString("multicast_interface", "127.0.0.1");
    const int         recvBuf    = static_cast<int>(cfg.getInt("udp_recv_buffer_bytes", 4 * 1024 * 1024));
    const std::size_t ringCap    = static_cast<std::size_t>(cfg.getUint("ring_buffer_capacity", 65536));
    const std::size_t poolCap    = static_cast<std::size_t>(cfg.getUint("order_pool_capacity", 131072));
    const uint32_t    symCount   = static_cast<uint32_t>(cfg.getUint("sim_symbol_count", 8));
    const int         netCpu     = static_cast<int>(cfg.getInt("network_thread_cpu", -1));
    const int         procCpu    = static_cast<int>(cfg.getInt("processing_thread_cpu", -1));
    const int         logCpu     = static_cast<int>(cfg.getInt("logger_thread_cpu", -1));
    const double      p99AlertUs = cfg.getDouble("latency_alert_p99_us", 500.0);

    trading::monitoring::AsyncLogger logger(logDir, "trading_" + subId, 16384, logCpu);
    logger.start();

    trading::concurrency::SPSCRingBuffer<trading::net::MarketEvent> ring(ringCap);
    trading::market_data::FeedHandler feedHandler(ring, &logger);

    if (!feedHandler.initMulticast(mcastGroup, mcastPort, mcastIface, recvBuf)) {
        std::cerr << "[" << subId << "] Failed to join multicast " << mcastGroup << ":" << mcastPort << "\n";
        logger.stop();
        return 1;
    }

    // Preallocate one OrderBook per symbol
    std::vector<std::unique_ptr<trading::orderbook::OrderBook>> books;
    books.reserve(symCount);
    for (uint32_t s = 0; s < symCount; ++s) {
        books.push_back(std::make_unique<trading::orderbook::OrderBook>(s, poolCap / symCount + 1024, 1024));
    }

    trading::monitoring::LatencyTracker procLatency(500000);
    trading::monitoring::LatencyTracker e2eLatency(500000);

    std::atomic<bool> producerDone{false};
    std::atomic<uint64_t> processedCount{0};
    std::atomic<uint64_t> bookErrors{0};
    std::atomic<uint64_t> lastEventTsNs{trading::nowMonotonicNs()};

    const uint64_t startNs = trading::nowMonotonicNs();
    const uint64_t spikeThresholdNs = static_cast<uint64_t>(p99AlertUs * 1000.0);

    trading::concurrency::ThreadManager tm;

    // Producer thread: UDP multicast receive -> parse -> validate -> SPSC push
    tm.spawn("net_" + subId, netCpu, [&]() {
        feedHandler.run(g_running, maxEvents);
        producerDone.store(true, std::memory_order_release);
    });

    // Consumer thread: SPSC pop -> OrderBook update -> Latency metrics
    tm.spawn("proc_" + subId, procCpu, [&]() {
        trading::net::MarketEvent ev{};
        uint64_t spikeLogThrottle = 0;

        while (true) {
            if (ring.tryPop(ev)) {
                const uint64_t procStart = trading::nowMonotonicNs();
                lastEventTsNs.store(procStart, std::memory_order_relaxed);

                const uint32_t sym = ev.symbolId % symCount;
                if (!books[sym]->applyEvent(ev)) {
                    bookErrors.fetch_add(1, std::memory_order_relaxed);
                }

                const uint64_t procEnd = trading::nowMonotonicNs();
                const uint64_t pLat = (procEnd >= ev.receiveTimestampNs) ? (procEnd - ev.receiveTimestampNs) : 0;
                procLatency.record(pLat);

                if (ev.exchangeTimestampNs > 0 && procEnd >= ev.exchangeTimestampNs) {
                    const uint64_t e2e = procEnd - ev.exchangeTimestampNs;
                    e2eLatency.record(e2e);
                    if (e2e > spikeThresholdNs && (++spikeLogThrottle % 100 == 1)) {
                        char msg[160];
                        std::snprintf(msg, sizeof(msg), "Latency spike detected: %.2f us (threshold %.2f us)",
                                      static_cast<double>(e2e) / 1000.0, p99AlertUs);
                        logger.logWarn(trading::ErrorCategory::Performance, "OrderBookEngine",
                                       "latency_spike", msg, true, static_cast<double>(e2e) / 1000.0);
                    }
                }

                processedCount.fetch_add(1, std::memory_order_relaxed);
            } else {
                if (producerDone.load(std::memory_order_acquire) && ring.emptyApprox()) {
                    break;
                }
                if (idleTimeoutSec > 0 && processedCount.load(std::memory_order_relaxed) > 0) {
                    uint64_t idleNs = trading::nowMonotonicNs() - lastEventTsNs.load(std::memory_order_relaxed);
                    if (idleNs > static_cast<uint64_t>(idleTimeoutSec) * 1'000'000'000ULL) {
                        g_running.store(false, std::memory_order_relaxed);
                    }
                }
                std::this_thread::yield();
            }
        }
    });

    std::cout << "[" << subId << "] Listening on multicast " << mcastGroup << ":" << mcastPort << "\n" << std::flush;

    tm.joinAll();

    const uint64_t endNs = trading::nowMonotonicNs();
    const double elapsedSec = static_cast<double>(endNs - startNs) / 1e9;

    trading::monitoring::SystemMetricsSnapshot snap{};
    snap.packetsReceived   = feedHandler.packetsReceived();
    snap.packetsParsed     = feedHandler.packetsParsed();
    snap.malformedPackets  = feedHandler.malformedPackets();
    snap.sequenceGaps      = feedHandler.sequenceValidator().gapCount();
    snap.packetsLost       = feedHandler.sequenceValidator().totalLostPackets();
    snap.duplicatePackets  = feedHandler.sequenceValidator().duplicateCount();
    snap.outOfOrderPackets = feedHandler.sequenceValidator().outOfOrderCount();
    snap.queueOverflows    = ring.overflowCount();
    snap.peakQueueUtilPct  = ring.peakUtilizationPct();
    snap.orderBookUpdates  = processedCount.load();
    snap.orderBookErrors   = bookErrors.load();
    snap.elapsedSeconds    = elapsedSec;
    snap.throughputEventsPerSec = elapsedSec > 0.0 ? static_cast<double>(snap.orderBookUpdates) / elapsedSec : 0.0;
    snap.processingLatency = procLatency.computeStats();
    snap.endToEndLatency   = e2eLatency.computeStats();

    trading::monitoring::writeMetricsJson(metricsOut, subId, snap);

    char summary[160];
    std::snprintf(summary, sizeof(summary),
                  "Completed: rx=%llu parsed=%llu bad=%llu gaps=%llu lost=%llu p99=%.1fns tput=%.0f/s",
                  static_cast<unsigned long long>(snap.packetsReceived),
                  static_cast<unsigned long long>(snap.packetsParsed),
                  static_cast<unsigned long long>(snap.malformedPackets),
                  static_cast<unsigned long long>(snap.sequenceGaps),
                  static_cast<unsigned long long>(snap.packetsLost),
                  snap.processingLatency.p99Ns,
                  snap.throughputEventsPerSec);
    logger.logInfo("FeedSubscriber", "summary", summary);
    std::cout << "[" << subId << "] " << summary << "\n";

    logger.stop();
    return 0;
}

