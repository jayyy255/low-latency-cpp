#include "common/Config.hpp"
#include "market_data/VenuePipeline.hpp"
#include "monitoring/AsyncLogger.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {
std::atomic<bool> g_stopRequested{false};
void signalHandler(int) {
    g_stopRequested.store(true, std::memory_order_relaxed);
}
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    std::string configPath = "config/v1_system.conf";
    int idleTimeoutSec = 2;
    bool dumpBooks = false;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (a == "--idle-timeout" && i + 1 < argc) idleTimeoutSec = std::stoi(argv[++i]);
        else if (a == "--dump-books") dumpBooks = true;
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    const std::string logDir     = cfg.getString("log_dir", "logs");
    const std::string resultsDir = cfg.getString("results_dir", "results");
    const int         recvBuf    = static_cast<int>(cfg.getInt("udp_recv_buffer_bytes", 4 * 1024 * 1024));
    const std::size_t spscCap    = static_cast<std::size_t>(cfg.getUint("spsc_capacity", 65536));
    const std::size_t poolCap    = static_cast<std::size_t>(cfg.getUint("order_pool_capacity", 65536));
    const std::size_t reordCap   = static_cast<std::size_t>(cfg.getUint("reorder_buffer_capacity", 256));
    const uint64_t    gapMs      = cfg.getUint("reorder_gap_timeout_ms", 500);

    trading::monitoring::AsyncLogger logger(logDir, "v1_market_data", 16384);
    logger.start();

    auto makeVenueCfg = [&](const std::string& name, uint32_t id,
                            const std::string& hostKey, const std::string& portKey,
                            uint16_t defaultPort, int rxCpu, int consCpu) {
        trading::market_data::VenuePipelineConfig vc;
        vc.venueName         = name;
        vc.venueId           = id;
        vc.bindHost          = cfg.getString(hostKey, "127.0.0.1");
        vc.udpPort           = static_cast<uint16_t>(cfg.getUint(portKey, defaultPort));
        vc.recvBufBytes      = recvBuf;
        vc.spscCapacity      = spscCap;
        vc.orderPoolCapacity = poolCap;
        vc.reorderCapacity   = reordCap;
        vc.gapTimeoutMs      = gapMs;
        vc.receiverCpu       = rxCpu;
        vc.consumerCpu       = consCpu;
        vc.idleTimeoutSec    = idleTimeoutSec;
        return vc;
    };

    // Version 1 Active Architecture:
    // 3 Independent UDP Receivers -> 3 SPSC Queues -> 3 Consumers -> 3 Independent Order Books
    std::vector<std::unique_ptr<trading::market_data::VenuePipeline>> venues;
    venues.push_back(std::make_unique<trading::market_data::VenuePipeline>(
        makeVenueCfg("NSE", 0, "nse_udp_host", "nse_udp_port", 31101, 0, 1), &logger));
    venues.push_back(std::make_unique<trading::market_data::VenuePipeline>(
        makeVenueCfg("NASDAQ", 1, "nasdaq_udp_host", "nasdaq_udp_port", 31102, 2, 3), &logger));
    venues.push_back(std::make_unique<trading::market_data::VenuePipeline>(
        makeVenueCfg("Coinbase", 2, "coinbase_udp_host", "coinbase_udp_port", 31103, 4, 5), &logger));

    for (auto& v : venues) {
        if (!v->start()) {
            std::cerr << "[v1_market_data] Failed to start venue pipeline\n";
            for (auto& other : venues) other->stop();
            logger.stop();
            return 1;
        }
    }

    std::cout << "[v1_market_data] 3 independent venue pipelines active (NSE, NASDAQ, Coinbase)\n" << std::flush;

    while (!g_stopRequested.load(std::memory_order_relaxed)) {
        bool anyRunning = false;
        for (const auto& v : venues) {
            if (v->isRunning()) anyRunning = true;
        }
        if (!anyRunning) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    for (auto& v : venues) {
        v->stop();
    }

    int exitCode = 0;
    for (const auto& v : venues) {
        auto m = v->snapshotMetrics();
        std::string lower = m.venueName;
        for (char& c : lower) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        trading::market_data::writeVenueMetricsJson(resultsDir + "/v1_" + lower + "_metrics.json", m);

        std::cout << "[v1_market_data][" << m.venueName << "] valid=" << (m.bookValid ? "YES" : "NO")
                  << " health=" << trading::market_data::feedHealthToString(m.health)
                  << " rx=" << m.packetsReceived
                  << " delivered=" << m.eventsDeliveredToBook
                  << " reordered=" << m.outOfOrderBuffered
                  << " gaps=" << m.gapsDetected << "/" << m.gapsResolved
                  << " overflows=" << m.spscOverflows
                  << " bestBid=" << m.bestBid << " bestAsk=" << m.bestAsk
                  << " e2e_p50=" << m.e2eLat.p50Ns << "ns e2e_p99=" << m.e2eLat.p99Ns << "ns\n";

        if (dumpBooks) {
            std::cout << v->orderBook().dumpInternalSnapshot(m.venueName, 5);
        }

        if (!m.bookValid) exitCode = 1;
    }

    logger.stop();
    return exitCode;
}

