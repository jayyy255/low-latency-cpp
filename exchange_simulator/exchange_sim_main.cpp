#include "MarketDataPublisher.hpp"
#include "MatchingEngine.hpp"
#include "OrderReceiver.hpp"
#include "common/Config.hpp"
#include "concurrency/ThreadManager.hpp"
#include "monitoring/AsyncLogger.hpp"

#include <atomic>
#include <csignal>
#include <cstdio>
#include <iostream>
#include <string>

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
    uint64_t overrideEvents = UINT64_MAX;
    uint64_t overrideRate   = UINT64_MAX;
    uint64_t overrideDrop   = UINT64_MAX;
    uint64_t overrideMal    = UINT64_MAX;
    uint16_t overrideMcastPort = 0;
    uint16_t overrideTcpPort   = 0;
    bool keepAliveAfterFeed    = false;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (arg == "--events" && i + 1 < argc) overrideEvents = std::stoull(argv[++i]);
        else if (arg == "--rate" && i + 1 < argc) overrideRate = std::stoull(argv[++i]);
        else if (arg == "--drop-every" && i + 1 < argc) overrideDrop = std::stoull(argv[++i]);
        else if (arg == "--malformed-every" && i + 1 < argc) overrideMal = std::stoull(argv[++i]);
        else if (arg == "--mcast-port" && i + 1 < argc) overrideMcastPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--tcp-port" && i + 1 < argc) overrideTcpPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (arg == "--keep-alive") keepAliveAfterFeed = true;
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    std::string logDir = cfg.getString("log_dir", "logs");
    trading::monitoring::AsyncLogger logger(logDir, "exchange_sim", 16384);
    logger.start();

    trading::exchange::PublisherConfig pubCfg;
    pubCfg.multicastGroup = cfg.getString("multicast_group", "239.255.0.1");
    pubCfg.port           = overrideMcastPort ? overrideMcastPort
                                              : static_cast<uint16_t>(cfg.getUint("multicast_port", 30001));
    pubCfg.interfaceIp    = cfg.getString("multicast_interface", "127.0.0.1");
    pubCfg.ratePerSec     = (overrideRate != UINT64_MAX) ? overrideRate
                                                         : cfg.getUint("sim_publish_rate_per_sec", 100000);
    pubCfg.totalEvents    = (overrideEvents != UINT64_MAX) ? overrideEvents
                                                           : cfg.getUint("sim_total_events", 200000);
    pubCfg.symbolCount    = static_cast<uint32_t>(cfg.getUint("sim_symbol_count", 8));
    pubCfg.dropEveryN     = (overrideDrop != UINT64_MAX) ? overrideDrop
                                                         : cfg.getUint("sim_drop_packet_every", 0);
    pubCfg.malformedEveryN = (overrideMal != UINT64_MAX) ? overrideMal
                                                         : cfg.getUint("sim_malformed_packet_every", 0);

    std::string tcpHost = cfg.getString("tcp_host", "127.0.0.1");
    uint16_t tcpPort    = overrideTcpPort ? overrideTcpPort
                                          : static_cast<uint16_t>(cfg.getUint("tcp_port", 30002));

    trading::exchange::MarketDataPublisher publisher;
    if (!publisher.init(pubCfg)) {
        logger.logError(trading::ErrorCategory::Network, "ExchangeSim", "mcast_init_failed",
                        "Failed to initialize UDP multicast publisher");
        std::cerr << "Failed to initialize multicast publisher\n";
        logger.stop();
        return 1;
    }

    trading::exchange::MatchingEngine engine;
    trading::exchange::OrderReceiver receiver(engine, &logger);
    if (!receiver.start(tcpHost, tcpPort)) {
        std::cerr << "Failed to start TCP order receiver on " << tcpHost << ":" << tcpPort << "\n";
        logger.stop();
        return 1;
    }

    logger.logInfo("ExchangeSim", "started", "Exchange simulator started (UDP multicast + TCP order server)");
    std::cout << "[ExchangeSim] Multicast=" << pubCfg.multicastGroup << ":" << pubCfg.port
              << " TCP=" << tcpHost << ":" << tcpPort
              << " Rate=" << pubCfg.ratePerSec << "/s Events=" << pubCfg.totalEvents << "\n"
              << std::flush;

    trading::concurrency::ThreadManager tm;
    tm.spawn("order_rx", -1, [&]() {
        receiver.run(g_running);
    });

    publisher.runFeed(g_running);

    if (keepAliveAfterFeed) {
        while (g_running.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    } else {
        g_running.store(false, std::memory_order_relaxed);
    }

    tm.joinAll();
    receiver.stop();

    char summary[160];
    std::snprintf(summary, sizeof(summary),
                  "Stopped: sent=%llu drops=%llu malformed=%llu tcp_orders=%llu",
                  static_cast<unsigned long long>(publisher.packetsSent()),
                  static_cast<unsigned long long>(publisher.injectedDrops()),
                  static_cast<unsigned long long>(publisher.injectedMalformed()),
                  static_cast<unsigned long long>(engine.processedOrders()));
    logger.logInfo("ExchangeSim", "stopped", summary);
    std::cout << "[ExchangeSim] " << summary << "\n";

    logger.stop();
    return 0;
}

