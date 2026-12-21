#include "common/Config.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "monitoring/Metrics.hpp"
#include "network/TCPClient.hpp"

#include <atomic>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iomanip>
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
    std::string clientId   = "gw1";
    std::string metricsOut = "";
    uint64_t    numOrders  = 5000;
    uint16_t    overridePort = 0;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (arg == "--id" && i + 1 < argc) clientId = argv[++i];
        else if (arg == "--orders" && i + 1 < argc) numOrders = std::stoull(argv[++i]);
        else if (arg == "--metrics-out" && i + 1 < argc) metricsOut = argv[++i];
        else if (arg == "--tcp-port" && i + 1 < argc) overridePort = static_cast<uint16_t>(std::stoul(argv[++i]));
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    std::string logDir     = cfg.getString("log_dir", "logs");
    std::string resultsDir = cfg.getString("results_dir", "results");
    if (metricsOut.empty()) {
        metricsOut = resultsDir + "/" + clientId + "_tcp_metrics.json";
    }

    std::string host = cfg.getString("tcp_host", "127.0.0.1");
    uint16_t    port = overridePort ? overridePort : static_cast<uint16_t>(cfg.getUint("tcp_port", 30002));
    int reconnectMs  = static_cast<int>(cfg.getInt("tcp_reconnect_interval_ms", 250));
    int maxReconnect = static_cast<int>(cfg.getInt("tcp_max_reconnect_attempts", 10));

    trading::monitoring::AsyncLogger logger(logDir, "order_gw_" + clientId, 8192);
    logger.start();

    trading::net::TCPClient client;
    if (!client.connectTo(host, port)) {
        logger.logWarn(trading::ErrorCategory::Network, "OrderGateway", "tcp_connect_retry",
                       "Initial TCP connect failed, attempting reconnect");
        if (!client.reconnect(maxReconnect, reconnectMs)) {
            logger.logError(trading::ErrorCategory::Network, "OrderGateway", "tcp_connect_failed",
                            "Failed to connect to TCP OrderReceiver");
            std::cerr << "[" << clientId << "] Failed to connect to " << host << ":" << port << "\n";
            logger.stop();
            return 1;
        }
    }

    logger.logInfo("OrderGateway", "connected", "Connected to Exchange TCP OrderReceiver");

    trading::monitoring::LatencyTracker rttTracker(numOrders + 16);
    uint64_t sent = 0;
    uint64_t filled = 0;
    uint64_t partial = 0;
    uint64_t rejected = 0;
    uint64_t errors = 0;

    const uint64_t startNs = trading::nowMonotonicNs();

    for (uint64_t i = 1; i <= numOrders && g_running.load(std::memory_order_relaxed); ++i) {
        trading::net::OrderRequestPacket req{};
        req.clientOrderId     = i;
        req.clientTimestampNs = trading::nowMonotonicNs();
        req.symbolId          = static_cast<uint32_t>(i % 8);
        req.price             = 10000 + static_cast<int64_t>(i % 50);
        req.quantity          = (i % 5 == 0) ? 150 : 50; // Mix of full & partial fills
        req.side              = static_cast<uint8_t>(i & 1U);
        req.action            = 1; // New order

        if (!client.sendOrder(req)) {
            ++errors;
            logger.logError(trading::ErrorCategory::Network, "OrderGateway", "tcp_send_failed",
                            "TCP sendOrder failed, reconnecting");
            if (!client.reconnect(maxReconnect, reconnectMs)) {
                break;
            }
            continue;
        }
        ++sent;

        trading::net::ExecutionReportPacket rep{};
        if (!client.receiveExecutionReport(rep, 2000)) {
            ++errors;
            logger.logError(trading::ErrorCategory::Network, "OrderGateway", "tcp_recv_failed",
                            "TCP receiveExecutionReport failed");
            continue;
        }

        const uint64_t nowNs = trading::nowMonotonicNs();
        if (nowNs >= req.clientTimestampNs) {
            rttTracker.record(nowNs - req.clientTimestampNs);
        }

        auto st = static_cast<trading::OrderStatus>(rep.status);
        if (st == trading::OrderStatus::Filled) ++filled;
        else if (st == trading::OrderStatus::PartiallyFilled) ++partial;
        else if (st == trading::OrderStatus::Rejected) ++rejected;
    }

    const uint64_t endNs = trading::nowMonotonicNs();
    const double elapsed = static_cast<double>(endNs - startNs) / 1e9;
    const auto stats = rttTracker.computeStats();
    const double tput = elapsed > 0.0 ? static_cast<double>(sent) / elapsed : 0.0;

    std::error_code ec;
    auto parent = std::filesystem::path(metricsOut).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, ec);

    std::ofstream out(metricsOut);
    if (out.is_open()) {
        out << std::fixed << std::setprecision(2);
        out << "{\n"
            << "  \"label\": \"" << clientId << "_tcp\",\n"
            << "  \"orders_sent\": " << sent << ",\n"
            << "  \"orders_filled\": " << filled << ",\n"
            << "  \"orders_partial\": " << partial << ",\n"
            << "  \"orders_rejected\": " << rejected << ",\n"
            << "  \"network_errors\": " << errors << ",\n"
            << "  \"reconnects\": " << client.reconnectCount() << ",\n"
            << "  \"elapsed_seconds\": " << elapsed << ",\n"
            << "  \"throughput_orders_per_sec\": " << tput << ",\n"
            << "  \"rtt_latency_ns\": {\n"
            << "    \"count\": " << stats.count << ",\n"
            << "    \"min\": " << stats.minNs << ",\n"
            << "    \"mean\": " << stats.meanNs << ",\n"
            << "    \"jitter_stddev\": " << stats.stddevNs << ",\n"
            << "    \"p50\": " << stats.p50Ns << ",\n"
            << "    \"p95\": " << stats.p95Ns << ",\n"
            << "    \"p99\": " << stats.p99Ns << ",\n"
            << "    \"p99_9\": " << stats.p999Ns << ",\n"
            << "    \"max\": " << stats.maxNs << "\n"
            << "  }\n"
            << "}\n";
    }

    char summary[160];
    std::snprintf(summary, sizeof(summary),
                  "TCP Orders: sent=%llu filled=%llu partial=%llu err=%llu rtt_p50=%.1fus rtt_p99=%.1fus tput=%.0f/s",
                  static_cast<unsigned long long>(sent),
                  static_cast<unsigned long long>(filled),
                  static_cast<unsigned long long>(partial),
                  static_cast<unsigned long long>(errors),
                  stats.p50Ns / 1000.0,
                  stats.p99Ns / 1000.0,
                  tput);
    logger.logInfo("OrderGateway", "summary", summary);
    std::cout << "[" << clientId << "] " << summary << "\n";

    client.disconnect();
    logger.stop();
    return errors > 0 ? 1 : 0;
}

