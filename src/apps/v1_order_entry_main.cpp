#include "common/Config.hpp"
#include "concurrency/MPSCQueue.hpp"
#include "concurrency/ThreadManager.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "order_entry/OrderEntryTypes.hpp"
#include "order_entry/OrderSender.hpp"

#include <atomic>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>

namespace {
std::atomic<bool> g_running{true};
void signalHandler(int) {
    g_running.store(false, std::memory_order_relaxed);
}
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    std::string configPath = "config/v1_system.conf";
    uint64_t overrideOrdersPerProd = UINT64_MAX;
    std::string metricsOut = "";

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (a == "--orders-per-producer" && i + 1 < argc) overrideOrdersPerProd = std::stoull(argv[++i]);
        else if (a == "--metrics-out" && i + 1 < argc) metricsOut = argv[++i];
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    const std::string omsHost   = cfg.getString("oms_tcp_host", "127.0.0.1");
    const uint16_t    omsPort   = static_cast<uint16_t>(cfg.getUint("oms_tcp_port", 31200));
    const std::size_t mpscCap   = static_cast<std::size_t>(cfg.getUint("mpsc_capacity", 16384));
    const uint64_t    ordersPer = (overrideOrdersPerProd != UINT64_MAX)
                                      ? overrideOrdersPerProd
                                      : cfg.getUint("orders_per_producer", 2000);
    const int maxReconnect      = static_cast<int>(cfg.getInt("tcp_reconnect_attempts", 5));
    const int reconnectMs       = static_cast<int>(cfg.getInt("tcp_reconnect_interval_ms", 100));
    const std::string logDir    = cfg.getString("log_dir", "logs");
    const std::string resDir    = cfg.getString("results_dir", "results");
    if (metricsOut.empty()) metricsOut = resDir + "/v1_order_entry_metrics.json";

    trading::monitoring::AsyncLogger logger(logDir, "v1_order_entry", 8192);
    logger.start();

    // Version 1 Order Entry Pipeline:
    // 3 Independent Order Producers -> 1 Bounded MPSC Queue -> 1 OrderSender -> 1 TCP Connection -> External OMS
    trading::concurrency::MPSCQueue<trading::order_entry::OutboundOrder> mpsc(mpscCap);
    trading::order_entry::OrderSender sender(mpsc, omsHost, omsPort, maxReconnect, reconnectMs, &logger);

    if (!sender.connectInitial()) {
        std::cerr << "[v1_order_entry] Could not connect to OMS at " << omsHost << ":" << omsPort << "\n";
        logger.stop();
        return 1;
    }

    std::atomic<bool> producersDone{false};
    std::atomic<uint64_t> createdCount{0};
    std::atomic<uint64_t> validatedCount{0};
    std::atomic<uint64_t> enqueuedCount{0};
    std::atomic<uint64_t> rejectedQueueFullCount{0};

    const uint64_t startNs = trading::nowMonotonicNs();

    trading::concurrency::ThreadManager senderMgr;
    senderMgr.spawn("v1_ord_sender", -1, [&]() {
        sender.run(producersDone, g_running);
    });

    auto runProducer = [&](trading::order_entry::Venue venue, uint64_t idOffset) {
        for (uint64_t i = 1; i <= ordersPer && g_running.load(std::memory_order_relaxed); ++i) {
            trading::order_entry::OutboundOrder ord{};
            ord.clientOrderId = idOffset + i;
            ord.createdNs     = trading::nowMonotonicNs();
            ord.symbolId      = static_cast<uint32_t>(venue);
            ord.venue         = venue;
            ord.price         = 10000 + static_cast<int64_t>(venue) * 5000 + static_cast<int64_t>(i % 25);
            ord.quantity      = 10 + static_cast<uint32_t>(i % 90);
            ord.side          = (i & 1U) ? trading::Side::Bid : trading::Side::Ask;
            ord.action        = 1;
            ord.state         = trading::order_entry::OrderLifecycleState::Created;
            createdCount.fetch_add(1, std::memory_order_relaxed);

            if (!trading::order_entry::validateOutboundOrder(ord)) {
                continue;
            }
            ord.state = trading::order_entry::OrderLifecycleState::ValidatedLocal;
            validatedCount.fetch_add(1, std::memory_order_relaxed);

            // Explicit backpressure policy: brief bounded retry, then explicit rejection (no silent loss)
            bool pushed = false;
            for (int attempt = 0; attempt < 200; ++attempt) {
                ord.enqueuedNs = trading::nowMonotonicNs();
                ord.state      = trading::order_entry::OrderLifecycleState::Enqueued;
                if (mpsc.tryPush(ord)) {
                    pushed = true;
                    break;
                }
                std::this_thread::yield();
            }

            if (pushed) {
                enqueuedCount.fetch_add(1, std::memory_order_relaxed);
            } else {
                ord.state = trading::order_entry::OrderLifecycleState::RejectedQueueFull;
                rejectedQueueFullCount.fetch_add(1, std::memory_order_relaxed);
                logger.logWarn(trading::ErrorCategory::Concurrency, "OrderProducer",
                               "mpsc_queue_full_reject", "Order explicitly rejected due to MPSC backpressure");
            }
        }
    };

    {
        trading::concurrency::ThreadManager prodMgr;
        prodMgr.spawn("prod_NSE", -1, [&]() { runProducer(trading::order_entry::Venue::NSE, 1'000'000ULL); });
        prodMgr.spawn("prod_NASDAQ", -1, [&]() { runProducer(trading::order_entry::Venue::NASDAQ, 2'000'000ULL); });
        prodMgr.spawn("prod_Coinbase", -1, [&]() { runProducer(trading::order_entry::Venue::Coinbase, 3'000'000ULL); });
        prodMgr.joinAll();
    }

    producersDone.store(true, std::memory_order_release);
    senderMgr.joinAll();
    sender.disconnect();

    const uint64_t endNs = trading::nowMonotonicNs();
    const double elapsed = static_cast<double>(endNs - startNs) / 1e9;
    const auto sm = sender.snapshotMetrics();
    const double tput = elapsed > 0.0 ? static_cast<double>(sm.omsAcknowledged) / elapsed : 0.0;

    std::error_code ec;
    auto parent = std::filesystem::path(metricsOut).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, ec);

    std::ofstream out(metricsOut);
    if (out.is_open()) {
        out << std::fixed << std::setprecision(2);
        out << "{\n"
            << "  \"producers\": 3,\n"
            << "  \"orders_created\": " << createdCount.load() << ",\n"
            << "  \"orders_validated_local\": " << validatedCount.load() << ",\n"
            << "  \"orders_enqueued\": " << enqueuedCount.load() << ",\n"
            << "  \"orders_rejected_queue_full\": " << rejectedQueueFullCount.load() << ",\n"
            << "  \"mpsc_overflow_events\": " << mpsc.overflowCount() << ",\n"
            << "  \"mpsc_peak_util_pct\": " << mpsc.peakUtilizationPct() << ",\n"
            << "  \"orders_dequeued\": " << sm.dequeued << ",\n"
            << "  \"orders_sent_local_tcp\": " << sm.sentToLocalTcp << ",\n"
            << "  \"orders_oms_acknowledged\": " << sm.omsAcknowledged << ",\n"
            << "  \"orders_oms_rejected\": " << sm.omsRejected << ",\n"
            << "  \"send_failures\": " << sm.sendFailures << ",\n"
            << "  \"reconnects\": " << sm.reconnects << ",\n"
            << "  \"elapsed_seconds\": " << elapsed << ",\n"
            << "  \"throughput_acked_per_sec\": " << tput << ",\n"
            << "  \"enqueue_to_send_ns\": { \"p50\": " << sm.enqueueToSendLat.p50Ns
            << ", \"p99\": " << sm.enqueueToSendLat.p99Ns << ", \"p99_9\": " << sm.enqueueToSendLat.p999Ns << " },\n"
            << "  \"send_to_oms_ack_ns\": { \"p50\": " << sm.sendToAckLat.p50Ns
            << ", \"p99\": " << sm.sendToAckLat.p99Ns << ", \"p99_9\": " << sm.sendToAckLat.p999Ns << " },\n"
            << "  \"e2e_order_ns\": { \"p50\": " << sm.e2eOrderLat.p50Ns
            << ", \"p99\": " << sm.e2eOrderLat.p99Ns << ", \"p99_9\": " << sm.e2eOrderLat.p999Ns
            << ", \"max\": " << sm.e2eOrderLat.maxNs << " }\n"
            << "}\n";
    }

    std::cout << "[v1_order_entry] created=" << createdCount.load()
              << " enqueued=" << enqueuedCount.load()
              << " sent_tcp=" << sm.sentToLocalTcp
              << " oms_ack=" << sm.omsAcknowledged
              << " rej_qfull=" << rejectedQueueFullCount.load()
              << " send_fail=" << sm.sendFailures
              << " tput=" << std::fixed << std::setprecision(0) << tput << " ord/s"
              << " ack_p50=" << std::setprecision(1) << (sm.sendToAckLat.p50Ns / 1000.0) << "us"
              << " ack_p99=" << (sm.sendToAckLat.p99Ns / 1000.0) << "us\n";

    logger.stop();
    return sm.sendFailures > 0 ? 1 : 0;
}

