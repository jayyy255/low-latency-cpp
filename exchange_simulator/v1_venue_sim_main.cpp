#include "common/Config.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/PacketParser.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "network/Protocol.hpp"
#include "network/SocketUtils.hpp"
#include "network/TCPServer.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <deque>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {
std::atomic<bool> g_running{true};

void signalHandler(int) {
    g_running.store(false, std::memory_order_relaxed);
}

struct DelayedPacket {
    uint64_t                    releaseAtCount{0};
    trading::net::MarketDataPacket pkt{};
};

void publishVenueFeed(const std::string& venueName,
                      uint32_t venueId,
                      const std::string& destHost,
                      uint16_t destPort,
                      uint64_t totalEvents,
                      uint64_t ratePerSec,
                      uint64_t reorderEveryN,
                      uint64_t reorderDelayPackets,
                      std::atomic<uint64_t>& totalSentOut,
                      std::atomic<uint64_t>& totalReorderedOut) {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return;
    trading::net::setSocketSendBuffer(fd, 4 * 1024 * 1024);

    sockaddr_in dest{};
    dest.sin_family = AF_INET;
    dest.sin_port   = htons(destPort);
    ::inet_pton(AF_INET, destHost.c_str(), &dest.sin_addr);

    auto sendPkt = [&](const trading::net::MarketDataPacket& pkt) {
        ::sendto(fd, &pkt, sizeof(pkt), 0, reinterpret_cast<const sockaddr*>(&dest), sizeof(dest));
        totalSentOut.fetch_add(1, std::memory_order_relaxed);
    };

    uint64_t rng = 0x9E3779B97F4A7C15ULL ^ (static_cast<uint64_t>(venueId + 1) * 0xBF58476D1CE4E5B9ULL);
    auto nextRand = [&]() -> uint64_t {
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return rng;
    };

    struct ActiveOrd { uint64_t id; uint8_t side; };
    std::vector<ActiveOrd> activeOrders;
    activeOrders.reserve(512);
    std::deque<DelayedPacket> withheld;

    const int64_t basePrice = 10000 + static_cast<int64_t>(venueId) * 5000;
    const uint64_t startNs  = trading::nowMonotonicNs();
    const double nsPerEvent = ratePerSec > 0 ? (1e9 / static_cast<double>(ratePerSec)) : 0.0;
    uint64_t nextOrderId    = static_cast<uint64_t>(venueId + 1) * 1'000'000ULL;

    for (uint64_t seq = 1; seq <= totalEvents && g_running.load(std::memory_order_relaxed); ++seq) {
        const uint64_t r = nextRand();
        trading::net::MarketDataPacket pkt{};
        pkt.sequenceNumber      = seq;
        pkt.exchangeTimestampNs = trading::nowMonotonicNs();
        pkt.symbolId            = venueId;
        pkt.side                = static_cast<uint8_t>((r >> 8) & 1U);
        const int64_t offset    = static_cast<int64_t>((r >> 16) % 20) + 1;
        pkt.quantity            = 10 + static_cast<uint32_t>((r >> 24) % 100);

        const uint64_t pick = (r >> 32) % 10;
        if (activeOrders.size() < 256 && (pick < 5 || activeOrders.empty())) {
            pkt.eventType = static_cast<uint8_t>(trading::EventType::NewOrder);
            pkt.orderId   = nextOrderId++;
            pkt.price     = (pkt.side == 0) ? (basePrice - offset) : (basePrice + offset);
            activeOrders.push_back(ActiveOrd{pkt.orderId, pkt.side});
        } else if (pick < 8 && !activeOrders.empty()) {
            const std::size_t idx = static_cast<std::size_t>((r >> 40) % activeOrders.size());
            pkt.eventType = static_cast<uint8_t>(trading::EventType::ModifyOrder);
            pkt.orderId   = activeOrders[idx].id;
            pkt.side      = activeOrders[idx].side;
            pkt.price     = (pkt.side == 0) ? (basePrice - offset) : (basePrice + offset);
        } else {
            const std::size_t idx = static_cast<std::size_t>((r >> 40) % activeOrders.size());
            pkt.eventType = static_cast<uint8_t>(trading::EventType::CancelOrder);
            pkt.orderId   = activeOrders[idx].id;
            pkt.side      = activeOrders[idx].side;
            pkt.price     = (pkt.side == 0) ? (basePrice - offset) : (basePrice + offset);
            activeOrders[idx] = activeOrders.back();
            activeOrders.pop_back();
        }
        trading::net::finalizeMarketDataPacket(pkt);

        // Simulated packet delay / reordering (e.g., 100, 101, 103, 104, 102)
        // Guarantees withheld packets arrive within reorder buffer bounds.
        if (reorderEveryN > 0 && reorderDelayPackets > 0 &&
            (seq % reorderEveryN == 0) && (seq + reorderDelayPackets <= totalEvents)) {
            withheld.push_back(DelayedPacket{seq + reorderDelayPackets, pkt});
            totalReorderedOut.fetch_add(1, std::memory_order_relaxed);
        } else {
            sendPkt(pkt);
        }

        // Release any delayed packets whose delivery point has arrived
        while (!withheld.empty() && withheld.front().releaseAtCount <= seq) {
            sendPkt(withheld.front().pkt);
            withheld.pop_front();
        }

        if (nsPerEvent > 0.0 && (seq & 0x1F) == 0) {
            const uint64_t targetNs = startNs + static_cast<uint64_t>(static_cast<double>(seq) * nsPerEvent);
            const uint64_t nowNs    = trading::nowMonotonicNs();
            if (targetNs > nowNs + 50'000ULL) {
                std::this_thread::sleep_for(std::chrono::nanoseconds(targetNs - nowNs));
            }
        }
    }

    // Flush any remaining withheld packets so simulation guarantee holds
    while (!withheld.empty()) {
        sendPkt(withheld.front().pkt);
        withheld.pop_front();
    }

    ::close(fd);
    std::cout << "[v1_venue_sim][" << venueName << "] Published " << totalEvents
              << " events to " << destHost << ":" << destPort << "\n" << std::flush;
}

} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    std::string configPath = "config/v1_system.conf";
    uint64_t overrideEvents = UINT64_MAX;
    uint64_t overrideRate   = UINT64_MAX;
    uint64_t overrideReorderEvery = UINT64_MAX;
    uint64_t overrideReorderDelay = UINT64_MAX;
    bool keepAlive = false;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--config" && i + 1 < argc) configPath = argv[++i];
        else if (a == "--events" && i + 1 < argc) overrideEvents = std::stoull(argv[++i]);
        else if (a == "--rate" && i + 1 < argc) overrideRate = std::stoull(argv[++i]);
        else if (a == "--reorder-every" && i + 1 < argc) overrideReorderEvery = std::stoull(argv[++i]);
        else if (a == "--reorder-delay" && i + 1 < argc) overrideReorderDelay = std::stoull(argv[++i]);
        else if (a == "--keep-alive") keepAlive = true;
    }

    trading::Config cfg;
    cfg.loadFromFile(configPath);

    const std::string nseHost = cfg.getString("nse_udp_host", "127.0.0.1");
    const uint16_t    nsePort = static_cast<uint16_t>(cfg.getUint("nse_udp_port", 31101));
    const std::string nasHost = cfg.getString("nasdaq_udp_host", "127.0.0.1");
    const uint16_t    nasPort = static_cast<uint16_t>(cfg.getUint("nasdaq_udp_port", 31102));
    const std::string cbHost  = cfg.getString("coinbase_udp_host", "127.0.0.1");
    const uint16_t    cbPort  = static_cast<uint16_t>(cfg.getUint("coinbase_udp_port", 31103));

    const uint64_t eventsPerVenue = (overrideEvents != UINT64_MAX) ? overrideEvents : cfg.getUint("sim_events_per_venue", 10000);
    const uint64_t ratePerSec     = (overrideRate != UINT64_MAX) ? overrideRate : cfg.getUint("sim_rate_per_sec", 50000);
    const uint64_t reorderEvery   = (overrideReorderEvery != UINT64_MAX) ? overrideReorderEvery : cfg.getUint("sim_reorder_every_n", 50);
    const uint64_t reorderDelay   = (overrideReorderDelay != UINT64_MAX) ? overrideReorderDelay : cfg.getUint("sim_reorder_delay_packets", 3);

    const std::string omsHost = cfg.getString("oms_tcp_host", "127.0.0.1");
    const uint16_t    omsPort = static_cast<uint16_t>(cfg.getUint("oms_tcp_port", 31200));

    trading::monitoring::AsyncLogger logger(cfg.getString("log_dir", "logs"), "v1_venue_sim", 8192);
    logger.start();

    // Simulated External OMS TCP Endpoint (acknowledges/rejects orders without internal OMS routing)
    trading::net::TCPServer omsServer;
    if (!omsServer.start(omsHost, omsPort)) {
        std::cerr << "[v1_venue_sim] Failed to bind simulated OMS TCP endpoint on " << omsHost << ":" << omsPort << "\n";
        logger.stop();
        return 1;
    }

    std::atomic<uint64_t> omsAckCount{0};
    std::atomic<uint64_t> omsRejectCount{0};
    std::atomic<uint64_t> nextOmsOrderId{500000};

    auto omsHandler = [&](const trading::net::OrderRequestPacket& req) {
        trading::net::ExecutionReportPacket rep{};
        rep.clientOrderId       = req.clientOrderId;
        rep.clientTimestampNs   = req.clientTimestampNs;
        rep.exchangeTimestampNs = trading::nowMonotonicNs();
        rep.symbolId            = req.symbolId;
        rep.side                = req.side;
        rep.execPrice           = req.price;

        trading::net::OrderRequestPacket check{};
        auto err = trading::market_data::PacketParser::validateOrderRequest(
            reinterpret_cast<const uint8_t*>(&req), sizeof(req), check);
        if (err != trading::market_data::ParseError::None || req.price <= 0 || req.quantity == 0) {
            rep.status     = static_cast<uint8_t>(trading::OrderStatus::Rejected);
            rep.rejectCode = 1;
            omsRejectCount.fetch_add(1, std::memory_order_relaxed);
        } else {
            rep.exchangeOrderId   = nextOmsOrderId.fetch_add(1, std::memory_order_relaxed);
            rep.status            = static_cast<uint8_t>(trading::OrderStatus::Accepted);
            rep.filledQuantity    = 0;
            rep.remainingQuantity = req.quantity;
            omsAckCount.fetch_add(1, std::memory_order_relaxed);
        }
        trading::net::finalizeExecutionReportPacket(rep);
        return rep;
    };

    trading::concurrency::ThreadManager tm;
    tm.spawn("v1_oms_tcp", -1, [&]() {
        while (g_running.load(std::memory_order_relaxed)) {
            omsServer.pollOnce(20, omsHandler);
        }
    });

    std::atomic<uint64_t> totalUdpSent{0};
    std::atomic<uint64_t> totalReordered{0};

    std::cout << "[v1_venue_sim] Started: NSE=" << nsePort << " NASDAQ=" << nasPort
              << " Coinbase=" << cbPort << " OMS_TCP=" << omsPort
              << " (reorderEvery=" << reorderEvery << ", delay=" << reorderDelay << ")\n" << std::flush;

    {
        trading::concurrency::ThreadManager feedThreads;
        feedThreads.spawn("pub_NSE", -1, [&]() {
            publishVenueFeed("NSE", 0, nseHost, nsePort, eventsPerVenue, ratePerSec,
                             reorderEvery, reorderDelay, totalUdpSent, totalReordered);
        });
        feedThreads.spawn("pub_NASDAQ", -1, [&]() {
            publishVenueFeed("NASDAQ", 1, nasHost, nasPort, eventsPerVenue, ratePerSec,
                             reorderEvery, reorderDelay, totalUdpSent, totalReordered);
        });
        feedThreads.spawn("pub_Coinbase", -1, [&]() {
            publishVenueFeed("Coinbase", 2, cbHost, cbPort, eventsPerVenue, ratePerSec,
                             reorderEvery, reorderDelay, totalUdpSent, totalReordered);
        });
        feedThreads.joinAll();
    }

    if (keepAlive) {
        while (g_running.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    } else {
        g_running.store(false, std::memory_order_relaxed);
    }

    tm.joinAll();
    omsServer.stop();

    char summary[160];
    std::snprintf(summary, sizeof(summary),
                  "Stopped: udp_sent=%llu reordered=%llu oms_ack=%llu oms_rej=%llu",
                  static_cast<unsigned long long>(totalUdpSent.load()),
                  static_cast<unsigned long long>(totalReordered.load()),
                  static_cast<unsigned long long>(omsAckCount.load()),
                  static_cast<unsigned long long>(omsRejectCount.load()));
    logger.logInfo("v1_venue_sim", "stopped", summary);
    std::cout << "[v1_venue_sim] " << summary << "\n";
    logger.stop();
    return 0;
}
