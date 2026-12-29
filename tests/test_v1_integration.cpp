#include "test_framework.hpp"
#include "concurrency/MPSCQueue.hpp"
#include "market_data/VenuePipeline.hpp"
#include "network/TCPServer.hpp"
#include "order_entry/OrderEntryTypes.hpp"
#include "order_entry/OrderSender.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace trading;
using namespace trading::concurrency;
using namespace trading::market_data;
using namespace trading::net;
using namespace trading::order_entry;

static void sendUdpPacket(int fd, uint16_t port, const MarketDataPacket& pkt) {
    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr);
    ::sendto(fd, &pkt, sizeof(pkt), 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
}

TEST_CASE(V1ThreeIndependentVenuesWithPacketReordering) {
    VenuePipelineConfig nseCfg{"NSE", 0, "127.0.0.1", 31501, 2 * 1024 * 1024, 4096, 4096, 64, 500, -1, -1, 0};
    VenuePipelineConfig nasCfg{"NASDAQ", 1, "127.0.0.1", 31502, 2 * 1024 * 1024, 4096, 4096, 64, 500, -1, -1, 0};
    VenuePipelineConfig cbCfg{"Coinbase", 2, "127.0.0.1", 31503, 2 * 1024 * 1024, 4096, 4096, 64, 500, -1, -1, 0};

    VenuePipeline nse(nseCfg), nas(nasCfg), cb(cbCfg);
    EXPECT_TRUE(nse.start());
    EXPECT_TRUE(nas.start());
    EXPECT_TRUE(cb.start());

    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    int txFd = ::socket(AF_INET, SOCK_DGRAM, 0);
    EXPECT_TRUE(txFd >= 0);

    // Send 5 packets to each venue in reordered arrival sequence: 100, 101, 103, 104, 102
    const uint64_t arrivalOrder[5] = {100, 101, 103, 104, 102};
    const uint16_t ports[3]        = {31501, 31502, 31503};
    const int64_t  basePrices[3]   = {10000, 20000, 30000};

    for (int v = 0; v < 3; ++v) {
        for (int i = 0; i < 5; ++i) {
            MarketDataPacket pkt{};
            pkt.sequenceNumber      = arrivalOrder[i];
            pkt.exchangeTimestampNs = nowMonotonicNs();
            pkt.orderId             = static_cast<uint64_t>(v * 1000 + arrivalOrder[i]);
            pkt.symbolId            = static_cast<uint32_t>(v);
            pkt.price               = basePrices[v] + static_cast<int64_t>(arrivalOrder[i] - 100);
            pkt.quantity            = 50;
            pkt.side                = static_cast<uint8_t>((arrivalOrder[i] & 1U) ? Side::Ask : Side::Bid);
            pkt.eventType           = static_cast<uint8_t>(EventType::NewOrder);
            finalizeMarketDataPacket(pkt);
            sendUdpPacket(txFd, ports[v], pkt);
        }
    }
    ::close(txFd);

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    nse.stop();
    nas.stop();
    cb.stop();

    auto mNse = nse.snapshotMetrics();
    auto mNas = nas.snapshotMetrics();
    auto mCb  = cb.snapshotMetrics();

    for (const auto* m : {&mNse, &mNas, &mCb}) {
        EXPECT_TRUE(m->bookValid);
        EXPECT_EQ(static_cast<int>(m->health), static_cast<int>(FeedHealth::Healthy));
        EXPECT_EQ(m->packetsReceived, 5ULL);
        EXPECT_EQ(m->eventsDeliveredToBook, 5ULL);
        EXPECT_EQ(m->gapsDetected, 1ULL);
        EXPECT_EQ(m->gapsResolved, 1ULL);
        EXPECT_EQ(m->outOfOrderBuffered, 2ULL);
        EXPECT_EQ(m->bookUpdates, 5ULL);
    }

    // Verify independent venue books have distinct prices (not consolidated!)
    EXPECT_EQ(mNse.bestBid, 10004);
    EXPECT_EQ(mNas.bestBid, 20004);
    EXPECT_EQ(mCb.bestBid, 30004);
}

TEST_CASE(V1ThreeProducersMPSCOrderSenderToSimulatedOMS) {
    constexpr uint16_t OMS_PORT = 31510;
    TCPServer omsServer;
    EXPECT_TRUE(omsServer.start("127.0.0.1", OMS_PORT));

    std::atomic<bool> omsRunning{true};
    std::atomic<uint64_t> omsReceived{0};
    auto handler = [&](const OrderRequestPacket& req) {
        omsReceived.fetch_add(1, std::memory_order_relaxed);
        ExecutionReportPacket rep{};
        rep.clientOrderId       = req.clientOrderId;
        rep.exchangeOrderId     = 900000 + req.clientOrderId;
        rep.clientTimestampNs   = req.clientTimestampNs;
        rep.exchangeTimestampNs = nowMonotonicNs();
        rep.symbolId            = req.symbolId;
        rep.execPrice           = req.price;
        rep.remainingQuantity   = req.quantity;
        rep.status              = static_cast<uint8_t>(OrderStatus::Accepted);
        rep.side                = req.side;
        finalizeExecutionReportPacket(rep);
        return rep;
    };

    std::thread omsThread([&]() {
        while (omsRunning.load(std::memory_order_relaxed)) {
            omsServer.pollOnce(10, handler);
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    MPSCQueue<OutboundOrder> mpsc(2048);
    OrderSender sender(mpsc, "127.0.0.1", OMS_PORT, 5, 50, nullptr);
    EXPECT_TRUE(sender.connectInitial());

    std::atomic<bool> producersDone{false};
    std::atomic<bool> senderRunning{true};
    std::thread senderThread([&]() { sender.run(producersDone, senderRunning); });

    constexpr uint64_t PER_PROD = 200;
    std::vector<std::thread> prods;
    for (int v = 0; v < 3; ++v) {
        prods.emplace_back([&, v]() {
            for (uint64_t i = 1; i <= PER_PROD; ++i) {
                OutboundOrder ord{};
                ord.clientOrderId = static_cast<uint64_t>(v + 1) * 10000 + i;
                ord.createdNs     = nowMonotonicNs();
                ord.enqueuedNs    = ord.createdNs;
                ord.symbolId      = static_cast<uint32_t>(v);
                ord.venue         = static_cast<Venue>(v);
                ord.price         = 10000 + v * 1000;
                ord.quantity      = 25;
                ord.side          = Side::Bid;
                ord.action        = 1;
                while (!mpsc.tryPush(ord)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : prods) t.join();
    producersDone.store(true, std::memory_order_release);
    senderThread.join();
    sender.disconnect();

    omsRunning.store(false, std::memory_order_relaxed);
    omsThread.join();
    omsServer.stop();

    auto sm = sender.snapshotMetrics();
    EXPECT_EQ(sm.dequeued, 600ULL);
    EXPECT_EQ(sm.sentToLocalTcp, 600ULL);
    EXPECT_EQ(sm.omsAcknowledged, 600ULL);
    EXPECT_EQ(sm.sendFailures, 0ULL);
    EXPECT_EQ(omsReceived.load(), 600ULL);
}

int main() {
    return trading::test::runAllTests();
}

