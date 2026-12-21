#include "test_framework.hpp"
#include "concurrency/RingBuffer.hpp"
#include "market_data/FeedHandler.hpp"
#include "network/TCPClient.hpp"
#include "orderbook/OrderBook.hpp"

#include "MarketDataPublisher.hpp"
#include "MatchingEngine.hpp"
#include "OrderReceiver.hpp"

#include <atomic>
#include <chrono>
#include <thread>

using namespace trading;
using namespace trading::net;
using namespace trading::market_data;
using namespace trading::concurrency;
using namespace trading::orderbook;
using namespace trading::exchange;

TEST_CASE(MulticastMultipleSubscribersAndFaultDetection) {
    constexpr uint16_t TEST_MCAST_PORT = 31001;
    const std::string  TEST_GROUP      = "239.255.0.2";

    SPSCRingBuffer<MarketEvent> ring1(4096);
    SPSCRingBuffer<MarketEvent> ring2(4096);
    FeedHandler fh1(ring1, nullptr);
    FeedHandler fh2(ring2, nullptr);

    EXPECT_TRUE(fh1.initMulticast(TEST_GROUP, TEST_MCAST_PORT, "127.0.0.1"));
    EXPECT_TRUE(fh2.initMulticast(TEST_GROUP, TEST_MCAST_PORT, "127.0.0.1"));

    std::atomic<bool> subRunning{true};
    std::thread t1([&]() { fh1.run(subRunning, 0); });
    std::thread t2([&]() { fh2.run(subRunning, 0); });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    PublisherConfig pubCfg;
    pubCfg.multicastGroup  = TEST_GROUP;
    pubCfg.port            = TEST_MCAST_PORT;
    pubCfg.interfaceIp     = "127.0.0.1";
    pubCfg.ratePerSec      = 50000;
    pubCfg.totalEvents     = 500;
    pubCfg.symbolCount     = 2;
    pubCfg.dropEveryN      = 100; // 5 injected sequence gaps
    pubCfg.malformedEveryN = 125; // 4 injected malformed packets

    MarketDataPublisher pub;
    EXPECT_TRUE(pub.init(pubCfg));
    std::atomic<bool> pubRunning{true};
    pub.runFeed(pubRunning);

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    subRunning.store(false);
    t1.join();
    t2.join();

    // Both subscribers must receive the multicast feed
    EXPECT_GT(fh1.packetsReceived(), 400ULL);
    EXPECT_GT(fh2.packetsReceived(), 400ULL);

    // Both must detect injected malformed packets and sequence gaps
    EXPECT_GE(fh1.malformedPackets(), 1ULL);
    EXPECT_GE(fh2.malformedPackets(), 1ULL);
    EXPECT_GE(fh1.sequenceValidator().gapCount(), 1ULL);
    EXPECT_GE(fh2.sequenceValidator().gapCount(), 1ULL);

    // Drain into OrderBooks and verify valid updates
    OrderBook book1(0, 4096, 512);
    OrderBook book2(0, 4096, 512);
    MarketEvent ev{};
    while (ring1.tryPop(ev)) {
        if (ev.symbolId == 0) book1.applyEvent(ev);
    }
    while (ring2.tryPop(ev)) {
        if (ev.symbolId == 0) book2.applyEvent(ev);
    }
    EXPECT_GT(book1.updateCount(), 50ULL);
    EXPECT_GT(book2.updateCount(), 50ULL);
}

TEST_CASE(TCPOrderCommunicationAndReconnect) {
    constexpr uint16_t TEST_TCP_PORT = 31002;

    MatchingEngine engine;
    OrderReceiver receiver(engine, nullptr);
    EXPECT_TRUE(receiver.start("127.0.0.1", TEST_TCP_PORT));

    std::atomic<bool> srvRunning{true};
    std::thread srvThread([&]() { receiver.run(srvRunning); });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    TCPClient client;
    EXPECT_TRUE(client.connectTo("127.0.0.1", TEST_TCP_PORT));

    // 1. Send New Order (qty 50 -> Filled)
    OrderRequestPacket req{};
    req.clientOrderId     = 101;
    req.clientTimestampNs = nowMonotonicNs();
    req.symbolId          = 0;
    req.price             = 10050;
    req.quantity          = 50;
    req.side              = static_cast<uint8_t>(Side::Bid);
    req.action            = 1;
    EXPECT_TRUE(client.sendOrder(req));

    ExecutionReportPacket rep{};
    EXPECT_TRUE(client.receiveExecutionReport(rep, 1000));
    EXPECT_EQ(rep.clientOrderId, 101ULL);
    EXPECT_EQ(static_cast<int>(rep.status), static_cast<int>(OrderStatus::Filled));
    EXPECT_EQ(rep.filledQuantity, 50U);

    // 2. Send New Order (qty 200 -> PartiallyFilled, then Cancel)
    req.clientOrderId = 102;
    req.quantity      = 200;
    EXPECT_TRUE(client.sendOrder(req));
    EXPECT_TRUE(client.receiveExecutionReport(rep, 1000));
    EXPECT_EQ(static_cast<int>(rep.status), static_cast<int>(OrderStatus::PartiallyFilled));
    EXPECT_EQ(rep.filledQuantity, 100U);
    EXPECT_EQ(rep.remainingQuantity, 100U);

    // Cancel remaining
    req.action = 2;
    EXPECT_TRUE(client.sendOrder(req));
    EXPECT_TRUE(client.receiveExecutionReport(rep, 1000));
    EXPECT_EQ(static_cast<int>(rep.status), static_cast<int>(OrderStatus::Cancelled));

    // 3. Test reconnect after server restart
    srvRunning.store(false);
    srvThread.join();
    receiver.stop();

    // Restart server
    EXPECT_TRUE(receiver.start("127.0.0.1", TEST_TCP_PORT));
    srvRunning.store(true);
    srvThread = std::thread([&]() { receiver.run(srvRunning); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    EXPECT_TRUE(client.reconnect(5, 50));
    EXPECT_EQ(client.reconnectCount(), 1ULL);

    req.clientOrderId = 103;
    req.quantity      = 25;
    req.action        = 1;
    EXPECT_TRUE(client.sendOrder(req));
    EXPECT_TRUE(client.receiveExecutionReport(rep, 1000));
    EXPECT_EQ(rep.clientOrderId, 103ULL);
    EXPECT_EQ(static_cast<int>(rep.status), static_cast<int>(OrderStatus::Filled));

    client.disconnect();
    srvRunning.store(false);
    srvThread.join();
    receiver.stop();
}

int main() {
    return trading::test::runAllTests();
}

