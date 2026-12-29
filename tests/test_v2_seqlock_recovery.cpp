#include "test_framework.hpp"
#include "market_data/V2MarketHandler.hpp"
#include "network/SocketUtils.hpp"
#include "orderbook/AtomicBookView.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <span>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace trading;
using namespace trading::market_data;
using namespace trading::net;
using namespace trading::orderbook;

TEST_CASE(AtomicBookViewSeqLockZeroTornReadsStress) {
    AtomicBookView view(0);
    std::atomic<bool> writerDone{false};
    std::atomic<uint64_t> tornReads{0};
    std::atomic<uint64_t> totalReads{0};
    std::atomic<uint64_t> totalRetries{0};

    constexpr uint64_t UPDATES = 500000;
    std::atomic<int> readersReady{0};

    auto readerFn = [&]() {
        readersReady.fetch_add(1, std::memory_order_release);
        BookLocalCopy local{};
        while (!writerDone.load(std::memory_order_acquire)) {
            uint64_t r = view.readLocalCopy(local);
            totalRetries.fetch_add(r, std::memory_order_relaxed);
            totalReads.fetch_add(1, std::memory_order_relaxed);
            if (local.bookValid && local.lastSeq > 0) {
                // Invariant across ALL atomic fields in the local copy
                if (local.bestAskPrice != local.bestBidPrice + 5 ||
                    local.spread != 5 ||
                    local.bestAskQty != local.bestBidQty * 2 ||
                    local.bestBidPrice != 10000 + static_cast<Price>(local.lastSeq)) {
                    tornReads.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
    };

    std::thread r1(readerFn);
    std::thread r2(readerFn);
    while (readersReady.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }

    std::thread writer([&]() {
        for (uint64_t i = 1; i <= UPDATES; ++i) {
            const Price bid = 10000 + static_cast<Price>(i);
            const Price ask = bid + 5;
            view.publish(bid, static_cast<Quantity>(i), 1,
                         ask, static_cast<Quantity>(i * 2), 2,
                         ask - bid, i, i, true);
        }
        writerDone.store(true, std::memory_order_release);
    });

    writer.join();
    r1.join();
    r2.join();

    EXPECT_EQ(tornReads.load(), 0ULL);
    EXPECT_GT(totalReads.load(), 1000ULL);
}

TEST_CASE(V2MulticastParseReorderAndLiveSnapshotRecovery) {
    constexpr uint16_t TEST_MCAST_PORT = 31601;
    constexpr uint16_t TEST_SNAP_PORT  = 31602;
    const std::string  TEST_GROUP      = "239.255.0.21";

    // Minimal TCP snapshot server returning a clean snapshot at seq = 45 for RELIANCE(0) & TATA(1)
    int srvFd = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_TRUE(srvFd >= 0);
    setReuseAddrPort(srvFd);
    setRecvTimeoutMs(srvFd, 50);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port   = htons(TEST_SNAP_PORT);
    ::inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    EXPECT_EQ(::bind(srvFd, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)), 0);
    EXPECT_EQ(::listen(srvFd, 8), 0);

    std::atomic<bool> srvRun{true};
    std::atomic<uint64_t> snapsServed{0};
    std::thread snapThread([&]() {
        while (srvRun.load(std::memory_order_relaxed)) {
            int cfd = ::accept(srvFd, nullptr, nullptr);
            if (cfd < 0) continue;
            SnapshotRequestPacket req{};
            if (::recv(cfd, &req, sizeof(req), MSG_WAITALL) == sizeof(req)) {
                std::vector<SnapshotEntryPacket> entries;
                // RELIANCE (0): bid=250000, ask=250005
                entries.push_back(SnapshotEntryPacket{0, 250000, 100, 2, static_cast<uint8_t>(Side::Bid), {}});
                entries.push_back(SnapshotEntryPacket{0, 250005, 120, 2, static_cast<uint8_t>(Side::Ask), {}});
                // TATA (1): bid=100000, ask=100004
                entries.push_back(SnapshotEntryPacket{1, 100000, 80, 1, static_cast<uint8_t>(Side::Bid), {}});
                entries.push_back(SnapshotEntryPacket{1, 100004, 90, 1, static_cast<uint8_t>(Side::Ask), {}});

                SnapshotHeaderPacket hdr{};
                hdr.header.magic      = PROTOCOL_MAGIC;
                hdr.header.version    = PROTOCOL_VERSION;
                hdr.header.msgType    = MSG_SNAPSHOT_HEADER;
                hdr.header.payloadLen = sizeof(hdr) - sizeof(PacketHeader);
                hdr.snapshotSeq       = 45;
                hdr.entryCount        = static_cast<uint32_t>(entries.size());
                hdr.symbolCount       = 2;
                ::send(cfd, &hdr, sizeof(hdr), MSG_NOSIGNAL);
                ::send(cfd, entries.data(), entries.size() * sizeof(SnapshotEntryPacket), MSG_NOSIGNAL);
                snapsServed.fetch_add(1, std::memory_order_relaxed);
            }
            ::close(cfd);
        }
    });

    V2MarketHandlerConfig cfg;
    cfg.multicastGroup  = TEST_GROUP;
    cfg.multicastPort   = TEST_MCAST_PORT;
    cfg.snapshotPort    = TEST_SNAP_PORT;
    cfg.stockNames      = {"RELIANCE", "TATA"};
    cfg.reorderCapacity = 8; // Small reorder buffer so dropping seq=5 triggers recovery at seq=13!
    cfg.gapTimeoutMs    = 500;

    V2MarketHandler handler(cfg);
    EXPECT_TRUE(handler.start());
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int mfd = ::socket(AF_INET, SOCK_DGRAM, 0);
    unsigned char loop = 1;
    ::setsockopt(mfd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));
    in_addr lif{};
    ::inet_pton(AF_INET, "127.0.0.1", &lif);
    ::setsockopt(mfd, IPPROTO_IP, IP_MULTICAST_IF, &lif, sizeof(lif));
    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(TEST_MCAST_PORT);
    ::inet_pton(AF_INET, TEST_GROUP.c_str(), &dst.sin_addr);

    auto sendEv = [&](uint64_t seq, uint32_t sym, Side side, Price price, Quantity qty) {
        MarketDataPacket pkt{};
        pkt.sequenceNumber = seq;
        pkt.exchangeTimestampNs = nowMonotonicNs();
        pkt.orderId   = seq;
        pkt.symbolId  = sym;
        pkt.price     = price;
        pkt.quantity  = qty;
        pkt.side      = static_cast<uint8_t>(side);
        pkt.eventType = static_cast<uint8_t>(EventType::NewOrder);
        finalizeMarketDataPacket(pkt);
        ::sendto(mfd, &pkt, sizeof(pkt), 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
    };

    // Send 1..4 in order, DROP seq=5 permanently, then send 6..50 so reorder buffer overflows (at seq=13)
    // and live packets 46..50 arrive AFTER snapshotSeq=45 and get replayed!
    for (uint64_t s = 1; s <= 50; ++s) {
        if (s == 5) continue; // permanent drop!
        if (s == 46) {
            // Better bid for RELIANCE arriving after snapshotSeq=45 -> must be preserved!
            sendEv(s, 0, Side::Bid, 250002, 50);
        } else {
            sendEv(s, static_cast<uint32_t>(s & 1U), Side::Bid, (s & 1U) ? 99990 : 249990, 20);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    ::close(mfd);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    handler.stop();
    srvRun.store(false);
    snapThread.join();
    ::close(srvFd);

    auto m = handler.snapshotMetrics();
    EXPECT_GE(m.snapshotRecoveriesTriggered, 1ULL);
    EXPECT_GE(m.snapshotRecoveriesCompleted, 1ULL);
    EXPECT_GE(snapsServed.load(), 1ULL);

    BookLocalCopy rel{}, tata{};
    handler.readStockLocalCopy(0, rel);
    handler.readStockLocalCopy(1, tata);
    EXPECT_TRUE(rel.bookValid);
    EXPECT_TRUE(tata.bookValid);
    // RELIANCE has snapshot ask 250005 AND post-snapshot live bid 250002!
    EXPECT_EQ(rel.bestBidPrice, 250002);
    EXPECT_EQ(rel.bestAskPrice, 250005);
    EXPECT_EQ(rel.spread, 3);
    // TATA has snapshot bid 100000, ask 100004
    EXPECT_EQ(tata.bestBidPrice, 100000);
    EXPECT_EQ(tata.bestAskPrice, 100004);
    EXPECT_EQ(tata.spread, 4);
}

int main() {
    return trading::test::runAllTests();
}
