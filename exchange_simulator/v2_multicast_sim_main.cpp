#include "common/Types.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/SnapshotRecovery.hpp"
#include "network/Protocol.hpp"
#include "network/SocketUtils.hpp"
#include "orderbook/OrderBook.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {
std::atomic<bool> g_running{true};
void signalHandler(int) { g_running.store(false, std::memory_order_relaxed); }

bool sendAll(int fd, std::span<const uint8_t> data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n > 0) sent += static_cast<std::size_t>(n);
        else if (n < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}

bool recvAll(int fd, std::span<uint8_t> data) {
    std::size_t got = 0;
    while (got < data.size()) {
        ssize_t n = ::recv(fd, data.data() + got, data.size() - got, 0);
        if (n > 0) got += static_cast<std::size_t>(n);
        else if (n < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    std::string mcastGroup = "239.255.0.20";
    uint16_t    mcastPort  = 31301;
    std::string snapHost   = "127.0.0.1";
    uint16_t    snapPort   = 31302;
    uint64_t    totalEvents   = 4000;
    uint64_t    ratePerSec    = 20000;
    uint64_t    reorderEvery  = 80;
    uint64_t    dropEvery     = 1000; // Permanent drop -> triggers reorder buffer overflow -> TCP snapshot recovery!
    bool        keepAlive     = false;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--mcast-port" && i + 1 < argc) mcastPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (a == "--snap-port" && i + 1 < argc) snapPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (a == "--events" && i + 1 < argc) totalEvents = std::stoull(argv[++i]);
        else if (a == "--rate" && i + 1 < argc) ratePerSec = std::stoull(argv[++i]);
        else if (a == "--reorder-every" && i + 1 < argc) reorderEvery = std::stoull(argv[++i]);
        else if (a == "--drop-every" && i + 1 < argc) dropEvery = std::stoull(argv[++i]);
        else if (a == "--keep-alive") keepAlive = true;
    }

    constexpr uint32_t NUM_STOCKS = 4; // 0=RELIANCE, 1=TATA, 2=INFY, 3=HDFC
    const int64_t basePrices[NUM_STOCKS] = {250000, 100000, 150000, 170000};

    std::mutex bookMutex;
    std::vector<std::unique_ptr<trading::orderbook::OrderBook>> authBooks;
    for (uint32_t s = 0; s < NUM_STOCKS; ++s) {
        authBooks.push_back(std::make_unique<trading::orderbook::OrderBook>(s, 32768, 512));
    }
    uint64_t currentAuthSeq = 0;
    std::atomic<uint64_t> snapshotsServed{0};

    // Start TCP Snapshot Server for full multi-stock recovery
    int listenFd = ::socket(AF_INET, SOCK_STREAM, 0);
    trading::net::setReuseAddrPort(listenFd);
    trading::net::setRecvTimeoutMs(listenFd, 50);
    sockaddr_in saddr{};
    saddr.sin_family = AF_INET;
    saddr.sin_port   = htons(snapPort);
    ::inet_pton(AF_INET, snapHost.c_str(), &saddr.sin_addr);
    if (::bind(listenFd, reinterpret_cast<sockaddr*>(&saddr), sizeof(saddr)) < 0 ||
        ::listen(listenFd, 16) < 0) {
        std::cerr << "[v2_multicast_sim] Failed to bind TCP Snapshot Server on " << snapPort << "\n";
        ::close(listenFd);
        return 1;
    }

    trading::concurrency::ThreadManager tm;
    tm.spawn("v2_snap_srv", -1, [&]() {
        while (g_running.load(std::memory_order_relaxed)) {
            sockaddr_in caddr{};
            socklen_t clen = sizeof(caddr);
            int cfd = ::accept(listenFd, reinterpret_cast<sockaddr*>(&caddr), &clen);
            if (cfd < 0) continue;

            trading::net::setTcpNoDelay(cfd);
            trading::net::setRecvTimeoutMs(cfd, 500);

            trading::market_data::SnapshotRequestPacket req{};
            if (recvAll(cfd, std::span<uint8_t>(reinterpret_cast<uint8_t*>(&req), sizeof(req))) &&
                req.header.magic == trading::net::PROTOCOL_MAGIC &&
                req.header.msgType == trading::market_data::MSG_SNAPSHOT_REQUEST) {

                std::vector<trading::market_data::SnapshotEntryPacket> entries;
                uint64_t snapSeq = 0;
                {
                    std::lock_guard<std::mutex> lock(bookMutex);
                    snapSeq = currentAuthSeq;
                    for (uint32_t s = 0; s < NUM_STOCKS; ++s) {
                        for (const auto& lvl : authBooks[s]->getDepth(trading::Side::Bid, 50)) {
                            trading::market_data::SnapshotEntryPacket e{};
                            e.symbolId = s; e.price = lvl.price; e.totalQuantity = lvl.totalQuantity;
                            e.orderCount = lvl.orderCount; e.side = static_cast<uint8_t>(trading::Side::Bid);
                            entries.push_back(e);
                        }
                        for (const auto& lvl : authBooks[s]->getDepth(trading::Side::Ask, 50)) {
                            trading::market_data::SnapshotEntryPacket e{};
                            e.symbolId = s; e.price = lvl.price; e.totalQuantity = lvl.totalQuantity;
                            e.orderCount = lvl.orderCount; e.side = static_cast<uint8_t>(trading::Side::Ask);
                            entries.push_back(e);
                        }
                    }
                }

                trading::market_data::SnapshotHeaderPacket hdr{};
                hdr.header.magic      = trading::net::PROTOCOL_MAGIC;
                hdr.header.version    = trading::net::PROTOCOL_VERSION;
                hdr.header.msgType    = trading::market_data::MSG_SNAPSHOT_HEADER;
                hdr.header.payloadLen = sizeof(hdr) - sizeof(trading::net::PacketHeader);
                hdr.snapshotSeq       = snapSeq;
                hdr.entryCount        = static_cast<uint32_t>(entries.size());
                hdr.symbolCount       = NUM_STOCKS;
                hdr.header.checksum   = trading::net::computeChecksum(
                    std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(&hdr) + sizeof(trading::net::PacketHeader),
                                             hdr.header.payloadLen));

                sendAll(cfd, std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(&hdr), sizeof(hdr)));
                if (!entries.empty()) {
                    sendAll(cfd, std::span<const uint8_t>(
                        reinterpret_cast<const uint8_t*>(entries.data()),
                        entries.size() * sizeof(trading::market_data::SnapshotEntryPacket)));
                }
                snapshotsServed.fetch_add(1, std::memory_order_relaxed);
            }
            ::close(cfd);
        }
    });

    // UDP Multicast Publisher
    int mfd = ::socket(AF_INET, SOCK_DGRAM, 0);
    unsigned char loop = 1;
    unsigned char ttl  = 1;
    ::setsockopt(mfd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));
    ::setsockopt(mfd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl));
    in_addr localIf{};
    ::inet_pton(AF_INET, "127.0.0.1", &localIf);
    ::setsockopt(mfd, IPPROTO_IP, IP_MULTICAST_IF, &localIf, sizeof(localIf));

    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(mcastPort);
    ::inet_pton(AF_INET, mcastGroup.c_str(), &dst.sin_addr);

    std::cout << "[v2_multicast_sim] Multicast=" << mcastGroup << ":" << mcastPort
              << " SnapshotTCP=" << snapHost << ":" << snapPort
              << " Events=" << totalEvents << " DropEvery=" << dropEvery << "\n" << std::flush;

    uint64_t rng = 0x55AA12349876FEDCULL;
    auto nextRand = [&]() -> uint64_t {
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return rng;
    };

    struct ActiveOrd { uint64_t id; uint32_t sym; uint8_t side; };
    std::vector<ActiveOrd> active;
    active.reserve(512);
    struct Delayed { uint64_t releaseSeq; trading::net::MarketDataPacket pkt; };
    std::deque<Delayed> withheld;

    uint64_t nextOrdId = 1;
    uint64_t dropsInjected = 0;
    const uint64_t startNs = trading::nowMonotonicNs();
    const double nsPerEvent = ratePerSec > 0 ? (1e9 / static_cast<double>(ratePerSec)) : 0.0;

    for (uint64_t seq = 1; seq <= totalEvents && g_running.load(std::memory_order_relaxed); ++seq) {
        const uint64_t r   = nextRand();
        const uint32_t sym = static_cast<uint32_t>(r % NUM_STOCKS);
        const uint8_t side = static_cast<uint8_t>((r >> 8) & 1U);
        const int64_t off  = static_cast<int64_t>((r >> 16) % 15) + 1;

        trading::net::MarketDataPacket pkt{};
        pkt.sequenceNumber      = seq;
        pkt.exchangeTimestampNs = trading::nowMonotonicNs();
        pkt.symbolId            = sym;
        pkt.side                = side;
        pkt.quantity            = 10 + static_cast<uint32_t>((r >> 24) % 90);

        const uint64_t pick = (r >> 32) % 10;
        if (active.size() < 200 && (pick < 6 || active.empty())) {
            pkt.eventType = static_cast<uint8_t>(trading::EventType::NewOrder);
            pkt.orderId   = nextOrdId++;
            pkt.price     = (side == 0) ? (basePrices[sym] - off) : (basePrices[sym] + off);
            active.push_back(ActiveOrd{pkt.orderId, sym, side});
        } else if (pick < 8 && !active.empty()) {
            std::size_t idx = static_cast<std::size_t>((r >> 40) % active.size());
            pkt.eventType = static_cast<uint8_t>(trading::EventType::ModifyOrder);
            pkt.orderId   = active[idx].id;
            pkt.symbolId  = active[idx].sym;
            pkt.side      = active[idx].side;
            pkt.price     = (pkt.side == 0) ? (basePrices[pkt.symbolId] - off) : (basePrices[pkt.symbolId] + off);
        } else {
            std::size_t idx = static_cast<std::size_t>((r >> 40) % active.size());
            pkt.eventType = static_cast<uint8_t>(trading::EventType::CancelOrder);
            pkt.orderId   = active[idx].id;
            pkt.symbolId  = active[idx].sym;
            pkt.side      = active[idx].side;
            pkt.price     = basePrices[pkt.symbolId];
            active[idx]   = active.back();
            active.pop_back();
        }
        trading::net::finalizeMarketDataPacket(pkt);

        // Apply to authoritative exchange book BEFORE sending (so snapshots match exact seq!)
        {
            std::lock_guard<std::mutex> lock(bookMutex);
            trading::net::MarketEvent ev{};
            ev.sequenceNumber = pkt.sequenceNumber;
            ev.orderId        = pkt.orderId;
            ev.symbolId       = pkt.symbolId;
            ev.price          = pkt.price;
            ev.quantity       = pkt.quantity;
            ev.side           = static_cast<trading::Side>(pkt.side);
            ev.eventType      = static_cast<trading::EventType>(pkt.eventType);
            authBooks[ev.symbolId]->applyEvent(ev);
            currentAuthSeq = seq;
        }

        // Permanent drop -> triggers ReorderBuffer overflow -> Snapshot Recovery!
        if (dropEvery > 0 && (seq % dropEvery == 0)) {
            ++dropsInjected;
            continue;
        }

        if (reorderEvery > 0 && (seq % reorderEvery == 0) && (seq + 3 <= totalEvents)) {
            withheld.push_back(Delayed{seq + 3, pkt});
        } else {
            ::sendto(mfd, &pkt, sizeof(pkt), 0, reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        }

        while (!withheld.empty() && withheld.front().releaseSeq <= seq) {
            ::sendto(mfd, &withheld.front().pkt, sizeof(pkt), 0,
                     reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
            withheld.pop_front();
        }

        if (nsPerEvent > 0.0 && (seq & 0x1F) == 0) {
            uint64_t target = startNs + static_cast<uint64_t>(static_cast<double>(seq) * nsPerEvent);
            uint64_t now = trading::nowMonotonicNs();
            if (target > now + 50'000ULL) {
                std::this_thread::sleep_for(std::chrono::nanoseconds(target - now));
            }
        }
    }

    while (!withheld.empty()) {
        ::sendto(mfd, &withheld.front().pkt, sizeof(trading::net::MarketDataPacket), 0,
                 reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        withheld.pop_front();
    }

    if (keepAlive) {
        while (g_running.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        g_running.store(false, std::memory_order_relaxed);
    }

    ::close(mfd);
    ::close(listenFd);
    tm.joinAll();

    std::cout << "[v2_multicast_sim] Stopped: totalEvents=" << totalEvents
              << " permanentDrops=" << dropsInjected
              << " snapshotsServed=" << snapshotsServed.load() << "\n";
    return 0;
}

