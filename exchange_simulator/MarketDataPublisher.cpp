#include "MarketDataPublisher.hpp"
#include "network/SocketUtils.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <cstring>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace trading::exchange {

MarketDataPublisher::MarketDataPublisher() = default;

MarketDataPublisher::~MarketDataPublisher() {
    closeSocket();
}

bool MarketDataPublisher::init(const PublisherConfig& cfg) {
    closeSocket();
    cfg_ = cfg;

    sockFd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (sockFd_ < 0) return false;

    net::setSocketSendBuffer(sockFd_, 4 * 1024 * 1024);

    // Enable multicast loopback so local subscribers receive packets
    unsigned char loop = 1;
    if (::setsockopt(sockFd_, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop)) < 0) {
        closeSocket();
        return false;
    }

    unsigned char ttl = 1;
    ::setsockopt(sockFd_, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl));

    if (!cfg_.interfaceIp.empty() && cfg_.interfaceIp != "0.0.0.0") {
        in_addr localIf{};
        if (::inet_pton(AF_INET, cfg_.interfaceIp.c_str(), &localIf) != 1) {
            closeSocket();
            return false;
        }
        if (::setsockopt(sockFd_, IPPROTO_IP, IP_MULTICAST_IF, &localIf, sizeof(localIf)) < 0) {
            closeSocket();
            return false;
        }
    }

    std::memset(&destAddr_, 0, sizeof(destAddr_));
    destAddr_.sin_family = AF_INET;
    destAddr_.sin_port   = htons(cfg_.port);
    if (::inet_pton(AF_INET, cfg_.multicastGroup.c_str(), &destAddr_.sin_addr) != 1) {
        closeSocket();
        return false;
    }

    return true;
}

void MarketDataPublisher::closeSocket() {
    if (sockFd_ >= 0) {
        ::close(sockFd_);
        sockFd_ = -1;
    }
}

bool MarketDataPublisher::publishPacket(const net::MarketDataPacket& pkt) {
    return publishRaw(reinterpret_cast<const uint8_t*>(&pkt), sizeof(pkt));
}

bool MarketDataPublisher::publishRaw(const uint8_t* data, std::size_t len) {
    if (sockFd_ < 0) return false;
    ssize_t n = ::sendto(sockFd_, data, len, 0,
                         reinterpret_cast<const sockaddr*>(&destAddr_), sizeof(destAddr_));
    if (n != static_cast<ssize_t>(len)) {
        sendErrors_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    packetsSent_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void MarketDataPublisher::runFeed(std::atomic<bool>& runningFlag) {
    uint64_t seq = 1;
    uint64_t nextOrderId = 1;
    std::vector<uint64_t> activeOrderIds;
    activeOrderIds.reserve(1024);

    // Simple deterministic fast PRNG (xorshift64)
    uint64_t rng = 0x9E3779B97F4A7C15ULL;
    auto nextRand = [&]() -> uint64_t {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        return rng;
    };

    const uint64_t startNs = nowMonotonicNs();
    const double nsPerEvent = (cfg_.ratePerSec > 0)
        ? (1'000'000'000.0 / static_cast<double>(cfg_.ratePerSec))
        : 0.0;

    // Initial L2 snapshots for each symbol
    const uint32_t symCount = cfg_.symbolCount > 0 ? cfg_.symbolCount : 1;
    for (uint32_t s = 0; s < symCount && runningFlag.load(std::memory_order_relaxed); ++s) {
        for (int lvl = 0; lvl < 5; ++lvl) {
            net::MarketDataPacket pkt{};
            pkt.sequenceNumber      = seq++;
            pkt.exchangeTimestampNs = nowMonotonicNs();
            pkt.orderId             = 0;
            pkt.symbolId            = s;
            pkt.price               = 10000 + static_cast<int64_t>(s) * 100 - lvl * 5;
            pkt.quantity            = 100 + static_cast<uint32_t>(lvl * 25);
            pkt.side                = static_cast<uint8_t>(Side::Bid);
            pkt.eventType           = static_cast<uint8_t>(EventType::Snapshot);
            net::finalizeMarketDataPacket(pkt);
            publishPacket(pkt);

            pkt.sequenceNumber      = seq++;
            pkt.exchangeTimestampNs = nowMonotonicNs();
            pkt.price               = 10005 + static_cast<int64_t>(s) * 100 + lvl * 5;
            pkt.side                = static_cast<uint8_t>(Side::Ask);
            net::finalizeMarketDataPacket(pkt);
            publishPacket(pkt);
        }
    }

    uint64_t emitted = 0;
    while (runningFlag.load(std::memory_order_relaxed)) {
        if (cfg_.totalEvents > 0 && emitted >= cfg_.totalEvents) {
            break;
        }

        const uint64_t currentSeq = seq++;
        ++emitted;

        // Fault injection: drop packet (advance seq without sending)
        if (cfg_.dropEveryN > 0 && (emitted % cfg_.dropEveryN == 0)) {
            injectedDrops_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        const uint64_t r = nextRand();
        const uint32_t sym = static_cast<uint32_t>(r % symCount);
        const uint64_t actionPick = (r >> 8) % 10;

        net::MarketDataPacket pkt{};
        pkt.sequenceNumber      = currentSeq;
        pkt.exchangeTimestampNs = nowMonotonicNs();
        pkt.symbolId            = sym;
        pkt.side                = static_cast<uint8_t>((r >> 16) & 1U);

        const int64_t basePrice = 10000 + static_cast<int64_t>(sym) * 100;
        const int64_t offset    = static_cast<int64_t>((r >> 20) % 20) - 10;

        if (activeOrderIds.size() < 512 && (actionPick < 5 || activeOrderIds.empty())) {
            pkt.eventType = static_cast<uint8_t>(EventType::NewOrder);
            pkt.orderId   = nextOrderId++;
            pkt.price     = basePrice + offset;
            pkt.quantity  = 10 + static_cast<uint32_t>((r >> 28) % 100);
            activeOrderIds.push_back(pkt.orderId);
        } else if (actionPick < 7 && !activeOrderIds.empty()) {
            const std::size_t idx = static_cast<std::size_t>((r >> 24) % activeOrderIds.size());
            pkt.eventType = static_cast<uint8_t>(EventType::ModifyOrder);
            pkt.orderId   = activeOrderIds[idx];
            pkt.price     = basePrice + offset;
            pkt.quantity  = 10 + static_cast<uint32_t>((r >> 28) % 150);
        } else if (actionPick < 9 && !activeOrderIds.empty()) {
            const std::size_t idx = static_cast<std::size_t>((r >> 24) % activeOrderIds.size());
            pkt.eventType = static_cast<uint8_t>(EventType::CancelOrder);
            pkt.orderId   = activeOrderIds[idx];
            pkt.price     = basePrice;
            pkt.quantity  = 0;
            activeOrderIds[idx] = activeOrderIds.back();
            activeOrderIds.pop_back();
        } else if (!activeOrderIds.empty()) {
            const std::size_t idx = static_cast<std::size_t>((r >> 24) % activeOrderIds.size());
            pkt.eventType = static_cast<uint8_t>(EventType::Trade);
            pkt.orderId   = activeOrderIds[idx];
            pkt.price     = basePrice + offset;
            pkt.quantity  = 5 + static_cast<uint32_t>((r >> 28) % 20);
        } else {
            pkt.eventType = static_cast<uint8_t>(EventType::PriceUpdate);
            pkt.orderId   = 0;
            pkt.price     = basePrice + offset;
            pkt.quantity  = 50 + static_cast<uint32_t>((r >> 28) % 200);
        }

        net::finalizeMarketDataPacket(pkt);

        // Fault injection: corrupt checksum (offset by +1 so coprime/multiple intervals don't mask drops)
        if (cfg_.malformedEveryN > 0 && ((emitted + 1) % cfg_.malformedEveryN == 0)) {
            pkt.header.checksum ^= 0xDEADBEEFU;
            injectedMalformed_.fetch_add(1, std::memory_order_relaxed);
        }

        publishPacket(pkt);

        // Rate pacing
        if (nsPerEvent > 0.0 && (emitted & 0x3F) == 0) {
            const uint64_t targetNs = startNs + static_cast<uint64_t>(static_cast<double>(emitted) * nsPerEvent);
            const uint64_t nowNs = nowMonotonicNs();
            if (targetNs > nowNs + 50'000ULL) {
                std::this_thread::sleep_for(std::chrono::nanoseconds(targetNs - nowNs));
            }
        }
    }
}

} // namespace trading::exchange

