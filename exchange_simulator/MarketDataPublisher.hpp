#pragma once

#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <netinet/in.h>
#include <string>

namespace trading::exchange {

struct PublisherConfig {
    std::string multicastGroup{"239.255.0.1"};
    uint16_t    port{30001};
    std::string interfaceIp{"127.0.0.1"};
    uint64_t    ratePerSec{100000};
    uint64_t    totalEvents{100000}; // 0 = continuous until stopped
    uint32_t    symbolCount{8};
    uint64_t    dropEveryN{0};       // Fault injection: skip sending every Nth sequence
    uint64_t    malformedEveryN{0};  // Fault injection: corrupt checksum every Nth packet
};

class MarketDataPublisher {
public:
    MarketDataPublisher();
    ~MarketDataPublisher();

    MarketDataPublisher(const MarketDataPublisher&) = delete;
    MarketDataPublisher& operator=(const MarketDataPublisher&) = delete;

    bool init(const PublisherConfig& cfg);
    void closeSocket();

    bool publishPacket(const net::MarketDataPacket& pkt);
    bool publishRaw(const uint8_t* data, std::size_t len);

    // Run synthetic market data feed (snapshots + New/Modify/Cancel/Trade events)
    void runFeed(std::atomic<bool>& runningFlag);

    uint64_t packetsSent() const noexcept { return packetsSent_.load(std::memory_order_relaxed); }
    uint64_t injectedDrops() const noexcept { return injectedDrops_.load(std::memory_order_relaxed); }
    uint64_t injectedMalformed() const noexcept { return injectedMalformed_.load(std::memory_order_relaxed); }
    uint64_t sendErrors() const noexcept { return sendErrors_.load(std::memory_order_relaxed); }

private:
    PublisherConfig cfg_{};
    int             sockFd_{-1};
    sockaddr_in     destAddr_{};

    std::atomic<uint64_t> packetsSent_{0};
    std::atomic<uint64_t> injectedDrops_{0};
    std::atomic<uint64_t> injectedMalformed_{0};
    std::atomic<uint64_t> sendErrors_{0};
};

} // namespace trading::exchange

