#pragma once

#include "concurrency/RingBuffer.hpp"
#include "market_data/PacketParser.hpp"
#include "market_data/SequenceValidator.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "network/MulticastReceiver.hpp"
#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace trading::market_data {

class FeedHandler {
public:
    FeedHandler(concurrency::SPSCRingBuffer<net::MarketEvent>& outRing,
                monitoring::AsyncLogger* logger = nullptr);

    bool initMulticast(const std::string& group,
                       uint16_t port,
                       const std::string& iface = "127.0.0.1",
                       int recvBufBytes = 4 * 1024 * 1024);

    // Run network receive loop until stopFlag becomes false or maxEvents reached (0 = unlimited).
    void run(std::atomic<bool>& runningFlag, uint64_t maxEvents = 0);

    // Process a single raw UDP datagram (useful for unit testing & benchmarks).
    bool processRawPacket(const uint8_t* data, std::size_t len, TimestampNs recvTsNs) noexcept;

    uint64_t packetsReceived() const noexcept { return packetsReceived_.load(std::memory_order_relaxed); }
    uint64_t packetsParsed() const noexcept { return packetsParsed_.load(std::memory_order_relaxed); }
    uint64_t malformedPackets() const noexcept { return malformedPackets_.load(std::memory_order_relaxed); }
    uint64_t pushedEvents() const noexcept { return pushedEvents_.load(std::memory_order_relaxed); }
    uint64_t droppedQueueFull() const noexcept { return droppedQueueFull_.load(std::memory_order_relaxed); }

    const SequenceValidator& sequenceValidator() const noexcept { return seqValidator_; }

private:
    concurrency::SPSCRingBuffer<net::MarketEvent>& outRing_;
    monitoring::AsyncLogger*                       logger_;
    net::MulticastReceiver                         receiver_;
    SequenceValidator                              seqValidator_;

    std::atomic<uint64_t> packetsReceived_{0};
    std::atomic<uint64_t> packetsParsed_{0};
    std::atomic<uint64_t> malformedPackets_{0};
    std::atomic<uint64_t> pushedEvents_{0};
    std::atomic<uint64_t> droppedQueueFull_{0};
};

} // namespace trading::market_data

