#pragma once

#include "common/Types.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/PacketParser.hpp"
#include "market_data/ReorderBuffer.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "monitoring/Metrics.hpp"
#include "network/Protocol.hpp"
#include "network/UDPReceiver.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

namespace trading::market_data {

struct VenuePipelineConfig {
    std::string venueName{"NSE"};
    uint32_t    venueId{0};
    std::string bindHost{"127.0.0.1"};
    uint16_t    udpPort{31101};
    int         recvBufBytes{4 * 1024 * 1024};
    std::size_t spscCapacity{65536};
    std::size_t orderPoolCapacity{65536};
    std::size_t reorderCapacity{256};
    uint64_t    gapTimeoutMs{500};
    int         receiverCpu{-1};
    int         consumerCpu{-1};
    int         idleTimeoutSec{0};
};

struct VenueMetrics {
    std::string venueName;
    bool        bookValid{true};
    FeedHealth  health{FeedHealth::Healthy};
    uint64_t    packetsReceived{0};
    uint64_t    packetsParsed{0};
    uint64_t    malformedPackets{0};
    uint64_t    spscOverflows{0};
    double      spscPeakUtilPct{0.0};
    uint64_t    eventsDeliveredToBook{0};
    uint64_t    duplicatesDropped{0};
    uint64_t    outOfOrderBuffered{0};
    uint64_t    gapsDetected{0};
    uint64_t    gapsResolved{0};
    std::size_t peakReorderBuffered{0};
    uint64_t    bookUpdates{0};
    uint64_t    bookErrors{0};
    Price       bestBid{0};
    Price       bestAsk{0};
    Price       spread{0};
    monitoring::LatencyStats parseToQueueLat{};
    monitoring::LatencyStats queueToBookLat{};
    monitoring::LatencyStats e2eLat{};
};

// One complete Version 1 venue market-data pipeline:
//   UDPReceiver (Producer) -> SPSCRingBuffer -> Consumer (ReorderBuffer + Independent OrderBook)
class VenuePipeline {
public:
    VenuePipeline(const VenuePipelineConfig& cfg, monitoring::AsyncLogger* logger = nullptr);
    ~VenuePipeline();

    VenuePipeline(const VenuePipeline&) = delete;
    VenuePipeline& operator=(const VenuePipeline&) = delete;

    bool start();
    void stop();
    void waitForIdleOrStop();

    bool isRunning() const noexcept { return running_.load(std::memory_order_relaxed); }
    bool isBookValid() const noexcept { return bookValid_.load(std::memory_order_acquire); }

    VenueMetrics snapshotMetrics() const;
    const orderbook::OrderBook& orderBook() const noexcept { return book_; }

private:
    void receiverLoop();
    void consumerLoop();

    VenuePipelineConfig                      cfg_;
    monitoring::AsyncLogger*                 logger_;
    net::UDPReceiver                         receiver_;
    concurrency::SPSCRingBuffer<net::MarketEvent> spsc_;
    ReorderBuffer                            reorder_;
    orderbook::OrderBook                     book_;
    concurrency::ThreadManager               threads_;

    monitoring::LatencyTracker               parseToQueueLat_;
    monitoring::LatencyTracker               queueToBookLat_;
    monitoring::LatencyTracker               e2eLat_;

    std::atomic<bool>     running_{false};
    std::atomic<bool>     producerDone_{false};
    std::atomic<bool>     queueOverflowFlag_{false};
    std::atomic<bool>     bookValid_{true};
    std::atomic<uint64_t> lastActivityNs_{0};

    std::atomic<uint64_t> packetsReceived_{0};
    std::atomic<uint64_t> packetsParsed_{0};
    std::atomic<uint64_t> malformedPackets_{0};
    std::atomic<uint64_t> spscOverflows_{0};
};

bool writeVenueMetricsJson(const std::string& path, const VenueMetrics& m);

} // namespace trading::market_data

