#pragma once

#include "common/Types.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/PacketParser.hpp"
#include "market_data/ReorderBuffer.hpp"
#include "market_data/SnapshotRecovery.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "monitoring/Metrics.hpp"
#include "network/MulticastReceiver.hpp"
#include "network/Protocol.hpp"
#include "orderbook/AtomicBookView.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <vector>

namespace trading::market_data {

enum class V2ItemKind : uint8_t {
    MarketData       = 1,
    SnapshotBegin    = 2, // Mark all books stale while recovery runs
    SnapshotClearAll = 3, // Wipe stale state from all stock books before loading snapshot
    SnapshotLevel    = 4, // One L2 level from fresh snapshot
    SnapshotComplete = 5  // Snapshot fully applied; books valid again
};

struct alignas(CACHE_LINE_SIZE) V2RingItem {
    V2ItemKind       kind{V2ItemKind::MarketData};
    net::MarketEvent event{};
};

struct V2MarketHandlerConfig {
    std::string              multicastGroup{"239.255.0.20"};
    uint16_t                 multicastPort{31301};
    std::string              multicastInterface{"127.0.0.1"};
    std::string              snapshotHost{"127.0.0.1"};
    uint16_t                 snapshotPort{31302};
    std::vector<std::string> stockNames{"RELIANCE", "TATA", "INFY", "HDFC"};
    int                      recvBufBytes{4 * 1024 * 1024};
    std::size_t              spscCapacity{65536};
    std::size_t              orderPoolCapacity{32768};
    std::size_t              reorderCapacity{32};
    uint64_t                 gapTimeoutMs{250};
    int                      producerCpu{-1};
    int                      consumerCpu{-1};
    int                      idleTimeoutSec{0};
};

struct V2HandlerMetrics {
    uint64_t packetsReceived{0};
    uint64_t packetsParsed{0};
    uint64_t malformedPackets{0};
    uint64_t gapsDetected{0};
    uint64_t gapsResolvedByReorder{0};
    uint64_t snapshotRecoveriesTriggered{0};
    uint64_t snapshotRecoveriesCompleted{0};
    uint64_t liveEventsBufferedDuringRecovery{0};
    uint64_t liveEventsReplayedAfterRecovery{0};
    uint64_t spscOverflows{0};
    uint64_t bookUpdates{0};
    monitoring::LatencyStats e2eLat{};
};

// Revised Single-SPSC Multicast Architecture:
//   UDP Multicast -> 1 MulticastReceiver -> 1 Producer (parse + seq check + ReorderBuffer + Snapshot Recovery)
//     -> 1 SPSCRingBuffer -> 1 Consumer -> Per-Stock OrderBooks (RELIANCE, TATA, ...)
//     -> AtomicBookView (SeqLock + all atomic fields) -> Readers take tear-free BookLocalCopy
class V2MarketHandler {
public:
    V2MarketHandler(const V2MarketHandlerConfig& cfg, monitoring::AsyncLogger* logger = nullptr);
    ~V2MarketHandler();

    V2MarketHandler(const V2MarketHandler&) = delete;
    V2MarketHandler& operator=(const V2MarketHandler&) = delete;

    bool start();
    void stop();

    bool isRunning() const noexcept { return running_.load(std::memory_order_relaxed); }
    std::size_t stockCount() const noexcept { return books_.size(); }
    const std::string& stockName(SymbolId id) const { return cfg_.stockNames[id]; }

    // Safe for ANY reader thread to call concurrently with live OrderBook updates.
    // Populates a consistent local copy via AtomicBookView SeqLock.
    uint64_t readStockLocalCopy(SymbolId id, orderbook::BookLocalCopy& out) const noexcept;

    V2HandlerMetrics snapshotMetrics() const;
    const orderbook::OrderBook& bookFor(SymbolId id) const { return *books_[id]; }

private:
    void producerLoop();
    void consumerLoop();
    void pushRingBlocking(const V2RingItem& item);
    void startSnapshotRecovery();
    void completeSnapshotRecovery(FullSnapshotResponse& snap, std::vector<net::MarketEvent>& pendingLive);
    void publishStockView(SymbolId id, SeqNum lastSeq, bool valid);

    V2MarketHandlerConfig                           cfg_;
    monitoring::AsyncLogger*                        logger_;
    net::MulticastReceiver                          receiver_;
    ReorderBuffer                                   reorder_; // Parse-time sequence check on Producer!
    concurrency::SPSCRingBuffer<V2RingItem>         spsc_;
    std::vector<std::unique_ptr<orderbook::OrderBook>>      books_;
    std::vector<std::unique_ptr<orderbook::AtomicBookView>> atomicViews_;
    concurrency::ThreadManager                      threads_;
    monitoring::LatencyTracker                      e2eLat_;

    std::atomic<bool>     running_{false};
    std::atomic<bool>     producerDone_{false};
    std::atomic<uint64_t> lastActivityNs_{0};

    std::atomic<uint64_t> packetsReceived_{0};
    std::atomic<uint64_t> packetsParsed_{0};
    std::atomic<uint64_t> malformedPackets_{0};
    std::atomic<uint64_t> snapshotRecoveriesTriggered_{0};
    std::atomic<uint64_t> snapshotRecoveriesCompleted_{0};
    std::atomic<uint64_t> liveEventsBufferedDuringRecovery_{0};
    std::atomic<uint64_t> liveEventsReplayedAfterRecovery_{0};
    std::atomic<uint64_t> spscOverflows_{0};
    std::atomic<uint64_t> bookUpdates_{0};

    bool                               recovering_{false};
    uint64_t                           recoveryReqId_{0};
    std::future<FullSnapshotResponse>  recoveryFuture_;
};

} // namespace trading::market_data

