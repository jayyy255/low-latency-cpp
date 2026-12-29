#include "market_data/V2MarketHandler.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <span>
#include <thread>

namespace trading::market_data {

V2MarketHandler::V2MarketHandler(const V2MarketHandlerConfig& cfg, monitoring::AsyncLogger* logger)
    : cfg_(cfg),
      logger_(logger),
      reorder_(cfg.reorderCapacity, cfg.gapTimeoutMs * 1'000'000ULL),
      spsc_(cfg.spscCapacity),
      e2eLat_(200000) {
    const std::size_t n = cfg_.stockNames.size();
    books_.reserve(n);
    atomicViews_.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        books_.push_back(std::make_unique<orderbook::OrderBook>(
            static_cast<SymbolId>(i), cfg_.orderPoolCapacity, 1024));
        atomicViews_.push_back(std::make_unique<orderbook::AtomicBookView>(static_cast<SymbolId>(i)));
    }
}

V2MarketHandler::~V2MarketHandler() {
    stop();
}

bool V2MarketHandler::start() {
    if (running_.load(std::memory_order_relaxed)) return true;

    if (!receiver_.join(cfg_.multicastGroup, cfg_.multicastPort, cfg_.multicastInterface, cfg_.recvBufBytes, false)) {
        if (logger_) {
            logger_->logError(ErrorCategory::Network, "V2MarketHandler", "mcast_join_failed",
                              "Failed to join UDP multicast group");
        }
        return false;
    }
    receiver_.setTimeoutMs(25);

    running_.store(true, std::memory_order_release);
    producerDone_.store(false, std::memory_order_release);
    lastActivityNs_.store(nowMonotonicNs(), std::memory_order_relaxed);

    threads_.spawn("v2_prod", cfg_.producerCpu, [this]() { producerLoop(); });
    threads_.spawn("v2_cons", cfg_.consumerCpu, [this]() { consumerLoop(); });
    return true;
}

void V2MarketHandler::stop() {
    running_.store(false, std::memory_order_release);
    threads_.joinAll();
    receiver_.leave();
}

uint64_t V2MarketHandler::readStockLocalCopy(SymbolId id, orderbook::BookLocalCopy& out) const noexcept {
    if (id >= atomicViews_.size()) return 0;
    return atomicViews_[id]->readLocalCopy(out);
}

void V2MarketHandler::pushRingBlocking(const V2RingItem& item) {
    while (running_.load(std::memory_order_relaxed)) {
        if (spsc_.tryPush(item)) return;
        spscOverflows_.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::yield();
    }
}

void V2MarketHandler::startSnapshotRecovery() {
    recovering_ = true;
    ++recoveryReqId_;
    snapshotRecoveriesTriggered_.fetch_add(1, std::memory_order_relaxed);

    // Notify consumer to mark all stock books stale/invalid during recovery
    V2RingItem beginItem{};
    beginItem.kind = V2ItemKind::SnapshotBegin;
    pushRingBlocking(beginItem);

    if (logger_) {
        logger_->logWarn(ErrorCategory::MarketData, "V2MarketHandler", "snapshot_recovery_started",
                         "Reorder buffer limit exceeded; requesting full snapshot of all orderbooks");
    }

    const std::string host = cfg_.snapshotHost;
    const uint16_t    port = cfg_.snapshotPort;
    const uint64_t    reqId = recoveryReqId_;

    // Fetch snapshot asynchronously so producer keeps receiving & buffering live multicast orders!
    recoveryFuture_ = std::async(std::launch::async, [host, port, reqId]() {
        return SnapshotRecoveryClient::fetchAllBooksSnapshot(host, port, reqId, 2000);
    });
}

void V2MarketHandler::completeSnapshotRecovery(FullSnapshotResponse& snap,
                                               std::vector<net::MarketEvent>& pendingLive) {
    // 1. Tell consumer to wipe stale state from ALL stock orderbooks
    V2RingItem clearItem{};
    clearItem.kind = V2ItemKind::SnapshotClearAll;
    clearItem.event.sequenceNumber = snap.snapshotSeq;
    pushRingBlocking(clearItem);

    // 2. Push all snapshot L2 levels across all stocks (RELIANCE, TATA, INFY, HDFC)
    for (const auto& entry : snap.entries) {
        V2RingItem lvlItem{};
        lvlItem.kind = V2ItemKind::SnapshotLevel;
        lvlItem.event.sequenceNumber = snap.snapshotSeq;
        lvlItem.event.symbolId       = entry.symbolId;
        lvlItem.event.price          = entry.price;
        lvlItem.event.quantity       = entry.totalQuantity;
        lvlItem.event.side           = static_cast<Side>(entry.side);
        lvlItem.event.eventType      = EventType::Snapshot;
        pushRingBlocking(lvlItem);
    }

    // 3. Mark snapshot complete (books valid again at snapshotSeq)
    V2RingItem doneItem{};
    doneItem.kind = V2ItemKind::SnapshotComplete;
    doneItem.event.sequenceNumber = snap.snapshotSeq;
    pushRingBlocking(doneItem);

    // 4. Reset parse-time ReorderBuffer to expect snapshotSeq + 1
    reorder_.reset(snap.snapshotSeq + 1);

    // 5. Sort & replay ONLY buffered live orders with seq > snapshotSeq (discard stale seq <= snapshotSeq)
    std::sort(pendingLive.begin(), pendingLive.end(),
              [](const net::MarketEvent& a, const net::MarketEvent& b) {
                  return a.sequenceNumber < b.sequenceNumber;
              });

    auto emitToSpsc = [this](const net::MarketEvent& orderedEv) {
        V2RingItem item{};
        item.kind  = V2ItemKind::MarketData;
        item.event = orderedEv;
        pushRingBlocking(item);
    };

    const TimestampNs nowNs = nowMonotonicNs();
    for (const auto& liveEv : pendingLive) {
        if (liveEv.sequenceNumber <= snap.snapshotSeq) {
            continue; // Already included in snapshot
        }
        liveEventsReplayedAfterRecovery_.fetch_add(1, std::memory_order_relaxed);
        reorder_.onEvent(liveEv, nowNs, emitToSpsc);
    }
    pendingLive.clear();

    recovering_ = false;
    snapshotRecoveriesCompleted_.fetch_add(1, std::memory_order_relaxed);

    if (logger_) {
        char msg[160];
        std::snprintf(msg, sizeof(msg),
                      "Snapshot recovery complete at seq=%llu (%zu levels)",
                      static_cast<unsigned long long>(snap.snapshotSeq),
                      snap.entries.size());
        logger_->logInfo("V2MarketHandler", "snapshot_recovery_complete", msg);
    }
}

void V2MarketHandler::producerLoop() {
    alignas(CACHE_LINE_SIZE) uint8_t rxBuf[2048];
    std::vector<net::MarketEvent> pendingLive;
    pendingLive.reserve(4096);

    auto emitToSpsc = [this](const net::MarketEvent& orderedEv) {
        V2RingItem item{};
        item.kind  = V2ItemKind::MarketData;
        item.event = orderedEv;
        if (!spsc_.tryPush(item)) {
            spscOverflows_.fetch_add(1, std::memory_order_relaxed);
        }
    };

    while (running_.load(std::memory_order_relaxed)) {
        // Check if an in-flight async snapshot recovery finished
        if (recovering_ && recoveryFuture_.valid() &&
            recoveryFuture_.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
            FullSnapshotResponse snap = recoveryFuture_.get();
            if (snap.ok) {
                completeSnapshotRecovery(snap, pendingLive);
            } else {
                // Retry snapshot request if transient TCP error
                recovering_ = false;
            }
        }

        ssize_t n = receiver_.receive(std::span<uint8_t>(rxBuf));
        if (n > 0) {
            const TimestampNs recvTs = nowMonotonicNs();
            lastActivityNs_.store(recvTs, std::memory_order_relaxed);
            packetsReceived_.fetch_add(1, std::memory_order_relaxed);

            net::MarketEvent ev{};
            ParseError err = PacketParser::parseMarketData(
                std::span<const uint8_t>(rxBuf, static_cast<std::size_t>(n)), ev, recvTs);
            if (err != ParseError::None) {
                malformedPackets_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            packetsParsed_.fetch_add(1, std::memory_order_relaxed);

            if (recovering_) {
                // Simultaneously maintain/buffer ALL new live orders arriving during recovery!
                pendingLive.push_back(ev);
                liveEventsBufferedDuringRecovery_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            // Parse-time sequence check + bounded reorder buffer
            if (!reorder_.onEvent(ev, recvTs, emitToSpsc)) {
                // Reorder buffer limit or gap timeout exceeded -> trigger snapshot recovery!
                pendingLive.push_back(ev);
                liveEventsBufferedDuringRecovery_.fetch_add(1, std::memory_order_relaxed);
                startSnapshotRecovery();
            }
        } else {
            if (!recovering_ && !reorder_.checkTimeout(nowMonotonicNs())) {
                startSnapshotRecovery();
            }
            if (cfg_.idleTimeoutSec > 0 && !recovering_ && packetsReceived_.load(std::memory_order_relaxed) > 0) {
                const uint64_t idleNs = nowMonotonicNs() - lastActivityNs_.load(std::memory_order_relaxed);
                if (idleNs > static_cast<uint64_t>(cfg_.idleTimeoutSec) * 1'000'000'000ULL) {
                    running_.store(false, std::memory_order_release);
                    break;
                }
            }
        }
    }

    // Finish any in-flight recovery future cleanly before exiting
    if (recovering_ && recoveryFuture_.valid()) {
        FullSnapshotResponse snap = recoveryFuture_.get();
        if (snap.ok) {
            completeSnapshotRecovery(snap, pendingLive);
        }
    }

    producerDone_.store(true, std::memory_order_release);
}

void V2MarketHandler::publishStockView(SymbolId id, SeqNum lastSeq, bool valid) {
    const auto& b = *books_[id];
    auto bb = b.bestBid();
    auto ba = b.bestAsk();
    atomicViews_[id]->publish(
        bb ? bb->price : 0, bb ? bb->totalQuantity : 0, bb ? bb->orderCount : 0,
        ba ? ba->price : 0, ba ? ba->totalQuantity : 0, ba ? ba->orderCount : 0,
        b.spread(), lastSeq, b.updateCount(), valid);
}

void V2MarketHandler::consumerLoop() {
    V2RingItem item{};
    const std::size_t numStocks = books_.size();
    bool booksValid = true;

    while (true) {
        if (spsc_.tryPop(item)) {
            switch (item.kind) {
                case V2ItemKind::SnapshotBegin:
                    booksValid = false;
                    for (std::size_t i = 0; i < numStocks; ++i) {
                        atomicViews_[i]->markInvalid();
                    }
                    break;

                case V2ItemKind::SnapshotClearAll:
                    for (std::size_t i = 0; i < numStocks; ++i) {
                        books_[i]->clear();
                    }
                    break;

                case V2ItemKind::SnapshotLevel: {
                    const SymbolId sym = item.event.symbolId % static_cast<SymbolId>(numStocks);
                    books_[sym]->applySnapshotLevel(item.event.side, item.event.price, item.event.quantity);
                    bookUpdates_.fetch_add(1, std::memory_order_relaxed);
                    break;
                }

                case V2ItemKind::SnapshotComplete:
                    booksValid = true;
                    for (std::size_t i = 0; i < numStocks; ++i) {
                        publishStockView(static_cast<SymbolId>(i), item.event.sequenceNumber, true);
                    }
                    break;

                case V2ItemKind::MarketData: {
                    const SymbolId sym = item.event.symbolId % static_cast<SymbolId>(numStocks);
                    books_[sym]->applyEvent(item.event);
                    bookUpdates_.fetch_add(1, std::memory_order_relaxed);
                    publishStockView(sym, item.event.sequenceNumber, booksValid);

                    const TimestampNs doneNs = nowMonotonicNs();
                    if (item.event.exchangeTimestampNs > 0 && doneNs >= item.event.exchangeTimestampNs) {
                        e2eLat_.record(doneNs - item.event.exchangeTimestampNs);
                    }
                    break;
                }
            }
        } else {
            if (producerDone_.load(std::memory_order_acquire) && spsc_.emptyApprox()) {
                break;
            }
            std::this_thread::yield();
        }
    }
}

V2HandlerMetrics V2MarketHandler::snapshotMetrics() const {
    V2HandlerMetrics m{};
    m.packetsReceived                  = packetsReceived_.load(std::memory_order_relaxed);
    m.packetsParsed                    = packetsParsed_.load(std::memory_order_relaxed);
    m.malformedPackets                 = malformedPackets_.load(std::memory_order_relaxed);
    m.gapsDetected                     = reorder_.gapsDetected();
    m.gapsResolvedByReorder            = reorder_.gapsResolved();
    m.snapshotRecoveriesTriggered      = snapshotRecoveriesTriggered_.load(std::memory_order_relaxed);
    m.snapshotRecoveriesCompleted      = snapshotRecoveriesCompleted_.load(std::memory_order_relaxed);
    m.liveEventsBufferedDuringRecovery = liveEventsBufferedDuringRecovery_.load(std::memory_order_relaxed);
    m.liveEventsReplayedAfterRecovery  = liveEventsReplayedAfterRecovery_.load(std::memory_order_relaxed);
    m.spscOverflows                    = spscOverflows_.load(std::memory_order_relaxed);
    m.bookUpdates                      = bookUpdates_.load(std::memory_order_relaxed);
    m.e2eLat                           = e2eLat_.computeStats();
    return m;
}

} // namespace trading::market_data

