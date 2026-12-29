#pragma once

#include "common/Types.hpp"

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>

namespace trading::orderbook {

// Plain local copy returned to any reader thread so the reader can inspect
// a 100% consistent snapshot while the writer continues updating the OrderBook.
struct BookLocalCopy {
    SymbolId symbolId{0};
    Price    bestBidPrice{0};
    Quantity bestBidQty{0};
    uint32_t bestBidOrders{0};
    Price    bestAskPrice{0};
    Quantity bestAskQty{0};
    uint32_t bestAskOrders{0};
    Price    spread{0};
    SeqNum   lastSeq{0};
    uint64_t updateCount{0};
    bool     bookValid{false};
};

// C++20-compliant Atomic SeqLock view of a single stock's OrderBook.
// - Every published field is std::atomic<...> (relaxed) to avoid C++20 data-race UB
//   when readers speculatively read concurrently with a writer.
// - seqVersion_ is EVEN when consistent, ODD while the single writer is updating.
// - Readers spin-copy into a BookLocalCopy until v1 == v2 (even), guaranteeing
//   zero torn reads while the writer never blocks on readers.
class alignas(CACHE_LINE_SIZE) AtomicBookView {
public:
    explicit AtomicBookView(SymbolId symbolId = 0) noexcept : symbolId_(symbolId) {}

    AtomicBookView(const AtomicBookView&) = delete;
    AtomicBookView& operator=(const AtomicBookView&) = delete;

    // Single Writer (OrderBook consumer thread)
    void publish(Price bestBidPrice, Quantity bestBidQty, uint32_t bestBidOrders,
                 Price bestAskPrice, Quantity bestAskQty, uint32_t bestAskOrders,
                 Price spread, SeqNum lastSeq, uint64_t updateCount, bool bookValid) noexcept {
        const uint64_t v = seqVersion_.load(std::memory_order_relaxed);
        seqVersion_.store(v + 1, std::memory_order_release); // ODD: write in progress

        bestBidPrice_.store(bestBidPrice, std::memory_order_relaxed);
        bestBidQty_.store(bestBidQty, std::memory_order_relaxed);
        bestBidOrders_.store(bestBidOrders, std::memory_order_relaxed);
        bestAskPrice_.store(bestAskPrice, std::memory_order_relaxed);
        bestAskQty_.store(bestAskQty, std::memory_order_relaxed);
        bestAskOrders_.store(bestAskOrders, std::memory_order_relaxed);
        spread_.store(spread, std::memory_order_relaxed);
        lastSeq_.store(lastSeq, std::memory_order_relaxed);
        updateCount_.store(updateCount, std::memory_order_relaxed);
        bookValid_.store(bookValid, std::memory_order_relaxed);

        seqVersion_.store(v + 2, std::memory_order_release); // EVEN: consistent snapshot
    }

    void markInvalid() noexcept {
        const uint64_t v = seqVersion_.load(std::memory_order_relaxed);
        seqVersion_.store(v + 1, std::memory_order_release);
        bookValid_.store(false, std::memory_order_relaxed);
        seqVersion_.store(v + 2, std::memory_order_release);
    }

    // Any Reader Thread: produces a consistent local copy without locking the writer.
    // Returns number of retries taken (0 = clean first-try read).
    uint64_t readLocalCopy(BookLocalCopy& out) const noexcept {
        uint64_t retries = 0;
        while (true) {
            const uint64_t v1 = seqVersion_.load(std::memory_order_acquire);
            if (v1 & 1ULL) {
                // Writer is currently updating (odd version) -> retry
                ++retries;
                continue;
            }

            out.symbolId      = symbolId_;
            out.bestBidPrice  = bestBidPrice_.load(std::memory_order_relaxed);
            out.bestBidQty    = bestBidQty_.load(std::memory_order_relaxed);
            out.bestBidOrders = bestBidOrders_.load(std::memory_order_relaxed);
            out.bestAskPrice  = bestAskPrice_.load(std::memory_order_relaxed);
            out.bestAskQty    = bestAskQty_.load(std::memory_order_relaxed);
            out.bestAskOrders = bestAskOrders_.load(std::memory_order_relaxed);
            out.spread        = spread_.load(std::memory_order_relaxed);
            out.lastSeq       = lastSeq_.load(std::memory_order_relaxed);
            out.updateCount   = updateCount_.load(std::memory_order_relaxed);
            out.bookValid     = bookValid_.load(std::memory_order_relaxed);

            std::atomic_thread_fence(std::memory_order_acquire);
            const uint64_t v2 = seqVersion_.load(std::memory_order_relaxed);
            if (v1 == v2) {
                return retries;
            }
            ++retries;
        }
    }

    uint64_t version() const noexcept { return seqVersion_.load(std::memory_order_acquire); }
    SymbolId symbolId() const noexcept { return symbolId_; }

private:
    SymbolId symbolId_{0};

    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> seqVersion_{0};
    std::atomic<Price>    bestBidPrice_{0};
    std::atomic<Quantity> bestBidQty_{0};
    std::atomic<uint32_t> bestBidOrders_{0};
    std::atomic<Price>    bestAskPrice_{0};
    std::atomic<Quantity> bestAskQty_{0};
    std::atomic<uint32_t> bestAskOrders_{0};
    std::atomic<Price>    spread_{0};
    std::atomic<SeqNum>   lastSeq_{0};
    std::atomic<uint64_t> updateCount_{0};
    std::atomic<bool>     bookValid_{true};
};

} // namespace trading::orderbook
