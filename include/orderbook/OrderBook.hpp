#pragma once

#include "common/ObjectPool.hpp"
#include "common/Types.hpp"
#include "network/Protocol.hpp"
#include "orderbook/PriceLevel.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>

namespace trading::orderbook {

// Open-addressing fixed-capacity hash table for OrderId -> OrderEntry*
// Eliminates std::unordered_map node heap allocations on the hot path.
class FlatOrderIndex {
public:
    explicit FlatOrderIndex(std::size_t capacity);

    bool        insert(OrderId id, OrderEntry* entry) noexcept;
    OrderEntry* find(OrderId id) const noexcept;
    OrderEntry* erase(OrderId id) noexcept;
    void        clear() noexcept;
    std::size_t size() const noexcept { return count_; }
    std::size_t tableCapacity() const noexcept { return slots_.size(); }

    struct IndexEntryView {
        std::size_t       slotIdx;
        OrderId           key;
        const OrderEntry* value;
        uint8_t           state;
    };
    std::vector<IndexEntryView> sampleOccupied(std::size_t maxCount = 8) const;
    std::size_t                 tombstoneCount() const noexcept;

private:
    struct Slot {
        OrderId     key{0};
        OrderEntry* value{nullptr};
        uint8_t     state{0}; // 0=empty, 1=occupied, 2=tombstone
    };

    static std::size_t hashId(OrderId id) noexcept {
        id ^= id >> 33;
        id *= 0xff51afd7ed558ccdULL;
        id ^= id >> 33;
        id *= 0xc4ceb9fe1a85ec53ULL;
        id ^= id >> 33;
        return static_cast<std::size_t>(id);
    }

    std::vector<Slot> slots_;
    std::size_t       mask_{0};
    std::size_t       count_{0};
};

// Optimized L2 In-Memory Order Book:
// - Preallocated ObjectPool<OrderEntry> (zero heap allocs on hot path)
// - FlatOrderIndex open-addressing hash map (zero node heap allocs)
// - Contiguous cache-friendly sorted std::vector<PriceLevel> for bids (desc) & asks (asc)
//   pre-reserved to avoid reallocations.
class OrderBook {
public:
    explicit OrderBook(SymbolId symbolId = 0,
                       std::size_t maxOrders = 131072,
                       std::size_t maxLevelsPerSide = 4096);

    bool applyEvent(const net::MarketEvent& ev) noexcept;

    bool addOrder(OrderId id, Side side, Price price, Quantity qty) noexcept;
    bool modifyOrder(OrderId id, Price newPrice, Quantity newQty) noexcept;
    bool cancelOrder(OrderId id) noexcept;
    bool applyTrade(OrderId id, Side side, Price price, Quantity qty) noexcept;
    bool applyPriceUpdate(Side side, Price price, Quantity newTotalQty) noexcept;
    bool applySnapshotLevel(Side side, Price price, Quantity totalQty) noexcept;
    void clear() noexcept;

    std::optional<PriceLevel> bestBid() const noexcept;
    std::optional<PriceLevel> bestAsk() const noexcept;
    Price                     spread() const noexcept;

    std::vector<PriceLevel> getDepth(Side side, std::size_t maxLevels = 10) const;

    SymbolId    symbolId() const noexcept { return symbolId_; }
    std::size_t orderCount() const noexcept { return orderIndex_.size(); }
    std::size_t bidLevelCount() const noexcept { return bids_.size(); }
    std::size_t askLevelCount() const noexcept { return asks_.size(); }
    uint64_t    updateCount() const noexcept { return updateCount_; }
    uint64_t    errorCount() const noexcept { return errorCount_; }
    uint64_t    poolExhaustions() const noexcept { return orderPool_.exhaustionCount(); }
    double      poolUtilizationPct() const noexcept { return orderPool_.utilizationPct(); }

    std::string dumpInternalSnapshot(const std::string& label, std::size_t maxRows = 6) const;

private:
    void addToLevel(Side side, Price price, Quantity qty) noexcept;
    void removeFromLevel(Side side, Price price, Quantity qty) noexcept;

    SymbolId                 symbolId_;
    ObjectPool<OrderEntry>   orderPool_;
    FlatOrderIndex           orderIndex_;
    std::vector<PriceLevel>  bids_; // sorted descending by price (index 0 = best bid)
    std::vector<PriceLevel>  asks_; // sorted ascending by price  (index 0 = best ask)
    uint64_t                 updateCount_{0};
    uint64_t                 errorCount_{0};
};

// Baseline unoptimized OrderBook using std::map + std::unordered_map + heap new/delete
// Used in Module 4 & 7 benchmarks to demonstrate measurable before/after speedup.
class BaselineOrderBook {
public:
    explicit BaselineOrderBook(SymbolId symbolId = 0) : symbolId_(symbolId) {}
    ~BaselineOrderBook();

    BaselineOrderBook(const BaselineOrderBook&) = delete;
    BaselineOrderBook& operator=(const BaselineOrderBook&) = delete;

    bool applyEvent(const net::MarketEvent& ev);
    bool addOrder(OrderId id, Side side, Price price, Quantity qty);
    bool modifyOrder(OrderId id, Price newPrice, Quantity newQty);
    bool cancelOrder(OrderId id);

    std::optional<PriceLevel> bestBid() const;
    std::optional<PriceLevel> bestAsk() const;
    std::size_t orderCount() const { return orders_.size(); }

private:
    SymbolId symbolId_;
    std::map<Price, PriceLevel, std::greater<Price>> bids_;
    std::map<Price, PriceLevel, std::less<Price>>    asks_;
    std::unordered_map<OrderId, OrderEntry*>         orders_;
};

} // namespace trading::orderbook

