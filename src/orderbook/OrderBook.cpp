#include "orderbook/OrderBook.hpp"
#include "concurrency/RingBuffer.hpp"

#include <algorithm>

namespace trading::orderbook {

FlatOrderIndex::FlatOrderIndex(std::size_t capacity) {
    // Load factor <= 0.5 for O(1) probing with minimal collisions
    const std::size_t tableSize = concurrency::nextPowerOfTwo(std::max<std::size_t>(capacity * 2, 16));
    slots_.resize(tableSize);
    mask_ = tableSize - 1;
}

bool FlatOrderIndex::insert(OrderId id, OrderEntry* entry) noexcept {
    if (count_ * 2 >= slots_.size()) return false;
    std::size_t idx = hashId(id) & mask_;
    std::size_t firstTombstone = slots_.size();

    for (std::size_t probe = 0; probe < slots_.size(); ++probe) {
        Slot& s = slots_[idx];
        if (s.state == 0) {
            std::size_t target = (firstTombstone < slots_.size()) ? firstTombstone : idx;
            slots_[target].key   = id;
            slots_[target].value = entry;
            slots_[target].state = 1;
            ++count_;
            return true;
        }
        if (s.state == 1 && s.key == id) {
            return false; // Duplicate OrderId
        }
        if (s.state == 2 && firstTombstone == slots_.size()) {
            firstTombstone = idx;
        }
        idx = (idx + 1) & mask_;
    }
    return false;
}

OrderEntry* FlatOrderIndex::find(OrderId id) const noexcept {
    std::size_t idx = hashId(id) & mask_;
    for (std::size_t probe = 0; probe < slots_.size(); ++probe) {
        const Slot& s = slots_[idx];
        if (s.state == 0) return nullptr;
        if (s.state == 1 && s.key == id) return s.value;
        idx = (idx + 1) & mask_;
    }
    return nullptr;
}

OrderEntry* FlatOrderIndex::erase(OrderId id) noexcept {
    std::size_t idx = hashId(id) & mask_;
    for (std::size_t probe = 0; probe < slots_.size(); ++probe) {
        Slot& s = slots_[idx];
        if (s.state == 0) return nullptr;
        if (s.state == 1 && s.key == id) {
            OrderEntry* val = s.value;
            s.value = nullptr;
            s.state = 2; // Tombstone
            --count_;
            return val;
        }
        idx = (idx + 1) & mask_;
    }
    return nullptr;
}

void FlatOrderIndex::clear() noexcept {
    for (auto& s : slots_) {
        s.key   = 0;
        s.value = nullptr;
        s.state = 0;
    }
    count_ = 0;
}

// ---------------- Optimized OrderBook ----------------

OrderBook::OrderBook(SymbolId symbolId, std::size_t maxOrders, std::size_t maxLevelsPerSide)
    : symbolId_(symbolId),
      orderPool_(maxOrders),
      orderIndex_(maxOrders) {
    bids_.reserve(maxLevelsPerSide);
    asks_.reserve(maxLevelsPerSide);
}

void OrderBook::addToLevel(Side side, Price price, Quantity qty) noexcept {
    auto& levels = (side == Side::Bid) ? bids_ : asks_;
    if (side == Side::Bid) {
        auto it = std::lower_bound(levels.begin(), levels.end(), price,
                                   [](const PriceLevel& lvl, Price p) { return lvl.price > p; });
        if (it != levels.end() && it->price == price) {
            it->totalQuantity += qty;
            ++it->orderCount;
        } else {
            levels.insert(it, PriceLevel{price, qty, 1});
        }
    } else {
        auto it = std::lower_bound(levels.begin(), levels.end(), price,
                                   [](const PriceLevel& lvl, Price p) { return lvl.price < p; });
        if (it != levels.end() && it->price == price) {
            it->totalQuantity += qty;
            ++it->orderCount;
        } else {
            levels.insert(it, PriceLevel{price, qty, 1});
        }
    }
}

void OrderBook::removeFromLevel(Side side, Price price, Quantity qty) noexcept {
    auto& levels = (side == Side::Bid) ? bids_ : asks_;
    auto it = (side == Side::Bid)
        ? std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price > p; })
        : std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price < p; });

    if (it != levels.end() && it->price == price) {
        if (it->totalQuantity <= qty || it->orderCount <= 1) {
            levels.erase(it);
        } else {
            it->totalQuantity -= qty;
            --it->orderCount;
        }
    }
}

bool OrderBook::addOrder(OrderId id, Side side, Price price, Quantity qty) noexcept {
    if (price <= 0 || qty == 0) {
        ++errorCount_;
        return false;
    }
    if (orderIndex_.find(id) != nullptr) {
        ++errorCount_;
        return false;
    }
    OrderEntry* entry = orderPool_.acquire();
    if (!entry) {
        ++errorCount_;
        return false;
    }
    entry->orderId  = id;
    entry->price    = price;
    entry->quantity = qty;
    entry->side     = side;
    entry->active   = true;

    if (!orderIndex_.insert(id, entry)) {
        orderPool_.release(entry);
        ++errorCount_;
        return false;
    }

    addToLevel(side, price, qty);
    ++updateCount_;
    return true;
}

bool OrderBook::modifyOrder(OrderId id, Price newPrice, Quantity newQty) noexcept {
    if (newPrice <= 0 || newQty == 0) {
        ++errorCount_;
        return false;
    }
    OrderEntry* entry = orderIndex_.find(id);
    if (!entry || !entry->active) {
        ++errorCount_;
        return false;
    }

    if (entry->price == newPrice) {
        auto& levels = (entry->side == Side::Bid) ? bids_ : asks_;
        auto it = (entry->side == Side::Bid)
            ? std::lower_bound(levels.begin(), levels.end(), newPrice,
                               [](const PriceLevel& lvl, Price p) { return lvl.price > p; })
            : std::lower_bound(levels.begin(), levels.end(), newPrice,
                               [](const PriceLevel& lvl, Price p) { return lvl.price < p; });
        if (it != levels.end() && it->price == newPrice) {
            if (it->totalQuantity >= entry->quantity) {
                it->totalQuantity = it->totalQuantity - entry->quantity + newQty;
            } else {
                it->totalQuantity = newQty;
            }
        }
        entry->quantity = newQty;
    } else {
        removeFromLevel(entry->side, entry->price, entry->quantity);
        entry->price    = newPrice;
        entry->quantity = newQty;
        addToLevel(entry->side, newPrice, newQty);
    }

    ++updateCount_;
    return true;
}

bool OrderBook::cancelOrder(OrderId id) noexcept {
    OrderEntry* entry = orderIndex_.erase(id);
    if (!entry) {
        ++errorCount_;
        return false;
    }
    removeFromLevel(entry->side, entry->price, entry->quantity);
    entry->active = false;
    orderPool_.release(entry);
    ++updateCount_;
    return true;
}

bool OrderBook::applyTrade(OrderId id, Side side, Price price, Quantity qty) noexcept {
    if (price <= 0 || qty == 0) {
        ++errorCount_;
        return false;
    }
    OrderEntry* entry = orderIndex_.find(id);
    if (entry && entry->active) {
        if (qty >= entry->quantity) {
            return cancelOrder(id);
        }
        return modifyOrder(id, entry->price, entry->quantity - qty);
    }
    // Trade against aggregate L2 level if individual orderId isn't tracked
    auto& levels = (side == Side::Bid) ? bids_ : asks_;
    auto it = (side == Side::Bid)
        ? std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price > p; })
        : std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price < p; });
    if (it != levels.end() && it->price == price) {
        if (it->totalQuantity <= qty) {
            levels.erase(it);
        } else {
            it->totalQuantity -= qty;
        }
        ++updateCount_;
        return true;
    }
    ++errorCount_;
    return false;
}

bool OrderBook::applyPriceUpdate(Side side, Price price, Quantity newTotalQty) noexcept {
    if (price <= 0) {
        ++errorCount_;
        return false;
    }
    auto& levels = (side == Side::Bid) ? bids_ : asks_;
    auto it = (side == Side::Bid)
        ? std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price > p; })
        : std::lower_bound(levels.begin(), levels.end(), price,
                           [](const PriceLevel& lvl, Price p) { return lvl.price < p; });

    if (newTotalQty == 0) {
        if (it != levels.end() && it->price == price) {
            levels.erase(it);
        }
    } else if (it != levels.end() && it->price == price) {
        it->totalQuantity = newTotalQty;
    } else {
        levels.insert(it, PriceLevel{price, newTotalQty, 1});
    }
    ++updateCount_;
    return true;
}

bool OrderBook::applySnapshotLevel(Side side, Price price, Quantity totalQty) noexcept {
    return applyPriceUpdate(side, price, totalQty);
}

void OrderBook::clear() noexcept {
    bids_.clear();
    asks_.clear();
    orderIndex_.clear();
}

bool OrderBook::applyEvent(const net::MarketEvent& ev) noexcept {
    switch (ev.eventType) {
        case EventType::NewOrder:
            return addOrder(ev.orderId, ev.side, ev.price, ev.quantity);
        case EventType::ModifyOrder:
            return modifyOrder(ev.orderId, ev.price, ev.quantity);
        case EventType::CancelOrder:
            return cancelOrder(ev.orderId);
        case EventType::Trade:
            return applyTrade(ev.orderId, ev.side, ev.price, ev.quantity);
        case EventType::PriceUpdate:
            return applyPriceUpdate(ev.side, ev.price, ev.quantity);
        case EventType::Snapshot:
            return applySnapshotLevel(ev.side, ev.price, ev.quantity);
        case EventType::Heartbeat:
            return true;
        default:
            ++errorCount_;
            return false;
    }
}

std::optional<PriceLevel> OrderBook::bestBid() const noexcept {
    if (bids_.empty()) return std::nullopt;
    return bids_.front();
}

std::optional<PriceLevel> OrderBook::bestAsk() const noexcept {
    if (asks_.empty()) return std::nullopt;
    return asks_.front();
}

Price OrderBook::spread() const noexcept {
    if (bids_.empty() || asks_.empty()) return 0;
    return asks_.front().price - bids_.front().price;
}

std::vector<PriceLevel> OrderBook::getDepth(Side side, std::size_t maxLevels) const {
    const auto& levels = (side == Side::Bid) ? bids_ : asks_;
    const std::size_t n = std::min(levels.size(), maxLevels);
    return std::vector<PriceLevel>(levels.begin(), levels.begin() + static_cast<std::ptrdiff_t>(n));
}

// ---------------- Baseline Unoptimized OrderBook ----------------

BaselineOrderBook::~BaselineOrderBook() {
    for (auto& [_, ptr] : orders_) {
        delete ptr;
    }
    orders_.clear();
}

bool BaselineOrderBook::addOrder(OrderId id, Side side, Price price, Quantity qty) {
    if (price <= 0 || qty == 0 || orders_.count(id)) return false;
    auto* entry = new OrderEntry{id, price, qty, side, true}; // Heap allocation!
    orders_[id] = entry;
    if (side == Side::Bid) {
        auto& lvl = bids_[price];
        lvl.price = price;
        lvl.totalQuantity += qty;
        ++lvl.orderCount;
    } else {
        auto& lvl = asks_[price];
        lvl.price = price;
        lvl.totalQuantity += qty;
        ++lvl.orderCount;
    }
    return true;
}

bool BaselineOrderBook::modifyOrder(OrderId id, Price newPrice, Quantity newQty) {
    auto it = orders_.find(id);
    if (it == orders_.end() || newPrice <= 0 || newQty == 0) return false;
    OrderEntry* e = it->second;
    Side side = e->side;
    cancelOrder(id);
    return addOrder(id, side, newPrice, newQty);
}

bool BaselineOrderBook::cancelOrder(OrderId id) {
    auto it = orders_.find(id);
    if (it == orders_.end()) return false;
    OrderEntry* e = it->second;
    if (e->side == Side::Bid) {
        auto lit = bids_.find(e->price);
        if (lit != bids_.end()) {
            if (lit->second.totalQuantity <= e->quantity || lit->second.orderCount <= 1) {
                bids_.erase(lit);
            } else {
                lit->second.totalQuantity -= e->quantity;
                --lit->second.orderCount;
            }
        }
    } else {
        auto lit = asks_.find(e->price);
        if (lit != asks_.end()) {
            if (lit->second.totalQuantity <= e->quantity || lit->second.orderCount <= 1) {
                asks_.erase(lit);
            } else {
                lit->second.totalQuantity -= e->quantity;
                --lit->second.orderCount;
            }
        }
    }
    delete e; // Heap deallocation!
    orders_.erase(it);
    return true;
}

bool BaselineOrderBook::applyEvent(const net::MarketEvent& ev) {
    switch (ev.eventType) {
        case EventType::NewOrder:    return addOrder(ev.orderId, ev.side, ev.price, ev.quantity);
        case EventType::ModifyOrder: return modifyOrder(ev.orderId, ev.price, ev.quantity);
        case EventType::CancelOrder: return cancelOrder(ev.orderId);
        default:                     return true;
    }
}

std::optional<PriceLevel> BaselineOrderBook::bestBid() const {
    if (bids_.empty()) return std::nullopt;
    return bids_.begin()->second;
}

std::optional<PriceLevel> BaselineOrderBook::bestAsk() const {
    if (asks_.empty()) return std::nullopt;
    return asks_.begin()->second;
}

} // namespace trading::orderbook

