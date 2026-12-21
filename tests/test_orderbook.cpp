#include "test_framework.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <cstdlib>
#include <new>

// Track heap allocations during hot-path OrderBook operations
namespace {
std::atomic<bool>     g_trackAllocs{false};
std::atomic<uint64_t> g_allocCount{0};
} // namespace

void* operator new(std::size_t sz) {
    if (g_trackAllocs.load(std::memory_order_relaxed)) {
        g_allocCount.fetch_add(1, std::memory_order_relaxed);
    }
    if (void* p = std::malloc(sz ? sz : 1)) return p;
    throw std::bad_alloc();
}

void operator delete(void* p) noexcept {
    std::free(p);
}

void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}

using namespace trading;
using namespace trading::orderbook;

TEST_CASE(OrderBookAddModifyCancelAndBestBidAsk) {
    OrderBook book(1, 1024, 256);

    EXPECT_TRUE(book.addOrder(1, Side::Bid, 10000, 100));
    EXPECT_TRUE(book.addOrder(2, Side::Bid, 10010, 50));
    EXPECT_TRUE(book.addOrder(3, Side::Bid, 10010, 75));
    EXPECT_TRUE(book.addOrder(4, Side::Ask, 10020, 40));
    EXPECT_TRUE(book.addOrder(5, Side::Ask, 10030, 60));

    auto bb = book.bestBid();
    auto ba = book.bestAsk();
    EXPECT_TRUE(bb.has_value());
    EXPECT_TRUE(ba.has_value());
    EXPECT_EQ(bb->price, 10010);
    EXPECT_EQ(bb->totalQuantity, 125U);
    EXPECT_EQ(bb->orderCount, 2U);
    EXPECT_EQ(ba->price, 10020);
    EXPECT_EQ(ba->totalQuantity, 40U);
    EXPECT_EQ(book.spread(), 10);

    // Modify order 2 quantity at same price
    EXPECT_TRUE(book.modifyOrder(2, 10010, 100));
    EXPECT_EQ(book.bestBid()->totalQuantity, 175U);

    // Modify order 2 to new price 10015 (becomes new best bid)
    EXPECT_TRUE(book.modifyOrder(2, 10015, 80));
    EXPECT_EQ(book.bestBid()->price, 10015);
    EXPECT_EQ(book.bestBid()->totalQuantity, 80U);

    // Cancel order 2 -> best bid returns to 10010 (qty 75)
    EXPECT_TRUE(book.cancelOrder(2));
    EXPECT_EQ(book.bestBid()->price, 10010);
    EXPECT_EQ(book.bestBid()->totalQuantity, 75U);

    // Partial trade on order 4 (qty 40 -> 15 remaining)
    EXPECT_TRUE(book.applyTrade(4, Side::Ask, 10020, 25));
    EXPECT_EQ(book.bestAsk()->price, 10020);
    EXPECT_EQ(book.bestAsk()->totalQuantity, 15U);

    // Full trade clears ask level 10020 -> best ask becomes 10030
    EXPECT_TRUE(book.applyTrade(4, Side::Ask, 10020, 15));
    EXPECT_EQ(book.bestAsk()->price, 10030);
    EXPECT_EQ(book.bestAsk()->totalQuantity, 60U);
}

TEST_CASE(OrderBookRejectsInvalidUpdates) {
    OrderBook book(1, 64, 32);
    EXPECT_FALSE(book.addOrder(1, Side::Bid, 0, 10));     // invalid price
    EXPECT_FALSE(book.addOrder(1, Side::Bid, 100, 0));    // invalid qty
    EXPECT_TRUE(book.addOrder(1, Side::Bid, 100, 10));
    EXPECT_FALSE(book.addOrder(1, Side::Bid, 100, 20));   // duplicate order id
    EXPECT_FALSE(book.cancelOrder(999));                  // unknown order
    EXPECT_FALSE(book.modifyOrder(999, 100, 10));         // unknown order
    EXPECT_EQ(book.errorCount(), 5ULL);
}

TEST_CASE(OrderBookZeroHotPathHeapAllocations) {
    OrderBook book(1, 4096, 512);

    g_allocCount.store(0, std::memory_order_relaxed);
    g_trackAllocs.store(true, std::memory_order_relaxed);

    for (uint64_t i = 1; i <= 2000; ++i) {
        Side s = (i & 1U) ? Side::Bid : Side::Ask;
        Price p = (s == Side::Bid) ? (10000 - static_cast<Price>(i % 50)) : (10005 + static_cast<Price>(i % 50));
        book.addOrder(i, s, p, 100);
    }
    for (uint64_t i = 1; i <= 1000; ++i) {
        book.modifyOrder(i, 10000 - static_cast<Price>(i % 20), 200);
    }
    for (uint64_t i = 1; i <= 2000; ++i) {
        book.cancelOrder(i);
    }

    g_trackAllocs.store(false, std::memory_order_relaxed);
    EXPECT_EQ(g_allocCount.load(), 0ULL);
    EXPECT_EQ(book.orderCount(), 0ULL);
}

int main() {
    return trading::test::runAllTests();
}

