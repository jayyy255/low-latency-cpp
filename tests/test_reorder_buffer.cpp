#include "test_framework.hpp"
#include "market_data/ReorderBuffer.hpp"

#include <vector>

using namespace trading;
using namespace trading::market_data;
using namespace trading::net;

static MarketEvent makeEv(SeqNum seq) {
    MarketEvent ev{};
    ev.sequenceNumber = seq;
    ev.orderId        = seq;
    ev.price          = 10000;
    ev.quantity       = 10;
    ev.side           = Side::Bid;
    ev.eventType      = EventType::NewOrder;
    return ev;
}

TEST_CASE(ReorderBufferExactSpecSequence100To104) {
    // Spec example: 100 -> 101 -> 103 -> 104 -> 102
    // Expected delivery to OrderBook: 100, 101, 102, 103, 104 in exact order
    ReorderBuffer rb(16, 500'000'000ULL);
    std::vector<SeqNum> delivered;
    auto emit = [&](const MarketEvent& ev) { delivered.push_back(ev.sequenceNumber); };

    uint64_t t = 1'000'000ULL;
    EXPECT_TRUE(rb.onEvent(makeEv(100), t, emit));
    EXPECT_TRUE(rb.onEvent(makeEv(101), t + 100, emit));
    EXPECT_EQ(delivered.size(), 2ULL);

    EXPECT_TRUE(rb.onEvent(makeEv(103), t + 200, emit));
    EXPECT_EQ(static_cast<int>(rb.health()), static_cast<int>(FeedHealth::GapBuffering));
    EXPECT_EQ(rb.bufferedCount(), 1ULL);

    EXPECT_TRUE(rb.onEvent(makeEv(104), t + 300, emit));
    EXPECT_EQ(rb.bufferedCount(), 2ULL);
    EXPECT_EQ(delivered.size(), 2ULL); // 103 & 104 still buffered waiting for 102

    // Delayed 102 arrives -> drains 102, 103, 104 in strict order
    EXPECT_TRUE(rb.onEvent(makeEv(102), t + 400, emit));
    EXPECT_EQ(static_cast<int>(rb.health()), static_cast<int>(FeedHealth::Healthy));
    EXPECT_EQ(rb.bufferedCount(), 0ULL);
    EXPECT_EQ(rb.gapsDetected(), 1ULL);
    EXPECT_EQ(rb.gapsResolved(), 1ULL);
    EXPECT_EQ(delivered.size(), 5ULL);
    EXPECT_EQ(delivered[0], 100ULL);
    EXPECT_EQ(delivered[1], 101ULL);
    EXPECT_EQ(delivered[2], 102ULL);
    EXPECT_EQ(delivered[3], 103ULL);
    EXPECT_EQ(delivered[4], 104ULL);
}

TEST_CASE(ReorderBufferDuplicateSuppression) {
    ReorderBuffer rb(16, 500'000'000ULL);
    std::vector<SeqNum> delivered;
    auto emit = [&](const MarketEvent& ev) { delivered.push_back(ev.sequenceNumber); };

    EXPECT_TRUE(rb.onEvent(makeEv(1), 100, emit));
    EXPECT_TRUE(rb.onEvent(makeEv(1), 200, emit)); // duplicate already processed
    EXPECT_TRUE(rb.onEvent(makeEv(3), 300, emit)); // buffered
    EXPECT_TRUE(rb.onEvent(makeEv(3), 400, emit)); // duplicate while buffered
    EXPECT_TRUE(rb.onEvent(makeEv(2), 500, emit)); // resolves gap

    EXPECT_EQ(delivered.size(), 3ULL);
    EXPECT_EQ(rb.duplicateCount(), 2ULL);
    EXPECT_TRUE(rb.isValid());
}

TEST_CASE(ReorderBufferInvalidatesOnOverflowAndTimeout) {
    // Negative test 1: buffer limit exceeded -> InvalidBufferOverflow (no snapshot fallback)
    ReorderBuffer rbSmall(4, 500'000'000ULL);
    auto noop = [](const MarketEvent&) {};
    EXPECT_TRUE(rbSmall.onEvent(makeEv(1), 100, noop));
    EXPECT_FALSE(rbSmall.onEvent(makeEv(10), 200, noop)); // distance 8 >= capacity 4
    EXPECT_FALSE(rbSmall.isValid());
    EXPECT_EQ(static_cast<int>(rbSmall.health()), static_cast<int>(FeedHealth::InvalidBufferOverflow));

    // Negative test 2: gap timeout exceeded -> InvalidGapTimeout
    ReorderBuffer rbTimeout(16, 1'000'000ULL); // 1 ms timeout
    EXPECT_TRUE(rbTimeout.onEvent(makeEv(1), 1'000'000ULL, noop));
    EXPECT_TRUE(rbTimeout.onEvent(makeEv(3), 2'000'000ULL, noop));
    EXPECT_FALSE(rbTimeout.checkTimeout(4'000'000ULL)); // 2 ms elapsed > 1 ms
    EXPECT_FALSE(rbTimeout.isValid());
    EXPECT_EQ(static_cast<int>(rbTimeout.health()), static_cast<int>(FeedHealth::InvalidGapTimeout));

    // Negative test 3: SPSC queue overflow is distinct from network reordering
    ReorderBuffer rbQ(16, 500'000'000ULL);
    rbQ.markQueueOverflow();
    EXPECT_FALSE(rbQ.isValid());
    EXPECT_EQ(static_cast<int>(rbQ.health()), static_cast<int>(FeedHealth::InvalidQueueOverflow));
}

int main() {
    return trading::test::runAllTests();
}

