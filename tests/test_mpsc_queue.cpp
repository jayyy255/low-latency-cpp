#include "test_framework.hpp"
#include "concurrency/MPSCQueue.hpp"

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

using namespace trading::concurrency;

TEST_CASE(MPSCQueueBasicAndQueueFullDetection) {
    MPSCQueue<uint64_t> q(8);
    EXPECT_EQ(q.capacity(), 8ULL);

    for (uint64_t i = 1; i <= 8; ++i) {
        EXPECT_TRUE(q.tryPush(i));
    }
    // Queue full -> explicit false + overflow counter incremented (no silent loss)
    EXPECT_FALSE(q.tryPush(99));
    EXPECT_EQ(q.overflowCount(), 1ULL);

    uint64_t out = 0;
    for (uint64_t i = 1; i <= 8; ++i) {
        EXPECT_TRUE(q.tryPop(out));
        EXPECT_EQ(out, i);
    }
    EXPECT_FALSE(q.tryPop(out));
}

TEST_CASE(MPSCQueueThreeProducersOneConsumerStress) {
    constexpr int NUM_PRODUCERS = 3;
    constexpr uint64_t PER_PRODUCER = 50000;
    constexpr uint64_t TOTAL = NUM_PRODUCERS * PER_PRODUCER;

    MPSCQueue<uint64_t> q(4096);
    std::vector<uint8_t> seen(TOTAL, 0);
    std::atomic<uint64_t> consumed{0};
    std::atomic<bool> duplicateFound{false};

    std::thread consumer([&]() {
        uint64_t v = 0;
        while (consumed.load(std::memory_order_relaxed) < TOTAL) {
            if (q.tryPop(v)) {
                if (v >= TOTAL || seen[v] != 0) {
                    duplicateFound.store(true, std::memory_order_relaxed);
                } else {
                    seen[v] = 1;
                }
                consumed.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    std::vector<std::thread> producers;
    for (int p = 0; p < NUM_PRODUCERS; ++p) {
        producers.emplace_back([&, p]() {
            const uint64_t base = static_cast<uint64_t>(p) * PER_PRODUCER;
            for (uint64_t i = 0; i < PER_PRODUCER; ++i) {
                while (!q.tryPush(base + i)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : producers) t.join();
    consumer.join();

    EXPECT_FALSE(duplicateFound.load());
    EXPECT_EQ(consumed.load(), TOTAL);
    for (uint64_t i = 0; i < TOTAL; ++i) {
        if (seen[i] != 1) {
            EXPECT_EQ(seen[i], 1);
            break;
        }
    }
}

int main() {
    return trading::test::runAllTests();
}

