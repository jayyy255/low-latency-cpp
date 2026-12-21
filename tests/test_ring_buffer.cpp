#include "test_framework.hpp"
#include "concurrency/RingBuffer.hpp"

#include <atomic>
#include <cstdint>
#include <thread>

using namespace trading::concurrency;

TEST_CASE(RingBufferBasicFifoAndOverflow) {
    SPSCRingBuffer<uint64_t> rb(8); // capacity() == 7
    EXPECT_EQ(rb.capacity(), 7ULL);

    for (uint64_t i = 1; i <= 7; ++i) {
        EXPECT_TRUE(rb.tryPush(i));
    }
    // Queue is now full -> overflow must be detected
    EXPECT_FALSE(rb.tryPush(8));
    EXPECT_EQ(rb.overflowCount(), 1ULL);

    uint64_t v = 0;
    for (uint64_t i = 1; i <= 7; ++i) {
        EXPECT_TRUE(rb.tryPop(v));
        EXPECT_EQ(v, i);
    }
    EXPECT_FALSE(rb.tryPop(v));
}

TEST_CASE(RingBufferConcurrentStressTest) {
    constexpr uint64_t N = 500000;
    SPSCRingBuffer<uint64_t> rb(4096);
    std::atomic<bool> mismatch{false};
    uint64_t consumed = 0;

    std::thread producer([&]() {
        for (uint64_t i = 1; i <= N; ++i) {
            while (!rb.tryPush(i)) {
                std::this_thread::yield();
            }
        }
    });

    std::thread consumer([&]() {
        uint64_t expected = 1;
        uint64_t val = 0;
        while (expected <= N) {
            if (rb.tryPop(val)) {
                if (val != expected) {
                    mismatch.store(true, std::memory_order_relaxed);
                }
                ++expected;
                ++consumed;
            }
        }
    });

    producer.join();
    consumer.join();

    EXPECT_FALSE(mismatch.load());
    EXPECT_EQ(consumed, N);
}

int main() {
    return trading::test::runAllTests();
}

