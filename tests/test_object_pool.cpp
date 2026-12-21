#include "test_framework.hpp"
#include "common/ObjectPool.hpp"

#include <vector>

using namespace trading;

struct DummyObj {
    uint64_t a{0};
    uint64_t b{0};
};

TEST_CASE(ObjectPoolAcquireReleaseAndExhaustion) {
    ObjectPool<DummyObj> pool(16);
    EXPECT_EQ(pool.capacity(), 16ULL);
    EXPECT_EQ(pool.inUse(), 0ULL);

    std::vector<DummyObj*> ptrs;
    for (int i = 0; i < 16; ++i) {
        DummyObj* p = pool.acquire();
        EXPECT_TRUE(p != nullptr);
        p->a = static_cast<uint64_t>(i);
        ptrs.push_back(p);
    }
    EXPECT_EQ(pool.inUse(), 16ULL);
    EXPECT_EQ(pool.available(), 0ULL);

    // Exhaustion
    EXPECT_TRUE(pool.acquire() == nullptr);
    EXPECT_EQ(pool.exhaustionCount(), 1ULL);

    // Release and re-acquire
    for (auto* p : ptrs) {
        pool.release(p);
    }
    EXPECT_EQ(pool.inUse(), 0ULL);
    DummyObj* reused = pool.acquire();
    EXPECT_TRUE(reused != nullptr);
    pool.release(reused);
}

int main() {
    return trading::test::runAllTests();
}

