#include "test_framework.hpp"
#include "market_data/SequenceValidator.hpp"

using namespace trading::market_data;

TEST_CASE(InOrderSequenceValidation) {
    SequenceValidator sv;
    for (uint64_t i = 1; i <= 100; ++i) {
        auto r = sv.validate(i);
        EXPECT_EQ(static_cast<int>(r.status), static_cast<int>(SeqStatus::Ok));
    }
    EXPECT_EQ(sv.totalValid(), 100ULL);
    EXPECT_EQ(sv.gapCount(), 0ULL);
    EXPECT_EQ(sv.totalLostPackets(), 0ULL);
}

TEST_CASE(GapDuplicateOutOfOrderDetection) {
    SequenceValidator sv;
    EXPECT_EQ(static_cast<int>(sv.validate(1).status), static_cast<int>(SeqStatus::Ok));
    EXPECT_EQ(static_cast<int>(sv.validate(2).status), static_cast<int>(SeqStatus::Ok));

    // Gap: 3, 4, 5 missing -> received 6
    auto gap = sv.validate(6);
    EXPECT_EQ(static_cast<int>(gap.status), static_cast<int>(SeqStatus::Gap));
    EXPECT_EQ(gap.expected, 3ULL);
    EXPECT_EQ(gap.gapSize, 3ULL);
    EXPECT_EQ(sv.gapCount(), 1ULL);
    EXPECT_EQ(sv.totalLostPackets(), 3ULL);

    // Duplicate of highest seen (6)
    auto dup = sv.validate(6);
    EXPECT_EQ(static_cast<int>(dup.status), static_cast<int>(SeqStatus::Duplicate));
    EXPECT_EQ(sv.duplicateCount(), 1ULL);

    // Out-of-order late arrival (4)
    auto ooo = sv.validate(4);
    EXPECT_EQ(static_cast<int>(ooo.status), static_cast<int>(SeqStatus::OutOfOrder));
    EXPECT_EQ(sv.outOfOrderCount(), 1ULL);

    // Next valid (7)
    EXPECT_EQ(static_cast<int>(sv.validate(7).status), static_cast<int>(SeqStatus::Ok));
}

int main() {
    return trading::test::runAllTests();
}

