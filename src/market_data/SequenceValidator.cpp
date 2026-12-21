#include "market_data/SequenceValidator.hpp"

namespace trading::market_data {

SeqValidationResult SequenceValidator::validate(SeqNum seq) noexcept {
    SeqValidationResult res{};
    res.received = seq;

    if (!initialized_) {
        initialized_ = true;
        expectedSeq_ = seq + 1;
        highestSeen_ = seq;
        ++totalValid_;
        res.status   = SeqStatus::Ok;
        res.expected = seq;
        return res;
    }

    res.expected = expectedSeq_;

    if (seq == expectedSeq_) {
        ++expectedSeq_;
        highestSeen_ = seq;
        ++totalValid_;
        res.status = SeqStatus::Ok;
    } else if (seq > expectedSeq_) {
        const uint64_t gap = seq - expectedSeq_;
        res.status  = SeqStatus::Gap;
        res.gapSize = gap;
        ++gapCount_;
        totalLostPackets_ += gap;
        highestSeen_ = seq;
        expectedSeq_ = seq + 1;
    } else if (seq == highestSeen_ || seq == expectedSeq_ - 1) {
        res.status = SeqStatus::Duplicate;
        ++duplicateCount_;
    } else {
        res.status = SeqStatus::OutOfOrder;
        ++outOfOrderCount_;
    }

    return res;
}

void SequenceValidator::reset(SeqNum nextExpected) noexcept {
    initialized_      = false;
    expectedSeq_      = nextExpected;
    highestSeen_      = 0;
    totalValid_       = 0;
    gapCount_         = 0;
    totalLostPackets_ = 0;
    duplicateCount_   = 0;
    outOfOrderCount_  = 0;
}

} // namespace trading::market_data

