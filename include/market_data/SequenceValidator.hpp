#pragma once

#include "common/Types.hpp"

#include <cstdint>

namespace trading::market_data {

enum class SeqStatus : uint8_t {
    Ok         = 0,
    Gap        = 1,
    Duplicate  = 2,
    OutOfOrder = 3
};

struct SeqValidationResult {
    SeqStatus status{SeqStatus::Ok};
    SeqNum    expected{0};
    SeqNum    received{0};
    uint64_t  gapSize{0};
};

class SequenceValidator {
public:
    SequenceValidator() = default;

    SeqValidationResult validate(SeqNum seq) noexcept;
    void reset(SeqNum nextExpected = 1) noexcept;

    SeqNum   expectedSeq() const noexcept { return expectedSeq_; }
    uint64_t totalValid() const noexcept { return totalValid_; }
    uint64_t gapCount() const noexcept { return gapCount_; }
    uint64_t totalLostPackets() const noexcept { return totalLostPackets_; }
    uint64_t duplicateCount() const noexcept { return duplicateCount_; }
    uint64_t outOfOrderCount() const noexcept { return outOfOrderCount_; }

private:
    bool     initialized_{false};
    SeqNum   expectedSeq_{1};
    SeqNum   highestSeen_{0};
    uint64_t totalValid_{0};
    uint64_t gapCount_{0};
    uint64_t totalLostPackets_{0};
    uint64_t duplicateCount_{0};
    uint64_t outOfOrderCount_{0};
};

} // namespace trading::market_data

