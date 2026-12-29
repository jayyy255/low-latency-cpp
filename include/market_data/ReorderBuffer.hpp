#pragma once

#include "common/Types.hpp"
#include "network/Protocol.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

namespace trading::market_data {

enum class FeedHealth : uint8_t {
    Healthy               = 0,
    GapBuffering          = 1,
    InvalidBufferOverflow = 2,
    InvalidGapTimeout     = 3,
    InvalidQueueOverflow  = 4
};

inline const char* feedHealthToString(FeedHealth h) noexcept {
    switch (h) {
        case FeedHealth::Healthy:               return "Healthy";
        case FeedHealth::GapBuffering:          return "GapBuffering";
        case FeedHealth::InvalidBufferOverflow: return "InvalidBufferOverflow";
        case FeedHealth::InvalidGapTimeout:     return "InvalidGapTimeout";
        case FeedHealth::InvalidQueueOverflow:  return "InvalidQueueOverflow";
        default:                                return "Unknown";
    }
}

// Bounded preallocated packet reorder buffer for Version 1 market-data consumers.
// - No dynamic allocation on the hot path.
// - Buffers out-of-order/future packets while waiting for a delayed sequence number.
// - Drains buffered packets in strict sequence order once the missing packet arrives.
// - Explicitly NO snapshot recovery: if buffer capacity or gap timeout is violated,
//   marks the feed/book invalid and reports a feed-integrity failure.
class ReorderBuffer {
public:
    using EmitCallback = std::function<void(const net::MarketEvent&)>;

    explicit ReorderBuffer(std::size_t maxBuffered = 256, uint64_t gapTimeoutNs = 500'000'000ULL);

    // Feed an incoming MarketEvent; invokes onInOrder for every event ready in strict sequence.
    // Returns true if the feed remains valid, false if feed integrity was violated.
    bool onEvent(const net::MarketEvent& ev, TimestampNs nowNs, const EmitCallback& onInOrder);

    // Periodic timeout check when waiting on a missing sequence number.
    bool checkTimeout(TimestampNs nowNs) noexcept;

    // Distinct from network reordering: called when upstream SPSC queue overflowed.
    void markQueueOverflow() noexcept;

    void reset(SeqNum nextExpected = 1) noexcept;

    bool       isValid() const noexcept { return health_ == FeedHealth::Healthy || health_ == FeedHealth::GapBuffering; }
    FeedHealth health() const noexcept { return health_; }
    SeqNum     expectedSeq() const noexcept { return expectedSeq_; }
    std::size_t bufferedCount() const noexcept { return bufferedCount_; }
    std::size_t peakBuffered() const noexcept { return peakBuffered_; }
    std::size_t capacity() const noexcept { return slots_.size(); }

    uint64_t deliveredCount() const noexcept { return deliveredCount_; }
    uint64_t duplicateCount() const noexcept { return duplicateCount_; }
    uint64_t outOfOrderCount() const noexcept { return outOfOrderCount_; }
    uint64_t gapsDetected() const noexcept { return gapsDetected_; }
    uint64_t gapsResolved() const noexcept { return gapsResolved_; }
    uint64_t staleDroppedCount() const noexcept { return staleDroppedCount_; }

private:
    struct Slot {
        bool             occupied{false};
        SeqNum           seq{0};
        net::MarketEvent event{};
    };

    std::vector<Slot> slots_;
    uint64_t          gapTimeoutNs_;
    bool              initialized_{false};
    SeqNum            expectedSeq_{1};
    SeqNum            highestSeen_{0};
    TimestampNs       gapStartNs_{0};
    std::size_t       bufferedCount_{0};
    std::size_t       peakBuffered_{0};
    FeedHealth        health_{FeedHealth::Healthy};

    uint64_t deliveredCount_{0};
    uint64_t duplicateCount_{0};
    uint64_t outOfOrderCount_{0};
    uint64_t gapsDetected_{0};
    uint64_t gapsResolved_{0};
    uint64_t staleDroppedCount_{0};
};

} // namespace trading::market_data

