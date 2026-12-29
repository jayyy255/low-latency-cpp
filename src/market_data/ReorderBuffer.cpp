#include "market_data/ReorderBuffer.hpp"

#include <algorithm>

namespace trading::market_data {

ReorderBuffer::ReorderBuffer(std::size_t maxBuffered, uint64_t gapTimeoutNs)
    : slots_(std::max<std::size_t>(maxBuffered, 2)),
      gapTimeoutNs_(gapTimeoutNs) {}

void ReorderBuffer::reset(SeqNum nextExpected) noexcept {
    for (auto& s : slots_) {
        s.occupied = false;
        s.seq      = 0;
    }
    initialized_       = false;
    expectedSeq_       = nextExpected;
    highestSeen_       = 0;
    gapStartNs_        = 0;
    bufferedCount_     = 0;
    peakBuffered_      = 0;
    health_            = FeedHealth::Healthy;
    deliveredCount_    = 0;
    duplicateCount_    = 0;
    outOfOrderCount_   = 0;
    gapsDetected_      = 0;
    gapsResolved_      = 0;
    staleDroppedCount_ = 0;
}

void ReorderBuffer::markQueueOverflow() noexcept {
    health_ = FeedHealth::InvalidQueueOverflow;
}

bool ReorderBuffer::checkTimeout(TimestampNs nowNs) noexcept {
    if (!isValid()) return false;
    if (health_ == FeedHealth::GapBuffering && gapStartNs_ > 0 && gapTimeoutNs_ > 0) {
        if (nowNs > gapStartNs_ && (nowNs - gapStartNs_) > gapTimeoutNs_) {
            health_ = FeedHealth::InvalidGapTimeout;
            return false;
        }
    }
    return true;
}

bool ReorderBuffer::onEvent(const net::MarketEvent& ev, TimestampNs nowNs, const EmitCallback& onInOrder) {
    if (!isValid()) {
        return false;
    }

    const SeqNum seq = ev.sequenceNumber;

    // First packet initializes sequence baseline
    if (!initialized_) {
        initialized_ = true;
        expectedSeq_ = seq + 1;
        highestSeen_ = seq;
        ++deliveredCount_;
        if (onInOrder) onInOrder(ev);
        return true;
    }

    // Duplicate / stale packet already processed
    if (seq < expectedSeq_) {
        if (seq == highestSeen_ || seq == expectedSeq_ - 1) {
            ++duplicateCount_;
        } else {
            ++staleDroppedCount_;
            ++duplicateCount_;
        }
        return checkTimeout(nowNs);
    }

    // Exact expected sequence number -> deliver immediately and drain contiguous buffered events
    if (seq == expectedSeq_) {
        if (seq > highestSeen_) highestSeen_ = seq;
        ++expectedSeq_;
        ++deliveredCount_;
        if (onInOrder) onInOrder(ev);

        // Drain any buffered future events that are now contiguous
        while (bufferedCount_ > 0) {
            const std::size_t idx = static_cast<std::size_t>(expectedSeq_ % slots_.size());
            Slot& slot = slots_[idx];
            if (!slot.occupied || slot.seq != expectedSeq_) {
                break;
            }
            net::MarketEvent bufferedEv = slot.event;
            slot.occupied = false;
            slot.seq      = 0;
            --bufferedCount_;
            ++expectedSeq_;
            ++deliveredCount_;
            if (onInOrder) onInOrder(bufferedEv);
        }

        if (bufferedCount_ == 0 && health_ == FeedHealth::GapBuffering) {
            health_     = FeedHealth::Healthy;
            gapStartNs_ = 0;
            ++gapsResolved_;
        } else if (bufferedCount_ > 0) {
            // Still waiting on another gap; refresh timeout anchor
            gapStartNs_ = nowNs;
        }
        return true;
    }

    // Future packet (seq > expectedSeq_): gap detected, buffer within bounds
    const uint64_t distance = seq - expectedSeq_;
    if (distance >= slots_.size()) {
        health_ = FeedHealth::InvalidBufferOverflow;
        return false;
    }

    if (health_ == FeedHealth::Healthy) {
        health_     = FeedHealth::GapBuffering;
        gapStartNs_ = nowNs;
        ++gapsDetected_;
    } else if (!checkTimeout(nowNs)) {
        return false;
    }

    const std::size_t idx = static_cast<std::size_t>(seq % slots_.size());
    Slot& slot = slots_[idx];
    if (slot.occupied) {
        if (slot.seq == seq) {
            ++duplicateCount_;
            return true;
        }
        // Collision means buffer capacity exceeded
        health_ = FeedHealth::InvalidBufferOverflow;
        return false;
    }

    slot.occupied = true;
    slot.seq      = seq;
    slot.event    = ev;
    ++bufferedCount_;
    ++outOfOrderCount_;
    if (seq > highestSeen_) highestSeen_ = seq;
    if (bufferedCount_ > peakBuffered_) peakBuffered_ = bufferedCount_;

    return true;
}

} // namespace trading::market_data

