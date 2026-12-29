#pragma once

#include "common/Types.hpp"

#include <cstdint>

namespace trading::order_entry {

enum class Venue : uint8_t {
    NSE      = 0,
    NASDAQ   = 1,
    Coinbase = 2
};

inline const char* venueToString(Venue v) noexcept {
    switch (v) {
        case Venue::NSE:      return "NSE";
        case Venue::NASDAQ:   return "NASDAQ";
        case Venue::Coinbase: return "Coinbase";
        default:              return "Unknown";
    }
}

// Explicit 7-stage Order Lifecycle + rejection/failure outcomes.
// Distinguishes local TCP send() acceptance from OMS acknowledgement.
enum class OrderLifecycleState : uint8_t {
    Created           = 1,
    ValidatedLocal    = 2,
    Enqueued          = 3,
    Dequeued          = 4,
    SentToLocalTcp    = 5,
    ReceivedByOms     = 6,
    AcknowledgedByOms = 7,
    RejectedByOms     = 8,
    RejectedQueueFull = 9,
    SendFailed        = 10
};

struct alignas(CACHE_LINE_SIZE) OutboundOrder {
    OrderId             clientOrderId{0};
    TimestampNs         createdNs{0};
    TimestampNs         enqueuedNs{0};
    Price               price{0};
    SymbolId            symbolId{0};
    Quantity            quantity{0};
    Venue               venue{Venue::NSE};
    Side                side{Side::Bid};
    uint8_t             action{1}; // 1=New, 2=Cancel, 3=Modify
    OrderLifecycleState state{OrderLifecycleState::Created};
};

inline bool validateOutboundOrder(const OutboundOrder& o) noexcept {
    return o.clientOrderId > 0 && o.price > 0 && o.quantity > 0 &&
           (o.action >= 1 && o.action <= 3);
}

} // namespace trading::order_entry

