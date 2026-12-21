#pragma once

#include <chrono>
#include <cstdint>
#include <cstddef>
#include <ctime>

namespace trading {

inline constexpr std::size_t CACHE_LINE_SIZE = 64;

using TimestampNs = uint64_t;
using SeqNum      = uint64_t;
using OrderId     = uint64_t;
using SymbolId    = uint32_t;
using Price       = int64_t;   // Fixed-point price in ticks (e.g., 1 tick = 0.01)
using Quantity    = uint32_t;

enum class Side : uint8_t {
    Bid = 0,
    Ask = 1
};

enum class EventType : uint8_t {
    NewOrder    = 1,
    ModifyOrder = 2,
    CancelOrder = 3,
    Trade       = 4,
    PriceUpdate = 5,
    Snapshot    = 6,
    Heartbeat   = 7
};

enum class OrderStatus : uint8_t {
    Accepted        = 1,
    Rejected        = 2,
    Filled          = 3,
    PartiallyFilled = 4,
    Cancelled       = 5
};

enum class ErrorCategory : uint8_t {
    None        = 0,
    Network     = 1,
    MarketData  = 2,
    OrderBook   = 3,
    Memory      = 4,
    Concurrency = 5,
    Performance = 6,
    System      = 7
};

inline const char* errorCategoryToString(ErrorCategory cat) noexcept {
    switch (cat) {
        case ErrorCategory::Network:     return "Network";
        case ErrorCategory::MarketData:  return "MarketData";
        case ErrorCategory::OrderBook:   return "OrderBook";
        case ErrorCategory::Memory:      return "Memory";
        case ErrorCategory::Concurrency: return "Concurrency";
        case ErrorCategory::Performance: return "Performance";
        case ErrorCategory::System:      return "System";
        default:                         return "None";
    }
}

inline TimestampNs nowMonotonicNs() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

inline TimestampNs nowWallClockNs() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

} // namespace trading

