#pragma once

#include "network/Protocol.hpp"

#include <atomic>
#include <cstdint>
#include <mutex>
#include <unordered_map>

namespace trading::exchange {

// Simulated exchange matching engine for TCP order requests.
class MatchingEngine {
public:
    MatchingEngine() = default;

    net::ExecutionReportPacket processOrder(const net::OrderRequestPacket& req);

    uint64_t processedOrders() const noexcept { return processedOrders_.load(std::memory_order_relaxed); }
    uint64_t filledOrders() const noexcept { return filledOrders_.load(std::memory_order_relaxed); }
    uint64_t rejectedOrders() const noexcept { return rejectedOrders_.load(std::memory_order_relaxed); }

private:
    struct LiveOrder {
        uint64_t exchangeOrderId{0};
        uint32_t symbolId{0};
        int64_t  price{0};
        uint32_t remainingQty{0};
        uint8_t  side{0};
    };

    std::mutex                             mutex_;
    std::unordered_map<uint64_t, LiveOrder> openOrders_;
    std::atomic<uint64_t>                  nextExchangeOrderId_{100000};
    std::atomic<uint64_t>                  processedOrders_{0};
    std::atomic<uint64_t>                  filledOrders_{0};
    std::atomic<uint64_t>                  rejectedOrders_{0};
};

} // namespace trading::exchange

