#include "MatchingEngine.hpp"
#include "market_data/PacketParser.hpp"

namespace trading::exchange {

net::ExecutionReportPacket MatchingEngine::processOrder(const net::OrderRequestPacket& req) {
    processedOrders_.fetch_add(1, std::memory_order_relaxed);

    net::ExecutionReportPacket rep{};
    rep.clientOrderId       = req.clientOrderId;
    rep.clientTimestampNs   = req.clientTimestampNs;
    rep.exchangeTimestampNs = nowMonotonicNs();
    rep.symbolId            = req.symbolId;
    rep.side                = req.side;

    // Validate packet integrity
    net::OrderRequestPacket validated{};
    auto err = market_data::PacketParser::validateOrderRequest(
        reinterpret_cast<const uint8_t*>(&req), sizeof(req), validated);
    if (err != market_data::ParseError::None || req.price <= 0 || req.quantity == 0) {
        rep.status     = static_cast<uint8_t>(OrderStatus::Rejected);
        rep.rejectCode = (err != market_data::ParseError::None) ? static_cast<uint16_t>(err) : 100;
        rejectedOrders_.fetch_add(1, std::memory_order_relaxed);
        net::finalizeExecutionReportPacket(rep);
        return rep;
    }

    std::lock_guard<std::mutex> lock(mutex_);

    if (req.action == 1) { // New Order
        const uint64_t exchId = nextExchangeOrderId_.fetch_add(1, std::memory_order_relaxed);
        rep.exchangeOrderId = exchId;
        rep.execPrice       = req.price;

        // Deterministic simulated matching: even quantities fill immediately, odd partially fill or rest
        if (req.quantity <= 100) {
            rep.filledQuantity    = req.quantity;
            rep.remainingQuantity = 0;
            rep.status            = static_cast<uint8_t>(OrderStatus::Filled);
            filledOrders_.fetch_add(1, std::memory_order_relaxed);
        } else {
            uint32_t fill = req.quantity / 2;
            rep.filledQuantity    = fill;
            rep.remainingQuantity = req.quantity - fill;
            rep.status            = static_cast<uint8_t>(OrderStatus::PartiallyFilled);
            openOrders_[req.clientOrderId] = LiveOrder{exchId, req.symbolId, req.price, rep.remainingQuantity, req.side};
        }
    } else if (req.action == 2) { // Cancel
        auto it = openOrders_.find(req.clientOrderId);
        if (it != openOrders_.end()) {
            rep.exchangeOrderId   = it->second.exchangeOrderId;
            rep.execPrice         = it->second.price;
            rep.filledQuantity    = 0;
            rep.remainingQuantity = 0;
            rep.status            = static_cast<uint8_t>(OrderStatus::Cancelled);
            openOrders_.erase(it);
        } else {
            rep.status     = static_cast<uint8_t>(OrderStatus::Rejected);
            rep.rejectCode = 101; // Unknown order
            rejectedOrders_.fetch_add(1, std::memory_order_relaxed);
        }
    } else if (req.action == 3) { // Modify
        auto it = openOrders_.find(req.clientOrderId);
        if (it != openOrders_.end()) {
            it->second.price        = req.price;
            it->second.remainingQty = req.quantity;
            rep.exchangeOrderId     = it->second.exchangeOrderId;
            rep.execPrice           = req.price;
            rep.filledQuantity      = 0;
            rep.remainingQuantity   = req.quantity;
            rep.status              = static_cast<uint8_t>(OrderStatus::Accepted);
        } else {
            rep.status     = static_cast<uint8_t>(OrderStatus::Rejected);
            rep.rejectCode = 101;
            rejectedOrders_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    net::finalizeExecutionReportPacket(rep);
    return rep;
}

} // namespace trading::exchange

