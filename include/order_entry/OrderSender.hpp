#pragma once

#include "concurrency/MPSCQueue.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "monitoring/Metrics.hpp"
#include "network/TCPClient.hpp"
#include "order_entry/OrderEntryTypes.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace trading::order_entry {

struct OrderSenderMetrics {
    uint64_t dequeued{0};
    uint64_t sentToLocalTcp{0};
    uint64_t omsAcknowledged{0};
    uint64_t omsRejected{0};
    uint64_t sendFailures{0};
    uint64_t reconnects{0};
    monitoring::LatencyStats enqueueToSendLat{};
    monitoring::LatencyStats sendToAckLat{};
    monitoring::LatencyStats e2eOrderLat{};
};

// Single-consumer OrderSender:
// Dequeues OutboundOrder from the bounded MPSC queue, serializes into OrderRequestPacket,
// transmits over ONE persistent TCP connection to the external OMS endpoint, handles
// disconnects/reconnection, and distinguishes local TCP send() from OMS acknowledgement.
class OrderSender {
public:
    OrderSender(concurrency::MPSCQueue<OutboundOrder>& queue,
                const std::string& omsHost,
                uint16_t omsPort,
                int maxReconnectAttempts = 5,
                int reconnectIntervalMs = 100,
                monitoring::AsyncLogger* logger = nullptr);

    bool connectInitial();
    void run(std::atomic<bool>& producersDone, std::atomic<bool>& runningFlag);
    void disconnect();

    OrderSenderMetrics snapshotMetrics() const;

private:
    concurrency::MPSCQueue<OutboundOrder>& queue_;
    std::string                            omsHost_;
    uint16_t                               omsPort_;
    int                                    maxReconnectAttempts_;
    int                                    reconnectIntervalMs_;
    monitoring::AsyncLogger*               logger_;
    net::TCPClient                         client_;

    monitoring::LatencyTracker enqueueToSendLat_;
    monitoring::LatencyTracker sendToAckLat_;
    monitoring::LatencyTracker e2eOrderLat_;

    std::atomic<uint64_t> dequeued_{0};
    std::atomic<uint64_t> sentToLocalTcp_{0};
    std::atomic<uint64_t> omsAcknowledged_{0};
    std::atomic<uint64_t> omsRejected_{0};
    std::atomic<uint64_t> sendFailures_{0};
};

} // namespace trading::order_entry

