#include "order_entry/OrderSender.hpp"

#include <cstdio>
#include <thread>
#include <unordered_map>
#include <vector>

namespace trading::order_entry {

namespace {
struct InFlightOrder {
    TimestampNs createdNs{0};
    TimestampNs sentNs{0};
};
constexpr std::size_t MAX_IN_FLIGHT     = 256;
constexpr std::size_t MAX_DEQUEUE_BATCH = 64;
} // namespace

OrderSender::OrderSender(concurrency::MPSCQueue<OutboundOrder>& queue,
                         const std::string& omsHost,
                         uint16_t omsPort,
                         int maxReconnectAttempts,
                         int reconnectIntervalMs,
                         monitoring::AsyncLogger* logger)
    : queue_(queue),
      omsHost_(omsHost),
      omsPort_(omsPort),
      maxReconnectAttempts_(maxReconnectAttempts),
      reconnectIntervalMs_(reconnectIntervalMs),
      logger_(logger),
      enqueueToSendLat_(200000),
      sendToAckLat_(200000),
      e2eOrderLat_(200000) {}

bool OrderSender::connectInitial() {
    if (client_.connectTo(omsHost_, omsPort_)) {
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Connected to external OMS at %s:%u", omsHost_.c_str(), omsPort_);
            logger_->logInfo("OrderSender", "oms_connected", msg);
        }
        return true;
    }
    if (client_.reconnect(maxReconnectAttempts_, reconnectIntervalMs_)) {
        return true;
    }
    if (logger_) {
        logger_->logError(ErrorCategory::Network, "OrderSender", "oms_connect_failed",
                          "Failed to connect to external OMS TCP endpoint");
    }
    return false;
}

void OrderSender::disconnect() {
    client_.disconnect();
}

void OrderSender::run(std::atomic<bool>& producersDone, std::atomic<bool>& runningFlag) {
    if (client_.isConnected()) {
        client_.enableNonBlocking();
    }

    std::unordered_map<uint64_t, InFlightOrder> inFlight;
    inFlight.reserve(MAX_IN_FLIGHT * 2);

    std::vector<net::ExecutionReportPacket> reports;
    reports.reserve(MAX_IN_FLIGHT);

    auto handleDisconnect = [&](const char* reason) {
        if (!inFlight.empty()) {
            sendFailures_.fetch_add(inFlight.size(), std::memory_order_relaxed);
            inFlight.clear();
        }
        if (logger_) {
            logger_->logError(ErrorCategory::Network, "OrderSender", "tcp_disconnect", reason);
        }
        if (client_.reconnect(maxReconnectAttempts_, reconnectIntervalMs_)) {
            client_.enableNonBlocking();
        }
    };

    auto processReports = [&]() {
        if (reports.empty()) return;
        const TimestampNs ackNs = nowMonotonicNs();
        for (const auto& rep : reports) {
            auto it = inFlight.find(rep.clientOrderId);
            if (it != inFlight.end()) {
                if (ackNs >= it->second.sentNs) {
                    sendToAckLat_.record(ackNs - it->second.sentNs);
                }
                if (ackNs >= it->second.createdNs) {
                    e2eOrderLat_.record(ackNs - it->second.createdNs);
                }
                inFlight.erase(it);
            }
            auto st = static_cast<OrderStatus>(rep.status);
            if (st == OrderStatus::Rejected) {
                omsRejected_.fetch_add(1, std::memory_order_relaxed);
            } else {
                omsAcknowledged_.fetch_add(1, std::memory_order_relaxed);
            }
        }
        reports.clear();
    };

    OutboundOrder order{};

    while (runningFlag.load(std::memory_order_relaxed)) {
        if (!client_.isConnected()) {
            if (!client_.reconnect(maxReconnectAttempts_, reconnectIntervalMs_)) {
                if (producersDone.load(std::memory_order_acquire) && queue_.emptyApprox()) {
                    break;
                }
                std::this_thread::yield();
                continue;
            }
            client_.enableNonBlocking();
        }

        // 1. Batch dequeue from MPSCQueue up to pipeline window and serialize into non-blocking write buffer
        std::size_t batchCount = 0;
        while (batchCount < MAX_DEQUEUE_BATCH && inFlight.size() < MAX_IN_FLIGHT && queue_.tryPop(order)) {
            ++batchCount;
            dequeued_.fetch_add(1, std::memory_order_relaxed);

            net::OrderRequestPacket req{};
            req.clientOrderId     = order.clientOrderId;
            req.clientTimestampNs = order.createdNs;
            req.symbolId          = order.symbolId;
            req.price             = order.price;
            req.quantity          = order.quantity;
            req.side              = static_cast<uint8_t>(order.side);
            req.action            = order.action;
            req.reserved          = static_cast<uint16_t>(order.venue);

            client_.queueOrderFrame(req);

            const TimestampNs sentNs = nowMonotonicNs();
            sentToLocalTcp_.fetch_add(1, std::memory_order_relaxed);
            if (sentNs >= order.enqueuedNs) {
                enqueueToSendLat_.record(sentNs - order.enqueuedNs);
            }
            inFlight.emplace(order.clientOrderId, InFlightOrder{order.createdNs, sentNs});
        }

        // 2. Non-blocking batched flush to kernel TCP send buffer
        if (client_.hasPendingWrites()) {
            if (client_.flushWrites() < 0) {
                handleDisconnect("Non-blocking TCP write failed");
                continue;
            }
        }

        // 3. Non-blocking drain of any already-arrived OMS execution reports
        if (!inFlight.empty()) {
            int parsed = client_.drainExecutionReports(reports);
            if (parsed < 0) {
                handleDisconnect("Non-blocking TCP read failed");
                continue;
            }
            processReports();
        }

        // 4. Exit cleanly once all producers finished, MPSC drained, writes flushed, and all acks received
        if (producersDone.load(std::memory_order_acquire) &&
            queue_.emptyApprox() &&
            !client_.hasPendingWrites() &&
            inFlight.empty()) {
            break;
        }

        // 5. Non-blocking epoll_wait (EPOLLIN | optional EPOLLOUT)
        if (client_.hasPendingWrites() || !inFlight.empty()) {
            const bool canPipelineMore = !queue_.emptyApprox() && inFlight.size() < MAX_IN_FLIGHT && !client_.hasPendingWrites();
            const int  timeoutMs       = canPipelineMore ? 0 : 1;

            bool readable = false;
            bool writable = false;
            int nfds = client_.pollNonBlocking(timeoutMs, readable, writable);
            if (nfds < 0) {
                handleDisconnect("epoll reported socket error/hangup");
                continue;
            }
            if (writable && client_.hasPendingWrites()) {
                if (client_.flushWrites() < 0) {
                    handleDisconnect("Non-blocking TCP write failed after EPOLLOUT");
                    continue;
                }
            }
            if (readable) {
                int parsed = client_.drainExecutionReports(reports);
                if (parsed < 0) {
                    handleDisconnect("Non-blocking TCP read failed after EPOLLIN");
                    continue;
                }
                processReports();
            }
        } else {
            std::this_thread::yield();
        }
    }
}

OrderSenderMetrics OrderSender::snapshotMetrics() const {
    OrderSenderMetrics m{};
    m.dequeued         = dequeued_.load(std::memory_order_relaxed);
    m.sentToLocalTcp   = sentToLocalTcp_.load(std::memory_order_relaxed);
    m.omsAcknowledged  = omsAcknowledged_.load(std::memory_order_relaxed);
    m.omsRejected      = omsRejected_.load(std::memory_order_relaxed);
    m.sendFailures     = sendFailures_.load(std::memory_order_relaxed);
    m.reconnects       = client_.reconnectCount();
    m.enqueueToSendLat = enqueueToSendLat_.computeStats();
    m.sendToAckLat     = sendToAckLat_.computeStats();
    m.e2eOrderLat      = e2eOrderLat_.computeStats();
    return m;
}

} // namespace trading::order_entry

