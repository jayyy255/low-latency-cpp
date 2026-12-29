#include "market_data/FeedHandler.hpp"

#include <cstdio>

namespace trading::market_data {

FeedHandler::FeedHandler(concurrency::SPSCRingBuffer<net::MarketEvent>& outRing,
                         monitoring::AsyncLogger* logger)
    : outRing_(outRing), logger_(logger) {}

bool FeedHandler::initMulticast(const std::string& group,
                                uint16_t port,
                                const std::string& iface,
                                int recvBufBytes) {
    bool ok = receiver_.join(group, port, iface, recvBufBytes, false);
    if (ok) {
        receiver_.setTimeoutMs(100);
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Joined multicast %s:%u on %s", group.c_str(), port, iface.c_str());
            logger_->logInfo("FeedHandler", "multicast_join", msg);
        }
    } else if (logger_) {
        char msg[160];
        std::snprintf(msg, sizeof(msg), "Failed to join multicast %s:%u on %s", group.c_str(), port, iface.c_str());
        logger_->logError(ErrorCategory::Network, "FeedHandler", "multicast_join_failed", msg);
    }
    return ok;
}

bool FeedHandler::processRawPacket(const uint8_t* data, std::size_t len, TimestampNs recvTsNs) noexcept {
    packetsReceived_.fetch_add(1, std::memory_order_relaxed);

    net::MarketEvent ev{};
    const ParseError err = PacketParser::parseMarketData(data, len, ev, recvTsNs);
    if (err != ParseError::None) {
        malformedPackets_.fetch_add(1, std::memory_order_relaxed);
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Malformed packet: %s (len=%zu)", parseErrorToString(err), len);
            logger_->logError(ErrorCategory::MarketData, "FeedHandler", "malformed_packet", msg);
        }
        return false;
    }

    packetsParsed_.fetch_add(1, std::memory_order_relaxed);

    const SeqValidationResult seqRes = seqValidator_.validate(ev.sequenceNumber);
    if (seqRes.status == SeqStatus::Gap) {
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Sequence gap detected: expected=%llu received=%llu lost=%llu",
                          static_cast<unsigned long long>(seqRes.expected),
                          static_cast<unsigned long long>(seqRes.received),
                          static_cast<unsigned long long>(seqRes.gapSize));
            logger_->logWarn(ErrorCategory::MarketData, "FeedHandler", "sequence_gap", msg,
                             true, static_cast<double>(seqRes.gapSize));
        }
    } else if (seqRes.status == SeqStatus::Duplicate) {
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Duplicate sequence number: %llu",
                          static_cast<unsigned long long>(seqRes.received));
            logger_->logWarn(ErrorCategory::MarketData, "FeedHandler", "duplicate_packet", msg);
        }
        return false;
    } else if (seqRes.status == SeqStatus::OutOfOrder) {
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "Out-of-order sequence number: expected=%llu received=%llu",
                          static_cast<unsigned long long>(seqRes.expected),
                          static_cast<unsigned long long>(seqRes.received));
            logger_->logWarn(ErrorCategory::MarketData, "FeedHandler", "out_of_order_packet", msg);
        }
    }

    if (!outRing_.tryPush(ev)) {
        droppedQueueFull_.fetch_add(1, std::memory_order_relaxed);
        if (logger_) {
            logger_->logError(ErrorCategory::Concurrency, "FeedHandler", "ring_buffer_overflow",
                              "SPSC ring buffer full; dropped market data event",
                              true, outRing_.utilizationPct());
        }
        return false;
    }

    pushedEvents_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void FeedHandler::run(std::atomic<bool>& runningFlag, uint64_t maxEvents) {
    alignas(CACHE_LINE_SIZE) uint8_t rxBuf[2048];
    uint64_t processed = 0;

    while (runningFlag.load(std::memory_order_relaxed)) {
        ssize_t n = receiver_.receive(std::span<uint8_t>(rxBuf));
        if (n > 0) {
            const TimestampNs ts = nowMonotonicNs();
            processRawPacket(rxBuf, static_cast<std::size_t>(n), ts);
            ++processed;
            if (maxEvents > 0 && processed >= maxEvents) {
                break;
            }
        } else if (n < 0) {
            if (logger_) {
                logger_->logError(ErrorCategory::Network, "FeedHandler", "udp_recv_error",
                                  "Multicast socket recvfrom returned error");
            }
        }
    }
}

} // namespace trading::market_data

