#include "market_data/VenuePipeline.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <thread>

namespace trading::market_data {

VenuePipeline::VenuePipeline(const VenuePipelineConfig& cfg, monitoring::AsyncLogger* logger)
    : cfg_(cfg),
      logger_(logger),
      spsc_(cfg.spscCapacity),
      reorder_(cfg.reorderCapacity, cfg.gapTimeoutMs * 1'000'000ULL),
      book_(cfg.venueId, cfg.orderPoolCapacity, 1024),
      parseToQueueLat_(200000),
      queueToBookLat_(200000),
      e2eLat_(200000) {}

VenuePipeline::~VenuePipeline() {
    stop();
}

bool VenuePipeline::start() {
    if (running_.load(std::memory_order_relaxed)) return true;

    if (!receiver_.bindTo(cfg_.bindHost, cfg_.udpPort, cfg_.recvBufBytes, false)) {
        if (logger_) {
            char msg[160];
            std::snprintf(msg, sizeof(msg), "[%s] Failed to bind UDP %s:%u",
                          cfg_.venueName.c_str(), cfg_.bindHost.c_str(), cfg_.udpPort);
            logger_->logError(ErrorCategory::Network, cfg_.venueName.c_str(), "udp_bind_failed", msg);
        }
        return false;
    }
    receiver_.setTimeoutMs(50);

    running_.store(true, std::memory_order_release);
    producerDone_.store(false, std::memory_order_release);
    queueOverflowFlag_.store(false, std::memory_order_release);
    bookValid_.store(true, std::memory_order_release);
    lastActivityNs_.store(nowMonotonicNs(), std::memory_order_relaxed);

    threads_.spawn("rx_" + cfg_.venueName, cfg_.receiverCpu, [this]() { receiverLoop(); });
    threads_.spawn("cons_" + cfg_.venueName, cfg_.consumerCpu, [this]() { consumerLoop(); });

    if (logger_) {
        char msg[160];
        std::snprintf(msg, sizeof(msg), "[%s] Started UDP receiver on %s:%u",
                      cfg_.venueName.c_str(), cfg_.bindHost.c_str(), cfg_.udpPort);
        logger_->logInfo(cfg_.venueName.c_str(), "venue_started", msg);
    }
    return true;
}

void VenuePipeline::stop() {
    running_.store(false, std::memory_order_release);
    threads_.joinAll();
    receiver_.closeSocket();
}

void VenuePipeline::waitForIdleOrStop() {
    threads_.joinAll();
    receiver_.closeSocket();
}

void VenuePipeline::receiverLoop() {
    alignas(CACHE_LINE_SIZE) uint8_t rxBuf[2048];

    while (running_.load(std::memory_order_relaxed)) {
        ssize_t n = receiver_.receive(std::span<uint8_t>(rxBuf));
        if (n > 0) {
            const TimestampNs recvTs = nowMonotonicNs();
            lastActivityNs_.store(recvTs, std::memory_order_relaxed);
            packetsReceived_.fetch_add(1, std::memory_order_relaxed);

            net::MarketEvent ev{};
            ParseError err = PacketParser::parseMarketData(
                std::span<const uint8_t>(rxBuf, static_cast<std::size_t>(n)), ev, recvTs);
            if (err != ParseError::None) {
                malformedPackets_.fetch_add(1, std::memory_order_relaxed);
                if (logger_) {
                    char msg[160];
                    std::snprintf(msg, sizeof(msg), "[%s] Malformed packet: %s",
                                  cfg_.venueName.c_str(), parseErrorToString(err));
                    logger_->logError(ErrorCategory::MarketData, cfg_.venueName.c_str(), "malformed_packet", msg);
                }
                continue;
            }

            packetsParsed_.fetch_add(1, std::memory_order_relaxed);
            const TimestampNs pushTs = nowMonotonicNs();
            parseToQueueLat_.record(pushTs - recvTs);

            if (!spsc_.tryPush(ev)) {
                spscOverflows_.fetch_add(1, std::memory_order_relaxed);
                queueOverflowFlag_.store(true, std::memory_order_release);
                if (logger_) {
                    logger_->logError(ErrorCategory::Concurrency, cfg_.venueName.c_str(),
                                      "spsc_queue_overflow", "SPSC ring buffer overflow; feed invalidated");
                }
            }
        } else if (cfg_.idleTimeoutSec > 0 && packetsReceived_.load(std::memory_order_relaxed) > 0) {
            const uint64_t idleNs = nowMonotonicNs() - lastActivityNs_.load(std::memory_order_relaxed);
            if (idleNs > static_cast<uint64_t>(cfg_.idleTimeoutSec) * 1'000'000'000ULL) {
                running_.store(false, std::memory_order_release);
                break;
            }
        }
    }

    producerDone_.store(true, std::memory_order_release);
}

void VenuePipeline::consumerLoop() {
    net::MarketEvent ev{};
    auto applyFn = [this](const net::MarketEvent& orderedEv) {
        book_.applyEvent(orderedEv);
        const TimestampNs doneNs = nowMonotonicNs();
        if (doneNs >= orderedEv.receiveTimestampNs) {
            queueToBookLat_.record(doneNs - orderedEv.receiveTimestampNs);
        }
        if (orderedEv.exchangeTimestampNs > 0 && doneNs >= orderedEv.exchangeTimestampNs) {
            e2eLat_.record(doneNs - orderedEv.exchangeTimestampNs);
        }
    };

    while (true) {
        if (queueOverflowFlag_.load(std::memory_order_acquire)) {
            reorder_.markQueueOverflow();
            bookValid_.store(false, std::memory_order_release);
        }

        if (spsc_.tryPop(ev)) {
            const TimestampNs nowNs = nowMonotonicNs();
            if (!reorder_.onEvent(ev, nowNs, applyFn)) {
                bookValid_.store(false, std::memory_order_release);
                if (logger_) {
                    char msg[160];
                    std::snprintf(msg, sizeof(msg), "[%s] Feed integrity failure: %s (expected=%llu)",
                                  cfg_.venueName.c_str(),
                                  feedHealthToString(reorder_.health()),
                                  static_cast<unsigned long long>(reorder_.expectedSeq()));
                    logger_->logError(ErrorCategory::MarketData, cfg_.venueName.c_str(),
                                      "feed_integrity_failure", msg);
                }
            }
        } else {
            if (!reorder_.checkTimeout(nowMonotonicNs())) {
                bookValid_.store(false, std::memory_order_release);
            }
            if (producerDone_.load(std::memory_order_acquire) && spsc_.emptyApprox()) {
                break;
            }
            std::this_thread::yield();
        }
    }
}

VenueMetrics VenuePipeline::snapshotMetrics() const {
    VenueMetrics m{};
    m.venueName            = cfg_.venueName;
    m.bookValid            = bookValid_.load(std::memory_order_acquire) && reorder_.isValid();
    m.health               = reorder_.health();
    m.packetsReceived      = packetsReceived_.load(std::memory_order_relaxed);
    m.packetsParsed        = packetsParsed_.load(std::memory_order_relaxed);
    m.malformedPackets     = malformedPackets_.load(std::memory_order_relaxed);
    m.spscOverflows        = spscOverflows_.load(std::memory_order_relaxed);
    m.spscPeakUtilPct      = spsc_.peakUtilizationPct();
    m.eventsDeliveredToBook = reorder_.deliveredCount();
    m.duplicatesDropped    = reorder_.duplicateCount();
    m.outOfOrderBuffered   = reorder_.outOfOrderCount();
    m.gapsDetected         = reorder_.gapsDetected();
    m.gapsResolved         = reorder_.gapsResolved();
    m.peakReorderBuffered  = reorder_.peakBuffered();
    m.bookUpdates          = book_.updateCount();
    m.bookErrors           = book_.errorCount();
    if (auto bb = book_.bestBid()) m.bestBid = bb->price;
    if (auto ba = book_.bestAsk()) m.bestAsk = ba->price;
    m.spread               = book_.spread();
    m.parseToQueueLat      = parseToQueueLat_.computeStats();
    m.queueToBookLat       = queueToBookLat_.computeStats();
    m.e2eLat               = e2eLat_.computeStats();
    return m;
}

bool writeVenueMetricsJson(const std::string& path, const VenueMetrics& m) {
    std::error_code ec;
    auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, ec);

    std::ofstream out(path);
    if (!out.is_open()) return false;

    out << std::fixed << std::setprecision(2);
    out << "{\n"
        << "  \"venue\": \"" << m.venueName << "\",\n"
        << "  \"book_valid\": " << (m.bookValid ? "true" : "false") << ",\n"
        << "  \"feed_health\": \"" << feedHealthToString(m.health) << "\",\n"
        << "  \"packets_received\": " << m.packetsReceived << ",\n"
        << "  \"packets_parsed\": " << m.packetsParsed << ",\n"
        << "  \"malformed_packets\": " << m.malformedPackets << ",\n"
        << "  \"spsc_overflows\": " << m.spscOverflows << ",\n"
        << "  \"spsc_peak_util_pct\": " << m.spscPeakUtilPct << ",\n"
        << "  \"events_delivered_to_book\": " << m.eventsDeliveredToBook << ",\n"
        << "  \"duplicates_dropped\": " << m.duplicatesDropped << ",\n"
        << "  \"out_of_order_buffered\": " << m.outOfOrderBuffered << ",\n"
        << "  \"gaps_detected\": " << m.gapsDetected << ",\n"
        << "  \"gaps_resolved\": " << m.gapsResolved << ",\n"
        << "  \"peak_reorder_buffered\": " << m.peakReorderBuffered << ",\n"
        << "  \"book_updates\": " << m.bookUpdates << ",\n"
        << "  \"book_errors\": " << m.bookErrors << ",\n"
        << "  \"best_bid\": " << m.bestBid << ",\n"
        << "  \"best_ask\": " << m.bestAsk << ",\n"
        << "  \"spread\": " << m.spread << ",\n"
        << "  \"parse_to_queue_ns\": { \"p50\": " << m.parseToQueueLat.p50Ns
        << ", \"p99\": " << m.parseToQueueLat.p99Ns << ", \"p99_9\": " << m.parseToQueueLat.p999Ns << " },\n"
        << "  \"queue_to_book_ns\": { \"p50\": " << m.queueToBookLat.p50Ns
        << ", \"p99\": " << m.queueToBookLat.p99Ns << ", \"p99_9\": " << m.queueToBookLat.p999Ns << " },\n"
        << "  \"end_to_end_ns\": { \"p50\": " << m.e2eLat.p50Ns
        << ", \"p99\": " << m.e2eLat.p99Ns << ", \"p99_9\": " << m.e2eLat.p999Ns
        << ", \"max\": " << m.e2eLat.maxNs << " }\n"
        << "}\n";
    return true;
}

} // namespace trading::market_data

