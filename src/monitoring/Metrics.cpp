#include "monitoring/Metrics.hpp"

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iomanip>

namespace trading::monitoring {

LatencyTracker::LatencyTracker(std::size_t maxSamples)
    : samples_(maxSamples, 0) {}

void LatencyTracker::reset() noexcept {
    writeIdx_.store(0, std::memory_order_relaxed);
}

LatencyStats LatencyTracker::computeStats() const {
    LatencyStats st{};
    const std::size_t total = writeIdx_.load(std::memory_order_relaxed);
    const std::size_t count = std::min(total, samples_.size());
    if (count == 0) return st;

    std::vector<uint64_t> sorted(samples_.begin(), samples_.begin() + static_cast<std::ptrdiff_t>(count));
    std::sort(sorted.begin(), sorted.end());

    double sum = 0.0;
    for (uint64_t v : sorted) {
        sum += static_cast<double>(v);
    }
    const double mean = sum / static_cast<double>(count);

    double varSum = 0.0;
    for (uint64_t v : sorted) {
        double d = static_cast<double>(v) - mean;
        varSum += d * d;
    }

    auto pct = [&](double p) -> double {
        double idx = p * static_cast<double>(count - 1);
        auto lo = static_cast<std::size_t>(std::floor(idx));
        auto hi = static_cast<std::size_t>(std::ceil(idx));
        double frac = idx - static_cast<double>(lo);
        return static_cast<double>(sorted[lo]) * (1.0 - frac) + static_cast<double>(sorted[hi]) * frac;
    };

    st.count    = count;
    st.minNs    = static_cast<double>(sorted.front());
    st.maxNs    = static_cast<double>(sorted.back());
    st.meanNs   = mean;
    st.stddevNs = std::sqrt(varSum / static_cast<double>(count));
    st.p50Ns    = pct(0.50);
    st.p95Ns    = pct(0.95);
    st.p99Ns    = pct(0.99);
    st.p999Ns   = pct(0.999);
    return st;
}

bool writeMetricsJson(const std::string& path,
                      const std::string& label,
                      const SystemMetricsSnapshot& snap) {
    std::error_code ec;
    auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) {
        std::filesystem::create_directories(parent, ec);
    }

    std::ofstream out(path);
    if (!out.is_open()) return false;

    out << std::fixed << std::setprecision(2);
    out << "{\n"
        << "  \"label\": \"" << label << "\",\n"
        << "  \"elapsed_seconds\": " << snap.elapsedSeconds << ",\n"
        << "  \"throughput_events_per_sec\": " << snap.throughputEventsPerSec << ",\n"
        << "  \"packets_received\": " << snap.packetsReceived << ",\n"
        << "  \"packets_parsed\": " << snap.packetsParsed << ",\n"
        << "  \"malformed_packets\": " << snap.malformedPackets << ",\n"
        << "  \"sequence_gaps\": " << snap.sequenceGaps << ",\n"
        << "  \"packets_lost\": " << snap.packetsLost << ",\n"
        << "  \"duplicate_packets\": " << snap.duplicatePackets << ",\n"
        << "  \"out_of_order_packets\": " << snap.outOfOrderPackets << ",\n"
        << "  \"queue_overflows\": " << snap.queueOverflows << ",\n"
        << "  \"peak_queue_util_pct\": " << snap.peakQueueUtilPct << ",\n"
        << "  \"orderbook_updates\": " << snap.orderBookUpdates << ",\n"
        << "  \"orderbook_errors\": " << snap.orderBookErrors << ",\n"
        << "  \"processing_latency_ns\": {\n"
        << "    \"count\": " << snap.processingLatency.count << ",\n"
        << "    \"min\": " << snap.processingLatency.minNs << ",\n"
        << "    \"mean\": " << snap.processingLatency.meanNs << ",\n"
        << "    \"jitter_stddev\": " << snap.processingLatency.stddevNs << ",\n"
        << "    \"p50\": " << snap.processingLatency.p50Ns << ",\n"
        << "    \"p95\": " << snap.processingLatency.p95Ns << ",\n"
        << "    \"p99\": " << snap.processingLatency.p99Ns << ",\n"
        << "    \"p99_9\": " << snap.processingLatency.p999Ns << ",\n"
        << "    \"max\": " << snap.processingLatency.maxNs << "\n"
        << "  },\n"
        << "  \"end_to_end_latency_ns\": {\n"
        << "    \"count\": " << snap.endToEndLatency.count << ",\n"
        << "    \"min\": " << snap.endToEndLatency.minNs << ",\n"
        << "    \"mean\": " << snap.endToEndLatency.meanNs << ",\n"
        << "    \"jitter_stddev\": " << snap.endToEndLatency.stddevNs << ",\n"
        << "    \"p50\": " << snap.endToEndLatency.p50Ns << ",\n"
        << "    \"p95\": " << snap.endToEndLatency.p95Ns << ",\n"
        << "    \"p99\": " << snap.endToEndLatency.p99Ns << ",\n"
        << "    \"p99_9\": " << snap.endToEndLatency.p999Ns << ",\n"
        << "    \"max\": " << snap.endToEndLatency.maxNs << "\n"
        << "  }\n"
        << "}\n";
    return true;
}

} // namespace trading::monitoring

