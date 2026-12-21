#pragma once

#include "common/Types.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace trading::monitoring {

struct LatencyStats {
    uint64_t count{0};
    double   minNs{0.0};
    double   maxNs{0.0};
    double   meanNs{0.0};
    double   stddevNs{0.0}; // Jitter
    double   p50Ns{0.0};
    double   p95Ns{0.0};
    double   p99Ns{0.0};
    double   p999Ns{0.0};
};

// Preallocated latency sample collector (zero allocation on record()).
class LatencyTracker {
public:
    explicit LatencyTracker(std::size_t maxSamples = 1'000'000);

    void record(uint64_t latencyNs) noexcept {
        const std::size_t idx = writeIdx_.fetch_add(1, std::memory_order_relaxed);
        if (idx < samples_.size()) {
            samples_[idx] = latencyNs;
        } else if (!samples_.empty()) {
            // Circular overwrite after cap is reached
            samples_[idx % samples_.size()] = latencyNs;
        }
    }

    void reset() noexcept;
    LatencyStats computeStats() const;
    uint64_t totalRecorded() const noexcept { return writeIdx_.load(std::memory_order_relaxed); }

private:
    std::vector<uint64_t>    samples_;
    std::atomic<std::size_t> writeIdx_{0};
};

struct SystemMetricsSnapshot {
    uint64_t packetsReceived{0};
    uint64_t packetsParsed{0};
    uint64_t malformedPackets{0};
    uint64_t sequenceGaps{0};
    uint64_t packetsLost{0};
    uint64_t duplicatePackets{0};
    uint64_t outOfOrderPackets{0};
    uint64_t queueOverflows{0};
    uint64_t orderBookUpdates{0};
    uint64_t orderBookErrors{0};
    double   peakQueueUtilPct{0.0};
    double   throughputEventsPerSec{0.0};
    double   elapsedSeconds{0.0};
    LatencyStats processingLatency{};
    LatencyStats endToEndLatency{};
};

// Export metrics snapshot to JSON file for Python analytics.
bool writeMetricsJson(const std::string& path,
                      const std::string& label,
                      const SystemMetricsSnapshot& snap);

} // namespace trading::monitoring

