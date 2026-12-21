#pragma once

#include "common/Types.hpp"
#include "monitoring/Metrics.hpp"

#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

namespace trading::bench {

struct BenchmarkResult {
    std::string               name;
    std::string               category;
    uint64_t                  iterations{0};
    double                    elapsedSec{0.0};
    double                    throughputOpsPerSec{0.0};
    monitoring::LatencyStats  latency{};
};

inline void printResult(const BenchmarkResult& r) {
    std::cout << std::fixed << std::setprecision(2)
              << "[BENCH] " << std::left << std::setw(34) << r.name
              << " | tput=" << std::right << std::setw(12) << (r.throughputOpsPerSec / 1e6) << " Mops/s"
              << " | p50=" << std::setw(7) << r.latency.p50Ns << " ns"
              << " | p95=" << std::setw(7) << r.latency.p95Ns << " ns"
              << " | p99=" << std::setw(7) << r.latency.p99Ns << " ns"
              << " | p99.9=" << std::setw(8) << r.latency.p999Ns << " ns"
              << " | jitter=" << std::setw(7) << r.latency.stddevNs << " ns\n";
}

inline bool writeBenchmarkJson(const std::string& path, const std::vector<BenchmarkResult>& results) {
    std::error_code ec;
    auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, ec);

    std::ofstream out(path);
    if (!out.is_open()) return false;

    out << std::fixed << std::setprecision(2);
    out << "{\n  \"benchmarks\": [\n";
    for (std::size_t i = 0; i < results.size(); ++i) {
        const auto& r = results[i];
        out << "    {\n"
            << "      \"name\": \"" << r.name << "\",\n"
            << "      \"category\": \"" << r.category << "\",\n"
            << "      \"iterations\": " << r.iterations << ",\n"
            << "      \"elapsed_sec\": " << r.elapsedSec << ",\n"
            << "      \"throughput_ops_per_sec\": " << r.throughputOpsPerSec << ",\n"
            << "      \"latency_ns\": {\n"
            << "        \"min\": " << r.latency.minNs << ",\n"
            << "        \"mean\": " << r.latency.meanNs << ",\n"
            << "        \"jitter_stddev\": " << r.latency.stddevNs << ",\n"
            << "        \"p50\": " << r.latency.p50Ns << ",\n"
            << "        \"p95\": " << r.latency.p95Ns << ",\n"
            << "        \"p99\": " << r.latency.p99Ns << ",\n"
            << "        \"p99_9\": " << r.latency.p999Ns << ",\n"
            << "        \"max\": " << r.latency.maxNs << "\n"
            << "      }\n"
            << "    }" << (i + 1 < results.size() ? "," : "") << "\n";
    }
    out << "  ]\n}\n";
    return true;
}

} // namespace trading::bench

