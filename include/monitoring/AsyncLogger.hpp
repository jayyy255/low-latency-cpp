#pragma once

#include "common/Types.hpp"
#include "concurrency/RingBuffer.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>

namespace trading::monitoring {

enum class LogLevel : uint8_t {
    DEBUG = 0,
    INFO  = 1,
    WARN  = 2,
    ERROR = 3,
    FATAL = 4
};

inline const char* logLevelToString(LogLevel level) noexcept {
    switch (level) {
        case LogLevel::DEBUG: return "DEBUG";
        case LogLevel::INFO:  return "INFO";
        case LogLevel::WARN:  return "WARN";
        case LogLevel::ERROR: return "ERROR";
        case LogLevel::FATAL: return "FATAL";
        default:              return "INFO";
    }
}

// Fixed-size POD log record so hot-path threads enqueue without heap allocations.
struct alignas(CACHE_LINE_SIZE) LogRecord {
    uint64_t      wallClockNs{0};
    LogLevel      level{LogLevel::INFO};
    ErrorCategory category{ErrorCategory::None};
    double        metricValue{0.0};
    bool          hasMetric{false};
    char          component[24]{};
    char          event[32]{};
    char          message[160]{};
};

// Asynchronous structured JSONL logger with automatic hourly file rotation.
// File naming convention: <logDir>/<prefix>_YYYYMMDD_HH.jsonl
class AsyncLogger {
public:
    AsyncLogger(const std::string& logDir,
                const std::string& filePrefix = "trading",
                std::size_t queueCapacity = 16384,
                int cpuId = -1);
    ~AsyncLogger();

    AsyncLogger(const AsyncLogger&) = delete;
    AsyncLogger& operator=(const AsyncLogger&) = delete;

    void start();
    void stop();
    void setMinLevel(LogLevel lvl) noexcept { minLevel_.store(lvl, std::memory_order_relaxed); }

    bool log(LogLevel level,
             ErrorCategory category,
             const char* component,
             const char* event,
             const char* message,
             bool hasMetric = false,
             double metricValue = 0.0) noexcept;

    bool logInfo(const char* component, const char* event, const char* message) noexcept {
        return log(LogLevel::INFO, ErrorCategory::None, component, event, message);
    }

    bool logError(ErrorCategory category, const char* component, const char* event, const char* message,
                  bool hasMetric = false, double metricValue = 0.0) noexcept {
        return log(LogLevel::ERROR, category, component, event, message, hasMetric, metricValue);
    }

    bool logWarn(ErrorCategory category, const char* component, const char* event, const char* message,
                 bool hasMetric = false, double metricValue = 0.0) noexcept {
        return log(LogLevel::WARN, category, component, event, message, hasMetric, metricValue);
    }

    uint64_t writtenCount() const noexcept { return writtenCount_.load(std::memory_order_relaxed); }
    uint64_t droppedCount() const noexcept { return droppedCount_.load(std::memory_order_relaxed); }
    std::string currentLogFilePath() const;

private:
    void workerLoop();
    void writeRecord(const LogRecord& rec);
    void ensureHourlyFileOpen(uint64_t wallClockNs);
    static std::string escapeJson(const char* str);

    std::string logDir_;
    std::string filePrefix_;
    int         cpuId_;

    concurrency::SPSCRingBuffer<LogRecord> queue_;
    std::atomic_flag producerSpin_ = ATOMIC_FLAG_INIT; // Lightweight spinlock for multi-producer safety

    std::atomic<bool>     running_{false};
    std::atomic<LogLevel> minLevel_{LogLevel::INFO};
    std::atomic<uint64_t> writtenCount_{0};
    std::atomic<uint64_t> droppedCount_{0};

    std::thread worker_;
    std::string currentHourKey_;
    std::string currentFilePath_;
    FILE*       file_{nullptr};
};

} // namespace trading::monitoring

