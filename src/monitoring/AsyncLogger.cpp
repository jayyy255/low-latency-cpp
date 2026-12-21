#include "monitoring/AsyncLogger.hpp"
#include "concurrency/ThreadManager.hpp"

#include <chrono>
#include <cstdio>
#include <ctime>
#include <filesystem>

namespace trading::monitoring {

AsyncLogger::AsyncLogger(const std::string& logDir,
                         const std::string& filePrefix,
                         std::size_t queueCapacity,
                         int cpuId)
    : logDir_(logDir),
      filePrefix_(filePrefix),
      cpuId_(cpuId),
      queue_(queueCapacity) {
    std::error_code ec;
    std::filesystem::create_directories(logDir_, ec);
}

AsyncLogger::~AsyncLogger() {
    stop();
}

void AsyncLogger::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) return;

    worker_ = std::thread([this]() {
        concurrency::ThreadManager::setCurrentThreadName("async_logger");
        if (cpuId_ >= 0) {
            concurrency::ThreadManager::pinCurrentThreadToCpu(cpuId_);
        }
        workerLoop();
    });
}

void AsyncLogger::stop() {
    bool expected = true;
    if (running_.compare_exchange_strong(expected, false)) {
        if (worker_.joinable()) {
            worker_.join();
        }
    }
    if (file_) {
        std::fflush(file_);
        std::fclose(file_);
        file_ = nullptr;
    }
}

bool AsyncLogger::log(LogLevel level,
                      ErrorCategory category,
                      const char* component,
                      const char* event,
                      const char* message,
                      bool hasMetric,
                      double metricValue) noexcept {
    if (static_cast<uint8_t>(level) < static_cast<uint8_t>(minLevel_.load(std::memory_order_relaxed))) {
        return true;
    }

    LogRecord rec{};
    rec.wallClockNs = nowWallClockNs();
    rec.level       = level;
    rec.category    = category;
    rec.hasMetric   = hasMetric;
    rec.metricValue = metricValue;

    if (component) {
        std::strncpy(rec.component, component, sizeof(rec.component) - 1);
    }
    if (event) {
        std::strncpy(rec.event, event, sizeof(rec.event) - 1);
    }
    if (message) {
        std::strncpy(rec.message, message, sizeof(rec.message) - 1);
    }

    while (producerSpin_.test_and_set(std::memory_order_acquire)) {
        // Brief spin for multi-thread logger producers
    }
    const bool pushed = queue_.tryPush(rec);
    producerSpin_.clear(std::memory_order_release);

    if (!pushed) {
        droppedCount_.fetch_add(1, std::memory_order_relaxed);
    }
    return pushed;
}

std::string AsyncLogger::escapeJson(const char* str) {
    std::string out;
    out.reserve(64);
    for (const char* p = str; p && *p; ++p) {
        switch (*p) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:   out += *p; break;
        }
    }
    return out;
}

void AsyncLogger::ensureHourlyFileOpen(uint64_t wallClockNs) {
    const auto sec = static_cast<std::time_t>(wallClockNs / 1'000'000'000ULL);
    struct tm tmBuf{};
    gmtime_r(&sec, &tmBuf);

    char hourKey[32];
    std::snprintf(hourKey, sizeof(hourKey), "%04d%02d%02d_%02d",
                  tmBuf.tm_year + 1900, tmBuf.tm_mon + 1, tmBuf.tm_mday, tmBuf.tm_hour);

    if (file_ && currentHourKey_ == hourKey) {
        return;
    }

    if (file_) {
        std::fflush(file_);
        std::fclose(file_);
        file_ = nullptr;
    }

    currentHourKey_ = hourKey;
    currentFilePath_ = logDir_ + "/" + filePrefix_ + "_" + currentHourKey_ + ".jsonl";
    file_ = std::fopen(currentFilePath_.c_str(), "a");
}

void AsyncLogger::writeRecord(const LogRecord& rec) {
    ensureHourlyFileOpen(rec.wallClockNs);
    if (!file_) return;

    const auto sec  = static_cast<std::time_t>(rec.wallClockNs / 1'000'000'000ULL);
    const auto nsec = static_cast<uint64_t>(rec.wallClockNs % 1'000'000'000ULL);
    struct tm tmBuf{};
    gmtime_r(&sec, &tmBuf);

    char isoBuf[96];
    std::snprintf(isoBuf, sizeof(isoBuf), "%04d-%02d-%02dT%02d:%02d:%02d.%06lluZ",
                  tmBuf.tm_year + 1900, tmBuf.tm_mon + 1, tmBuf.tm_mday,
                  tmBuf.tm_hour, tmBuf.tm_min, tmBuf.tm_sec,
                  static_cast<unsigned long long>(nsec / 1000ULL));

    std::string compEsc = escapeJson(rec.component);
    std::string evEsc   = escapeJson(rec.event);
    std::string msgEsc  = escapeJson(rec.message);

    if (rec.hasMetric) {
        std::fprintf(file_,
                     "{\"timestamp_iso\":\"%s\",\"timestamp_ns\":%llu,\"level\":\"%s\","
                     "\"category\":\"%s\",\"component\":\"%s\",\"event\":\"%s\","
                     "\"message\":\"%s\",\"metric_value\":%.4f}\n",
                     isoBuf,
                     static_cast<unsigned long long>(rec.wallClockNs),
                     logLevelToString(rec.level),
                     errorCategoryToString(rec.category),
                     compEsc.c_str(),
                     evEsc.c_str(),
                     msgEsc.c_str(),
                     rec.metricValue);
    } else {
        std::fprintf(file_,
                     "{\"timestamp_iso\":\"%s\",\"timestamp_ns\":%llu,\"level\":\"%s\","
                     "\"category\":\"%s\",\"component\":\"%s\",\"event\":\"%s\","
                     "\"message\":\"%s\"}\n",
                     isoBuf,
                     static_cast<unsigned long long>(rec.wallClockNs),
                     logLevelToString(rec.level),
                     errorCategoryToString(rec.category),
                     compEsc.c_str(),
                     evEsc.c_str(),
                     msgEsc.c_str());
    }

    writtenCount_.fetch_add(1, std::memory_order_relaxed);
}

void AsyncLogger::workerLoop() {
    LogRecord rec{};
    uint64_t batch = 0;

    while (running_.load(std::memory_order_relaxed) || !queue_.emptyApprox()) {
        if (queue_.tryPop(rec)) {
            writeRecord(rec);
            if (++batch >= 64 && file_) {
                std::fflush(file_);
                batch = 0;
            }
        } else {
            if (batch > 0 && file_) {
                std::fflush(file_);
                batch = 0;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    }

    while (queue_.tryPop(rec)) {
        writeRecord(rec);
    }
    if (file_) {
        std::fflush(file_);
    }
}

std::string AsyncLogger::currentLogFilePath() const {
    return currentFilePath_;
}

} // namespace trading::monitoring
