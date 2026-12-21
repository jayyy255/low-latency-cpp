#include "test_framework.hpp"
#include "monitoring/AsyncLogger.hpp"

#include <filesystem>
#include <fstream>
#include <regex>
#include <string>

using namespace trading;
using namespace trading::monitoring;

TEST_CASE(AsyncLoggerWritesHourlyStructuredJson) {
    const std::string testLogDir = "/tmp/kotak_test_logs";
    std::filesystem::remove_all(testLogDir);

    AsyncLogger logger(testLogDir, "unit_test", 1024);
    logger.start();

    logger.logInfo("TestComp", "startup", "System initialized");
    logger.logError(ErrorCategory::Network, "TCPClient", "connect_fail", "Connection refused");
    logger.logWarn(ErrorCategory::MarketData, "FeedHandler", "sequence_gap", "Gap of 5", true, 5.0);
    logger.logError(ErrorCategory::OrderBook, "OrderBook", "invalid_qty", "Zero quantity");
    logger.logError(ErrorCategory::Memory, "ObjectPool", "pool_exhausted", "No free slots");
    logger.logError(ErrorCategory::Concurrency, "RingBuffer", "overflow", "Queue full", true, 100.0);
    logger.logWarn(ErrorCategory::Performance, "Engine", "latency_spike", "p99 > 500us", true, 750.5);
    logger.logError(ErrorCategory::System, "Supervisor", "config_error", "Missing key");

    logger.stop();

    EXPECT_EQ(logger.writtenCount(), 8ULL);
    EXPECT_EQ(logger.droppedCount(), 0ULL);

    std::string path = logger.currentLogFilePath();
    EXPECT_FALSE(path.empty());
    EXPECT_TRUE(std::filesystem::exists(path));

    // Verify hourly naming convention: unit_test_YYYYMMDD_HH.jsonl
    std::regex re(R"(unit_test_\d{8}_\d{2}\.jsonl$)");
    EXPECT_TRUE(std::regex_search(path, re));

    std::ifstream in(path);
    int lines = 0;
    std::string line;
    bool foundMetric = false;
    while (std::getline(in, line)) {
        EXPECT_TRUE(line.front() == '{' && line.back() == '}');
        if (line.find("\"metric_value\":750.5000") != std::string::npos) {
            foundMetric = true;
        }
        ++lines;
    }
    EXPECT_EQ(lines, 8);
    EXPECT_TRUE(foundMetric);

    std::filesystem::remove_all(testLogDir);
}

int main() {
    return trading::test::runAllTests();
}

