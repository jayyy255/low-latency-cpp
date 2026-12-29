#include "market_data/V2MarketHandler.hpp"
#include "monitoring/AsyncLogger.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>

namespace {
std::atomic<bool> g_stop{false};
void signalHandler(int) { g_stop.store(true, std::memory_order_relaxed); }
} // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);

    trading::market_data::V2MarketHandlerConfig cfg;
    cfg.idleTimeoutSec = 2;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--mcast-port" && i + 1 < argc) cfg.multicastPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (a == "--snap-port" && i + 1 < argc) cfg.snapshotPort = static_cast<uint16_t>(std::stoul(argv[++i]));
        else if (a == "--reorder-cap" && i + 1 < argc) cfg.reorderCapacity = std::stoull(argv[++i]);
        else if (a == "--idle-timeout" && i + 1 < argc) cfg.idleTimeoutSec = std::stoi(argv[++i]);
    }

    trading::monitoring::AsyncLogger logger("logs", "v2_market_handler", 8192);
    logger.start();

    trading::market_data::V2MarketHandler handler(cfg, &logger);
    if (!handler.start()) {
        std::cerr << "[v2_market_handler] Failed to start\n";
        logger.stop();
        return 1;
    }

    std::cout << "[v2_market_handler] Listening on multicast " << cfg.multicastGroup << ":" << cfg.multicastPort
              << " (1 SPSC -> RELIANCE, TATA, INFY, HDFC books with Atomic SeqLock + TCP Snapshot Recovery)\n"
              << std::flush;

    // Concurrent Reader thread continuously taking tear-free local copies via SeqLock
    std::atomic<bool> readerRun{true};
    std::atomic<uint64_t> totalLocalCopies{0};
    std::atomic<uint64_t> totalSeqLockRetries{0};
    std::atomic<uint64_t> tornReadsDetected{0};

    std::thread readerThread([&]() {
        trading::orderbook::BookLocalCopy local{};
        while (readerRun.load(std::memory_order_relaxed)) {
            for (trading::SymbolId s = 0; s < handler.stockCount(); ++s) {
                uint64_t retries = handler.readStockLocalCopy(s, local);
                totalLocalCopies.fetch_add(1, std::memory_order_relaxed);
                totalSeqLockRetries.fetch_add(retries, std::memory_order_relaxed);
                if (local.bookValid && local.bestBidPrice > 0 && local.bestAskPrice > 0) {
                    if (local.bestAskPrice - local.bestBidPrice != local.spread) {
                        tornReadsDetected.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            }
            std::this_thread::yield();
        }
    });

    while (!g_stop.load(std::memory_order_relaxed) && handler.isRunning()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    handler.stop();
    readerRun.store(false, std::memory_order_relaxed);
    readerThread.join();

    auto m = handler.snapshotMetrics();
    std::cout << "[v2_market_handler] rx=" << m.packetsReceived
              << " parsed=" << m.packetsParsed
              << " gaps=" << m.gapsDetected
              << " reorderResolved=" << m.gapsResolvedByReorder
              << " snapTriggered=" << m.snapshotRecoveriesTriggered
              << " snapCompleted=" << m.snapshotRecoveriesCompleted
              << " liveBufferedDuringSnap=" << m.liveEventsBufferedDuringRecovery
              << " liveReplayed=" << m.liveEventsReplayedAfterRecovery
              << " bookUpdates=" << m.bookUpdates
              << " e2e_p50=" << m.e2eLat.p50Ns << "ns\n";
    std::cout << "[v2_reader] localCopies=" << totalLocalCopies.load()
              << " seqLockRetries=" << totalSeqLockRetries.load()
              << " tornReads=" << tornReadsDetected.load() << "\n";

    for (trading::SymbolId s = 0; s < handler.stockCount(); ++s) {
        trading::orderbook::BookLocalCopy c{};
        handler.readStockLocalCopy(s, c);
        std::cout << "  [" << handler.stockName(s) << "] valid=" << (c.bookValid ? "YES" : "NO")
                  << " bestBid=" << c.bestBidPrice << " bestAsk=" << c.bestAskPrice
                  << " spread=" << c.spread << " lastSeq=" << c.lastSeq << "\n";
    }

    logger.stop();
    return tornReadsDetected.load() == 0 ? 0 : 1;
}

