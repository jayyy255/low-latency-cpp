#include "common/Types.hpp"
#include "concurrency/MutexQueue.hpp"
#include "concurrency/RingBuffer.hpp"
#include "concurrency/ThreadManager.hpp"
#include "market_data/FeedHandler.hpp"
#include "market_data/PacketParser.hpp"
#include "monitoring/AsyncLogger.hpp"
#include "network/Protocol.hpp"
#include "orderbook/OrderBook.hpp"

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <linux/perf_event.h>
#include <string>
#include <sys/ioctl.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace trading;
using namespace trading::concurrency;
using namespace trading::market_data;
using namespace trading::monitoring;
using namespace trading::net;
using namespace trading::orderbook;

namespace {

long perfEventOpen(struct perf_event_attr* hwEvent, pid_t pid, int cpu, int groupFd, unsigned long flags) {
    return syscall(__NR_perf_event_open, hwEvent, pid, cpu, groupFd, flags);
}

struct PerfCounter {
    const char* name;
    uint32_t    type;
    uint64_t    config;
    int         fd{-1};
    uint64_t    value{0};
    bool        available{false};
};

class PerfSession {
public:
    PerfSession() {
        counters_ = {
            // Hardware PMU counters
            {"hw_cycles",       PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES},
            {"hw_instructions", PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS},
            {"hw_cache_refs",   PERF_TYPE_HARDWARE, PERF_COUNT_HW_CACHE_REFERENCES},
            {"hw_cache_misses", PERF_TYPE_HARDWARE, PERF_COUNT_HW_CACHE_MISSES},
            {"hw_branches",     PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_INSTRUCTIONS},
            {"hw_branch_miss",  PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_MISSES},
            // Software kernel counters
            {"sw_task_clock",   PERF_TYPE_SOFTWARE, PERF_COUNT_SW_TASK_CLOCK},
            {"sw_ctx_switches", PERF_TYPE_SOFTWARE, PERF_COUNT_SW_CONTEXT_SWITCHES},
            {"sw_cpu_migr",     PERF_TYPE_SOFTWARE, PERF_COUNT_SW_CPU_MIGRATIONS},
            {"sw_page_faults",  PERF_TYPE_SOFTWARE, PERF_COUNT_SW_PAGE_FAULTS},
        };

        for (auto& c : counters_) {
            struct perf_event_attr pe{};
            pe.type           = c.type;
            pe.size           = sizeof(struct perf_event_attr);
            pe.config         = c.config;
            pe.disabled       = 1;
            pe.exclude_kernel = 1; // Works with perf_event_paranoid <= 2
            pe.exclude_hv     = 1;
            pe.inherit        = 1; // Include child worker threads

            c.fd = static_cast<int>(perfEventOpen(&pe, 0, -1, -1, 0));
            if (c.fd >= 0) {
                c.available = true;
            }
        }
    }

    ~PerfSession() {
        for (auto& c : counters_) {
            if (c.fd >= 0) ::close(c.fd);
        }
    }

    void start() {
        getrusage(RUSAGE_SELF, &ruStart_);
        wallStartNs_ = nowMonotonicNs();
        for (auto& c : counters_) {
            if (c.fd >= 0) {
                ioctl(c.fd, PERF_EVENT_IOC_RESET, 0);
                ioctl(c.fd, PERF_EVENT_IOC_ENABLE, 0);
            }
        }
    }

    void stop() {
        for (auto& c : counters_) {
            if (c.fd >= 0) {
                ioctl(c.fd, PERF_EVENT_IOC_DISABLE, 0);
                ssize_t n = ::read(c.fd, &c.value, sizeof(c.value));
                if (n != sizeof(c.value)) c.value = 0;
            }
        }
        wallEndNs_ = nowMonotonicNs();
        getrusage(RUSAGE_SELF, &ruEnd_);
    }

    bool hasHardwareCounters() const { return counters_[0].available; }
    bool hasSoftwareCounters() const { return counters_[6].available; }

    uint64_t get(const std::string& name) const {
        for (const auto& c : counters_) {
            if (name == c.name) return c.value;
        }
        return 0;
    }

    double wallMs() const { return static_cast<double>(wallEndNs_ - wallStartNs_) / 1e6; }
    double userMs() const {
        double s = static_cast<double>(ruStart_.ru_utime.tv_sec) * 1e3 + static_cast<double>(ruStart_.ru_utime.tv_usec) / 1e3;
        double e = static_cast<double>(ruEnd_.ru_utime.tv_sec) * 1e3 + static_cast<double>(ruEnd_.ru_utime.tv_usec) / 1e3;
        return e - s;
    }
    double sysMs() const {
        double s = static_cast<double>(ruStart_.ru_stime.tv_sec) * 1e3 + static_cast<double>(ruStart_.ru_stime.tv_usec) / 1e3;
        double e = static_cast<double>(ruEnd_.ru_stime.tv_sec) * 1e3 + static_cast<double>(ruEnd_.ru_stime.tv_usec) / 1e3;
        return e - s;
    }
    long minorFaults() const { return ruEnd_.ru_minflt - ruStart_.ru_minflt; }
    long majorFaults() const { return ruEnd_.ru_majflt - ruStart_.ru_majflt; }
    long volCtxSwitches() const { return ruEnd_.ru_nvcsw - ruStart_.ru_nvcsw; }
    long involCtxSwitches() const { return ruEnd_.ru_nivcsw - ruStart_.ru_nivcsw; }
    long maxRssKb() const { return ruEnd_.ru_maxrss; }

private:
    std::vector<PerfCounter> counters_;
    struct rusage ruStart_{};
    struct rusage ruEnd_{};
    uint64_t wallStartNs_{0};
    uint64_t wallEndNs_{0};
};

struct ProfileRow {
    std::string name;
    uint64_t    ops{0};
    double      wallMs{0};
    double      userMs{0};
    double      sysMs{0};
    uint64_t    hwCycles{0};
    uint64_t    hwInstructions{0};
    uint64_t    hwCacheRefs{0};
    uint64_t    hwCacheMisses{0};
    uint64_t    hwBranches{0};
    uint64_t    hwBranchMisses{0};
    uint64_t    swTaskClockNs{0};
    uint64_t    swCtxSwitches{0};
    uint64_t    swCpuMigrations{0};
    uint64_t    swPageFaults{0};
    long        ruMinFlt{0};
    long        ruMajFlt{0};
    long        ruVolCsw{0};
    long        ruInvolCsw{0};
    long        maxRssKb{0};
    bool        hwAvail{false};
};

ProfileRow recordRow(const std::string& name, uint64_t ops, const PerfSession& ps) {
    ProfileRow r{};
    r.name            = name;
    r.ops             = ops;
    r.wallMs          = ps.wallMs();
    r.userMs          = ps.userMs();
    r.sysMs           = ps.sysMs();
    r.hwCycles        = ps.get("hw_cycles");
    r.hwInstructions  = ps.get("hw_instructions");
    r.hwCacheRefs     = ps.get("hw_cache_refs");
    r.hwCacheMisses   = ps.get("hw_cache_misses");
    r.hwBranches      = ps.get("hw_branches");
    r.hwBranchMisses  = ps.get("hw_branch_miss");
    r.swTaskClockNs   = ps.get("sw_task_clock");
    r.swCtxSwitches   = ps.get("sw_ctx_switches");
    r.swCpuMigrations = ps.get("sw_cpu_migr");
    r.swPageFaults    = ps.get("sw_page_faults");
    r.ruMinFlt        = ps.minorFaults();
    r.ruMajFlt        = ps.majorFaults();
    r.ruVolCsw        = ps.volCtxSwitches();
    r.ruInvolCsw      = ps.involCtxSwitches();
    r.maxRssKb        = ps.maxRssKb();
    r.hwAvail         = ps.hasHardwareCounters();
    return r;
}

std::vector<MarketEvent> buildOrderWorkload(uint64_t N) {
    std::vector<MarketEvent> events;
    events.reserve(N);
    uint64_t rng = 0x123456789ABCDEF0ULL;
    auto nextRand = [&]() -> uint64_t {
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return rng;
    };
    uint64_t nextId = 1;
    std::vector<uint64_t> active;
    active.reserve(2048);

    for (uint64_t i = 0; i < N; ++i) {
        MarketEvent ev{};
        ev.sequenceNumber = i + 1;
        uint64_t r = nextRand();
        ev.side = (r & 1U) ? Side::Bid : Side::Ask;
        int64_t offset = static_cast<int64_t>((r >> 8) % 60);
        ev.price = (ev.side == Side::Bid) ? (10000 - offset) : (10005 + offset);
        ev.quantity = 10 + static_cast<uint32_t>((r >> 16) % 200);
        uint64_t pick = (r >> 24) % 10;
        if (active.size() < 1024 && (pick < 5 || active.empty())) {
            ev.eventType = EventType::NewOrder;
            ev.orderId = nextId++;
            active.push_back(ev.orderId);
        } else if (pick < 8 && !active.empty()) {
            std::size_t idx = static_cast<std::size_t>((r >> 32) % active.size());
            ev.eventType = EventType::ModifyOrder;
            ev.orderId = active[idx];
        } else {
            std::size_t idx = static_cast<std::size_t>((r >> 32) % active.size());
            ev.eventType = EventType::CancelOrder;
            ev.orderId = active[idx];
            active[idx] = active.back();
            active.pop_back();
        }
        events.push_back(ev);
    }
    return events;
}

} // namespace

int main(int argc, char** argv) {
    std::string outPath = "results/perf_hw_sw_profile.json";
    uint64_t N = 250000;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--out" && i + 1 < argc) outPath = argv[++i];
        else if (a == "--iters" && i + 1 < argc) N = std::stoull(argv[++i]);
    }

    PerfSession probe;
    std::cout << "=== Linux perf_event_open Hardware & Software Profiler ===\n";
    std::cout << "Hardware PMU counters: " << (probe.hasHardwareCounters() ? "ENABLED" : "UNAVAILABLE (using getrusage)")
              << " | Software kernel counters: " << (probe.hasSoftwareCounters() ? "ENABLED" : "UNAVAILABLE") << "\n\n";

    std::vector<ProfileRow> rows;

    // 1. PacketParser
    {
        MarketDataPacket pkt{};
        pkt.sequenceNumber = 1; pkt.orderId = 42; pkt.symbolId = 1;
        pkt.price = 10050; pkt.quantity = 100; pkt.side = 0; pkt.eventType = 1;
        finalizeMarketDataPacket(pkt);
        MarketEvent ev{};
        volatile uint64_t sink = 0;

        PerfSession ps;
        ps.start();
        for (uint64_t i = 0; i < N; ++i) {
            auto err = PacketParser::parseMarketData(reinterpret_cast<const uint8_t*>(&pkt), sizeof(pkt), ev, i);
            sink += static_cast<uint64_t>(err == ParseError::None);
        }
        ps.stop();
        rows.push_back(recordRow("PacketParser (Binary+FNV1a)", N, ps));
    }

    auto orderWorkload = buildOrderWorkload(N);

    // 2. BaselineOrderBook (std::map + heap new/delete)
    {
        BaselineOrderBook book(0);
        PerfSession ps;
        ps.start();
        for (const auto& ev : orderWorkload) {
            book.applyEvent(ev);
        }
        ps.stop();
        rows.push_back(recordRow("OrderBook Baseline (std::map)", N, ps));
    }

    // 3. Optimized OrderBook (ObjectPool + FlatOrderIndex)
    {
        OrderBook book(0, 131072, 1024);
        PerfSession ps;
        ps.start();
        for (const auto& ev : orderWorkload) {
            book.applyEvent(ev);
        }
        ps.stop();
        rows.push_back(recordRow("OrderBook Optimized (Pool+Flat)", N, ps));
    }

    // 4. MutexQueue (2-thread producer-consumer)
    {
        MutexQueue<MarketEvent> q(65536);
        PerfSession ps;
        ps.start();
        std::thread prod([&]() {
            ThreadManager::pinCurrentThreadToCpu(0);
            for (uint64_t i = 1; i <= N; ++i) {
                MarketEvent ev{}; ev.sequenceNumber = i;
                while (!q.tryPush(ev)) {}
            }
        });
        std::thread cons([&]() {
            ThreadManager::pinCurrentThreadToCpu(1);
            MarketEvent ev{}; uint64_t c = 0;
            while (c < N) { if (q.tryPop(ev)) ++c; }
        });
        prod.join(); cons.join();
        ps.stop();
        rows.push_back(recordRow("MutexQueue (Baseline 2-Thread)", N, ps));
    }

    // 5. SPSCRingBuffer (2-thread lock-free)
    {
        SPSCRingBuffer<MarketEvent> q(65536);
        PerfSession ps;
        ps.start();
        std::thread prod([&]() {
            ThreadManager::pinCurrentThreadToCpu(0);
            for (uint64_t i = 1; i <= N; ++i) {
                MarketEvent ev{}; ev.sequenceNumber = i;
                while (!q.tryPush(ev)) {}
            }
        });
        std::thread cons([&]() {
            ThreadManager::pinCurrentThreadToCpu(1);
            MarketEvent ev{}; uint64_t c = 0;
            while (c < N) { if (q.tryPop(ev)) ++c; }
        });
        prod.join(); cons.join();
        ps.stop();
        rows.push_back(recordRow("SPSCRingBuffer (Lock-Free)", N, ps));
    }

    // 6. AsyncLogger (50k structured JSONL entries)
    {
        constexpr uint64_t LOG_N = 50000;
        const std::string tmpDir = "/tmp/kotak_perf_logs";
        std::filesystem::remove_all(tmpDir);
        AsyncLogger logger(tmpDir, "perf_test", 65536);
        logger.start();
        PerfSession ps;
        ps.start();
        for (uint64_t i = 0; i < LOG_N; ++i) {
            logger.logWarn(ErrorCategory::MarketData, "FeedHandler", "sequence_gap", "Gap detected", true, 1.0);
        }
        logger.stop();
        ps.stop();
        std::filesystem::remove_all(tmpDir);
        rows.push_back(recordRow("AsyncLogger (JSONL Disk I/O)", LOG_N, ps));
    }

    // Print Hardware Table
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "--- HARDWARE COUNTERS (CPU PMU) ---\n";
    std::cout << std::left << std::setw(32) << "Component"
              << std::right << std::setw(10) << "Cyc/Op"
              << std::setw(10) << "Inst/Op"
              << std::setw(8) << "IPC"
              << std::setw(13) << "CacheMisses"
              << std::setw(10) << "CacheM%"
              << std::setw(12) << "BranchMiss"
              << std::setw(10) << "BrMiss%" << "\n";
    for (const auto& r : rows) {
        double cycOp   = r.ops ? static_cast<double>(r.hwCycles) / r.ops : 0.0;
        double instOp  = r.ops ? static_cast<double>(r.hwInstructions) / r.ops : 0.0;
        double ipc     = r.hwCycles ? static_cast<double>(r.hwInstructions) / r.hwCycles : 0.0;
        double cmPct   = r.hwCacheRefs ? 100.0 * static_cast<double>(r.hwCacheMisses) / r.hwCacheRefs : 0.0;
        double bmPct   = r.hwBranches ? 100.0 * static_cast<double>(r.hwBranchMisses) / r.hwBranches : 0.0;
        std::cout << std::left << std::setw(32) << r.name
                  << std::right << std::setw(10) << cycOp
                  << std::setw(10) << instOp
                  << std::setw(8) << ipc
                  << std::setw(13) << r.hwCacheMisses
                  << std::setw(9) << cmPct << "%"
                  << std::setw(12) << r.hwBranchMisses
                  << std::setw(9) << bmPct << "%\n";
    }

    // Print Software Table
    std::cout << "\n--- SOFTWARE COUNTERS (OS / KERNEL / MEMORY) ---\n";
    std::cout << std::left << std::setw(32) << "Component"
              << std::right << std::setw(9) << "Wall(ms)"
              << std::setw(9) << "User(ms)"
              << std::setw(9) << "Sys(ms)"
              << std::setw(10) << "CtxSw"
              << std::setw(10) << "MinFlt"
              << std::setw(8) << "MajFlt"
              << std::setw(11) << "MaxRSS(KB)" << "\n";
    for (const auto& r : rows) {
        long ctx = r.ruVolCsw + r.ruInvolCsw;
        std::cout << std::left << std::setw(32) << r.name
                  << std::right << std::setw(9) << r.wallMs
                  << std::setw(9) << r.userMs
                  << std::setw(9) << r.sysMs
                  << std::setw(10) << ctx
                  << std::setw(10) << r.ruMinFlt
                  << std::setw(8) << r.ruMajFlt
                  << std::setw(11) << r.maxRssKb << "\n";
    }

    // Write JSON report
    std::error_code ec;
    auto parent = std::filesystem::path(outPath).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, ec);
    std::ofstream out(outPath);
    if (out.is_open()) {
        out << std::fixed << std::setprecision(2);
        out << "{\n  \"profiles\": [\n";
        for (std::size_t i = 0; i < rows.size(); ++i) {
            const auto& r = rows[i];
            double ipc   = r.hwCycles ? static_cast<double>(r.hwInstructions) / r.hwCycles : 0.0;
            double cmPct = r.hwCacheRefs ? 100.0 * static_cast<double>(r.hwCacheMisses) / r.hwCacheRefs : 0.0;
            double bmPct = r.hwBranches ? 100.0 * static_cast<double>(r.hwBranchMisses) / r.hwBranches : 0.0;
            out << "    {\n"
                << "      \"name\": \"" << r.name << "\",\n"
                << "      \"ops\": " << r.ops << ",\n"
                << "      \"hardware\": {\n"
                << "        \"available\": " << (r.hwAvail ? "true" : "false") << ",\n"
                << "        \"cycles\": " << r.hwCycles << ",\n"
                << "        \"instructions\": " << r.hwInstructions << ",\n"
                << "        \"cycles_per_op\": " << (r.ops ? static_cast<double>(r.hwCycles) / r.ops : 0.0) << ",\n"
                << "        \"instructions_per_op\": " << (r.ops ? static_cast<double>(r.hwInstructions) / r.ops : 0.0) << ",\n"
                << "        \"ipc\": " << ipc << ",\n"
                << "        \"cache_references\": " << r.hwCacheRefs << ",\n"
                << "        \"cache_misses\": " << r.hwCacheMisses << ",\n"
                << "        \"cache_miss_pct\": " << cmPct << ",\n"
                << "        \"branches\": " << r.hwBranches << ",\n"
                << "        \"branch_misses\": " << r.hwBranchMisses << ",\n"
                << "        \"branch_miss_pct\": " << bmPct << "\n"
                << "      },\n"
                << "      \"software\": {\n"
                << "        \"wall_ms\": " << r.wallMs << ",\n"
                << "        \"user_ms\": " << r.userMs << ",\n"
                << "        \"sys_ms\": " << r.sysMs << ",\n"
                << "        \"perf_ctx_switches\": " << r.swCtxSwitches << ",\n"
                << "        \"voluntary_ctx_switches\": " << r.ruVolCsw << ",\n"
                << "        \"involuntary_ctx_switches\": " << r.ruInvolCsw << ",\n"
                << "        \"cpu_migrations\": " << r.swCpuMigrations << ",\n"
                << "        \"minor_page_faults\": " << r.ruMinFlt << ",\n"
                << "        \"major_page_faults\": " << r.ruMajFlt << ",\n"
                << "        \"max_rss_kb\": " << r.maxRssKb << "\n"
                << "      }\n"
                << "    }" << (i + 1 < rows.size() ? "," : "") << "\n";
        }
        out << "  ]\n}\n";
    }
    return 0;
}

