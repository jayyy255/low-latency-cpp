# Low-Latency C++ Trading Infrastructure

A modular, low-latency, multithreaded C++20 trading infrastructure implementing Linux POSIX networking (TCP, UDP, UDP Multicast, `epoll`), lock-free SPSC inter-thread communication, a preallocated zero-hot-path-allocation L2 order book, asynchronous structured hourly JSON logging, Python error classification & performance analytics, and Bash operational automation.

## Architecture

```
Exchange Simulator (exchange_sim)
  ├── MarketDataPublisher  ──(UDP Multicast 239.255.0.1:30001)──► Feed Subscriber 1..N (feed_subscriber)
  │                                                                 ├── FeedHandler (PacketParser + SequenceValidator)
  │                                                                 ├── Lock-Free SPSCRingBuffer (cache-line aligned)
  │                                                                 ├── L2 OrderBook (ObjectPool + FlatOrderIndex)
  │                                                                 └── AsyncLogger (hourly JSONL) + LatencyTracker
  └── OrderReceiver + MatchingEngine ◄──(Persistent TCP :30002)──► Order Gateway (order_gateway)

Supporting Subsystems (Off Critical Path)
  ├── Python Analytics: error_classifier.py, log_analyzer.py, hourly_report.py, latency_analysis.py
  └── Bash Automation:  build.sh, start.sh, stop.sh, health_check.sh, rotate_logs.sh, benchmark.sh
```

## Quick Start

```bash
# 1. Build (Release) & run all 7 unit/integration test suites
./scripts/build.sh Release

# 2. Run performance benchmarks & generate SVG charts + JSON summary
./scripts/benchmark.sh

# 3. Start exchange simulator + 2 multicast subscribers
./scripts/start.sh

# 4. Run TCP order gateway load
./build/order_gateway --config config/trading_system.conf --id gw1 --orders 10000

# 5. Run health check + Python log classification + hourly reports
./scripts/health_check.sh

# 6. Graceful shutdown
./scripts/stop.sh
```

## Modules

1. **Module 1 — Network Communication Layer** (`include/network/`, `src/network/`): Binary wire protocol (`KTK1` magic + FNV-1a checksum), length-prefixed TCP framing with `epoll` server and auto-reconnecting client, unicast UDP and multi-subscriber UDP multicast (`SO_REUSEADDR`, `SO_REUSEPORT`, `IP_ADD_MEMBERSHIP`).
2. **Module 2 — Market Data & L2 Order Book** (`include/market_data/`, `include/orderbook/`): Zero-copy binary packet decoding, sequence gap/duplicate/out-of-order detection, L2 order book supporting New/Modify/Cancel/Trade/PriceUpdate/Snapshot.
3. **Module 3 — Multithreading & Concurrency** (`include/concurrency/`): Cache-line aligned (`alignas(64)`) lock-free `SPSCRingBuffer` with acquire-release atomics, overflow detection, CPU affinity pinning (`pthread_setaffinity_np`), plus baseline `MutexQueue` for benchmarking.
4. **Module 4 — Low-Latency & Memory Optimization** (`include/common/ObjectPool.hpp`, `FlatOrderIndex`): Preallocated slab object pool and open-addressing order index achieving **0 heap allocations** on the hot path, benchmarked against `BaselineOrderBook` (`std::map` + `new`/`delete`).
5. **Module 5 — Logging, Monitoring & Python Analytics** (`include/monitoring/`, `python/`): Asynchronous lock-free JSONL logger writing hourly `*_YYYYMMDD_HH.jsonl` files, plus Python scripts for automatic 7-category error classification, recurring failure detection, threshold alerting, hourly CSV/JSON reports, and SVG latency/throughput charts.
6. **Module 6 — Shell Scripting & Linux Automation** (`scripts/`): End-to-end build, launch, graceful shutdown, health check, log rotation/compression, cron templates, and benchmark execution.
7. **Module 7 — Performance Benchmarking & Testing** (`tests/`, `benchmarks/`): 7 CTest unit/integration test suites and 4 micro/end-to-end benchmarks reporting p50/p95/p99/p99.9 latency, jitter, throughput, and before/after speedups.

