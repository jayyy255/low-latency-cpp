# Low-Latency C++20 Trading Infrastructure

A modular, low-latency, multithreaded C++20 trading infrastructure simulator on Linux featuring POSIX networking (TCP, UDP, UDP Multicast, non-blocking pipelined `epoll`), C++20 `std::span` zero-copy framing/parsing, lock-free SPSC & Vyukov MPSC ring buffers, a zero-hot-path-allocation L2 order book (`ObjectPool` + `FlatOrderIndex`), a C++20 race-free **Atomic SeqLock** (`AtomicBookView`), bounded packet reordering + asynchronous **TCP Snapshot Recovery**, asynchronous structured hourly JSONL logging, Python analytics, and Bash automation.

All three architectural stages coexist cleanly side-by-side (nothing from earlier versions is deleted or broken):

---

## Architectures Included

### 1. Latest Market Data Pipeline — V2 Single-SPSC Multicast + Atomic SeqLock + TCP Snapshot Recovery
*Executables: `v2_multicast_sim`, `v2_market_handler`*

```text
UDP Multicast (239.255.0.20:31301)
  │
  ▼
1 MulticastReceiver (std::span zero-copy rx)
  │
  ▼
1 Producer Thread (v2_prod)
  ├── PacketParser (std::span, KTK1 magic + FNV-1a checksum)
  ├── Parse-time sequence check + bounded ReorderBuffer
  └── On reorder overflow/timeout:
        ├── Async TCP Snapshot Recovery (:31302) for ALL stock books
        └── Simultaneously buffers incoming live multicast orders (replays seq > snapshotSeq)
  │
  ▼
1 Lock-Free SPSCRingBuffer<V2RingItem> (alignas(64), acquire/release)
  │
  ▼
1 Consumer Thread (v2_cons)
  ├── Per-Stock L2 OrderBooks: RELIANCE, TATA, INFY, HDFC (ObjectPool + FlatOrderIndex)
  └── AtomicBookView (C++20 Atomic SeqLock) ──► Concurrent Readers take tear-free BookLocalCopy
```

### 2. Order Entry Pipeline — 3 Producers → Lock-Free MPSC → Non-Blocking Pipelined `epoll`
*Executables: `v1_order_entry`, `v1_venue_sim`*

```text
Producer 1 (NSE)      ──┐
Producer 2 (NASDAQ)   ──┼──► Bounded Lock-Free Vyukov MPSCQueue
Producer 3 (Coinbase) ──┘              │
                                       ▼
                        OrderSender (TCPClient + Non-Blocking Pipelined epoll)
                        • Opportunistic batching (up to 64/send, 256 in-flight)
                        • Dynamic EPOLLIN | EPOLLOUT interest (O_NONBLOCK)
                                       │
                             1 Persistent TCP Connection (:31200)
                                       ▼
                        External OMS Endpoint (TCPServer + epoll + batched replies)
```

### 3. Preserved Version 1 & Original Pipelines
* **Version 1 Multi-Venue Market Data** (`v1_venue_sim`, `v1_market_data`, `ARCHITECTURE_V1.md`): 3 independent UDP receivers (`NSE :31101`, `NASDAQ :31102`, `Coinbase :31103`) → 3 SPSC queues → 3 consumers (`ReorderBuffer`, no snapshot recovery) → 3 independent venue books.
* **Original Single-Multicast + Matching Engine** (`exchange_sim`, `feed_subscriber`, `order_gateway`): Multi-subscriber UDP multicast (`239.255.0.1:30001`), 8-symbol L2 order books, matching engine, and persistent TCP gateway (`:30002`).

---

## Verified Performance Benchmarks (Release `-O3`, Linux)

### Core Components & Queues
| Benchmark | Result |
|---|---|
| `SPSCRingBuffer` vs `MutexQueue` (1P/1C) | **58.07 vs 8.91 Mops/s (6.51×)** — `perf`: **20.5× fewer cycles/op** (`24.4` vs `500.8`), **562× fewer ctx switches** |
| 6-Way Queue Bench (`bench_v1_queues`) | `SPSC` **48.4** · `MPSC 1P` **43.8** · `SPSC Mesh 3×1` **41.8** · `MPSC 3P` **15.76** (**7.4×** over 3P `MutexQueue` 2.13) Mops/s |
| `OrderBook` Optimized vs `std::map` Baseline | **11.73 vs 7.39 Mops/s (1.59×)** · **68 ns p50 / 145 ns p99 / 285 ns p99.9** · **0.00% `malloc`/`free` CPU** |
| `PacketParser` (`std::span` zero-copy) | **16.39 Mops/s** · **42 ns p50 / 59 ns p99.9** |

### Live End-to-End Pipelines
| Pipeline | Throughput | Latency | Reliability |
|---|---|---|---|
| **V2 Market Data Receiving** *(50k @ 150k/s)* | **50,000 / 50,000** delivered | **`e2e p50 = 2.56 µs`** | 499/499 reorder gaps resolved · **32.82M SeqLock local copies / 0 torn reads** |
| **V2 With Live Snapshot Recovery** *(20k @ 100k/s, `dropEvery=5000`)* | **3/3 async TCP recoveries** | **`e2e p50 = 2.81 µs`** | 127 live events buffered during recovery, 12 replayed · **30.11M copies / 0 torn reads** |
| **Order Entry — Sync `epoll` (Before)** *(15k orders)* | **129,526 ord/s** | `send→ack` **6.38 µs** · `e2e p50` **65.93 ms** | 15,000/15,000 acks · 0 errors |
| **Order Entry — Non-Blocking Pipelined `epoll` (After)** *(15k–60k orders)* | **2.72M – 3.27M ord/s (21×–25×)** | `e2e p50` **2.38 ms (27.7× lower)** · `send→ack` **31.7 µs** *(~6 µs on single order)* | 15,000/15,000 acks · 0 errors |

---

## Quick Start

```bash
# 1. Build (Release) & run all 11 CTest unit/integration suites
./scripts/build.sh Release

# 2. Run V2 Single-SPSC Multicast + Atomic SeqLock + TCP Snapshot Recovery
./build/v2_multicast_sim --events 20000 --rate 100000 --reorder-every 100 --drop-every 5000 &
./build/v2_market_handler --reorder-cap 32

# 3. Run V1 Order Entry (3 Producers -> MPSC -> Non-Blocking Pipelined epoll -> OMS)
./build/v1_venue_sim --packets 100 --rate 10000 --oms-port 31200 &
./build/v1_order_entry --oms-host 127.0.0.1 --oms-port 31200 --orders-per-producer 5000

# 4. Run full V1 3-venue market data + order entry + 6-way queue benchmark
./scripts/run_v1.sh

# 5. Run Original multicast + matching engine + Python analytics
./scripts/start.sh
./build/order_gateway --config config/trading_system.conf --id gw1 --orders 10000
./scripts/health_check.sh
./scripts/stop.sh

# 6. Run micro-benchmarks & generate SVG charts + JSON summaries
./scripts/benchmark.sh
```

---

## Test Suites (11/11 Passing via CTest)

1. `test_protocol_parser` — Binary wire framing, FNV-1a checksums, `std::span` parsing.
2. `test_sequence_validator` — Sequence progression, duplicates, gaps.
3. `test_orderbook` — L2 book operations + **0 hot-path heap allocations** (custom `operator new` guard).
4. `test_ring_buffer` — Lock-free `SPSCRingBuffer` concurrency & wrap-around.
5. `test_object_pool` — Preallocated slab pool & free-list reuse.
6. `test_async_logger` — Lock-free hourly JSONL logging.
7. `test_integration` — End-to-end multicast + `epoll` TCP matching engine.
8. `test_reorder_buffer` — Out-of-order buffering, consecutive flush, overflow/timeout invalidation.
9. `test_mpsc_queue` — Bounded lock-free Vyukov `MPSCQueue` multi-producer concurrency.
10. `test_v1_integration` — 3 independent venues + 3-producer MPSC → non-blocking pipelined `epoll` `OrderSender` → `epoll` OMS.
11. `test_v2_seqlock_recovery` — 500k-update concurrent `AtomicBookView` SeqLock stress test (0 torn reads) + live multicast reorder overflow → TCP snapshot recovery + post-snapshot replay.
