# Version 1 Architecture & Preservation Record

## 1. Preserved Original Implementation (Unmodified)
Per Section 2 of the Version 1 specification, **100% of the original project implementation has been preserved intact** without deletion, renaming, or breaking refactors:
- **Original executables**: `exchange_sim`, `feed_subscriber`, `order_gateway` (configured by `config/trading_system.conf`).
- **Original networking & pipeline**: `MulticastReceiver`, `UDPReceiver`, `TCPServer`, `TCPClient`, `Protocol.hpp`, `PacketParser`, `SequenceValidator`, `FeedHandler`.
- **Original concurrency & order book**: `SPSCRingBuffer`, `MutexQueue`, `ThreadManager`, `ObjectPool`, `OrderBook`, `BaselineOrderBook`.
- **Original monitoring, tests, benchmarks & scripts**: `AsyncLogger`, `Metrics`, all 7 original CTest suites, all 5 original benchmarks/profilers, all 4 Python scripts, and all 7 Bash scripts.

### Key Differences Between Original Architecture and Version 1
| Area | Original Preserved Architecture | Version 1 Active Architecture (`v1_*`) |
|---|---|---|
| **Market Data Feeds** | Single UDP multicast group (`239.255.0.1:30001`) with multi-subscriber `feed_subscriber` | **3 independent UDP venue pipelines** (`NSE` `:31101`, `NASDAQ` `:31102`, `Coinbase` `:31103`) → 3 `SPSCRingBuffer`s → 3 consumers → 3 independent `OrderBook`s |
| **Sequence Handling** | `SequenceValidator` logs gaps/duplicates/out-of-order immediately | **`ReorderBuffer`** (`include/market_data/ReorderBuffer.hpp`) buffers delayed/reordered packets (`100→101→103→104→102`) within bounded capacity & timeout, delivering strictly in-order events to each book. **No snapshot recovery.** |
| **Failure Semantics** | Logs warnings and continues | Distinguishes **network reordering** from **SPSC queue overflow**; invalidates the venue book (`bookValid=false`, `FeedHealth::Invalid*`) if buffer limit, gap timeout, or SPSC overflow occurs. |
| **Order Entry Pipeline** | Standalone `order_gateway` clients directly calling `TCPClient` | **3 independent order producer threads** → **1 bounded lock-free `MPSCQueue`** → **1 `OrderSender` consumer** → **1 persistent TCP connection** → simulated external OMS endpoint (`:31200`), tracking all 7 order lifecycle stages. |

## 2. Running Version 1
```bash
# Build & run all 10 CTest suites (7 original + 3 Version 1)
./scripts/build.sh Release

# Run Version 1 queue benchmarks + live 3-venue reordering + MPSC order-entry simulation
./scripts/run_v1.sh
```

