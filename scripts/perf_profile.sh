#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"

if [[ ! -x "${BUILD_DIR}/bench_perf_profiler" ]]; then
  cmake --build "${BUILD_DIR}" -j "$(nproc)"
fi

cd "${ROOT_DIR}"

if command -v perf >/dev/null 2>&1; then
  echo "=== Running Linux perf stat on OrderBook & RingBuffer Benchmarks ==="
  perf stat -e cycles:u,instructions:u,cache-references:u,cache-misses:u,branches:u,branch-misses:u,task-clock,context-switches,cpu-migrations,page-faults \
    "${BUILD_DIR}/bench_orderbook" --iters 200000 --out "${ROOT_DIR}/results/bench_orderbook.json"
  perf stat -e cycles:u,instructions:u,cache-references:u,cache-misses:u,branches:u,branch-misses:u,task-clock,context-switches,cpu-migrations,page-faults \
    "${BUILD_DIR}/bench_ringbuffer_vs_mutex" --iters 200000 --out "${ROOT_DIR}/results/bench_concurrency.json"
else
  echo "[perf_profile.sh] 'perf' CLI not installed; using built-in Linux perf_event_open(2) + getrusage profiler."
fi

echo ""
"${BUILD_DIR}/bench_perf_profiler" --iters 250000 --out "${ROOT_DIR}/results/perf_hw_sw_profile.json"

