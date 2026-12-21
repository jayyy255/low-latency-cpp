#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"

if [[ ! -x "${BUILD_DIR}/bench_orderbook" ]]; then
  "${ROOT_DIR}/scripts/build.sh" Release
fi

cd "${ROOT_DIR}"
mkdir -p "${ROOT_DIR}/results"

echo "=== Running Low-Latency Benchmark Suite ==="
"${BUILD_DIR}/bench_ringbuffer_vs_mutex" --out "${ROOT_DIR}/results/bench_concurrency.json"
"${BUILD_DIR}/bench_orderbook"           --out "${ROOT_DIR}/results/bench_orderbook.json"
"${BUILD_DIR}/bench_packet_parser"       --out "${ROOT_DIR}/results/bench_parser.json"
"${BUILD_DIR}/bench_e2e_pipeline"        --out "${ROOT_DIR}/results/bench_pipeline.json"

echo "=== Running Python Latency & Throughput Analysis ==="
python3 "${ROOT_DIR}/python/latency_analysis.py" --results-dir "${ROOT_DIR}/results" --out "${ROOT_DIR}/results/performance_summary.json"
echo "=== Benchmark suite complete. Reports saved in ${ROOT_DIR}/results ==="

