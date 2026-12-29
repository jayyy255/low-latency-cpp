#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"
CONFIG="${ROOT_DIR}/config/v1_system.conf"

if [[ ! -x "${BUILD_DIR}/v1_market_data" ]]; then
  "${ROOT_DIR}/scripts/build.sh" Release
fi

cd "${ROOT_DIR}"
mkdir -p logs results

echo "=== 1. Running Version 1 Queue Comparison Benchmark ==="
"${BUILD_DIR}/bench_v1_queues" --out "${ROOT_DIR}/results/bench_v1_queues.json"

echo ""
echo "=== 2. Running Live Version 1 Simulation (3 Venues + Packet Reordering + 3-Producer MPSC Order Entry) ==="
"${BUILD_DIR}/v1_market_data" --config "${CONFIG}" --idle-timeout 2 &
MD_PID=$!
sleep 0.25

"${BUILD_DIR}/v1_venue_sim" --config "${CONFIG}" --keep-alive &
SIM_PID=$!
sleep 0.2

"${BUILD_DIR}/v1_order_entry" --config "${CONFIG}" --metrics-out "${ROOT_DIR}/results/v1_order_entry_metrics.json"

sleep 0.4
kill -TERM "${SIM_PID}" 2>/dev/null || true
wait "${SIM_PID}" 2>/dev/null || true
wait "${MD_PID}" 2>/dev/null || true

echo ""
echo "=== 3. Running Python Analytics on Results & Logs ==="
python3 "${ROOT_DIR}/python/latency_analysis.py" --results-dir "${ROOT_DIR}/results" --out "${ROOT_DIR}/results/performance_summary.json"
python3 "${ROOT_DIR}/python/log_analyzer.py" --log-dir "${ROOT_DIR}/logs" --config "${ROOT_DIR}/config/trading_system.conf" --out "${ROOT_DIR}/results/log_analysis.json"
echo "=== Version 1 run complete ==="

