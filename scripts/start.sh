#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"
PID_DIR="${ROOT_DIR}/pids"
CONFIG="${ROOT_DIR}/config/trading_system.conf"

mkdir -p "${PID_DIR}" "${ROOT_DIR}/logs" "${ROOT_DIR}/results"

if [[ ! -x "${BUILD_DIR}/exchange_sim" || ! -x "${BUILD_DIR}/feed_subscriber" ]]; then
  echo "[start.sh] Binaries not found. Building first..."
  "${ROOT_DIR}/scripts/build.sh" Release
fi

cd "${ROOT_DIR}"

echo "[start.sh] Starting feed_subscriber (sub1)..."
"${BUILD_DIR}/feed_subscriber" --config "${CONFIG}" --id sub1 > "${ROOT_DIR}/logs/sub1.stdout.log" 2>&1 &
echo $! > "${PID_DIR}/sub1.pid"

echo "[start.sh] Starting feed_subscriber (sub2)..."
"${BUILD_DIR}/feed_subscriber" --config "${CONFIG}" --id sub2 > "${ROOT_DIR}/logs/sub2.stdout.log" 2>&1 &
echo $! > "${PID_DIR}/sub2.pid"

sleep 0.2

echo "[start.sh] Starting exchange_sim..."
"${BUILD_DIR}/exchange_sim" --config "${CONFIG}" --keep-alive "$@" > "${ROOT_DIR}/logs/exchange_sim.stdout.log" 2>&1 &
echo $! > "${PID_DIR}/exchange_sim.pid"

echo "[start.sh] All components started. PIDs:"
for pf in "${PID_DIR}"/*.pid; do
  echo "  $(basename "${pf}" .pid): $(cat "${pf}")"
done

