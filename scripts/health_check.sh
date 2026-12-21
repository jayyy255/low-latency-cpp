#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PID_DIR="${ROOT_DIR}/pids"
STATUS=0

echo "=== Trading Infrastructure Health Check ($(date -u +%Y-%m-%dT%H:%M:%SZ)) ==="

if [[ -d "${PID_DIR}" ]]; then
  for pf in "${PID_DIR}"/*.pid; do
    [[ -e "${pf}" ]] || continue
    name="$(basename "${pf}" .pid)"
    pid="$(cat "${pf}")"
    if kill -0 "${pid}" 2>/dev/null; then
      stats="$(ps -p "${pid}" -o %cpu=,%mem=,rss=,etime= | awk '{printf "CPU=%s%% MEM=%s%% RSS=%sKB UP=%s", $1, $2, $3, $4}')"
      echo "[OK]    ${name} (PID ${pid}) ${stats}"
    else
      echo "[CRASH] ${name} (PID ${pid}) is NOT running!"
      STATUS=1
    fi
  done
else
  echo "[INFO]  No active PID files in ${PID_DIR}"
fi

echo "--- Running Python Log Analysis & Hourly Report ---"
cd "${ROOT_DIR}"
python3 "${ROOT_DIR}/python/log_analyzer.py" --log-dir "${ROOT_DIR}/logs" --config "${ROOT_DIR}/config/trading_system.conf" --out "${ROOT_DIR}/results/log_analysis.json"
python3 "${ROOT_DIR}/python/hourly_report.py" --log-dir "${ROOT_DIR}/logs" --out-csv "${ROOT_DIR}/results/hourly_report.csv" --out-json "${ROOT_DIR}/results/hourly_report.json"

exit "${STATUS}"

