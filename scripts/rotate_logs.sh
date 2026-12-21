#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${ROOT_DIR}/logs"
CURRENT_HOUR="$(date -u +%Y%m%d_%H)"

echo "[rotate_logs.sh] Compressing logs older than current hour (${CURRENT_HOUR})..."
count=0
for f in "${LOG_DIR}"/*.jsonl; do
  [[ -e "${f}" ]] || continue
  if [[ "$(basename "${f}")" != *"${CURRENT_HOUR}"* ]]; then
    gzip -f "${f}"
    count=$((count + 1))
  fi
done
echo "[rotate_logs.sh] Compressed ${count} archived hourly log files."

if [[ "${1:-}" == "--print-cron" ]]; then
  echo "# Suggested hourly crontab entry:"
  echo "5 * * * * ${ROOT_DIR}/scripts/health_check.sh >> ${LOG_DIR}/cron_health.log 2>&1"
  echo "10 * * * * ${ROOT_DIR}/scripts/rotate_logs.sh >> ${LOG_DIR}/cron_rotate.log 2>&1"
fi

