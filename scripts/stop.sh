#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PID_DIR="${ROOT_DIR}/pids"

if [[ ! -d "${PID_DIR}" ]]; then
  echo "[stop.sh] No pids directory found; nothing to stop."
  exit 0
fi

for pf in "${PID_DIR}"/*.pid; do
  [[ -e "${pf}" ]] || continue
  name="$(basename "${pf}" .pid)"
  pid="$(cat "${pf}")"
  if kill -0 "${pid}" 2>/dev/null; then
    echo "[stop.sh] Sending SIGTERM to ${name} (PID ${pid})..."
    kill -TERM "${pid}" 2>/dev/null || true
    for _ in $(seq 1 20); do
      if ! kill -0 "${pid}" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "${pid}" 2>/dev/null; then
      echo "[stop.sh] Process ${name} (PID ${pid}) still alive, sending SIGKILL..."
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  else
    echo "[stop.sh] ${name} (PID ${pid}) already exited."
  fi
  rm -f "${pf}"
done

echo "[stop.sh] Shutdown complete."

