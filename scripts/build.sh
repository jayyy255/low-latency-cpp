#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-Release}"
BUILD_DIR="${ROOT_DIR}/build"
CMAKE_ARGS=("-G" "Ninja")

case "${MODE}" in
  Release)
    CMAKE_ARGS+=("-DCMAKE_BUILD_TYPE=Release")
    ;;
  Debug)
    BUILD_DIR="${ROOT_DIR}/build-debug"
    CMAKE_ARGS+=("-DCMAKE_BUILD_TYPE=Debug")
    ;;
  ASan)
    BUILD_DIR="${ROOT_DIR}/build-asan"
    CMAKE_ARGS+=("-DCMAKE_BUILD_TYPE=Debug" "-DENABLE_ASAN=ON")
    ;;
  TSan)
    BUILD_DIR="${ROOT_DIR}/build-tsan"
    CMAKE_ARGS+=("-DCMAKE_BUILD_TYPE=Debug" "-DENABLE_TSAN=ON")
    ;;
  *)
    echo "Usage: $0 [Release|Debug|ASan|TSan]" >&2
    exit 1
    ;;
esac

echo "[build.sh] Building mode=${MODE} in ${BUILD_DIR}"
cmake -S "${ROOT_DIR}" -B "${BUILD_DIR}" "${CMAKE_ARGS[@]}"
cmake --build "${BUILD_DIR}" -j "$(nproc)"

echo "[build.sh] Running unit and integration tests..."
ctest --test-dir "${BUILD_DIR}" --output-on-failure
echo "[build.sh] Build and tests succeeded (${MODE})."

