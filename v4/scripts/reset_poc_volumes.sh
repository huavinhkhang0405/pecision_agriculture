#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
V4_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${V4_DIR}/.." && pwd)"
COMPOSE_FILE="${V4_DIR}/docker-compose.yml"
EVIDENCE_DIR="${V4_DIR}/data/poc_evidence/s2"
JARS_DIR="${V4_DIR}/opt/jars"

MIN_FREE_GB=10
MIN_FREE_KB=$((MIN_FREE_GB * 1024 * 1024))

if [[ -d /mnt/c ]]; then
  DISK_TARGET="/mnt/c"
else
  DISK_TARGET="/"
fi

MODE=""
DOCKER_CMD=""

usage() {
  cat <<EOF
Usage: $(basename "$0") (--dry-run | --execute)

Deterministic V4 PoC volume reset script.
Stops the V4 Docker Compose stack and removes compose-managed data volumes
(lakehouse_data, kafka_data, postgres_data, grafana_data) while preserving
cached Docker base images and ${JARS_DIR}/*.jar.

Options:
  --dry-run   Print planned actions, disk usage, and Docker usage without deleting anything.
  --execute   Stop V4 stack, remove PoC data volumes, recreate evidence directory, and verify disk space.
  -h, --help  Show this help message and exit.
EOF
}

parse_args() {
  if [[ $# -eq 0 ]]; then
    usage >&2
    exit 2
  fi

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dry-run)
        if [[ -n "${MODE}" && "${MODE}" != "dry-run" ]]; then
          echo "ERROR: Cannot combine --dry-run and --execute." >&2
          usage >&2
          exit 2
        fi
        MODE="dry-run"
        ;;
      --execute)
        if [[ -n "${MODE}" && "${MODE}" != "execute" ]]; then
          echo "ERROR: Cannot combine --dry-run and --execute." >&2
          usage >&2
          exit 2
        fi
        MODE="execute"
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        echo "ERROR: Unknown option: $1" >&2
        usage >&2
        exit 2
        ;;
    esac
    shift
  done

  if [[ -z "${MODE}" ]]; then
    usage >&2
    exit 2
  fi
}

detect_docker_cmd() {
  if command -v docker >/dev/null 2>&1 && timeout 5 docker --version >/dev/null 2>&1; then
    DOCKER_CMD="docker"
  elif command -v docker.exe >/dev/null 2>&1 && timeout 5 docker.exe --version >/dev/null 2>&1; then
    DOCKER_CMD="docker.exe"
  else
    DOCKER_CMD=""
  fi
}

print_usage_snapshot() {
  local label="$1"
  echo "=== [${label}] Disk Usage (${DISK_TARGET}) ==="
  df -h "${DISK_TARGET}"
  echo "=== [${label}] Docker System Usage ==="
  if [[ -z "${DOCKER_CMD}" ]]; then
    echo "[WARN] Neither 'docker' nor 'docker.exe' CLI is usable; skipping live docker system df."
    return 0
  fi
  if ! timeout 8 "${DOCKER_CMD}" system df 2>&1; then
    echo "[WARN] Docker daemon unreachable or timed out; skipping live docker system df."
  fi
}

check_disk_space() {
  local avail_kb avail_gb
  avail_kb="$(df -Pk "${DISK_TARGET}" | awk 'NR==2 {print $4}')"
  avail_gb="$(awk -v kb="${avail_kb}" 'BEGIN { printf "%.2f", kb / (1024 * 1024) }')"

  if [[ -z "${avail_kb}" ]]; then
    echo "[ERROR] Unable to determine free disk space on ${DISK_TARGET}." >&2
    return 1
  fi

  if (( avail_kb < MIN_FREE_KB )); then
    {
      echo "========================================================================"
      echo "[ERROR] FREE DISK SPACE ON ${DISK_TARGET} IS BELOW ${MIN_FREE_GB} GB!"
      echo "[ERROR] Available: ${avail_gb} GB (${avail_kb} KiB) < Threshold: ${MIN_FREE_GB}.00 GB"
      echo "[ERROR] Free up space before running Sprint 2 PoC benchmarks."
      echo "========================================================================"
    } >&2
    return 1
  fi

  echo "[OK] ${DISK_TARGET} free space: ${avail_gb} GB (>= ${MIN_FREE_GB} GB threshold)."
}

main() {
  parse_args "$@"
  detect_docker_cmd

  echo "Repo root     : ${REPO_ROOT}"
  echo "Compose file  : ${COMPOSE_FILE}"
  echo "Evidence dir  : ${EVIDENCE_DIR}"
  echo "Preserved JARs: ${JARS_DIR}/*.jar"
  echo "Docker CLI    : ${DOCKER_CMD:-<unavailable>}"

  print_usage_snapshot "BEFORE"

  if [[ "${MODE}" == "dry-run" ]]; then
    echo "=== [DRY-RUN] Planned Actions (no files or volumes modified) ==="
    echo "  1. Stop V4 stack and remove compose-managed PoC volumes (lakehouse_data, kafka_data, postgres_data, grafana_data):"
    echo "     ${DOCKER_CMD:-docker} compose -f \"${COMPOSE_FILE}\" down -v --remove-orphans"
    echo "  2. Preserve cached Docker base images (NO image prune / system prune / --rmi)."
    echo "  3. Preserve ${JARS_DIR}/*.jar."
    echo "  4. Ensure PoC evidence directory exists: mkdir -p \"${EVIDENCE_DIR}\""
    echo "  5. Print post-cleanup df -h ${DISK_TARGET} + docker system df and enforce >= ${MIN_FREE_GB} GB free space."
    check_disk_space
    exit 0
  fi

  if [[ -z "${DOCKER_CMD}" ]]; then
    echo "ERROR: Cannot run --execute because neither 'docker' nor 'docker.exe' is available." >&2
    exit 1
  fi

  echo "=== [EXECUTE] Stopping V4 stack and removing compose-managed volumes ==="
  "${DOCKER_CMD}" compose -f "${COMPOSE_FILE}" down -v --remove-orphans

  echo "=== [EXECUTE] Recreating PoC evidence directory ==="
  mkdir -p "${EVIDENCE_DIR}"

  local jar_count
  jar_count="$(find "${JARS_DIR}" -maxdepth 1 -type f -name '*.jar' 2>/dev/null | wc -l | tr -d ' ')"
  echo "[OK] Preserved ${jar_count} JAR(s) in ${JARS_DIR} (and all cached Docker base images)."

  print_usage_snapshot "AFTER"
  check_disk_space
}

main "$@"
