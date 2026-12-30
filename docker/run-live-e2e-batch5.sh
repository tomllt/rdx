#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.e2e-batch5.yml"
export DUCKDB_DATA_DIR="${SCRIPT_DIR}/.duckdb-data"

cleanup() {
  echo "=== Tearing down Docker E2E Batch 5 stack ==="
  docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans || true
  rm -rf "${DUCKDB_DATA_DIR}"
}
trap cleanup EXIT

rm -rf "${DUCKDB_DATA_DIR}"
mkdir -p "${DUCKDB_DATA_DIR}"
chmod 777 "${DUCKDB_DATA_DIR}"

echo "=== Starting Docker E2E Batch 5 stack (Databend, IoTDB 1.3.3; DuckDB runs via --rm) ==="
docker compose -f "${COMPOSE_FILE}" up -d --wait --wait-timeout 180

echo "=== Batch 5 stack healthy ==="
docker compose -f "${COMPOSE_FILE}" ps

echo "=== Running live Docker E2E Batch 5 tests ==="
cd "${REPO_ROOT}/rust/app"
cargo test --test docker_live_e2e_batch5 -- --ignored --nocapture
