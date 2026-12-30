#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.e2e-batch4.yml"
export ICEBERG_WAREHOUSE_DIR="${SCRIPT_DIR}/.iceberg-warehouse"

cleanup() {
  echo "=== Tearing down Docker E2E Batch 4 stack ==="
  docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans || true
  rm -rf "${ICEBERG_WAREHOUSE_DIR}"
}
trap cleanup EXIT

rm -rf "${ICEBERG_WAREHOUSE_DIR}"
mkdir -p "${ICEBERG_WAREHOUSE_DIR}"
chmod 777 "${ICEBERG_WAREHOUSE_DIR}"

echo "=== Starting Docker E2E Batch 4 stack (TDengine, Cassandra 4.1, Iceberg REST) ==="
docker compose -f "${COMPOSE_FILE}" up -d --wait --wait-timeout 180

echo "=== Waiting for Iceberg REST Catalog on 127.0.0.1:28181 ==="
for i in $(seq 1 30); do
  if curl -sf http://127.0.0.1:28181/v1/config >/dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "Iceberg REST Catalog failed to become ready" >&2
    docker logs rdx-e2e-iceberg-rest >&2 || true
    exit 1
  fi
  sleep 1
done

echo "=== Batch 4 stack healthy ==="
docker compose -f "${COMPOSE_FILE}" ps

echo "=== Running live Docker E2E Batch 4 tests ==="
cd "${REPO_ROOT}/rust/app"
cargo test --test docker_live_e2e_batch4 -- --ignored --nocapture
