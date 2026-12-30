#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.e2e-batch3.yml"

cleanup() {
  echo "=== Tearing down Docker E2E Batch 3 stack ==="
  docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans
}
trap cleanup EXIT

echo "=== Building/starting low-resource Docker E2E Batch 3 stack ==="
docker compose -f "${COMPOSE_FILE}" up -d --build --wait --wait-timeout 150

echo "=== Batch 3 stack healthy ==="
docker compose -f "${COMPOSE_FILE}" ps

echo "=== Running live Docker E2E Batch 3 tests ==="
cd "${REPO_ROOT}/rust/app"
cargo test --test docker_live_e2e_batch3 -- --ignored --nocapture
