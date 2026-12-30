#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.e2e.yml"

cleanup() {
  echo "=== Tearing down Docker E2E stack ==="
  docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans
}
trap cleanup EXIT

echo "=== Starting low-resource Docker E2E stack (already-cached images) ==="
docker compose -f "${COMPOSE_FILE}" up -d --wait --wait-timeout 90

echo "=== Stack healthy (Kafka auto-creates topic 'rdx-live-e2e' on first produce) ==="
docker compose -f "${COMPOSE_FILE}" ps

echo "=== Running live Docker E2E tests ==="
cd "${REPO_ROOT}/rust/app"
cargo test --test docker_live_e2e -- --ignored --nocapture
