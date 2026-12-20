#!/usr/bin/env bash
set -u -o pipefail

# =============================================================================
# Unified Test Runner — Real-Time Content Recommendation Service
# Runs unit tests inside all three microservice containers and executes the
# live end-to-end integration suite against the Docker Compose environment.
# =============================================================================

OVERALL_STATUS=0
SUMMARY=()

run_step() {
  local label="$1"
  shift
  echo ""
  echo "======================================================================"
  echo "Running: ${label}"
  echo "======================================================================"
  if "$@"; then
    SUMMARY+=("[PASS] ${label}")
  else
    SUMMARY+=("[FAIL] ${label}")
    OVERALL_STATUS=1
  fi
}

# Detect docker compose command (v2 plugin preferred)
if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE=(docker-compose)
else
  echo "ERROR: Docker Compose is not available in PATH."
  exit 1
fi

run_step "Unit Tests — Event Ingestion API" \
  "${COMPOSE[@]}" exec -T event_ingestion_api pytest -v services/event_ingestion_api/tests

run_step "Unit Tests — Profile Update Service" \
  "${COMPOSE[@]}" exec -T profile_update_service pytest -v services/profile_update_service/tests

run_step "Unit Tests — Recommendation API" \
  "${COMPOSE[@]}" exec -T recommendation_api pytest -v services/recommendation_api/tests

if command -v python3 >/dev/null 2>&1 && python3 -c "import sys" >/dev/null 2>&1; then
  PYTHON_BIN="python3"
elif command -v python >/dev/null 2>&1 && python -c "import sys" >/dev/null 2>&1; then
  PYTHON_BIN="python"
else
  echo "ERROR: No working Python interpreter found in PATH."
  exit 1
fi

run_step "Integration & End-to-End Test Suite" \
  "${PYTHON_BIN}" scripts/test_e2e.py

echo ""
echo "======================================================================"
echo "TEST SUMMARY"
echo "======================================================================"
for line in "${SUMMARY[@]}"; do
  echo "  ${line}"
done
echo "======================================================================"

exit "${OVERALL_STATUS}"
