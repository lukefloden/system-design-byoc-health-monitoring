#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/railway-demo.defaults.sh
source "${SCRIPT_DIR}/railway-demo.defaults.sh"

# Pause dependents before dependencies so app services do not crash while the
# script is intentionally tearing the environment down.
APP_PAUSE_ORDER=(
  web
  simulator
  notification-worker
  notification-policy
  materializer
  evaluator
  gateway
)

INFRA_PAUSE_ORDER=(
  kafka
  postgres
)

PAUSE_INFRA_DELAY_SECONDS="${RAILWAY_PAUSE_INFRA_DELAY_SECONDS:-15}"

usage() {
  cat <<EOF
Pause all Railway demo services by removing their latest deployment.

Services stop in dependency order so app services stop before infra.

Usage: scripts/railway-pause.sh [options]

Defaults:
  project:     ${RAILWAY_DEMO_PROJECT_ID}
  environment: ${RAILWAY_DEMO_ENVIRONMENT}
  infra delay: ${PAUSE_INFRA_DELAY_SECONDS}s

Options:
  -e, --environment <name>  Railway environment
  -p, --project <id>        Railway project ID
  -h, --help                Show this help

Examples:
  bun run railway:pause
EOF
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command not found: $1" >&2
    exit 1
  fi
}

service_exists() {
  local needle="$1"
  local service
  while IFS= read -r service; do
    [[ "$service" == "$needle" ]] && return 0
  done <<<"$services"
  return 1
}

is_ordered_service() {
  local needle="$1"
  local ordered
  for ordered in "${APP_PAUSE_ORDER[@]}" "${INFRA_PAUSE_ORDER[@]}"; do
    [[ "$ordered" == "$needle" ]] && return 0
  done
  return 1
}

project="$RAILWAY_DEMO_PROJECT_ID"
environment="$RAILWAY_DEMO_ENVIRONMENT"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -e | --environment)
      environment="${2:-}"
      shift 2
      ;;
    -p | --project)
      project="${2:-}"
      shift 2
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

require_cmd railway
require_cmd jq

if [[ -z "$project" ]]; then
  echo "error: set RAILWAY_DEMO_PROJECT_ID or pass --project" >&2
  exit 1
fi

railway_args=(-p "$project" -e "$environment")

services="$(railway service list --json "${railway_args[@]}" | jq -r '.[].name')"

if [[ -z "$services" ]]; then
  echo "error: no services found in project ${project} (${environment})" >&2
  exit 1
fi

dependent_pause_services=()
for service in "${APP_PAUSE_ORDER[@]}"; do
  if service_exists "$service"; then
    dependent_pause_services+=("$service")
  fi
done

while IFS= read -r service; do
  [[ -z "$service" ]] && continue
  if ! is_ordered_service "$service"; then
    dependent_pause_services+=("$service")
  fi
done <<<"$services"

infra_pause_services=()
for service in "${INFRA_PAUSE_ORDER[@]}"; do
  if service_exists "$service"; then
    infra_pause_services+=("$service")
  fi
done

for service in "${dependent_pause_services[@]}"; do
  [[ -z "$service" ]] && continue
  echo "Pausing ${service}..."
  railway down "${railway_args[@]}" --service "$service" -y || echo "${service} already stopped or has no removable deployment."
done

if [[ "${#infra_pause_services[@]}" -gt 0 && "$PAUSE_INFRA_DELAY_SECONDS" != "0" ]]; then
  echo "Waiting ${PAUSE_INFRA_DELAY_SECONDS}s for app services to stop before pausing infrastructure..."
  sleep "$PAUSE_INFRA_DELAY_SECONDS"
fi

for service in "${infra_pause_services[@]}"; do
  [[ -z "$service" ]] && continue
  echo "Pausing ${service}..."
  railway down "${railway_args[@]}" --service "$service" -y || echo "${service} already stopped or has no removable deployment."
done

echo "All services paused."
