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

DEFAULT_REGION="us-east4-eqdc4a"

usage() {
  cat <<EOF
Pause all Railway demo services by scaling them to zero replicas.

Services scale down in dependency order so app services stop before infra.

Usage: scripts/railway-pause.sh [options]

Defaults:
  project:     ${RAILWAY_DEMO_PROJECT_ID}
  environment: ${RAILWAY_DEMO_ENVIRONMENT}
  region:      ${DEFAULT_REGION}

Options:
  -e, --environment <name>  Railway environment
  -p, --project <id>        Railway project ID
  -r, --region <region>     Railway region to scale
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
region="$DEFAULT_REGION"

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
    -r | --region)
      region="${2:-}"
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

pause_services=()
for service in "${APP_PAUSE_ORDER[@]}"; do
  if service_exists "$service"; then
    pause_services+=("$service")
  fi
done

while IFS= read -r service; do
  [[ -z "$service" ]] && continue
  if ! is_ordered_service "$service"; then
    pause_services+=("$service")
  fi
done <<<"$services"

for service in "${INFRA_PAUSE_ORDER[@]}"; do
  if service_exists "$service"; then
    pause_services+=("$service")
  fi
done

for service in "${pause_services[@]}"; do
  [[ -z "$service" ]] && continue
  echo "Pausing ${service}..."
  railway scale "${railway_args[@]}" --service "$service" "${region}=0"
done

echo "All services paused."
