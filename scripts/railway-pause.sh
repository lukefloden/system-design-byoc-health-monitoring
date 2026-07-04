#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/railway-demo.defaults.sh
source "${SCRIPT_DIR}/railway-demo.defaults.sh"

usage() {
  cat <<EOF
Pause all Railway demo services by removing their latest deployment.

Usage: scripts/railway-pause.sh [options]

Defaults:
  project:     ${RAILWAY_DEMO_PROJECT_ID}
  environment: ${RAILWAY_DEMO_ENVIRONMENT}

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

railway_args=(-p "$project" -e "$environment")

services="$(railway service list --json "${railway_args[@]}" | jq -r '.[].name')"

if [[ -z "$services" ]]; then
  echo "error: no services found in project ${project} (${environment})" >&2
  exit 1
fi

while IFS= read -r service; do
  [[ -z "$service" ]] && continue
  echo "Pausing ${service}..."
  railway down "${railway_args[@]}" --service "$service" -y
done <<<"$services"

echo "All services paused."
