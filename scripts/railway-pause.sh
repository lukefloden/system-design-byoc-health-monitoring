#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Pause all Railway services in the linked project by removing their latest deployment.

Usage: scripts/railway-pause.sh [options]

Options:
  -e, --environment <name>  Railway environment (default: linked environment)
  -p, --project <id>        Railway project ID (default: linked project)
  -h, --help                Show this help

Examples:
  bun run railway:pause
  scripts/railway-pause.sh --environment production
EOF
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command not found: $1" >&2
    exit 1
  fi
}

project=""
environment=""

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

railway_args=()
if [[ -n "$project" ]]; then
  railway_args+=(-p "$project")
fi
if [[ -n "$environment" ]]; then
  railway_args+=(-e "$environment")
fi

services="$(railway service list --json "${railway_args[@]}" | jq -r '.[].name')"

if [[ -z "$services" ]]; then
  echo "error: no services found; link a project with 'railway link'" >&2
  exit 1
fi

while IFS= read -r service; do
  [[ -z "$service" ]] && continue
  echo "Pausing ${service}..."
  railway down "${railway_args[@]}" --service "$service" -y
done <<<"$services"

echo "All services paused."
