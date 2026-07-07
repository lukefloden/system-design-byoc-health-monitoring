#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/railway-demo.defaults.sh
source "${SCRIPT_DIR}/railway-demo.defaults.sh"

# Resume order matches Railway reference-variable dependencies in .railway/railway.ts.
RESUME_ORDER=(
  postgres
  kafka
  gateway
  evaluator
  materializer
  simulator
  notification-policy
  notification-worker
  web
)

DEFAULT_REGION="us-east4-eqdc4a"
RESUME_INFRA_DELAY_SECONDS="${RAILWAY_RESUME_INFRA_DELAY_SECONDS:-30}"
RESUME_INFRA_TIMEOUT_SECONDS="${RAILWAY_RESUME_INFRA_TIMEOUT_SECONDS:-300}"
RESUME_INFRA_POLL_SECONDS="${RAILWAY_RESUME_INFRA_POLL_SECONDS:-10}"

usage() {
  cat <<EOF
Resume all Railway demo services by scaling them back to one replica and
redeploying any that are not currently healthy.

Services start in dependency order so Postgres and Kafka are up before workers.

Usage: scripts/railway-resume.sh [options]

Defaults:
  project:     ${RAILWAY_DEMO_PROJECT_ID}
  environment: ${RAILWAY_DEMO_ENVIRONMENT}
  region:      ${DEFAULT_REGION}
  infra delay: ${RESUME_INFRA_DELAY_SECONDS}s
  infra timeout: ${RESUME_INFRA_TIMEOUT_SECONDS}s

Options:
  -e, --environment <name>  Railway environment
  -p, --project <id>        Railway project ID
  -r, --region <region>     Railway region to scale
  -h, --help                Show this help

Examples:
  bun run railway:resume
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
  done <<<"$existing_service_names"
  return 1
}

needs_redeploy() {
  local service="$1"
  local status deployment_stopped
  status="$(jq -r --arg s "$service" '.[] | select(.name == $s) | .status' <<<"$existing_services_json")"
  deployment_stopped="$(jq -r --arg s "$service" '.[] | select(.name == $s) | .deploymentStopped' <<<"$existing_services_json")"
  [[ "$status" != "SUCCESS" ]] || [[ "$deployment_stopped" == "true" ]]
}

service_status() {
  local service="$1"
  railway service list --json "${railway_args[@]}" | jq -r --arg s "$service" '.[] | select(.name == $s) | (.status // .latestDeployment.status // .deployment.status // empty)'
}

is_infra_service() {
  local service="$1"
  [[ "$service" == "postgres" || "$service" == "kafka" ]]
}

resume_service() {
  local service="$1"
  local scale_output
  echo "Resuming ${service} (${region}=1)..."
  scale_output="$(railway scale "${railway_args[@]}" --service "$service" "${region}=1" 2>&1)"
  printf '%s\n' "$scale_output"

  if [[ "$service" == "postgres" || "$service" == "kafka" ]]; then
    echo "Redeploying ${service} from source..."
    railway redeploy "${railway_args[@]}" --service "$service" --from-source -y
    return 0
  fi

  if is_infra_service "$service" || [[ "$scale_output" == *"Redeploy started"* ]]; then
    return 0
  fi

  echo "Redeploying ${service}..."
  railway redeploy "${railway_args[@]}" --service "$service" -y
}

wait_for_success() {
  local service="$1"
  local elapsed=0
  local status=""

  while (( elapsed <= RESUME_INFRA_TIMEOUT_SECONDS )); do
    status="$(service_status "$service")"
    if [[ -z "$status" || "$status" == "null" ]]; then
      echo "${service} has no Railway status field; continuing after fixed infrastructure delay."
      return 0
    fi
    if [[ "$status" == "SUCCESS" ]]; then
      echo "${service} is healthy."
      return 0
    fi
    echo "Waiting for ${service} to become healthy; current status: ${status:-unknown}..."
    sleep "$RESUME_INFRA_POLL_SECONDS"
    elapsed=$((elapsed + RESUME_INFRA_POLL_SECONDS))
  done

  echo "error: ${service} did not become healthy within ${RESUME_INFRA_TIMEOUT_SECONDS}s" >&2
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

existing_services_json="$(railway service list --json "${railway_args[@]}")"
existing_service_names="$(jq -r '.[].name' <<<"$existing_services_json")"

if [[ -z "$existing_service_names" ]]; then
  echo "error: no services found in project ${project} (${environment})" >&2
  exit 1
fi

resume_services=()
for service in "${RESUME_ORDER[@]}"; do
  if service_exists "$service"; then
    resume_services+=("$service")
  fi
done

while IFS= read -r service; do
  [[ -z "$service" ]] && continue
  in_order=0
  for ordered in "${RESUME_ORDER[@]}"; do
    if [[ "$ordered" == "$service" ]]; then
      in_order=1
      break
    fi
  done
  if [[ "$in_order" -eq 0 ]]; then
    resume_services+=("$service")
  fi
done <<<"$existing_service_names"

for service in "${resume_services[@]}"; do
  if is_infra_service "$service"; then
    resume_service "$service"
  fi
done

if [[ "$RESUME_INFRA_DELAY_SECONDS" != "0" ]]; then
  echo "Waiting ${RESUME_INFRA_DELAY_SECONDS}s for infrastructure before resuming app services..."
  sleep "$RESUME_INFRA_DELAY_SECONDS"
fi

for service in "${resume_services[@]}"; do
  if is_infra_service "$service"; then
    wait_for_success "$service"
  fi
done

for service in "${resume_services[@]}"; do
  if ! is_infra_service "$service"; then
    resume_service "$service"
  fi
done

echo "All services resumed."
