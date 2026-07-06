# Defaults for Railway demo helper scripts.
RAILWAY_DEFAULTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAILWAY_REPO_ROOT="$(cd "${RAILWAY_DEFAULTS_DIR}/.." && pwd)"

for env_file in "${RAILWAY_REPO_ROOT}/.env" "${RAILWAY_REPO_ROOT}/.env.local"; do
  if [[ -f "$env_file" ]]; then
    # shellcheck source=/dev/null
    source "$env_file"
  fi
done

RAILWAY_DEMO_PROJECT_ID="${RAILWAY_DEMO_PROJECT_ID:-}"
RAILWAY_DEMO_ENVIRONMENT="${RAILWAY_DEMO_ENVIRONMENT:-production}"
