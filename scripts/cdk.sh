#!/usr/bin/env bash
# Run the CDK CLI with the AWS profile, region and stack name from deploy.env.
#
# Usage: scripts/cdk.sh diff | deploy | destroy | synth [more cdk options]
#        scripts/cdk.sh bootstrap        (once per account and region)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
eval "$(python3 "${REPO_ROOT}/scripts/deploy_env.py" --shell)"

if [[ -z "${AWS_REGION:-}" ]]; then
  echo "AWS_REGION is not set. Copy deploy.env.example to deploy.env and set it." >&2
  exit 1
fi
echo "AWS profile: ${AWS_PROFILE:-<default credential chain>}  region: ${AWS_REGION}  stack: ${STACK_NAME}" >&2

# Use the infra virtualenv's Python for the CDK app if it exists.
if [[ -x "${REPO_ROOT}/infra/.venv/bin/python3" ]]; then
  export PATH="${REPO_ROOT}/infra/.venv/bin:${PATH}"
fi

cd "${REPO_ROOT}/infra"
if [[ "${1:-}" == "bootstrap" ]]; then
  shift
  exec npx cdk bootstrap "$@"
fi
exec npx cdk "$@"
