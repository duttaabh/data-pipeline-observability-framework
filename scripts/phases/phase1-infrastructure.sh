#!/usr/bin/env bash
# Phase 1: infrastructure. Deploys the CDK stack (VPC, S3, Redshift Serverless, MWAA, IAM and the
# QuickSight access) and runs the smoke test DAG.
#
# Usage: scripts/phases/phase1-infrastructure.sh [--bootstrap] [--dry-run] [cdk deploy options]
#   --bootstrap   bootstrap CDK first (once per account and region)
#
# Before: deploy.env (copy deploy.env.example), Python 3.12, Node.js, the AWS CLI, and one
# invocation of the Bedrock model as an admin (README, Prerequisites). Creates infra/.venv and
# sdk/.venv if they're missing. Takes 30 to 45 minutes, mostly MWAA.
source "$(dirname "$0")/common.sh"
parse_args "$@"

BOOTSTRAP=0
DEPLOY_ARGS=()
for arg in ${ARGS[@]+"${ARGS[@]}"}; do
  if [[ "${arg}" == --bootstrap ]]; then BOOTSTRAP=1; else DEPLOY_ARGS+=("${arg}"); fi
done

if [[ ! -f deploy.env ]]; then
  echo "deploy.env is missing: copy deploy.env.example to deploy.env and set the AWS profile and region." >&2
  [[ "${DRY_RUN}" == 1 ]] || exit 1
fi

step "Python and Node.js environments"
if [[ ! -x infra/.venv/bin/python3 ]]; then
  run python3.12 -m venv infra/.venv
  run infra/.venv/bin/pip install -q -r infra/requirements-dev.txt
fi
if [[ ! -d infra/node_modules ]]; then
  run npm --prefix infra install
fi
if [[ -z "${PYTHON:-}" && -z "${VIRTUAL_ENV:-}" && ! -x sdk/.venv/bin/python ]]; then
  run python3.12 -m venv sdk/.venv
  run sdk/.venv/bin/pip install -q -e "sdk[test]"
fi
pick_python
check_aws

step "Template tests (no AWS calls)"
run bash -c "cd infra && JSII_SILENCE_WARNING_UNTESTED_NODE_VERSION=1 .venv/bin/python -m pytest -q tests -p no:cacheprovider"

if [[ ${BOOTSTRAP} == 1 ]]; then
  step "Bootstrap CDK"
  run scripts/cdk.sh bootstrap
fi

step "Deploy the stack (asks before IAM and security group changes)"
run scripts/cdk.sh deploy ${DEPLOY_ARGS[@]+"${DEPLOY_ARGS[@]}"}

step "Smoke test: Redshift Data API, dbt and Bedrock from MWAA"
trigger success "smoke test" obs_smoke_test

summary "Next: scripts/phases/phase2-run-logging.sh"
