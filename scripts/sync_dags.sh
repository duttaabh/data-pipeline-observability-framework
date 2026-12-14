#!/usr/bin/env bash
# Upload dags/ (including the dbt project) to the MWAA bucket without a full deploy.
# MWAA picks up DAG changes within a minute or so. Changes to mwaa/startup.sh or sdk/ still
# need `scripts/cdk.sh deploy`, because MWAA must be given the files' new S3 versions.
#
# Uses the AWS profile, region and stack name from deploy.env.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
eval "$(python3 "${REPO_ROOT}/scripts/deploy_env.py" --shell)"
: "${AWS_REGION:?AWS_REGION is not set; copy deploy.env.example to deploy.env and set it}"

bucket="$(aws cloudformation describe-stacks \
  --stack-name "${STACK_NAME}" \
  --region "${AWS_REGION}" \
  --query "Stacks[0].Outputs[?OutputKey=='MwaaBucketName'].OutputValue" \
  --output text)"

if [[ -z "${bucket}" || "${bucket}" == "None" ]]; then
  echo "Could not find output MwaaBucketName on stack ${STACK_NAME} in ${AWS_REGION}" >&2
  exit 1
fi

aws s3 sync "${REPO_ROOT}/dags" "s3://${bucket}/dags" \
  --region "${AWS_REGION}" \
  --delete \
  --exclude "*__pycache__*" \
  --exclude "*.pyc" \
  --exclude "*/target/*" \
  --exclude "*/logs/*" \
  --exclude "*/dbt_packages/*"

echo "Synced dags/ to s3://${bucket}/dags"
