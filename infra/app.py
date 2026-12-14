#!/usr/bin/env python3
"""CDK entry point. Run it through scripts/cdk.sh, which sets the AWS profile and region from deploy.env."""

import os
import sys
from pathlib import Path

import aws_cdk as cdk

from obs_infra.config import PocConfig
from obs_infra.stack import ObservabilityPocStack

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
from deploy_env import read_deploy_env, resolve  # noqa: E402

# Guard against deploying to the wrong account or region: the CLI must be running with the
# profile and region in deploy.env (scripts/cdk.sh exports them), not whatever the shell has.
file_values = read_deploy_env()
for key in ("AWS_PROFILE", "AWS_REGION"):
    if file_values.get(key) and os.environ.get(key) != file_values[key]:
        sys.exit(
            f"deploy.env sets {key}={file_values[key]} but the active value is {os.environ.get(key) or 'unset'}. "
            "Run the CDK through scripts/cdk.sh (for example `scripts/cdk.sh diff`)."
        )
settings = resolve(file_values=file_values)

app = cdk.App()
config = PocConfig.from_context(app.node)

ObservabilityPocStack(
    app,
    settings["STACK_NAME"],
    config=config,
    repo_root=REPO_ROOT,
    env=cdk.Environment(account=os.environ.get("CDK_DEFAULT_ACCOUNT"), region=config.region),
    description="Data pipeline observability framework PoC: MWAA, Redshift Serverless, dbt, Bedrock",
)

app.synth()
