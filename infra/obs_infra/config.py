"""Typed PoC settings, read from CDK context (cdk.json or `cdk deploy -c obs:<key>=<value>`).

The AWS region comes from the deployment environment, not cdk.json: `-c obs:region=...` if given,
otherwise AWS_REGION (set from deploy.env by scripts/cdk.sh), otherwise the region of the AWS
profile the CDK CLI uses. Availability Zones default to <region>a, b and c.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from constructs import Node

_PREFIX = "obs:"

ENVIRONMENT_CLASSES = {
    "mw1.micro",
    "mw1.small",
    "mw1.medium",
    "mw1.large",
    "mw1.xlarge",
    "mw1.2xlarge",
}
WEBSERVER_ACCESS_MODES = {"PUBLIC_ONLY", "PRIVATE_ONLY"}
REMOVAL_POLICIES = {"retain", "destroy"}
# Redshift Serverless capacity steps: 4, then 8 to 512 in steps of 8, then 512 to 1024 in steps of 32.
REDSHIFT_BASE_CAPACITIES = frozenset({4, *range(8, 513, 8), *range(544, 1025, 32)})
REDSHIFT_MAX_CAPACITY_LIMIT = 5632
# Prefixes of Bedrock cross-Region inference profile IDs, e.g. "us.anthropic.claude-sonnet-5-5".
INFERENCE_PROFILE_PREFIXES = {"us", "eu", "apac", "au", "ca", "jp", "in", "us-gov", "global"}


@dataclass(frozen=True)
class PocConfig:
    region: str
    availability_zones: tuple[str, ...]
    vpc_cidr: str
    mwaa_environment_name: str
    airflow_version: str
    mwaa_python_version: str
    mwaa_environment_class: str
    mwaa_min_workers: int
    mwaa_max_workers: int
    mwaa_webserver_access_mode: str
    redshift_namespace: str
    redshift_workgroup: str
    redshift_database: str
    redshift_base_capacity: int
    redshift_max_capacity: int
    bedrock_model_id: str
    removal_policy: str
    # Sample orders pipeline: rows generated and loaded per daily run, and days to backfill.
    orders_rows_per_day: int
    orders_backfill_days: int
    # QuickSight dashboards: a VPC connection to Redshift and a read-only database user.
    # Needs a QuickSight subscription in the account; set false where there is none.
    quicksight_enabled: bool = True

    @property
    def bedrock_foundation_model_id(self) -> str:
        """Foundation model ID behind an inference profile ID (the profile prefix stripped)."""
        prefix, _, rest = self.bedrock_model_id.partition(".")
        return rest if prefix in INFERENCE_PROFILE_PREFIXES and rest else self.bedrock_model_id

    @property
    def uses_inference_profile(self) -> bool:
        return self.bedrock_foundation_model_id != self.bedrock_model_id

    @classmethod
    def from_context(cls, node: Node, environ: Mapping[str, str] | None = None) -> PocConfig:
        environ = os.environ if environ is None else environ

        def get(key: str) -> Any:
            value = node.try_get_context(_PREFIX + key)
            if value is None:
                raise ValueError(f"Missing CDK context value '{_PREFIX}{key}' (see infra/cdk.json)")
            return value

        region = _region(node.try_get_context(_PREFIX + "region"), environ)
        availability_zones = node.try_get_context(_PREFIX + "availabilityZones")
        config = cls(
            region=region,
            availability_zones=(
                _as_str_tuple(availability_zones)
                if availability_zones
                else tuple(f"{region}{suffix}" for suffix in "abc")
            ),
            vpc_cidr=str(get("vpcCidr")),
            mwaa_environment_name=str(get("mwaaEnvironmentName")),
            airflow_version=str(get("airflowVersion")),
            mwaa_python_version=str(get("mwaaPythonVersion")),
            mwaa_environment_class=str(get("mwaaEnvironmentClass")),
            mwaa_min_workers=int(get("mwaaMinWorkers")),
            mwaa_max_workers=int(get("mwaaMaxWorkers")),
            mwaa_webserver_access_mode=str(get("mwaaWebserverAccessMode")),
            redshift_namespace=str(get("redshiftNamespace")),
            redshift_workgroup=str(get("redshiftWorkgroup")),
            redshift_database=str(get("redshiftDatabase")),
            redshift_base_capacity=int(get("redshiftBaseCapacity")),
            redshift_max_capacity=int(get("redshiftMaxCapacity")),
            bedrock_model_id=str(get("bedrockModelId")),
            removal_policy=str(get("removalPolicy")).lower(),
            orders_rows_per_day=int(get("ordersRowsPerDay")),
            orders_backfill_days=int(get("ordersBackfillDays")),
            quicksight_enabled=_as_bool(node.try_get_context(_PREFIX + "quicksightEnabled"), default=True),
        )
        config.validate()
        return config

    def validate(self) -> None:
        errors: list[str] = []
        if len(self.availability_zones) < 3:
            errors.append("availabilityZones needs at least 3 AZs (Redshift Serverless requires 3 subnets in 3 AZs)")
        if not all(az.startswith(self.region) for az in self.availability_zones):
            errors.append(f"availabilityZones must all be in {self.region}")
        if self.mwaa_environment_class not in ENVIRONMENT_CLASSES:
            errors.append(f"mwaaEnvironmentClass must be one of {sorted(ENVIRONMENT_CLASSES)}")
        if self.mwaa_webserver_access_mode not in WEBSERVER_ACCESS_MODES:
            errors.append(f"mwaaWebserverAccessMode must be one of {sorted(WEBSERVER_ACCESS_MODES)}")
        if not 1 <= self.mwaa_min_workers <= self.mwaa_max_workers:
            errors.append("mwaaMinWorkers must be >= 1 and <= mwaaMaxWorkers")
        if self.redshift_base_capacity not in REDSHIFT_BASE_CAPACITIES:
            errors.append("redshiftBaseCapacity must be 4, a multiple of 8 up to 512, or a multiple of 32 up to 1024")
        if not self.redshift_base_capacity <= self.redshift_max_capacity <= REDSHIFT_MAX_CAPACITY_LIMIT:
            errors.append(f"redshiftMaxCapacity must be between redshiftBaseCapacity and {REDSHIFT_MAX_CAPACITY_LIMIT}")
        if self.orders_rows_per_day < 1:
            errors.append("ordersRowsPerDay must be at least 1")
        if not 0 <= self.orders_backfill_days <= 90:
            errors.append("ordersBackfillDays must be between 0 and 90")
        if self.removal_policy not in REMOVAL_POLICIES:
            errors.append(f"removalPolicy must be one of {sorted(REMOVAL_POLICIES)}")
        if errors:
            raise ValueError("Invalid PoC configuration:\n  - " + "\n  - ".join(errors))


def _region(context_value: Any, environ: Mapping[str, str]) -> str:
    candidates = [context_value] + [environ.get(key) for key in ("AWS_REGION", "AWS_DEFAULT_REGION", "CDK_DEFAULT_REGION")]
    for value in candidates:
        if value and str(value).strip():
            return str(value).strip()
    raise ValueError(
        "No AWS region set. Put AWS_REGION in deploy.env (copy deploy.env.example) and run scripts/cdk.sh, "
        "or pass -c obs:region=<region>."
    )


def _as_bool(value: Any, *, default: bool) -> bool:
    """Accept true/false from cdk.json, or "true"/"false" from `-c` on the CLI."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text not in ("true", "false"):
        raise ValueError(f"Expected true or false, got {value!r}")
    return text == "true"


def _as_str_tuple(value: Any) -> tuple[str, ...]:
    """Accept a JSON list from cdk.json, or a JSON/comma-separated string from `-c` on the CLI."""
    if isinstance(value, str):
        stripped = value.strip()
        value = json.loads(stripped) if stripped.startswith("[") else stripped.split(",")
    return tuple(str(item).strip() for item in value if str(item).strip())
