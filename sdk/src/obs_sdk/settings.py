"""SDK settings.

On MWAA the CDK stack sets custom Airflow configuration options in the "obs" section, which
MWAA exposes to every Airflow process as AIRFLOW__OBS__<KEY> environment variables.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

_PREFIX = "AIRFLOW__OBS__"


class SettingsError(RuntimeError):
    """A required setting is missing."""


@dataclass(frozen=True)
class ObsSettings:
    region: str
    redshift_workgroup: str
    redshift_database: str
    # Used to build CloudWatch links to MWAA task logs (log group airflow-<env>-Task).
    mwaa_environment_name: str | None = None
    # Used to build links to task logs in the Airflow UI.
    airflow_base_url: str | None = None
    # Where dbt logs and artifacts and AI transcripts are uploaded.
    artifacts_bucket: str | None = None
    # Bedrock model (or inference profile) ID for the AI checks.
    bedrock_model_id: str | None = None
    # How long to wait for a Redshift statement before giving up.
    statement_timeout_seconds: float = 60.0

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> ObsSettings:
        env = os.environ if environ is None else environ

        def required(key: str) -> str:
            value = env.get(_PREFIX + key.upper(), "").strip()
            if not value:
                raise SettingsError(f"{_PREFIX}{key.upper()} is not set")
            return value

        def optional(key: str) -> str | None:
            return env.get(_PREFIX + key.upper(), "").strip() or None

        timeout = optional("statement_timeout_seconds")
        return cls(
            region=required("aws_region"),
            redshift_workgroup=required("redshift_workgroup"),
            redshift_database=required("redshift_database"),
            mwaa_environment_name=optional("mwaa_environment_name"),
            airflow_base_url=_airflow_base_url(env),
            artifacts_bucket=optional("artifacts_bucket"),
            bedrock_model_id=optional("bedrock_model_id"),
            statement_timeout_seconds=float(timeout) if timeout else 60.0,
        )

    @property
    def task_log_group(self) -> str | None:
        """CloudWatch log group MWAA writes task logs to."""
        return f"airflow-{self.mwaa_environment_name}-Task" if self.mwaa_environment_name else None


def _airflow_base_url(env: Mapping[str, str]) -> str | None:
    """Airflow UI base URL: explicit override, then Airflow 3's api.base_url, then MWAA's webserver URL.

    Local-only addresses are skipped because a link to them is useless from the dashboard.
    """
    for key in (_PREFIX + "AIRFLOW_BASE_URL", "AIRFLOW__API__BASE_URL", "AIRFLOW__WEBSERVER__BASE_URL"):
        value = env.get(key, "").strip().rstrip("/")
        if not value or "localhost" in value or "127.0.0.1" in value:
            continue
        return value if "://" in value else f"https://{value}"
    return None
