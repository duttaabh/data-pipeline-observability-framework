"""Full request and response of each AI call, saved to S3 and linked from obs.dq_logs."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any

from ..run_logging import StepRef
from ..run_logging.links import s3_object_console_url

log = logging.getLogger(__name__)


class TranscriptStore:
    def __init__(self, bucket: str, region: str, *, s3: Any = None) -> None:
        self.bucket = bucket
        self.region = region
        if s3 is None:
            import boto3

            s3 = boto3.client("s3", region_name=region)
        self._s3 = s3

    def key(self, ref: StepRef, name: str) -> str:
        run_id = ref.run_id.replace(":", "_")
        return f"ai-transcripts/{ref.pipeline_id}/{run_id}/{ref.step_id}/attempt={ref.attempt or 1}/{name}.json"

    def console_url(self, uri: str) -> str:
        bucket, key = uri.removeprefix("s3://").split("/", 1)
        return s3_object_console_url(self.region, bucket, key)

    def save(self, ref: StepRef, name: str, payload: Mapping[str, Any]) -> tuple[str, str] | None:
        """Upload the transcript. Returns (s3 URI, console URL), or None if the upload failed (fail-open)."""
        key = self.key(ref, name)
        try:
            body = json.dumps(payload, indent=2, default=str).encode()
            self._s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType="application/json")
        except Exception:
            log.warning("obs_sdk: could not save the AI transcript to s3://%s/%s", self.bucket, key, exc_info=True)
            return None
        uri = f"s3://{self.bucket}/{key}"
        return uri, self.console_url(uri)
