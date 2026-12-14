"""Amazon Bedrock Converse calls that must return JSON matching a schema.

Uses Bedrock structured outputs (outputConfig.textFormat with a JSON schema), so the model's
reply is constrained to the schema. The reply is still parsed and checked here, because a reply
cut off by the token limit isn't valid JSON, and the schema can't express every limit (Bedrock
doesn't support minimum, maximum or maxLength).
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

# The first request with a new schema compiles a grammar, which can take about 90 seconds.
READ_TIMEOUT_SECONDS = 180
MAX_ATTEMPTS = 4
MAX_TOKENS = 4000


class AIError(RuntimeError):
    """The model couldn't be called or its reply isn't usable."""


@dataclass(frozen=True)
class JudgeCall:
    output: dict[str, Any]
    model_id: str
    request: dict[str, Any]
    response: dict[str, Any]
    latency_seconds: float

    @property
    def usage(self) -> dict[str, Any]:
        return dict(self.response.get("usage") or {})


class BedrockJudge:
    """Asks a Bedrock model for a verdict as JSON. Thread-safe (boto3 clients are)."""

    def __init__(self, model_id: str, region: str, *, client: Any = None, max_tokens: int = MAX_TOKENS) -> None:
        if not model_id:
            raise ValueError("A Bedrock model ID is required")
        self.model_id = model_id
        self.max_tokens = max_tokens
        if client is None:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "bedrock-runtime",
                region_name=region,
                config=Config(
                    retries={"mode": "adaptive", "max_attempts": MAX_ATTEMPTS},
                    read_timeout=READ_TIMEOUT_SECONDS,
                    connect_timeout=10,
                ),
            )
        self._client = client

    def ask(self, *, system: str, sections: Sequence[tuple[str, str]], schema: Mapping[str, Any], schema_name: str) -> JudgeCall:
        """One Converse call. `sections` are (tag, text) pairs, sent as separate tagged blocks."""
        request = {
            "modelId": self.model_id,
            "system": [{"text": system}],
            "messages": [{"role": "user", "content": [{"text": f"<{tag}>\n{text}\n</{tag}>"} for tag, text in sections]}],
            "inferenceConfig": {"maxTokens": self.max_tokens},
            "outputConfig": {
                "textFormat": {
                    "type": "json_schema",
                    "structure": {"jsonSchema": {"schema": json.dumps(schema), "name": schema_name}},
                }
            },
        }
        started = time.monotonic()
        try:
            response = self._client.converse(**request)
        except Exception as error:  # botocore ClientError, timeouts, throttling after retries
            raise AIError(f"Bedrock call failed: {type(error).__name__}: {error}") from error
        latency = time.monotonic() - started
        kept = {k: response.get(k) for k in ("output", "stopReason", "usage", "metrics")}
        stop = response.get("stopReason")
        if stop != "end_turn":
            raise AIError(f"The model stopped with {stop!r} before finishing its answer")
        blocks = ((response.get("output") or {}).get("message") or {}).get("content") or []
        text = "".join(block.get("text", "") for block in blocks).strip()
        try:
            output = json.loads(text)
        except json.JSONDecodeError as error:
            raise AIError(f"The model's answer isn't valid JSON: {error}") from error
        problems = schema_problems(output, schema)
        if problems:
            raise AIError("The model's answer doesn't match the schema: " + "; ".join(problems[:5]))
        return JudgeCall(output=output, model_id=self.model_id, request=request, response=kept, latency_seconds=latency)


def schema_problems(value: Any, schema: Mapping[str, Any], path: str = "$") -> list[str]:
    """Checks the subset of JSON Schema the AI schemas use: type, enum, required, properties, items."""
    problems: list[str] = []
    types = schema.get("type")
    allowed = types if isinstance(types, list) else [types] if types else []
    checks = {
        "object": lambda v: isinstance(v, dict),
        "array": lambda v: isinstance(v, list),
        "string": lambda v: isinstance(v, str),
        "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
        "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
        "boolean": lambda v: isinstance(v, bool),
        "null": lambda v: v is None,
    }
    if allowed and not any(checks[t](value) for t in allowed):
        return [f"{path} should be {' or '.join(allowed)}"]
    if "enum" in schema and value not in schema["enum"]:
        problems.append(f"{path} should be one of {schema['enum']}")
    if isinstance(value, dict):
        for key in schema.get("required", []):
            if key not in value:
                problems.append(f"{path}.{key} is missing")
        for key, sub in (schema.get("properties") or {}).items():
            if key in value:
                problems.extend(schema_problems(value[key], sub, f"{path}.{key}"))
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            problems.extend(schema_problems(item, schema["items"], f"{path}[{i}]"))
    return problems
