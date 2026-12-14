"""Runs a step's AI rules: profile in Redshift, ask Bedrock, check the answer, return results.

AI rules fail open: if the inputs can't be computed or the model can't give a usable answer,
the result is ERROR and the step carries on. A FAIL from a rule with severity `error` blocks
the step like a deterministic FAIL (RuleResult.blocking).

The engine's record() writes the results; see docs/ai-validation.md for the whole design.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .. import tables
from ..data_quality.engine import RuleEngine, RuleResult
from ..data_quality.rules import Rule
from ..data_quality.sql import Params
from .bedrock import AIError, BedrockJudge, JudgeCall
from .profiles import Inputs, Profiler
from .prompts import PROMPTS, SYSTEM, VERDICT_SCHEMA, Prompt
from .transcripts import TranscriptStore

log = logging.getLogger(__name__)

MAX_FINDINGS = 10
MAX_DETAIL_FACTS_BYTES = 20_000
_KEY = re.compile(r"[A-Za-z0-9_.\-]+")
_CACHED_TYPES = {"ai_logic_adherence"}


class AIValidator:
    def __init__(
        self,
        engine: RuleEngine,
        judge: BedrockJudge,
        *,
        transcripts: TranscriptStore | None = None,
        context: Mapping[str, Any] | None = None,
        max_concurrency: int = 4,
    ) -> None:
        self.engine = engine
        self.judge = judge
        self.transcripts = transcripts
        self.context = dict(context or {})
        self.max_concurrency = max_concurrency

    def run(self) -> list[RuleResult]:
        """Evaluate every enabled AI rule of the step. Never raises for a rule's own problems."""
        ref = self.engine.ref
        rules = [r for r in self.engine.step_rules() if r.category == "ai"]
        profiler = Profiler(self.engine.store, pipeline_id=ref.pipeline_id, pipeline_run_id=ref.pipeline_run_id,
                            run_values=self.engine.run_values, context=self.context)
        results: dict[str, RuleResult] = {}
        calls: list[tuple[Rule, Prompt, Inputs, str]] = []
        for rule in rules:  # profiles run one at a time: they share the Redshift store
            prompt = PROMPTS[rule.rule_type]
            try:
                inputs = profiler.profile(rule)
            except Exception as error:  # noqa: BLE001 - fail open
                log.warning("AI rule %s: couldn't compute its inputs", rule.rule_id, exc_info=True)
                results[rule.rule_id] = self._error(rule, prompt, f"Couldn't compute the inputs: {type(error).__name__}: {error}")
                continue
            if inputs.skip_reason:
                results[rule.rule_id] = RuleResult(
                    rule, "PASS", f"Not evaluated: {inputs.skip_reason}", details={"skipped": inputs.skip_reason},
                    model_id=self.judge.model_id, prompt_version=prompt.version,
                )
                continue
            input_hash = hash_inputs(prompt.version, self.judge.model_id, inputs)
            if rule.rule_type in _CACHED_TYPES:
                cached = self._cached(rule, prompt, input_hash)
                if cached is not None:
                    results[rule.rule_id] = cached
                    continue
            calls.append((rule, prompt, inputs, input_hash))
        if calls:
            with ThreadPoolExecutor(max_workers=max(1, min(self.max_concurrency, len(calls)))) as pool:
                for (rule, *_), result in zip(calls, pool.map(lambda c: self._evaluate(*c), calls), strict=True):
                    results[rule.rule_id] = result
        return [results[r.rule_id] for r in rules]

    # One rule ---------------------------------------------------------------------------

    def _evaluate(self, rule: Rule, prompt: Prompt, inputs: Inputs, input_hash: str) -> RuleResult:
        sections = [("FACTS", json.dumps(inputs.facts, indent=1, default=str))]
        if inputs.data:
            sections.append(("DATA", json.dumps(inputs.data, indent=1, default=str)))
        sections.append(("CHECK", check_text(rule)))
        system = f"{SYSTEM}\nThis check:\n{prompt.instructions}"
        transcript: dict[str, Any] = {
            "rule_id": rule.rule_id, "rule_version": rule.version, "prompt_version": prompt.version,
            "model_id": self.judge.model_id, "input_hash": input_hash, "facts": inputs.facts, "data": inputs.data,
        }
        try:
            call = self.judge.ask(system=system, sections=sections, schema=VERDICT_SCHEMA, schema_name="dq_verdict")
        except AIError as error:
            log.warning("AI rule %s: %s", rule.rule_id, error)
            transcript["error"] = str(error)
            saved = self._save(rule, transcript)
            return self._error(rule, prompt, f"Couldn't evaluate: {error}", input_hash=input_hash, saved=saved)
        transcript.update(request=call.request, response=call.response, latency_seconds=round(call.latency_seconds, 2))
        saved = self._save(rule, transcript)
        return self._result(rule, prompt, inputs, input_hash, call, saved)

    def _result(self, rule: Rule, prompt: Prompt, inputs: Inputs, input_hash: str, call: JudgeCall,
                saved: tuple[str, str] | None) -> RuleResult:
        output = call.output
        findings, dropped = checked_findings(output.get("findings") or [], inputs.keys)
        verdict = output["verdict"]
        downgraded = verdict == "FAIL" and not findings
        if downgraded:
            verdict = "WARN"  # a FAIL must be backed by evidence from the inputs
        confidence = min(1.0, max(0.0, float(output.get("confidence") or 0.0)))
        summary = str(output.get("summary") or "").strip()[:500] or f"Verdict {verdict}"
        details: dict[str, Any] = {
            "dropped_findings": dropped,
            "verdict_downgraded": downgraded,
            "latency_seconds": round(call.latency_seconds, 2),
            "usage": call.usage,
            "facts_count": len(inputs.facts),
        }
        if len(json.dumps(inputs.facts, default=str)) <= MAX_DETAIL_FACTS_BYTES:
            details["facts"] = inputs.facts
        if saved:
            details["transcript_uri"] = saved[0]
        return RuleResult(
            rule, status_for(rule, verdict), summary,
            observed=f"{verdict} (confidence {confidence:.2f})", expected="PASS", details=details,
            ai_verdict=verdict, ai_confidence=round(confidence, 3), ai_summary=summary, ai_findings=findings,
            model_id=call.model_id, prompt_version=prompt.version, input_hash=input_hash, cached=False,
            extra_logs=[("ai_transcript", saved[1], saved[0])] if saved else [],
        )

    def _cached(self, rule: Rule, prompt: Prompt, input_hash: str) -> RuleResult | None:
        """The latest answer for the same inputs, prompt and model, if there is one."""
        params = Params()
        try:
            rows = self.engine.store.query(
                "select dq_result_id, ai_verdict, ai_confidence, ai_summary, json_serialize(ai_findings) as ai_findings, "
                f"json_serialize(details) as details from {tables.DQ_STATS} "
                f"where rule_id = {params.add(rule.rule_id)} and input_hash = {params.add(input_hash)} "
                f"and model_id = {params.add(self.judge.model_id)} and prompt_version = {params.add(prompt.version)} "
                "and cached = false and ai_verdict is not null order by evaluated_at desc limit 1",
                params.items,
            )
        except Exception:  # noqa: BLE001 - a cache miss, not a failure
            log.warning("AI rule %s: couldn't look up an earlier answer", rule.rule_id, exc_info=True)
            return None
        if not rows:
            return None
        row = rows[0]
        earlier = _json(row.get("details")) or {}
        uri = earlier.get("transcript_uri")
        summary = row.get("ai_summary") or f"Verdict {row['ai_verdict']}"
        confidence = float(row["ai_confidence"]) if row.get("ai_confidence") is not None else None
        logs = [("ai_transcript", self.transcripts.console_url(uri) if self.transcripts else None, uri)] if uri else []
        return RuleResult(
            rule, status_for(rule, row["ai_verdict"]), summary,
            observed=f"{row['ai_verdict']} (cached)", expected="PASS",
            details={"cached_from": row["dq_result_id"], "transcript_uri": uri},
            ai_verdict=row["ai_verdict"], ai_confidence=confidence, ai_summary=summary,
            ai_findings=_json(row.get("ai_findings")) or [], model_id=self.judge.model_id,
            prompt_version=prompt.version, input_hash=input_hash, cached=True, extra_logs=logs,
        )

    def _error(self, rule: Rule, prompt: Prompt, message: str, *, input_hash: str | None = None,
               saved: tuple[str, str] | None = None) -> RuleResult:
        return RuleResult(
            rule, "ERROR", message[:4000], details={"transcript_uri": saved[0]} if saved else {},
            model_id=self.judge.model_id, prompt_version=prompt.version, input_hash=input_hash, cached=False,
            extra_logs=[("ai_transcript", saved[1], saved[0])] if saved else [],
        )

    def _save(self, rule: Rule, transcript: Mapping[str, Any]) -> tuple[str, str] | None:
        return self.transcripts.save(self.engine.ref, rule.rule_id, transcript) if self.transcripts else None


# Helpers ---------------------------------------------------------------------------------


def status_for(rule: Rule, verdict: str) -> str:
    """A FAIL verdict is FAIL for an error-severity rule and WARN for a warn rule, like deterministic rules."""
    if verdict == "FAIL":
        return "FAIL" if rule.severity == "error" else "WARN"
    return "WARN" if verdict == "WARN" else "PASS"


def checked_findings(findings: Sequence[Mapping[str, Any]], keys: Iterable[str]) -> tuple[list[dict[str, Any]], int]:
    """Keep findings that cite at least one real input key; drop cited keys that don't exist."""
    known = set(keys)
    kept: list[dict[str, Any]] = []
    dropped = 0
    for finding in list(findings)[:MAX_FINDINGS]:
        evidence: list[str] = []
        for item in finding.get("evidence") or []:
            match = _KEY.match(str(item).strip().strip("`'\""))
            if match and match.group(0) in known and match.group(0) not in evidence:
                evidence.append(match.group(0))
        if evidence:
            kept.append({
                "issue": str(finding.get("issue", ""))[:500],
                "evidence": evidence,
                "explanation": str(finding.get("explanation", ""))[:2000],
                "suggested_action": (str(finding["suggested_action"])[:500] if finding.get("suggested_action") else None),
            })
        else:
            dropped += 1
    dropped += max(0, len(findings) - MAX_FINDINGS)
    return kept, dropped


def hash_inputs(prompt_version: str, model_id: str, inputs: Inputs) -> str:
    payload = {"prompt": prompt_version, "model": model_id, "facts": inputs.facts, "data": inputs.data}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def check_text(rule: Rule) -> str:
    text = f"Rule {rule.rule_id}: {rule.name}. Table: {rule.table_name}."
    if rule.description:
        text += f"\n{rule.description}"
    return text


def _json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return None
    return value
