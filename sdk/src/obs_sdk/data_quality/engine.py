"""Evaluates deterministic rules for one pipeline step and records the results.

The pipeline step decides the order (see docs/data-quality-rules.md); the engine evaluates:

- check_headers(): schema_validation against source file headers the step read.
- tag_rows(): every row rule in one pass over the staging table, into a checked table where
  each row lists the rules it failed. quarantine_statement() then moves the bad rows to
  dq.bad_records, in the same transaction as the step's MERGE.
- check_bad_ratio(), check_counts(): batch rules computed from the row pass and the load.
- check_batch(): aggregate_reconciliation, batch custom_sql, and row rule types on typed tables.
- record(): one obs.dq_stats row per result, plus obs.dq_logs links.

Deterministic rules fail closed: if an error-severity rule can't be evaluated, the result is
ERROR and it blocks the step just like a FAIL.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .. import tables
from ..run_logging import StepRef
from . import sql
from .rules import BATCH_TYPES, ROW_TYPES, Rule, contract

log = logging.getLogger(__name__)
MAX_CONTENT = 65000


class DataQualityError(RuntimeError):
    """Blocking rules failed. `results` holds every result of the step."""

    def __init__(self, failures: Sequence[RuleResult], results: Sequence[RuleResult]) -> None:
        self.failures = list(failures)
        self.results = list(results)
        names = "; ".join(f"{r.rule.rule_id} {r.status}: {r.message}" for r in self.failures)
        super().__init__(f"{len(self.failures)} data quality rule(s) blocked the step: {names}")


@dataclass
class RuleResult:
    rule: Rule
    status: str  # PASS, WARN, FAIL, ERROR
    message: str
    observed: str | None = None
    expected: str | None = None
    rows_checked: int | None = None
    rows_failed: int | None = None
    rows_quarantined: int | None = None
    details: dict[str, Any] = field(default_factory=dict)
    statement_id: str | None = None
    sql_text: str | None = None
    evaluated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    dq_result_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    # AI rules only (obs_sdk.ai)
    ai_verdict: str | None = None
    ai_confidence: float | None = None
    ai_summary: str | None = None
    ai_findings: list[dict[str, Any]] | None = None
    model_id: str | None = None
    prompt_version: str | None = None
    input_hash: str | None = None
    cached: bool | None = None
    # Extra obs.dq_logs rows for this result: (log_type, url, reference), e.g. an AI transcript.
    extra_logs: list[tuple[str, str | None, str | None]] = field(default_factory=list)

    @property
    def blocking(self) -> bool:
        if self.rule.severity != "error":
            return False
        if self.status == "FAIL":
            return True
        return self.status == "ERROR" and self.rule.category == "deterministic"


@dataclass
class RowCheck:
    total: int
    bad: int
    results: list[RuleResult]
    statement_id: str | None


def blocking(results: Sequence[RuleResult]) -> list[RuleResult]:
    return [r for r in results if r.blocking]


def raise_if_blocking(results: Sequence[RuleResult], all_results: Sequence[RuleResult] | None = None) -> None:
    failures = blocking(results)
    if failures:
        raise DataQualityError(failures, all_results if all_results is not None else results)


class RuleEngine:
    def __init__(self, store: Any, ref: StepRef, *, run_values: Mapping[str, Any] | None = None) -> None:
        self.store = store
        self.ref = ref
        self.run_values = dict(run_values or {})
        self._pipeline_rules: list[Rule] | None = None

    # Rules ------------------------------------------------------------------------------

    def pipeline_rules(self) -> list[Rule]:
        if self._pipeline_rules is None:
            rows = self.store.query(
                f"select * from {tables.DQ_RULES} where pipeline_id = :pipeline_id",
                [{"name": "pipeline_id", "value": self.ref.pipeline_id}],
            )
            self._pipeline_rules = sorted((Rule.from_row(row) for row in rows), key=lambda r: r.rule_id)
        return self._pipeline_rules

    def step_rules(self) -> list[Rule]:
        """Enabled rules for this step."""
        return [r for r in self.pipeline_rules() if r.step_id == self.ref.step_id and r.enabled]

    # Evaluation -------------------------------------------------------------------------

    def check_headers(self, rule: Rule, headers: Mapping[str, Sequence[str]]) -> RuleResult:
        expected = [entry["name"] for entry in rule.params["contract"]]
        allow_extra = rule.params.get("allow_extra_columns", False)
        mismatched = {}
        for key, actual in headers.items():
            actual = [column.strip().lower() for column in actual]
            ok = actual[: len(expected)] == expected and (allow_extra or len(actual) == len(expected))
            if not ok:
                mismatched[key] = actual
        details = {"expected": expected, "files_checked": len(headers), "mismatched_files": len(mismatched)}
        if not headers:
            return RuleResult(rule, "ERROR", "No source files to check", details=details)
        if mismatched:
            first_key, first = next(iter(mismatched.items()))
            missing = [c for c in expected if c not in first]
            extra = [c for c in first if c not in expected]
            details.update({"first_mismatch": first_key, "actual": first, "missing": missing, "unexpected": extra})
            return RuleResult(
                rule, _fail(rule),
                f"{len(mismatched)} of {len(headers)} files don't match the contract (missing {missing}, unexpected {extra})",
                observed=",".join(first), expected=",".join(expected), rows_checked=len(headers),
                rows_failed=len(mismatched), details=details,
            )
        return RuleResult(rule, "PASS", f"All {len(headers)} files match the contract", observed=",".join(expected),
                          expected=",".join(expected), rows_checked=len(headers), rows_failed=0, details=details)

    def tag_rows(self, rules: Sequence[Rule], *, source_table: str, checked_table: str, key_column: str) -> RowCheck:
        """Evaluate row rules on source_table in one pass, creating checked_table."""
        params = sql.Params()
        statements, _ = sql.tag_statements(
            rules, source_table=source_table, checked_table=checked_table, key_column=key_column,
            contract=self._contract(rules, source_table), params=params,
        )
        self.store.execute_batch(statements, params.with_run_values(statements, self.run_values))
        statement_id = getattr(self.store, "last_statement_id", None)
        counts = self.store.query(sql.count_query(rules, checked_table))[0]
        total, bad = int(counts["total"]), int(counts["bad"] or 0)
        samples: dict[int, list[str]] = {}
        sample_sql = sql.sample_query(rules, checked_table, key_column)
        if sample_sql and bad + sum(int(counts.get(f"rule_{i}") or 0) for i in range(len(rules))):
            for row in self.store.query(sample_sql):
                samples.setdefault(int(row["rule_index"]), []).append(str(row["k"]))
        results = []
        for i, rule in enumerate(rules):
            failing = int(counts.get(f"rule_{i}") or 0)
            quarantined = failing if rule.action == "quarantine" else 0
            if failing:
                verb = "quarantined" if quarantined else "kept (action: keep)"
                message = f"{failing:,} of {total:,} rows failed and were {verb}"
            else:
                message = f"All {total:,} rows passed"
            results.append(
                RuleResult(
                    rule, "WARN" if failing else "PASS", message,
                    observed=str(failing), expected="0", rows_checked=total, rows_failed=failing,
                    rows_quarantined=quarantined, details={"sample_keys": samples.get(i, [])},
                    statement_id=statement_id, sql_text="\n;\n".join(statements),
                )
            )
        return RowCheck(total=total, bad=bad, results=results, statement_id=statement_id)

    def quarantine_statement(self, checked_table: str, *, record_columns: Sequence[str], key_column: str,
                             source_table: str, target_table: str) -> tuple[str, list[dict[str, str]]]:
        """SQL (and its parameters) that inserts checked_table's bad rows into dq.bad_records."""
        statement = sql.quarantine_statement(checked_table, record_columns, key_column)
        values = {
            "dq_pipeline_run_id": self.ref.pipeline_run_id,
            "dq_pipeline_id": self.ref.pipeline_id,
            "dq_step_id": self.ref.step_id,
            "dq_attempt": self.ref.attempt or 1,
            "dq_source_table": source_table,
            "dq_target_table": target_table,
        }
        return statement, [{"name": k, "value": str(v)} for k, v in values.items()]

    def check_bad_ratio(self, rule: Rule, row_check: RowCheck) -> RuleResult:
        limit = float(rule.params["max_pct"])
        pct = 100.0 * row_check.bad / row_check.total if row_check.total else 0.0
        failed = pct > limit
        return RuleResult(
            rule, _fail(rule) if failed else "PASS",
            f"{row_check.bad:,} of {row_check.total:,} rows ({pct:.3f}%) are bad; the limit is {limit:g}%",
            observed=f"{pct:.3f}%", expected=f"<= {limit:g}%", rows_checked=row_check.total,
            rows_failed=row_check.bad, details={"bad_pct": round(pct, 4), "max_pct": limit},
        )

    def check_counts(self, rule: Rule, *, staged: int, inserted: int, updated: int, quarantined: int) -> RuleResult:
        accounted = inserted + updated + quarantined
        tolerance = int(rule.params.get("tolerance_rows", 0))
        difference = staged - accounted
        details = {"staged": staged, "inserted": inserted, "updated": updated, "quarantined": quarantined, "difference": difference}
        if abs(difference) > tolerance:
            return RuleResult(rule, _fail(rule), f"{difference:+,} rows unaccounted for: staged {staged:,}, loaded or "
                              f"quarantined {accounted:,}", observed=str(accounted), expected=str(staged),
                              rows_checked=staged, rows_failed=abs(difference), details=details)
        return RuleResult(rule, "PASS", f"All {staged:,} staged rows were inserted ({inserted:,}), updated ({updated:,}) "
                          f"or quarantined ({quarantined:,})", observed=str(accounted), expected=str(staged),
                          rows_checked=staged, rows_failed=0, details=details)

    def check_batch(self, rule: Rule) -> RuleResult:
        """Rules that run their own query: reconciliation, batch custom_sql, row types on typed tables."""
        try:
            if rule.rule_type == "aggregate_reconciliation":
                return self._reconcile(rule)
            if rule.rule_type == "custom_sql":
                return self._custom_batch(rule)
            if rule.rule_type in ROW_TYPES:
                return self._row_rule_as_batch(rule)
        except Exception as error:  # noqa: BLE001 - recorded as an ERROR result
            log.warning("Rule %s couldn't be evaluated", rule.rule_id, exc_info=True)
            return RuleResult(rule, "ERROR", f"Couldn't evaluate: {type(error).__name__}: {error}"[:4000])
        raise ValueError(f"{rule.rule_id}: {rule.rule_type} isn't evaluated by check_batch")

    def check_step(self) -> list[RuleResult]:
        """Evaluate every enabled deterministic rule of the step with check_batch (a validate step).

        A rule type that can't be evaluated on its own (e.g. schema_validation, which needs the
        source files) is an ERROR result, so a misplaced rule blocks instead of being skipped.
        """
        results = []
        for rule in self.step_rules():
            if rule.category != "deterministic":
                continue
            try:
                results.append(self.check_batch(rule))
            except ValueError as error:
                results.append(self.error_result(rule, error))
        return results

    def error_result(self, rule: Rule, error: BaseException) -> RuleResult:
        return RuleResult(rule, "ERROR", f"Couldn't evaluate: {type(error).__name__}: {error}"[:4000])

    def _reconcile(self, rule: Rule) -> RuleResult:
        params = sql.Params()
        summary_sql, worst_sql = sql.reconciliation_queries(rule, params)
        summary = self.store.query(summary_sql, params.with_run_values(summary_sql, self.run_values))[0]
        statement_id = getattr(self.store, "last_statement_id", None)
        groups, mismatched = int(summary["groups_checked"] or 0), int(summary["groups_mismatched"] or 0)
        totals = {
            m["target"]: {"target": _number(summary.get(f"target_{i}")), "source": _number(summary.get(f"source_{i}"))}
            for i, m in enumerate(rule.params["measures"])
        }
        details: dict[str, Any] = {"totals": totals, "groups_checked": groups}
        if groups == 0:
            return RuleResult(rule, _fail(rule), "No rows to reconcile (both sides are empty)", observed="0 groups",
                              expected="> 0 groups", rows_checked=0, rows_failed=0, details=details,
                              statement_id=statement_id, sql_text=summary_sql)
        if mismatched:
            worst = self.store.query(worst_sql, params.with_run_values(worst_sql, self.run_values))
            details["worst_groups"] = [{k: _number(v) if k.startswith(("target_", "source_")) else str(v) for k, v in row.items()}
                                       for row in worst]
            return RuleResult(rule, _fail(rule), f"{mismatched} of {groups} groups don't match {rule.params['source_table']}",
                              observed=f"{mismatched} mismatched groups", expected="0", rows_checked=groups,
                              rows_failed=mismatched, details=details, statement_id=statement_id, sql_text=summary_sql)
        return RuleResult(rule, "PASS", f"All {groups} groups match {rule.params['source_table']}", observed="0 mismatched groups",
                          expected="0", rows_checked=groups, rows_failed=0, details=details,
                          statement_id=statement_id, sql_text=summary_sql)

    def _custom_batch(self, rule: Rule) -> RuleResult:
        query = rule.params["failing_rows_sql"]
        params = sql.Params()
        row = self.store.query(query, params.with_run_values(query, self.run_values))[0]
        failing = int(next(iter(row.values())) or 0)
        return self._count_result(rule, failing, None, query)

    def _row_rule_as_batch(self, rule: Rule) -> RuleResult:
        params = sql.Params()
        query = sql.batch_row_rule_query(rule, params)
        row = self.store.query(query, params.with_run_values(query, self.run_values))[0]
        return self._count_result(rule, int(row["failing"] or 0), int(row["checked"] or 0), query)

    def _count_result(self, rule: Rule, failing: int, checked: int | None, query: str) -> RuleResult:
        allowed = int(rule.params.get("max_failing_rows", 0))
        statement_id = getattr(self.store, "last_statement_id", None)
        status = _fail(rule) if failing > allowed else "PASS"
        of = f" of {checked:,}" if checked is not None else ""
        return RuleResult(rule, status, f"{failing:,}{of} rows fail; up to {allowed:,} allowed", observed=str(failing),
                          expected=f"<= {allowed}", rows_checked=checked, rows_failed=failing,
                          statement_id=statement_id, sql_text=query)

    def _contract(self, rules: Sequence[Rule], table: str) -> list[dict[str, Any]]:
        if any(rule.rule_type == "type_check" for rule in rules):
            return contract(self.pipeline_rules(), table)
        return []

    # Recording --------------------------------------------------------------------------

    def record(self, results: Sequence[RuleResult], links: Sequence[tuple[str, str]] = ()) -> None:
        """Write results to obs.dq_stats and their links to obs.dq_logs (one transaction).

        links: (log_type, url) pairs for the task attempt, e.g. its Airflow UI and CloudWatch logs.
        """
        if not results:
            return
        now = datetime.now(timezone.utc)
        stats, logs = [], []
        for result in results:
            rule = result.rule
            stats.append(
                {
                    "dq_result_id": result.dq_result_id,
                    "pipeline_run_id": self.ref.pipeline_run_id,
                    "pipeline_id": self.ref.pipeline_id,
                    "run_id": self.ref.run_id,
                    "step_id": self.ref.step_id,
                    "attempt": self.ref.attempt or 1,
                    "rule_id": rule.rule_id,
                    "rule_version": rule.version,
                    "rule_type": rule.rule_type,
                    "category": rule.category,
                    "severity": rule.severity,
                    "table_name": rule.table_name,
                    "status": result.status,
                    "message": result.message[:4000],
                    "observed_value": _short(result.observed),
                    "expected_value": _short(result.expected),
                    "rows_checked": result.rows_checked,
                    "rows_failed": result.rows_failed,
                    "rows_quarantined": result.rows_quarantined,
                    "details": json.loads(json.dumps(result.details, default=str)),
                    "evaluated_at": result.evaluated_at,
                    "ai_verdict": result.ai_verdict,
                    "ai_confidence": result.ai_confidence,
                    "ai_summary": _short(result.ai_summary, 4000),
                    "ai_findings": json.loads(json.dumps(result.ai_findings, default=str)) if result.ai_findings is not None else None,
                    "model_id": result.model_id,
                    "prompt_version": result.prompt_version,
                    "input_hash": result.input_hash,
                    "cached": result.cached,
                }
            )
            for log_type, url in links:
                logs.append(_log_row(result, log_type, url=url, created_at=now))
            for log_type, url, reference in result.extra_logs:
                logs.append(_log_row(result, log_type, url=url, reference=reference, created_at=now))
            if result.statement_id or result.sql_text:
                logs.append(_log_row(result, "redshift_query", reference=result.statement_id,
                                     content=(result.sql_text or "")[:MAX_CONTENT] or None, created_at=now))
        self.store.insert({tables.DQ_STATS: stats, tables.DQ_LOGS: logs})


def _log_row(result: RuleResult, log_type: str, *, url: str | None = None, reference: str | None = None,
             content: str | None = None, created_at: datetime) -> dict[str, Any]:
    return {"dq_result_id": result.dq_result_id, "log_type": log_type, "url": url, "reference": reference,
            "content": content, "created_at": created_at}


def _fail(rule: Rule) -> str:
    return "FAIL" if rule.severity == "error" else "WARN"


def _short(value: str | None, limit: int = 500) -> str | None:
    return None if value is None else str(value)[:limit]


def _number(value: Any) -> Any:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return str(value)


__all__ = [
    "BATCH_TYPES",
    "DataQualityError",
    "RowCheck",
    "RuleEngine",
    "RuleResult",
    "blocking",
    "raise_if_blocking",
]
