"""Inputs for each AI check: aggregates computed in Redshift, plus context such as SQL and definitions.

The model never sees rows. Each profile returns Inputs:
- facts: flat {key: value} of numbers computed here (differences, percentages, z-scores) and
  context the pipeline controls (business definitions, SQL, documentation).
- data: text that comes from source data (raw category values), sent to the model in its own
  section and treated as data only.

Value labels from source data are used in fact keys only if they're simple words (letters,
digits, '_' or '-', up to 40 characters). Other values get a placeholder label, and the raw value
(truncated) goes to `data`.
"""

from __future__ import annotations

import hashlib
import math
import re
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

from .. import tables
from ..data_quality.sql import NUMERIC_PATTERN, Params, regex_literal

_SIMPLE_LABEL = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
_MAX_GROUPS = 20


class AIInputError(RuntimeError):
    """The inputs for an AI check couldn't be computed (missing context, no data)."""


@dataclass
class Inputs:
    facts: dict[str, Any]
    data: dict[str, Any] = field(default_factory=dict)
    skip_reason: str | None = None  # set when there's nothing to judge yet (e.g. no history)

    @property
    def keys(self) -> set[str]:
        return set(self.facts) | set(self.data)


class Profiler:
    """Runs profile SQL for one step's AI rules. Run values (e.g. order_date) are query parameters."""

    def __init__(self, store: Any, *, pipeline_id: str, pipeline_run_id: str, run_values: Mapping[str, Any],
                 context: Mapping[str, Any] | None = None) -> None:
        self.store = store
        self.pipeline_id = pipeline_id
        self.pipeline_run_id = pipeline_run_id
        self.run_values = {**run_values, "pipeline_run_id": pipeline_run_id}
        self.context = dict(context or {})

    def profile(self, rule: Any) -> Inputs:
        handler = {
            "ai_logic_adherence": self.logic,
            "ai_integrity_review": self.integrity,
            "ai_variance": self.variance,
            "ai_distribution_drift": self.drift,
        }.get(rule.rule_type)
        if handler is None:
            raise AIInputError(f"{rule.rule_type} isn't an AI check")
        return handler(rule)

    # Queries ----------------------------------------------------------------------------

    def query(self, sql: str, params: Params | None = None) -> list[dict[str, Any]]:
        params = params or Params()
        return self.store.query(sql, params.with_run_values(sql, self.run_values))

    def run_date(self, rule: Any) -> date:
        name = rule.params.get("date_run_value", "order_date")
        value = self.run_values.get(name)
        if value is None:
            raise AIInputError(f"{rule.rule_id}: the run has no value {name!r} (params.date_run_value)")
        return value if isinstance(value, date) else date.fromisoformat(str(value))

    # ai_logic_adherence -----------------------------------------------------------------

    def logic(self, rule: Any) -> Inputs:
        p = rule.params
        model = p["dbt_model"]
        info = (self.context.get("dbt_models") or {}).get(model) or {}
        compiled = info.get("compiled_sql")
        if not compiled:
            raise AIInputError(f"No compiled SQL for dbt model {model!r}; pass the dbt step's results to the AI step")
        params = Params()
        rows = self.query(
            f"select step_business_name, business_definition from {tables.JOB_INVENTORY} "
            f"where pipeline_id = {params.add(self.pipeline_id)} and step_id = {params.add(p['definition_step'])}",
            params,
        )
        if not rows or not rows[0].get("business_definition"):
            raise AIInputError(f"No business_definition for step {p['definition_step']!r} in the job inventory")
        facts: dict[str, Any] = {
            "business_definition": rows[0]["business_definition"],
            "transformation_sql": placeholders(compiled, self.run_values),
            "output_table": rule.table_name,
        }
        docs = info.get("docs") or {}
        if docs.get("description"):
            facts["model_docs.description"] = docs["description"]
        for column, text in (docs.get("columns") or {}).items():
            facts[f"model_docs.columns.{column}"] = text
        for table, source in (docs.get("sources") or {}).items():
            for column, text in (source.get("columns") or {}).items():
                facts[f"source_docs.{table}.{column}"] = text
        for table in [*p.get("input_tables", []), rule.table_name]:
            schema, name = table.split(".")
            params = Params()
            columns = self.query(
                "select column_name, data_type from information_schema.columns "
                f"where table_schema = {params.add(schema)} and table_name = {params.add(name)} order by ordinal_position",
                params,
            )
            facts[f"columns.{table}"] = ", ".join(f"{c['column_name']} {c['data_type']}" for c in columns)
        return Inputs(facts)

    # ai_integrity_review ----------------------------------------------------------------

    def integrity(self, rule: Any) -> Inputs:
        p = rule.params
        facts: dict[str, Any] = {}
        data: dict[str, Any] = {}
        layers = p["layers"]
        for layer in layers:
            name = layer["name"]
            where = f" where {layer['filter']}" if layer.get("filter") else ""
            measures = ", ".join(f"{expr} as {m}" for m, expr in layer["measures"].items())
            row = self.query(f"select {measures} from {layer['table']}{where}")[0]
            facts[f"layer_definitions.{name}"] = (
                f"{layer['table']}{where}; " + "; ".join(f"{m} = {expr}" for m, expr in layer["measures"].items())
            )
            for m in layer["measures"]:
                facts[f"{name}.{m}"] = number(row.get(m))

        quarantine = p.get("quarantine") or {}
        attempt_filter = (
            f"pipeline_run_id = cast(:pipeline_run_id as varchar(500)) and attempt = "
            f"(select max(attempt) from {tables.BAD_RECORDS} where pipeline_run_id = cast(:pipeline_run_id as varchar(500)))"
        )
        q_measures = ["count(*) as q_rows"]
        if quarantine.get("amount_field"):
            value = f"json_extract_path_text(json_serialize(record), '{quarantine['amount_field']}')"
            q_measures.append(
                f"sum(case when {value} ~ {regex_literal(NUMERIC_PATTERN)} then cast({value} as decimal(38,8)) end) as q_amount"
            )
        q = self.query(f"select {', '.join(q_measures)} from {tables.BAD_RECORDS} where {attempt_filter}")[0]
        facts["quarantine.rows"] = number(q.get("q_rows")) or 0
        if "q_amount" in q:
            facts["quarantine.amount"] = number(q.get("q_amount")) or 0

        for previous, layer in zip(layers, layers[1:]):
            a, b = previous["name"], layer["name"]
            for m in layer["measures"]:
                if m not in previous["measures"]:
                    continue
                left, right = facts.get(f"{a}.{m}"), facts.get(f"{b}.{m}")
                if left is None or right is None:
                    continue
                facts[f"diff.{a}_to_{b}.{m}"] = number(left - right)
                facts[f"diff.{a}_to_{b}.{m}_pct"] = pct(left - right, left)
                if layer.get("after_quarantine") and f"quarantine.{m}" in facts:
                    facts[f"unexplained.{a}_to_{b}.{m}"] = number(left - right - facts[f"quarantine.{m}"])

        params = Params()
        by_rule = self.query(
            f"select rule_id, max(rows_quarantined) as n from {tables.DQ_STATS} "
            "where pipeline_run_id = cast(:pipeline_run_id as varchar(500)) and rows_quarantined > 0 group by rule_id order by rule_id",
            params,
        )
        for row in by_rule:
            facts[f"quarantine.by_rule.{row['rule_id']}"] = number(row["n"])

        breakdown_table = quarantine.get("breakdown_table")
        for column in quarantine.get("breakdown", []):
            value = f"json_extract_path_text(json_serialize(record), '{column}')"
            bad = {_raw(r["v"]): number(r["n"]) for r in self.query(
                f"select {value} as v, count(*) as n from {tables.BAD_RECORDS} where {attempt_filter} group by 1"
            )}
            totals = {}
            if breakdown_table:
                totals = {_raw(r["v"]): number(r["n"]) for r in self.query(
                    f"select {column} as v, count(*) as n from {breakdown_table} group by 1"
                )}
            ranked = sorted(set(bad) | set(totals), key=lambda v: (-(bad.get(v) or 0), -(totals.get(v) or 0), str(v)))
            total_bad = sum(bad.values()) or 0
            for raw in ranked[:_MAX_GROUPS]:
                label = labelled(raw, f"quarantine.by_{column}", data)
                key = f"quarantine.by_{column}.{label}"
                facts[f"{key}.rows"] = bad.get(raw, 0)
                if total_bad:
                    facts[f"{key}.share_of_quarantine_pct"] = pct(bad.get(raw, 0), total_bad)
                if raw in totals:
                    facts[f"{key}.total_rows"] = totals[raw]
                    facts[f"{key}.quarantine_rate_pct"] = pct(bad.get(raw, 0), totals[raw])

        results = self.query(
            f"select rule_id, step_id, status, rows_failed, evaluated_at from {tables.DQ_STATS} "
            "where pipeline_run_id = cast(:pipeline_run_id as varchar(500)) and category = 'deterministic' order by evaluated_at"
        )
        for row in results:  # the latest evaluation of each rule wins
            facts[f"deterministic.{row['rule_id']}.status"] = row["status"]
            facts[f"deterministic.{row['rule_id']}.rows_failed"] = number(row["rows_failed"])
        return Inputs(facts, data)

    # ai_variance ------------------------------------------------------------------------

    def variance(self, rule: Any) -> Inputs:
        p = rule.params
        today = self.run_date(rule)
        date_col = p["date_column"]
        runs = int(p.get("history_runs", 7))
        history_table = p.get("history_table", rule.table_name)
        lookback = max(runs * 4, 30)
        date_param = p.get("date_run_value", "order_date")
        metrics = p["metrics"]
        select = ", ".join(f"{expr} as {name}" for name, expr in metrics.items())
        today_row = self.query(
            f"select {select} from {rule.table_name} where {date_col} = cast(:{date_param} as date)"
        )[0]
        history = self.query(
            f"select {date_col} as d, {select} from {history_table} where {date_col} < cast(:{date_param} as date) "
            f"and {date_col} >= dateadd(day, -{lookback}, cast(:{date_param} as date)) group by 1 order by 1 desc limit {runs}"
        )
        dates = [_as_date(r["d"]) for r in history]
        facts: dict[str, Any] = {"history.runs": len(history)}
        data: dict[str, Any] = {}
        facts.update(calendar_facts(today, dates, p.get("holidays") or {}))
        if len(history) < 2:
            return Inputs(facts, skip_reason=f"Only {len(history)} earlier runs to compare with (needs 2)")
        for name in metrics:
            facts.update(series_facts(name, number(today_row.get(name)), [(d, number(r.get(name))) for d, r in zip(dates, history)], today))

        group_by, group_metrics = p.get("group_by"), p.get("group_metrics") or {}
        if group_by and group_metrics:
            gselect = ", ".join(f"{expr} as {name}" for name, expr in group_metrics.items())
            today_groups = {_raw(r["g"]): r for r in self.query(
                f"select {group_by} as g, {gselect} from {rule.table_name} where {date_col} = cast(:{date_param} as date) group by 1"
            )}
            params = Params()
            past = self.query(
                f"select {date_col} as d, {group_by} as g, {gselect} from {history_table} "
                f"where {date_col} >= cast({params.add(min(dates).isoformat())} as date) and {date_col} < cast(:{date_param} as date) group by 1, 2",
                params,
            )
            by_group: dict[Any, list[tuple[date, dict]]] = {}
            for r in past:
                by_group.setdefault(_raw(r["g"]), []).append((_as_date(r["d"]), r))
            for raw in sorted(set(today_groups) | set(by_group), key=str)[:_MAX_GROUPS]:
                label = labelled(raw, f"group.{group_by}", data)
                series = sorted(by_group.get(raw, []), key=lambda x: x[0], reverse=True)
                for name in group_metrics:
                    value = number((today_groups.get(raw) or {}).get(name))
                    points = [(d, number(r.get(name))) for d, r in series]
                    facts.update(series_facts(f"group.{label}.{name}", value, points, today, brief=True))
        return Inputs(facts, data)

    # ai_distribution_drift --------------------------------------------------------------

    def drift(self, rule: Any) -> Inputs:
        p = rule.params
        today = self.run_date(rule)
        date_col, table = p["date_column"], rule.table_name
        date_param = p.get("date_run_value", "order_date")
        runs, top_n = int(p.get("history_runs", 7)), int(p.get("top_n", 10))
        lookback = max(runs * 4, 30)
        rows = self.query(
            f"select distinct {date_col} as d from {table} where {date_col} < cast(:{date_param} as date) "
            f"and {date_col} >= dateadd(day, -{lookback}, cast(:{date_param} as date)) order by 1 desc limit {runs}"
        )
        dates = sorted(_as_date(r["d"]) for r in rows)
        facts: dict[str, Any] = {"baseline.runs": len(dates), "baseline.dates": ", ".join(d.isoformat() for d in dates)}
        data: dict[str, Any] = {}
        if len(dates) < 2:
            return Inputs(facts, skip_reason=f"Only {len(dates)} earlier runs for a baseline (needs 2)")
        lo = dates[0].isoformat()
        today_rows = number(self.query(
            f"select count(*) as n from {table} where {date_col} = cast(:{date_param} as date)"
        )[0]["n"]) or 0
        facts["today.rows"] = today_rows
        if today_rows == 0:
            return Inputs(facts, skip_reason="No rows for the run's date")
        facts["baseline.method"] = "median of the daily values over the baseline dates, so one unusual day doesn't move it"
        for column in p.get("categorical", []):
            params = Params()
            counts = self.query(
                f"select {date_col} as d, {column} as v, count(*) as n from {table} "
                f"where {date_col} >= cast({params.add(lo)} as date) and {date_col} <= cast(:{date_param} as date) group by 1, 2",
                params,
            )
            by_day: dict[date, dict[Any, int]] = {}
            for r in counts:
                by_day.setdefault(_as_date(r["d"]), {})[_raw(r["v"])] = number(r["n"]) or 0
            today_counts = by_day.pop(today, {})
            day_totals = {d: sum(c.values()) for d, c in by_day.items()}
            today_total = sum(today_counts.values())
            values = set(today_counts) | {v for c in by_day.values() for v in c}
            shares = {}
            for v in values:
                daily = [pct(by_day[d].get(v, 0), day_totals[d]) or 0.0 for d in by_day if day_totals[d]]
                shares[v] = (pct(today_counts.get(v, 0), today_total) or 0.0, round(statistics.median(daily), 3) if daily else 0.0)
            ranked = sorted(shares, key=lambda v: -max(shares[v]))
            new = [v for v in values if today_counts.get(v) and not any(c.get(v) for c in by_day.values())]
            gone = [v for v in values if not today_counts.get(v) and any(c.get(v) for c in by_day.values())]
            for raw in ranked[:top_n]:
                label = labelled(raw, column, data)
                today_pct, base_pct = shares[raw]
                facts[f"{column}.{label}.today_pct"] = today_pct
                facts[f"{column}.{label}.baseline_pct"] = base_pct
                facts[f"{column}.{label}.change_pts"] = round(today_pct - base_pct, 3)
            if len(ranked) > top_n:
                rest = ranked[top_n:]
                facts[f"{column}.other_values.today_pct"] = round(sum(shares[v][0] for v in rest), 3)
                facts[f"{column}.other_values.baseline_pct"] = round(sum(shares[v][1] for v in rest), 3)
            facts[f"{column}.distinct_today"] = len([v for v in today_counts if today_counts[v]])
            facts[f"{column}.distinct_baseline"] = len({v for c in by_day.values() for v in c if c[v]})
            facts[f"{column}.new_values"] = ", ".join(labelled(v, column, data) for v in sorted(new, key=str)[:top_n]) or "none"
            facts[f"{column}.vanished_values"] = ", ".join(labelled(v, column, data) for v in sorted(gone, key=str)[:top_n]) or "none"

        by = p.get("numeric_by")
        stat_names = ("p50", "p90", "p99", "mean")
        for column in p.get("numeric", []):
            # Exact percentiles: Redshift limits the number of groups for approximate ones, and
            # (day, group) pairs over the baseline can exceed it.
            stats = (
                f"percentile_cont(0.5) within group (order by {column}) as p50, "
                f"percentile_cont(0.9) within group (order by {column}) as p90, "
                f"percentile_cont(0.99) within group (order by {column}) as p99, "
                f"avg({column}::float8) as mean, count(*) as n"
            )
            for scope, group in [("overall", None)] + ([(f"by_{by}", by)] if by else []):
                params = Params()
                g_select, g_group = (f", {group} as g", ", 2") if group else ("", "")
                rows = self.query(
                    f"select {date_col} as d{g_select}, {stats} from {table} "
                    f"where {date_col} >= cast({params.add(lo)} as date) and {date_col} <= cast(:{date_param} as date) group by 1{g_group}",
                    params,
                )
                today_stats: dict[Any, dict[str, Any]] = {}
                daily: dict[Any, list[dict[str, Any]]] = {}
                for r in rows:
                    key = _raw(r["g"]) if group else None
                    if _as_date(r["d"]) == today:
                        today_stats[key] = r
                    else:
                        daily.setdefault(key, []).append(r)
                for raw in sorted(set(today_stats) | set(daily), key=str)[:_MAX_GROUPS]:
                    prefix = f"{column}.{scope}" if group is None else f"{column}.{scope}.{labelled(raw, by, data)}"
                    for stat in stat_names:
                        t = number((today_stats.get(raw) or {}).get(stat))
                        values = [v for v in (number(r.get(stat)) for r in daily.get(raw, [])) if isinstance(v, (int, float))]
                        b = number(statistics.median(values)) if values else None
                        facts[f"{prefix}.{stat}.today"] = t
                        facts[f"{prefix}.{stat}.baseline"] = b
                        if t is not None and b:
                            facts[f"{prefix}.{stat}.ratio"] = round(t / b, 3)
                    facts[f"{prefix}.rows_today"] = number((today_stats.get(raw) or {}).get("n")) or 0
        return Inputs(facts, data)


# Helpers ---------------------------------------------------------------------------------


def number(value: Any) -> Any:
    """Data API values arrive as text for decimals; return int or float (None stays None)."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    try:
        result = float(value)
    except (TypeError, ValueError):
        return value
    if math.isfinite(result) and result.is_integer() and "." not in str(value) and "e" not in str(value).lower():
        return int(result)
    return round(result, 4)


def pct(part: Any, whole: Any) -> float | None:
    if part is None or not whole:
        return None
    return round(100.0 * part / whole, 3)


def labelled(raw: Any, scope: str, data: dict[str, Any]) -> str:
    """A key-safe label for a value from source data; the raw value goes to `data` if needed."""
    if raw is None:
        return "null"
    text = str(raw)
    if _SIMPLE_LABEL.match(text):
        return text
    label = "value_" + hashlib.sha1(text.encode()).hexdigest()[:8]
    data[f"labels.{scope}.{label}"] = text[:100]
    return label


def placeholders(sql: str, run_values: Mapping[str, Any]) -> str:
    """Replace the run's values in compiled SQL with :name, so the SQL (and its hash) is the same every run."""
    for name, value in sorted(run_values.items(), key=lambda item: -len(str(item[1]))):
        if value is not None and len(str(value)) >= 4:
            sql = sql.replace(f"'{value}'", f":{name}").replace(str(value), f":{name}")
    return sql


def calendar_facts(today: date, history: Sequence[date], holidays: Mapping[str, str]) -> dict[str, Any]:
    def describe(d: date) -> str:
        notes = [d.strftime("%A")]
        if d.weekday() >= 5:
            notes.append("weekend")
        if (d + timedelta(days=1)).month != d.month:
            notes.append("month end")
        if holidays.get(d.isoformat()):
            notes.append(str(holidays[d.isoformat()])[:60])
        return ", ".join(notes)

    return {
        "calendar.today": f"{today.isoformat()} ({describe(today)})",
        "calendar.history_dates": "; ".join(f"{d.isoformat()} ({describe(d)})" for d in sorted(history)),
    }


def series_facts(name: str, value: Any, history: Sequence[tuple[date, Any]], today: date, *, brief: bool = False) -> dict[str, Any]:
    """Today's value against its history: median, spread, percent change and z-score."""
    values = [v for _, v in history if isinstance(v, (int, float))]
    facts: dict[str, Any] = {f"{name}.today": value}
    if not values or not isinstance(value, (int, float)):
        facts[f"{name}.history_runs"] = len(values)
        return facts
    median = statistics.median(values)
    mean = statistics.fmean(values)
    stdev = statistics.stdev(values) if len(values) >= 2 else None
    facts[f"{name}.history_median"] = number(median)
    facts[f"{name}.pct_vs_median"] = pct(value - median, median)
    facts[f"{name}.zscore"] = round((value - mean) / stdev, 2) if stdev else None
    if not brief:
        facts[f"{name}.history_mean"] = number(mean)
        facts[f"{name}.history_stdev"] = number(stdev) if stdev is not None else None
        facts[f"{name}.history_min"] = number(min(values))
        facts[f"{name}.history_max"] = number(max(values))
        same = next(((d, v) for d, v in history if d.weekday() == today.weekday() and isinstance(v, (int, float))), None)
        if same:
            facts[f"{name}.same_weekday_date"] = same[0].isoformat()
            facts[f"{name}.pct_vs_same_weekday"] = pct(value - same[1], same[1])
    return facts


def _raw(value: Any) -> Any:
    """Normalize a grouped value: empty strings (Redshift's JSON null) become None."""
    return None if value == "" else value


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])
