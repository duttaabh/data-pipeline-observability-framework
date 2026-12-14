"""Data quality rule definitions: the YAML format, validation, and loading into obs.dq_rules.

One file per pipeline, config/dq_rules/<pipeline_id>.yml:

    pipeline: orders_pipeline
    rules:
      - id: orders_amount_range          # unique across all pipelines
        step: cleanse_conform            # the task that runs the rule
        table: staging.orders
        type: value_range
        name: Order amount is plausible
        params: {column: amount, min: 0, max: 1000000}

The full specification is in docs/data-quality-rules.md.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from .. import tables
from ..store.base import ObsStore

ROW_TYPES = frozenset(
    {"type_check", "not_null", "accepted_values", "value_range", "regex", "referential_integrity", "duplicate_key"}
)
BATCH_TYPES = frozenset({"schema_validation", "source_to_target_count", "bad_record_ratio", "aggregate_reconciliation"})
AI_TYPES = frozenset({"ai_logic_adherence", "ai_integrity_review", "ai_variance", "ai_distribution_drift"})
RULE_TYPES = ROW_TYPES | BATCH_TYPES | AI_TYPES | {"custom_sql"}

_RULE_ID = re.compile(r"^[a-z0-9_]{1,100}$")
_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")
_TABLE = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
CONTRACT_TYPE = re.compile(r"^(integer|bigint|boolean|date|timestamp|decimal\((\d+),(\d+)\)|varchar\((\d+)\))$")
_RULE_KEYS = {"id", "step", "table", "type", "name", "description", "columns", "params", "severity", "action", "enabled", "owner"}


class RuleError(ValueError):
    """A rules file is invalid. The message lists every problem found."""


@dataclass(frozen=True)
class Rule:
    rule_id: str
    pipeline_id: str
    step_id: str
    table_name: str
    rule_type: str
    name: str
    severity: str
    action: str
    columns: tuple[str, ...] = ()
    params: Mapping[str, Any] = field(default_factory=dict)
    description: str | None = None
    enabled: bool = True
    owner: str | None = None

    @property
    def category(self) -> str:
        return "ai" if self.rule_type in AI_TYPES else "deterministic"

    @property
    def scope(self) -> str:
        if self.rule_type in ROW_TYPES or (self.rule_type == "custom_sql" and "row_condition" in self.params):
            return "row"
        return "batch"

    @property
    def version(self) -> str:
        """Hash of everything that affects evaluation, recorded with each result."""
        definition = {
            "table": self.table_name,
            "type": self.rule_type,
            "columns": list(self.columns),
            "params": self.params,
            "severity": self.severity,
            "action": self.action,
        }
        return hashlib.sha256(json.dumps(definition, sort_keys=True, default=str).encode()).hexdigest()[:12]

    def to_row(self, loaded_at: datetime) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "pipeline_id": self.pipeline_id,
            "step_id": self.step_id,
            "table_name": self.table_name,
            "rule_name": self.name,
            "description": self.description,
            "category": self.category,
            "rule_type": self.rule_type,
            "scope": self.scope,
            "rule_columns": list(self.columns),
            "params": dict(self.params),
            "severity": self.severity,
            "action": self.action,
            "enabled": self.enabled,
            "version": self.version,
            "owner": self.owner,
            "loaded_at": loaded_at,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Rule:
        """Build a rule from an obs.dq_rules row (SUPER columns arrive as JSON text from the Data API)."""
        return cls(
            rule_id=row["rule_id"],
            pipeline_id=row["pipeline_id"],
            step_id=row["step_id"],
            table_name=row["table_name"],
            rule_type=row["rule_type"],
            name=row["rule_name"],
            severity=row["severity"],
            action=row["action"],
            columns=tuple(_json(row.get("rule_columns")) or ()),
            params=_json(row.get("params")) or {},
            description=row.get("description"),
            enabled=bool(row.get("enabled", True)),
            owner=row.get("owner"),
        )


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


# Loading and validation ----------------------------------------------------------------


def parse_rule_file(data: Any, *, source: str = "<rules>", inventory_steps: Iterable[str] | None = None) -> list[Rule]:
    errors: list[str] = []
    if not isinstance(data, Mapping) or set(data) - {"pipeline", "rules"}:
        raise RuleError(f"Invalid rules in {source}:\n  - file: must have only 'pipeline' and 'rules'")
    pipeline_id = data.get("pipeline")
    if not isinstance(pipeline_id, str) or not pipeline_id:
        errors.append("pipeline: is required")
    raw_rules = data.get("rules")
    if not isinstance(raw_rules, list):
        errors.append("rules: must be a list")
        raw_rules = []
    steps = set(inventory_steps) if inventory_steps is not None else None

    rules: list[Rule] = []
    for index, raw in enumerate(raw_rules):
        where = f"rules[{index}]"
        if not isinstance(raw, Mapping):
            errors.append(f"{where}: must be a mapping")
            continue
        problems: list[str] = []
        rule = _parse_rule(raw, pipeline_id or "", problems)
        if steps is not None and rule.step_id and rule.step_id not in steps:
            problems.append(f"step {rule.step_id!r} isn't a step of {pipeline_id} in the job inventory")
        errors.extend(f"{where} ({raw.get('id', '?')}): {problem}" for problem in problems)
        rules.append(rule)

    ids = [rule.rule_id for rule in rules]
    errors.extend(f"rule id {rule_id!r} is used more than once" for rule_id in sorted({i for i in ids if ids.count(i) > 1}))
    for rule in rules:
        if rule.rule_type == "type_check" and not _contract_for(rules, rule.table_name):
            errors.append(f"{rule.rule_id}: type_check needs a schema_validation rule with a contract for {rule.table_name}")
    if errors:
        raise RuleError(f"Invalid rules in {source}:\n  - " + "\n  - ".join(errors))
    return rules


def load_rule_file(path: str | Path, inventory_steps: Iterable[str] | None = None) -> list[Rule]:
    path = Path(path)
    with path.open(encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    rules = parse_rule_file(data, source=str(path), inventory_steps=inventory_steps)
    if isinstance(data, Mapping) and data.get("pipeline") != path.stem:
        raise RuleError(f"Invalid rules in {path}:\n  - pipeline {data.get('pipeline')!r} must match the file name {path.stem!r}")
    return rules


def load_rules_dir(directory: str | Path, inventory: Mapping[str, Iterable[str]] | None = None) -> dict[str, list[Rule]]:
    """Rules by pipeline. With `inventory` (pipeline ID -> step IDs), steps are checked against it."""
    directory = Path(directory)
    by_pipeline: dict[str, list[Rule]] = {}
    for path in sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")]):
        if inventory is not None and path.stem not in inventory:
            raise RuleError(f"Invalid rules in {path}:\n  - pipeline {path.stem!r} isn't in the job inventory")
        by_pipeline[path.stem] = load_rule_file(path, inventory.get(path.stem) if inventory is not None else None)
    all_ids = [rule.rule_id for rules in by_pipeline.values() for rule in rules]
    duplicates = sorted({i for i in all_ids if all_ids.count(i) > 1})
    if duplicates:
        raise RuleError(f"Rule IDs used in more than one pipeline: {duplicates}")
    return by_pipeline


def sync_rules(store: ObsStore, rules_by_pipeline: Mapping[str, Sequence[Rule]], *, loaded_at: datetime | None = None) -> int:
    """Replace each pipeline's rules in obs.dq_rules (rules removed from a file are deleted)."""
    if not rules_by_pipeline:
        return 0
    loaded_at = loaded_at or datetime.now(timezone.utc)
    rows = [rule.to_row(loaded_at) for rules in rules_by_pipeline.values() for rule in rules]
    store.replace(tables.DQ_RULES, "pipeline_id", list(rules_by_pipeline), rows)
    return len(rows)


def contract(rules: Sequence[Rule], table_name: str) -> list[dict[str, Any]]:
    found = _contract_for(rules, table_name)
    if not found:
        raise RuleError(f"No schema_validation contract for {table_name}")
    return found


def _contract_for(rules: Sequence[Rule], table_name: str) -> list[dict[str, Any]] | None:
    for rule in rules:
        if rule.rule_type == "schema_validation" and rule.table_name == table_name:
            return list(rule.params.get("contract") or [])
    return None


def _parse_rule(raw: Mapping[str, Any], pipeline_id: str, problems: list[str]) -> Rule:
    unknown = set(raw) - _RULE_KEYS
    if unknown:
        problems.append(f"unknown keys {sorted(unknown)}")
    rule_id = raw.get("id")
    if not isinstance(rule_id, str) or not _RULE_ID.match(rule_id):
        problems.append("id: lowercase letters, digits and '_' only, up to 100 characters")
    rule_type = raw.get("type")
    if rule_type not in RULE_TYPES:
        problems.append(f"type: must be one of {sorted(RULE_TYPES)}")
    for key in ("step", "name"):
        if not isinstance(raw.get(key), str) or not raw.get(key, "").strip():
            problems.append(f"{key}: is required")
    table = raw.get("table")
    if not isinstance(table, str) or not _TABLE.match(table):
        problems.append("table: must be schema.table in lowercase")
    columns = raw.get("columns") or []
    if not isinstance(columns, list) or not all(isinstance(c, str) and _IDENTIFIER.match(c) for c in columns):
        problems.append("columns: must be a list of lowercase column names")
        columns = []
    params = raw.get("params") or {}
    if not isinstance(params, Mapping):
        problems.append("params: must be a mapping")
        params = {}

    is_ai = rule_type in AI_TYPES
    severity = raw.get("severity", "warn" if is_ai else "error")
    if severity not in ("error", "warn"):
        problems.append("severity: must be error or warn")
    is_row = rule_type in ROW_TYPES or (rule_type == "custom_sql" and "row_condition" in params)
    default_action = "quarantine" if is_row else ("fail" if severity == "error" else "warn")
    action = raw.get("action", default_action)
    allowed_actions = ("quarantine", "keep") if is_row else ("fail", "warn")
    if action not in allowed_actions:
        problems.append(f"action: must be one of {list(allowed_actions)} for a {'row' if is_row else 'batch'} rule")
    if rule_type == "duplicate_key" and action != "quarantine":
        problems.append("action: duplicate_key must quarantine the extra copies (MERGE needs one row per key)")
    if rule_type == "type_check" and action != "quarantine":
        problems.append("action: type_check must quarantine (a value that can't be converted can't be loaded)")
    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        problems.append("enabled: must be true or false")

    if rule_type in _PARAM_CHECKS:
        _PARAM_CHECKS[rule_type](columns, params, problems)

    return Rule(
        rule_id=rule_id if isinstance(rule_id, str) else "",
        pipeline_id=pipeline_id,
        step_id=str(raw.get("step", "")),
        table_name=str(table or ""),
        rule_type=str(rule_type or ""),
        name=str(raw.get("name", "")).strip(),
        severity=severity,
        action=action,
        columns=tuple(columns),
        params=dict(params),
        description=raw.get("description"),
        enabled=enabled if isinstance(enabled, bool) else True,
        owner=raw.get("owner"),
    )


# Per-type parameter checks --------------------------------------------------------------


def _need(params: Mapping[str, Any], keys: Sequence[str], problems: list[str]) -> None:
    for key in keys:
        if key not in params:
            problems.append(f"params.{key}: is required")


def _column_param(params, key, problems) -> None:
    value = params.get(key)
    if value is not None and (not isinstance(value, str) or not _IDENTIFIER.match(value)):
        problems.append(f"params.{key}: must be a lowercase column name")


def _check_schema(columns, params, problems) -> None:
    _need(params, ["contract"], problems)
    entries = params.get("contract")
    if entries is None:
        return
    if not isinstance(entries, list) or not entries:
        problems.append("params.contract: must be a non-empty list")
        return
    for i, entry in enumerate(entries):
        if not isinstance(entry, Mapping) or not _IDENTIFIER.match(str(entry.get("name", ""))):
            problems.append(f"params.contract[{i}]: needs a lowercase name")
        elif not CONTRACT_TYPE.match(str(entry.get("type", "")).replace(" ", "")):
            problems.append(f"params.contract[{i}].type: one of integer, bigint, boolean, date, timestamp, decimal(p,s), varchar(n)")


def _check_not_null(columns, params, problems) -> None:
    if not columns:
        problems.append("columns: is required")


def _check_accepted(columns, params, problems) -> None:
    _need(params, ["column", "values"], problems)
    _column_param(params, "column", problems)
    if "values" in params and (not isinstance(params["values"], list) or not params["values"]):
        problems.append("params.values: must be a non-empty list")


def _check_range(columns, params, problems) -> None:
    _need(params, ["column"], problems)
    _column_param(params, "column", problems)
    if "min" not in params and "max" not in params:
        problems.append("params: needs min, max or both")
    for key in ("min", "max"):
        if key in params and (isinstance(params[key], bool) or not isinstance(params[key], (int, float))):
            problems.append(f"params.{key}: must be a number")


def _check_regex(columns, params, problems) -> None:
    _need(params, ["column", "pattern"], problems)
    _column_param(params, "column", problems)
    pattern = params.get("pattern")
    if pattern is not None:
        try:
            if not isinstance(pattern, str) or any(ord(ch) < 32 for ch in pattern):
                raise re.error("must be a string without control characters")
            re.compile(pattern)
        except re.error as error:
            problems.append(f"params.pattern: isn't a valid regex ({error})")


def _check_ri(columns, params, problems) -> None:
    _need(params, ["column", "reference_table", "reference_column"], problems)
    _column_param(params, "column", problems)
    _column_param(params, "reference_column", problems)
    if "reference_table" in params and not _TABLE.match(str(params["reference_table"])):
        problems.append("params.reference_table: must be schema.table in lowercase")


def _check_duplicate(columns, params, problems) -> None:
    if not columns:
        problems.append("columns: is required (the key)")
    _need(params, ["order_by"], problems)
    _column_param(params, "order_by", problems)
    if params.get("keep", "latest") not in ("latest", "earliest"):
        problems.append("params.keep: must be latest or earliest")


def _check_ratio(columns, params, problems) -> None:
    _need(params, ["max_pct"], problems)
    value = params.get("max_pct")
    if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 100):
        problems.append("params.max_pct: must be a number from 0 to 100")


def _check_reconciliation(columns, params, problems) -> None:
    _need(params, ["source_table", "group_by", "measures"], problems)
    if "source_table" in params and not _TABLE.match(str(params["source_table"])):
        problems.append("params.source_table: must be schema.table in lowercase")
    group_by = params.get("group_by")
    if group_by is not None and (not isinstance(group_by, list) or not all(_IDENTIFIER.match(str(g)) for g in group_by)):
        problems.append("params.group_by: must be a list of lowercase column names")
    measures = params.get("measures")
    if measures is not None:
        if not isinstance(measures, list) or not measures:
            problems.append("params.measures: must be a non-empty list")
        else:
            for i, measure in enumerate(measures):
                if not isinstance(measure, Mapping) or not _IDENTIFIER.match(str(measure.get("target", ""))) or not measure.get("source"):
                    problems.append(f"params.measures[{i}]: needs target (a column) and source (a SQL expression)")


def _check_custom(columns, params, problems) -> None:
    if ("row_condition" in params) == ("failing_rows_sql" in params):
        problems.append("params: needs exactly one of row_condition or failing_rows_sql")


def _identifiers(params, key, problems, *, required: bool = False) -> None:
    value = params.get(key)
    if value is None:
        if required:
            problems.append(f"params.{key}: is required")
        return
    if not isinstance(value, list) or not all(isinstance(v, str) and _IDENTIFIER.match(v) for v in value):
        problems.append(f"params.{key}: must be a list of lowercase column names")


def _expressions(params, key, problems, *, required: bool = True) -> None:
    value = params.get(key)
    if value is None:
        if required:
            problems.append(f"params.{key}: is required")
        return
    if not isinstance(value, Mapping) or not value or not all(
        isinstance(k, str) and _IDENTIFIER.match(k) and isinstance(v, str) and v.strip() for k, v in value.items()
    ):
        problems.append(f"params.{key}: must map metric names (lowercase) to SQL expressions")


def _history(params, problems) -> None:
    runs = params.get("history_runs", 7)
    if isinstance(runs, bool) or not isinstance(runs, int) or not 2 <= runs <= 60:
        problems.append("params.history_runs: must be a whole number from 2 to 60")


def _check_ai_logic(columns, params, problems) -> None:
    _need(params, ["dbt_model", "definition_step"], problems)
    if "dbt_model" in params and not _IDENTIFIER.match(str(params["dbt_model"])):
        problems.append("params.dbt_model: must be a dbt model name")
    tables_ = params.get("input_tables", [])
    if not isinstance(tables_, list) or not all(isinstance(t, str) and _TABLE.match(t) for t in tables_):
        problems.append("params.input_tables: must be a list of schema.table names")


def _check_ai_integrity(columns, params, problems) -> None:
    layers = params.get("layers")
    if not isinstance(layers, list) or len(layers) < 2:
        problems.append("params.layers: needs at least two layers")
        layers = []
    for i, layer in enumerate(layers):
        if not isinstance(layer, Mapping) or not _IDENTIFIER.match(str(layer.get("name", ""))) or not _TABLE.match(str(layer.get("table", ""))):
            problems.append(f"params.layers[{i}]: needs name (lowercase) and table (schema.table)")
            continue
        _expressions(layer, "measures", problems)
        if "filter" in layer and not isinstance(layer["filter"], str):
            problems.append(f"params.layers[{i}].filter: must be a SQL condition")
    quarantine = params.get("quarantine", {})
    if not isinstance(quarantine, Mapping):
        problems.append("params.quarantine: must be a mapping")
        return
    _column_param(quarantine, "amount_field", problems)
    _identifiers(quarantine, "breakdown", problems)
    if "breakdown_table" in quarantine and not _TABLE.match(str(quarantine["breakdown_table"])):
        problems.append("params.quarantine.breakdown_table: must be schema.table in lowercase")


def _check_ai_variance(columns, params, problems) -> None:
    _need(params, ["date_column"], problems)
    _column_param(params, "date_column", problems)
    _expressions(params, "metrics", problems)
    _column_param(params, "group_by", problems)
    _expressions(params, "group_metrics", problems, required=False)
    if "history_table" in params and not _TABLE.match(str(params["history_table"])):
        problems.append("params.history_table: must be schema.table in lowercase")
    holidays = params.get("holidays", {})
    if not isinstance(holidays, Mapping) or not all(re.match(r"^\d{4}-\d{2}-\d{2}$", str(k)) for k in holidays):
        problems.append("params.holidays: must map YYYY-MM-DD dates to names")
    _history(params, problems)


def _check_ai_drift(columns, params, problems) -> None:
    _need(params, ["date_column"], problems)
    _column_param(params, "date_column", problems)
    _identifiers(params, "categorical", problems)
    _identifiers(params, "numeric", problems)
    if not params.get("categorical") and not params.get("numeric"):
        problems.append("params: needs categorical, numeric or both")
    _column_param(params, "numeric_by", problems)
    top_n = params.get("top_n", 10)
    if isinstance(top_n, bool) or not isinstance(top_n, int) or not 1 <= top_n <= 50:
        problems.append("params.top_n: must be a whole number from 1 to 50")
    _history(params, problems)


_PARAM_CHECKS = {
    "ai_logic_adherence": _check_ai_logic,
    "ai_integrity_review": _check_ai_integrity,
    "ai_variance": _check_ai_variance,
    "ai_distribution_drift": _check_ai_drift,
    "schema_validation": _check_schema,
    "not_null": _check_not_null,
    "accepted_values": _check_accepted,
    "value_range": _check_range,
    "regex": _check_regex,
    "referential_integrity": _check_ri,
    "duplicate_key": _check_duplicate,
    "bad_record_ratio": _check_ratio,
    "aggregate_reconciliation": _check_reconciliation,
    "custom_sql": _check_custom,
}
