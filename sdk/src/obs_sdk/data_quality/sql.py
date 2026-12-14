"""Redshift SQL for deterministic rules.

Row rules become a condition that is true for a bad row, written against the alias `s`.
Values from rule params (accepted values, limits) are Data API parameters, never SQL text.
Regex patterns are the exception: Redshift requires a pattern to be a literal, so patterns are
written as escaped string literals (see regex_literal). Identifiers (tables, columns) are
validated by the rule loader. custom_sql conditions and reconciliation expressions are SQL from
reviewed rule files and are used as written.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from .rules import CONTRACT_TYPE, Rule

_DATE = "[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])"
_TIME = "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6})?"
NUMERIC_PATTERN = "^-?[0-9]{1,30}([.][0-9]{1,8})?$"


@dataclass
class Params:
    """Named Data API parameters. Run values (e.g. order_date) are added only where SQL uses them."""

    items: list[dict[str, str]] = field(default_factory=list)
    prefix: str = "q"

    def add(self, value: Any) -> str:
        name = f"{self.prefix}{len(self.items)}"
        self.items.append({"name": name, "value": str(value)})
        return f":{name}"

    def with_run_values(self, sql: str | Sequence[str], run_values: Mapping[str, Any]) -> list[dict[str, str]]:
        text = sql if isinstance(sql, str) else "\n".join(sql)
        items = list(self.items)
        for name, value in run_values.items():
            if re.search(rf":{name}\b", text) and value is not None:
                items.append({"name": name, "value": str(value)})
        return items


def regex_literal(pattern: str) -> str:
    """A regex pattern as a Redshift string literal.

    Redshift rejects a parameter as the pattern of ~ ("The pattern must be a valid UTF-8 literal
    character expression"). In Redshift string literals a backslash escapes the next character,
    so backslashes are doubled, and single quotes are doubled.
    """
    if any(ord(ch) < 32 for ch in pattern):
        raise ValueError("Regex patterns can't contain control characters")
    return "'" + pattern.replace("\\", "\\\\").replace("'", "''") + "'"


def type_pattern(sql_type: str) -> tuple[str, int | None]:
    """POSIX regex a text value must match to convert to the type (or a max length for varchar)."""
    sql_type = sql_type.replace(" ", "").lower()
    match = CONTRACT_TYPE.match(sql_type)
    if not match:
        raise ValueError(f"Unsupported contract type {sql_type!r}")
    if sql_type in ("integer", "bigint"):
        return "^-?[0-9]{1,18}$", None
    if sql_type == "boolean":
        return "^(true|false|t|f|1|0)$", None
    if sql_type == "date":
        return f"^{_DATE}$", None
    if sql_type == "timestamp":
        return f"^{_DATE} {_TIME}$", None
    if sql_type.startswith("decimal"):
        precision, scale = int(match.group(2)), int(match.group(3))
        integer_digits = max(precision - scale, 1)
        fraction = f"([.][0-9]{{1,{scale}}})?" if scale else ""
        return f"^-?[0-9]{{1,{integer_digits}}}{fraction}$", None
    return "", int(match.group(4))  # varchar(n)


@dataclass
class RowCondition:
    condition: str
    join: str | None = None
    window: bool = False  # uses a window function (can't go inside an aggregate)


def row_condition(rule: Rule, params: Params, *, contract: Sequence[Mapping[str, Any]] = (), raw_text: bool, index: int) -> RowCondition:
    """SQL that is true for rows failing `rule`. raw_text: the table holds unconverted text (staging)."""
    p = rule.params
    kind = rule.rule_type

    if kind == "not_null":
        parts = []
        for column in rule.columns:
            part = f"s.{column} is null"
            if raw_text and p.get("empty_is_null", True):
                part += f" or trim(s.{column}) = ''"
            parts.append(part)
        return RowCondition("(" + " or ".join(parts) + ")")

    if kind == "type_check":
        wanted = set(rule.columns)
        parts = []
        for entry in contract:
            column, sql_type = entry["name"], str(entry["type"])
            if wanted and column not in wanted:
                continue
            pattern, max_length = type_pattern(sql_type)
            if max_length is not None:
                parts.append(f"(s.{column} is not null and len(s.{column}) > {max_length})")
            elif sql_type.replace(" ", "").lower() == "boolean":
                parts.append(f"(s.{column} is not null and not (lower(s.{column}) ~ {regex_literal(pattern)}))")
            else:
                parts.append(f"(s.{column} is not null and not (s.{column} ~ {regex_literal(pattern)}))")
        return RowCondition("(" + (" or ".join(parts) or "false") + ")")

    if kind == "accepted_values":
        column = p["column"]
        if p.get("case_sensitive", True):
            values = ", ".join(params.add(v) for v in p["values"])
            return RowCondition(f"(s.{column} is not null and s.{column} not in ({values}))")
        values = ", ".join(f"lower({params.add(v)})" for v in p["values"])
        return RowCondition(f"(s.{column} is not null and lower(s.{column}) not in ({values}))")

    if kind == "value_range":
        column = p["column"]
        value = (
            f"(case when s.{column} ~ {regex_literal(NUMERIC_PATTERN)} then cast(s.{column} as decimal(38,8)) end)"
            if raw_text
            else f"s.{column}"
        )
        inclusive = p.get("inclusive", True)
        parts = []
        if "min" in p:
            parts.append(f"{value} {'<' if inclusive else '<='} cast({params.add(p['min'])} as decimal(38,8))")
        if "max" in p:
            parts.append(f"{value} {'>' if inclusive else '>='} cast({params.add(p['max'])} as decimal(38,8))")
        return RowCondition("(" + " or ".join(parts) + ")")

    if kind == "regex":
        column = p["column"]
        return RowCondition(f"(s.{column} is not null and not (s.{column} ~ {regex_literal(p['pattern'])}))")

    if kind == "referential_integrity":
        column, alias = p["column"], f"ri{index}"
        join = (
            f"left join (select distinct {p['reference_column']} as k from {p['reference_table']}) {alias} "
            f"on {alias}.k = s.{column}"
        )
        return RowCondition(f"(s.{column} is not null and {alias}.k is null)", join=join)

    if kind == "duplicate_key":
        keys = ", ".join(f"s.{c}" for c in rule.columns)
        direction = "desc" if p.get("keep", "latest") == "latest" else "asc"
        return RowCondition(f"(row_number() over (partition by {keys} order by s.{p['order_by']} {direction}) > 1)", window=True)

    if kind == "custom_sql" and "row_condition" in p:
        return RowCondition(f"({p['row_condition']})")

    raise ValueError(f"{rule.rule_id}: {kind} isn't a row rule")


def tag_statements(
    rules: Sequence[Rule], *, source_table: str, checked_table: str, key_column: str,
    contract: Sequence[Mapping[str, Any]], params: Params,
) -> tuple[list[str], list[tuple[Rule, RowCondition]]]:
    """Statements that copy source_table into checked_table with each row's failed rule IDs.

    failed_rules lists rules whose action is quarantine, flagged_rules those whose action is keep,
    both as ",id1,id2," (just "," when none failed). dq_row_num numbers the rows within each key,
    so (key, dq_row_num) identifies a row. Numbering per key instead of over the whole table
    keeps the window distributed across slices.
    """
    conditions = [(rule, row_condition(rule, params, contract=contract, raw_text=True, index=i)) for i, rule in enumerate(rules)]

    def concat(action: str) -> str:
        parts = [f"(case when {c.condition} then '{rule.rule_id},' else '' end)" for rule, c in conditions if rule.action == action]
        return "',' || " + " || ".join(parts) if parts else "','"

    joins = "\n".join(c.join for _, c in conditions if c.join)
    return (
        [
            f"drop table if exists {checked_table}",
            f"""create table {checked_table} as
select s.*,
       row_number() over (partition by s.{key_column} order by s.{key_column}) as dq_row_num,
       {concat('quarantine')} as failed_rules,
       {concat('keep')} as flagged_rules
from {source_table} s
{joins}""",
        ],
        conditions,
    )


def count_query(rules: Sequence[Rule], checked_table: str) -> str:
    per_rule = ",\n       ".join(
        f"sum(case when strpos(failed_rules, ',{rule.rule_id},') > 0 or strpos(flagged_rules, ',{rule.rule_id},') > 0 "
        f"then 1 else 0 end) as rule_{i}"
        for i, rule in enumerate(rules)
    )
    return (
        f"select count(*) as total, sum(case when failed_rules <> ',' then 1 else 0 end) as bad"
        + (f",\n       {per_rule}" if per_rule else "")
        + f"\nfrom {checked_table}"
    )


def sample_query(rules: Sequence[Rule], checked_table: str, key_column: str, limit: int = 10) -> str | None:
    if not rules:
        return None
    parts = [
        f"select * from (select {i} as rule_index, {key_column} as k from {checked_table} "
        f"where strpos(failed_rules, ',{rule.rule_id},') > 0 or strpos(flagged_rules, ',{rule.rule_id},') > 0 limit {limit})"
        for i, rule in enumerate(rules)
    ]
    return "\nunion all\n".join(parts)


def quarantine_statement(checked_table: str, record_columns: Sequence[str], key_column: str) -> str:
    """Insert the checked table's bad rows into dq.bad_records. Uses the :dq_* run values."""
    record = ", ".join(f"'{column}', c.{column}" for column in record_columns)
    return f"""insert into dq.bad_records (
    bad_record_id, pipeline_run_id, pipeline_id, step_id, attempt, source_table, target_table,
    record_key, record, failed_rule_ids, status, quarantined_at)
select
    md5(cast(:dq_pipeline_run_id as varchar(500)) || '|' || cast(:dq_attempt as varchar(10)) || '|'
        || (case when c.{key_column} is null then 'n' else 'v' || c.{key_column} end) || '|' || cast(c.dq_row_num as varchar(20))),
    cast(:dq_pipeline_run_id as varchar(500)),
    cast(:dq_pipeline_id as varchar(250)),
    cast(:dq_step_id as varchar(250)),
    cast(:dq_attempt as integer),
    cast(:dq_source_table as varchar(500)),
    cast(:dq_target_table as varchar(500)),
    c.{key_column},
    object({record}),
    split_to_array(trim(both ',' from c.failed_rules), ','),
    'new',
    getdate()
from {checked_table} c
where c.failed_rules <> ','"""


def batch_row_rule_query(rule: Rule, params: Params) -> str:
    """For a row rule on a typed table (not the staging table): count the failing rows."""
    where = f"({rule.params['filter']})" if rule.params.get("filter") else "true"
    if rule.rule_type == "duplicate_key":
        keys = ", ".join(rule.columns)
        return (
            f"select count(*) as checked, count(*) - (select count(*) from (select distinct {keys} from {rule.table_name} "
            f"where {where})) as failing from {rule.table_name} where {where}"
        )
    condition = row_condition(rule, params, raw_text=False, index=0)
    return (
        f"select count(*) as checked, coalesce(sum(case when {condition.condition} then 1 else 0 end), 0) as failing "
        f"from {rule.table_name} s {condition.join or ''} where {where}"
    )


def reconciliation_queries(rule: Rule, params: Params) -> tuple[str, str]:
    """(summary query, query for the groups that differ most) for aggregate_reconciliation."""
    p = rule.params
    group_by = list(p["group_by"])
    measures = list(p["measures"])
    tolerance = params.add(p.get("tolerance_pct", 0))
    target_where = f"where {p['target_filter']}" if p.get("target_filter") else ""
    source_where = f"where {p['source_filter']}" if p.get("source_filter") else ""
    groups = ", ".join(group_by)
    target_measures = ", ".join(f"sum({m['target']}) as m{i}" for i, m in enumerate(measures))
    source_measures = ", ".join(f"{m['source']} as m{i}" for i, m in enumerate(measures))
    on = " and ".join(f"t.{g} = s.{g}" for g in group_by)
    differs = " or ".join(
        f"abs(coalesce(t.m{i}, 0) - coalesce(s.m{i}, 0)) > abs(coalesce(s.m{i}, 0)) * cast({tolerance} as decimal(10,4)) / 100"
        for i in range(len(measures))
    )
    missing = f"t.{group_by[0]} is null or s.{group_by[0]} is null"
    base = f"""with t as (select {groups}, {target_measures} from {rule.table_name} {target_where} group by {groups}),
     s as (select {groups}, {source_measures} from {p['source_table']} {source_where} group by {groups}),
     j as (
        select {', '.join(f'coalesce(t.{g}, s.{g}) as {g}' for g in group_by)},
               {', '.join(f't.m{i} as target_{i}, s.m{i} as source_{i}' for i in range(len(measures)))},
               case when {missing} or {differs} then 1 else 0 end as mismatched
        from t full outer join s on {on})"""
    totals = ", ".join(f"sum(target_{i}) as target_{i}, sum(source_{i}) as source_{i}" for i in range(len(measures)))
    summary = f"{base}\nselect count(*) as groups_checked, coalesce(sum(mismatched), 0) as groups_mismatched, {totals} from j"
    worst = (
        f"{base}\nselect * from j where mismatched = 1 order by "
        + " + ".join(f"abs(coalesce(target_{i}, 0) - coalesce(source_{i}, 0))" for i in range(len(measures)))
        + " desc limit 5"
    )
    return summary, worst
