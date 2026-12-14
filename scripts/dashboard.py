#!/usr/bin/env python3
"""Create or update the QuickSight dashboard on the Redshift dashboard views (obs.dash_*).

Run from the repo root with the SDK installed, after `scripts/cdk.sh deploy` and
`scripts/warehouse.py setup`:

    python scripts/dashboard.py apply     # data source, datasets and the dashboard (safe to re-run)
    python scripts/dashboard.py status    # what exists, and the dashboard URL

The dashboard drills down in three sheets, and shows one run at a time below the first:

1. Pipelines, for the chosen run date ("Latest" by default: each pipeline's latest run): what
   needs attention (pipelines that failed, warned, didn't run or are running, one row per step
   to look at), then the list of all pipelines, worst first. Click a row of either to open the
   pipeline's run.
2. Pipeline run: the run's summary and its step attempts, with log links; the steps that need
   attention (failed, rules failed, retried, rule warnings, running) come first. Click the run
   to open its data quality.
3. Data quality: the run's rule results, AI triage and quarantined rows.

Two filters, on every sheet, carry the selection between sheets: Run date (default "Latest") and
Pipeline (default "All"); clicking a pipeline sets Pipeline. "Latest" shows each pipeline's
latest run and a date its latest run on that date. Every table is paginated.

Datasets use direct query, so the dashboard always shows the latest runs. QuickSight reaches the
private Redshift workgroup through the VPC connection the stack creates, as the read-only
database user whose credentials are in Secrets Manager (QuickSightReaderSecretArn); they're
passed to QuickSight directly and never written to a file or template.

The dashboard is shared with your QuickSight user (the one matching your AWS identity), or the
users given with --user. The AWS profile and region come from deploy.env.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

DATA_SOURCE_ACTIONS = [
    "quicksight:DescribeDataSource", "quicksight:DescribeDataSourcePermissions", "quicksight:PassDataSource",
    "quicksight:UpdateDataSource", "quicksight:DeleteDataSource", "quicksight:UpdateDataSourcePermissions",
]
DATA_SET_ACTIONS = [
    "quicksight:DescribeDataSet", "quicksight:DescribeDataSetPermissions", "quicksight:PassDataSet",
    "quicksight:DescribeIngestion", "quicksight:ListIngestions", "quicksight:UpdateDataSet",
    "quicksight:DeleteDataSet", "quicksight:CreateIngestion", "quicksight:CancelIngestion",
    "quicksight:UpdateDataSetPermissions",
]
DASHBOARD_ACTIONS = [
    "quicksight:DescribeDashboard", "quicksight:ListDashboardVersions", "quicksight:UpdateDashboardPermissions",
    "quicksight:QueryDashboard", "quicksight:UpdateDashboard", "quicksight:DeleteDashboard",
    "quicksight:DescribeDashboardPermissions", "quicksight:UpdateDashboardPublishedVersion",
]

# Dataset identifier -> (view, {view column: name shown in QuickSight}). Columns not listed keep
# their SQL names (the drill-down keys run_key, run_date_key, is_latest_run, is_latest_for_date).
DATASETS: dict[str, tuple[str, dict[str, str]]] = {
    "days": ("dash_pipeline_days", {
        "pipeline_business_name": "Pipeline", "owner": "Owner", "criticality": "Criticality", "health": "Health",
        "run_date": "Run date", "status": "Run status", "start_ts": "Start", "duration_minutes": "Duration (min)",
        "sla_breached": "SLA breached", "dq_status": "Data quality", "rules_failed": "Rules failed",
        "rules_warned": "Rules warned", "bad_records": "Bad records", "triage_summary": "AI triage",
        "runs_on_date": "Runs that day", "attention": "Attention", "attention_order": "Attention order",
        "failed_attempts": "Failed attempts", "retried_attempts": "Retries", "ai_checks": "AI checks",
        "ai_checks_flagged": "AI checks flagged", "ai_findings": "AI findings",
    }),
    "choices": ("dash_pipeline_choices", {}),
    "stepchoices": ("dash_step_choices", {}),
    "runs": ("dash_runs", {
        "pipeline_business_name": "Pipeline", "run_date": "Run date", "run_params": "Run parameters", "status": "Run status",
        "start_ts": "Start", "end_ts": "End", "duration_minutes": "Duration (min)", "sla_breached": "SLA breached",
        "failed_attempts": "Failed attempts", "retried_attempts": "Retries", "error_message": "Error",
        "rules_evaluated": "Rules", "rules_passed": "Rules passed", "rules_failed": "Rules failed",
        "rules_warned": "Rules warned", "rules_errored": "Rules errored", "bad_records": "Bad records",
        "dq_status": "Data quality", "triage_category": "Triage category", "triage_summary": "AI triage",
        "airflow_run_url": "Airflow run", "ai_checks": "AI checks", "ai_checks_flagged": "AI checks flagged",
        "ai_findings": "AI findings",
    }),
    "steps": ("dash_step_attempts", {
        "pipeline_business_name": "Pipeline", "run_date": "Run date", "run_status": "Run status",
        "step_business_name": "Step", "step_order": "Step order", "attempt": "Attempt", "status": "Step status",
        "start_ts": "Start", "duration_seconds": "Duration (s)", "records_read": "Read", "records_inserted": "Inserted",
        "records_updated": "Updated", "records_rejected": "Rejected", "error_message": "Error",
        "airflow_log_url": "Airflow log", "cloudwatch_log_url": "CloudWatch log", "dbt_log_url": "dbt log",
        "rules_failed": "Rules failed", "rules_warned": "Rule warnings", "attention": "Needs attention",
        "attention_order": "Attention order", "issue": "Details",
    }),
    "attention": ("dash_attention", {
        "pipeline_business_name": "Pipeline", "owner": "Owner", "criticality": "Criticality", "health": "Health",
        "attention": "Needs attention", "attention_order": "Attention order", "run_date": "Run date",
        "run_status": "Run status", "start_ts": "Start", "step_business_name": "Step", "step_status": "Step status",
        "step_attention": "Step problem", "step_attention_order": "Step attention order", "issue": "Details",
    }),
    "dq": ("dash_dq_results", {
        "pipeline_business_name": "Pipeline", "run_date": "Run date", "step_business_name": "Step",
        "rule_name": "Rule", "rule_type": "Rule type", "category": "Category", "severity": "Severity",
        "table_name": "Table", "status": "Result", "message": "Message", "rows_checked": "Rows checked",
        "rows_failed": "Rows failed", "rows_quarantined": "Rows quarantined", "failed_pct": "Failed %",
        "ai_verdict": "AI verdict", "ai_confidence": "AI confidence", "ai_summary": "AI summary",
        "ai_finding_count": "AI findings", "cached": "Cached", "evaluated_at": "Evaluated at", "is_latest": "Latest",
        "airflow_log_url": "Airflow log", "cloudwatch_log_url": "CloudWatch log", "ai_transcript_url": "AI transcript",
        "redshift_statement_id": "Redshift query ID",
    }),
    "triage": ("dash_triage", {
        "pipeline_business_name": "Pipeline", "run_date": "Run date", "run_outcome": "Run outcome", "status": "Triage status",
        "category": "Cause category", "likely_cause": "Likely cause", "summary": "Summary",
        "suggested_actions": "Suggested actions", "created_at": "Triaged at", "transcript_url": "AI transcript",
    }),
    "bad": ("dash_bad_records", {
        "pipeline_business_name": "Pipeline", "run_date": "Run date", "step_business_name": "Step",
        "record_key": "Record key", "failed_rule_ids": "Failed rules", "record": "Record", "status": "Record status",
        "quarantined_at": "Quarantined at", "source_table": "Source table", "is_latest_attempt": "Latest attempt",
    }),
}
# Datasets that hold runs, steps or results, filtered on sheets 2 and 3 to the selected run(s).
RUN_DATASETS = ("runs", "steps", "dq", "triage", "bad")
# Datasets with a Step column, filtered on sheets 2 and 3 to the selected step.
STEP_DATASETS = ("steps", "dq", "bad")
LATEST = "Latest"
ALL = "All"

_TYPES = {
    "character varying": "STRING", "character": "STRING", "text": "STRING",
    "integer": "INTEGER", "bigint": "INTEGER", "smallint": "INTEGER",
    "numeric": "DECIMAL", "double precision": "DECIMAL", "real": "DECIMAL",
    "date": "DATETIME", "timestamp without time zone": "DATETIME", "timestamp with time zone": "DATETIME",
}
BAD = "#D13212"
WARN = "#FCE8B2"


# Dashboard definition ----------------------------------------------------------------------


def _col(ds: str, name: str) -> dict[str, str]:
    return {"DataSetIdentifier": ds, "ColumnName": name}


def _title(text: str) -> dict[str, Any]:
    return {"Visibility": "VISIBLE", "FormatText": {"PlainText": text}}


def _dim(fid: str, ds: str, name: str, *, date: str | None = None) -> dict[str, Any]:
    if date:
        return {"DateDimensionField": {"FieldId": fid, "Column": _col(ds, name), "DateGranularity": date}}
    return {"CategoricalDimensionField": {"FieldId": fid, "Column": _col(ds, name)}}


def _sum(fid: str, ds: str, name: str, agg: str = "SUM") -> dict[str, Any]:
    return {"NumericalMeasureField": {"FieldId": fid, "Column": _col(ds, name),
                                      "AggregationFunction": {"SimpleNumericalAggregation": agg}}}


# Aggregated calculated fields the KPI totals use, collected while the definition is built.
_TOTALS: dict[tuple[str, str], dict[str, Any]] = {}


def _total(fid: str, ds: str, name: str) -> dict[str, Any]:
    """The sum of a column, 0 when no rows match (a plain SUM shows "No data")."""
    field = f"Total {name}"
    _TOTALS[(ds, field)] = {"DataSetIdentifier": ds, "Name": field, "Expression": f"coalesce(sum({{{name}}}), 0)"}
    # The field aggregates itself, so the value has no aggregation of its own.
    return {"NumericalMeasureField": {"FieldId": fid, "Column": _col(ds, field)}}


def _count(fid: str, ds: str, name: str, *, distinct: bool = False) -> dict[str, Any]:
    return {"CategoricalMeasureField": {"FieldId": fid, "Column": _col(ds, name),
                                        "AggregationFunction": "DISTINCT_COUNT" if distinct else "COUNT"}}


def kpi(vid: str, text: str, value: dict[str, Any]) -> dict[str, Any]:
    return {"KPIVisual": {"VisualId": vid, "Title": _title(text), "ChartConfiguration": {"FieldWells": {"Values": [value]}}}}


def bar(vid: str, text: str, category: dict, value: dict, color: dict | None = None, *, horizontal: bool = False) -> dict[str, Any]:
    wells: dict[str, Any] = {"Category": [category], "Values": [value]}
    if color:
        wells["Colors"] = [color]
    return {"BarChartVisual": {"VisualId": vid, "Title": _title(text), "ChartConfiguration": {
        "FieldWells": {"BarChartAggregatedFieldWells": wells},
        "Orientation": "HORIZONTAL" if horizontal else "VERTICAL",
        "BarsArrangement": "STACKED" if color else "CLUSTERED",
    }}}


def line(vid: str, text: str, category: dict, value: dict, color: dict | None = None) -> dict[str, Any]:
    wells: dict[str, Any] = {"Category": [category], "Values": [value]}
    if color:
        wells["Colors"] = [color]
    return {"LineChartVisual": {"VisualId": vid, "Title": _title(text), "ChartConfiguration": {
        "FieldWells": {"LineChartAggregatedFieldWells": wells}}}}


# Calculated fields the tables' status colors use, collected while the definition is built.
_LEVELS: dict[tuple[str, str], dict[str, Any]] = {}
# QuickSight type of each dataset column (by its shown name), for cell formats; set by build_definition.
_COLUMN_TYPES: dict[str, dict[str, str]] = {}
DATE_ONLY = {"Run date", "Last run date"}
_NULL = {"NullValueFormatConfiguration": {"NullString": "-"}}


def _format(ds: str, name: str) -> dict[str, Any] | None:
    """Cell format: dates without times where only the date matters, and "-" instead of null."""
    kind = _COLUMN_TYPES.get(ds, {}).get(name)
    if kind == "DATETIME":
        return {"DateTimeFormatConfiguration": {"DateTimeFormat": "MMM D, YYYY" if name in DATE_ONLY else "MMM D, YYYY h:mm a", **_NULL}}
    if kind == "STRING":
        return {"StringFormatConfiguration": _NULL}
    if kind in ("INTEGER", "DECIMAL"):
        return {"NumberFormatConfiguration": {"FormatConfiguration": {"NumberDisplayFormatConfiguration": _NULL}}}
    return None


def _value(fid: str, ds: str, name: str) -> dict[str, Any]:
    field: dict[str, Any] = {"FieldId": fid, "Column": _col(ds, name)}
    fmt = _format(ds, name)
    if fmt:
        field["FormatConfiguration"] = fmt
    return field


def _level(ds: str, name: str, bad: list[str], warn: list[str]) -> str:
    """A calculated field: 2 for bad values, 1 for warnings, 0 otherwise (formatting can't use OR)."""
    field = f"{name} level"
    def any_of(values: list[str]) -> str:
        return " OR ".join(f"{{{name}}} = '{v}'" for v in values) or "false"
    _LEVELS[(ds, field)] = {"DataSetIdentifier": ds, "Name": field,
                            "Expression": f"ifelse({any_of(bad)}, 2, {any_of(warn)}, 1, 0)"}
    return field


def table(vid: str, text: str, ds: str, columns: list[str], *, sort: str | list[tuple[str, str]], sort_direction: str = "DESC",
          links: dict[str, str] | None = None, status: dict[str, tuple[list[str], list[str]]] | None = None,
          hidden: list[str] | None = None, page_size: int = 100) -> dict[str, Any]:
    """A table of unaggregated rows. sort: a column (with sort_direction) or [(column, ASC|DESC), ...].
    links: column -> link text. status: column -> (bad values, warning values). hidden: columns
    that are only there to sort by."""
    links, status, hidden = links or {}, status or {}, hidden or []
    columns = columns + [h for h in hidden if h not in columns]
    ids = {name: f"{vid}.{i}" for i, name in enumerate(columns)}
    sorts = [(sort, sort_direction)] if isinstance(sort, str) else sort
    options = []
    for name in columns:
        option: dict[str, Any] = {"FieldId": ids[name]}
        if name in hidden:
            option["Visibility"] = "HIDDEN"
        if name in links:
            option["URLStyling"] = {"LinkConfiguration": {"Target": "NEW_TAB", "Content": {"CustomTextContent": {
                "Value": links[name], "FontConfiguration": {"FontSize": {"Relative": "MEDIUM"}}}}}}
        options.append(option)
    formatting = []
    for name, (bad, warn) in status.items():
        level = _level(ds, name, bad, warn)
        text_format: dict[str, Any] = {}
        if bad:
            text_format["TextColor"] = {"Solid": {"Expression": f"{{{level}}} = 2", "Color": BAD}}
        if warn:
            text_format["BackgroundColor"] = {"Solid": {"Expression": f"{{{level}}} = 1", "Color": WARN}}
        formatting.append({"Cell": {"FieldId": ids[name], "TextFormat": text_format}})
    config: dict[str, Any] = {
        "FieldWells": {"TableUnaggregatedFieldWells": {"Values": [_value(ids[n], ds, n) for n in columns]}},
        "SortConfiguration": {
            "RowSort": [{"FieldSort": {"FieldId": ids[name], "Direction": direction}} for name, direction in sorts],
            # Pages instead of one long scroll; the table shows page controls. QuickSight allows
            # only these page sizes: 100, 500, 1000, 10000.
            "PaginationConfiguration": {"PageSize": page_size, "PageNumber": 1},
        },
        "FieldOptions": {"SelectedFieldOptions": options},  # columns show in field-well order
    }
    visual: dict[str, Any] = {"VisualId": vid, "Title": _title(text), "ChartConfiguration": config}
    if formatting:
        visual["ConditionalFormatting"] = {"ConditionalFormattingOptions": formatting}
    return {"TableVisual": visual}


def _visual_id(visual: dict[str, Any]) -> str:
    return next(iter(visual.values()))["VisualId"]


def _text(box_id: str, text: str) -> dict[str, Any]:
    return {"SheetTextBoxId": box_id, "Content": f"<text-box>{text}</text-box>"}


def _drill(vid: str, columns: list[str], name: str, target: str, *, step: str | None = None) -> list[dict[str, Any]]:
    """A row click that selects the row's pipeline and opens `target` (the selected run date stays).
    step: "all" resets the Step filter to All, "row" selects the row's step, None leaves it."""
    values = [{"DestinationParameterName": "pPipeline", "Value": {"SourceField": f"{vid}.{columns.index('Pipeline')}"}}]
    if step == "all":
        values.append({"DestinationParameterName": "pStep",
                       "Value": {"CustomValuesConfiguration": {"CustomValues": {"StringValues": [ALL]}}}})
    elif step == "row":
        values.append({"DestinationParameterName": "pStep", "Value": {"SourceField": f"{vid}.{columns.index('Step')}"}})
    return [{
        "CustomActionId": f"{vid}_drill",
        "Name": name,
        "Trigger": "DATA_POINT_CLICK",
        "Status": "ENABLED",
        # QuickSight requires the navigation first; the parameters still apply on the target sheet.
        "ActionOperations": [
            {"NavigationOperation": {"LocalNavigationConfiguration": {"TargetSheetId": target}}},
            {"SetParametersOperation": {"ParameterValueConfigurations": values}},
        ],
    }]


def _with_actions(visual: dict[str, Any], actions: list[dict[str, Any]]) -> dict[str, Any]:
    next(iter(visual.values()))["Actions"] = actions
    return visual


def _by_sort_order(ds: str) -> list[dict[str, Any]]:
    return [{"ControlColumnSort": {"Column": _col(ds, "sort_order"), "SortDirection": "ASC",
                                   "AggregationFunction": {"NumericalAggregationFunction": {"SimpleNumericalAggregation": "MIN"}}}}]


def _controls(prefix: str, *, step: bool = False) -> list[dict[str, Any]]:
    controls = [
        {"Dropdown": {
            "ParameterControlId": f"{prefix}_date", "Title": "Run date", "SourceParameterName": "pDate", "Type": "SINGLE_SELECT",
            "SelectableValues": {"LinkToDataSetColumn": _col("days", "date_key")},
            # Descending puts "Latest" first, then the newest dates.
            "ControlSortConfigurations": [{"ControlColumnSort": {"Column": _col("days", "date_key"), "SortDirection": "DESC"}}],
        }},
        {"Dropdown": {
            "ParameterControlId": f"{prefix}_pipeline", "Title": "Pipeline", "SourceParameterName": "pPipeline",
            "Type": "SINGLE_SELECT", "SelectableValues": {"LinkToDataSetColumn": _col("choices", "pipeline_choice")},
            "ControlSortConfigurations": _by_sort_order("choices"),
        }},
    ]
    if step:
        controls.append({"Dropdown": {
            "ParameterControlId": f"{prefix}_step", "Title": "Step", "SourceParameterName": "pStep", "Type": "SINGLE_SELECT",
            "SelectableValues": {"LinkToDataSetColumn": _col("stepchoices", "step_choice")},
            # Only the chosen pipeline's steps (for "All", every step).
            "CascadingControlConfiguration": {"SourceControls": [
                {"SourceSheetControlId": f"{prefix}_pipeline", "ColumnToMatch": _col("stepchoices", "pipeline_choice")}]},
            "ControlSortConfigurations": _by_sort_order("stepchoices"),
        }})
    return controls


def _kpis(prefix: str, tiles: list[tuple[str, str, dict[str, Any]]]) -> list[tuple[dict[str, Any], int, int]]:
    """A row of KPI tiles (key, title, value) across the sheet's 36 columns."""
    width, extra = divmod(36, len(tiles))
    return [(kpi(f"{prefix}_{key}", title, value), width + (1 if i < extra else 0), 4)
            for i, (key, title, value) in enumerate(tiles)]


def _sheet(sheet_id: str, name: str, controls: list[dict[str, Any]], guide: str,
           rows: list[list[tuple[dict[str, Any], int, int]]]) -> dict[str, Any]:
    """Controls and a guide text across the top, then rows of (visual, column span, row span) on a 36-column grid."""
    elements, column = [], 0
    for control in controls:
        elements.append({"ElementId": next(iter(control.values()))["ParameterControlId"], "ElementType": "PARAMETER_CONTROL",
                         "ColumnIndex": column, "ColumnSpan": 8, "RowIndex": 0, "RowSpan": 3})
        column += 8
    elements.append({"ElementId": f"{sheet_id}_guide", "ElementType": "TEXT_BOX", "ColumnIndex": column,
                     "ColumnSpan": 36 - column, "RowIndex": 0, "RowSpan": 3})
    visuals, row_index = [], 3
    for row in rows:
        column = 0
        for visual, column_span, row_span in row:
            visuals.append(visual)
            elements.append({"ElementId": _visual_id(visual), "ElementType": "VISUAL", "ColumnIndex": column,
                             "ColumnSpan": column_span, "RowIndex": row_index, "RowSpan": row_span})
            column += column_span
        row_index += max(span for _, _, span in row)
    return {
        "SheetId": sheet_id,
        "Name": name,
        "ParameterControls": controls,
        "TextBoxes": [_text(f"{sheet_id}_guide", guide)],
        "Visuals": visuals,
        "Layouts": [{"Configuration": {"GridLayout": {"Elements": elements}}}],
    }


def _selection_filter(group_id: str, ds: str, sheets: list[str], *, column: str = "Selected") -> dict[str, Any]:
    """Rows of `ds` whose `column` is 1, on `sheets`."""
    return {
        "FilterGroupId": group_id,
        "Filters": [{"NumericEqualityFilter": {"FilterId": group_id, "Column": _col(ds, column), "Value": 1,
                                               "MatchOperator": "EQUALS", "NullOption": "NON_NULLS_ONLY"}}],
        "ScopeConfiguration": {"SelectedSheets": {"SheetVisualScopingConfigurations": [
            {"SheetId": sheet, "Scope": "ALL_VISUALS"} for sheet in sheets]}},
        "Status": "ENABLED",
        "CrossDataset": "SINGLE_DATASET",
    }


# Datasets of sheet 1 (rows per date key and pipeline) -> IDs of their date and pipeline filter groups.
SHEET1_DATASETS = {"days": ("date_key", "days_pipeline"), "attention": ("attention_date_key", "attention_pipeline")}


def _sheet1_filters(ds: str, date_group: str, pipeline_group: str) -> list[dict[str, Any]]:
    """Sheet 1's rows for the chosen Run date (its date_key) and Pipeline."""
    scope = {"SelectedSheets": {"SheetVisualScopingConfigurations": [{"SheetId": "pipelines", "Scope": "ALL_VISUALS"}]}}
    return [
        {
            "FilterGroupId": date_group,
            "Filters": [{"CategoryFilter": {"FilterId": date_group, "Column": _col(ds, "date_key"), "Configuration": {
                "CustomFilterConfiguration": {"MatchOperator": "EQUALS", "ParameterName": "pDate", "NullOption": "NON_NULLS_ONLY"}}}}],
            "ScopeConfiguration": scope,
            "Status": "ENABLED",
            "CrossDataset": "SINGLE_DATASET",
        },
        {
            "FilterGroupId": pipeline_group,
            "Filters": [{"NumericEqualityFilter": {"FilterId": pipeline_group, "Column": _col(ds, "Pipeline selected"),
                                                   "Value": 1, "MatchOperator": "EQUALS", "NullOption": "NON_NULLS_ONLY"}}],
            "ScopeConfiguration": scope,
            "Status": "ENABLED",
            "CrossDataset": "SINGLE_DATASET",
        },
    ]


def _versioned_ids(definition: dict[str, Any]) -> dict[str, Any]:
    """Suffix each visual's ID with a hash of its configuration. Viewers keep a visual's old sort
    and columns when its definition changes under the same ID, so a changed visual gets a new one."""
    text = json.dumps(definition)
    for sheet in definition["Sheets"]:
        for visual in sheet["Visuals"]:
            inner = next(iter(visual.values()))
            vid = inner["VisualId"]
            digest = hashlib.sha1(json.dumps(inner.get("ChartConfiguration"), sort_keys=True).encode()).hexdigest()[:6]
            # The ID itself (visual, layout, action targets) and its field IDs ("<vid>.<n>").
            text = text.replace(f'"{vid}"', f'"{vid}_v{digest}"').replace(f'"{vid}.', f'"{vid}_v{digest}.')
    return json.loads(text)


def build_definition(dataset_arns: dict[str, str], column_types: dict[str, dict[str, str]] | None = None) -> dict[str, Any]:
    """column_types: dataset -> {shown column name: QuickSight type}, for cell formats (optional)."""
    _LEVELS.clear()
    _TOTALS.clear()
    _COLUMN_TYPES.clear()
    _COLUMN_TYPES.update(column_types or {})
    run_states = (["FAILED"], ["RUNNING"])
    results = (["FAIL", "ERROR"], ["WARN"])
    health = (["FAILED", "NEVER_RUN"], ["SUCCEEDED_WITH_WARNINGS", "NO_RUN", "RUNNING"])

    # 1. Pipelines --------------------------------------------------------------------------
    a_cols = ["Pipeline", "Needs attention", "Run date", "Step", "Step problem", "Details", "Start", "Owner", "Criticality"]
    attention = (["Failed"], ["Succeeded with warnings", "No run", "Running"])
    step_problems = (["Failed", "Rules failed"], ["Retried", "Rule warnings", "Running"])
    a_table = _with_actions(
        table("p_needs", "What needs attention: click a row to open the pipeline's steps", "attention", a_cols,
              sort=[("Attention order", "ASC"), ("Pipeline", "ASC"), ("Step attention order", "ASC"), ("Step", "ASC")],
              hidden=["Attention order", "Step attention order"],
              status={"Needs attention": attention, "Step problem": step_problems}),
        _drill("p_needs", a_cols, "Open the pipeline's steps", "run", step="all"))
    p_cols = ["Pipeline", "Health", "Run date", "Run status", "Start", "Duration (min)", "SLA breached", "Data quality",
              "Rules failed", "Rules warned", "AI findings", "Bad records", "Runs that day", "AI triage"]
    p_table = _with_actions(
        table("p_list", "All pipelines (needing attention first): click one to open its run", "days", p_cols,
              sort=[("Attention order", "ASC"), ("Pipeline", "ASC")], hidden=["Attention order"],
              status={"Health": health, "Data quality": results}),
        _drill("p_list", p_cols, "Open the pipeline run", "run", step="all"))
    pipelines = _sheet("pipelines", "1. Pipelines", _controls("p"),
                       "Each pipeline's run on the chosen date (Latest: its most recent run). First what needs "
                       "attention, with the steps to look at, then every pipeline. Click a row to open the pipeline's "
                       "run and steps. The filters apply to every sheet.", [
        _kpis("p_kpi", [
            ("pipelines", "Pipelines", _count("p_kpi_pipelines.v", "days", "Pipeline", distinct=True)),
            ("failed", "Failed", _total("p_kpi_failed.v", "days", "Is failed")),
            ("warned", "With warnings", _total("p_kpi_warned.v", "days", "Is warned")),
            ("norun", "No run", _total("p_kpi_norun.v", "days", "Is not run")),
            ("sla", "SLA breached", _total("p_kpi_sla.v", "days", "Is SLA breached")),
            ("duration", "Avg run (min)", _sum("p_kpi_duration.v", "days", "Duration (min)", "AVERAGE")),
            ("retries", "Retries", _total("p_kpi_retries.v", "days", "Retries")),
            ("ai", "AI findings", _total("p_kpi_ai.v", "days", "AI findings")),
            ("bad", "Rows quarantined", _total("p_kpi_bad.v", "days", "Bad records")),
        ]),
        [(a_table, 36, 8)],
        [(p_table, 36, 11)],
    ])

    # 2. Pipeline run -------------------------------------------------------------------------
    r_cols = ["Pipeline", "Run date", "Run status", "Start", "Duration (min)", "SLA breached", "Retries", "Data quality",
              "Rules failed", "Rules warned", "AI findings", "Bad records", "Airflow run"]
    r_table = _with_actions(
        table("r_run", "Run: click it to open its data quality", "runs", r_cols, sort="Start",
              links={"Airflow run": "Open in Airflow"}, status={"Run status": run_states, "Data quality": results}),
        _drill("r_run", r_cols, "Open the data quality report", "quality"))
    s_cols = ["Pipeline", "Step", "Attempt", "Step status", "Needs attention", "Details", "Start", "Duration (s)", "Read",
              "Inserted", "Updated", "Rejected", "Airflow log", "CloudWatch log", "dbt log"]
    s_table = _with_actions(
        table("r_step_list", "Step attempts (needing attention first): click one to open its data quality", "steps", s_cols,
              sort=[("Attention order", "ASC"), ("Pipeline", "ASC"), ("Start", "ASC")], hidden=["Attention order"],
              links={"Airflow log": "Airflow", "CloudWatch log": "CloudWatch", "dbt log": "dbt log"},
              status={"Step status": (["FAILED"], ["UP_FOR_RETRY", "RUNNING"]), "Needs attention": step_problems}),
        _drill("r_step_list", s_cols, "Open the step's data quality", "quality", step="row"))
    run = _sheet("run", "2. Pipeline run", _controls("r", step=True),
                 "The pipeline's run on the chosen date, and its step attempts, the ones that need attention "
                 "first. Pick a step to see only it.", [
        _kpis("r_kpi", [
            ("runs", "Runs", _count("r_kpi_runs.v", "runs", "Pipeline")),
            ("duration", "Run duration (min)", _sum("r_kpi_duration.v", "runs", "Duration (min)", "MAX")),
            ("steps", "Steps", _count("r_kpi_steps.v", "steps", "Step", distinct=True)),
            ("failed", "Failed attempts", _total("r_kpi_failed.v", "steps", "Is failed")),
            ("retried", "Retried attempts", _total("r_kpi_retried.v", "steps", "Is retried")),
            ("slowest", "Slowest step (s)", _sum("r_kpi_slowest.v", "steps", "Duration (s)", "MAX")),
            ("read", "Rows read", _total("r_kpi_read.v", "steps", "Read")),
            ("written", "Rows written", _total("r_kpi_written.v", "steps", "Rows written")),
            ("rejected", "Rows rejected", _total("r_kpi_rejected.v", "steps", "Rejected")),
        ]),
        [(r_table, 36, 4)],
        [(s_table, 36, 14)],
    ])

    # 3. Data quality -------------------------------------------------------------------------
    q_cols = ["Pipeline", "Step", "Rule", "Category", "Severity", "Result", "Message", "Rows checked", "Rows failed",
              "Rows quarantined", "AI verdict", "AI confidence", "AI findings", "Cached", "Airflow log", "AI transcript"]
    quality = _sheet("quality", "3. Data quality", _controls("q", step=True),
                     "Rule results, AI triage and quarantined rows of the selected run (Latest: the most recent), "
                     "for every step or the one picked.", [
        _kpis("q_kpi", [
            ("rules", "Rules evaluated", _count("q_kpi_rules.v", "dq", "Rule")),
            ("pass", "Passed", _total("q_kpi_pass.v", "dq", "Is pass")),
            ("warn", "Warned", _total("q_kpi_warn.v", "dq", "Is warn")),
            ("fail", "Failed or errored", _total("q_kpi_fail.v", "dq", "Is fail or error")),
            ("ai", "AI checks", _total("q_kpi_ai.v", "dq", "Is AI")),
            ("findings", "AI findings", _total("q_kpi_findings.v", "dq", "AI findings")),
            ("rows", "Rows failed", _total("q_kpi_rows.v", "dq", "Rows failed")),
            ("bad", "Rows quarantined", _total("q_kpi_bad.v", "bad", "Latest attempt")),
        ]),
        [(table("q_results", "Rule results (latest evaluation of each rule; failures first)", "dq", q_cols,
                sort=[("Result order", "ASC"), ("Step", "ASC"), ("Rule", "ASC")], hidden=["Result order"],
                links={"Airflow log": "Airflow", "AI transcript": "Transcript"}, status={"Result": results}), 36, 11)],
        [(table("q_triage", "AI triage of the run", "triage",
                ["Pipeline", "Run outcome", "Cause category", "Likely cause", "Summary", "Suggested actions", "AI transcript"],
                sort="Pipeline", sort_direction="ASC", links={"AI transcript": "Transcript"},
                status={"Run outcome": (["FAILED"], ["SUCCEEDED_WITH_WARNINGS"])}), 36, 5)],
        [(table("q_bad", "Quarantined rows", "bad", ["Pipeline", "Step", "Record key", "Failed rules", "Record", "Quarantined at"],
                sort="Quarantined at"), 36, 8)],
    ])

    selected = (
        "ifelse(((${pPipeline} = 'All') OR ({Pipeline} = ${pPipeline})) AND "
        "(((${pDate} = 'Latest') AND ({is_latest_run} = 1)) OR (({run_date_key} = ${pDate}) AND ({is_latest_for_date} = 1))), 1, 0)"
    )
    flags = {
        "days": {"Is failed": "{Health} = 'FAILED'", "Is warned": "{Health} = 'SUCCEEDED_WITH_WARNINGS'",
                 "Is not run": "{Health} = 'NEVER_RUN' OR {Health} = 'NO_RUN'", "Is SLA breached": "{SLA breached} = 'Yes'"},
        "steps": {"Is failed": "{Step status} = 'FAILED'", "Is retried": "{Step status} = 'UP_FOR_RETRY'"},
        "dq": {"Is pass": "{Result} = 'PASS'", "Is warn": "{Result} = 'WARN'",
               "Is fail or error": "{Result} = 'FAIL' OR {Result} = 'ERROR'", "Is AI": "{Category} = 'ai'"},
    }
    parameters = [("pDate", LATEST), ("pPipeline", ALL), ("pStep", ALL)]
    return _versioned_ids({
        "DataSetIdentifierDeclarations": [{"Identifier": ds, "DataSetArn": arn} for ds, arn in dataset_arns.items()],
        "ParameterDeclarations": [
            {"StringParameterDeclaration": {"Name": name, "ParameterValueType": "SINGLE_VALUED",
                                            "DefaultValues": {"StaticValues": [default]},
                                            "ValueWhenUnset": {"ValueWhenUnsetOption": "RECOMMENDED_VALUE"}}}
            for name, default in parameters
        ],
        "CalculatedFields": [
            *({"DataSetIdentifier": ds, "Name": "Pipeline selected",
               "Expression": "ifelse(${pPipeline} = 'All' OR {Pipeline} = ${pPipeline}, 1, 0)"} for ds in SHEET1_DATASETS),
            *({"DataSetIdentifier": ds, "Name": "Step selected",
               "Expression": "ifelse(${pStep} = 'All' OR {Step} = ${pStep}, 1, 0)"} for ds in STEP_DATASETS),
            *({"DataSetIdentifier": ds, "Name": name, "Expression": f"ifelse({condition}, 1, 0)"}
              for ds, fields in flags.items() for name, condition in fields.items()),
            {"DataSetIdentifier": "steps", "Name": "Rows written", "Expression": "coalesce({Inserted}, 0) + coalesce({Updated}, 0)"},
            {"DataSetIdentifier": "dq", "Name": "Result order",
             "Expression": "ifelse({Result} = 'FAIL', 0, {Result} = 'ERROR', 1, {Result} = 'WARN', 2, 3)"},
            *({"DataSetIdentifier": ds, "Name": "Selected", "Expression": selected} for ds in RUN_DATASETS),
            *_LEVELS.values(),
            *_TOTALS.values(),
        ],
        "Sheets": [pipelines, run, quality],
        "FilterGroups": [
            # Sheet 1 shows the chosen date key and pipeline of both its datasets.
            *(group for ds, ids in SHEET1_DATASETS.items() for group in _sheet1_filters(ds, *ids)),
            *(_selection_filter(f"selected_{ds}", ds, ["run", "quality"]) for ds in RUN_DATASETS),
            *(_selection_filter(f"step_{ds}", ds, ["run", "quality"], column="Step selected") for ds in STEP_DATASETS),
            _selection_filter("latest_results", "dq", ["quality"], column="Latest"),
        ],
    })

def definition_problems(definition: dict[str, Any], columns: dict[str, set[str]]) -> list[str]:
    """Offline checks: referenced columns exist, field and visual IDs are unique, layouts match visuals."""
    problems: list[str] = []
    calculated = {(c["DataSetIdentifier"], c["Name"]) for c in definition.get("CalculatedFields", [])}
    datasets = {d["Identifier"] for d in definition["DataSetIdentifierDeclarations"]}

    def nodes(node: Any):
        if isinstance(node, dict):
            yield node
            for value in node.values():
                yield from nodes(value)
        elif isinstance(node, list):
            for value in node:
                yield from nodes(value)

    for node in nodes(definition):
        if set(node) == {"DataSetIdentifier", "ColumnName"}:
            key = (node["DataSetIdentifier"], node["ColumnName"])
            if node["DataSetIdentifier"] not in datasets:
                problems.append(f"undeclared dataset {key[0]!r}")
            elif key not in calculated and key[1] not in columns.get(key[0], set()):
                problems.append(f"unknown column {key}")

    all_wells: list[str] = []
    visual_ids: list[str] = []
    for sheet in definition["Sheets"]:
        ids = [_visual_id(v) for v in sheet["Visuals"]]
        visual_ids += ids
        controls = [next(iter(c.values()))["FilterControlId"] for c in sheet.get("FilterControls", [])]
        controls += [next(iter(c.values()))["ParameterControlId"] for c in sheet.get("ParameterControls", [])]
        controls += [t["SheetTextBoxId"] for t in sheet.get("TextBoxes", [])]
        elements = sheet["Layouts"][0]["Configuration"]["GridLayout"]["Elements"]
        if sorted(e["ElementId"] for e in elements) != sorted(ids + controls):
            problems.append(f"sheet {sheet['SheetId']}: layout doesn't match its visuals and controls")
        for element in elements:
            if element["ColumnIndex"] + element["ColumnSpan"] > 36 or element["RowSpan"] > 21:
                problems.append(f"{element['ElementId']}: outside the 36-column grid or taller than 21 rows")
        for visual in sheet["Visuals"]:
            body = next(iter(visual.values()))
            wells = [n["FieldId"] for n in nodes(body["ChartConfiguration"]["FieldWells"]) if "FieldId" in n and "Column" in n]
            all_wells += wells
            used = {n["FieldId"] for n in nodes({k: v for k, v in body.items() if k != "VisualId"}) if "FieldId" in n}
            if used - set(wells):
                problems.append(f"{body['VisualId']}: options refer to fields not in its field wells: {sorted(used - set(wells))}")
    for label, values in (("field", all_wells), ("visual", visual_ids)):
        duplicates = sorted({v for v in values if values.count(v) > 1})
        if duplicates:
            problems.append(f"duplicate {label} IDs {duplicates}")
    for sheet in definition["Sheets"]:
        for visual in sheet["Visuals"]:
            body = next(iter(visual.values()))
            wells = {n["FieldId"] for n in nodes(body["ChartConfiguration"]["FieldWells"]) if "FieldId" in n and "Column" in n}
            sheet_ids = {s["SheetId"] for s in definition["Sheets"]}
            for action in body.get("Actions", []):
                for node in nodes(action):
                    if "SourceField" in node and node["SourceField"] not in wells:
                        problems.append(f"{body['VisualId']}: action reads field {node['SourceField']} that isn't in the visual")
                    if "TargetSheetId" in node and node["TargetSheetId"] not in sheet_ids:
                        problems.append(f"{body['VisualId']}: action opens unknown sheet {node['TargetSheetId']}")
                    sheet_visuals = {_visual_id(v) for v in sheet["Visuals"]}
                    for target in node.get("TargetVisuals", []) if isinstance(node.get("TargetVisuals"), list) else []:
                        if target not in sheet_visuals:
                            problems.append(f"{body['VisualId']}: action filters unknown visual {target}")
                    for field in (node.get("SelectedFieldsConfiguration") or {}).get("SelectedFields", []):
                        if field not in wells:
                            problems.append(f"{body['VisualId']}: action filters on field {field} that isn't in the visual")
    declared = {next(iter(p.values()))["Name"] for p in definition.get("ParameterDeclarations", [])}
    used_parameters = set(re.findall(r"\$\{(\w+)\}", json.dumps(definition.get("CalculatedFields", []))))
    for node in nodes(definition):
        for key in ("SourceParameterName", "ParameterName", "DestinationParameterName"):
            if isinstance(node.get(key), str):
                used_parameters.add(node[key])
    if used_parameters - declared:
        problems.append(f"undeclared parameters {sorted(used_parameters - declared)}")
    for group in definition.get("FilterGroups", []):
        for scope in group["ScopeConfiguration"]["SelectedSheets"]["SheetVisualScopingConfigurations"]:
            unknown = set(scope.get("VisualIds", [])) - set(visual_ids)
            if unknown:
                problems.append(f"filter group {group['FilterGroupId']} scopes unknown visuals {sorted(unknown)}")
    return problems


# AWS -------------------------------------------------------------------------------------


def dataset_columns(store, view: str) -> list[tuple[str, str]]:
    rows = store.query(
        "select column_name, data_type from information_schema.columns where table_schema = 'obs' "
        "and table_name = :p0 order by ordinal_position",
        [{"name": "p0", "value": view}],
    )
    if not rows:
        raise SystemExit(f"View obs.{view} doesn't exist; run scripts/warehouse.py setup first")
    columns = []
    for row in rows:
        kind = _TYPES.get(row["data_type"])
        if kind is None:
            raise SystemExit(f"obs.{view}.{row['column_name']}: no QuickSight type for {row['data_type']!r}")
        columns.append((row["column_name"], kind))
    return columns


def quicksight_user_arn(session, account: str, region: str, user: str | None) -> str:
    """ARN of a QuickSight user, by default the one for the caller (e.g. "Admin/jdoe" for role Admin, session jdoe)."""
    if user is None:
        caller = session.client("sts").get_caller_identity()["Arn"]
        parts = caller.split(":", 5)[-1].split("/")
        user = "/".join(parts[1:3]) if parts[0] == "assumed-role" else parts[-1]
    identity_region = region
    for _ in range(2):
        client = session.client("quicksight", region_name=identity_region)
        try:
            return client.describe_user(AwsAccountId=account, Namespace="default", UserName=user)["User"]["Arn"]
        except client.exceptions.AccessDeniedException as error:
            match = re.search(r"identity region is ([a-z0-9-]+)", str(error))
            if not match:
                raise
            identity_region = match.group(1)
        except client.exceptions.ResourceNotFoundException:
            raise SystemExit(f"No QuickSight user {user!r}; sign in to QuickSight once, or pass --user") from None
    raise SystemExit(f"Couldn't find the QuickSight identity region for user {user!r}")


def _wait(describe, done: set[str], failed: set[str], what: str) -> dict[str, Any]:
    for _ in range(120):
        item = describe()
        status = item.get("Status")
        if status in done:
            return item
        if status in failed:
            raise SystemExit(f"{what} failed: {json.dumps(item.get('ErrorInfo') or item.get('Errors'), default=str)}")
        time.sleep(5)
    raise SystemExit(f"{what} still {status} after 10 minutes")


def apply(session, region: str, account: str, outputs: dict[str, str], store, principals: list[str], prefix: str) -> str:
    qs = session.client("quicksight", region_name=region)
    secret = json.loads(session.client("secretsmanager").get_secret_value(SecretId=outputs["QuickSightReaderSecretArn"])["SecretString"])

    source_id = f"{prefix}-redshift"
    source = {
        "Name": f"{prefix} Redshift (dashboard views)",
        "DataSourceParameters": {"RedshiftParameters": {"Host": outputs["RedshiftEndpoint"], "Port": 5439,
                                                        "Database": outputs["RedshiftDatabaseName"]}},
        "Credentials": {"CredentialPair": {"Username": secret["username"], "Password": secret["password"]}},
        "VpcConnectionProperties": {"VpcConnectionArn": outputs["QuickSightVpcConnectionArn"]},
        "SslProperties": {"DisableSsl": False},
    }
    owners = [{"Principal": p, "Actions": DATA_SOURCE_ACTIONS} for p in principals]
    try:
        qs.describe_data_source(AwsAccountId=account, DataSourceId=source_id)
        qs.update_data_source(AwsAccountId=account, DataSourceId=source_id, **source)
        print(f"Updating data source {source_id}")
        created = False
    except qs.exceptions.ResourceNotFoundException:
        qs.create_data_source(AwsAccountId=account, DataSourceId=source_id, Type="REDSHIFT", Permissions=owners, **source)
        print(f"Creating data source {source_id}")
        created = True
    # QuickSight tests the connection while creating or updating; a failure reports why.
    data_source = _wait(lambda: qs.describe_data_source(AwsAccountId=account, DataSourceId=source_id)["DataSource"],
                        {"CREATION_SUCCESSFUL", "UPDATE_SUCCESSFUL"}, {"CREATION_FAILED", "UPDATE_FAILED"}, "Data source")
    if not created:
        qs.update_data_source_permissions(AwsAccountId=account, DataSourceId=source_id, GrantPermissions=owners)
    print(f"  {data_source['Status']}")

    dataset_arns: dict[str, str] = {}
    for ds, (view, labels) in DATASETS.items():
        dataset_id = f"{prefix}-{view.replace('_', '-')}"
        columns = dataset_columns(store, view)
        body = {
            "Name": f"{prefix} {view}",
            "PhysicalTableMap": {"view": {"RelationalTable": {
                "DataSourceArn": data_source["Arn"], "Schema": "obs", "Name": view,
                "InputColumns": [{"Name": name, "Type": kind} for name, kind in columns],
            }}},
            "LogicalTableMap": {"table": {
                "Alias": view,
                "Source": {"PhysicalTableId": "view"},
                **({"DataTransforms": renames} if (renames := [
                    {"RenameColumnOperation": {"ColumnName": c, "NewColumnName": labels[c]}} for c, _ in columns if c in labels
                ]) else {}),
            }},
            "ImportMode": "DIRECT_QUERY",
        }
        owners = [{"Principal": p, "Actions": DATA_SET_ACTIONS} for p in principals]
        try:
            qs.describe_data_set(AwsAccountId=account, DataSetId=dataset_id)
            response = qs.update_data_set(AwsAccountId=account, DataSetId=dataset_id, **body)
            qs.update_data_set_permissions(AwsAccountId=account, DataSetId=dataset_id, GrantPermissions=owners)
            verb = "Updated"
        except qs.exceptions.ResourceNotFoundException:
            response = qs.create_data_set(AwsAccountId=account, DataSetId=dataset_id, Permissions=owners, **body)
            verb = "Created"
        dataset_arns[ds] = response["Arn"]
        print(f"{verb} dataset {dataset_id} ({len(columns)} columns)")

    types = {ds: {labels.get(c, c): kind for c, kind in dataset_columns(store, view)} for ds, (view, labels) in DATASETS.items()}
    definition = build_definition(dataset_arns, types)
    names = {ds: set(columns) for ds, columns in types.items()}
    problems = definition_problems(definition, names)
    if problems:
        raise SystemExit("Dashboard definition problems:\n  - " + "\n  - ".join(problems))

    dashboard_id = f"{prefix}-observability"
    body = {
        "Name": "Data Pipeline Observability",
        "Definition": definition,
        "DashboardPublishOptions": {
            "AdHocFilteringOption": {"AvailabilityStatus": "ENABLED"},
            "ExportToCSVOption": {"AvailabilityStatus": "ENABLED"},
            "SheetControlsOption": {"VisibilityState": "EXPANDED"},
        },
        "VersionDescription": "scripts/dashboard.py apply",
    }
    owners = [{"Principal": p, "Actions": DASHBOARD_ACTIONS} for p in principals]
    try:
        qs.describe_dashboard(AwsAccountId=account, DashboardId=dashboard_id)
        response = qs.update_dashboard(AwsAccountId=account, DashboardId=dashboard_id, **body)
        created = False
    except qs.exceptions.ResourceNotFoundException:
        response = qs.create_dashboard(AwsAccountId=account, DashboardId=dashboard_id, Permissions=owners, **body)
        created = True
    version = int(response["VersionArn"].rsplit("/", 1)[-1])
    _wait(lambda: qs.describe_dashboard(AwsAccountId=account, DashboardId=dashboard_id, VersionNumber=version)["Dashboard"]["Version"],
          {"CREATION_SUCCESSFUL", "UPDATE_SUCCESSFUL"}, {"CREATION_FAILED", "UPDATE_FAILED"}, f"Dashboard version {version}")
    qs.update_dashboard_published_version(AwsAccountId=account, DashboardId=dashboard_id, VersionNumber=version)
    if not created:
        qs.update_dashboard_permissions(AwsAccountId=account, DashboardId=dashboard_id, GrantPermissions=owners)
    url = f"https://{region}.quicksight.aws.amazon.com/sn/dashboards/{dashboard_id}"
    print(f"Published dashboard version {version}: {url}")
    # Datasets an earlier version of this script created that the dashboard no longer uses.
    current = {f"{prefix}-{view.replace('_', '-')}" for view, _ in DATASETS.values()}
    paginator = qs.get_paginator("list_data_sets")
    for page in paginator.paginate(AwsAccountId=account):
        for summary in page.get("DataSetSummaries", []):
            dataset_id = summary["DataSetId"]
            if dataset_id.startswith(f"{prefix}-dash-") and dataset_id not in current:
                qs.delete_data_set(AwsAccountId=account, DataSetId=dataset_id)
                print(f"Deleted unused dataset {dataset_id}")
    return url


def status(session, region: str, account: str, prefix: str) -> int:
    qs = session.client("quicksight", region_name=region)
    try:
        source = qs.describe_data_source(AwsAccountId=account, DataSourceId=f"{prefix}-redshift")["DataSource"]
        print(f"Data source: {source['Status']}")
    except qs.exceptions.ResourceNotFoundException:
        print("Data source: not created (run apply)")
    for _, (view, _) in DATASETS.items():
        dataset_id = f"{prefix}-{view.replace('_', '-')}"
        try:
            qs.describe_data_set(AwsAccountId=account, DataSetId=dataset_id)
            print(f"Dataset {dataset_id}: exists")
        except qs.exceptions.ResourceNotFoundException:
            print(f"Dataset {dataset_id}: missing")
    try:
        dashboard = qs.describe_dashboard(AwsAccountId=account, DashboardId=f"{prefix}-observability")["Dashboard"]
        print(f"Dashboard: version {dashboard['Version']['VersionNumber']} {dashboard['Version']['Status']}")
        print(f"  https://{region}.quicksight.aws.amazon.com/sn/dashboards/{prefix}-observability")
    except qs.exceptions.ResourceNotFoundException:
        print("Dashboard: not created (run apply)")
    return 0


def main(argv: list[str] | None = None) -> int:
    import warehouse

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["apply", "status"])
    parser.add_argument("--user", action="append", help="QuickSight user name to share with (default: your own); repeatable")
    parser.add_argument("--profile")
    parser.add_argument("--region")
    parser.add_argument("--stack-name")
    args = parser.parse_args(argv)
    session, stack_name = warehouse.aws_session(args)
    region = session.region_name
    account = session.client("sts").get_caller_identity()["Account"]
    stack = session.client("cloudformation").describe_stacks(StackName=stack_name)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}
    prefix = outputs["MwaaEnvironmentName"]
    if args.command == "status":
        return status(session, region, account, prefix)
    missing = {"QuickSightVpcConnectionArn", "QuickSightReaderSecretArn"} - set(outputs)
    if missing:
        raise SystemExit(f"Stack {stack_name} has no {sorted(missing)}; deploy with obs:quicksightEnabled=true first")
    principals = [quicksight_user_arn(session, account, region, u) for u in (args.user or [None])]
    store = warehouse.admin_store(session, warehouse.stack_info(session, stack_name))
    apply(session, region, account, outputs, store, principals, prefix)
    return 0


if __name__ == "__main__":
    sys.exit(main())
