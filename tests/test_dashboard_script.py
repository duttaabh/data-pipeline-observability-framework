"""scripts/dashboard.py: the dashboard definition, checked offline against the dashboard views."""

from __future__ import annotations

import importlib.util
import sys

from conftest import REPO_ROOT, SQL_DIR

spec = importlib.util.spec_from_file_location("dashboard", REPO_ROOT / "scripts" / "dashboard.py")
dashboard = importlib.util.module_from_spec(spec)
sys.modules["dashboard"] = dashboard
spec.loader.exec_module(dashboard)


def _columns():
    from obs_sdk.testing import DuckDBStore

    store = DuckDBStore(SQL_DIR)
    columns = {}
    for ds, (view, labels) in dashboard.DATASETS.items():
        rows = store.query(f"select * from obs.{view} limit 0")
        names = [c[0] for c in store._connection.execute(f"select * from obs.{view} limit 0").description]
        assert rows == []
        assert set(labels) <= set(names), f"{view}: labels for columns that don't exist: {sorted(set(labels) - set(names))}"
        columns[ds] = {labels.get(n, n) for n in names}
    return columns


def test_definition_refers_only_to_real_columns_and_is_consistent() -> None:
    definition = dashboard.build_definition({ds: f"arn:aws:quicksight:us-east-2:111122223333:dataset/{ds}" for ds in dashboard.DATASETS})
    assert dashboard.definition_problems(definition, _columns()) == []
    assert [s["Name"] for s in definition["Sheets"]] == ["1. Pipelines", "2. Pipeline run", "3. Data quality"]


def test_every_run_dataset_names_its_pipeline_column_pipeline_for_the_selection() -> None:
    for ds in dashboard.RUN_DATASETS + ("days",):
        assert dashboard.DATASETS[ds][1]["pipeline_business_name"] == "Pipeline", ds


def _definition(types=None):
    return dashboard.build_definition({ds: "arn" for ds in dashboard.DATASETS}, types)


def _base(vid: str) -> str:
    """A visual ID without its version suffix (_v<hash of its configuration>)."""
    return vid.rsplit("_v", 1)[0]


def _visual(definition, vid):
    """The visual whose ID (without its version suffix) is `vid`."""
    return next(next(iter(v.values())) for s in definition["Sheets"] for v in s["Visuals"] if _base(next(iter(v.values()))["VisualId"]) == vid)


def _sheet(definition, sheet_id):
    return next(s for s in definition["Sheets"] if s["SheetId"] == sheet_id)


def test_the_checker_catches_mistakes() -> None:
    definition = _definition()
    needs, listing = _visual(definition, "p_needs"), _visual(definition, "p_list")
    needs["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"][0]["Column"]["ColumnName"] = "Nope"
    _sheet(definition, "run")["Layouts"][0]["Configuration"]["GridLayout"]["Elements"].pop()
    listing["Actions"][0]["ActionOperations"][0]["NavigationOperation"]["LocalNavigationConfiguration"]["TargetSheetId"] = "nowhere"
    problems = dashboard.definition_problems(definition, _columns())
    assert "unknown column ('attention', 'Nope')" in problems
    assert "sheet run: layout doesn't match its visuals and controls" in problems
    assert f"{listing['VisualId']}: action opens unknown sheet nowhere" in problems


def test_visual_ids_change_with_their_configuration() -> None:
    """Viewers keep a visual's old sort and columns under the same ID, so a changed visual gets a new one."""
    ids = lambda d: {_base(v): v for v in (next(iter(x.values()))["VisualId"] for s in d["Sheets"] for x in s["Visuals"])}
    before = ids(_definition())
    after = ids(_definition({"runs": {"Start": "DATETIME"}}))  # r_run's Start column gets a date format
    assert before["r_run"] != after["r_run"] and before["p_list"] == after["p_list"]
    run = _visual(_definition(), "r_run")
    fields = [w["FieldId"] for w in run["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"]]
    assert all(f.startswith(run["VisualId"] + ".") for f in fields)


def test_cells_get_formats_from_the_column_types() -> None:
    types = {"runs": {"Run date": "DATETIME", "Start": "DATETIME", "Pipeline": "STRING", "Bad records": "INTEGER"}}
    runs = _visual(_definition(types), "r_run")
    wells = {w["Column"]["ColumnName"]: w.get("FormatConfiguration") for w in runs["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"]}
    assert wells["Run date"]["DateTimeFormatConfiguration"]["DateTimeFormat"] == "MMM D, YYYY"
    assert wells["Start"]["DateTimeFormatConfiguration"]["DateTimeFormat"] == "MMM D, YYYY h:mm a"
    assert wells["Pipeline"] == {"StringFormatConfiguration": {"NullValueFormatConfiguration": {"NullString": "-"}}}
    assert wells["Retries"] is None, "columns without a known type keep QuickSight's default"


def _drill(definition, vid):
    visual = _visual(definition, vid)
    (action,) = visual["Actions"]
    navigate, set_params = action["ActionOperations"]
    assert action["Trigger"] == "DATA_POINT_CLICK"
    wells = visual["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"]
    column = {w["FieldId"]: w["Column"]["ColumnName"] for w in wells}
    values = {}
    for v in set_params["SetParametersOperation"]["ParameterValueConfigurations"]:
        value = v["Value"]
        values[v["DestinationParameterName"]] = (column[value["SourceField"]] if "SourceField" in value
                                                 else value["CustomValuesConfiguration"]["CustomValues"]["StringValues"])
    return navigate["NavigationOperation"]["LocalNavigationConfiguration"]["TargetSheetId"], values


def test_drill_down_pipelines_to_steps_to_data_quality() -> None:
    definition = _definition()
    # From sheet 1, a pipeline opens its run with every step (a step picked earlier is cleared).
    assert _drill(definition, "p_needs") == ("run", {"pPipeline": "Pipeline", "pStep": ["All"]})
    assert _drill(definition, "p_list") == ("run", {"pPipeline": "Pipeline", "pStep": ["All"]})
    # On sheet 2, the run opens its data quality; a step opens that step's.
    assert _drill(definition, "r_run") == ("quality", {"pPipeline": "Pipeline"})
    assert _drill(definition, "r_step_list") == ("quality", {"pPipeline": "Pipeline", "pStep": "Step"})


def test_selection_defaults_to_the_latest_run_of_all_pipelines_and_steps() -> None:
    definition = _definition()
    defaults = {p["StringParameterDeclaration"]["Name"]: p["StringParameterDeclaration"]["DefaultValues"]["StaticValues"]
                for p in definition["ParameterDeclarations"]}
    assert defaults == {"pDate": ["Latest"], "pPipeline": ["All"], "pStep": ["All"]}
    groups = {g["FilterGroupId"]: g for g in definition["FilterGroups"]}
    scope = lambda g: {c["SheetId"] for c in g["ScopeConfiguration"]["SelectedSheets"]["SheetVisualScopingConfigurations"]}
    for group in ("date_key", "days_pipeline", "attention_date_key", "attention_pipeline"):
        assert scope(groups[group]) == {"pipelines"}, group
    for ds in dashboard.RUN_DATASETS:
        assert scope(groups[f"selected_{ds}"]) == {"run", "quality"}, ds
    for ds in dashboard.STEP_DATASETS:
        assert scope(groups[f"step_{ds}"]) == {"run", "quality"}, ds
    controls = {s["SheetId"]: [next(iter(c.values()))["Title"] for c in s["ParameterControls"]] for s in definition["Sheets"]}
    assert controls == {"pipelines": ["Run date", "Pipeline"], "run": ["Run date", "Pipeline", "Step"],
                        "quality": ["Run date", "Pipeline", "Step"]}


def test_the_step_picker_shows_the_chosen_pipelines_steps() -> None:
    for sheet in ("run", "quality"):
        controls = {c["Dropdown"]["Title"]: c["Dropdown"] for c in _sheet(_definition(), sheet)["ParameterControls"]}
        step, pipeline = controls["Step"], controls["Pipeline"]
        (source,) = step["CascadingControlConfiguration"]["SourceControls"]
        assert source["SourceSheetControlId"] == pipeline["ParameterControlId"]
        assert source["ColumnToMatch"] == {"DataSetIdentifier": "stepchoices", "ColumnName": "pipeline_choice"}
    expressions = {(c["DataSetIdentifier"], c["Name"]): c["Expression"] for c in _definition()["CalculatedFields"]}
    for ds in dashboard.STEP_DATASETS:
        assert expressions[(ds, "Step selected")] == "ifelse(${pStep} = 'All' OR {Step} = ${pStep}, 1, 0)"
        assert dashboard.DATASETS[ds][1]["step_business_name"] == "Step", ds


def test_selection_expression_matches_the_views_latest_flags() -> None:
    (selected,) = {c["Expression"] for c in _definition()["CalculatedFields"] if c["Name"] == "Selected"}
    assert "${pDate} = 'Latest'" in selected and "{is_latest_run} = 1" in selected
    assert "{run_date_key} = ${pDate}" in selected and "{is_latest_for_date} = 1" in selected
    assert "${pPipeline} = 'All'" in selected and "{Pipeline} = ${pPipeline}" in selected


def test_every_sheet_starts_with_a_row_of_stats() -> None:
    definition = _definition()
    titles = {}
    for sheet in definition["Sheets"]:
        kpis = [v["KPIVisual"] for v in sheet["Visuals"] if "KPIVisual" in v]
        titles[sheet["SheetId"]] = [k["Title"]["FormatText"]["PlainText"] for k in kpis]
        elements = sheet["Layouts"][0]["Configuration"]["GridLayout"]["Elements"]
        row = [e for e in elements if e["ElementId"] in {k["VisualId"] for k in kpis}]
        assert {e["RowIndex"] for e in row} == {3} and sum(e["ColumnSpan"] for e in row) == 36, sheet["SheetId"]
    assert "Failed" in titles["pipelines"] and "AI findings" in titles["pipelines"]
    assert {"Run duration (min)", "Failed attempts", "Retried attempts", "Slowest step (s)"} <= set(titles["run"])
    assert {"Rules evaluated", "Failed or errored", "AI findings", "Rows quarantined"} <= set(titles["quality"])


def _sorted_by(listing):
    wells = listing["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"]
    by_id = {w["FieldId"]: w["Column"]["ColumnName"] for w in wells}
    return [(by_id[s["FieldSort"]["FieldId"]], s["FieldSort"]["Direction"]) for s in listing["ChartConfiguration"]["SortConfiguration"]["RowSort"]]


def test_needs_attention_table_lists_pipelines_and_steps_worst_first() -> None:
    definition = _definition()
    assert not [v for v in _sheet(definition, "pipelines")["Visuals"] if "BarChartVisual" in v], "a table, not a chart"
    needs = _visual(definition, "p_needs")
    columns = [w["Column"]["ColumnName"] for w in needs["ChartConfiguration"]["FieldWells"]["TableUnaggregatedFieldWells"]["Values"]]
    assert columns[:6] == ["Pipeline", "Needs attention", "Run date", "Step", "Step problem", "Details"]
    assert _sorted_by(needs)[:3] == [("Attention order", "ASC"), ("Pipeline", "ASC"), ("Step attention order", "ASC")]
    assert _sorted_by(_visual(definition, "p_list"))[0] == ("Attention order", "ASC")


def test_the_pipeline_run_lists_steps_that_need_attention_first() -> None:
    steps = _visual(_definition(), "r_step_list")
    assert _sorted_by(steps) == [("Attention order", "ASC"), ("Pipeline", "ASC"), ("Start", "ASC")]
    hidden = [o["FieldId"] for o in steps["ChartConfiguration"]["FieldOptions"]["SelectedFieldOptions"] if o.get("Visibility") == "HIDDEN"]
    assert len(hidden) == 1


def test_every_table_is_paginated() -> None:
    tables = [next(iter(v.values())) for s in _definition()["Sheets"] for v in s["Visuals"] if "TableVisual" in v]
    assert len(tables) == 7
    for table in tables:
        pages = table["ChartConfiguration"]["SortConfiguration"]["PaginationConfiguration"]
        assert pages["PageSize"] in (100, 500, 1000, 10000) and pages["PageNumber"] == 1, table["VisualId"]
