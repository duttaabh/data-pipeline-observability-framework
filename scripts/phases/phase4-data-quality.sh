#!/usr/bin/env bash
# Phase 4: deterministic data quality rules and the bad records table. Runs acceptance scenarios
# 1, 2, 3, 4 and 6 (docs/poc-plan.md, section 6) on orders_pipeline:
#   1  clean day (SCENARIO_START)                      every rule passes, gold published
#   2  a few bad rows (SCENARIO_START + 1)             quarantined to dq.bad_records, the rest load
#   3  more than 5% bad rows (SCENARIO_START + 2)      cleanse_conform fails, silver untouched, AI triage
#   4  a renamed column (SCENARIO_START + 3)           fails on the file headers before COPY
#   6  dbt includes cancelled orders (SCENARIO_START)  reconciliation fails, publish doesn't run; the
#                                                      day is then loaded again without the bug
#
# Usage: scripts/phases/phase4-data-quality.sh [scenario numbers] [--dry-run]
#   e.g. phase4-data-quality.sh 3 6    (default: all five)
#
# Environment: SCENARIO_START, the first scenario day (default 2026-12-12); use the day after the
# phase 3 backfill so the AI checks have history. Days 2, 3 and 4 keep their problems as
# dashboard examples. Before: phase 3. Takes about 40 minutes.
source "$(dirname "$0")/common.sh"
parse_args "$@"
pick_python
check_aws

SELECTED=" ${ARGS[*]-} "
if [[ "${SELECTED}" == "  " ]]; then SELECTED=" 1 2 3 4 6 "; fi
wants() { [[ "${SELECTED}" == *" $1 "* ]]; }

D1="${SCENARIO_START}"
D2="$(add_days "${D1}" 1)"
D3="$(add_days "${D1}" 2)"
D4="$(add_days "${D1}" 3)"
gen() { trigger success "$1: generate $2" orders_source_generator "$3"; }
load() { trigger "$1" "$2: load $3" orders_pipeline "$4"; }

if wants 1; then
  step "Scenario 1: clean data (${D1})"
  gen "scenario 1" "${D1}" "{\"order_date\": \"${D1}\"}"
  load success "scenario 1" "${D1}" "{\"order_date\": \"${D1}\"}"
fi
if wants 2; then
  step "Scenario 2: a few bad rows (${D2})"
  gen "scenario 2" "${D2}" "{\"order_date\": \"${D2}\", \"defects\": {\"null_customer\": 0.005, \"unknown_customer\": 0.005, \"negative_amount\": 0.005, \"duplicate\": 0.002}}"
  load success "scenario 2" "${D2}" "{\"order_date\": \"${D2}\"}"
fi
if wants 3; then
  step "Scenario 3: more than 5% bad rows (${D3})"
  gen "scenario 3" "${D3}" "{\"order_date\": \"${D3}\", \"defects\": {\"unknown_status\": 0.04, \"bad_currency\": 0.03}}"
  load failed "scenario 3" "${D3}" "{\"order_date\": \"${D3}\"}"
fi
if wants 4; then
  step "Scenario 4: a renamed column (${D4})"
  gen "scenario 4" "${D4}" "{\"order_date\": \"${D4}\", \"rows\": 1000000, \"defects\": {\"renamed_columns\": {\"amount\": \"order_amount\"}}}"
  load failed "scenario 4" "${D4}" "{\"order_date\": \"${D4}\"}"
fi
if wants 6; then
  step "Scenario 6: the dbt model includes cancelled orders (${D1}), then the day again without the bug"
  load failed "scenario 6" "${D1}" "{\"order_date\": \"${D1}\", \"demo_logic_bug\": \"include_cancelled\"}"
  load success "scenario 6, restore" "${D1}" "{\"order_date\": \"${D1}\"}"
fi

summary "Check: the dashboard's Data quality sheet, or obs.dash_dq_results and dq.bad_records for each run (README, step 6).
Next: scripts/phases/phase5-ai-checks.sh"
