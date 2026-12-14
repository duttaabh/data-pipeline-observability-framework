#!/usr/bin/env bash
# Phase 5: the AI validator step and failure triage. Runs acceptance scenarios 5, 7, 8, 9, 10
# and 11 (docs/poc-plan.md, section 6) on orders_pipeline:
#   7   avg_order_value per customer (SCENARIO_START + 4)  totals match; the AI logic check flags it
#   10  the AI logic rule set to severity error (same day)  ai_validate fails, publish doesn't run
#   11  Bedrock calls fail (same day)                       AI checks record ERROR; the run succeeds
#   5   volume drop to 3 million rows (SCENARIO_START + 5)  the AI variance check warns
#   8   GB amounts in pence (SCENARIO_START + 6)            the AI drift and variance checks flag GB
#   9   bad rows from Brazil only (SCENARIO_START + 7)      the AI integrity check names BR
# Before 7, 10 and 11, their day is generated and loaded clean. Scenario 3's triage is in phase 4.
#
# Usage: scripts/phases/phase5-ai-checks.sh [scenario numbers] [--dry-run]
#   e.g. phase5-ai-checks.sh 5 8    (default: all six)
#
# Scenario 10 adds "severity: error" to daily_sales_logic in config/dq_rules/orders_pipeline.yml
# and loads the rules, then puts the file back and loads them again, also if the script stops.
# Environment: SCENARIO_START (default 2026-12-12), as in phase 4. Days 5, 8 and 9 keep their
# problems as dashboard examples. Before: phase 4. Takes about 50 minutes.
source "$(dirname "$0")/common.sh"
parse_args "$@"
pick_python
check_aws

SELECTED=" ${ARGS[*]-} "
if [[ "${SELECTED}" == "  " ]]; then SELECTED=" 5 7 8 9 10 11 "; fi
wants() { [[ "${SELECTED}" == *" $1 "* ]]; }

D5="$(add_days "${SCENARIO_START}" 4)"   # scenarios 7, 10 and 11
D6="$(add_days "${SCENARIO_START}" 5)"
D7="$(add_days "${SCENARIO_START}" 6)"
D8="$(add_days "${SCENARIO_START}" 7)"
RULES=config/dq_rules/orders_pipeline.yml
gen() { trigger success "$1: generate $2" orders_source_generator "$3"; }
load() { trigger "$1" "$2: load $3" orders_pipeline "$4"; }

if wants 7 || wants 10 || wants 11; then
  step "A clean day for scenarios 7, 10 and 11 (${D5})"
  gen "clean day" "${D5}" "{\"order_date\": \"${D5}\"}"
  load success "clean day" "${D5}" "{\"order_date\": \"${D5}\"}"
fi
if wants 7; then
  step "Scenario 7: a logic bug the totals don't show (${D5})"
  load success "scenario 7" "${D5}" "{\"order_date\": \"${D5}\", \"demo_logic_bug\": \"avg_per_customer\"}"
fi
if wants 10; then
  step "Scenario 10: the AI logic rule blocks publish (${D5})"
  BACKUP="$(mktemp)"
  cp "${RULES}" "${BACKUP}"
  restore_rules() {
    trap - EXIT
    run cp "${BACKUP}" "${RULES}"
    rm -f "${BACKUP}"
    py scripts/warehouse.py load-rules
  }
  trap restore_rules EXIT
  run python3 scripts/phases/rule_severity.py "${RULES}" daily_sales_logic error
  py scripts/warehouse.py load-rules
  load failed "scenario 10" "${D5}" "{\"order_date\": \"${D5}\", \"demo_logic_bug\": \"avg_per_customer\"}"
  restore_rules
fi
if wants 11; then
  step "Scenario 11: Bedrock fails (${D5})"
  load success "scenario 11" "${D5}" "{\"order_date\": \"${D5}\", \"demo_ai_error\": true}"
fi
if wants 5; then
  step "Scenario 5: volume drop (${D6})"
  gen "scenario 5" "${D6}" "{\"order_date\": \"${D6}\", \"rows\": 3000000}"
  load success "scenario 5" "${D6}" "{\"order_date\": \"${D6}\"}"
fi
if wants 8; then
  step "Scenario 8: one country's amounts in pence (${D7})"
  gen "scenario 8" "${D7}" "{\"order_date\": \"${D7}\", \"defects\": {\"cents_country\": \"GB\"}}"
  load success "scenario 8" "${D7}" "{\"order_date\": \"${D7}\"}"
fi
if wants 9; then
  step "Scenario 9: bad rows from one country (${D8})"
  gen "scenario 9" "${D8}" "{\"order_date\": \"${D8}\", \"defects\": {\"null_customer\": 0.03, \"defect_country\": \"BR\"}}"
  load success "scenario 9" "${D8}" "{\"order_date\": \"${D8}\"}"
fi

summary "Check: AI verdicts and triage on the dashboard's Data quality sheet, or obs.dash_dq_results (category 'ai')
and obs.dash_triage (README, step 7). Next: scripts/phases/phase6-dashboard.sh"
