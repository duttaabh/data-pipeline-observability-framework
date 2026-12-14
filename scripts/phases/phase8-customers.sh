#!/usr/bin/env bash
# Phase 8: more pipelines. Builds the customer dimension (SCD type 2) one business date at a time,
# then the customer orders fact for each date, then runs acceptance scenarios 15 and 14:
#   15  the fact's version join is off by a day (end date - 1)  build.validate fails, nothing published
#   14  the CRM sends conflicting rows (end date)               the dimension stops at the bad-row limit;
#                                                               customer_orders fails its upstream check
# Dates whose orders_pipeline run failed (scenarios 3 and 4) fail customer_orders' upstream check
# during the backfill; that's expected.
#
# Usage: scripts/phases/phase8-customers.sh [--start-date D] [--end-date D] [--skip-scenarios] [--dry-run]
#   --start-date  first business date (default 2026-12-05, the CRM snapshot's date; not earlier)
#   --end-date    last business date (default SCENARIO_START + 7, the last orders scenario day)
#
# Before: phases 3 to 5 for the same dates (customer_orders reads silver.orders). The dimension
# applies dates in order, so a re-run starts from the latest applied date. Takes about 4 minutes
# per date.
source "$(dirname "$0")/common.sh"
parse_args "$@"

START=2026-12-05
END="$(add_days "${SCENARIO_START}" 7)"
SCENARIOS=1
i=0
while [[ $i -lt ${#ARGS[@]} ]]; do
  case "${ARGS[$i]}" in
    --start-date) i=$((i + 1)); START="${ARGS[$i]}" ;;
    --end-date) i=$((i + 1)); END="${ARGS[$i]}" ;;
    --skip-scenarios) SCENARIOS=0 ;;
    *) echo "Unknown option ${ARGS[$i]}" >&2; usage >&2; exit 2 ;;
  esac
  i=$((i + 1))
done
BEFORE_END="$(add_days "${END}" -1)"
pick_python
check_aws

step "Customer dimension, then customer orders, ${START} to ${END}"
if py scripts/airflow_runs.py backfill-customers --start-date "${START}" --end-date "${END}"; then
  RESULTS+=("ok     backfill: every run succeeded")
else
  RESULTS+=("info   backfill: a run failed. Expected for customer_orders on dates whose orders run failed; any other failure needs a look (its summary is above)")
fi

if [[ ${SCENARIOS} == 1 ]]; then
  step "Scenario 15: the fact's customer version join is off by a day (${BEFORE_END})"
  trigger failed "scenario 15" customer_orders "{\"order_date\": \"${BEFORE_END}\", \"demo_logic_bug\": \"strict_validity\"}"

  step "Scenario 14: the CRM sends conflicting rows for 10% of the customers (${END})"
  trigger success "scenario 14: generate" customer_source_generator "{\"business_date\": \"${END}\", \"defects\": {\"duplicate\": 0.1}}"
  trigger failed "scenario 14: customer dimension" customer_dimension "{\"business_date\": \"${END}\"}"
  trigger failed "scenario 14: customer orders" customer_orders "{\"order_date\": \"${END}\"}"
fi

summary "Check: the dashboard's What needs attention table (Customer Dimension and Customer Orders), or
obs.dash_runs for pipeline_id like 'customer%' (README, step 9)."
