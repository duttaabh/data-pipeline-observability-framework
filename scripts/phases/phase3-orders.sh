#!/usr/bin/env bash
# Phase 3: the sample orders pipeline. Backfills days of orders, oldest first: for each day the
# source generator writes the extract (10 million rows by default), then orders_pipeline loads it
# into silver and gold with dbt. These days are the history the AI checks compare with.
#
# Usage: scripts/phases/phase3-orders.sh [--days N] [--end-date YYYY-MM-DD] [--rows N] [--dry-run]
#   --days      days to load (default obs:ordersBackfillDays in infra/cdk.json, 7)
#   --end-date  last day (default yesterday, UTC). The PoC used 2026-12-11.
#   --rows      rows per day (default obs:ordersRowsPerDay, 10 million); 100000 for a quick run
#
# Before: phase 2. Takes about 7 minutes per 10-million-row day.
source "$(dirname "$0")/common.sh"
parse_args "$@"
pick_python
check_aws

step "Backfill orders"
STATE=success
py scripts/airflow_runs.py backfill-orders ${ARGS[@]+"${ARGS[@]}"} || STATE=failed
if [[ "${DRY_RUN}" == 1 ]]; then STATE="success (dry run)"; fi
case "${STATE}" in
  success*) RESULTS+=("ok     backfill: ${STATE}") ;;
  *) RESULTS+=("CHECK  backfill: a run failed; it stops at the first failure"); UNEXPECTED=1 ;;
esac

summary "Check: gold.daily_sales has a row per country for each day; obs.run_stats has every step with dbt log links.
Next: scripts/phases/phase4-data-quality.sh with SCENARIO_START set to the day after the backfill."
