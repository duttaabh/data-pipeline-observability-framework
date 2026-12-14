#!/usr/bin/env bash
# Phase 2: job inventory and run logging. Creates the obs schema (tables, views, roles, grants),
# loads the job inventory and the data quality rules, and runs the run-logging demo DAG twice:
# once as is (a retried step, then success) and once with a failing step (scenario 12).
#
# Usage: scripts/phases/phase2-run-logging.sh [--dry-run]
#
# Before: phase 1 (the smoke test's first query creates the MWAA role's database user). Safe to
# re-run; run it again after changing sql/, config/inventory or config/dq_rules. Takes 5 minutes.
source "$(dirname "$0")/common.sh"
parse_args "$@"
pick_python
check_aws

step "Check the inventory and rules offline"
py scripts/warehouse.py validate-inventory

step "Schema, roles and grants; inventory; rules"
py scripts/warehouse.py setup
py scripts/warehouse.py load-inventory
py scripts/warehouse.py load-rules

step "Run logging demo (scenario 12)"
trigger success "run logging demo" obs_run_logging_demo
trigger failed "run logging demo with a failing step" obs_run_logging_demo '{"fail_publish": true}'

summary "Check: obs.run_stats and obs.pipeline_run_stats for pipeline_id 'obs_run_logging_demo' (README, step 4).
Next: scripts/phases/phase3-orders.sh"
