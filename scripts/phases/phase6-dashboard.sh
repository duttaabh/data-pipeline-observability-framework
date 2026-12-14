#!/usr/bin/env bash
# Phase 6: the QuickSight dashboard. Creates the read-only QuickSight database user (in
# warehouse.py setup), then the data source, datasets and the dashboard, and records the
# parameters of runs logged before obs_sdk recorded them.
#
# Usage: scripts/phases/phase6-dashboard.sh [--dry-run]
#
# Before: phase 1 with obs:quicksightEnabled true (QuickSight Enterprise in the account), and
# phase 2. Safe to re-run; run it again after changing the dashboard views or scripts/dashboard.py.
# Takes 5 minutes. It prints the dashboard URL.
source "$(dirname "$0")/common.sh"
parse_args "$@"
pick_python
check_aws

step "Schema and the QuickSight database user"
py scripts/warehouse.py setup

step "Data source, datasets and dashboard"
py scripts/dashboard.py apply
py scripts/airflow_runs.py record-run-params
py scripts/dashboard.py status

summary "Open the dashboard URL above. Next: scripts/phases/phase8-customers.sh (phase 7 is the docs)."
