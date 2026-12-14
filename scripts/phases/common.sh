# Shared helpers for the phase scripts (scripts/phases/phase*.sh). Source it; don't run it.
#
# Every phase script accepts --dry-run (or DRY_RUN=1): print the commands without running them.
# Python commands use $PYTHON if set, else the first of the active virtualenv, sdk/.venv and
# python3 that has obs_sdk installed (pip install -e sdk). Works with the bash 3.2 that macOS ships.

set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

DRY_RUN="${DRY_RUN:-0}"
ARGS=()          # the script's arguments other than --dry-run and --help
RESULTS=()       # one line per checked run, for the summary
UNEXPECTED=0

# Print the comment block at the top of the calling script (its usage).
usage() {
  sed -n '2,/^[^#]/s/^# \{0,1\}//p' "$0"
}

parse_args() {
  local arg
  for arg in "$@"; do
    case "${arg}" in
      --dry-run|-n) DRY_RUN=1 ;;
      --help|-h) usage; exit 0 ;;
      *) ARGS+=("${arg}") ;;
    esac
  done
}

pick_python() {
  local candidate candidates=()
  if [[ -n "${PYTHON:-}" ]]; then
    candidates=("${PYTHON}")
  else
    if [[ -n "${VIRTUAL_ENV:-}" ]]; then candidates+=(python); fi
    if [[ -x "${REPO_ROOT}/sdk/.venv/bin/python" ]]; then candidates+=("${REPO_ROOT}/sdk/.venv/bin/python"); fi
    candidates+=(python3)
  fi
  if [[ "${DRY_RUN}" == 1 ]]; then PYTHON="${candidates[0]}"; return 0; fi
  for candidate in "${candidates[@]}"; do
    if "${candidate}" -c "import obs_sdk" 2>/dev/null; then PYTHON="${candidate}"; return 0; fi
  done
  echo "obs_sdk isn't installed for ${candidates[*]}. Run 'python3.12 -m venv sdk/.venv && sdk/.venv/bin/pip install -e sdk'" >&2
  echo "(or activate a virtualenv that has it, or set PYTHON)." >&2
  exit 1
}

# Stop early, with a clear message, if the AWS credentials for deploy.env's profile don't work.
check_aws() {
  if [[ "${DRY_RUN}" == 1 ]]; then return 0; fi
  local settings profile region
  settings="$(python3 scripts/deploy_env.py --shell 2>/dev/null)" || { echo "deploy.env is missing or invalid (copy deploy.env.example)." >&2; exit 1; }
  eval "${settings}"
  profile="${AWS_PROFILE:-<default credential chain>}"
  region="${AWS_REGION:-}"
  if [[ -z "${region}" ]]; then echo "AWS_REGION is not set in deploy.env." >&2; exit 1; fi
  if ! aws sts get-caller-identity --region "${region}" >/dev/null 2>&1; then
    echo "The AWS credentials for profile ${profile} don't work (expired or not signed in)." >&2
    echo "Refresh them (for example 'aws sso login --profile ${profile}'), then run this again." >&2
    exit 1
  fi
  echo "AWS profile: ${profile}  region: ${region}"
}

# Quote an argument for display, only when it needs it.
_shown() {
  case "$1" in
    *[!A-Za-z0-9_./:=@%+,-]*|"") printf "'%s'" "${1//\'/\'\\\'\'}" ;;
    *) printf '%s' "$1" ;;
  esac
}

# Print a command, then run it (unless --dry-run).
run() {
  local first=1 arg
  printf '+'
  for arg in "$@"; do
    if [[ ${first} == 1 && "${arg}" == "${PYTHON:-}" ]]; then arg=python; fi
    printf ' %s' "$(_shown "${arg}")"
    first=0
  done
  printf '\n'
  if [[ "${DRY_RUN}" == 1 ]]; then return 0; fi
  "$@"
}

py() { run "${PYTHON}" "$@"; }

step() { printf '\n== %s\n' "$*"; }

# trigger <expected: success|failed> <label> <dag_id> [conf JSON]
# Triggers a DAG run on MWAA, waits for it, and records whether it ended as expected. A run that
# is meant to fail (a demo scenario) doesn't stop the script.
trigger() {
  local expect="$1" label="$2" dag="$3" conf="${4:-}" state=success
  local command=("${PYTHON}" scripts/airflow_runs.py trigger "${dag}" --wait)
  if [[ -n "${conf}" ]]; then command+=(--conf "${conf}"); fi
  run "${command[@]}" || state=failed
  if [[ "${DRY_RUN}" == 1 ]]; then state="${expect} (dry run)"; fi
  case "${state}" in
    "${expect}"*) RESULTS+=("ok     ${label}: ${state}, as expected") ;;
    *) RESULTS+=("CHECK  ${label}: ${state}, expected ${expect}"); UNEXPECTED=$((UNEXPECTED + 1)) ;;
  esac
}

# add_days YYYY-MM-DD N
add_days() {
  python3 -c 'import datetime, sys; print(datetime.date.fromisoformat(sys.argv[1]) + datetime.timedelta(days=int(sys.argv[2])))' "$1" "$2"
}

summary() {
  if [[ ${#RESULTS[@]} -gt 0 ]]; then
    printf '\nSummary:\n'
    local line
    for line in "${RESULTS[@]}"; do printf '  %s\n' "${line}"; done
  fi
  if [[ -n "${1:-}" ]]; then printf '\n%s\n' "$1"; fi
  if [[ ${UNEXPECTED} -gt 0 ]]; then
    printf '\n%d run(s) ended differently than expected; see CHECK above.\n' "${UNEXPECTED}" >&2
    exit 1
  fi
}

# The demo dates. The PoC used 2026-12-05 to 2026-12-11 for the backfill and the eight days
# from 2026-12-12 for the scenarios; set SCENARIO_START to the day after your backfill.
SCENARIO_START="${SCENARIO_START:-2026-12-12}"
