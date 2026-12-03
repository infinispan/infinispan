#!/usr/bin/env bash
# Offline fixtures for the report-side halves of the #18638 review.
#
# Both new scripts are exercised through a mocked `gh`, so behaviour that previously needed
# a real run to observe (an API failure, a rate limit, a rerun with a different skip
# decision) is reproducible offline. Run with no arguments; exits nonzero on any failure.
#
# The mock supports only the endpoints the scripts are supposed to use. A script that
# reaches for `jobs?filter=latest` therefore fails the fixture rather than passing quietly.
set -uo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "$TEST_DIR"' EXIT
export GITHUB_OUTPUT="$TEST_DIR/output"
TEST_COUNT=0
FAILED=0

pass() { TEST_COUNT=$((TEST_COUNT + 1)); echo "PASS: $1"; }
fail() { FAILED=$((FAILED + 1)); TEST_COUNT=$((TEST_COUNT + 1)); echo "FAIL: $1" >&2; }

mkdir -p "$TEST_DIR/bin" "$TEST_DIR/api"

cat > "$TEST_DIR/bin/gh" <<'MOCK'
#!/usr/bin/env bash
set -uo pipefail
printf '%s\n' "$*" >> "${TEST_DIR:?}/gh-calls"

[[ ${MOCK_RATE_LIMITED:-} != all ]] || { echo 'gh: API rate limit exceeded (HTTP 403)' >&2; exit 1; }

# ---- check-run posting ----
if [[ ${1:-} == api && ${2:-} == -X && ${3:-} == POST ]]; then
  [[ ${4:-} == repos/*/check-runs ]] || { echo "Unexpected POST: $*" >&2; exit 1; }
  name=
  for arg in "$@"; do [[ $arg == name=* ]] && name=${arg#name=} && break; done
  # Exact match only, so "Test Report Result" does not also match "Test Report Result db2".
  if [[ -n ${MOCK_CHECK_FAIL_NAMES:-} ]] \
      && grep -Fxq -- "$name" <<< "${MOCK_CHECK_FAIL_NAMES}"; then
    echo "gh: Validation Failed (HTTP 422) for $name" >&2
    exit 1
  fi
  echo '{"ok":true}'
  exit 0
fi

[[ ${1:-} == api ]] || { echo "Unexpected gh invocation: $*" >&2; exit 1; }
shift
[[ ${1:-} == --paginate ]] && shift
endpoint=${1:-}   # remaining flags (-f ...) are irrelevant for the mocked GET

if [[ $endpoint =~ ^repos/[^/]+/[^/]+/actions/runs/([0-9]+)/attempts/([0-9]+)/jobs ]]; then
  run=${BASH_REMATCH[1]} attempt=${BASH_REMATCH[2]}
  file="${TEST_DIR:?}/api/jobs-${run}-${attempt}.json"
  case "${MOCK_MODE:-ok}" in
    error)   echo 'gh: Server Error (HTTP 500)' >&2; exit 1 ;;
    empty)   exit 0 ;;
    notjson) echo 'not json at all'; exit 0 ;;
  esac
  [[ -f $file ]] || { echo "gh: Not Found (HTTP 404) run $run attempt $attempt" >&2; exit 1; }
  jq -c '[.jobs[] | {name: .name, conclusion: .conclusion}]' "$file"
  exit 0
fi

echo "Unexpected endpoint: $endpoint" >&2
exit 1
MOCK
chmod +x "$TEST_DIR/bin/gh"
export PATH="$TEST_DIR/bin:$PATH" TEST_DIR
export GITHUB_REPOSITORY=owner/repo

jobs_json() {
  # jobs_json <file> <skip-conclusion|none>
  local file=$1 skip=$2
  if [[ $skip == none ]]; then
    jq -cn '{jobs: [{name: "Maven Test", conclusion: "success"}]}' > "$file"
  else
    jq -cn --arg c "$skip" '{jobs: [{name: "Maven Test", conclusion: "failure"},
                                   {name: "Skip Test Reports", conclusion: $c}]}' > "$file"
  fi
}

run_decision() {
  # run_decision <expected tests-skipped> <description> [VAR=VALUE ...] [UNSET=VAR ...]
  local expected=$1 description=$2; shift 2
  : > "$GITHUB_OUTPUT"; : > "$TEST_DIR/gh-calls"
  local -a unset_vars=() env_args=()
  local pair
  for pair in "$@"; do
    if [[ $pair == UNSET=* ]]; then unset_vars+=("${pair#UNSET=}"); else env_args+=("$pair"); fi
  done
  local -a cmd=(env "${env_args[@]}" bash "$SCRIPT_DIR/test-report-skip-decision.sh")
  if [[ ${#unset_vars[@]} -gt 0 ]]; then
    local -a unset_args=()
    for pair in "${unset_vars[@]}"; do unset_args+=(-u "$pair"); done
    cmd=(env "${unset_args[@]}" "${env_args[@]}" bash "$SCRIPT_DIR/test-report-skip-decision.sh")
  fi
  if ! "${cmd[@]}" > "$TEST_DIR/log" 2>&1; then
    cat "$TEST_DIR/log" >&2
    fail "$description (script exited nonzero)"
    return
  fi
  local actual
  actual=$(sed -n 's/^tests-skipped=//p' "$GITHUB_OUTPUT")
  if [[ $actual == "$expected" ]]; then
    pass "$description"
  else
    cat "$TEST_DIR/log" >&2
    fail "$description (expected tests-skipped=$expected, got '$actual')"
  fi
}

# ---------------------------------------------------------------------------
# Attempt binding. tests-skipped=true means "suppress reports", so a skip is only
# decided when the triggering attempt's skip job succeeded.
# ---------------------------------------------------------------------------
jobs_json "$TEST_DIR/api/jobs-900-1.json" success
run_decision true 'successful skip job in the triggering attempt suppresses reports' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1

run_decision true 'queries the attempt-scoped endpoint' TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1
if grep -q 'runs/900/attempts/1/jobs' "$TEST_DIR/gh-calls" && ! grep -q 'filter=latest' "$TEST_DIR/gh-calls"; then
  pass 'the request names run 900 attempt 1 and never asks for the latest attempt'
else
  cat "$TEST_DIR/gh-calls" >&2
  fail 'the request did not name the triggering attempt'
fi

# The rerun case: attempts 2 and 3 recorded no skip, but this report workflow was
# triggered by attempt 1, which did skip. `filter=latest` would have said otherwise.
jobs_json "$TEST_DIR/api/jobs-900-2.json" none
jobs_json "$TEST_DIR/api/jobs-900-3.json" failure
run_decision true 'a rerun that did not skip does not change the decision for attempt 1' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1
run_decision true 'a rerun with a failed skip job does not change the decision for attempt 1' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1
run_decision false 'attempt 2 is decided from attempt 2 when it is the triggering attempt' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=2

# ---------------------------------------------------------------------------
# Fail-safe direction: anything unconfirmed publishes reports (tests-skipped=false).
# ---------------------------------------------------------------------------
run_decision false 'missing Skip Test Reports job publishes reports' \
  TEST_RUN_ID=901 TEST_RUN_ATTEMPT=1
jobs_json "$TEST_DIR/api/jobs-902-1.json" failure
run_decision false 'failed skip job publishes reports' TEST_RUN_ID=902 TEST_RUN_ATTEMPT=1
jobs_json "$TEST_DIR/api/jobs-903-1.json" cancelled
run_decision false 'cancelled skip job publishes reports' TEST_RUN_ID=903 TEST_RUN_ATTEMPT=1
run_decision false 'jobs API error publishes reports instead of failing the job' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1 MOCK_MODE=error
run_decision false 'jobs API returning nothing publishes reports' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1 MOCK_MODE=empty
run_decision false 'non-JSON response publishes reports' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1 MOCK_MODE=notjson
run_decision false 'rate-limited jobs API publishes reports' \
  TEST_RUN_ID=900 TEST_RUN_ATTEMPT=1 MOCK_RATE_LIMITED=all
run_decision false 'missing run id publishes reports' UNSET=TEST_RUN_ID TEST_RUN_ATTEMPT=1
run_decision false 'invalid run id publishes reports' TEST_RUN_ID='900/x' TEST_RUN_ATTEMPT=1
run_decision false 'missing attempt publishes reports' TEST_RUN_ID=900 UNSET=TEST_RUN_ATTEMPT
run_decision false 'attempt zero publishes reports' TEST_RUN_ID=900 TEST_RUN_ATTEMPT=0

# ---------------------------------------------------------------------------
# Check-run posting: one refused request must not hide the later checks.
# ---------------------------------------------------------------------------
run_checks() {
  # run_checks <expected-exit> <description> [VAR=VALUE ...]
  local expected=$1 description=$2; shift 2
  : > "$TEST_DIR/gh-calls"
  env "$@" bash "$SCRIPT_DIR/post-check-runs.sh" > "$TEST_DIR/log" 2>&1
  local rc=$?
  if [[ $rc -ne $expected ]]; then
    cat "$TEST_DIR/log" >&2
    fail "$description (expected exit $expected, got $rc)"
  else
    pass "$description"
  fi
}

NAMES=$'Test Report Result\nTest Report Result db2\nTest Report Rolling Upgrades (latest)'
run_checks 0 'all check names post cleanly' \
  SOURCE_HEAD_SHA=abc CONCLUSION=skipped TITLE='Tests skipped' SUMMARY='s' \
  CHECK_NAMES="$NAMES" CHECK_POST_ATTEMPTS=2
posted=$(grep -c 'check-runs' "$TEST_DIR/gh-calls" || true)
if [[ $posted -eq 3 ]]; then
  pass 'one POST per check name when nothing fails'
else
  fail "expected 3 POSTs, saw $posted"
fi

# A name that always fails must be retried, must not stop the others, and must fail the job.
run_checks 1 'a permanently failing name fails the job visibly' \
  SOURCE_HEAD_SHA=abc CONCLUSION=skipped TITLE='t' SUMMARY='s' CHECK_NAMES="$NAMES" \
  CHECK_POST_ATTEMPTS=2 MOCK_CHECK_FAIL_NAMES='Test Report Result db2'
attempts_db2=$(grep -c 'name=Test Report Result db2' "$TEST_DIR/gh-calls" || true)
attempts_first=$(grep -c 'name=Test Report Result -f' "$TEST_DIR/gh-calls" || true)
attempts_last=$(grep -c 'name=Test Report Rolling Upgrades (latest)' "$TEST_DIR/gh-calls" || true)
if [[ $attempts_db2 -eq 2 && $attempts_first -eq 1 && $attempts_last -eq 1 ]]; then
  pass 'failed name retried twice, successes posted once, later names still posted'
else
  cat "$TEST_DIR/gh-calls" >&2
  fail "expected db2=2 first=1 last=1, saw db2=$attempts_db2 first=$attempts_first last=$attempts_last"
fi
if grep -qF '::error::Check run' "$TEST_DIR/log" && grep -qF 'Missing required checks' "$TEST_DIR/log"; then
  pass 'the missing check is reported as an error and named in the failure'
else
  fail 'the missing check was not surfaced as an error'
fi

run_checks 1 'an empty check name list is not silently treated as success' \
  SOURCE_HEAD_SHA=abc CONCLUSION=skipped TITLE='t' SUMMARY='s' CHECK_NAMES=''

echo "All $TEST_COUNT report-side checks passed"
[[ $FAILED == 0 ]]