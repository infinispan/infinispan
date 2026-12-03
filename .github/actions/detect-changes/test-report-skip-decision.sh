#!/usr/bin/env bash
# Decide the Publish Test Report skip decision for one exact Test workflow attempt.
#
# The workflow_run payload names the run id *and* the attempt that triggered this
# workflow. The jobs API filters to one attempt only, so `filter=latest` answers a
# different question: after a rerun it reports the newer attempt's jobs, and a report
# workflow started by the earlier attempt then reads a skip decision that attempt never
# made. This queries the triggering attempt explicitly.
#
# Two failure modes are deliberately not fatal:
#   * the jobs API fails or is rate-limited  -> publish (the pre-skip behaviour)
#   * no "Skip Test Reports" job in that attempt -> publish
# Skipping is what a *passing* required check is made of, so the unsafe answer must never
# be the default. Exiting nonzero here would fail `get-info` and leave every dependent
# report job skipped, which leaves the checks the Test workflow already created pending
# until a human reruns the workflow.
set -uo pipefail

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GITHUB_OUTPUT:?GITHUB_OUTPUT is required}"

TEST_RUN_ID=${TEST_RUN_ID:-}
TEST_RUN_ATTEMPT=${TEST_RUN_ATTEMPT:-}

emit() {
  echo "tests-skipped=$1" >> "$GITHUB_OUTPUT"
  echo "test-run-attempt=$2" >> "$GITHUB_OUTPUT"
  echo "Decided tests-skipped=$1 for run $TEST_RUN_ID attempt $2"
}

publish() {
  # Unconfirmed skip status never suppresses report publication.
  [[ -n ${1:-} ]] && echo "Publishing reports: $1"
  emit false "$2"
  exit 0
}

[[ $TEST_RUN_ID =~ ^[0-9]+$ ]] || publish "run id is missing or not numeric" ""
[[ $TEST_RUN_ATTEMPT =~ ^[1-9][0-9]*$ ]] || publish "run attempt is missing or not numeric" ""

# One attempt's jobs only. --paginate is kept because a large attempt can exceed one page;
# the attempt filter keeps every page consistent with the attempt that triggered us.
JOBS=$(gh api --paginate \
  "repos/$GITHUB_REPOSITORY/actions/runs/$TEST_RUN_ID/attempts/$TEST_RUN_ATTEMPT/jobs?per_page=100" \
  --jq '[.jobs[] | {name: .name, conclusion: .conclusion}]' 2>/dev/null)
status=$?

if [[ $status -ne 0 || -z $JOBS ]]; then
  publish "jobs API request failed or returned nothing (exit $status)" "$TEST_RUN_ATTEMPT"
fi

if ! jq -e 'type == "array"' <<< "$JOBS" > /dev/null 2>&1; then
  publish "jobs API response was not a JSON array" "$TEST_RUN_ATTEMPT"
fi

# The skip job is the only thing that may make this workflow suppress its reports, and only
# when it actually succeeded. A failed or cancelled skip job means the Test workflow did not
# establish a skip, so reports are published.
CONCLUSION=$(jq -r '[.[] | select(.name == "Skip Test Reports") | .conclusion] | first // empty' <<< "$JOBS")
if [[ -z $CONCLUSION ]]; then
  publish "no Skip Test Reports job in attempt $TEST_RUN_ATTEMPT" "$TEST_RUN_ATTEMPT"
fi

if [[ $CONCLUSION == success ]]; then
  emit true "$TEST_RUN_ATTEMPT"
else
  publish "Skip Test Reports concluded '$CONCLUSION' in attempt $TEST_RUN_ATTEMPT" "$TEST_RUN_ATTEMPT"
fi
