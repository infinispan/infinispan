#!/usr/bin/env bash
# Consumer-side coverage for the docs-only decision in the Test workflow.
#
# The detector fixtures prove what the classifier decides. This file proves what the
# workflow does with that decision, which is the gap the review raised: run the failures
# offline, not just the classifier. It covers two things.
#
#   1. The consumer script's behaviour for every artifact state, including the two that
#      must never become a skip: a missing artifact and an unrecognised value.
#   2. The workflow gate itself. A pull request must never be able to hand the consumer a
#      `build-type` file, so the download and read steps must stay gated on
#      `event != 'pull_request'`. This is asserted against the workflow YAML, because it is
#      a property of the workflow rather than of the script.
#
# Run with no arguments from anywhere; exits nonzero on any failure.
set -uo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
WORKFLOW="${WORKFLOW:-$SCRIPT_DIR/../../workflows/on_build_do_test.yml}"
TEST_DIR=$(mktemp -d)
trap 'rm -rf "$TEST_DIR"' EXIT
export GITHUB_OUTPUT="$TEST_DIR/output"
TEST_COUNT=0
FAILED=0

pass() { TEST_COUNT=$((TEST_COUNT + 1)); echo "PASS: $1"; }
fail() { FAILED=$((FAILED + 1)); TEST_COUNT=$((TEST_COUNT + 1)); echo "FAIL: $1" >&2; }

run_consumer() {
  # run_consumer <expected> <description> [file-content|ABSENT]
  local expected=$1 description=$2 content=${3:-ABSENT}
  : > "$GITHUB_OUTPUT"
  rm -f "$TEST_DIR/build-type.txt"
  [[ $content == ABSENT ]] || printf '%s\n' "$content" > "$TEST_DIR/build-type.txt"
  if ! BUILD_TYPE_FILE="$TEST_DIR/build-type.txt" \
       bash "$SCRIPT_DIR/build-type-from-artifact.sh" > "$TEST_DIR/log" 2>&1; then
    cat "$TEST_DIR/log" >&2
    fail "$description (script exited nonzero)"
    return
  fi
  local actual
  actual=$(sed -n 's/^build-type=//p' "$GITHUB_OUTPUT")
  if [[ $actual == "$expected" ]]; then
    pass "$description"
  else
    cat "$TEST_DIR/log" >&2
    fail "$description (expected $expected, got '$actual')"
  fi
}

# --- the three legitimate decisions round-trip ---
run_consumer docs-only 'a docs-only artifact is consumed as docs-only' 'docs-only'
run_consumer skip      'a skip artifact is consumed as skip'          'skip'
run_consumer full      'a full artifact is consumed as full'          'full'

# --- everything else must fail closed to full validation ---
run_consumer full 'a missing artifact is full validation' ABSENT
run_consumer full 'an empty artifact is full validation' ''
run_consumer full 'an unknown value is full validation' 'docs'
run_consumer full 'a trailing-space value is full validation' 'full '
run_consumer full 'a PR-authored value is full validation' 'skip-everything'

if grep -qF '::warning::' "$TEST_DIR/log"; then
  pass 'an unrecognised value warns rather than failing silently'
else
  fail 'an unrecognised value did not warn'
fi

# --- the trust gate: a pull request must never supply this artifact ---
for step in 'Download build type' 'Read build type'; do
  block=$(awk -v want="$step" '
    $0 ~ "name: " want {found=1}
    found {print}
    found && /run:|uses:/ {if (++seen>1) exit}
  ' "$WORKFLOW")
  if grep -qF "github.event.workflow_run.event != 'pull_request'" <<< "$block"; then
    pass "'$step' stays gated to non-pull-request events"
  else
    fail "'$step' is no longer gated to non-pull-request events"
  fi
done

# The PR path must go through the trusted detector instead, not the artifact.
if grep -qF 'uses: ./.github/actions/detect-changes' "$WORKFLOW"; then
  pass 'the pull-request path still classifies through the trusted action'
else
  fail 'the pull-request path no longer uses the trusted detect-changes action'
fi
if grep -qF "if: github.event.workflow_run.event == 'pull_request'" "$WORKFLOW"; then
  pass 'the trusted-action step is explicitly scoped to pull requests'
else
  fail 'the trusted-action step is not scoped to pull requests'
fi

# --- the Native Tests checks must be reported with the right identity ---
# The Native Tests ruleset requires these exact contexts from integration 15368
# (github-actions). A docs-only PR never runs pull_request_native_cli.yml because of its
# paths-ignore, so on_build_do_test.yml must publish them itself from the workflow token.
native=$(awk '/name: Report omitted native build checks/{f=1} f{print} f&&/post-check-runs.sh/{exit}' "$WORKFLOW")
for ctx in "'build (ubuntu-latest)'" "'build (windows-2022)'"; do
  if grep -qF "$ctx" <<< "$native"; then
    pass "the omitted native check $ctx is reported"
  else
    fail "the omitted native check $ctx is not reported"
  fi
done

# Created by the workflow token, not the Infinispan App token: the ruleset pins the
# integration id, so an app-created check at the same name would not satisfy it.
if grep -qF 'GH_TOKEN: ${{ github.token }}' <<< "$native"; then
  pass 'native checks are created by the workflow token, matching the ruleset integration'
else
  fail 'native checks are not created by the workflow token'
fi
if grep -qF 'GH_TOKEN: ${{ steps.app-token.outputs.token }}' <<< "$native"; then
  fail 'native checks use the app token, which carries a different integration id'
else
  pass 'native checks do not use the app token'
fi

# Only publish when the classification says the work was intentionally omitted.
if grep -qF "needs.get-info.outputs.build-type == 'docs-only'" <<< "$native"; then
  pass 'native check reporting is limited to docs-only/skip classifications'
else
  fail 'native check reporting is not gated on the classification'
fi

# --- the skip job must check out the helper scripts it runs ---
# skip-test-reports runs `bash .github/actions/detect-changes/post-check-runs.sh`, but its
# steps run on a fresh runner: the get-info job's checkout does not carry over. Without a
# checkout of its own the step fails with exit 127 before any required check is posted,
# which is exactly the failure PR 18694 exposed. The workflow is asserted directly because
# this is a property of the job's step ordering, not of any script.
skipjob=$(awk '/^  skip-test-reports:/{f=1} f{print} f&&/^  ci-build-test-pr:/{exit}' "$WORKFLOW")

# Extract one step block from the job text: from a "- uses:" or "- name:" line up to the
# next one, so assertions reason about a single step instead of the whole job block.
step_block() {
  # step_block <start-regex>; prints the first matching step, or nothing
  awk -v re="$1" '
    /^      - (uses|name):/ {
      if (emit) { printf "%s", buf; exit }
      buf=$0 "\n"; emit=(buf ~ re); next
    }
    buf != "" { buf = buf $0 "\n" }
    END { if (emit && buf != "") printf "%s", buf }
  ' <<< "$skipjob"
}

checkout=$(step_block 'uses: actions/checkout@')
if [[ -n $checkout ]]; then
  pass 'the skip job checks out the repository before running the report steps'
else
  fail 'the skip job runs post-check-runs.sh without a checkout, so the script is absent'
fi

# A checkout that is present but conditionally disabled is as absent as none: a step
# guarded by `if: false` (or any condition that cannot hold on this job) passes a plain
# text search while never running, so the step itself must be unconditional.
if [[ -n $checkout ]] && ! grep -qE '^\s+if:' <<< "$checkout"; then
  pass 'the skip job checkout is not conditionally disabled'
else
  fail 'the skip job checkout is guarded by an if:, so it can be skipped at run time'
fi

# The checkout must precede the first report step, not merely exist in the job.
checkout_line=$(grep -nF 'uses: actions/checkout@' <<< "$skipjob" | head -1 | cut -d: -f1)
report_line=$(grep -nF 'bash .github/actions/detect-changes/post-check-runs.sh' <<< "$skipjob" | head -1 | cut -d: -f1)
if [[ -n ${checkout_line:-} && -n ${report_line:-} && $checkout_line -lt $report_line ]]; then
  pass 'the skip job checkout precedes the first post-check-runs invocation'
else
  fail 'the skip job does not check out before invoking post-check-runs.sh'
fi

# Only .github/ is needed; a sparse checkout keeps the job light. Assert the actual
# sparse-checkout value of the checkout step (not the surrounding comments, which also
# mention .github/) includes the directory holding the helper scripts.
if grep -qF 'sparse-checkout:' <<< "$checkout"; then
  # The value lines sit two spaces deeper than the `sparse-checkout:` key, so the
  # block ends at the first line indented no deeper than the key itself.
  if awk '/sparse-checkout:/{f=1; next} f && !/^            /{exit} f{print}' <<< "$checkout" | grep -qF '.github/'; then
    pass 'the skip job sparse checkout includes .github/'
  else
    fail 'the skip job sparse checkout does not include .github/'
  fi
fi

# POST /check-runs needs checks: write. The Test workflow is the only one that posts
# required checks from post-check-runs.sh, so a missing permission would make the whole
# docs-only path fail and leave the required checks absent.
if command -v grep >/dev/null && grep -qE '^\s+checks:\s+write\s*$' "$WORKFLOW"; then
  pass 'the Test workflow grants checks: write for the required check runs'
else
  fail 'the Test workflow does not grant checks: write, so check runs cannot be created'
fi

if [[ $FAILED == 0 ]]; then
  echo "All $TEST_COUNT consumer checks passed"
else
  echo "$FAILED of $TEST_COUNT consumer checks failed" >&2
  exit 1
fi