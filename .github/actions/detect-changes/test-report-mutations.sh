#!/usr/bin/env bash
# Mutation harness: prove the report-side fixtures fail when each fix is reverted.
#
# A fixture that passes against both the fixed and the unfixed code proves nothing. This
# applies one targeted revert at a time to a copy of the tree and asserts the suite goes
# red, then restores. Run with no arguments.
set -uo pipefail

SRC=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

mutations=0
caught=0

run_suite() {
  # run_suite <dir>; echoes pass/fail count and returns the suite exit code
  ( cd "$1" && bash test-report-scripts.sh > "$WORK/out" 2>&1 )
}

check_mutation() {
  # check_mutation <name> <file> <python-mutation-expression>
  local name=$1 file=$2 expr=$3
  cp -a "$SRC/." "$WORK/tree/"
  python3 - "$WORK/tree/$file" "$expr" <<'PY' || { mutations=$((mutations + 1)); echo "FAIL: $name - mutation did not apply" >&2; rm -rf "$WORK/tree"; return; }
import sys, re
path, expr = sys.argv[1], sys.argv[2]
old, new = expr.split('|||')
text = open(path).read()
if old not in text:
    sys.exit(1)
open(path, 'w').write(text.replace(old, new, 1))
PY
  mutations=$((mutations + 1))
  if run_suite "$WORK/tree"; then
    echo "FAIL: $name — suite stayed green with the fix reverted" >&2
  else
    caught=$((caught + 1))
    printf 'PASS: %s — caught by %s fixture(s)\n' "$name" "$(grep -cE '^FAIL' "$WORK/out" || true)"
  fi
  rm -rf "$WORK/tree"
}

rm -rf "$WORK/tree"; cp -a "$SRC" "$WORK/tree"
if run_suite "$WORK/tree"; then
  echo "PASS: unmutated suite is green"
else
  echo "FAIL: unmutated suite is not green" >&2
  tail -5 "$WORK/out" >&2
  exit 1
fi
rm -rf "$WORK/tree"

# 1. Revert to the "latest attempt" query, which is what the rerun thread reports.
check_mutation 'skip decision queries the latest attempt again' test-report-skip-decision.sh \
  'runs/$TEST_RUN_ID/attempts/$TEST_RUN_ATTEMPT/jobs?per_page=100|||runs/$TEST_RUN_ID/jobs?filter=latest\&per_page=100'

# 2. Revert the fail-safe direction: an API failure fails the job again.
check_mutation 'jobs API failure fails get-info again' test-report-skip-decision.sh \
  'publish "jobs API request failed or returned nothing (exit $status)" "$TEST_RUN_ATTEMPT"|||exit 1'

# 3. Revert the retry loop to a single attempt.
check_mutation 'check-run posting does not retry' post-check-runs.sh \
  'for attempt in $(seq 1 "$ATTEMPTS"); do|||for attempt in 1; do'

# 4. Revert the aggregated failure: a failed name no longer fails the job.
check_mutation 'a missing check no longer fails the job' post-check-runs.sh \
  'exit 1|||exit 0'

# --- consumer-side mutations: caught by test-workflow-consumer.sh ---
# The consumer suite resolves the workflow relative to its own directory, so the copy is
# taken at the tree root and the mutation path is root-relative too.
check_consumer_mutation() {
  local name=$1 file=$2 expr=$3
  # Copy the repository root so workflows/ exists alongside the action scripts; the
  # consumer suite resolves the workflow relative to its own location.
  local root
  root=$(cd "$SRC/../../.." && pwd)
  cp -a "$root/." "$WORK/tree/"
  python3 - "$WORK/tree/$file" "$expr" <<'PY' || { mutations=$((mutations + 1)); echo "FAIL: $name - mutation did not apply" >&2; rm -rf "$WORK/tree"; return; }
import sys
path, expr = sys.argv[1], sys.argv[2]
parts = expr.split('|||')
old, new = parts[0], parts[1]
replace_all = len(parts) > 2 and parts[2] == 'all'
text = open(path).read()
if old not in text:
    sys.exit(1)
open(path, 'w').write(text.replace(old, new) if replace_all else text.replace(old, new, 1))
PY
  mutations=$((mutations + 1))
  if ( cd "$WORK/tree/.github/actions/detect-changes" && bash test-workflow-consumer.sh > "$WORK/out2" 2>&1 ); then
    echo "FAIL: $name - consumer suite stayed green with the behaviour broken" >&2
  else
    caught=$((caught + 1))
    printf 'PASS: %s - caught by %s consumer check(s)\n' "$name" "$(grep -cE '^FAIL' "$WORK/out2" || true)"
  fi
  rm -rf "$WORK/tree"
}

# 5. A missing artifact becomes a skip instead of full validation.
check_consumer_mutation 'a missing artifact no longer defaults to full' .github/actions/detect-changes/build-type-from-artifact.sh \
'  BUILD_TYPE=full
  # A build that published no artifact|||  BUILD_TYPE=skip
  # A build that published no artifact'

# 6. An unrecognised value is trusted instead of falling back to full.
check_consumer_mutation 'an unknown value is trusted' .github/actions/detect-changes/build-type-from-artifact.sh \
'    *)
      echo "::warning::build-type artifact contains '"'"'$BUILD_TYPE'"'"'; treating as full validation"
      BUILD_TYPE=full
      ;;|||    *)
      ;;&'

# 7. The pull-request gate is dropped from the workflow.
# Both download and read must be gated, so the mutation removes every occurrence; a
# single-occurrence mutation leaves the other guard in place and proves nothing.
check_consumer_mutation 'the pull-request gate is removed' .github/workflows/on_build_do_test.yml \
"if: github.event.workflow_run.event != 'pull_request'|||if: true|||all"

# 8. Native checks published by the app token: same context, wrong integration id.
#    The native step is the only one whose env uses the workflow token, so the mutation
#    targets that step's block specifically rather than every occurrence in the file.
check_consumer_mutation 'native checks use the app token' .github/workflows/on_build_do_test.yml \
"        if: needs.get-info.outputs.build-type == 'docs-only' || needs.get-info.outputs.build-type == 'skip'
        env:
          GH_TOKEN: \${{ github.token }}|||        if: needs.get-info.outputs.build-type == 'docs-only' || needs.get-info.outputs.build-type == 'skip'
        env:
          GH_TOKEN: \${{ steps.app-token.outputs.token }}"

# 9. One of the two required native contexts is dropped.
check_consumer_mutation 'a required native context is dropped' .github/workflows/on_build_do_test.yml \
"            'build (windows-2022)')|||            'build (macos-latest)')"

# 10. The skip job's checkout is removed: the report scripts then do not exist on the
#     job's runner and the step fails with exit 127 before any required check is posted.
#     The mutation deletes the checkout step itself; the trailing create-github-app-token
#     line anchors it to the skip job, whose checkout is the only one followed by it.
check_consumer_mutation 'the skip job checkout is removed' .github/workflows/on_build_do_test.yml \
"      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v6
        with:
          sparse-checkout: |
            .github/
          sparse-checkout-cone-mode: false
          fetch-depth: 1

      - uses: actions/create-github-app-token|||      - uses: actions/create-github-app-token"

echo "Mutations caught: $caught/$mutations"
[[ $caught == "$mutations" ]]