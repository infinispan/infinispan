#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "$TEST_DIR"' EXIT
export GITHUB_OUTPUT="$TEST_DIR/output"
TEST_COUNT=0

assert_build() {
  local expected=$1 description=$2
  : > "$GITHUB_OUTPUT"
  rm -f "$TEST_DIR/metadata-calls"
  if ! bash "$SCRIPT_DIR/detect-changes.sh" > "$TEST_DIR/log" 2>&1; then
    cat "$TEST_DIR/log" >&2
    echo "FAIL: $description (detector failed)" >&2
    exit 1
  fi
  if [[ $(cat "$GITHUB_OUTPUT") != "build-type=$expected" ]]; then
    cat "$TEST_DIR/log" >&2
    echo "FAIL: $description (expected $expected)" >&2
    exit 1
  fi
  TEST_COUNT=$((TEST_COUNT + 1))
  echo "PASS: $description"
}

assert_skip() {
  local source=$1 expected=$2 description=$3
  : > "$GITHUB_OUTPUT"
  if ! SOURCE_CONCLUSION="$source" bash "$SCRIPT_DIR/skip-conclusion.sh" > "$TEST_DIR/skip-log" 2>&1; then
    cat "$TEST_DIR/skip-log" >&2
    echo "FAIL: $description (skip script failed)" >&2
    exit 1
  fi
  if [[ $(cat "$GITHUB_OUTPUT") != "skip-conclusion=$expected" ]]; then
    cat "$TEST_DIR/skip-log" >&2
    echo "FAIL: $description (expected skip-conclusion=$expected)" >&2
    exit 1
  fi
  TEST_COUNT=$((TEST_COUNT + 1))
  echo "PASS: $description"
}

commit() {
  git add .
  git -c commit.gpgsign=false commit -qm test
  export GITHUB_SHA
  GITHUB_SHA=$(git rev-parse HEAD)
}

reset_repo() {
  git reset --hard -q "$BASE_SHA"
  git clean -fdq
  export EVENT_NAME=pull_request
}

mkdir "$TEST_DIR/repo"
cd "$TEST_DIR/repo"
git init -q
git config user.email test@example.com
git config user.name Test
mkdir core documentation
echo 'class Source {}' > core/Source.java
echo Docs > documentation/topic.adoc
commit
export BASE_SHA EVENT_NAME=pull_request
BASE_SHA=$GITHUB_SHA
assert_build skip 'empty diff'

echo Readme > README.md
mkdir nested
echo Instructions > nested/AI-CODE.md
echo License > LICENSE.txt
echo Ignored > .gitignore
commit
assert_build skip 'accessory-only changes'

echo More >> documentation/topic.adoc
commit
assert_build docs-only 'documentation and accessory changes'

echo Docs > $'documentation/a space\nand newline.adoc'
commit
assert_build docs-only 'documentation filename with spaces and a newline'

echo 'class Source { int value; }' > core/Source.java
commit
assert_build full 'mixed code and documentation changes'
export EVENT_NAME=push
echo More >> README.md
commit
assert_build full 'push checks every commit, not just the last'

reset_repo
git mv core/Source.java documentation/Source.adoc
commit
assert_build full 'source renamed into documentation'

reset_repo
git mv core/Source.java Source.md
commit
assert_build full 'source renamed into an ignored Markdown path'

reset_repo
rm core/Source.java
commit
assert_build full 'source deletion'

ORIGINAL_BASE=$BASE_SHA
for BASE_SHA in '' 0000000000000000000000000000000000000000 ffffffffffffffffffffffffffffffffffffffff; do
  assert_build full "missing history defaults to full ($BASE_SHA)"
done
BASE_SHA=$ORIGINAL_BASE

# Exercise the trusted API path with actual JSON parsing and no network access.
mkdir "$TEST_DIR/bin"
cat > "$TEST_DIR/bin/gh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  'api repos/owner/repo/pulls/42')
    [[ "${MOCK_FAILURE:-}" != metadata ]] || exit 1
    if [[ -f "$FIXTURES/metadata-calls" ]]; then
      cat "$FIXTURES/after.json"
    else
      touch "$FIXTURES/metadata-calls"
      cat "$FIXTURES/before.json"
    fi
    ;;
  'api --paginate --slurp repos/owner/repo/pulls/42/files?per_page=100')
    [[ "${MOCK_FAILURE:-}" != files ]] || exit 1
    cat "$FIXTURES/pages.json"
    ;;
  'api repos/owner/repo/actions/runs/123')
    [[ "${MOCK_FAILURE:-}" != run ]] || exit 1
    cat "$FIXTURES/run.json"
    ;;
  *) echo "Unexpected gh invocation: $*" >&2; exit 1 ;;
esac
MOCK
chmod +x "$TEST_DIR/bin/gh"
export PATH="$TEST_DIR/bin:$PATH" FIXTURES="$TEST_DIR"
export EVENT_NAME=workflow_run SOURCE_EVENT=pull_request PR_NUMBER=42
export SOURCE_HEAD_SHA=head GITHUB_REPOSITORY=owner/repo MOCK_FAILURE=''
export SOURCE_HEAD_REPO=wburns/infinispan SOURCE_HEAD_BRANCH=18637/docs_only_required_checks
export SOURCE_RUN_ID=123 SOURCE_RUN_ATTEMPT=1 SOURCE_CONCLUSION=success
export SOURCE_ASSOCIATED_PRS='[{"number":42,"head":{"sha":"head"},"base":{"sha":"base"}}]'

metadata() {
  jq -cn --arg head "${1:-head}" --arg base "${2:-base}" --argjson count "${3:-1}" \
    '{head: {sha: $head, ref: "18637/docs_only_required_checks", repo: {full_name: "wburns/infinispan"}},
      base: {sha: $base}, changed_files: $count}' > "$TEST_DIR/before.json"
  cp "$TEST_DIR/before.json" "$TEST_DIR/after.json"
}

run_meta() {
  jq -cn --arg head "${1:-head}" --argjson attempt "${2:-1}" \
    '{head_sha: $head, run_attempt: $attempt, event: "pull_request"}' > "$TEST_DIR/run.json"
}

run_meta

metadata head base 2
echo '[[{"filename":"documentation/topic.adoc"}],[{"filename":"README.md"}]]' > "$TEST_DIR/pages.json"
assert_build docs-only 'paginated documentation and accessory files'

metadata
echo '[[{"filename":"README.md"}]]' > "$TEST_DIR/pages.json"
assert_build skip 'trusted accessory-only classification'
printf '%s\n' '[[{"filename":"documentation/a space\nand newline.adoc"}]]' > "$TEST_DIR/pages.json"
assert_build docs-only 'API filename with spaces and a newline'
echo '[[{"filename":"documentation/topic.adoc","previous_filename":"core/Source.java"}]]' > "$TEST_DIR/pages.json"
assert_build full 'API rename includes removed source'
echo skip > build-type.txt
echo '[[{"filename":"core/Source.java"}]]' > "$TEST_DIR/pages.json"
assert_build full 'PR artifact cannot waive code tests'

echo '[[{"filename":"README.md"}]]' > "$TEST_DIR/pages.json"
metadata old
assert_build full 'stale PR head'
metadata head base 3000
assert_build full 'API file limit'
metadata head base 2
assert_build full 'incomplete API file list'
metadata
jq '.head.sha = "new"' "$TEST_DIR/before.json" > "$TEST_DIR/after.json"
assert_build full 'PR head changes during pagination'
metadata
jq '.base.sha = "new"' "$TEST_DIR/before.json" > "$TEST_DIR/after.json"
assert_build full 'PR base changes during pagination'
metadata
PR_NUMBER='' assert_build full 'unidentified PR'
PR_NUMBER='42/invalid' assert_build full 'invalid PR number'
SOURCE_EVENT=push assert_build full 'unexpected source event'
MOCK_FAILURE=metadata assert_build full 'metadata request failure'
MOCK_FAILURE=files assert_build full 'file request failure'
echo 'invalid JSON' > "$TEST_DIR/before.json"
assert_build full 'invalid metadata JSON'
metadata
echo 'invalid JSON' > "$TEST_DIR/pages.json"
assert_build full 'invalid file list JSON'
echo '[[{"filename":null}]]' > "$TEST_DIR/pages.json"
assert_build full 'invalid filename metadata'
metadata head base 0
echo '[[]]' > "$TEST_DIR/pages.json"
assert_build skip 'empty trusted PR file list'

# Exact provenance: one associated PR matching the run number, head, and base.
metadata
echo '[[{"filename":"documentation/topic.adoc"}]]' > "$TEST_DIR/pages.json"
assert_build docs-only 'verified documentation change with exact provenance'
assert_skip success skipped 'successful source run may publish a skip'

# Fork pull requests carry an empty associated-PR list on the triggering run, so an
# empty list must still classify: the PR API below is checked against the run's head
# sha, head repository and head ref. Ambiguous or mismatched provenance still fails.
SOURCE_ASSOCIATED_PRS='[]' assert_build docs-only 'fork run without an associated pull request entry'
# Missing or ambiguous provenance falls back to full validation.
SOURCE_ASSOCIATED_PRS='[{"number":42,"head":{"sha":"head"},"base":{"sha":"base"}},{"number":43,"head":{"sha":"head"},"base":{"sha":"base"}}]' \
  assert_build full 'multiple associated pull requests'
SOURCE_ASSOCIATED_PRS='[{"number":43,"head":{"sha":"head"},"base":{"sha":"base"}}]' \
  assert_build full 'associated pull request number mismatch'
SOURCE_ASSOCIATED_PRS='[{"number":42,"head":{"sha":"other"},"base":{"sha":"base"}}]' \
  assert_build full 'associated pull request head mismatch'
SOURCE_ASSOCIATED_PRS='[{"number":42,"head":{"sha":"head"},"base":{"sha":""}}]' \
  assert_build full 'associated pull request without base'
metadata head otherbase
assert_build full 'pull request base changed since the run'
metadata
SOURCE_HEAD_REPO=other/repo assert_build full 'head repository mismatch'
SOURCE_HEAD_BRANCH=other-branch assert_build full 'head ref mismatch'

# Attempt provenance: a superseded or mismatched source attempt must not skip.
run_meta head 2
assert_build full 'superseded source run attempt'
run_meta other
assert_build full 'source run head mismatch'
run_meta
MOCK_FAILURE=run assert_build full 'source run request failure'

# Failed or cancelled source runs may classify docs-only but must stay non-passing.
metadata
echo '[[{"filename":"documentation/topic.adoc"}]]' > "$TEST_DIR/pages.json"
SOURCE_CONCLUSION=failure assert_build docs-only 'failed source run still classifies docs'
assert_skip failure failure 'failed source run must not publish a skip'
assert_skip cancelled failure 'cancelled source run must not publish a skip'
assert_skip '' failure 'missing source conclusion must not publish a skip'

echo "All $TEST_COUNT change-detection checks passed"
