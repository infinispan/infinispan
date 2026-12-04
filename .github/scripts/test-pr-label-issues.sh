#!/bin/bash
# Tests for pr-find-issues.sh and pr-label-issues.sh.
#
# Both scripts are exercised through stubbed gh and mvn commands placed earlier
# on PATH. The stub gh serves canned pull request bodies and commit messages and
# takes its issue view/edit failure behaviour from the environment, so the
# labeller's report-and-continue behaviour can be asserted from exit codes,
# stdout and the stub call log.
#
# Requirements: bash, perl, grep (PCRE support), jq, awk, mktemp.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "${SCRIPT_DIR}/../.." && pwd)
WORK=$(mktemp -d)
LOG="${WORK}/gh-calls.log"

cleanup() { rm -rf "${WORK}"; }
trap cleanup EXIT

mkdir -p "${WORK}/bin" "${WORK}/cases"

# --- stubs ---------------------------------------------------------------
cat > "${WORK}/bin/gh" <<'STUB'
#!/bin/bash
set -u
printf 'gh %s\n' "$*" >> "${GH_TEST_LOG:?}"
if [ "$1" = "api" ]; then
    case "$2" in
        */pulls/*)
            jq -n --rawfile b "${GH_TEST_PR_BODY:?}" \
                '{body: $b, merge_commit_sha: "0000000000000000000000000000000000000bad"}'
            exit 0 ;;
        */commits/*)
            jq -n --rawfile m "${GH_TEST_COMMIT_MSG:?}" '{commit: {message: $m}}'
            exit 0 ;;
        *) exit 0 ;;
    esac
fi
if [ "$1" = "issue" ] && [ "$2" = "view" ]; then
    if [ -n "${GH_TEST_FLAKY_VIEW:-}" ]; then
        state="${GH_TEST_LOG}.flaky.view.$3"
        if [ ! -f "$state" ]; then
            : > "$state"
            echo "transient view error" >&2
            exit 1
        fi
    fi
    case " ${GH_TEST_VIEW_FAIL:-} " in *" $3 "*) exit 1 ;; esac
    exit 0
fi
if [ "$1" = "issue" ] && [ "$2" = "edit" ]; then
    if [ -n "${GH_TEST_FLAKY_EDIT:-}" ]; then
        state="${GH_TEST_LOG}.flaky.edit.$3"
        if [ ! -f "$state" ]; then
            : > "$state"
            echo "transient edit error" >&2
            exit 1
        fi
    fi
    case " ${GH_TEST_EDIT_FAIL:-} " in *" $3 "*) exit 1 ;; esac
    exit 0
fi
exit 0
STUB
cat > "${WORK}/bin/mvn" <<'STUB'
#!/bin/bash
echo "16.4.0-SNAPSHOT"
STUB
chmod +x "${WORK}/bin/gh" "${WORK}/bin/mvn"

# --- canned inputs -------------------------------------------------------
# Every scenario provides a PR body and a commit message; the commit message
# only matters for scenarios exercising the fallback in pr-find-issues.sh.
BODY="${WORK}/cases"
COMMIT_NO_KEYWORD="${BODY}/bracket.commit"
COMMIT_KEYWORD="${BODY}/keyword.commit"

cat > "${BODY}/placeholder-only.body" <<'EOF'
<!--- Closes: #00000 -->
EOF
cat > "${BODY}/quoted-placeholder.body" <<'EOF'
The `<!--- Closes: #00000 -->` placeholder in the PR template must not be parsed.
EOF
cat > "${BODY}/genuine.body" <<'EOF'
closes #18551
EOF
cat > "${BODY}/multiline-comment.body" <<'EOF'
Text.

<!---
Closes: #00000
-->

Closes: #18713
EOF
cat > "${BODY}/gt-in-comment.body" <<'EOF'
<!-- closes #456 > see diagram -->
Closes: #123
EOF
cat > "${BODY}/unterminated-comment.body" <<'EOF'
Closes: #1
<!--
Closes: #2
EOF
cat > "${BODY}/zero-digit.body" <<'EOF'
Closes: # nothing here
EOF
cat > "${BODY}/bad-and-good.body" <<'EOF'
Closes: #00000

Closes: #18713
EOF
cat > "${COMMIT_NO_KEYWORD}" <<'EOF'
[#18713] Fix the labeller placeholder parsing
EOF
cat > "${COMMIT_KEYWORD}" <<'EOF'
Fix the labeller placeholder parsing

Closes: #18713
EOF

# --- runners -------------------------------------------------------------
find_issues() { # find_issues <body-file> <commit-msg-file>
    GH_TEST_LOG="${LOG}" \
    GH_TEST_PR_BODY="$1" \
    GH_TEST_COMMIT_MSG="$2" \
    PATH="${WORK}/bin:${PATH}" \
    "${SCRIPT_DIR}/pr-find-issues.sh" 99999 infinispan/infinispan
}

label_issues() { # label_issues <body-file> <commit-msg-file> <view-fail> <edit-fail>
    (
        # pr-label-issues.sh invokes .github/scripts/pr-find-issues.sh via a
        # repository-relative path, so it must run from the repository root.
        cd "${REPO_ROOT}"
        GH_TEST_LOG="${LOG}" \
        GH_TEST_PR_BODY="$1" \
        GH_TEST_COMMIT_MSG="$2" \
        GH_TEST_VIEW_FAIL="$3" \
        GH_TEST_EDIT_FAIL="$4" \
        GH_TEST_FLAKY_VIEW="${GH_TEST_FLAKY_VIEW:-}" \
        GH_TEST_FLAKY_EDIT="${GH_TEST_FLAKY_EDIT:-}" \
        PATH="${WORK}/bin:${PATH}" \
        "${SCRIPT_DIR}/pr-label-issues.sh" 99999 infinispan/infinispan main
    )
}

# --- assertions ----------------------------------------------------------
failures=0
check() { # check <name> <expected> <actual>
    if [ "$2" = "$3" ]; then
        echo "PASS: $1"
    else
        echo "FAIL: $1 (expected [$2], got [$3])"
        failures=$((failures + 1))
    fi
}
check_log() { # check_log <name> <expected-present> <pattern>
    if grep -q "$3" "${LOG}"; then r=yes; else r=no; fi
    check "$1" "$2" "$r"
}

# Parser: comments must be ignored, genuine references kept.
out=$(find_issues "${REPO_ROOT}/.github/pull_request_template.md" "${COMMIT_NO_KEYWORD}")
check "PR template placeholder yields no issues" "" "${out}"
out=$(find_issues "${BODY}/placeholder-only.body" "${COMMIT_NO_KEYWORD}")
check "placeholder-only body yields no issues" "" "${out}"
out=$(find_issues "${BODY}/quoted-placeholder.body" "${COMMIT_NO_KEYWORD}")
check "backtick-quoted placeholder yields no issues" "" "${out}"
out=$(find_issues "${BODY}/genuine.body" "${COMMIT_NO_KEYWORD}")
check "genuine reference still parses" "18551" "${out}"
out=$(find_issues "${BODY}/multiline-comment.body" "${COMMIT_NO_KEYWORD}")
check "multiline comment is ignored" "18713" "${out}"
out=$(find_issues "${BODY}/gt-in-comment.body" "${COMMIT_NO_KEYWORD}")
check "comment containing > is ignored" "123" "${out}"
out=$(find_issues "${BODY}/unterminated-comment.body" "${COMMIT_NO_KEYWORD}")
check "unterminated comment hides the rest" "1" "${out}"
# A blank line emitted by the parser would be one byte of output even after
# command substitution, so an empty-result assertion cannot distinguish a
# stray blank match from no match; assert on raw bytes instead.
zero_bytes=$(find_issues "${BODY}/zero-digit.body" "${COMMIT_NO_KEYWORD}" | wc -c)
check "reference without digits emits no bytes" "0" "${zero_bytes}"

# Parser: commit-message fallback.
out=$(find_issues "${BODY}/placeholder-only.body" "${COMMIT_KEYWORD}")
check "commit-message fallback engages for placeholder-only body" "18713" "${out}"
out=$(find_issues "${BODY}/placeholder-only.body" "${COMMIT_NO_KEYWORD}")
check "[#N] commit message is not parsed (no keyword)" "" "${out}"

# Labeller: one bad reference must not suppress the rest.
: > "${LOG}"
rc=0
out=$(label_issues "${BODY}/bad-and-good.body" "${COMMIT_NO_KEYWORD}" "00000" "00000") || rc=$?
check "unresolvable reference does not abort the labeller" "0" "${rc}"
case "${out}" in
    *"WARNING: issue or pull request #00000"*) echo "PASS: unresolvable reference is reported" ;;
    *) echo "FAIL: unresolvable reference is reported"; failures=$((failures + 1)) ;;
esac
check_log "valid issue is still labelled" yes "issue edit 18713 -R infinispan/infinispan --add-label"
check_log "no doomed edit for the unresolvable reference" no "issue edit 00000"

# Labeller: a failing edit after a successful view is reported, not fatal.
: > "${LOG}"
rc=0
out=$(label_issues "${BODY}/bad-and-good.body" "${COMMIT_NO_KEYWORD}" "00000" "18713") || rc=$?
check "failing label edit does not abort the labeller" "0" "${rc}"
case "${out}" in
    *"WARNING: failed to add label"*) echo "PASS: failing label edit is reported" ;;
    *) echo "FAIL: failing label edit is reported"; failures=$((failures + 1)) ;;
esac

# Labeller: a transient view failure recovers on the retry, and the caller
# re-issues the view exactly once more.
: > "${LOG}"; rm -f "${LOG}".flaky.*
rc=0
out=$(GH_TEST_FLAKY_VIEW=1 label_issues "${BODY}/multiline-comment.body" "${COMMIT_NO_KEYWORD}" "" "") || rc=$?
check "transient view failure recovers" "0" "${rc}"
case "${out}" in
    *WARNING*) echo "FAIL: no WARNING after transient view failure"; failures=$((failures + 1)) ;;
    *) echo "PASS: no WARNING after transient view failure" ;;
esac
check "transient view failure results in one retry" "2" "$(grep -c 'issue view 18713' "${LOG}")"

# Labeller: a transient edit failure recovers on the retry.
: > "${LOG}"; rm -f "${LOG}".flaky.*
rc=0
out=$(GH_TEST_FLAKY_EDIT=1 label_issues "${BODY}/multiline-comment.body" "${COMMIT_NO_KEYWORD}" "" "") || rc=$?
check "transient edit failure recovers" "0" "${rc}"
case "${out}" in
    *WARNING*) echo "FAIL: no WARNING after transient edit failure"; failures=$((failures + 1)) ;;
    *) echo "PASS: no WARNING after transient edit failure" ;;
esac
check "transient edit failure results in one retry" "2" "$(grep -c 'issue edit 18713' "${LOG}")"

# Labeller: happy path — no warnings, edit attempted.
: > "${LOG}"
rc=0
out=$(label_issues "${BODY}/multiline-comment.body" "${COMMIT_NO_KEYWORD}" "" "") || rc=$?
check "happy path exits 0" "0" "${rc}"
case "${out}" in
    *WARNING*) echo "FAIL: no WARNING on happy path"; failures=$((failures + 1)) ;;
    *) echo "PASS: no WARNING on happy path" ;;
esac
check_log "issue edit attempted on happy path" yes "issue edit 18713 -R infinispan/infinispan --add-label"

if [ "${failures}" -ne 0 ]; then
    echo "${failures} scenario(s) failed"
    exit 1
fi
echo "all scenarios passed"
