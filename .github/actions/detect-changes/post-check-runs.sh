#!/usr/bin/env bash
# Post one check run per required check name, retrying transient API failures.
#
# The skip path used to loop `gh api` directly under `set -e`: one rate-limited or flaky
# call aborted the loop, so every check name after it was never created and stayed pending
# on the PR. Each name is now attempted independently with bounded retries, and a name that
# still fails is reported loudly and re-raised at the end so the job fails visibly instead of
# leaving required checks silently absent.
#
# Inputs (env): GITHUB_REPOSITORY, GH_TOKEN, SOURCE_HEAD_SHA, CONCLUSION, TITLE, SUMMARY,
# and CHECK_NAMES as a newline-separated list.
set -uo pipefail

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${SOURCE_HEAD_SHA:?SOURCE_HEAD_SHA is required}"
: "${CONCLUSION:?CONCLUSION is required}"
: "${TITLE:?TITLE is required}"
: "${SUMMARY:?SUMMARY is required}"
: "${CHECK_NAMES:?CHECK_NAMES is required}"

ATTEMPTS=${CHECK_POST_ATTEMPTS:-3}

created=0
failed=()

while IFS= read -r CHECK_NAME; do
  [[ -n ${CHECK_NAME// /} ]] || continue
  ok=false
  for attempt in $(seq 1 "$ATTEMPTS"); do
    if gh api \
        -X POST \
        "repos/$GITHUB_REPOSITORY/check-runs" \
        -f name="$CHECK_NAME" \
        -f head_sha="$SOURCE_HEAD_SHA" \
        -f status=completed \
        -f conclusion="$CONCLUSION" \
        -f "output[title]=$TITLE" \
        -f "output[summary]=$SUMMARY" > /dev/null 2>&1; then
      ok=true
      break
    fi
    echo "::warning::Check run '$CHECK_NAME' attempt $attempt/$ATTEMPTS failed"
    # Back off only when another attempt remains, so a hard failure is not slowed down.
    if [[ $attempt -lt $ATTEMPTS ]]; then
      sleep $(( attempt * 2 ))
    fi
  done
  if [[ $ok == true ]]; then
    created=$((created + 1))
  else
    failed+=("$CHECK_NAME")
    # Distinct from a warning: this check will not exist at all for this commit.
    echo "::error::Check run '$CHECK_NAME' could not be created after $ATTEMPTS attempts"
  fi
done <<< "$CHECK_NAMES"

echo "Check runs created: $created, failed: ${#failed[@]}"

if [[ ${#failed[@]} -gt 0 ]]; then
  # Fail the job so the missing checks are visible in the run, not just in the log.
  printf 'Missing required checks: %s\n' "${failed[*]}" >&2
  exit 1
fi
