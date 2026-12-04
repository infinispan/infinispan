#!/bin/bash -e

PR="$1"
REPO="$2"
REF="$3"

echo "**Branch:** [$REF](https://github.com/$REPO/tree/$REF)"
echo "**PR:** [$PR](https://github.com/$REPO/pull/$PR)"

LABEL=release/$(mvn -q help:evaluate -Dexpression=project.version -DforceStdout | awk -F- '{ print $1 }')

echo "**Label:** [$LABEL](https://github.com/$REPO/labels/$LABEL)"

gh api "/repos/$REPO/labels/$LABEL" --silent 2>/dev/null || gh label create -R "$REPO" "$LABEL" -c "0E8A16"

echo "**Updating issues:**"

ISSUES=$(.github/scripts/pr-find-issues.sh "$PR" "$REPO")
for ISSUE in $ISSUES; do
  echo "* [$ISSUE](https://github.com/$REPO/issues/$ISSUE)"
  # Resolve the reference with a read-only lookup before editing: an
  # unresolvable number never reaches the edit, and a single retry tolerates
  # transient API and rate-limit failures. The CLI error output is folded
  # into the warning so an unresolvable reference is distinguishable from
  # an authentication or API failure.
  view_ok=0
  view_err=""
  for attempt in 1 2; do
    if view_err=$(gh issue view "$ISSUE" -R "$REPO" --json number 2>&1 >/dev/null); then
      view_ok=1
      break
    fi
    if [ "$attempt" = 1 ]; then sleep 2; fi
  done
  view_err=$(printf '%s' "$view_err" | tr '\n' ' ')
  if [ "$view_ok" != 1 ]; then
    echo "* WARNING: issue or pull request #$ISSUE referenced by PR $PR could not be resolved or viewed (${view_err}); skipping it (see job log)"
    continue
  fi
  edit_ok=0
  edit_err=""
  for attempt in 1 2; do
    if edit_err=$(gh issue edit "$ISSUE" -R "$REPO" --add-label "$LABEL" $EXTRA_EDIT 2>&1 >/dev/null); then
      edit_ok=1
      break
    fi
    if [ "$attempt" = 1 ]; then sleep 2; fi
  done
  edit_err=$(printf '%s' "$edit_err" | tr '\n' ' ')
  if [ "$edit_ok" != 1 ]; then
    echo "* WARNING: failed to add label $LABEL to #$ISSUE (${edit_err}) (see job log)"
  fi
done
