#!/usr/bin/env bash
set -euo pipefail

# Shared exclusions for the Build and Test workflows.
IGNORED_PATHS=('**.md' 'LICENSE*' '.gitignore' '.gitattributes' '.editorconfig' 'CODEOWNERS')
DOCS_PATHS=('documentation/**')

WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR"' EXIT

pr_metadata() {
  gh api "$1" | jq -ce '
    {head: .head.sha, base: .base.sha, count: .changed_files,
     headRepo: .head.repo.full_name, headRef: .head.ref}
    | select((.head | type) == "string" and (.base | type) == "string"
        and (.headRepo | type) == "string" and (.headRef | type) == "string"
        and (.count | type) == "number")
    | select(.count >= 0 and .count < 3000 and .count == (.count | floor))'
}

source_run() {
  # Prove the triggering attempt is the current attempt of the exact source run.
  [[ "${SOURCE_RUN_ID:-}" =~ ^[0-9]+$ ]] || return 1
  [[ "${SOURCE_RUN_ATTEMPT:-}" =~ ^[1-9][0-9]*$ ]] || return 1
  local run
  run=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$SOURCE_RUN_ID" | jq -ce '
    {head: .head_sha, attempt: .run_attempt, event: .event}
    | select((.head | type) == "string"
        and (.attempt | type) == "number"
        and (.event | type) == "string")') || return 1
  [[ $(jq -r '.event' <<< "$run") == pull_request ]] || return 1
  [[ $(jq -r '.head' <<< "$run") == "$SOURCE_HEAD_SHA" ]] || return 1
  # A newer rerun makes this attempt stale: fall back to full validation.
  [[ $(jq -r '.attempt' <<< "$run") == "$SOURCE_RUN_ATTEMPT" ]] || return 1
}

associated_pr() {
  # Cross-check the run against its PR. The run payload's pull_requests array is empty
  # for pull requests whose head is a fork branch, so an empty array is not evidence of
  # anything and must not by itself force full validation.
  #
  # A populated array must still describe exactly this run: one entry, the same PR
  # number, and the same head sha. Anything else falls back to full validation.
  local associated count
  associated=${SOURCE_ASSOCIATED_PRS:-[]}
  count=$(jq -r 'if type == "array" then length else -1 end' <<< "$associated") || return 1
  case $count in
    0) return 0 ;;
    1)
      associated=$(jq -ce '
        .[0]
        | {number, head: .head.sha, base: .base.sha}
        | select((.number | type) == "number"
            and (.head | type) == "string"
            and (.base | type) == "string")' <<< "$associated") || return 1
      [[ $(jq -r '.number' <<< "$associated") == "${PR_NUMBER:-}" ]] || return 1
      [[ $(jq -r '.head' <<< "$associated") == "$SOURCE_HEAD_SHA" ]] || return 1
      ;;
    *) return 1 ;;
  esac
}

changed_files() {
  if [[ "$EVENT_NAME" == workflow_run ]]; then
    # Never run PR code or trust a PR-produced artifact to waive required tests.
    [[ "${SOURCE_EVENT:-}" == pull_request ]] || return 1
    [[ "${PR_NUMBER:-}" =~ ^[0-9]+$ ]] || return 1
    source_run || return 1
    local base payload_base endpoint before after count
    associated_pr || return 1
    endpoint="repos/$GITHUB_REPOSITORY/pulls/$PR_NUMBER"
    before=$(pr_metadata "$endpoint") || return 1
    [[ $(jq -r '.head' <<< "$before") == "$SOURCE_HEAD_SHA" ]] || return 1
    [[ $(jq -r '.headRepo' <<< "$before") == "${SOURCE_HEAD_REPO:-}" ]] || return 1
    [[ $(jq -r '.headRef' <<< "$before") == "${SOURCE_HEAD_BRANCH:-}" ]] || return 1
    # The base comes from the PR itself so it is available for fork pull requests, whose
    # run payload carries no associated-PR entry. When the payload did record a base the
    # two must agree, so a rewritten PR cannot silently move the comparison point.
    base=$(jq -r '.base' <<< "$before") || return 1
    # No associated-PR entry (fork head) means the API above is the only source of the
    # base. When the payload did carry an entry it must name this exact base: a present
    # but empty or all-zero base is a mismatch, not an absence.
    local payload_count
    payload_count=$(jq -r 'if type == "array" then length else -1 end' \
      <<< "${SOURCE_ASSOCIATED_PRS:-[]}") || return 1
    if [[ $payload_count == 1 ]]; then
      payload_base=$(jq -r '.[0].base.sha // ""' \
        <<< "${SOURCE_ASSOCIATED_PRS:-[]}") || return 1
      [[ -n $payload_base && $payload_base != 0000000000000000000000000000000000000000 ]] || return 1
      [[ $payload_base == "$base" ]] || return 1
    fi
    count=$(jq -r '.count' <<< "$before") || return 1
    gh api --paginate --slurp "$endpoint/files?per_page=100" > "$WORK_DIR/pages.json" || return 1
    after=$(pr_metadata "$endpoint") || return 1
    # Detect updates during pagination, including base-branch changes.
    [[ "$before" == "$after" ]] || return 1
    jq -e --argjson count "$count" '
      add | length == $count and all(.[];
        (.filename | type) == "string"
        and ((.previous_filename // "") | type) == "string")
    ' "$WORK_DIR/pages.json" > /dev/null || return 1
    jq -j '.[][] | .filename, (.previous_filename // empty) | ., "\u0000"' \
      "$WORK_DIR/pages.json" > "$WORK_DIR/changed-files" || return 1
  else
    [[ -n "${BASE_SHA:-}" && "$BASE_SHA" != 0000000000000000000000000000000000000000 ]] || return 1
    # Include removed paths for renames; NUL separators preserve unusual filenames.
    if [[ "$EVENT_NAME" == pull_request ]]; then
      git diff --no-renames --name-only -z "$BASE_SHA...$GITHUB_SHA" > "$WORK_DIR/changed-files" || return 1
    else
      git diff --no-renames --name-only -z "$BASE_SHA" "$GITHUB_SHA" > "$WORK_DIR/changed-files" || return 1
    fi
  fi
}

BUILD_TYPE=full
if changed_files; then
  BUILD_TYPE=skip
  while IFS= read -r -d '' FILE; do
    IGNORED=false
    for PATTERN in "${IGNORED_PATHS[@]}"; do
      # Match the glob rather than the literal pattern string.
      # shellcheck disable=SC2053
      if [[ "$FILE" == $PATTERN ]]; then
        IGNORED=true
        break
      fi
    done
    [[ "$IGNORED" == true ]] && continue

    DOCS=false
    for PATTERN in "${DOCS_PATHS[@]}"; do
      # shellcheck disable=SC2053
      if [[ "$FILE" == $PATTERN ]]; then
        DOCS=true
        break
      fi
    done
    if [[ "$DOCS" == true ]]; then
      BUILD_TYPE=docs-only
    else
      BUILD_TYPE=full
      break
    fi
  done < "$WORK_DIR/changed-files"
else
  echo 'Cannot classify changes, defaulting to full'
fi

echo "Build type: $BUILD_TYPE"
echo "build-type=$BUILD_TYPE" >> "$GITHUB_OUTPUT"
