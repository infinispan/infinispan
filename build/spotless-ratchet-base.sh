#!/usr/bin/env bash
#
# Prints the git commit to use as Spotless' ratchetFrom: the merge-base between
# HEAD and the nearest fork point among origin/main and origin/*.x. This keeps
# the formatting check scoped to the changes of the current branch regardless of
# whether it targets main or a release/backport branch, and regardless of how far
# the target has advanced since the branch was created.
#
# Prints an empty string when the base cannot be determined (not a git work tree,
# no candidate refs, shallow checkout, source archive, ...). The caller treats an
# empty result as "skip the Spotless check" so a build never fails just because
# the ratchet base is unavailable.
#
# The result is cached per (repository, HEAD) so a reactor build computes it once.
set -uo pipefail

# Not inside a git work tree (e.g. unpacked source archive): skip.
git rev-parse --is-inside-work-tree >/dev/null 2>&1 || exit 0
HEAD_SHA=$(git rev-parse HEAD 2>/dev/null) || exit 0
TOP=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0

CACHE="${TMPDIR:-/tmp}/spotless-ratchet-$(printf '%s' "$TOP" | cksum | cut -d' ' -f1)-${HEAD_SHA}"
if [[ -f "$CACHE" ]]; then
  cat "$CACHE"
  exit 0
fi

# Pick the newest (descendant-most) merge-base across all candidate branches;
# that identifies the branch the current work actually forked from.
best=""
while IFS= read -r ref; do
  [[ -z "$ref" ]] && continue
  mb=$(git merge-base HEAD "$ref" 2>/dev/null) || continue
  if [[ -z "$best" ]]; then
    best=$mb
  elif [[ "$mb" != "$best" ]] && git merge-base --is-ancestor "$best" "$mb" 2>/dev/null; then
    best=$mb
  fi
done < <(git for-each-ref --format='%(refname:short)' \
          'refs/remotes/origin/main' 'refs/remotes/origin/*.x' 2>/dev/null)

printf '%s' "$best" > "$CACHE" 2>/dev/null || true
printf '%s' "$best"
