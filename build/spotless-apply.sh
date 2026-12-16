#!/usr/bin/env bash
#
# Formats the Java files changed on the current branch with Spotless.
#
# Resolves the ratchet base (the fork point vs origin/main or origin/*.x) via
# spotless-ratchet-base.sh and runs `spotless:apply` scoped to that base, so only
# the branch's own changes are reformatted. Refuses to run when no base can be
# determined, to avoid reformatting the entire tree.
#
# Any extra arguments are passed through to Maven, e.g. `-pl core`.
set -euo pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
base=$("$DIR/spotless-ratchet-base.sh")

if [[ -z "$base" ]]; then
  echo "Could not determine a Spotless ratchet base (no git repository, shallow" >&2
  echo "checkout, or source archive). Refusing to run spotless:apply without a" >&2
  echo "ratchet, which would reformat the whole tree." >&2
  exit 1
fi

echo "Applying Spotless formatting to files changed since ${base}"

# infinispan-bom is the only reactor module without the Spotless plugin (it has no
# parent, so it does not inherit the binding); invoking the goal directly on it fails
# with "plugin absent from the project". Exclude it by default. If the caller selects
# projects themselves (-pl / --projects, in any form) we leave project selection
# entirely to them, since Maven does not combine multiple selector arguments
# predictably. Match whole arguments so a "-pl" appearing inside some other value is
# not mistaken for a selector.
pl_args=()
caller_selects_projects=false
for arg in "$@"; do
  case "$arg" in
    -pl|--projects|-pl=*|--projects=*)
      caller_selects_projects=true
      break
      ;;
  esac
done
if [[ "$caller_selects_projects" == false ]]; then
  pl_args=(-pl '!build/bom')
fi

# Expand pl_args with the "${arr[@]+...}" guard: under Bash 3.2 (the default on macOS)
# with `set -u`, expanding an empty array as "${pl_args[@]}" aborts with an
# unbound-variable error before Maven is ever invoked.
exec "$DIR/../mvnw" spotless:apply -Dspotless.ratchetFrom="$base" ${pl_args[@]+"${pl_args[@]}"} "$@"
