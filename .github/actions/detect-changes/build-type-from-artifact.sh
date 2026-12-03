#!/usr/bin/env bash
# Decide the build type from the Build workflow's `build-type` artifact.
#
# This is the consumer side of the classification, and it is deliberately separate from
# the detector: the detector decides, this decides what to do with a decision that
# arrived as a file. Two properties matter and both default to full validation:
#
#   * a missing artifact is full validation, not a skip
#   * a value that is not one of the three known types is full validation, not a skip
#
# Which events may supply the artifact at all is enforced in the workflow, not here: the
# download and this script are gated on `event != 'pull_request'`, so a pull request can
# never hand this step a file to trust. See test-workflow-consumer.sh, which asserts that
# gate is still present.
set -uo pipefail

: "${GITHUB_OUTPUT:?GITHUB_OUTPUT is required}"

BUILD_TYPE_FILE=${BUILD_TYPE_FILE:-build-type.txt}

if [[ -f $BUILD_TYPE_FILE ]]; then
  BUILD_TYPE=$(cat "$BUILD_TYPE_FILE")
  case "$BUILD_TYPE" in
    full|docs-only|skip) ;;
    *)
      echo "::warning::build-type artifact contains '$BUILD_TYPE'; treating as full validation"
      BUILD_TYPE=full
      ;;
  esac
else
  BUILD_TYPE=full
  # A build that published no artifact (an older branch, a failed upload) must not
  # silently become a skip.
  echo "build-type artifact not found (older branch?), defaulting to full build"
fi

echo "Build type: $BUILD_TYPE"
echo "build-type=$BUILD_TYPE" >> "$GITHUB_OUTPUT"
