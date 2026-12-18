#!/usr/bin/env bash
set -e

if [[ "$RUNNER_DEBUG" == "1" ]]; then
  set -x
fi

function requiredEnv() {
  for ENV in $@; do
      if [ -z "${!ENV}" ]; then
        echo "${ENV} variable must be set"
        exit 1
      fi
  done
}

requiredEnv VERSION TYPE

MAJOR_MINOR=$(echo "$VERSION"|cut -d . -f 1,2)

TAGS="${MAJOR_MINOR} ${VERSION}"
if [ "${TYPE}" == "latest" ]; then
  TAGS+=" latest"
fi

FQ_TAGS=""
for TAG in ${TAGS}; do
  # Match buildah-build's lowercase tags when publishing the image.
  FQ_TAGS+="${TAG,,} "
done
echo "${FQ_TAGS::-1}"
