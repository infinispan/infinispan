#!/usr/bin/env bash
set -euo pipefail

# A passing (skipped) result may only be published for a successful source run.
# Missing, failed, or cancelled conclusions must stay visibly non-passing.
case "${SOURCE_CONCLUSION:-}" in
  success) SKIP_CONCLUSION=skipped ;;
  *) SKIP_CONCLUSION=failure ;;
esac

echo "skip-conclusion=$SKIP_CONCLUSION" >> "${GITHUB_OUTPUT:?GITHUB_OUTPUT is required}"
