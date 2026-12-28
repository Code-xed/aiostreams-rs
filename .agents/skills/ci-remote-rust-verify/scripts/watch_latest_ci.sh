#!/usr/bin/env bash
set -euo pipefail

REPO="${1:-Code-xed/aiostreams-rs}"
SLEEP_SECS="${2:-3}"

sleep "$SLEEP_SECS"
RUN_ID="$(gh run list --repo "$REPO" --limit 1 --json databaseId --jq '.[0].databaseId')"
if [ -z "$RUN_ID" ] || [ "$RUN_ID" = "null" ]; then
  echo "No workflow run found for $REPO" >&2
  exit 1
fi

echo "Watching GitHub Actions run $RUN_ID for $REPO..."
gh run watch "$RUN_ID" --repo "$REPO" --exit-status
