#!/usr/bin/env bash
# Creates Night's Watch topics. Idempotent: existing topics are left alone.
set -uo pipefail

BROKERS="${RPK_BROKERS:-localhost:19092}"
RETENTION_MS=$((7 * 24 * 60 * 60 * 1000))   # 7 days of raw history

create() {
  local topic="$1" partitions="$2" retention="$3"
  if rpk topic describe "$topic" -X brokers="$BROKERS" >/dev/null 2>&1; then
    echo "  = $topic (exists)"
  else
    rpk topic create "$topic" -p "$partitions" -r 1 \
      -c retention.ms="$retention" -c compression.type=producer \
      -X brokers="$BROKERS" >/dev/null && echo "  + $topic ($partitions partitions)"
  fi
}

echo "Creating Night's Watch topics on $BROKERS"
# Raw telemetry — keyed by device/host so each device's events stay ordered.
create nw.raw.auth         6 "$RETENTION_MS"
create nw.raw.network      6 "$RETENTION_MS"
create nw.raw.dns          6 "$RETENTION_MS"
create nw.raw.file         6 "$RETENTION_MS"
# Ground truth of injected attacks (for evaluation in Stage 5). Infinite retention.
create nw.ground_truth.attacks 1 -1
# Dead-letter queue: records that broke their schema contract.
create nw.dlq              1 "$RETENTION_MS"
# Stage 2 output: normalised, enriched, deduplicated events (+ anything failing quality checks).
create nw.events.clean     6 "$RETENTION_MS"
create nw.events.quarantine 1 "$RETENTION_MS"
echo "Done."
