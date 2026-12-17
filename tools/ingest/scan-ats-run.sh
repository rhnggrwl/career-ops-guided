#!/usr/bin/env bash
# scan-ats-run.sh — candidate replacement for the user-layer ATS launcher.
#
# This file is NOT installed by the swarm. It is the reviewed candidate for
# career-ops/data/scan-ats-run.sh; activation needs a separate cutover
# authorization. It runs the ingestion coordinator and nothing else:
#
#   * no flock here: the coordinator owns the ATS/curated/group leases and a
#     second outer flock on the same file would be the wrong lock owner;
#   * no direct scanner launch, no checkpoint inspection and no directory
#     mtime work;
#   * the schedule (twice-daily) and the curated launcher stay external and
#     unchanged.
#
# Usage:  scan-ats-run.sh            (America/Los_Angeles calendar day)
#         CAREER_OPS_INGEST_DATE=YYYY-MM-DD scan-ats-run.sh
#
# Optional environment (also read by tools/ingest.mjs):
#   CAREER_OPS_INGEST_DATA       ATS real data root (default career-ops/data)
#   CAREER_OPS_INGEST_ROOT       D (default <real data>/ingest-v1)
#   CAREER_OPS_CURATED_LOCK      explicit curated .scan.lock
#   CAREER_OPS_LEGACY_ROOTS      ':'-separated absolute checkout roots
set -euo pipefail

HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd -- "$HERE/../.." && pwd)
NODE=${NODE:-node}
DATE=${CAREER_OPS_INGEST_DATE:-$(TZ=America/Los_Angeles date +%F)}

if [[ ! $DATE =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  printf 'scan-ats-run.sh: invalid date %s (want YYYY-MM-DD)\n' "$DATE" >&2
  exit 2
fi

exec "$NODE" "$ROOT/tools/ingest.mjs" run --date "$DATE"
