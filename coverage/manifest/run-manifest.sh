#!/usr/bin/env bash
# run-manifest.sh — retired by the ingestion coordinator.
#
# The old launcher touched the scanner directory cache and started its own
# sweep, which is exactly the second lock owner / duplicate walk this project
# removes. It is kept only as a non-running redirect so an old caller does not
# silently do the wrong thing.
set -euo pipefail

cat >&2 <<'EOF'
run-manifest.sh is retired; it does not run a scanner or touch mtimes.

Canonical command (offline plan):
  node tools/ingest.mjs plan --date YYYY-MM-DD

Canonical command (admitted run):
  node tools/ingest.mjs run --date YYYY-MM-DD

The coordinator owns assignment, the native/extra/gap lanes, leases and
publication. See tools/ingest/README.md.
EOF
exit 2
