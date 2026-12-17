#!/usr/bin/env bash
# Run a command under the real ingestion lease (see tools/ingest/lease.mjs).
#
#   lease-run.sh [--legacy-root <absolute>]... status <realData> [ats|curated]
#   lease-run.sh [--legacy-root <absolute>]... <ats|curated> <realData> -- <cmd...>
#
# Curated requires an explicit CURATED_LOCK path ending in .scan.lock.
# Run admission requires at least one explicit canonical --legacy-root unless
# the caller injects a legacyCheck through the module API. Network-active
# descendants MUST use forwardLeaseFds() as their spawn stdio. Busy exits 75;
# orphan 70.
set -euo pipefail

HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
NODE=${NODE:-node}
LOCK_ARGS=()
ROOT_ARGS=()
if [[ -n ${CURATED_LOCK:-} ]]; then
  LOCK_ARGS=(--curated-lock "$CURATED_LOCK")
fi
while [[ ${1:-} == "--legacy-root" ]]; do
  if [[ $# -lt 2 || ${2:-} != /* ]]; then
    echo "--legacy-root requires an absolute path" >&2
    exit 2
  fi
  ROOT_ARGS+=(--legacy-root "$2")
  shift 2
done

if [[ ${1:-} == "status" ]]; then
  shift
  data=${1:?usage: lease-run.sh status <realData> [ats|curated]}
  shift || true
  kind=${1:-}
  if [[ -n $kind ]]; then
    exec "$NODE" "$HERE/lease.mjs" status --data "$data" --kind "$kind" "${LOCK_ARGS[@]}"
  fi
  exec "$NODE" "$HERE/lease.mjs" status --data "$data" "${LOCK_ARGS[@]}"
fi

if [[ $# -lt 4 || ${3:-} != "--" ]]; then
  echo "usage: lease-run.sh [--legacy-root <absolute>]... <ats|curated> <realData> -- <command> [args...]" >&2
  exit 2
fi

kind=$1
data=$2
shift 3
exec "$NODE" "$HERE/lease.mjs" run --kind "$kind" --data "$data" "${LOCK_ARGS[@]}" "${ROOT_ARGS[@]}" -- "$@"
