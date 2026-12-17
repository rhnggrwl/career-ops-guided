# Ingestion coordinator and guided workflow

One offline-safe coordinator wires the reviewed ingestion modules into the
pipeline. It does **not** reimplement discovery, assignment, collection,
filtering, identity, judgement, shortlist or publication; it imports them and
owns only admission, ordering, persistence and receipts. The guided entry point
is `tools/career.mjs`; `tools/ingest.mjs` is the operations and recovery
interface over the same coordinator. Internals, stage boundaries and the
concurrency model are documented in [ARCHITECTURE.md](ARCHITECTURE.md).

## Start with the guided CLI

Follow the [root README](../../README.md) to install and set up your workspace.
To repeat the preview in the same shell:

```sh
node tools/career.mjs plan --workspace "${CAREER_OPS_HOME:?Set your private workspace first}"
```

`scan` without `--confirm` is a refusal, not a preview followed by a hidden
run; `plan` is the offline preview. A scan is optional after the first plan.
The guided CLI scopes every coordinator and Apply subprocess to the same private
roots and tracker. Follow the `next` line it prints instead of reusing a
command from another workspace.

## Commands

Run from the project root. The lower-level coordinator does not take the
guided `--workspace` flag. Point it at the same private state first:

```sh
export CAREER_OPS_INGEST_DATA="${CAREER_OPS_HOME:?Set your private workspace first}/data"
export CAREER_OPS_INGEST_ROOT="$CAREER_OPS_INGEST_DATA/ingest-v1"
export CAREER_OPS_CURATED_LOCK="$CAREER_OPS_HOME/.scan.lock"
export CAREER_OPS_LEGACY_ROOTS="$CAREER_OPS_HOME"
```

Choose one command below. Unlike guided `scan`, `run` starts collection
without a confirmation prompt.

```text
node tools/ingest.mjs plan    --date YYYY-MM-DD   # offline preview
node tools/ingest.mjs run     --date YYYY-MM-DD   # discover .. publish
node tools/ingest.mjs resume  --run ID            # unfinished compatible units only
node tools/ingest.mjs replay  --run ID            # offline, zero requests, no publish
node tools/ingest.mjs judge   --run ID --local    # explicit local judgement lane
node tools/ingest.mjs publish --run ID            # explicit publication lane
node tools/ingest.mjs status  [--run ID] [--json] # read-only receipt + locks
```

Exit codes: `2` bad flags/schema/input, `1` failed or partial, `0`
complete/replay/scheduled-busy skip. `status --json` prints
`{ receipt, locks }`. Flags are fixed; no arbitrary flags are forwarded to any
child.

`run` refuses an already-complete calendar day with a `skipped` receipt and
zero requests. `judge` never publishes. `publish --run` consumes the run's
current `shortlist.tsv`/`shortlist.jsonl`.

## State layout

`D` defaults to `career-ops/data/ingest-v1`; `R = D/runs/<runId>`. A run id is
`YYYYMMDDTHHMMSSmmmZ-<8 lowercase hex>` in UTC. New state is written only under
`D`:

```text
D/input/universe.tsv                 company [website domain careers_url]
D/input/jobseek-{companies,boards}.csv
D/cache/discovery/*                   B1 caches and legacy tables
D/directories/                        B4 immutable snapshots
D/judgements/                         B12 immutable judgement cache
D/tmp/                                private sidecar copies
D/runs/<id>/receipt.json              admitted receipt, refreshed from events
D/runs/<id>/events/                   immutable events (A2 store)
D/runs/<id>/run.json                  input pins, snapshots, artifact digests
D/runs/<id>/{evidence.jsonl,boards.tsv,unresolved.tsv,units.jsonl}
D/runs/<id>/{jobs.jsonl,index.json,filtered.jsonl,held.jsonl,decisions.jsonl}
D/runs/<id>/{shortlist,review,rejected}.{tsv,jsonl}
D/runs/<id>/{shortlist-jobs.jsonl,index-jobs.jsonl}
D/runs/<id>/{judge-account.json,judgements.jsonl,journal.jsonl}
```

Ledger paths stay the upstream ones under the real data root: `pipeline.md`,
`scan-history.tsv`, `applications.md`, `reports/`, `portals.yml`,
`blacklist.md`. The pre-existing ATS lock is `<real data>/.scan-ats.lock`; the
curated lock is an explicit `.scan.lock` (default
`career-ops/.scan.lock`) and can differ from the ATS data root.

Universe rows without a URL are still valid. A jobseek CSV pair must be
supplied together. Missing universe input is `E_INPUT` (exit 2).

## Recovery and partial runs

A run is **complete**, **empty**, **partial**, **failed**, **busy** or
**cached** from its receipt and durable events. Recovery begins with the
read-only status command and then uses the narrowest command that can finish
the admitted work:

```sh
node tools/career.mjs status --workspace "$CAREER_OPS_HOME"
```

For an interrupted scan, use `node tools/career.mjs resume --run ID --workspace "$CAREER_OPS_HOME"`
with the reported ID. This can make network requests and publish leads.
For coordinator-only `replay` or `publish`, first set the [private paths](#commands)
in the current shell. `publish` writes to the private ledgers.

- `resume` verifies the original input pins and recollects only units whose
  latest event is not `complete`/`cached`. A changed input pin is
  `E_INPUT_CHANGED`; start a new run instead of forcing the old one.
- `replay` verifies pinned evidence, boards, units, jobs, decisions and
  shortlist digests plus every directory snapshot before touching any
  deterministic stage. It is offline, makes zero requests and never publishes.
  A missing or mismatched artifact is `E_REPLAY_MISS`.
- A partial, failed or stopped unit is **not** a cache hit and does not advance
  a checkpoint. Re-running the same completed calendar day is a cache hit with
  zero requests, not a second walk.
- If an incremental window leaves an interval uncovered, the run is `partial`
  rather than claiming the board was fully visited.
- A busy ATS or curated lock produces a `skipped` receipt with no collector
  launch and no transport call.

The guided CLI prints the scoped recovery command for the current run. Follow
that command with the same private environment; a run from another workspace is
not evidence for this one.

## Ordering, leases and collection

`run`/`resume` do discovery, resolution, directory refresh, assignment,
collection, filter, identity, shortlist and deterministic publication in that
order. Everything network-active or publishing happens inside one managed
group: the ATS lease, then the curated lease. B14 receives a no-op coordinator
lock because those leases already own publication, so the same curated file is
never flocked twice. A standalone `publish --run` acquires ATS then curated
itself. Admission is before any discovery or directory request: a busy
`.scan-ats.lock` or a live unleased legacy sweep produces a `skipped` receipt
with no collector launch and no transport call.

Collection runs in a supervised child through `runGroup()` and
`forwardLeaseFds()`, so native/feed, extra sidecar and gap transports retain
the ATS, curated and group-fence descriptors. The parent never calls
`collectNative` in-process. Directory snapshots refresh before completed units
are subtracted; monthly native work is built only from a fresh current-month
snapshot. Feed units keep B3's additive `targetCompanies` field and its
input hash.

`completed` work is derived from prior persisted units whose latest event is
`complete` or `cached`. A completed empty shard is therefore a cache hit; a
failed/partial/stopped unit is not.

## Eligibility, identity and leads

`filterJob` supplies the genuine positive-US keep. Native projections are not
body/title re-filtered. Gap titles are retrieval hints, not role filters.
`identify` runs against the legacy index; `index.unresolvedOwners` are written
to `review.tsv` with an empty URL (never a fabricated one), and
`index.pendingUrls` suppress independent of history TTL. A gap candidate or a
role hold needs an explicit relevance judgement. B12 verdicts are rebound to
B13 with `bindingKey({task,jobHash,otherHash})`; an unbound/uncertain/missing
verdict holds.

Publication rechecks the tracker and pipeline immediately before each write
through the injected index/identity callbacks and writes intent, pipeline,
history, then done. Re-running publication skips already-surfaced URLs.

## Evaluate vs apply handoff

A published shortlist row is a **lead**, not an application and not proof of
submission. The handoff has two explicit states:

1. **Evaluate first.** `node tools/career.mjs apply --run RUN_ID --job JOB_HASH`
   returns `evaluate` when the posting has no matching report/tracker row. It
   prints the exact `evaluate-env` and `evaluate-scope`: the same private
   `CAREER_OPS_ROOT`, tracker, portals, pipeline and history. Run the
   evaluation there. Evaluating in another checkout or against another tracker
   is not evidence for this workspace.
2. **Apply.** After a matching report/tracker row exists, rerun `apply`. It
   verifies identity and liveness and renders the exact upstream Apply UI route
   with the same private scope. The command always reports `submit false` and
   `mark-applied false`.

The applicant reviews the posting, opens the Apply UI with their own profile and
CV, answers any unsupported or manual-only fields, and submits the form
themselves. The scanner and coordinator never submit, never fill a form on
their own, and never mark a lead applied. If a posting is closed or the form is
unsupported, stop and keep the lead as reviewed evidence rather than forcing a
submission.

## Configuration and environment

The only configuration file is `tools/ingest/config.json` (A1). Environment
overrides for paths and pinned external tools:

```text
CAREER_OPS_INGEST_DATA        real ATS data root (default career-ops/data)
CAREER_OPS_INGEST_ROOT        D (default <real data>/ingest-v1)
CAREER_OPS_CURATED_LOCK       explicit curated .scan.lock
CAREER_OPS_LEGACY_ROOTS       ':'-separated absolute legacy checkout roots
CAREER_OPS_RECOGNIZE_CLI      pinned recognize-cli path
CAREER_OPS_RECOGNIZE_SHA256   recognizer digest (defaults to the coordinator anchor)
CAREER_OPS_FETCH_CLI          pinned freehire fetch-cli path
CAREER_OPS_FETCH_CLI_SHA256   sidecar digest (coordinator anchor is fixed)
CAREER_OPS_JUDGE_MODEL_DIGEST pinned attesting local model digest
```

`native.incremental` is opt-in and disabled by default. When enabled, it adds
durable per-board checkpoints and bounded catch-up, with uncovered intervals
recorded as partial. Stock provider retrieval remains the baseline: native work
still uses the 25-day `--since` window and undated-inclusive retrieval, no
provider date seam is proven, narrower retrieval is disabled, and reports show
observed counts without claiming request savings.

## Optional sidecars and their absence

The managed `fetch-cli` and `recognize-cli` binaries are external Go artifacts.
They are not bundled and no recipient artifact is borrowed from a host path.
Supply a pinned build and matching SHA-256 explicitly:

```sh
export CAREER_OPS_FETCH_CLI=/absolute/path/to/fetch-cli
export CAREER_OPS_FETCH_CLI_SHA256=8f76ea3730d00be02e3769198da70d161359111474fa2715df35089a0aac7f2a
export CAREER_OPS_RECOGNIZE_CLI=/absolute/path/to/recognize-cli
export CAREER_OPS_RECOGNIZE_SHA256=9683135c6a67ab416118f52ded17e280980948ce474fe506db1cc6bedb9daf6b
```

- `fetch-cli` serves the managed extra-ATS board lane. Managed extra work
  requires an explicit `CAREER_OPS_FETCH_CLI`; the standalone developer default
  is never reused for managed collection.
- `recognize-cli` is the offline recognition stage only (`company<TAB>url`
  stdin); it does not scan or retrieve postings.
- Gap retrieval calls the Freehire search HTTP endpoint directly and does not
  use either Go binary.

Missing, non-regular, symlinked or digest-mismatched artifacts disable or
record the affected lane and are surfaced by preflight and
`release.test.mjs`. Nothing is downloaded. The first offline plan needs no
sidecar. With no pinned/attesting local model, `judge` holds and spends
nothing. With no recognizer, the recognize stage is disabled; deterministic
jobseek/legacy evidence still resolves boards.

## Read-only schedule and launcher

Live activation is **not** part of setup or this workflow. Installing the
launcher, enabling a timer or running a shadow sweep requires separate
authorization. `node tools/career.mjs schedule` reads
`tools/ingest/config.json` and reports the cadence, budgets, timezone and
`timerEnabled=false`. It is read-only; the four-hour curated timer stays as-is
and is not modified by this workflow.

`tools/ingest/scan-ats-run.sh` is the **candidate** replacement for the
user-layer `career-ops/data/scan-ats-run.sh`. It only execs the coordinator; it
does not flock the ATS lock itself (one lock owner), inspect checkpoints or
touch directory mtimes. Do not install it without a separate cutover
authorization. A cutover drains admitted work, reconciles the journal, and
restores only launcher bytes on rollback; it never restores or overwrites live
data. Do not point a system timer at this tree before that approval.

`coverage/manifest/run-manifest.sh` is retired and now prints a non-running
redirect to `node tools/ingest.mjs run --date YYYY-MM-DD` (exit 2).

## Verification (source clone only)

```text
node --test tools/ingest/integration.test.mjs
node --test tools/ingest/*.test.mjs tools/*.test.mjs \
  coverage/discovery/*.test.mjs coverage/extra-ats/*.test.mjs
```

Integration fixtures live under `/tmp/opencode`, inject a fake directory
transport and worker collectors, use private ATS/curated roots, an isolated
legacy gate and synthetic ledgers. No test touches live data, the real locks,
the timer or the installed launcher.

## Known integration boundaries

- **Native board-domain proof (audited Greenhouse only).** When
  `portals.yml` configures a `domain_filter`, the native collector emits a
  policy-snapshot and implementation-bound proof only for the audited
  Greenhouse directory path. Other native sources hold as `DOMAIN_UNKNOWN`
  because their truncated/retry fallback can admit a board without a gate
  decision; this is intentionally conservative. The proof is never injected
  from `portals.yml` or re-derived from a projected title.
- **Extra/gap domain admission.** Extra boards are pre-selected through
  `recognized.tsv`/`boards.tsv`, and gap hits are query-retrieved, so both lanes
  are domain-admitted by construction and keep only their individual
  title/location/geography/blacklist checks. The board-domain proof gate applies
  to native reverse-sweep postings, not to these two lanes.
- **Recognizer/sidecars.** The pinned `recognize-cli`/`fetch-cli` binaries are
  external. Missing binaries disable/record the affected lane; nothing is
  downloaded.
- **Judge attestation.** Unmodified Ollama does not attest execution, so the
  default local provider holds. A separately reviewed local provider must
  report the pinned execution digest to produce a verdict.
- **`status` curated path.** Status is read-only and uses the explicit
  curated lock supplied by the caller/environment; it never guesses a sibling
  path.
