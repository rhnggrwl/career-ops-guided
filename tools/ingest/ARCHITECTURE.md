# Ingestion pipeline — architecture & workflow

Operations, recovery commands, sidecars and the evaluate-vs-apply handoff are
documented in [README.md](README.md). This page explains how the pipeline is
put together.

## What problem it solves

One machine should continuously find *relevant* hardware/SoC internships across
thousands of employers, without hammering hosts, double-applying, or letting a
crashed run corrupt the tracker. The earlier approach was a few hand-written
scripts that:

- re-walked sources already assigned to a parallel process (BambooHR ran twice);
- created duplicate tracker rows for the same job seen on two aggregators;
- let the scanner's 24 h directory cache silently overwrite a curated manifest;
- broke Paylocity's 400 ms pacing floor when a second process started.

The replacement is a **single coordinator** that admits work, shards it by
*host ownership*, hands each shard to an isolated worker that can only collect
(never write ledgers), and has **one publisher** that re-checks identity before
touching `pipeline.md` / `scan-history.tsv`.

## The two layers

```
┌─────────────────────────────────────────────────────────────┐
│  UPSTREAM  career-ops/  (system layer — never patched)        │
│  scan.mjs · scan-ats-full.mjs · providers/* · modes/*         │
│  pipeline-lock.mjs · url-key.mjs · lib/*                      │
└──────────────────────────┬──────────────────────────────────┘
                           │  imported read-only; driven via CLI + env + preloads
┌──────────────────────────┴──────────────────────────────────┐
│  USER LAYER  (this project)                                   │
│                                                              │
│  tools/career.mjs ← guided recipient entry point             │
│  tools/ingest/   ← the pipeline (coordinator + 15 stage mods) │
│  tools/*.mjs     ← observer + 3 opt-in preloads               │
│  coverage/       ← discovery + resolution + extra-ATS         │
│  career-ops/data/ingest-v1/  ← D: all run state (objects,     │
│                                 receipts, judgements, journal) │
└─────────────────────────────────────────────────────────────┘
```

The layer rule is absolute: structural changes to `career-ops/` are upstream
issues, not local patches. Everything here works *around* it — through its CLI,
environment variables, and `--import` preloads that wrap provider `fetch`
functions without editing them.

## The pipeline (9 stages)

```
   ┌────────────┐  ┌────────────┐  ┌─────────────┐
   │ 1 DISCOVER │→ │ 2 RESOLVE  │→ │ 3 ASSIGN    │
   │ company→URL│  │ URL→ATS    │  │ boards→shards│
   └────────────┘  └────────────┘  └──────┬──────┘
                                          │  Unit[] (one per host-owner)
                 ┌────────────────────────┼────────────────────────┐
                 ▼                        ▼                        ▼
          ┌─────────────┐          ┌─────────────┐          ┌─────────────┐
          │ 4a NATIVE   │          │ 4b EXTRA    │          │ 4c GAP      │
          │  collector  │          │  collector  │          │  collector  │
          │ (scanner)   │          │ (Go fetch)  │          │ (freehire)  │
          └─────────────┘          └─────────────┘          └─────────────┘
                 └────────────────────────┼────────────────────────┘
                                          ▼   raw Job[] (immutable objects)
                                   ┌────────────┐
                                   │ 5 FILTER   │  US eligibility, blacklist, title,
                                   │            │  location, date, domain
                                   └─────┬──────┘
                                         ▼
                                   ┌────────────┐
                                   │ 6 IDENTITY │  dedupe vs tracker/pending/history
                                   │  (dedupe)  │  → keep | duplicate | hold
                                   └─────┬──────┘
                                         ▼
                          ┌──────────────────────────────┐
                          │ 7 JUDGE (opt-in, separate)    │
                          │  ambiguous pairs / relevance  │
                          │  local-only, cached, $0       │
                          └──────────────┬───────────────┘
                                         ▼
                                   ┌────────────┐
                                   │ 8 SHORTLIST│  → shortlist.tsv / review.tsv
                                   └─────┬──────┘
                                         ▼
                                   ┌────────────┐
                                   │ 9 PUBLISH  │  append pipeline.md + scan-history.tsv
                                   └────────────┘  (locked, journaled, crash-repair)
```

Every stage is **deterministic** except **Judge**, which is a separate,
explicit, cached, local-only step (no model runs inside the scan loop). A rerun
with identical inputs and a completed cache issues **zero requests**; `replay`
verifies this against pinned input digests.

### Stage responsibilities

| # | Stage | Inputs → outputs | Notes |
|---|---|---|---|
| 1 | Discover | universe, jobseek CSVs, legacy caches → `evidence.jsonl` | deterministic retrieval incl. cached negatives |
| 2 | Resolve | evidence + offline `recognize-cli` → `boards.tsv` / `unresolved.tsv` | jobseek > recognized > probe precedence; provenance kept |
| 3 | Assign | boards + directory snapshots → `units.jsonl` | shards by host connected-components |
| 4a | Native | Unit → raw `Job[]` via scanner | stock `scan-ats-full.mjs` behind manifest guard |
| 4b | Extra | Unit → raw `Job[]` via pinned Go `fetch-cli` | provider deadlines, stale cooldown, one child at a time |
| 4c | Gap | query Unit → raw `Job[]` via freehire search | keyword retrieval only, no classification |
| 5 | Filter | Job → keep/hold/reject | positive US proof, blacklist, title/content/date, native domain gate |
| 6 | Identity | jobs + legacy index → `Decision[]` | posting URL, employer URL, company+req+title triple |
| 7 | Judge | ambiguous pairs / relevance → `Judgement` | explicit command, cached by input hash |
| 8 | Shortlist | decisions + judgements → `shortlist.tsv` / `review.tsv` | never invokes an evaluator |
| 9 | Publish | shortlist → pipeline + history rows | upstream locked APIs, intent journal, marker repair |

## The concurrency & safety model

```
                         ┌─────────────────────────┐
                         │  COORDINATOR            │
                         │  tools/ingest.mjs       │
                         │  (plan → run → publish) │
                         └───────────┬─────────────┘
                            acquires │  ATS lock (.scan-ats.lock)
                                     │  then curated lock (.scan.lock)  ← yields to 4h scan
                                     ▼
                    ┌─────────────────────────────────────┐
                    │  SUPERVISED WORKER GROUP (runGroup)  │
                    │  up to 4 workers, one per host-owner │
                    │  forwards ATS + curated + fence FDs  │
                    └──┬──────────┬──────────┬─────────────┘
                       ▼          ▼          ▼
                 ┌──────────┐ ┌──────────┐ ┌──────────────┐
                 │ native   │ │ extra    │ │ gap          │
                 │ shard    │ │ (Go)     │ │ (freehire)   │
                 │ (scanner │ │ one at a │ │              │
                 │ + guard) │ │ time     │ │              │
                 └──────────┘ └──────────┘ └──────────────┘
                       │            │            │
                       └────────────┴────────────┘
                                    ▼  (workers NEVER write ledgers)
                          ┌─────────────────────────┐
                          │  PUBLISHER (one owner)  │
                          │  re-checks tracker       │
                          │  then pipeline → history │
                          └─────────────────────────┘
```

Key invariants:

- **Host ownership, not row count.** Boards sharing a host form connected
  components assigned to one shard — Workday same `tenant.instance`, iCIMS union
  of all primary+fallback hosts, BambooHR per tenant. A source can't be walked
  by two processes.
- **Paylocity is always one process.** Its 400 ms pacing is per-process, so all
  GUIDs go to a single long-lived child.
- **Workable is one feed**, downloaded once per period and filtered locally.
- **Verified lock inheritance.** Workers prove they hold the actual kernel
  `flock` on the right inodes via `/proc/self/fdinfo`, so a crashed coordinator
  can't admit a second sweep while a child is still alive.
- **Manifest guard.** The scanner child runs behind a preload that fails closed
  if it tries to fetch the public directory or any unassigned board/host.
- **Durable claims** live in `data/ingest-v1/leases/`, separate from the kernel
  lock files (the legacy shell launchers truncate those before locking).

## The CLI lifecycle

```
node tools/ingest.mjs plan    --date YYYY-MM-DD   # offline: compute work, no locks
node tools/ingest.mjs run     --date YYYY-MM-DD   # collect → filter → dedupe → publish eligible
node tools/ingest.mjs resume  --run ID            # finish unfinished units only
node tools/ingest.mjs replay  --run ID            # offline, verify vs pinned inputs, zero requests
node tools/ingest.mjs judge   --run ID --local    # resolve ambiguous pairs (separate, never in run)
node tools/ingest.mjs publish --run ID            # publish after judgement
node tools/ingest.mjs status  [--run ID] [--json] # what ran / skipped / why, cost table
```

- **Cadence** is config-driven: Greenhouse / Lever / Ashby / Workday / iCIMS /
  Workable daily; BambooHR / Join / Paylocity weekly; all eight directories
  monthly (25-day lookback everywhere).
- **State** lives only under `D = career-ops/data/ingest-v1/`: immutable job
  objects keyed by content hash, a per-run receipt refreshed from events,
  judgements, and the publication journal.
- **Publication** writes intent → `pipeline.md` → `scan-history.tsv` → done,
  using the upstream locked APIs on canonical paths, with a marker so a crash is
  repaired exactly once and never fabricates history for a pre-existing row.

## Determinism vs judgement

| Lane | Classification |
|---|---|
| Discover / Resolve / Assign / Collect / Filter / Identity / Shortlist / Publish | deterministic |
| Judge (pair equivalence, hardware-vs-graphic/civil relevance, future summaries) | judgement — separate, opt-in, cached by input hash, local-only, $0, holds when unavailable |

Cross-aggregator equivalence without shared IDs and "digital/physical design"
disambiguation genuinely require meaning, so they are the judgement lane. They
are never regex-contorted, never run inside the scan loop, and always hold on
missing/invalid/uncertain output.

## Status today

Everything described here is **implemented and reviewed**, but **not
activated**: the candidate launcher (`tools/ingest/scan-ats-run.sh`) is
committed but not installed, the timer is still disabled, and no live sweep has
run. The shadow sweep and timer cutover remain a separate, deliberate
authorization step. See [README.md](README.md) for the read-only schedule,
recovery and launcher guidance.

## Mermaid overview

```mermaid
flowchart TD
    subgraph UserLayer["USER LAYER"]
        CLI["tools/ingest.mjs<br/>(coordinator)"]
        D1["discover"]
        D2["resolve"]
        D3["assign"]
        NAT["native collector<br/>scan-ats-full.mjs + guard"]
        EXT["extra collector<br/>Go fetch-cli"]
        GAP["gap collector<br/>freehire search"]
        FIL["filter"]
        ID["identity / dedupe"]
        JUD["judge (opt-in)"]
        SL["shortlist"]
        PUB["publish"]
        STAT["status"]
    end
    subgraph Upstream["UPSTREAM career-ops/ (never patched)"]
        SCAN["scan.mjs / scan-ats-full.mjs"]
        PROV["providers/*"]
        LOCK["pipeline-lock.mjs"]
    end
    subgraph State["STATE data/ingest-v1/"]
        OBJ["objects/ (immutable Job[])"]
        RCP["runs/ (receipts)"]
        JDG["judgements/"]
        JRN["journal"]
    end
    subgraph Ledger["LIVE LEDGERS (canonical paths)"]
        PIPE["pipeline.md"]
        HIST["scan-history.tsv"]
        TRK["applications.md / reports/"]
    end

    CLI --> D1 --> D2 --> D3
    D3 --> NAT & EXT & GAP
    NAT --> OBJ
    EXT --> OBJ
    GAP --> OBJ
    OBJ --> FIL --> ID
    ID -->|holds| JUD
    JUD --> SL
    ID --> SL
    SL --> PUB
    PUB --> PIPE & HIST
    ID -.-> TRK
    PUB -.-> TRK
    PUB --> JRN
    STAT --> RCP
    NAT --> SCAN --> PROV
    PUB --> LOCK
```
