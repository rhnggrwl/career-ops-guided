# Synthetic handoff inputs

These files are a minimal, non-personal starter kit for a new recipient. They
contain no live company list, portal preferences, reports, ledgers, caches or
credentials. Every company uses a reserved `.example` domain.

The separate `coverage/discovery/registry-domains.json` lookup adapts the
[Career Ops employer registry](../../career-ops/employers/README.md) by
normalizing employer names and extracting domains from websites and selected
careers URLs. Credit: Career Ops [registry contributors](../../career-ops/employers/CHANGELOG.md),
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), subject to the
[third-party notices](../../career-ops/employers/THIRD_PARTY_NOTICES.md).

## Guided setup

From the root of the source clone or recipient tree, install the pinned
upstream dependencies and let the guided CLI copy these starters into a
private workspace:

```sh
npm install --prefix career-ops
export CAREER_OPS_HOME="$HOME/.local/share/career-ops"
node tools/career.mjs setup --workspace "$CAREER_OPS_HOME"
```

Setup is idempotent. It copies `input/universe.tsv` below the private
`data/ingest-v1/input/` and `portals.yml` to the private data root only when
the destination is absent. It never copies the checkout's `career-ops/data`,
and later edits to the private universe or portal preferences are kept. Run it
again safely after changing the starter files: existing private files win.

Then follow the offline `plan`, explicit `scan --confirm`, `shortlist`,
read-only `apply`, and read-only `schedule` path in the
[root README](../../README.md). A scan is optional; the first plan is always
offline, and a completed same-day period is a cache hit.

## Files and destinations

| File | Copies to | Purpose |
|---|---|---|
| `input/universe.tsv` | `<CAREER_OPS_HOME>/data/ingest-v1/input/universe.tsv` | Fictional companies to discover and scan |
| `portals.yml` | `<CAREER_OPS_HOME>/data/portals.yml` | Title, location and domain preferences for the pinned upstream scanner |

`portals.yml` is an ordinary upstream portal configuration, not a second
schema. It loads through `career-ops/lib/yaml-document.mjs`; the coordinator
reads the same file through its own eligibility filter. Edit the keyword lists,
keep the shape.

## Universe columns

`universe.tsv` is tab-separated with a header row. Only `company` is required.

| Column | Required | Meaning |
|---|---|---|
| `company` | yes | Employer name used for discovery and identity |
| `website` | no | Employer website or careers URL used as a starting point |
| `domain` | no | Employer domain or host used by discovery (`example.com` or `careers.example.com`), not a full URL |
| `careers_url` | no | Known careers page to try before probing |

A company-name-only row is valid. A row without a URL can still resolve through
the reviewed employer registry or a jobseek CSV pair. Include at least one of
`website`, `domain` or `careers_url` when you know it; that shortens discovery.
Use real employers and domains in your private copy, never the reserved
`.example` values.

### One example edit

Add a fictional company by appending one tab-separated row to the private
`universe.tsv`:

```text
Aurora Optics	https://aurora.example	aurora.example	https://aurora.example/jobs
```

Then rerun `plan`. The new row is picked up on the next run; setup is not
needed again. To narrow retrieval, also edit the private `portals.yml` in
place — for example add `"Optics"` under `title_filter.positive` and keep the
rest of the YAML shape unchanged. Portal preferences can narrow retrieval but
cannot relax the fixed US eligibility rule.

## Configuration boundary

Source groups, shard budgets, lookback windows and the fixed eligibility
policy are **not** portal settings. Copy `tools/ingest/config.json`, edit the
supported values, and select the copy with `CAREER_OPS_INGEST_CONFIG`. The
coordinator's policy is still enforced after either file changes: positive US
evidence is required, non-US-only postings are rejected, and unknown geography
is held.

Changing the supported provider set, the US rule or the stage order is
development work, not configuration. Operations, recovery and the incremental
opt-in are documented in [tools/ingest/README.md](../../tools/ingest/README.md);
internals are in [ARCHITECTURE.md](../../tools/ingest/ARCHITECTURE.md).

## Optional sidecars

The extra-ATS lane can use an external Go `fetch-cli`; the optional offline
recognizer uses `recognize-cli`. The gap lane uses Freehire HTTP directly and
needs neither binary. Nothing is bundled or downloaded automatically. Supply
pinned builds and matching SHA-256 values:

```sh
export CAREER_OPS_FETCH_CLI=/absolute/path/to/fetch-cli
export CAREER_OPS_FETCH_CLI_SHA256=8f76ea3730d00be02e3769198da70d161359111474fa2715df35089a0aac7f2a
export CAREER_OPS_RECOGNIZE_CLI=/absolute/path/to/recognize-cli
export CAREER_OPS_RECOGNIZE_SHA256=9683135c6a67ab416118f52ded17e280980948ce474fe506db1cc6bedb9daf6b
```

A missing, non-regular, symlinked or digest-mismatched artifact disables or
records the affected lane rather than borrowing a host binary. The first
offline plan does not require either sidecar.

## Release details

- Runtime: the pinned upstream declares Node `^22.13.0 || >=23.4.0`. Its
  reviewed dependency tree includes `undici 8.14.1` (range `^8.13.1`), which
  declares `>=22.19.0`. Use Node 22.19+ on the 22.x line; 23.4+ still
  satisfies both. Tested with Node 22.22.2. A later resolution of the undici
  range may raise that effective floor further. `UPSTREAM-PIN.json` records
  both the declared and effective values.
- `career-ops` is a pinned submodule in the source repository, not a vendored
  copy. The outer `.gitmodules` names the public remote and the gitlink records
  the exact commit. The commit was fetched by SHA from that public remote
  before the pin was recorded, so a recursive clone resolves it without a local
  object store. A recipient export materializes the same tracked commit under
  `career-ops/` with no upstream `.git` or live `data/`.
- The source repository builds the recipient tree with
  `node tools/export-handoff.mjs --out <dir>`. It copies only an explicit
  allowlist, reads those bytes from the committed HEAD tree rather than the
  working tree, and writes `UPSTREAM-PIN.json` with the commit and public
  remote. Internal plans, review notes, maintenance host-path scripts, tests
  and all Git history are excluded rather than rewritten.
- `coverage/discovery/registry-domains.json` is the reviewed public
  company-to-domain index generated offline from the read-only employer
  registry. It contains only company names, normalized keys, public
  registrable domains and source kinds (`website`, `careers_url`) — no
  personal data or host paths.
- The pinned upstream does **not** track `package-lock.json` (it is ignored
  upstream), so a dependency install is not lock-pinned. Install with
  `npm install --prefix career-ops`; `npm ci` needs a lockfile that the pin
  does not distribute.
- The `fetch-cli` and `recognize-cli` sidecars are external Go binaries. Their
  reviewed SHA-256 anchors live in the coordinator (`tools/ingest/extra.mjs`
  and `tools/ingest.mjs`). The release does not ship the binaries; supply a
  pinned build through `CAREER_OPS_FETCH_CLI` / `CAREER_OPS_RECOGNIZE_CLI` and
  the matching digest. A missing artifact is reported, never guessed.

`plan` is offline for any input. A confirmed scan can refresh directories and
send company names and search terms to external services, including Freehire,
even when you use fictional inputs.
