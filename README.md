# Career Ops

Turn a list of companies into a shortlist of US job postings you review
yourself.

This directory is the reviewed recipient tree for Career Ops. It contains the
guided workflow, the ingestion coordinator, the public discovery modules, the
pinned upstream source materialized under `career-ops/`, and a fictional
starter kit. It contains no Git history, live applicant data, report, ledger,
dependency tree or credentials.

**Workflow:** list companies → preview offline → explicitly scan → review the
shortlist → prepare an application yourself.

## Requirements

- Linux with Bash, `flock` and `/proc` for live collection.
- Node.js 22.19+ on the 22.x line (or 23.4+). Tested with Node 22.22.2.
- The pinned upstream source is already present under `career-ops/`; install
  its dependencies once with `npm install --prefix career-ops`. The pin does
  not distribute a lockfile, so `npm ci` is not available unless you create
  your own lock from that install.
- The optional Go sidecars are not bundled. The first offline plan does not
  need them. See [tools/ingest/README.md](tools/ingest/README.md) for the
  pinned external artifacts.

## Quickstart

Using an AI coding assistant? Open it in the clone and say:
**“Read `AGENTS.md` and set up Career Ops for me. Stop after the offline preview.”**
See the [agent setup guide](AGENTS.md).

Run these commands from this directory. `CAREER_OPS_HOME` is your private home
and must be outside this tree. It defaults to `$XDG_DATA_HOME/career-ops` or
`~/.local/share/career-ops`.

```sh
# 1. Choose a private home outside this tree.
export CAREER_OPS_HOME="$HOME/.local/share/career-ops"

# 2. Install the pinned upstream dependencies (network once).
npm install --prefix career-ops

# 3. Create the private workspace and preview the work offline.
node tools/career.mjs setup --workspace "$CAREER_OPS_HOME"
node tools/career.mjs plan --workspace "$CAREER_OPS_HOME"
```

Look for these lines in the preview:

```text
plan	offline
publishes	none (offline plan)
state	complete
```

The starter workspace uses three fictional companies on reserved `.example`
domains. `plan` checks the inputs offline without fetching jobs, creating a
shortlist or publishing leads.

## Add your resume and choose what to search for

Open these files in your editor. They live in your private workspace, outside
the Git checkout:

| What to enter | Where it goes |
|---|---|
| Companies you want to work for | `$CAREER_OPS_HOME/data/ingest-v1/input/universe.tsv`. Replace the fictional rows with one employer per row. Keep the tab-separated header; company name alone is enough, and an official careers URL helps. |
| Job titles and locations | `$CAREER_OPS_HOME/data/portals.yml`. Replace the hardware keywords in `title_filter.positive`, remove any `title_filter.negative` entries that exclude jobs you want, and edit `location_filter` for your target US markets. |
| Your resume | `$CAREER_OPS_HOME/data/cv.md`. Paste the text from your resume into this Markdown file, including experience, education, and skills. Keep the original PDF separately; dropping a PDF into the workspace does not import it. |
| Your details and career goals | `$CAREER_OPS_HOME/data/config/profile.yml`. Start from the upstream template and replace its example contact details and `target_roles` with yours. Remove example answers you don't want to provide. |

To create the profile from the template without overwriting an existing one:

```sh
mkdir -p "$CAREER_OPS_HOME/data/config"
if [ ! -e "$CAREER_OPS_HOME/data/config/profile.yml" ]; then
  cp career-ops/config/profile.example.yml "$CAREER_OPS_HOME/data/config/profile.yml"
fi
```

For a real estate or finance search, try titles like `Acquisitions Analyst`,
`Asset Management Analyst`, `Underwriter`, or `Financial Analyst` in
`title_filter.positive`. Set `domain_filter: []` to remove the starter
hardware board gate. With a nonempty `domain_filter`, only Greenhouse currently
supplies verified native board-gate evidence; other native results may be held.
See the [input guide](examples/handoff/README.md) for the full file format.

The scanner uses the company list and `portals.yml`. Your resume and profile
are for evaluation and assisted Apply; adding them does not change which job
boards are searched. Run `plan` again after changing your search files.

## Run a scan and review leads (opt-in)

A confirmed scan can send company names and search terms to external
services, even with fictional inputs. When you're ready to collect listings:

```sh
node tools/career.mjs scan --confirm --workspace "$CAREER_OPS_HOME"
node tools/career.mjs shortlist --workspace "$CAREER_OPS_HOME"
```

Replace `RUN_ID` and `JOB_HASH` with the run and posting you want to review:

```sh
node tools/career.mjs apply --run RUN_ID --job JOB_HASH --workspace "$CAREER_OPS_HOME"

node tools/career.mjs schedule --workspace "$CAREER_OPS_HOME"
```

`scan` without `--confirm` is a refusal that prints the exact confirmation
command; it does not start a hidden run. A confirmed scan publishes eligible
leads only to the private `pipeline.md` and `scan-history.tsv` under
`$CAREER_OPS_HOME/data`. It never writes a report or tracker row and never
submits an application.

`shortlist` lists the selected run's shortlist rows and stable job hashes.
`apply` is read-only assisted review: it resolves one posting to the existing
evaluation and Apply path, reports `submit false` and `mark-applied false`, and
may first return `evaluate` when the posting has no matching report or tracker
row. Run that evaluation in the printed `evaluate-env`/`evaluate-scope`, then
rerun `apply`. `schedule` only reports the configured cadence and
`timerEnabled=false`; it does not install or enable a timer.

A shortlist row is a lead, not an application. You review the posting, prepare
the application in the upstream Apply UI with your own profile and CV, and
submit it yourself.

## Inputs

`setup` is idempotent. It copies the fictional starter files below the private
data root only when the destination is absent, so rerunning it never overwrites
your edits.

| Starter file | Private destination | Purpose |
|---|---|---|
| `examples/handoff/input/universe.tsv` | `$CAREER_OPS_HOME/data/ingest-v1/input/universe.tsv` | Companies to discover |
| `examples/handoff/portals.yml` | `$CAREER_OPS_HOME/data/portals.yml` | Title, location and domain preferences |

The columns, one example edit and the supported configuration boundary are
documented in [examples/handoff/README.md](examples/handoff/README.md).
Supported source groups and budgets use a private copy of
`tools/ingest/config.json` selected by `CAREER_OPS_INGEST_CONFIG`. The US
eligibility policy, stage order and provider behavior are fixed, not settings.

## Safety and scope

- Positive US evidence is required; non-US-only postings are rejected and
  unknown geography is held.
- Scanning does not invoke the evaluator, use model scoring or need API keys.
- No automatic tracker or report writes; publication rechecks identity
  immediately before writing `pipeline.md` and `scan-history.tsv`.
- No blanket auto-approval and no application submission.
- The pinned upstream source is materialized, not patched. `UPSTREAM-PIN.json`
  records the commit, public remote, Node floors and no-lockfile install path.

## Learn more

- Starter inputs and example edits:
  [examples/handoff/README.md](examples/handoff/README.md)
- Recovery, optional sidecars, partial runs and evaluate-vs-apply handoff:
  [tools/ingest/README.md](tools/ingest/README.md)
- Pipeline internals and the concurrency model:
  [tools/ingest/ARCHITECTURE.md](tools/ingest/ARCHITECTURE.md)
