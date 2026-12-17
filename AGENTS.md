# Set up Career Ops for this user

When asked to set up Career Ops, do the setup on this machine and stop at a
successful offline preview. Use the root [README.md](README.md) for the input
paths and templates. This is an onboarding task; use the existing CLI rather
than changing the repo.

1. **Check the environment.** Run from the directory containing
   `tools/career.mjs`. Verify Git, npm and Node.js 22.19+ on the 22.x line
   (22.22.2 is tested; 23.4+ also works). Use Linux for the supported scanner
   workflow. On Windows use a Linux shell in WSL2 and a workspace inside its
   home directory; on macOS use a Linux environment for live scans. Explain
   any platform blocker rather than changing system settings. If
   `career-ops/package.json` is missing and this repo has `.gitmodules`,
   initialize the pinned submodule. The public recipient clone already
   contains the upstream source and needs no submodule step. Install its
   dependencies with `npm install --prefix career-ops` if missing. The
   dependency install uses the network; offline preview does not.
2. **Create a private workspace.** Use the user's chosen directory outside
   the clone. Otherwise use `$CAREER_OPS_HOME` if set, or
   `${XDG_DATA_HOME:-$HOME/.local/share}/career-ops`. Set `workspace` to
   that absolute path in the shell commands below. Run
   `node tools/career.mjs setup --workspace "$workspace"`. Preserve existing
   files; the fictional starters are safe for preview.
3. **Personalize the inputs.** Ask together for the missing preferences:
   target companies, job titles and seniority, and US locations or remote
   preference. Ask for a local resume path if the user wants application
   prep. Edit only the private `universe.tsv` and `portals.yml` using the
   [input guide](examples/handoff/README.md). Replace the starter hardware
   keywords for a different field. If the user doesn't need a board-level
   keyword gate, set `domain_filter: []`. With permission, copy the text
   of the resume into `$workspace/data/cv.md` and fill
   `$workspace/data/config/profile.yml` from the upstream template and facts
   the user supplies. If either file already exists, preserve it unless the
   user asks to update it. Leave unknown facts blank; don't paste personal
   details back into chat, commit them, or ask the user to upload them.
   A missing resume or profile does not block offline preview.
4. **Verify and report.** Run
   `node tools/career.mjs plan --workspace "$workspace"`. Confirm exit code
   `0`, `plan offline`, and `publishes none`. Report the workspace path,
   which inputs are ready, and anything still fictional or missing. A
   successful preview is not a scan and produces no shortlist.

A setup request does not authorize a live scan, a scheduled job, or an
application. If the user separately asks to scan, explain that it contacts
job sources and can publish leads to the private workspace, then use the
documented `scan --confirm` command with that workspace. Use `apply` only
for a posting the user selects; the user reviews and submits it.
