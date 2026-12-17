#!/usr/bin/env node
/**
 * doctor.mjs — read-only workspace preflight for the guided workflow (U2).
 *
 * Public API:
 *   checkWorkspace(options?) -> Promise<Report>
 *   render(report) -> string
 *
 * Report (stable, JSON-serializable; no writes, no network, no locks):
 *   {
 *     v: 1,
 *     ok: boolean,                    // true when no check has severity error
 *     status: "ready"|"attention"|"blocked",
 *     root, upstreamRoot, dataRoot, ingestRoot, universePath,
 *     checks: Check[],
 *     next: string|null,              // first error action, else first warning
 *     checkedAt: string               // ISO-8601 UTC
 *   }
 *   Check = {
 *     id: string,                     // stable id, see CHECK_IDS
 *     name: string,                   // human label
 *     severity: "ok"|"warn"|"error",
 *     message: string,                // what was observed
 *     nextAction: string|null,        // actionable fix, or null
 *     details: object|null            // machine-readable facts for U5
 *   }
 *
 * options (all optional; explicit options override env, env overrides defaults):
 *   root, upstreamRoot, dataRoot, ingestRoot, universePath,
 *   jobseekCompaniesPath, jobseekBoardsPath, curatedLock,
 *   env, nodeVersion, platform, procRoot, live, now,
 *   which(name) -> string|null      // injectable PATH probe (tests)
 *   fetchCli, recognizeCli,
 *   fetchCliSha256, recognizeCliSha256
 *
 * Contract notes for U5:
 *   - `next` is the one-line next action to show when no arguments are given.
 *   - `ok` ignores warnings; use `status`/`checks[].severity` for display.
 *   - `live: true` promotes live-scan-only requirements (flock, bash, procfs,
 *     curated lock, extra sidecar availability) from warning to error.
 *   - No checkout file is imported or executed. The upstream and Node checks
 *     read `package.json` and declarative `engines`; a hostile checkout cannot
 *     run code during preflight.
 *   - `sidecars.details['fetch-cli'].state` is `ready`, `unavailable` or
 *     `invalid`. Managed extra now requires an explicit `CAREER_OPS_FETCH_CLI`
 *     (or `options.fetchCli`); there is no implicit FREEHIRE/default fallback.
 *     Absent explicit path is `unavailable` (assigned extra work yields
 *     E_SIDECAR), warning offline and error under `live: true`. A pinned path
 *     uses the fixed anchor; a custom path requires an explicit digest.
 *     Symlinks and non-regular files are rejected by lstat/O_NOFOLLOW before
 *     any read, matching the collector. Recognize has no default.
 *   - `curated-lock` mirrors `lease.mjs` `leasePath('curated')`: explicit file
 *     name must be `.scan.lock`, the parent must exist, the canonical path must
 *     differ from `<dataRoot>/.scan-ats.lock`, and an existing entry must be a
 *     regular file (no directory/symlink). It never opens or flocks the lock.
 *   - Nothing here creates, truncates or writes any file, lock, ledger,
 *     directory or timer.
 *
 * CLI (optional convenience; function is the authoritative API):
 *   node tools/ingest/doctor.mjs [--live] [--json]
 *   exit 0 ready/attention, 1 blocked, 2 bad flags
 */

import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const SELF = fileURLToPath(import.meta.url);
const SELF_DIR = path.dirname(SELF);
const WORKSPACE = path.resolve(SELF_DIR, '..', '..');
const DEFAULT_NODE_RANGE = '^22.13.0 || >=23.4.0';
/** Pinned freehire fetch-cli path from coverage/extra-ats/fetch-extra.mjs. */
const PINNED_FETCH_CLI = '/tmp/opencode/freehire/fetch-cli';

/** Offline sidecar anchors documented in docs/provenance.md. */
export const FETCH_CLI_SHA256 =
  '8f76ea3730d00be02e3769198da70d161359111474fa2715df35089a0aac7f2a';
export const RECOGNIZE_CLI_SHA256 =
  '9683135c6a67ab416118f52ded17e280980948ce474fe506db1cc6bedb9daf6b';

/** Upstream files the coordinator and scanner need before a scan can start. */
const UPSTREAM_REQUIRED = [
  'package.json',
  'scan.mjs',
  'scan-ats-full.mjs',
  'path-resolver.mjs',
  'providers',
];
const LINKED = ['flock', 'bash'];

export const CHECK_IDS = Object.freeze([
  'node',
  'upstream',
  'dependencies',
  'workspace',
  'curated-lock',
  'universe',
  'jobseek-pair',
  'linux-tools',
  'sidecars',
]);

function check(id, severity, message, nextAction = null, details = null) {
  return { id, name: id, severity, message, nextAction, details };
}

function readText(file) {
  try {
    return fs.readFileSync(file, 'utf8');
  } catch {
    return null;
  }
}

function readJson(file) {
  const text = readText(file);
  if (text === null) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function isDir(target) {
  try {
    return fs.statSync(target).isDirectory();
  } catch {
    return false;
  }
}

function isWritable(target) {
  try {
    fs.accessSync(target, fs.constants.W_OK);
    return true;
  } catch {
    return false;
  }
}

function readableFile(target) {
  try {
    fs.accessSync(target, fs.constants.R_OK);
    return fs.statSync(target).isFile();
  } catch {
    return false;
  }
}

function executableFile(target) {
  try {
    fs.accessSync(target, fs.constants.R_OK | fs.constants.X_OK);
    return fs.statSync(target).isFile();
  } catch {
    return false;
  }
}

function findExecutable(name, env) {
  for (const dir of String(env.PATH ?? '').split(path.delimiter)) {
    if (!dir) continue;
    const candidate = path.join(dir, name);
    if (executableFile(candidate)) return candidate;
  }
  return null;
}

function versionCore(value) {
  const core = String(value ?? '').replace(/^v/, '').split(/[-+]/, 1)[0].split('.');
  return core.map((part) => Number(part));
}

function compareVersion(a, b) {
  for (let i = 0; i < 3; i += 1) {
    const left = a[i] ?? 0;
    const right = b[i] ?? 0;
    if (left !== right) return left > right ? 1 : -1;
  }
  return 0;
}

function satisfiesNode(version, range) {
  const current = versionCore(version);
  if (current.some((part) => !Number.isFinite(part))) return false;
  return String(range).split('||').some((clause) => {
    const token = clause.trim();
    const match = /^(\^|>=|>|<=|<)?\s*v?(\d+)\.(\d+)\.(\d+)$/.exec(token);
    if (!match) return false;
    const [, operator = '', major, minor, patch] = match;
    const floor = [Number(major), Number(minor), Number(patch)];
    const cmp = compareVersion(current, floor);
    if (operator === '^') return cmp >= 0 && current[0] === floor[0];
    if (operator === '>=') return cmp >= 0;
    if (operator === '>') return cmp > 0;
    if (operator === '<=') return cmp <= 0;
    if (operator === '<') return cmp < 0;
    return cmp === 0;
  });
}

function nodeCheck(options, upstreamRoot) {
  const pkg = readJson(path.join(upstreamRoot, 'package.json'));
  const required = String(pkg?.engines?.node ?? DEFAULT_NODE_RANGE);
  const current = String(options.nodeVersion ?? process.version);
  const pass = satisfiesNode(current, required);
  return check(
    'node',
    pass ? 'ok' : 'error',
    pass
      ? `Node ${current} satisfies upstream ${required}`
      : `Node ${current} does not satisfy upstream ${required}`,
    pass
      ? null
      : `Install Node.js ${required} (current: ${current}); the upstream scanner uses node:sqlite.`,
    { current, required, pass },
  );
}

function upstreamCheck(options, upstreamRoot) {
  if (!isDir(upstreamRoot)) {
    return check(
      'upstream',
      'error',
      `upstream checkout is missing: ${upstreamRoot}`,
      `Restore the pinned career-ops revision in ${upstreamRoot} `
        + '(see the release inputs / U1 checkout), then rerun doctor. Doctor did not import or run it.',
      { root: upstreamRoot, missing: UPSTREAM_REQUIRED, executed: false },
    );
  }
  const missing = UPSTREAM_REQUIRED.filter((rel) => !fs.existsSync(path.join(upstreamRoot, rel)));
  if (missing.length > 0) {
    return check(
      'upstream',
      'error',
      `upstream checkout is incomplete at ${upstreamRoot} (missing: ${missing.join(', ')})`,
      `Restore a clean career-ops checkout at the pinned revision in ${upstreamRoot}; `
        + 'a partial checkout cannot be scanned safely. Doctor did not import or run it.',
      { root: upstreamRoot, missing, executed: false },
    );
  }
  // Read the declarative manifest (never import it). A dirty checkout may
  // contain arbitrary JavaScript at any path; preflight must not execute it.
  const pkg = readJson(path.join(upstreamRoot, 'package.json'));
  if (pkg === null) {
    return check(
      'upstream',
      'error',
      `upstream package.json is not readable JSON at ${upstreamRoot}`,
      `Repair or reinstall the career-ops checkout at ${upstreamRoot}, then rerun doctor.`,
      { root: upstreamRoot, missing: [], executed: false },
    );
  }
  const unreadable = ['scan.mjs', 'scan-ats-full.mjs', 'path-resolver.mjs']
    .filter((rel) => !readableFile(path.join(upstreamRoot, rel)));
  const providers = path.join(upstreamRoot, 'providers');
  if (unreadable.length > 0 || !isDir(providers)) {
    return check(
      'upstream',
      'error',
      `upstream entrypoints are unreadable at ${upstreamRoot}`
        + `${unreadable.length ? ` (${unreadable.join(', ')})` : ''}`
        + `${isDir(providers) ? '' : ' (providers/)'}`,
      `Repair the checkout permissions at ${upstreamRoot}, then rerun doctor.`,
      { root: upstreamRoot, missing: [], unreadable, executed: false },
    );
  }
  return check(
    'upstream',
    'ok',
    `upstream checkout is present and readable at ${upstreamRoot} (manifest only, not imported)`,
    null,
    {
      root: upstreamRoot,
      missing: [],
      name: typeof pkg.name === 'string' ? pkg.name : null,
      version: typeof pkg.version === 'string' ? pkg.version : null,
      executed: false,
    },
  );
}

function dependenciesCheck(upstreamRoot) {
  const pkgFile = path.join(upstreamRoot, 'package.json');
  const pkg = readJson(pkgFile);
  if (pkg === null) {
    return check(
      'dependencies',
      'error',
      `cannot read ${pkgFile}`,
      `Restore the upstream package.json at ${upstreamRoot}, then run npm install there.`,
      { root: upstreamRoot, missing: [], checked: [] },
    );
  }
  const checked = Object.keys(pkg.dependencies ?? {}).sort();
  const missing = checked.filter((name) => !fs.existsSync(
    path.join(upstreamRoot, 'node_modules', ...name.split('/'), 'package.json'),
  ));
  if (missing.length > 0) {
    return check(
      'dependencies',
      'error',
      `upstream dependencies are not installed (missing: ${missing.join(', ')})`,
      `Run "npm install" in ${upstreamRoot}, then rerun doctor.`,
      { root: upstreamRoot, missing, checked },
    );
  }
  return check(
    'dependencies',
    'ok',
    checked.length === 0
      ? 'upstream declares no runtime dependencies'
      : `all ${checked.length} upstream runtime dependencies are installed`,
    null,
    { root: upstreamRoot, missing, checked },
  );
}

function workspaceCheck(options, root, upstreamRoot, dataRoot, ingestRoot) {
  const errors = [];
  const warnings = [];
  const notes = [];
  if (!isDir(root)) errors.push(`workspace root is missing: ${root}`);
  if (!isDir(dataRoot)) {
    errors.push(`private data root is missing: ${dataRoot}`);
  } else if (!isWritable(dataRoot)) {
    errors.push(`private data root is not writable: ${dataRoot}`);
  }
  if (!fs.existsSync(ingestRoot)) {
    warnings.push(`ingest state root does not exist yet: ${ingestRoot}`);
    notes.push('plan/run create the state root before the first run');
  } else if (!isDir(ingestRoot)) {
    errors.push(`ingest state root is not a directory: ${ingestRoot}`);
  } else if (!isWritable(ingestRoot)) {
    errors.push(`ingest state root is not writable: ${ingestRoot}`);
  }
  const severity = errors.length > 0 ? 'error' : warnings.length > 0 ? 'warn' : 'ok';
  const message = errors[0] ?? warnings[0]
    ?? `workspace is ready (data root: ${dataRoot})`;
  const nextAction = errors.length > 0
    ? 'Create or repair the private data/state roots (setup creates them), then rerun doctor.'
    : warnings.length > 0
      ? `Create ${ingestRoot} by running the offline plan, or let setup create it.`
      : null;
  return check('workspace', severity, message, nextAction, {
    root, upstreamRoot, dataRoot, ingestRoot, errors, warnings, notes,
  });
}

function canonicalDir(target) {
  const given = path.resolve(target);
  try {
    const dir = fs.realpathSync(given);
    return { ok: fs.statSync(dir).isDirectory(), dir };
  } catch {
    return { ok: false, dir: given };
  }
}

/**
 * Mirrors lease.mjs `leasePath('curated')`: the given basename must be
 * `.scan.lock`, its parent must resolve to an existing directory, the canonical
 * curated path must differ from `<realData>/.scan-ats.lock`, and an existing
 * entry must be a regular file. This is a read-only lstat; it never opens,
 * creates or flocks the lock.
 */
function curatedLockCheck(options, upstreamRoot, dataRoot) {
  const live = options.live === true;
  const given = path.resolve(
    options.curatedLock
      ?? options.env?.CAREER_OPS_CURATED_LOCK
      ?? path.join(upstreamRoot, '.scan.lock'),
  );
  const parent = canonicalDir(path.dirname(given));
  const curated = path.join(parent.dir, path.basename(given));
  const ats = path.join(canonicalDir(dataRoot).dir, '.scan-ats.lock');
  const issues = [];
  const actions = [];
  let entry = 'absent';
  if (path.basename(given) !== '.scan.lock') {
    issues.push(`basename is ${path.basename(given)}, not .scan.lock`);
    actions.push('Set CAREER_OPS_CURATED_LOCK to a path ending in .scan.lock '
      + `(for example ${path.join(upstreamRoot, '.scan.lock')}).`);
  }
  if (!parent.ok) {
    issues.push(`parent is not an existing directory: ${path.dirname(given)}`);
    actions.push(`Create ${path.dirname(given)} (setup creates it) or point the curated lock at an `
      + 'existing directory.');
  } else if (!isWritable(parent.dir)) {
    issues.push(`parent is not writable: ${parent.dir}`);
    actions.push(`Make ${parent.dir} writable by the scan user.`);
  }
  if (curated === ats) {
    issues.push('curated lock resolves to the ATS .scan-ats.lock');
    actions.push(`Point the curated lock outside ${dataRoot}; it must differ from .scan-ats.lock.`);
  }
  try {
    const existing = fs.lstatSync(curated);
    if (!existing.isFile()) {
      entry = 'invalid';
      issues.push(`existing curation entry is not a regular file: ${curated}`);
      actions.push(`Remove or replace ${curated}; lease.mjs rejects directories and symlinks and `
        + 'never follows them.');
    } else {
      entry = 'regular';
    }
  } catch (error) {
    if (error.code !== 'ENOENT') {
      entry = 'invalid';
      issues.push(`cannot inspect existing curated entry ${curated}: ${error.message}`);
      actions.push(`Repair permissions or remove ${curated}, then rerun doctor.`);
    }
  }
  const severity = issues.length === 0 ? 'ok' : live ? 'error' : 'warn';
  return check(
    'curated-lock',
    severity,
    issues.length === 0
      ? `curated lock path is valid: ${curated} (${entry})`
      : `curated lock path is invalid: ${issues.join('; ')}`,
    issues.length === 0
      ? null
      : actions.join(' '),
    { path: given, canonical: curated, ats, parent: parent.dir, entry, live, issues },
  );
}

function parseUniverse(file) {
  const text = readText(file);
  if (text === null) return { problem: `universe is not readable: ${file}` };
  const lines = text.replace(/^\uFEFF/, '').split(/\r?\n/).filter((line) => line.trim() !== '');
  if (lines.length === 0) return { problem: `universe is empty: ${file}` };
  const columns = lines[0].split('\t').map((cell) => cell.trim().toLowerCase());
  const companyAt = columns.indexOf('company') >= 0
    ? columns.indexOf('company')
    : columns.indexOf('name');
  if (companyAt < 0) {
    return { problem: `universe header needs a "company" (or "name") column: ${file}`, columns };
  }
  const rows = lines.slice(1).filter((line) => {
    const cells = line.split('\t');
    return String(cells[companyAt] ?? '').trim() !== '';
  });
  if (rows.length === 0) {
    return { problem: `universe has no company rows: ${file}`, columns };
  }
  return { columns, rows: rows.length };
}

function universeCheck(universePath) {
  const parsed = parseUniverse(universePath);
  if (parsed.problem) {
    return check(
      'universe',
      'error',
      parsed.problem,
      `Write a TSV at ${universePath} with a "company" header and at least one employer `
        + '(URL columns are optional), or run setup to seed the synthetic universe.',
      { path: universePath, ...parsed },
    );
  }
  return check(
    'universe',
    'ok',
    `universe has ${parsed.rows} employer row(s)`,
    null,
    { path: universePath, rows: parsed.rows, columns: parsed.columns },
  );
}

function parseCsvShape(file) {
  const text = readText(file);
  if (text === null) return { problem: `input is not readable: ${file}` };
  const lines = text.replace(/^\uFEFF/, '').split(/\r?\n/).filter((line) => line.trim() !== '');
  if (lines.length === 0) return { problem: `input is empty: ${file}` };
  const header = lines[0].split(',').map((cell) => cell.trim());
  if (header.every((cell) => cell === '')) return { problem: `input has no CSV header: ${file}` };
  const rows = lines.slice(1).filter((line) => line.split(',').some((cell) => cell.trim() !== ''));
  return { columns: header, rows: rows.length };
}

function jobseekCheck(options, ingestRoot) {
  const companiesPath = path.resolve(
    options.jobseekCompaniesPath ?? path.join(ingestRoot, 'input', 'jobseek-companies.csv'),
  );
  const boardsPath = path.resolve(
    options.jobseekBoardsPath ?? path.join(ingestRoot, 'input', 'jobseek-boards.csv'),
  );
  const hasCompanies = readableFile(companiesPath);
  const hasBoards = readableFile(boardsPath);
  const present = fs.existsSync(companiesPath) || fs.existsSync(boardsPath);
  const details = { companiesPath, boardsPath, state: 'absent' };
  if (!present) {
    return check(
      'jobseek-pair',
      'ok',
      'optional jobseek CSV pair is not configured',
      null,
      details,
    );
  }
  if (hasCompanies !== hasBoards) {
    details.state = 'unpaired';
    return check(
      'jobseek-pair',
      'error',
      `jobseek CSV pair is incomplete (companies: ${hasCompanies}, boards: ${hasBoards})`,
      `Provide both ${companiesPath} and ${boardsPath}, or remove both; the coordinator `
        + 'refuses an unpaired jobseek input.',
      details,
    );
  }
  const companies = parseCsvShape(companiesPath);
  const boards = parseCsvShape(boardsPath);
  details.state = 'paired';
  details.companies = companies;
  details.boards = boards;
  if (companies.problem || boards.problem) {
    return check(
      'jobseek-pair',
      'error',
      companies.problem ?? boards.problem,
      `Repair the CSV header at ${companies.problem ? companiesPath : boardsPath}, then rerun doctor.`,
      details,
    );
  }
  if (companies.rows === 0 || boards.rows === 0) {
    return check(
      'jobseek-pair',
      'warn',
      `jobseek CSV pair is present but has no data rows (companies: ${companies.rows}, boards: ${boards.rows})`,
      `Add rows to ${companiesPath} and ${boardsPath}, or remove the pair to use discovery only.`,
      details,
    );
  }
  return check(
    'jobseek-pair',
    'ok',
    `jobseek CSV pair is present (companies: ${companies.rows}, boards: ${boards.rows})`,
    null,
    details,
  );
}

function toolsCheck(options) {
  const platform = String(options.platform ?? process.platform);
  const live = options.live === true;
  const which = typeof options.which === 'function'
    ? options.which
    : (name) => findExecutable(name, options.env ?? process.env);
  const tools = {};
  for (const name of LINKED) tools[name] = which(name) ?? null;
  const missing = LINKED.filter((name) => !tools[name]);
  const procRoot = options.procRoot ?? '/proc';
  const procfs = platform === 'linux'
    ? (() => {
      try {
        fs.accessSync(path.join(procRoot, 'locks'), fs.constants.R_OK);
        return true;
      } catch {
        return false;
      }
    })()
    : null;
  const problems = [];
  if (missing.length > 0) problems.push(`missing ${missing.join(', ')}`);
  if (platform === 'linux' && !procfs) problems.push(`missing ${path.join(procRoot, 'locks')}`);
  if (platform !== 'linux') problems.push(`platform ${platform} is not Linux`);
  const severity = problems.length === 0 ? 'ok' : live ? 'error' : 'warn';
  return check(
    'linux-tools',
    severity,
    problems.length === 0
      ? `live-scan tools are available${live ? '' : ' (offline check)'}`
      : `${problems.join('; ')}${live ? '' : '; offline plan can still run'}`,
    problems.length === 0
      ? null
      : 'Install util-linux (flock), bash, and use Linux with a readable /proc/locks '
        + 'before a live scan; the offline plan does not need them.',
    { platform, live, tools, procfs, procRoot },
  );
}

function firstNonEmpty(...values) {
  for (const value of values) {
    if (typeof value === 'string' && value.trim() !== '') return value;
  }
  return null;
}

function digestFile(file) {
  try {
    return createHash('sha256').update(fs.readFileSync(file)).digest('hex');
  } catch {
    return null;
  }
}

/**
 * Read a sidecar like the collector: lstat first to reject symlinks and
 * non-regular entries, then open O_NOFOLLOW and hash the bytes from that same
 * descriptor. Never executes or writes anything.
 */
function inspectSidecar(file) {
  let stat;
  try {
    stat = fs.lstatSync(file);
  } catch (error) {
    return { ok: false, reason: error.code === 'ENOENT' ? 'missing' : `cannot stat: ${error.message}` };
  }
  if (!stat.isFile()) {
    return {
      ok: false,
      reason: stat.isSymbolicLink() ? 'symlink is not a regular file' : 'not a regular file',
    };
  }
  let fd;
  try {
    fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    if (!fs.fstatSync(fd).isFile()) return { ok: false, reason: 'not a regular file' };
    const sha256 = createHash('sha256').update(fs.readFileSync(fd)).digest('hex');
    return { ok: true, sha256 };
  } catch (error) {
    return {
      ok: false,
      reason: error.code === 'ELOOP'
        ? 'symlink rejected by O_NOFOLLOW'
        : `cannot read: ${error.message}`,
    };
  } finally {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* best effort */ }
    }
  }
}

/**
 * Fetch-cli readiness mirrors managed extra after U1: an explicit path
 * (`options.fetchCli` or `CAREER_OPS_FETCH_CLI`) is required. FREEHIRE_FETCH_CLI
 * and the historical default are not fallbacks. The pinned path uses the fixed
 * anchor; any other path requires an explicit digest. Absent explicit path is
 * `unavailable` (warning offline, error live), not `disabled`.
 */
function sidecarCheck(options) {
  const env = options.env ?? {};
  const live = options.live === true;
  const fetchExplicit = firstNonEmpty(options.fetchCli, env.CAREER_OPS_FETCH_CLI);
  const fetchDigest = firstNonEmpty(options.fetchCliSha256, env.CAREER_OPS_FETCH_CLI_SHA256);
  const fetch = {
    state: 'unavailable',
    lane: 'extra',
    configured: fetchExplicit !== null,
    path: fetchExplicit === null ? null : path.resolve(fetchExplicit),
    pinned: false,
    expected: null,
    actual: null,
    ok: null,
  };
  const errors = [];
  const warnings = [];
  const unavailableMessage = 'fetch-cli: CAREER_OPS_FETCH_CLI is not set; extra lane unavailable '
    + '(assigned extra work would yield E_SIDECAR)';
  if (fetchExplicit === null) {
    (live ? errors : warnings).push(unavailableMessage);
  } else {
    fetch.state = 'ready';
    fetch.pinned = fetch.path === path.resolve(PINNED_FETCH_CLI);
    if (fetch.pinned && fetchDigest && fetchDigest.toLowerCase() !== FETCH_CLI_SHA256) {
      fetch.state = 'invalid';
      fetch.ok = false;
      errors.push('fetch-cli: pinned sidecar digest is fixed; override refused');
    } else if (!fetch.pinned && !fetchDigest) {
      fetch.state = 'invalid';
      fetch.ok = false;
      errors.push(`fetch-cli: expected SHA-256 required for custom path ${fetch.path}`);
    } else {
      fetch.expected = fetch.pinned ? FETCH_CLI_SHA256 : fetchDigest.toLowerCase();
      const inspected = inspectSidecar(fetch.path);
      if (!inspected.ok) {
        fetch.state = 'invalid';
        fetch.ok = false;
        fetch.problem = inspected.reason;
        errors.push(`fetch-cli: ${inspected.reason} (${fetch.path})`);
      } else {
        fetch.actual = inspected.sha256;
        fetch.ok = fetch.actual === fetch.expected;
        if (!fetch.ok) {
          fetch.state = 'invalid';
          errors.push(`fetch-cli: SHA-256 ${fetch.actual} does not match ${fetch.expected}`);
        }
      }
    }
  }

  const recognizeExplicit = firstNonEmpty(
    options.recognizeCli, env.CAREER_OPS_RECOGNIZE_CLI,
  );
  const recognize = {
    state: 'ready',
    lane: 'recognize',
    configured: recognizeExplicit !== null,
    path: recognizeExplicit ? path.resolve(recognizeExplicit) : null,
    expected: firstNonEmpty(
      options.recognizeCliSha256, env.CAREER_OPS_RECOGNIZE_SHA256, RECOGNIZE_CLI_SHA256,
    ),
    actual: null,
    ok: null,
  };
  if (!recognize.configured) {
    recognize.state = 'disabled';
    recognize.ok = null;
  } else if (!executableFile(recognize.path)) {
    recognize.state = 'invalid';
    recognize.ok = false;
    errors.push(`recognize-cli: missing or not executable (${recognize.path})`);
  } else {
    recognize.actual = digestFile(recognize.path);
    recognize.ok = recognize.actual !== null
      && recognize.actual === recognize.expected.toLowerCase();
    if (!recognize.ok) {
      recognize.state = 'invalid';
      errors.push(recognize.actual === null
        ? `recognize-cli: cannot read ${recognize.path}`
        : `recognize-cli: SHA-256 ${recognize.actual} does not match ${recognize.expected}`);
    }
  }

  const details = {
    'fetch-cli': fetch,
    'recognize-cli': recognize,
    lanes: { extra: fetch.state, recognize: recognize.state },
  };
  if (errors.length > 0) {
    const unavailable = errors.some((message) => message.includes('CAREER_OPS_FETCH_CLI is not set'));
    const needsDigest = errors.some((message) => message.includes('expected SHA-256 required'));
    return check(
      'sidecars',
      'error',
      errors.join('; '),
      unavailable
        ? 'Set CAREER_OPS_FETCH_CLI to the pinned fetch-cli (and CAREER_OPS_FETCH_CLI_SHA256 '
          + 'for a custom artifact); the extra lane cannot be assigned without it.'
        : needsDigest
          ? 'Set CAREER_OPS_FETCH_CLI_SHA256 to the custom artifact\'s SHA-256 (the pinned '
            + `${PINNED_FETCH_CLI} uses the fixed anchor), then rerun doctor.`
          : 'Install the pinned sidecar artifact at that path and rerun doctor; symlinks and '
            + 'non-regular files are not accepted.',
      details,
    );
  }
  if (warnings.length > 0) {
    return check(
      'sidecars',
      'warn',
      warnings.join('; '),
      'Set CAREER_OPS_FETCH_CLI to the pinned fetch-cli (and CAREER_OPS_FETCH_CLI_SHA256 for '
        + 'a custom artifact) before a live scan; the extra lane cannot be assigned without it.',
      details,
    );
  }
  return check(
    'sidecars',
    'ok',
    `sidecar lanes: extra=${fetch.state}, recognize=${recognize.state}`,
    null,
    details,
  );
}

/**
 * Read-only preflight. Never throws for a missing/broken workspace; every
 * problem is returned as a named check with an actionable nextAction.
 */
export async function checkWorkspace(options = {}) {
  const env = options.env ?? process.env;
  const root = path.resolve(options.root ?? WORKSPACE);
  const upstreamRoot = path.resolve(options.upstreamRoot ?? path.join(root, 'career-ops'));
  const dataRoot = path.resolve(
    options.dataRoot ?? env.CAREER_OPS_INGEST_DATA ?? path.join(upstreamRoot, 'data'),
  );
  const ingestRoot = path.resolve(
    options.ingestRoot ?? env.CAREER_OPS_INGEST_ROOT ?? path.join(dataRoot, 'ingest-v1'),
  );
  const universePath = path.resolve(
    options.universePath ?? path.join(ingestRoot, 'input', 'universe.tsv'),
  );
  const ctx = { ...options, env, root, upstreamRoot, dataRoot, ingestRoot };
  const checks = [
    nodeCheck(ctx, upstreamRoot),
    upstreamCheck(ctx, upstreamRoot),
    dependenciesCheck(upstreamRoot),
    workspaceCheck(ctx, root, upstreamRoot, dataRoot, ingestRoot),
    curatedLockCheck(ctx, upstreamRoot, dataRoot),
    universeCheck(universePath),
    jobseekCheck(ctx, ingestRoot),
    toolsCheck(ctx),
    sidecarCheck(ctx),
  ];
  const counts = { ok: 0, warn: 0, error: 0 };
  for (const item of checks) counts[item.severity] += 1;
  const status = counts.error > 0 ? 'blocked' : counts.warn > 0 ? 'attention' : 'ready';
  const next = checks.find((item) => item.severity === 'error')?.nextAction
    ?? checks.find((item) => item.severity === 'warn')?.nextAction
    ?? null;
  const now = options.now instanceof Date ? options.now : new Date(options.now ?? Date.now());
  return {
    v: 1,
    ok: counts.error === 0,
    status,
    root,
    upstreamRoot,
    dataRoot,
    ingestRoot,
    universePath,
    checks,
    counts,
    next,
    checkedAt: now.toISOString(),
  };
}

/** Compact text rendering; U5 may render its own view. */
export function render(report) {
  const mark = { ok: '✓', warn: '!', error: '✗' };
  const lines = [
    `workspace preflight: ${report.status}`,
    `root\t${report.root}`,
    `data\t${report.dataRoot}`,
    ...report.checks.map((item) => {
      const line = `${mark[item.severity] ?? '?'}\t${item.id}\t${item.severity}\t${item.message}`;
      return item.nextAction ? `${line}\n  → ${item.nextAction}` : line;
    }),
  ];
  if (report.next) lines.push(`next\t${report.next}`);
  return lines.join('\n');
}

const invoked = process.argv[1] && path.resolve(process.argv[1]) === SELF;
if (invoked) {
  const args = process.argv.slice(2);
  const unknown = args.filter((arg) => arg !== '--live' && arg !== '--json');
  if (unknown.length > 0) {
    process.stderr.write(`doctor.mjs: unknown flag ${unknown[0]} (usage: [--live] [--json])\n`);
    process.exitCode = 2;
  } else {
    const report = await checkWorkspace({ live: args.includes('--live') });
    process.stdout.write(
      args.includes('--json')
        ? `${JSON.stringify(report, null, 2)}\n`
        : `${render(report)}\n`,
    );
    process.exitCode = report.status === 'blocked' ? 1 : 0;
  }
}
