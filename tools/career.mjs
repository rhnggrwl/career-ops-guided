#!/usr/bin/env node
/**
 * tools/career.mjs — guided Career Ops workflow (U5).
 *
 * One focused interface over the reviewed pieces:
 *
 *   setup      create a private recipient workspace from examples/handoff
 *    plan      run the offline coordinator plan (no network, no publication)
 *    scan      explicit, confirmed coordinator run (publishes leads)
 * shortlist    list one run's published shortlist and job hashes
 *     apply    ask U3 prepareHandoff() for the exact next application action
 *  schedule    read-only cadence from tools/ingest/config.json
 *
 * With no command it prints the next useful action from the private state. It
 * never guesses a posting, never invokes the evaluator, never submits a form
 * and never marks a lead applied. Existing coordinator commands remain the
 * recovery path (`run`, `resume`, `replay`, `judge`, `publish`, `status`).
 *
 * PRIVATE ROOTS
 *   --workspace (or CAREER_OPS_HOME) selects the recipient home. The safe
 *   default is $XDG_DATA_HOME/career-ops or ~/.local/share/career-ops. The
 *   original checkout's career-ops/data is rejected. Every private path
 *   component is lstat-checked: symlinks, special files and shared-writable
 *   hardlinks anywhere under the coordinator-managed private data/state root
 *   (ledgers, reports, discovery caches, runs and lease claims) fail closed.
 *   The only symlinks retained are the scanner's exact native.mjs
 *   LEDGER_READ_VIEWS under runs/<id>/native/<unit>/root/, mapped to the same
 *   private ledger basenames (no checkout fallback). Setup is idempotent and
 *   copies only examples/handoff starters when the private file is absent.
 *
 * SCOPED EXECUTION
 *   Preflight runs before any coordinator/U3 load. Plan, scan, resume and
 *   status use the same subprocess environment (CAREER_OPS_HOME, ROOT, tracker,
 *   portals, pipeline, history, ingest data/state, curated lock, legacy roots),
 *   never the source env. U3 is imported lazily only after that preflight.
 *   Apply/evaluate/UI/prefill instructions carry the same private root and
 *   tracker, and never present a bare UI route as safe.
 *
 * PROGRAMMATIC SEAM
 *   `runCareer(argv, options)` returns `{code, text, data?, receipt?, ...}`.
 *   Tests inject `root`, `workspace`, `env`, `now`, `execute`, `checkWorkspace`
 *   and `prepareHandoff`. No option changes a real stage's semantics.
 */

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { checkWorkspace } from './ingest/doctor.mjs';
import { DATE_PATTERN, RUN_ID_PATTERN, SHA256_PATTERN, readConfig } from './ingest/contracts.mjs';

const SELF = fileURLToPath(import.meta.url);
const SELF_DIR = path.dirname(SELF);
const WORKSPACE = path.resolve(SELF_DIR, '..');
const INGEST = path.join(SELF_DIR, 'ingest.mjs');
const CONFIG_PATH = path.join(WORKSPACE, 'tools', 'ingest', 'config.json');
const COMMANDS = new Set([
  'setup', 'plan', 'scan', 'shortlist', 'apply', 'schedule', 'resume', 'status',
]);
const VALUE_FLAGS = new Map([
  ['workspace', 'workspace'],
  ['date', 'date'],
  ['run', 'run'],
  ['job', 'job'],
]);
const PUBLICATION = 'writes eligible leads to <data>/pipeline.md and <data>/scan-history.tsv; '
  + 'no tracker or report writes; no application submission';
// Must stay byte-identical to tools/ingest/native.mjs LEDGER_READ_VIEWS. The
// scanner is the only producer allowed to create these symlinks.
const SCANNER_READ_VIEWS = Object.freeze([
  'portals.yml',
  'data/scan-history.tsv',
  'data/pipeline.md',
  'data/blacklist.md',
]);

class CareerError extends Error {
  constructor(code, message, exit = 1) {
    super(`${code}: ${message}`);
    this.name = 'CareerError';
    this.code = code;
    this.exit = exit;
  }
}

const fail = (code, message, exit = 1) => {
  throw new CareerError(code, message, exit);
};

function oneLine(value) {
  return String(value ?? '').replace(/\s+/g, ' ').trim();
}

function shellQuote(value) {
  const text = String(value);
  return /^[A-Za-z0-9@%+=:,./_-]+$/.test(text) ? text : `'${text.replace(/'/g, `'\\''`)}'`;
}

function cliCommand(parts, ctx) {
  const args = ['node', 'tools/career.mjs', ...parts];
  if (ctx.explicitWorkspace) args.push('--workspace', ctx.workspace);
  return args.map(shellQuote).join(' ');
}

function scopedEnv(ctx) {
  return [
    ['CAREER_OPS_HOME', ctx.workspace],
    ['CAREER_OPS_ROOT', ctx.realData],
    ['CAREER_OPS_INGEST_DATA', ctx.realData],
    ['CAREER_OPS_INGEST_ROOT', ctx.dataRoot],
    ['CAREER_OPS_CURATED_LOCK', ctx.curatedLock],
    ['CAREER_OPS_LEGACY_ROOTS', ctx.workspace],
  ];
}

function upstreamEnv(ctx) {
  return [
    ['CAREER_OPS_HOME', ctx.workspace],
    ['CAREER_OPS_ROOT', ctx.realData],
    ['CAREER_OPS_TRACKER', ctx.trackerPath],
    ['CAREER_OPS_PORTALS', ctx.portalsPath],
    ['CAREER_OPS_PIPELINE', ctx.pipelinePath],
    ['CAREER_OPS_SCAN_HISTORY', ctx.historyPath],
  ];
}

function upstreamEnvText(ctx) {
  return upstreamEnv(ctx)
    .map(([key, value]) => `${key}=${shellQuote(value)}`)
    .join(' ');
}

function commandPrefix(ctx) {
  return `env ${upstreamEnvText(ctx)}`;
}

function usage() {
  return [
    'usage: node tools/career.mjs [setup|plan|scan|shortlist|apply|resume|status|schedule] [flags]',
    '',
    '  (no command)          print the next useful action',
    '  setup                 initialize the private workspace (idempotent)',
    '  plan  [--date D]      offline preview; no network or publication',
    '  scan  [--date D] --confirm',
    '                        explicit run; publishes leads under the private data root',
    '  shortlist [--run ID]  list the selected run shortlist and job hashes',
    '  apply --run ID --job HASH',
    '                        render the exact U3 application next action',
    '  resume --run ID       resume unfinished units with the same private env',
    '  status [--run ID]     read-only coordinator status with the same private env',
    '  schedule              read-only cadence and budgets',
    '',
    '  --workspace DIR       private recipient home (default: XDG data home)',
    '  --json                machine-readable result',
    '',
  ].join('\n');
}

function parseValue(argv, index, name, inline) {
  if (inline !== undefined) {
    if (inline === '') fail('E_FLAG', `--${name} requires a value`, 2);
    return inline;
  }
  const value = argv[index + 1];
  if (value === undefined || value.startsWith('-')) {
    fail('E_FLAG', `--${name} requires a value`, 2);
  }
  return value;
}

function parseArgv(argv) {
  if (!Array.isArray(argv)) fail('E_FLAG', 'arguments must be an array', 2);
  const parsed = {
    command: null, confirm: false, json: false, help: false,
    workspace: null, date: null, run: null, job: null,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = String(argv[index]);
    if (arg === '--help' || arg === '-h') {
      parsed.help = true;
      continue;
    }
    if (arg === '--confirm') {
      parsed.confirm = true;
      continue;
    }
    if (arg === '--json') {
      parsed.json = true;
      continue;
    }
    if (arg.startsWith('--')) {
      const body = arg.slice(2);
      const split = body.indexOf('=');
      const name = split === -1 ? body : body.slice(0, split);
      const inline = split === -1 ? undefined : body.slice(split + 1);
      if (!VALUE_FLAGS.has(name)) fail('E_FLAG', `unknown flag --${name}`, 2);
      const key = VALUE_FLAGS.get(name);
      parsed[key] = parseValue(argv, index, name, inline);
      if (inline === undefined) index += 1;
      continue;
    }
    if (arg.startsWith('-')) fail('E_FLAG', `unknown flag ${arg}`, 2);
    if (parsed.command !== null) fail('E_FLAG', `unexpected argument ${arg}`, 2);
    if (!COMMANDS.has(arg)) fail('E_FLAG', `unknown command ${arg}`, 2);
    parsed.command = arg;
  }
  if (parsed.confirm && parsed.command !== 'scan') {
    fail('E_FLAG', '--confirm is only valid for scan', 2);
  }
  const allowed = {
    setup: [],
    plan: ['date'],
    scan: ['date'],
    shortlist: ['run'],
    apply: ['run', 'job'],
    resume: ['run'],
    status: ['run'],
    schedule: [],
    next: [],
  }[parsed.command ?? 'next'];
  for (const key of ['date', 'run', 'job']) {
    if (parsed[key] && !allowed.includes(key)) {
      fail('E_FLAG', `--${key} is not valid for ${parsed.command ?? 'next'}`, 2);
    }
  }
  if (parsed.command === 'resume' && !parsed.run) {
    fail('E_FLAG', 'resume requires --run ID', 2);
  }
  return parsed;
}

function localDay(now = Date.now(), timeZone = 'America/Los_Angeles') {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone, year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(new Date(now));
  const value = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return `${value.year}-${value.month}-${value.day}`;
}

function defaultWorkspace(env, platform = process.platform) {
  if (platform === 'win32') {
    const base = env.APPDATA?.trim();
    if (base) return path.join(base, 'career-ops');
  }
  if (platform === 'darwin') {
    return path.join(os.homedir(), 'Library', 'Application Support', 'career-ops');
  }
  const xdg = env.XDG_DATA_HOME?.trim();
  if (xdg && path.isAbsolute(xdg)) return path.join(xdg, 'career-ops');
  return path.join(os.homedir(), '.local', 'share', 'career-ops');
}

function canonicalTarget(target) {
  const absolute = path.resolve(target);
  let existing = absolute;
  const missing = [];
  for (;;) {
    try {
      const real = fs.realpathSync(existing);
      return path.join(real, ...missing);
    } catch (error) {
      if (error.code !== 'ENOENT') return absolute;
      const parent = path.dirname(existing);
      if (parent === existing) return absolute;
      missing.unshift(path.basename(existing));
      existing = parent;
    }
  }
}

function within(root, target) {
  const rel = path.relative(root, target);
  return rel !== '..' && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel);
}

function assertNoSymlinkComponents(target, label) {
  const absolute = path.resolve(target);
  const root = path.parse(absolute).root;
  const parts = absolute.slice(root.length).split(path.sep).filter(Boolean);
  let current = root;
  for (const part of parts) {
    current = path.join(current, part);
    let stat;
    try {
      stat = fs.lstatSync(current);
    } catch (error) {
      if (error.code === 'ENOENT') return;
      throw error;
    }
    if (stat.isSymbolicLink()) {
      fail('E_PATH', `${label} has a symlink path component: ${current}`, 2);
    }
  }
}

function privatePaths(ctx) {
  return [
    ['workspace', ctx.workspace, 'dir'],
    ['data root', ctx.realData, 'dir'],
    ['ingest-v1', ctx.dataRoot, 'dir'],
    ['runs', path.join(ctx.dataRoot, 'runs'), 'dir'],
    ['input', path.join(ctx.dataRoot, 'input'), 'dir'],
    ['universe', path.join(ctx.dataRoot, 'input', 'universe.tsv'), 'file'],
    ['leases', ctx.leasesPath, 'dir'],
    ['lease invocations', path.join(ctx.leasesPath, 'invocations'), 'dir'],
    ['reports', ctx.reportsRoot, 'dir'],
    ['output', ctx.outputRoot, 'dir'],
    ['pipeline ledger', ctx.pipelinePath, 'file'],
    ['scan history ledger', ctx.historyPath, 'file'],
    ['tracker', ctx.trackerPath, 'file'],
    ['portals', ctx.portalsPath, 'file'],
    ['ats lock', path.join(ctx.realData, '.scan-ats.lock'), 'file'],
    ['curated lock', ctx.curatedLock, 'file'],
  ];
}

function lstatOrNull(target) {
  try {
    return fs.lstatSync(target);
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
}

function scannerReadViewTarget(relative) {
  const parts = relative.split(path.sep);
  // Only the coordinator's exact run tree is a valid read view. A same-shaped
  // directory directly under <data>/ is not a scanner output.
  if (parts[0] !== 'ingest-v1' || parts[1] !== 'runs') return null;
  const offset = 2;
  if (parts.length < offset + 5) return null;
  if (!RUN_ID_PATTERN.test(parts[offset])) return null;
  if (parts[offset + 1] !== 'native' || parts[offset + 3] !== 'root') return null;
  const ledger = parts.slice(offset + 4).join(path.sep);
  if (!SCANNER_READ_VIEWS.includes(ledger)) return null;
  // The private data root is the canonical ledger root. native.mjs creates
  // `data/...` read views for its scanner root; those map to the same private
  // basename. There is no checkout fallback.
  const prefix = `data${path.sep}`;
  return ledger.startsWith(prefix) ? ledger.slice(prefix.length) : ledger;
}

function guardWritableTree(ctx, root, label, { allowReadViews = false } = {}) {
  const top = lstatOrNull(root);
  if (top === null) return;
  if (top.isSymbolicLink()) {
    fail('E_PATH', `${label} has a symlink path component: ${root}`, 2);
  }
  if (!top.isDirectory()) fail('E_PATH', `${label} is not a directory: ${root}`, 2);
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const target = path.join(dir, entry.name);
      const stat = fs.lstatSync(target);
      if (stat.isSymbolicLink()) {
        const expectedRelative = allowReadViews
          ? scannerReadViewTarget(path.relative(root, target))
          : null;
        if (!expectedRelative) {
          fail('E_PATH', `${label} contains an unverified symlink: ${target}`, 2);
        }
        const expected = path.join(ctx.realData, expectedRelative);
        let actual;
        try {
          actual = fs.realpathSync(target);
        } catch {
          fail('E_PATH', `${label} read view does not resolve: ${target}`, 2);
        }
        if (actual !== canonicalTarget(expected)) {
          fail('E_PATH', `${label} read view does not point at the private ledger: ${target}`, 2);
        }
        continue;
      }
      if (stat.isDirectory()) {
        walk(target);
        continue;
      }
      if (!stat.isFile()) {
        fail('E_PATH', `${label} contains a special file: ${target}`, 2);
      }
      if (stat.nlink > 1) {
        fail('E_PATH', `${label} contains a shared-writable hardlink: ${target}`, 2);
      }
    }
  };
  walk(root);
}

function assertPrivateLayout(ctx) {
  const root = canonicalTarget(ctx.root);
  const upstream = canonicalTarget(ctx.upstreamRoot);
  const workspace = canonicalTarget(ctx.workspace);
  if (workspace === root) {
    fail('E_WORKSPACE', `workspace must not be the source checkout: ${ctx.workspace}`, 2);
  }
  for (const [label, target, kind] of privatePaths(ctx)) {
    assertNoSymlinkComponents(target, label);
    const real = canonicalTarget(target);
    if (within(upstream, real)) {
      fail('E_PATH',
        `${label} must not resolve into the source upstream tree (${ctx.upstreamRoot}): ${target}`, 2);
    }
    if (within(root, real)) {
      fail('E_PATH', `${label} must be outside the source checkout: ${target}`, 2);
    }
    const stat = lstatOrNull(target);
    if (!stat) continue;
    if (kind === 'dir' && !stat.isDirectory()) {
      fail('E_PATH', `${label} is not a directory: ${target}`, 2);
    }
    if (kind === 'file' && !stat.isFile()) {
      fail('E_PATH', `${label} is not a regular file: ${target}`, 2);
    }
    if (stat.isFile() && stat.nlink > 1) {
      fail('E_PATH', `${label} is a shared-writable hardlink: ${target}`, 2);
    }
  }
  // The coordinator can write anywhere under the private data root (ledgers,
  // reports, caches, ingest-v1 runs and leases). Guard the whole subtree, not
  // merely the fixed names above, while retaining the exact native read views.
  guardWritableTree(ctx, ctx.realData, 'private data', { allowReadViews: true });
}

function sanitizedEnv(base, ctx) {
  const env = { ...base };
  for (const key of [
    'CAREER_OPS_ROOT', 'CAREER_OPS_DATA_DIR', 'CAREER_OPS_TRACKER',
    'CAREER_OPS_PROFILE', 'CAREER_OPS_PORTALS', 'CAREER_OPS_PIPELINE',
    'CAREER_OPS_SCAN_HISTORY',
  ]) delete env[key];
  // Upstream path-resolver/web consume these names. They point at the private
  // split root (data/ingest-v1 lives beneath it), never the source checkout.
  env.CAREER_OPS_HOME = ctx.workspace;
  env.CAREER_OPS_ROOT = ctx.realData;
  env.CAREER_OPS_TRACKER = ctx.trackerPath;
  env.CAREER_OPS_PORTALS = ctx.portalsPath;
  env.CAREER_OPS_PIPELINE = ctx.pipelinePath;
  env.CAREER_OPS_SCAN_HISTORY = ctx.historyPath;
  env.CAREER_OPS_INGEST_DATA = ctx.realData;
  env.CAREER_OPS_INGEST_ROOT = ctx.dataRoot;
  env.CAREER_OPS_CURATED_LOCK = ctx.curatedLock;
  env.CAREER_OPS_LEGACY_ROOTS = ctx.workspace;
  return env;
}

function resolveContext(parsed, options) {
  const baseEnv = { ...(options.env ?? process.env) };
  const root = path.resolve(options.root ?? WORKSPACE);
  const upstreamRoot = path.resolve(options.upstreamRoot ?? path.join(root, 'career-ops'));
  const explicitWorkspace = Boolean(parsed.workspace || options.workspace);
  const requested = parsed.workspace ?? options.workspace ?? baseEnv.CAREER_OPS_HOME
    ?? defaultWorkspace(baseEnv);
  const workspace = path.resolve(requested);
  const realData = path.resolve(options.realData ?? path.join(workspace, 'data'));
  const dataRoot = path.resolve(options.dataRoot ?? path.join(realData, 'ingest-v1'));
  const curatedLock = path.resolve(options.curatedLock ?? path.join(workspace, '.scan.lock'));
  const ctx = {
    root,
    upstreamRoot,
    workspace,
    realData,
    dataRoot,
    curatedLock,
    trackerPath: path.join(realData, 'applications.md'),
    reportsRoot: path.join(realData, 'reports'),
    outputRoot: path.join(realData, 'output'),
    portalsPath: path.join(realData, 'portals.yml'),
    pipelinePath: path.join(realData, 'pipeline.md'),
    historyPath: path.join(realData, 'scan-history.tsv'),
    leasesPath: path.join(dataRoot, 'leases'),
    examplesRoot: path.resolve(options.examplesRoot ?? path.join(root, 'examples', 'handoff')),
    explicitWorkspace,
  };
  ctx.env = sanitizedEnv(baseEnv, ctx);
  return ctx;
}

function ensureDir(dir, created) {
  let stat = null;
  try {
    stat = fs.lstatSync(dir);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (stat) {
    if (!stat.isDirectory() || stat.isSymbolicLink()) {
      fail('E_SETUP', `private path is not a directory: ${dir}`);
    }
    return;
  }
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  created.push(dir);
}

function copyStarter(source, destination, created, kept) {
  if (fs.existsSync(destination)) {
    kept.push(destination);
    return;
  }
  if (!fs.existsSync(source) || !fs.statSync(source).isFile()) {
    fail('E_EXAMPLES', `example starter is missing: ${source}`);
  }
  fs.copyFileSync(source, destination, fs.constants.COPYFILE_EXCL);
  try { fs.chmodSync(destination, 0o600); } catch { /* best effort on exotic filesystems */ }
  created.push(destination);
}

function setupWorkspace(ctx) {
  const created = [];
  const kept = [];
  for (const dir of [
    ctx.workspace,
    ctx.realData,
    ctx.dataRoot,
    path.join(ctx.dataRoot, 'input'),
    path.join(ctx.realData, 'reports'),
  ]) ensureDir(dir, created);
  copyStarter(
    path.join(ctx.examplesRoot, 'input', 'universe.tsv'),
    path.join(ctx.dataRoot, 'input', 'universe.tsv'),
    created, kept,
  );
  copyStarter(
    path.join(ctx.examplesRoot, 'portals.yml'),
    path.join(ctx.realData, 'portals.yml'),
    created, kept,
  );
  return { created, kept };
}

function readText(file) {
  try { return fs.readFileSync(file, 'utf8'); } catch { return null; }
}

function readJson(file) {
  const text = readText(file);
  if (text === null) return null;
  try { return JSON.parse(text); } catch { return null; }
}

function readJsonl(file) {
  const text = readText(file);
  if (text === null) return null;
  const rows = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    try { rows.push(JSON.parse(line)); } catch { return null; }
  }
  return rows;
}

function listRuns(ctx) {
  const dir = path.join(ctx.dataRoot, 'runs');
  let entries;
  try { entries = fs.readdirSync(dir, { withFileTypes: true }); } catch { return []; }
  return entries
    .filter((entry) => entry.isDirectory() && RUN_ID_PATTERN.test(entry.name))
    .map((entry) => entry.name)
    .sort((a, b) => Buffer.compare(Buffer.from(b), Buffer.from(a)))
    .map((id) => {
      const runDir = path.join(dir, id);
      return {
        id,
        dir: runDir,
        receipt: readJson(path.join(runDir, 'receipt.json')),
        meta: readJson(path.join(runDir, 'run.json')),
      };
    });
}

function runDate(run) {
  if (run?.meta?.date && DATE_PATTERN.test(run.meta.date)) return run.meta.date;
  const period = run?.receipt?.period;
  if (typeof period === 'string' && DATE_PATTERN.test(period.split('/')[0])) {
    return period.split('/')[0];
  }
  return null;
}

function setupState(ctx) {
  const universe = path.join(ctx.dataRoot, 'input', 'universe.tsv');
  const missing = [];
  for (const [label, target] of [
    ['workspace', ctx.workspace],
    ['data', ctx.realData],
    ['state', ctx.dataRoot],
    ['universe', universe],
  ]) {
    if (!fs.existsSync(target)) missing.push(label);
  }
  return { ready: missing.length === 0, missing, universe };
}

function readShortlist(ctx, runId) {
  if (!runId) return { rows: [], review: [] };
  const dir = path.join(ctx.dataRoot, 'runs', runId);
  const rows = readJsonl(path.join(dir, 'shortlist.jsonl'));
  const review = readJsonl(path.join(dir, 'review.jsonl')) ?? [];
  return { rows: rows ?? [], review, missing: rows === null };
}

function busyReason(receipt) {
  if (!Array.isArray(receipt?.events)) return null;
  const event = receipt.events.find((item) =>
    item && typeof item.reason === 'string' && /BUSY|ORPHAN/.test(item.reason));
  return event?.reason ?? null;
}

function cachedRunId(receipt) {
  if (!Array.isArray(receipt?.events)) return null;
  for (const event of receipt.events) {
    const match = /^period-complete:\s*(\S+)$/.exec(String(event?.reason ?? ''));
    if (match && RUN_ID_PATTERN.test(match[1])) return match[1];
  }
  return null;
}

function classify(receipt, rows) {
  if (!receipt) return 'missing';
  if (receipt.state === 'running') return 'running';
  if (receipt.state === 'partial') return 'partial';
  if (receipt.state === 'failed') return 'failed';
  if (receipt.state === 'skipped') {
    if (busyReason(receipt)) return 'busy';
    if (typeof receipt.events?.[0]?.reason === 'string'
        && /^period-complete:/.test(receipt.events[0].reason)) return 'cached';
    return 'skipped';
  }
  if (receipt.state === 'complete') return rows.length > 0 ? 'complete' : 'empty';
  return receipt.state ?? 'unknown';
}

function validDate(value) {
  if (typeof value !== 'string' || !DATE_PATTERN.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00Z`);
  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value;
}

function assertDate(value, flag = '--date') {
  if (!validDate(value)) fail('E_FLAG', `${flag} must be YYYY-MM-DD`, 2);
}

function respond(parsed, data, code, text) {
  return {
    code,
    data,
    text: parsed.json ? `${JSON.stringify(data, null, 2)}\n` : text,
  };
}

function renderEffects(ctx) {
  return [
    `data\t${ctx.realData}`,
    `state-root\t${ctx.dataRoot}`,
    `curated-lock\t${ctx.curatedLock}`,
    `publishes\t${PUBLICATION.replaceAll('<data>', ctx.realData)}`,
  ];
}

async function cmdSetup(parsed, ctx) {
  assertPrivateLayout(ctx);
  const result = setupWorkspace(ctx);
  assertPrivateLayout(ctx);
  const state = result.created.length > 0 ? 'initialized' : 'ready';
  const data = {
    command: 'setup',
    state,
    workspace: ctx.workspace,
    data: ctx.realData,
    stateRoot: ctx.dataRoot,
    curatedLock: ctx.curatedLock,
    created: result.created,
    kept: result.kept,
    next: cliCommand(['plan', '--date', localDay(ctx.now ?? Date.now())], ctx),
  };
  const lines = [
    `workspace\t${ctx.workspace}`,
    'setup\tprivate',
    ...renderEffects(ctx),
    `result\t${state}`,
    ...result.created.map((item) => `created\t${item}`),
    ...result.kept.map((item) => `kept\t${item}`),
    `next\t${data.next}`,
    'note\tsetup never copies the source checkout data, reports, tracker or history',
  ];
  return respond(parsed, data, 0, `${lines.join('\n')}\n`);
}

function contextWithNow(parsed, options) {
  const ctx = resolveContext(parsed, options);
  if (options.now instanceof Date) ctx.now = options.now.getTime();
  else if (options.now !== undefined) ctx.now = new Date(options.now).getTime();
  return ctx;
}

function assertReady(ctx) {
  const state = setupState(ctx);
  if (!state.ready) {
    fail('E_SETUP',
      `private workspace is not initialized (${state.missing.join(', ')}); run setup`, 2);
  }
}

function coordinatorOptions(ctx, options) {
  return { ...(options.coordinator ?? {}), env: ctx.env };
}

function runIngestProcess(ctx, argv) {
  const child = spawnSync(process.execPath, [INGEST, ...argv], {
    cwd: ctx.root,
    env: ctx.env,
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const stdout = child.stdout ?? '';
  const stderr = child.stderr ?? '';
  const text = `${stdout}${stderr}`;
  if (child.error) {
    return { code: 1, runId: null, receipt: null, text: `${child.error.message}\n`, error: child.error };
  }
  const id = /^run\t(\S+)$/m.exec(stdout)?.[1] ?? null;
  const receipt = id ? readJson(path.join(ctx.dataRoot, 'runs', id, 'receipt.json')) : null;
  return {
    code: child.status ?? 1,
    runId: id,
    receipt,
    text,
    error: child.status === 0 ? undefined : new Error(text.trim() || `child exited ${child.status}`),
  };
}

function preflightFailure(report) {
  const item = report?.checks?.find((check) => check.severity === 'error');
  const action = item?.nextAction ?? report?.next ?? 'repair the workspace then retry';
  const reason = item ? `${item.id}: ${item.message}` : 'workspace preflight is blocked';
  fail('E_PREFLIGHT', `${reason}; next: ${oneLine(action)}`, 2);
}

async function requirePreflight(ctx, options) {
  const report = await preflight(ctx, options);
  if (report.status === 'blocked') preflightFailure(report);
  return report;
}

async function loadPrepareHandoff() {
  const module = await import('./ingest/apply-handoff.mjs');
  return module.prepareHandoff;
}

async function internalHandoff(specText) {
  let spec;
  try {
    spec = JSON.parse(specText);
  } catch (error) {
    return { code: 2, text: 'E_FLAG: invalid internal handoff spec\n', error };
  }
  delete process.env.CAREER_OPS_CAREER_HANDOFF;
  try {
    const prepareHandoff = await loadPrepareHandoff();
    const handoff = await prepareHandoff(spec.runId, spec.jobHash, {
      ...(spec.handoffOptions ?? {}),
      careerOpsRoot: spec.realData,
      realData: spec.realData,
      dataRoot: spec.dataRoot,
      reportsRoot: spec.reportsRoot,
      trackerPath: spec.trackerPath,
      env: process.env,
    });
    return { code: 0, text: JSON.stringify({ ok: true, handoff }) };
  } catch (error) {
    return {
      code: error?.code === 'E_FLAG' ? 2 : 1,
      text: JSON.stringify({ ok: false, code: error?.code ?? null, message: error?.message ?? String(error) }),
      error,
    };
  }
}

function runHandoffProcess(ctx, runId, jobHash, handoffOptions) {
  const spec = {
    runId,
    jobHash,
    realData: ctx.realData,
    dataRoot: ctx.dataRoot,
    reportsRoot: ctx.reportsRoot,
    trackerPath: ctx.trackerPath,
    ...(handoffOptions ? { handoffOptions } : {}),
  };
  const child = spawnSync(process.execPath, [SELF], {
    cwd: ctx.root,
    env: { ...ctx.env, CAREER_OPS_CAREER_HANDOFF: JSON.stringify(spec) },
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (child.error) fail('E_HANDOFF', child.error.message);
  let parsed;
  try {
    parsed = JSON.parse(child.stdout ?? '');
  } catch {
    fail('E_HANDOFF', (child.stderr || child.stdout || 'handoff child returned no result').trim());
  }
  if (!parsed.ok) {
    const code = parsed.code === 'E_FLAG' ? 2 : 1;
    fail(parsed.code ?? 'E_HANDOFF', parsed.message ?? 'handoff child failed', code);
  }
  return parsed.handoff;
}

async function cmdPlan(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  assertReady(ctx);
  const date = parsed.date ?? localDay(ctx.now ?? Date.now());
  assertDate(date);
  await requirePreflight(ctx, options);
  const result = options.execute
    ? await options.execute(['plan', '--date', date], coordinatorOptions(ctx, options))
    : runIngestProcess(ctx, ['plan', '--date', date]);
  assertPrivateLayout(ctx);
  const receipt = result.receipt ?? null;
  const data = {
    command: 'plan',
    offline: true,
    date,
    data: ctx.realData,
    stateRoot: ctx.dataRoot,
    curatedLock: ctx.curatedLock,
    publishes: null,
    runId: result.runId ?? receipt?.runId ?? null,
    state: receipt?.state ?? null,
    period: receipt?.period ?? null,
    next: cliCommand(['scan', '--date', date, '--confirm'], ctx),
  };
  const lines = [
    'plan\toffline',
    ...renderEffects(ctx).slice(0, 3),
    'publishes\tnone (offline plan)',
    `run\t${data.runId ?? '\u2014'}`,
    `state\t${data.state ?? '\u2014'}`,
    `period\t${data.period ?? '\u2014'}`,
    `next\t${data.next}`,
  ];
  const text = result.code === 0
    ? `${lines.join('\n')}\n`
    : `${lines.join('\n')}\n${result.text ?? ''}`;
  return { ...respond(parsed, data, result.code ?? 0, text), receipt, error: result.error };
}

async function cmdScan(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  assertReady(ctx);
  const date = parsed.date ?? localDay(ctx.now ?? Date.now());
  assertDate(date);
  const effects = renderEffects(ctx);
  if (!parsed.confirm) {
    const data = {
      command: 'scan',
      state: 'confirmation-required',
      date,
      data: ctx.realData,
      stateRoot: ctx.dataRoot,
      curatedLock: ctx.curatedLock,
      publishes: PUBLICATION.replaceAll('<data>', ctx.realData),
      next: cliCommand(['scan', '--date', date, '--confirm'], ctx),
    };
    const lines = [
      'scan\tnot-run',
      ...effects,
      'result\tconfirmation-required',
      `next\t${data.next}`,
      'note\tre-run with --confirm to accept the publication above',
    ];
    return respond(parsed, data, 2, `${lines.join('\n')}\n`);
  }

  await requirePreflight(ctx, options);
  const result = options.execute
    ? await options.execute(['run', '--date', date], coordinatorOptions(ctx, options))
    : runIngestProcess(ctx, ['run', '--date', date]);
  assertPrivateLayout(ctx);
  const receipt = result.receipt ?? null;
  const { rows, review } = readShortlist(ctx, result.runId ?? receipt?.runId);
  const outcome = classify(receipt, rows);
  const reason = busyReason(receipt)
    ?? receipt?.events?.find((event) => event.state === 'skipped')?.reason
    ?? null;
  let next;
  if (outcome === 'complete') next = cliCommand(['shortlist', '--run', result.runId], ctx);
  else if (outcome === 'empty') next = cliCommand(['schedule'], ctx);
  else if (outcome === 'busy') next = cliCommand(['scan', '--date', date, '--confirm'], ctx);
  else if (outcome === 'running') next = cliCommand(['status', '--run', result.runId], ctx);
  else if (outcome === 'partial' || outcome === 'failed') {
    next = cliCommand(['resume', '--run', result.runId], ctx);
  } else if (outcome === 'cached') {
    const completed = cachedRunId(receipt);
    next = completed
      ? cliCommand(['shortlist', '--run', completed], ctx)
      : cliCommand(['shortlist'], ctx);
  } else next = result.runId
    ? cliCommand(['status', '--run', result.runId], ctx)
    : cliCommand(['status'], ctx);
  const data = {
    command: 'scan',
    confirmed: true,
    date,
    data: ctx.realData,
    stateRoot: ctx.dataRoot,
    curatedLock: ctx.curatedLock,
    publishes: PUBLICATION.replaceAll('<data>', ctx.realData),
    runId: result.runId ?? receipt?.runId ?? null,
    state: receipt?.state ?? null,
    outcome,
    reason,
    shortlist: rows.length,
    review: review.length,
    next,
  };
  const lines = [
    'scan\tconfirmed',
    ...effects,
    `run\t${data.runId ?? '\u2014'}`,
    `state\t${data.state ?? '\u2014'}`,
    `result\t${outcome}`,
    ...(reason ? [`reason\t${reason}`] : []),
    `shortlist\t${rows.length}`,
    `review\t${review.length}`,
    `next\t${next}`,
    'note\tno application form was submitted and no lead was marked applied',
  ];
  const code = result.code && result.code !== 0
    ? result.code
    : (outcome === 'partial' || outcome === 'failed' || outcome === 'missing' ? 1 : 0);
  const text = result.text && result.code === 2
    ? `${lines.join('\n')}\n${result.text}`
    : `${lines.join('\n')}\n`;
  return {
    ...respond(parsed, data, code, text), receipt, runId: data.runId, error: result.error,
  };
}

async function cmdResume(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  assertReady(ctx);
  if (!RUN_ID_PATTERN.test(parsed.run)) fail('E_FLAG', 'run must be a coordinator run id', 2);
  await requirePreflight(ctx, options);
  const result = options.execute
    ? await options.execute(['resume', '--run', parsed.run], coordinatorOptions(ctx, options))
    : runIngestProcess(ctx, ['resume', '--run', parsed.run]);
  assertPrivateLayout(ctx);
  const receipt = result.receipt ?? null;
  const { rows, review } = readShortlist(ctx, result.runId ?? receipt?.runId);
  const outcome = classify(receipt, rows);
  let next;
  if (outcome === 'complete') next = cliCommand(['shortlist', '--run', result.runId], ctx);
  else if (outcome === 'empty') next = cliCommand(['schedule'], ctx);
  else if (outcome === 'partial' || outcome === 'failed') {
    next = cliCommand(['resume', '--run', result.runId ?? parsed.run], ctx);
  } else if (outcome === 'running') {
    next = cliCommand(['status', '--run', result.runId ?? parsed.run], ctx);
  } else next = cliCommand(['status', '--run', result.runId ?? parsed.run], ctx);
  const data = {
    command: 'resume',
    runId: result.runId ?? receipt?.runId ?? parsed.run,
    state: receipt?.state ?? null,
    outcome,
    shortlist: rows.length,
    review: review.length,
    next,
  };
  const lines = [
    `resume\t${parsed.run}`,
    ...renderEffects(ctx).slice(0, 3),
    `state\t${data.state ?? '\u2014'}`,
    `result\t${outcome}`,
    `shortlist\t${rows.length}`,
    `review\t${review.length}`,
    `next\t${next}`,
  ];
  const code = result.code && result.code !== 0
    ? result.code
    : (outcome === 'partial' || outcome === 'failed' || outcome === 'missing' ? 1 : 0);
  return { ...respond(parsed, data, code, `${lines.join('\n')}\n`), receipt, runId: data.runId };
}

async function cmdStatus(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  if (parsed.run && !RUN_ID_PATTERN.test(parsed.run)) {
    fail('E_FLAG', 'run must be a coordinator run id', 2);
  }
  const args = ['status'];
  if (parsed.run) args.push('--run', parsed.run);
  const result = options.execute
    ? await options.execute(args, coordinatorOptions(ctx, options))
    : runIngestProcess(ctx, args);
  assertPrivateLayout(ctx);
  const data = {
    command: 'status',
    readOnly: true,
    runId: result.runId ?? result.receipt?.runId ?? parsed.run ?? null,
    state: result.receipt?.state ?? null,
    env: {
      CAREER_OPS_ROOT: ctx.realData,
      CAREER_OPS_TRACKER: ctx.trackerPath,
    },
  };
  const text = result.text || [
    `run\t${data.runId ?? '\u2014'}`,
    `state\t${data.state ?? '\u2014'}`,
    '',
  ].join('\n');
  return { ...respond(parsed, data, result.code ?? 0, text), receipt: result.receipt ?? null };
}

function selectRun(ctx, requested) {
  const runs = listRuns(ctx);
  if (requested) {
    if (!RUN_ID_PATTERN.test(requested)) fail('E_FLAG', 'run must be a coordinator run id', 2);
    const found = runs.find((run) => run.id === requested);
    if (!found) fail('E_RUN', `no run ${requested} under ${ctx.dataRoot}`);
    return found;
  }
  const found = runs.find((run) =>
    run.receipt && fs.existsSync(path.join(run.dir, 'shortlist.jsonl')));
  if (!found) fail('E_RUN', `no published shortlist under ${ctx.dataRoot}`);
  return found;
}

function shortlistItems(ctx, run) {
  const { rows, review, missing } = readShortlist(ctx, run.id);
  if (missing) fail('E_SHORTLIST', `run ${run.id} has no readable shortlist.jsonl`);
  const items = rows.map((row, index) => {
    if (row === null || typeof row !== 'object' || Array.isArray(row)) {
      fail('E_SHORTLIST', `run ${run.id} shortlist row ${index + 1} is not an object`);
    }
    if (typeof row.job_hash !== 'string' || !SHA256_PATTERN.test(row.job_hash)) {
      fail('E_SHORTLIST', `run ${run.id} shortlist row ${index + 1} has no job hash`);
    }
    for (const key of ['company', 'title', 'url']) {
      if (typeof row[key] !== 'string' || row[key].trim() === '') {
        fail('E_SHORTLIST', `run ${run.id} shortlist row ${index + 1} has no ${key}`);
      }
    }
    return {
      jobHash: row.job_hash,
      company: row.company,
      title: row.title,
      url: row.url,
      reason: row.reason ?? null,
      trackerId: row.tracker_id ?? null,
    };
  });
  return { items, review };
}

function cmdShortlist(parsed, ctx) {
  assertPrivateLayout(ctx);
  const run = selectRun(ctx, parsed.run);
  if (!run.receipt) fail('E_RUN', `run ${run.id} has no readable receipt`);
  const { items, review } = shortlistItems(ctx, run);
  const outcome = items.length > 0 ? 'shortlisted' : 'empty';
  const next = items.length === 1
    ? cliCommand(['apply', '--run', run.id, '--job', items[0].jobHash], ctx)
    : (items.length > 0
      ? cliCommand(['apply', '--run', run.id, '--job', '<job_hash>'], ctx)
      : cliCommand(['schedule'], ctx));
  const data = {
    command: 'shortlist',
    runId: run.id,
    runState: run.receipt.state,
    period: run.receipt.period,
    outcome,
    items,
    review: review.length,
    next,
  };
  const lines = [
    `run\t${run.id}`,
    `state\t${run.receipt.state}`,
    `period\t${run.receipt.period}`,
    `result\t${outcome}`,
    `shortlist\t${items.length}`,
    ...items.map((item) =>
      `shortlist\t${item.jobHash}\t${oneLine(item.company)}\t${oneLine(item.title)}\t${item.url}`),
    `review\t${review.length}${review.length ? ' (held; not selectable)' : ''}`,
    `next\t${next}`,
  ];
  if (outcome === 'empty') {
    lines.push('note\tthe scan completed with no shortlisted postings; check review/schedule');
  }
  return respond(parsed, data, 0, `${lines.join('\n')}\n`);
}

function commandLine(command) {
  if (!command || typeof command !== 'object') return null;
  return [command.executable, command.script, ...(command.args ?? [])]
    .filter((part) => part !== undefined && part !== null && part !== '')
    .map(shellQuote)
    .join(' ');
}

function renderApply(parsed, handoff, ctx) {
  const next = handoff.next ?? null;
  const data = {
    command: 'apply',
    runId: handoff.runId,
    jobHash: handoff.jobHash,
    state: handoff.state,
    reason: handoff.reason ?? null,
    detail: handoff.detail ?? null,
    job: handoff.job ?? null,
    report: handoff.report ?? null,
    liveness: handoff.liveness ?? null,
    next,
    apply: handoff.apply ?? null,
    handoff: handoff.handoff ?? null,
    privateRoot: ctx.realData,
    trackerPath: ctx.trackerPath,
    env: {
      CAREER_OPS_ROOT: ctx.realData,
      CAREER_OPS_TRACKER: ctx.trackerPath,
    },
    submit: false,
    markApplied: false,
  };
  const lines = [
    `run\t${handoff.runId}`,
    `job\t${handoff.jobHash}\t${oneLine(handoff.job?.company)}\t${oneLine(handoff.job?.title)}`,
    `state\t${handoff.state}`,
    `reason\t${handoff.reason ?? '\u2014'}`,
    `detail\t${oneLine(handoff.detail) || '\u2014'}`,
    `report\t${handoff.report?.file ?? '\u2014'}`,
    `liveness\t${handoff.liveness?.state ?? '\u2014'}`,
    `private-root\t${ctx.realData}`,
    `private-tracker\t${ctx.trackerPath}`,
    `env\t${upstreamEnvText(ctx)}`,
  ];
  if (next) {
    lines.push(`next\t${next.action}`);
    if (next.action === 'apply') {
      lines.push(`via\t${next.via ?? handoff.apply?.kind ?? '\u2014'}`);
      if (next.url) lines.push(`url\t${next.url}`);
      if (handoff.apply?.kind === 'apply-ui' && next.selector) {
        // A bare /pipeline link may hit an unrelated running instance. Scope
        // the selector to this private root and always give the manual review
        // path that the verified report/posting already supports.
        const scope = upstreamEnvText(ctx);
        lines.push(`ui-root\t${ctx.realData}`);
        lines.push(`ui-tracker\t${ctx.trackerPath}`);
        lines.push(`ui-scope\t${scope}`);
        lines.push(`ui-selector\t${next.selector}`);
        lines.push('instruction\tUse ui-selector only in a Career Ops web UI started with '
          + `${scope}. The UI must resolve the same tracker ${ctx.trackerPath}. Do not open a bare `
          + '/pipeline link against another instance; otherwise review the verified report and '
          + 'posting manually.');
        lines.push('manual\tmanual-review');
        lines.push(`manual-url\t${next.url ?? handoff.job?.employerUrl ?? handoff.job?.url ?? '\u2014'}`);
        lines.push(`manual-report\t${handoff.report?.path ?? '\u2014'}`);
      }
      const command = commandLine(handoff.apply?.command);
      if (command) {
        // One copyable line: the private root and the exact tracker travel with
        // the prefill process instead of relying on ambient UI configuration.
        lines.push(`command\t${commandPrefix(ctx)} ${command}`);
        lines.push(`cwd\t${handoff.apply.command.cwd ?? ctx.realData}`);
        lines.push(`command-read-only\ttrue`);
        lines.push(`command-submit\tfalse`);
      }
      if (handoff.apply?.manual) {
        lines.push(`manual\t${handoff.apply.manual.action}`);
        lines.push(`manual-url\t${handoff.apply.manual.url}`);
        lines.push(`manual-report\t${handoff.apply.manual.reportPath}`);
        lines.push(`instruction\t${oneLine(handoff.apply.manual.instruction)}`);
      }
    } else if (next.action === 'evaluate') {
      const scope = upstreamEnvText(ctx);
      lines.push(`evaluate-env\t${scope}`);
      lines.push('evaluate-scope\tRun this request in the Career Ops session/worktree scoped with '
        + `${scope}; the evaluation and UI must write/read the same tracker ${ctx.trackerPath}. `
        + 'Do not evaluate in another instance.');
      lines.push(`request\t${next.request}`);
      if (next.url) lines.push(`url\t${next.url}`);
      lines.push('note\tevaluation is a separate explicit upstream step against the private root');
    } else if (next.action === 'confirm-employer') {
      if (next.url) lines.push(`url\t${next.url}`);
      if (next.reportPath) lines.push(`report\t${next.reportPath}`);
      lines.push(`instruction\t${oneLine(next.instruction)}`);
    } else {
      lines.push(`next-detail\t${JSON.stringify(next)}`);
    }
  } else {
    lines.push('next\t\u2014');
  }
  lines.push('submit\tfalse');
  lines.push('mark-applied\tfalse');
  const code = handoff.state === 'ready' || handoff.state === 'cancelled' ? 0 : 1;
  return respond(parsed, data, code, `${lines.join('\n')}\n`);
}

async function cmdApply(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  if (!parsed.run || !parsed.job) {
    fail('E_FLAG', 'apply requires --run ID and --job HASH', 2);
  }
  if (!RUN_ID_PATTERN.test(parsed.run)) fail('E_FLAG', 'run must be a coordinator run id', 2);
  if (!SHA256_PATTERN.test(parsed.job)) {
    fail('E_FLAG', 'job must be a lowercase SHA-256', 2);
  }
  // U3 and its upstream imports are loaded only after the private layout and
  // preflight have succeeded, so a missing/hostile checkout cannot run code
  // or read the source data root first.
  await requirePreflight(ctx, options);
  let handoff;
  if (options.prepareHandoff || options.handoffOptions) {
    // Test/embedding seam: the caller explicitly supplies the runner. The
    // dynamic import still happens after preflight.
    const prepare = options.prepareHandoff ?? await loadPrepareHandoff();
    handoff = await prepare(parsed.run, parsed.job, {
      ...(options.handoffOptions ?? {}),
      careerOpsRoot: ctx.realData,
      realData: ctx.realData,
      dataRoot: ctx.dataRoot,
      reportsRoot: ctx.reportsRoot,
      trackerPath: ctx.trackerPath,
      env: ctx.env,
    });
  } else {
    handoff = runHandoffProcess(ctx, parsed.run, parsed.job, options.childHandoffOptions);
  }
  if (handoff === null || typeof handoff !== 'object') {
    fail('E_HANDOFF', 'prepareHandoff returned no result');
  }
  assertPrivateLayout(ctx);
  return renderApply(parsed, handoff, ctx);
}

function cmdSchedule(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  const configPath = options.configPath ?? ctx.env.CAREER_OPS_INGEST_CONFIG ?? CONFIG_PATH;
  const config = readConfig(configPath);
  const schedule = config.schedule;
  const native = config.native;
  const data = {
    command: 'schedule',
    readOnly: true,
    config: configPath,
    timezone: config.timezone,
    timerEnabled: schedule.timerEnabled,
    curatedTimer: 'unchanged (4-hour curated timer)',
    budgets: schedule.wallBudgetMinutes,
    drainReserveMinutes: schedule.drainReserveMinutes,
    daily: native.groups.daily,
    weekly: native.groups.weekly,
    monthlyDirectories: native.groups.monthlyDirectories,
    monthlyFeeds: native.groups.monthlyFeeds,
    lookbackDays: native.lookbackDays,
    includeUndated: native.includeUndated,
    discovery: {
      concurrency: config.discovery.concurrency,
      perDomainConcurrency: config.discovery.perDomainConcurrency,
      domainStartSpacingMs: config.discovery.domainStartSpacingMs,
      weeklyRequestBudget: config.discovery.weeklyRequestBudget,
    },
    cadence: 'first scan on demand; later daily/weekly/monthly due periods; '
      + 'timer cutover is separate and not performed here',
  };
  const lines = [
    `timezone\t${data.timezone}`,
    `timer\tenabled=${data.timerEnabled} (no timer is installed or changed by this command)`,
    `curated-timer\t${data.curatedTimer}`,
    `daily\t${data.daily.join(', ')}`,
    `weekly\t${data.weekly.join(', ')}`,
    `monthly-directories\t${data.monthlyDirectories.join(', ')}`,
    `monthly-feeds\t${data.monthlyFeeds.join(', ')}`,
    `lookback\t${JSON.stringify(data.lookbackDays)} days; undated=${data.includeUndated}`,
    `budgets\tdaily=${data.budgets.daily}m weekly=${data.budgets.weekly}m monthly=${data.budgets.monthly}m`
      + ` drain=${data.drainReserveMinutes}m`,
    `discovery\t${data.discovery.concurrency} workers, `
      + `${data.discovery.perDomainConcurrency}/domain, ${data.discovery.domainStartSpacingMs}ms spacing, `
      + `${data.discovery.weeklyRequestBudget} requests/week`,
    `cadence\t${data.cadence}`,
  ];
  return respond(parsed, data, 0, `${lines.join('\n')}\n`);
}

async function preflight(ctx, options) {
  const check = options.checkWorkspace ?? checkWorkspace;
  const report = await check({
    ...(options.doctorOptions ?? {}),
    root: ctx.root,
    upstreamRoot: ctx.upstreamRoot,
    dataRoot: ctx.realData,
    ingestRoot: ctx.dataRoot,
    universePath: path.join(ctx.dataRoot, 'input', 'universe.tsv'),
    curatedLock: ctx.curatedLock,
    env: ctx.env,
  });
  return report;
}

function blockedAction(report) {
  const item = report?.checks?.find((check) => check.severity === 'error');
  return {
    kind: 'preflight',
    command: report?.next ?? item?.nextAction ?? null,
    reason: item ? `${item.id}: ${item.message}` : 'workspace preflight is blocked',
    report,
  };
}

async function computeNext(ctx, options) {
  const state = setupState(ctx);
  if (!state.ready) {
    return {
      kind: 'setup',
      command: cliCommand(['setup'], ctx),
      reason: `private workspace not initialized (${state.missing.join(', ')})`,
    };
  }
  const runs = listRuns(ctx).filter((run) => run.receipt);
  const collections = runs.filter((run) => run.receipt.mode === 'run' || run.receipt.mode === 'resume');
  const latest = collections[0] ?? null;
  if (latest) {
    const { rows } = readShortlist(ctx, latest.id);
    const outcome = classify(latest.receipt, rows);
    if (outcome === 'missing') {
      return {
        kind: 'repair',
        command: cliCommand(['status', '--run', latest.id], ctx),
        reason: 'latest scan has no readable receipt; inspect it before another scan',
      };
    }
    if (outcome === 'partial' || outcome === 'failed') {
      return {
        kind: outcome,
        command: cliCommand(['resume', '--run', latest.id], ctx),
        reason: `latest scan is ${outcome}; resume the unfinished units`,
      };
    }
    if (outcome === 'running') {
      return {
        kind: 'busy',
        command: cliCommand(['status', '--run', latest.id], ctx),
        reason: 'latest scan is still running',
      };
    }
    if (outcome === 'busy') {
      return {
        kind: 'busy',
        command: cliCommand(['scan', '--date', runDate(latest) ?? localDay(ctx.now ?? Date.now()),
          '--confirm'], ctx),
        reason: `latest scan was busy (${busyReason(latest.receipt) ?? 'another process holds a lock'})`,
      };
    }
    if (outcome === 'complete' || outcome === 'empty') {
      if (rows.length === 1) {
        return {
          kind: 'apply',
          command: cliCommand(['apply', '--run', latest.id, '--job', rows[0].job_hash], ctx),
          reason: 'one shortlisted posting is ready for the U3 application handoff',
        };
      }
      if (rows.length > 1) {
        return {
          kind: 'shortlist',
          command: cliCommand(['shortlist', '--run', latest.id], ctx),
          reason: `${rows.length} shortlisted postings need a selection`,
        };
      }
      return {
        kind: 'empty',
        command: cliCommand(['schedule'], ctx),
        reason: 'latest scan completed with no shortlisted postings',
      };
    }
    if (outcome === 'cached' || outcome === 'skipped') {
      const completed = cachedRunId(latest.receipt);
      const prior = completed
        ? collections.find((run) => run.id === completed)
        : collections.find((run) => run.id !== latest.id && run.receipt.state === 'complete');
      if (prior) {
        const priorRows = readShortlist(ctx, prior.id).rows;
        if (priorRows.length === 1) {
          return {
            kind: 'apply',
            command: cliCommand(['apply', '--run', prior.id, '--job', priorRows[0].job_hash], ctx),
            reason: 'the current period is already complete; one posting is ready',
          };
        }
        if (priorRows.length > 1) {
          return {
            kind: 'shortlist',
            command: cliCommand(['shortlist', '--run', prior.id], ctx),
            reason: 'the current period is already complete; choose a prior posting',
          };
        }
      }
    }
  }

  const plans = runs.filter((run) => run.receipt.mode === 'plan' && run.receipt.state === 'complete');
  const gate = await preflight(ctx, options);
  if (gate.status === 'blocked') return blockedAction(gate);
  if (plans.length > 0) {
    const date = runDate(plans[0]) ?? localDay(ctx.now ?? Date.now());
    return {
      kind: 'scan',
      command: cliCommand(['scan', '--date', date, '--confirm'], ctx),
      reason: 'an offline plan exists; review it and explicitly confirm the scan',
      report: gate,
    };
  }
  const date = localDay(ctx.now ?? Date.now());
  return {
    kind: 'plan',
    command: cliCommand(['plan', '--date', date], ctx),
    reason: 'no scan has run yet; start with the offline plan',
    report: gate,
  };
}

async function cmdNext(parsed, ctx, options) {
  assertPrivateLayout(ctx);
  const action = await computeNext(ctx, options);
  const data = {
    command: 'next',
    kind: action.kind,
    next: action.command,
    reason: action.reason,
    workspace: ctx.workspace,
    data: ctx.realData,
    stateRoot: ctx.dataRoot,
    preflight: action.report?.status ?? null,
    warnings: action.report?.counts?.warn ?? null,
  };
  const lines = [
    `workspace\t${ctx.workspace}`,
    `data\t${ctx.realData}`,
    `next\t${action.command ?? '\u2014'}`,
    `kind\t${action.kind}`,
    `reason\t${oneLine(action.reason)}`,
  ];
  if (action.report?.status) lines.push(`preflight\t${action.report.status}`);
  return respond(parsed, data, 0, `${lines.join('\n')}\n`);
}

/**
 * Execute one guided invocation. The CLI calls this with no options; tests use
 * the injection seam documented at the top of the file.
 */
export async function runCareer(argv = [], options = {}) {
  if (process.env.CAREER_OPS_CAREER_HANDOFF) {
    return internalHandoff(process.env.CAREER_OPS_CAREER_HANDOFF);
  }
  let parsed = null;
  try {
    parsed = parseArgv(argv);
    if (parsed.help) return { code: 0, data: null, text: usage() };
    const ctx = contextWithNow(parsed, options);
    switch (parsed.command) {
      case 'setup':
        return await cmdSetup(parsed, ctx);
      case 'plan':
        return await cmdPlan(parsed, ctx, options);
      case 'scan':
        return await cmdScan(parsed, ctx, options);
      case 'shortlist':
        return cmdShortlist(parsed, ctx);
      case 'apply':
        return await cmdApply(parsed, ctx, options);
      case 'resume':
        return await cmdResume(parsed, ctx, options);
      case 'status':
        return await cmdStatus(parsed, ctx, options);
      case 'schedule':
        return cmdSchedule(parsed, ctx, options);
      case null:
        return await cmdNext(parsed, ctx, options);
      default:
        fail('E_FLAG', `unknown command ${parsed.command}`, 2);
    }
  } catch (error) {
    const exit = error instanceof CareerError ? error.exit
      : (error?.code === 'E_FLAG' || error?.code === 'E_SCHEMA' ? 2 : 1);
    const data = {
      command: parsed?.command ?? 'next',
      error: error?.code ?? null,
      message: error?.message ?? String(error),
    };
    return {
      code: exit,
      error,
      data,
      text: parsed?.json ? `${JSON.stringify(data, null, 2)}\n` : `${error?.message ?? error}\n`,
    };
  }
}

async function main() {
  const result = await runCareer(process.argv.slice(2));
  if (result.text) process.stdout.write(result.text);
  process.exitCode = result.code;
}

if (process.argv[1] && path.resolve(process.argv[1]) === SELF) {
  main();
}
