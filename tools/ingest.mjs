#!/usr/bin/env node
/**
 * tools/ingest.mjs — one offline-safe ingestion coordinator.
 *
 * This is the Wave C wiring layer. It imports the reviewed stage modules and
 * composes them; it never reimplements discovery, assignment, collection,
 * filtering, identity, judgement, shortlist or publication.
 *
 * Coordinator commands:
 *   plan    --date YYYY-MM-DD     offline preview
 *   run     --date YYYY-MM-DD     discover .. publish
 *   resume  --run ID              unfinished compatible units only
 *   replay  --run ID              offline, zero requests, no publication
 *   judge   --run ID --local      explicit local judgement lane
 *   publish --run ID              explicit publication lane
 *   status  [--run ID] [--json]   read-only
 *
 * State lives only under D = <real data>/ingest-v1 (default
 * career-ops/data/ingest-v1). Tests use private roots; nothing here installs a
 * launcher, touches the timer or rewrites live ledger bytes outside the
 * publication lane.
 *
 * COLLECTION PROTOCOL
 *   Network-active collection runs in a supervised child through A3
 *   `runGroup()`, so the child inherits the ATS, curated and group-fence
 *   descriptors. The parent writes a private worker scenario under D and
 *   launches this same file in worker mode (selected by
 *   CAREER_OPS_INGEST_WORKER, never by a CLI flag). The worker calls the
 *   reviewed collectors and writes immutable per-unit results; the parent
 *   validates them and persists events through A2.
 *
 * PROCESS/LEASE OWNERSHIP
 *   `run`/`resume` hold the ATS lease then the curated lease for the whole
 *   collection and publication phase. B14 `publish()` is given a no-op
 *   coordinator lock in that case, so its upstream pipeline/history locks are
 *   the only nested locks and the same curated file is never flocked twice.
 *   A standalone `publish --run` acquires ATS then curated around B14.
 *
 * OFFLINE DEFAULTS
 *   `plan` never makes a request. `replay` verifies pinned digests and never
 *   makes a request. `judge` is local-only; with no pinned/attesting model it
 *   holds. `run`/`resume` are the only network-active commands.
 */

import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

import { DATE_PATTERN, RUN_ID_PATTERN, parseCli, readConfig, validate } from './ingest/contracts.mjs';
import { digest, event as storeEvent, get as storeGet } from './ingest/store.mjs';
import {
  E_BUSY_ATS, E_BUSY_CURATED, E_ORPHAN,
  inspectLeases, runGroup, withLease,
} from './ingest/lease.mjs';
import { discover } from './ingest/discover.mjs';
import { readJobseekEvidence, resolveBoards, writeResolved } from '../coverage/discovery/merge-sources.mjs';
import { DIRECTORY_SOURCE_NAMES, loadDirectories } from './ingest/directories.mjs';
import { assign, boardCheckpointKey, boardIdentityOf, boardWindowHash } from './ingest/assign.mjs';
import { project as projectManifest, verifyProjection } from './ingest/guard.mjs';
import { collectNative } from './ingest/native.mjs';
import { collectExtra } from './ingest/extra.mjs';
import { GAP_QUERIES, GAP_SOURCE, collectQuery } from '../coverage/freehire-gap.mjs';
import {
  hostKeyFor, loadPortalsConfig, selectCandidates,
} from '../coverage/extra-ats/fetch-extra.mjs';
import { filterJob } from './ingest/filter.mjs';
import { identify } from './ingest/identity.mjs';
import { readIndex } from './ingest/index.mjs';
import { createAccount, judge } from './ingest/judge.mjs';
import { bindingKey, renderTsv, shortlist as buildShortlist } from './ingest/shortlist.mjs';
import { publish } from './ingest/publish.mjs';
import { status as readStatus, render as renderStatus } from './ingest/status.mjs';

const SELF = fileURLToPath(import.meta.url);
const SELF_DIR = path.dirname(SELF);
const WORKSPACE = path.resolve(SELF_DIR, '..');
const CONFIG_PATH = path.join(SELF_DIR, 'ingest', 'config.json');
const PRELOAD = path.join(SELF_DIR, 'ingest', 'native-preload.mjs');
const RUN_ROOT = path.resolve(WORKSPACE, 'career-ops');
const DEFAULT_REAL_DATA = path.join(RUN_ROOT, 'data');
const DEFAULT_D = path.join(DEFAULT_REAL_DATA, 'ingest-v1');
const DEFAULT_CURATED_LOCK = path.join(RUN_ROOT, '.scan.lock');

const RECOGNIZE_SHA = '9683135c6a67ab416118f52ded17e280980948ce474fe506db1cc6bedb9daf6b';
const CHECKPOINTS_FILE = 'checkpoints.json';
const RUN_CHECKPOINTS_FILE = 'incremental-checkpoints.json';
const SHA256_RE = /^[0-9a-f]{64}$/;

class IngestError extends Error {
  constructor(code, message, exit = 1) {
    super(`${code}: ${message}`);
    this.name = 'IngestError';
    this.code = code;
    this.exit = exit;
  }
}
const fail = (code, message) => new IngestError(code, message);

/* ------------------------------------------------------------------ */
/* Filesystem helpers                                                  */
/* ------------------------------------------------------------------ */

function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

function readTextOrNull(file) {
  try {
    return fs.readFileSync(file, 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
}

function atomicWrite(file, text) {
  ensureDir(path.dirname(file));
  const temp = `${file}.${process.pid}.${Date.now()}.tmp`;
  const fd = fs.openSync(temp, 'w', 0o600);
  try {
    fs.writeFileSync(fd, text, 'utf8');
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(temp, file);
  try {
    const dirFd = fs.openSync(path.dirname(file), 'r');
    try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  } catch { /* directory fsync is best effort on exotic filesystems */ }
}

function writeJson(file, value) {
  atomicWrite(file, `${JSON.stringify(value)}\n`);
}

function readJson(file) {
  const text = readTextOrNull(file);
  if (text === null) return null;
  try {
    return JSON.parse(text);
  } catch (cause) {
    throw Object.assign(fail('E_SCHEMA', `${file} is not valid JSON`), { cause });
  }
}

function writeJsonl(file, rows) {
  atomicWrite(file, rows.map((row) => JSON.stringify(row)).join('\n') + (rows.length ? '\n' : ''));
}

function readJsonl(file) {
  const text = readTextOrNull(file);
  if (text === null) return [];
  const rows = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    try {
      rows.push(JSON.parse(line));
    } catch (cause) {
      throw Object.assign(fail('E_SCHEMA', `${file} has a malformed JSONL line`), { cause });
    }
  }
  return rows;
}

function sha256(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

/**
 * Behaviorally effective config hash. The additive `native.incremental` block
 * is ignored when the feature is disabled/absent, so a legacy run created with
 * the old default bytes remains resumable after upgrading to the new disabled
 * default. When enabled, ignored provider source names are normalized away
 * because runtime capability is still none-proven.
 */
function configHash(config) {
  const normalized = structuredClone(config);
  const native = normalized?.native;
  if (native && Object.hasOwn(native, 'incremental')) {
    if (native.incremental?.enabled !== true) delete native.incremental;
    else native.incremental.sources = [];
  }
  return digest(normalized);
}

function utf8Compare(a, b) {
  return Buffer.compare(Buffer.from(String(a), 'utf8'), Buffer.from(String(b), 'utf8'));
}

function clockMs(value) {
  if (Number.isFinite(value)) return value;
  const ms = Date.parse(String(value ?? ''));
  return Number.isFinite(ms) ? ms : Date.now();
}

function sameResolvedPath(a, b) {
  try {
    return fs.realpathSync(a) === fs.realpathSync(b);
  } catch {
    return path.resolve(a) === path.resolve(b);
  }
}

/* ------------------------------------------------------------------ */
/* Incremental checkpoints                                             */
/* ------------------------------------------------------------------ */

function validCheckpoint(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  if (typeof value.source !== 'string' || typeof value.board !== 'string') return false;
  if (typeof value.boardHash !== 'string' || !SHA256_RE.test(value.boardHash)) return false;
  if (typeof value.at !== 'string' || !Number.isFinite(Date.parse(value.at))) return false;
  return Number.isInteger(value.windowDays) && value.windowDays >= 1;
}

function sortedBoards(boards) {
  return Object.fromEntries(Object.keys(boards).sort(utf8Compare)
    .map((key) => [key, boards[key]]));
}

/** Durable per-board checkpoints; malformed rows are ignored (baseline). */
function readCheckpoints(dataRoot) {
  const raw = readJson(path.join(dataRoot, CHECKPOINTS_FILE));
  if (!raw || raw.v !== 1 || raw.boards === null || typeof raw.boards !== 'object') return {};
  const out = {};
  for (const [key, value] of Object.entries(raw.boards)) {
    if (validCheckpoint(value)) out[key] = value;
  }
  return out;
}

function writeCheckpoints(dataRoot, boards) {
  writeJson(path.join(dataRoot, CHECKPOINTS_FILE), {
    v: 1,
    updatedAt: new Date().toISOString(),
    boards: sortedBoards(boards),
  });
}

function checkpointPin(windowStart, checkpoints) {
  return digest({ v: 1, windowStart, checkpoints: sortedBoards(checkpoints) });
}

function unitHash(unit) {
  return sha256(unit.id).slice(0, 16);
}

function jobsArtifactPath(runDir, unit, jobsHash) {
  return path.join(runDir, 'jobs', `${unitHash(unit)}.${jobsHash}.json`);
}

/**
 * Store a unit's jobs before its terminal event. The path is content-addressed,
 * so a retry after a jobs-before-event crash cannot overwrite different bytes;
 * an existing file is verified instead. A mismatched immutable artifact fails
 * explicitly rather than being replaced.
 */
function writeJobsArtifact(runDir, unit, jobs) {
  const jobsHash = digest(jobs);
  const file = jobsArtifactPath(runDir, unit, jobsHash);
  if (fs.existsSync(file)) {
    const existing = readJson(file);
    if (digest(existing) !== jobsHash) {
      throw fail('E_CORRUPT', `jobs artifact collision at ${file}`);
    }
    return jobsHash;
  }
  writeJson(file, jobs);
  const written = readJson(file);
  if (!Array.isArray(written) || digest(written) !== jobsHash) {
    throw fail('E_CORRUPT', `jobs artifact failed verification at ${file}`);
  }
  return jobsHash;
}

function linkedJobs(runDir, unit, event) {
  if (!event || typeof event.jobsHash !== 'string' || !SHA256_RE.test(event.jobsHash)) return null;
  let jobs;
  try {
    jobs = readJson(jobsArtifactPath(runDir, unit, event.jobsHash));
  } catch {
    return null;
  }
  if (!Array.isArray(jobs) || digest(jobs) !== event.jobsHash) return null;
  if (!Number.isInteger(event.candidates) || jobs.length !== event.candidates) return null;
  return jobs;
}

function nativeBoardCoverage(event, unit) {
  if (unit.kind !== 'native') return true;
  return Number.isInteger(event.boards) && event.boards === unit.entries.length;
}

function terminalCoverageIssue(unit, event, jobs) {
  if (event.state !== 'complete') return null;
  if (!nativeBoardCoverage(event, unit)) return 'board-count';
  if (!Number.isInteger(event.candidates) || event.candidates !== jobs.length) {
    return 'candidate-count';
  }
  return null;
}

function unitCompleteProof(runDir, unit, event, strict) {
  if (!event) return false;
  if (!strict) return event.state === 'complete' || event.state === 'cached';
  if (unit.kind === 'directory') return event.state === 'complete' || event.state === 'cached';
  if (event.state !== 'complete') return false;
  if (!nativeBoardCoverage(event, unit)) return false;
  return linkedJobs(runDir, unit, event) !== null;
}

function legacySingleJobs(runDir, unit) {
  let jobs;
  try {
    jobs = readJson(path.join(runDir, 'jobs', `${unitHash(unit)}.json`));
  } catch {
    return [];
  }
  return Array.isArray(jobs) ? jobs : [];
}

function unitJobsForPublish(runDir, unit, event, strict) {
  if (!event) return [];
  if (typeof event.jobsHash === 'string' && SHA256_RE.test(event.jobsHash)) {
    if (event.state === 'complete' && !nativeBoardCoverage(event, unit)) return [];
    const jobs = linkedJobs(runDir, unit, event);
    return Array.isArray(jobs) ? jobs : [];
  }
  if (strict) return [];
  // Legacy storage: only the latest event's single per-unit file is used.
  if (event.state !== 'complete' && event.state !== 'partial') return [];
  if (event.state === 'complete' && !nativeBoardCoverage(event, unit)) return [];
  return legacySingleJobs(runDir, unit);
}

/**
 * Advance a board's checkpoint only after durable proof of full visited board
 * coverage: a `complete` event with exact board and candidate counts plus the
 * durable job artifact written for that unit. Partial/failed/stopped units,
 * missing counts and count mismatches never advance. Boards whose required
 * range could not be safely reconciled are also skipped.
 */
function updateCheckpoints({
  dataRoot, runDir, units, windowPlan, windowStart, runId, date,
}) {
  if (typeof windowStart !== 'string' || !Number.isFinite(Date.parse(windowStart))) return false;
  const latest = latestUnitEvents(runDir);
  const boards = readCheckpoints(dataRoot);
  const unsafe = new Set();
  for (const window of Array.isArray(windowPlan?.windows) ? windowPlan.windows : []) {
    if (window.advance === false) unsafe.add(`${window.source}\u0000${window.board}`);
  }
  let changed = false;
  for (const unit of Array.isArray(units) ? units : []) {
    if (unit?.kind !== 'native' || !Array.isArray(unit.entries)) continue;
    const event = latest.get(unit.id);
    if (!unitCompleteProof(runDir, unit, event, true)) continue;
    const cadence = String(unit.id).split(':')[1] ?? null;
    for (const entry of unit.entries) {
      const identity = boardIdentityOf(unit.source, entry);
      const key = boardCheckpointKey(unit.source, entry);
      if (unsafe.has(`${unit.source}\u0000${identity}`)) continue;
      const prior = boards[key];
      if (prior && Date.parse(prior.at) > Date.parse(windowStart)) continue;
      if (prior && prior.at === windowStart && prior.windowDays === unit.windowDays) continue;
      boards[key] = {
        source: unit.source,
        board: identity,
        boardHash: boardWindowHash(unit.source, entry),
        at: windowStart,
        day: date,
        windowDays: unit.windowDays,
        cadence,
        unitId: unit.id,
        runId,
      };
      changed = true;
    }
  }
  if (changed) writeCheckpoints(dataRoot, boards);
  return changed;
}

function latestRunBefore(dataRoot, id) {
  const runsDir = path.join(dataRoot, 'runs');
  let names;
  try {
    names = fs.readdirSync(runsDir);
  } catch {
    return null;
  }
  const candidates = names.filter((name) => RUN_ID_PATTERN.test(name) && name < id)
    .sort(utf8Compare).reverse();
  for (const name of candidates) {
    const dir = path.join(runsDir, name);
    const meta = readJson(path.join(dir, 'run.json'));
    if (!meta || meta.mode === 'plan') continue;
    const receipt = readJson(receiptPath(dir));
    if (!receipt || (receipt.state !== 'complete' && receipt.state !== 'partial')) continue;
    return { id: name, dir, meta, receipt };
  }
  return null;
}

function nativeSourceSet(config) {
  const groups = config.native.groups;
  return new Set([
    ...groups.daily, ...groups.weekly, ...groups.monthlyDirectories, ...groups.monthlyFeeds,
  ]);
}

function requestsFor(events, source) {
  const rows = (Array.isArray(events) ? events : []).filter((event) => event.source === source);
  if (rows.length === 0) return null;
  if (!rows.every((event) => Number.isInteger(event.requests))) return null;
  return rows.reduce((total, event) => total + event.requests, 0);
}

function windowSpan(units, source) {
  const values = (Array.isArray(units) ? units : [])
    .filter((unit) => unit.source === source && (unit.kind === 'native' || unit.kind === 'feed'))
    .map((unit) => unit.windowDays)
    .filter((value) => Number.isInteger(value));
  if (values.length === 0) return null;
  return { min: Math.min(...values), max: Math.max(...values) };
}

function sinceSpan(events, source) {
  const values = (Array.isArray(events) ? events : [])
    .filter((event) => event.source === source)
    .map((event) => event.sinceDays)
    .filter((value) => Number.isInteger(value));
  if (values.length === 0) return null;
  return { min: Math.min(...values), max: Math.max(...values) };
}

/**
 * Report transport attempts actually observed per source for this run and the
 * previous run. A narrower `--since` window is a coverage window, not by itself
 * a request-reduction claim: providers that still enumerate every board may
 * report no delta.
 */
function incrementalReport({
  dataRoot, runDir, units, incremental, date, nativeSources,
}) {
  const previousId = incremental?.previousRunId ?? null;
  let previous = null;
  if (previousId) {
    const dir = path.join(dataRoot, 'runs', previousId);
    const receipt = readJson(receiptPath(dir));
    const meta = readJson(path.join(dir, 'run.json'));
    if (receipt && meta) {
      previous = {
        id: previousId, meta,
        events: receipt.events ?? [],
        units: readJsonl(path.join(dir, 'units.jsonl')),
      };
    }
  }
  const currentEvents = latestEvents(runDir);
  const sources = new Set([
    ...(Array.isArray(units) ? units
      .filter((unit) => unit.kind === 'native' || unit.kind === 'feed')
      .map((unit) => unit.source) : []),
    ...currentEvents.map((event) => event.source),
  ]);
  const native = nativeSources instanceof Set ? nativeSources : new Set();
  const rows = {};
  for (const source of [...sources].sort(utf8Compare)) {
    if (!native.has(source)) continue;
    const requests = requestsFor(currentEvents, source);
    const previousRequests = previous ? requestsFor(previous.events, source) : null;
    rows[source] = {
      windowDays: windowSpan(units, source),
      collectionSinceDays: sinceSpan(currentEvents, source),
      previousWindowDays: previous ? windowSpan(previous.units, source) : null,
      requests,
      previousRequests,
      requestsDelta: requests !== null && previousRequests !== null
        ? requests - previousRequests : null,
    };
  }
  const uncovered = (Array.isArray(incremental?.windows) ? incremental.windows : [])
    .filter((window) => window.advance === false)
    .map((window) => ({
      source: window.source,
      board: window.board,
      scope: window.scope,
      requiredDays: window.requiredDays ?? null,
      windowDays: window.windowDays ?? null,
      uncoveredDays: window.uncoveredDays ?? null,
      uncoveredFrom: window.uncoveredFrom ?? null,
      uncoveredTo: window.uncoveredTo ?? null,
      reason: window.reason,
    }));
  return {
    v: 1,
    enabled: true,
    overlapHours: incremental?.overlapHours ?? null,
    windowStart: incremental?.windowStart ?? null,
    providerCapability: incremental?.providerCapability ?? 'none-proven',
    ignoredSources: incremental?.ignoredSources ?? [],
    date,
    previousRunId: previous?.id ?? null,
    previousDate: previous?.meta?.date ?? null,
    note: 'no provider date seam is proven at runtime: configured narrower sources are ignored and normal scanner enumeration is used. This does not claim exhaustive pages/current listings, and requests are measured events with no request-savings claim.',
    uncovered,
    sources: rows,
  };
}

/* ------------------------------------------------------------------ */
/* Invocation environment                                              */
/* ------------------------------------------------------------------ */

function envPaths(env = process.env) {
  const realData = path.resolve(env.CAREER_OPS_INGEST_DATA || DEFAULT_REAL_DATA);
  const dataRoot = path.resolve(env.CAREER_OPS_INGEST_ROOT || path.join(realData, 'ingest-v1'));
  const curatedLock = path.resolve(env.CAREER_OPS_CURATED_LOCK || DEFAULT_CURATED_LOCK);
  const legacyRoots = env.CAREER_OPS_LEGACY_ROOTS
    ? env.CAREER_OPS_LEGACY_ROOTS.split(path.delimiter).filter(Boolean).map((item) => path.resolve(item))
    : [RUN_ROOT];
  return { realData, dataRoot, curatedLock, legacyRoots, checkout: RUN_ROOT };
}

function runId(now = Date.now()) {
  const stamp = new Date(now).toISOString()
    .replace(/[-:]/g, '')
    .replace(/\.(\d{3})Z$/, '$1Z');
  return `${stamp}-${randomBytes(4).toString('hex')}`;
}

function localDay(now = Date.now(), timeZone = 'America/Los_Angeles') {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone, year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(new Date(now));
  const value = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return `${value.year}-${value.month}-${value.day}`;
}

function dayMs(date) {
  return Date.parse(`${date}T12:00:00.000Z`);
}

function weekStart(date) {
  const ms = Date.parse(`${date}T00:00:00Z`);
  const weekday = new Date(ms).getUTCDay();
  return new Date(ms - weekday * 86_400_000).toISOString().slice(0, 10);
}

function periodFor(units, date) {
  if (units.some((unit) => unit.kind === 'directory'
    || String(unit.id).includes(':monthly:'))) return `${date.slice(0, 7)}/monthly`;
  if (units.some((unit) => String(unit.id).includes(':weekly:'))) {
    return `${weekStart(date)}/weekly`;
  }
  return `${date}/daily`;
}

/* ------------------------------------------------------------------ */
/* Inputs                                                              */
/* ------------------------------------------------------------------ */

function parseTsv(text) {
  const lines = text.split(/\r?\n/).filter((line) => line.trim() !== '');
  if (lines.length === 0) return [];
  const header = lines.shift().split('\t').map((cell) => cell.trim().toLowerCase());
  return lines.map((line) => {
    const cells = line.split('\t');
    const row = {};
    header.forEach((name, index) => { row[name] = (cells[index] ?? '').trim(); });
    return row;
  });
}

function readUniverse(file) {
  const text = readTextOrNull(file);
  if (text === null) {
    throw fail('E_INPUT', `universe input is missing: ${file}`, 2);
  }
  const rows = parseTsv(text);
  const universe = [];
  const seen = new Set();
  for (const row of rows) {
    const company = String(row.company ?? row.name ?? '').trim();
    if (!company || seen.has(company.toLowerCase())) continue;
    seen.add(company.toLowerCase());
    const entry = { company };
    for (const key of ['website', 'domain', 'careers_url', 'url']) {
      const value = String(row[key] ?? '').trim();
      if (value) entry[key] = value;
    }
    universe.push(entry);
  }
  if (universe.length === 0) throw fail('E_INPUT', `universe has no rows: ${file}`, 2);
  return universe;
}

function readJobseekInputs(dataRoot, universe) {
  const companiesPath = path.join(dataRoot, 'input', 'jobseek-companies.csv');
  const boardsPath = path.join(dataRoot, 'input', 'jobseek-boards.csv');
  if (!fs.existsSync(companiesPath) && !fs.existsSync(boardsPath)) {
    return { evidence: [], paths: null, digest: digest([]) };
  }
  if (!fs.existsSync(companiesPath) || !fs.existsSync(boardsPath)) {
    throw fail('E_INPUT', 'jobseek companies.csv and boards.csv must be provided together', 2);
  }
  const evidence = readJobseekEvidence({ companiesPath, boardsPath, universe });
  for (const item of evidence) validate('Evidence', item);
  return {
    evidence,
    paths: { companiesPath, boardsPath },
    digest: digest({
      companies: readTextOrNull(companiesPath),
      boards: readTextOrNull(boardsPath),
    }),
  };
}

function discoveryPaths(dataRoot) {
  const dir = path.join(dataRoot, 'cache', 'discovery');
  return {
    freehireCache: path.join(dir, 'freehire.jsonl'),
    linkFollowCache: path.join(dir, 'link-follow.jsonl'),
    resolveCache: path.join(dir, 'resolve-cache.jsonl'),
    redetectCache: path.join(dir, 'redetect-cache.jsonl'),
    domainCache: path.join(dir, 'domains-cache.jsonl'),
    domains: path.join(dir, 'domains.tsv'),
    careers: path.join(dir, 'careers.tsv'),
    boards: path.join(dir, 'boards.tsv'),
    recognized: path.join(dir, 'recognized.tsv'),
    report: path.join(dir, 'report.json'),
  };
}

function resolveRecognizer(options, env) {
  if (options.recognizer) return options.recognizer;
  const command = env.CAREER_OPS_RECOGNIZE_CLI;
  if (!command) return null;
  return {
    command: path.resolve(command),
    sha256: env.CAREER_OPS_RECOGNIZE_SHA256 || RECOGNIZE_SHA,
  };
}

function discoveryCtx(options, paths, jobseek, recognizer, now, plan = false) {
  const stages = plan
    ? { enrich: false, freehire: false, linkFollow: false, probe: false, redetect: false, recognize: false }
    : { ...(options.discoveryStages ?? {}) };
  if (!plan && recognizer && options.discoveryStages?.recognize === undefined) {
    stages.recognize = true;
  }
  if (!recognizer) stages.recognize = false;
  return {
    fetchImpl: plan ? null : (options.fetchImpl ?? globalThis.fetch),
    paths,
    now,
    jobseekEvidence: jobseek.evidence,
    recognizer: recognizer ?? undefined,
    stages,
    report: null,
    discovery: options.discovery,
  };
}

/* ------------------------------------------------------------------ */
/* Receipts, events and run metadata                                   */
/* ------------------------------------------------------------------ */

function receiptPath(runDir) {
  return path.join(runDir, 'receipt.json');
}

function writeReceipt(runDir, receipt) {
  validate('Receipt', receipt);
  writeJson(receiptPath(runDir), receipt);
  return receipt;
}

function initialReceipt({ id, date, mode, configHash, period = `${date}/daily` }) {
  const startedAt = new Date().toISOString();
  return {
    v: 1, runId: id, period, mode, startedAt, endedAt: null,
    state: 'running', configHash, manifestHash: null, events: [], supersedes: null,
  };
}

function eventKeys(runDir) {
  const dir = path.join(runDir, 'events');
  let names;
  try {
    names = fs.readdirSync(dir);
  } catch (error) {
    if (error.code === 'ENOENT') return [];
    throw error;
  }
  return names.filter((name) => name.endsWith('.json'))
    .map((name) => name.slice(0, -5))
    .sort(utf8Compare);
}

function latestEvents(runDir) {
  const byUnit = new Map();
  for (const key of eventKeys(runDir)) {
    const value = storeGet(runDir, 'events', key);
    if (!value) continue;
    const unitHash = key.split('.')[0];
    const attempt = Number(key.split('.').pop()) || 0;
    const prior = byUnit.get(unitHash);
    if (!prior || attempt > prior.attempt) byUnit.set(unitHash, { attempt, event: value });
  }
  return [...byUnit.values()].map((item) => item.event);
}

function eventState(events) {
  if (events.length === 0) return 'complete';
  const failed = events.filter((event) => event.state === 'failed').length;
  const partial = events.filter((event) => event.state === 'partial').length;
  if (failed === events.length) return 'failed';
  if (failed > 0 || partial > 0) return 'partial';
  return 'complete';
}

function refreshReceipt(runDir, patch = {}) {
  const receipt = readJson(receiptPath(runDir));
  if (!receipt) throw fail('E_STATE', `missing receipt under ${runDir}`);
  const events = latestEvents(runDir).sort((a, b) =>
    utf8Compare(a.source, b.source) || utf8Compare(a.unitId, b.unitId));
  const next = {
    ...receipt,
    ...patch,
    events,
    state: receipt.state === 'skipped' ? 'skipped' : eventState(events),
    endedAt: new Date().toISOString(),
  };
  if (patch.state) next.state = patch.state;
  return writeReceipt(runDir, next);
}

function storeEventAttempt(runDir, unit, event) {
  const unitHash = sha256(unit.id).slice(0, 16);
  let attempt = 1;
  for (const key of eventKeys(runDir)) {
    if (key.startsWith(`${unitHash}.`)) {
      attempt = Math.max(attempt, Number(key.split('.').pop()) + 1 || 1);
    }
  }
  validate('Event', event);
  storeEvent(runDir, `${unitHash}.${attempt}`, event);
  return { unitHash, attempt };
}

function latestUnitEvents(runDir) {
  const map = new Map();
  for (const key of eventKeys(runDir)) {
    const unitHash = key.split('.')[0];
    const attempt = Number(key.split('.').pop()) || 0;
    const prior = map.get(unitHash);
    if (!prior || attempt > prior.attempt) {
      map.set(unitHash, { attempt, key });
    }
  }
  const out = new Map();
  for (const [unitHash, item] of map) {
    const value = storeGet(runDir, 'events', item.key);
    if (value) out.set(value.unitId, value);
  }
  return out;
}

function findRunByDate(dataRoot, date) {
  const runs = path.join(dataRoot, 'runs');
  let names;
  try {
    names = fs.readdirSync(runs);
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
  const candidates = names.filter((name) => RUN_ID_PATTERN.test(name)).sort(utf8Compare).reverse();
  for (const name of candidates) {
    const dir = path.join(runs, name);
    const meta = readJson(path.join(dir, 'run.json'));
    if (!meta || meta.date !== date || meta.mode === 'plan') continue;
    const receipt = readJson(receiptPath(dir));
    if (receipt && receipt.state === 'complete') return { id: name, dir, meta, receipt };
  }
  return null;
}

function loadRun(dataRoot, id) {
  if (!RUN_ID_PATTERN.test(id)) throw fail('E_FLAG', `invalid run id ${id}`, 2);
  const dir = path.join(dataRoot, 'runs', id);
  const receipt = readJson(receiptPath(dir));
  if (!receipt) throw fail('E_RUN', `no run ${id} under ${dataRoot}`, 1);
  const meta = readJson(path.join(dir, 'run.json'));
  return { id, dir, receipt, meta };
}

/* ------------------------------------------------------------------ */
/* Completed work (B3 input)                                           */
/* ------------------------------------------------------------------ */

function completedUnits(dataRoot) {
  const runsDir = path.join(dataRoot, 'runs');
  let names;
  try {
    names = fs.readdirSync(runsDir);
  } catch {
    return [];
  }
  const completed = [];
  for (const name of names.filter((item) => RUN_ID_PATTERN.test(item)).sort(utf8Compare)) {
    const dir = path.join(runsDir, name);
    const meta = readJson(path.join(dir, 'run.json'));
    if (!meta || meta.mode === 'plan') continue;
    const latest = latestUnitEvents(dir);
    const strict = meta.incremental?.enabled === true || meta.jobsProtocol === 2;
    for (const unit of readJsonl(path.join(dir, 'units.jsonl'))) {
      const event = latest.get(unit.id);
      if (!unitCompleteProof(dir, unit, event, strict)) continue;
      completed.push(unit);
    }
  }
  return completed;
}

/* ------------------------------------------------------------------ */
/* Discovery, resolution, directories and assignment                   */
/* ------------------------------------------------------------------ */

async function runDiscovery(options, env, paths, dataRoot, universe, jobseek, plan = false) {
  const now = options.now ?? dayMs(options.date);
  const ctx = discoveryCtx(options, discoveryPaths(dataRoot), jobseek, resolveRecognizer(options, env), now, plan);
  if (options.discovery) ctx.discovery = options.discovery;
  const evidence = await discover(ctx, universe);
  for (const item of evidence) validate('Evidence', item);
  return evidence;
}

async function loadDirectoriesForRun(options, env, dataRoot, sources) {
  const result = {};
  const snapshots = {};
  const failures = [];
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  for (const source of sources) {
    try {
      const loaded = await loadDirectories({
        root: dataRoot,
        epoch: options.date.slice(0, 7),
        date: options.date,
        now: () => dayMs(options.date),
        fetch: fetchImpl,
        timeoutMs: 30_000,
        lockWaitMs: 120_000,
        replay: options.replay === true,
        cacheOnly: options.cacheOnly === true,
        resume: options.mode === 'resume',
        snapshots: options.snapshots,
      }, [source]);
      result[source] = loaded[source];
      snapshots[source] = loaded.snapshots[source];
    } catch (error) {
      failures.push({ source, code: error.code || 'E_DIRECTORY', message: error.message });
    }
  }
  Object.defineProperty(result, 'snapshots', { value: snapshots, enumerable: false });
  return { directories: result, snapshots, failures };
}

function buildExtraUnits(boards, date) {
  // B7's reviewed selection + host mapping: recognized wins over boards, native
  // aliases are excluded, provider shape (Taleo host/section) is checked, and
  // host keys serialize shared platforms conservatively.
  const selected = selectCandidates({ boards, recognized: [] });
  if (selected.candidates.length === 0) return [];
  const urlByBoard = new Map();
  for (const board of boards) {
    const ats = String(board.ats ?? '').trim().toLowerCase();
    const key = String(board.board_key ?? '').trim();
    if (!ats || !key) continue;
    urlByBoard.set(`${ats}\u0000${key}`, String(board.careers_url ?? '').trim());
  }
  const entries = selected.candidates.map((candidate) => ({
    company: String(candidate.company ?? '').trim(),
    provider: candidate.provider,
    board: candidate.board,
    url: urlByBoard.get(`${candidate.provider}\u0000${candidate.board}`) ?? '',
  }));
  entries.sort((a, b) => utf8Compare(a.provider, b.provider)
    || utf8Compare(a.board, b.board) || utf8Compare(a.company, b.company));
  const hosts = [...new Set(selected.candidates.map(hostKeyFor))].sort(utf8Compare);
  const epoch = String(Math.floor(Date.parse(`${date}T00:00:00Z`) / 1000));
  const unit = {
    id: `extra:${date}:targets`,
    source: 'extra',
    kind: 'extra',
    epoch,
    windowDays: 1,
    entries,
    hosts,
  };
  unit.inputHash = digest({ v: 1, kind: unit.kind, source: unit.source,
    epoch: unit.epoch, windowDays: unit.windowDays, entries: unit.entries, hosts: unit.hosts });
  validate('Unit', unit);
  return [unit];
}

function buildQueryUnits(date) {
  const epoch = String(Math.floor(Date.parse(`${date}T00:00:00Z`) / 1000));
  return GAP_QUERIES.map((query) => {
    const slug = query.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
    const unit = {
      id: `query:${GAP_SOURCE}:${date}:${slug}`,
      source: GAP_SOURCE,
      kind: 'query',
      epoch,
      windowDays: 1,
      entries: [query],
      hosts: ['freehire.me'],
    };
    unit.inputHash = digest({ v: 1, kind: unit.kind, source: unit.source,
      epoch: unit.epoch, windowDays: unit.windowDays, entries: unit.entries, hosts: unit.hosts });
    validate('Unit', unit);
    return unit;
  });
}

async function buildPlan({ options, env, paths, dataRoot, runDir, universe, jobseek }) {
  const evidence = await runDiscovery(options, env, paths, dataRoot, universe, jobseek, true);
  const resolved = resolveBoards(universe, evidence);
  writeJsonl(path.join(runDir, 'evidence.jsonl'), evidence);
  writeResolved(resolved, {
    boardsPath: path.join(runDir, 'boards.tsv'),
    unresolvedPath: path.join(runDir, 'unresolved.tsv'),
  });
  const completed = completedUnits(dataRoot);
  const nativeUnits = assign({
    boards: resolved.boards, directories: {}, completed, date: options.date, config: options.config,
    checkpoints: options.checkpoints ?? {}, windowStart: options.windowStart ?? null,
  });
  const units = [...nativeUnits, ...buildExtraUnits(resolved.boards, options.date), ...buildQueryUnits(options.date)];
  writeJsonl(path.join(runDir, 'units.jsonl'), units);
  return {
    evidence, resolved, units, snapshots: {}, directoryFailures: [], completed,
    incremental: nativeUnits.incremental ?? null,
  };
}

async function buildRunInputs({ options, env, paths, dataRoot, runDir, universe, jobseek, mode }) {
  const evidence = await runDiscovery(options, env, paths, dataRoot, universe, jobseek, false);
  const resolved = resolveBoards(universe, evidence);
  writeJsonl(path.join(runDir, 'evidence.jsonl'), evidence);
  writeResolved(resolved, {
    boardsPath: path.join(runDir, 'boards.tsv'),
    unresolvedPath: path.join(runDir, 'unresolved.tsv'),
  });
  const sources = options.config.native.groups.monthlyDirectories
    .filter((source) => DIRECTORY_SOURCE_NAMES.includes(source));
  const directories = mode === 'resume' && options.meta?.snapshots
    ? await loadDirectoriesForRun({ ...options, replay: true, snapshots: options.meta.snapshots },
      env, dataRoot, sources)
    : await loadDirectoriesForRun(options, env, dataRoot, sources);
  const completed = completedUnits(dataRoot);
  const nativeUnits = assign({
    boards: resolved.boards,
    directories: directories.directories,
    completed,
    date: options.date,
    config: options.config,
    checkpoints: options.checkpoints ?? {},
    windowStart: options.windowStart ?? null,
  });
  const units = [...nativeUnits, ...buildExtraUnits(resolved.boards, options.date), ...buildQueryUnits(options.date)];
  writeJsonl(path.join(runDir, 'units.jsonl'), units);
  return {
    evidence, resolved, units, snapshots: directories.snapshots,
    directoryFailures: directories.failures, completed,
    incremental: nativeUnits.incremental ?? null,
  };
}

/* ------------------------------------------------------------------ */
/* Collection (supervised worker)                                      */
/* ------------------------------------------------------------------ */

function directoryFailureEvents(units, failures) {
  const events = [];
  const bySource = new Map(failures.map((failure) => [failure.source, failure]));
  for (const unit of units) {
    if (unit.kind !== 'directory') continue;
    const failure = bySource.get(unit.source);
    const detail = failure
      ? String(failure.message).replace(/^E_DIRECTORY:\s*/i, '')
      : 'directory snapshot unavailable';
    events.push({
      unitId: unit.id, source: unit.source, state: 'failed',
      reason: failure ? `${failure.code}: ${detail}` : detail,
      wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
      wireBytes: null, candidates: null, added: 0, apiUsd: 0,
    });
  }
  return events;
}

function workerContext(spec, unit) {
  const ledgerRoot = spec.checkout;
  // Default source layout is the historical nested one: portals.yml at the
  // checkout root and pipeline/history/blacklist under <checkout>/data. Only
  // an explicitly selected private realData root (resolved separately from the
  // default checkout/data) uses the flat guided-workspace layout.
  const defaultRealData = path.join(ledgerRoot, 'data');
  const flatLedger = spec.realData
    && !sameResolvedPath(spec.realData, defaultRealData);
  const ctx = {
    root: ledgerRoot,
    realRoot: ledgerRoot,
    runDir: spec.runDir,
    realRunDir: spec.runDir,
    lease: { realData: spec.realData, curatedLock: spec.curatedLock },
    dataRoot: ledgerRoot,
    ledgerDataRoot: flatLedger ? spec.realData : null,
    portalsSnapshot: spec.portalsPath || null,
    D: spec.dataRoot,
    config: spec.config,
    observer: spec.observer || undefined,
    guard: { project: projectManifest, verifyProjection, preload: spec.preload },
    cwd: ledgerRoot,
    now: Date.now(),
    testScenario: spec.scenario || null,
    collectionDay: spec.collectionDay || undefined,
    pinnedWindowStart: spec.pinnedWindowStart || null,
    transport: (url, init) => globalThis.fetch(url, init),
    fetchImpl: (url, init) => globalThis.fetch(url, init),
    privateDir: ensureDir(path.join(spec.dataRoot, 'tmp')),
    fetchCli: spec.fetchCli || undefined,
    fetchCliSha256: spec.fetchCliSha256 || undefined,
    legacyStalePath: spec.legacyStalePath || undefined,
    stalePath: spec.stalePath || undefined,
    budget: {
      maxAttempts: spec.config?.gap?.maxAttempts ?? 48,
      attempts: 0,
    },
    rowsPerQuery: spec.config?.gap?.rowsPerQuery ?? 100,
    deadline: spec.deadline || null,
  };
  if (unit.kind === 'extra') ctx.dataRoot = spec.dataRoot;
  return ctx;
}

async function runWorker(specPath) {
  const spec = readJson(specPath);
  if (!spec || spec.v !== 1) throw fail('E_WORKER', 'invalid worker scenario');
  const hooks = spec.hooks ? await import(pathToFileURL(spec.hooks).href) : null;
  let failed = false;
  for (const unit of spec.units) {
    const resultPath = path.join(spec.workDir, `${sha256(unit.id).slice(0, 16)}.json`);
    try {
      const ctx = workerContext(spec, unit);
      let out;
      if (unit.kind === 'native' || unit.kind === 'feed') {
        // The stock scanner reports its process-local day. Match the
        // coordinator's collection day even on hosts that default to UTC.
        ctx.env = { TZ: spec.config.timezone };
        out = await (hooks?.collectNative ?? collectNative)(ctx, unit);
      } else if (unit.kind === 'extra') {
        out = await (hooks?.collectExtra ?? collectExtra)(ctx, unit);
      } else if (unit.kind === 'query') {
        out = await (hooks?.collectQuery ?? collectQuery)(ctx, unit);
      } else {
        throw fail('E_UNIT', `worker cannot collect ${unit.kind}`);
      }
      validate('Event', out.event);
      for (const job of out.jobs) validate('Job', job);
      writeJson(resultPath, { v: 1, ok: true, unit, jobs: out.jobs, event: out.event });
    } catch (error) {
      failed = true;
      writeJson(resultPath, {
        v: 1, ok: false, unit,
        error: { code: error.code || 'E_CHILD', message: error.message },
        event: error.event ?? null,
      });
    }
  }
  process.exit(failed ? 1 : 0);
}

function failureEvent(unit, error) {
  if (error?.event) {
    try {
      validate('Event', error.event);
      return { ...error.event, state: 'failed' };
    } catch { /* fall through to a synthetic failure */ }
  }
  return {
    unitId: unit.id, source: unit.source, state: 'failed',
    reason: `${error?.code || 'E_CHILD'}: ${error?.message || error}`,
    wallMs: 0, boards: null, requests: null, retries: null, http429: null,
    wireBytes: null, candidates: null, added: 0, apiUsd: 0,
  };
}

async function collectUnits(options, env, dataRoot, runDir, units, attempt) {
  if (units.length === 0) return { results: [], groupCode: 0, groupError: null };
  const workDir = ensureDir(path.join(runDir, 'work', `attempt-${attempt}`));
  const specPath = path.join(runDir, 'work', `attempt-${attempt}.json`);
  const spec = {
    v: 1,
    runId: options.runId,
    date: options.date,
    collectionDay: localDay(options.now, options.config.timezone),
    pinnedWindowStart: options.pinnedWindowStart ?? null,
    mode: options.mode,
    runDir,
    dataRoot,
    realData: options.realData,
    curatedLock: options.curatedLock,
    checkout: options.checkout,
    portalsPath: options.policyPortalsPath ?? null,
    configPath: options.configPath,
    config: options.config,
    preload: PRELOAD,
    observer: options.observer || null,
    hooks: options.hooks || null,
    fetchCli: options.fetchCli || null,
    fetchCliSha256: options.fetchCliSha256 || null,
    legacyStalePath: options.legacyStalePath || null,
    stalePath: options.stalePath || path.join(dataRoot, 'extra', 'stale-boards.tsv'),
    scenario: options.scenario || null,
    deadline: options.deadline || null,
    workDir,
    units,
  };
  writeJson(specPath, spec);
  let groupCode = 0;
  let groupError = null;
  try {
    const out = await runGroup([process.execPath, SELF], {
      ...env,
      CAREER_OPS_INGEST_WORKER: specPath,
    });
    groupCode = out.code ?? 0;
  } catch (error) {
    groupError = error;
    groupCode = 1;
  }
  const results = [];
  for (const unit of units) {
    const file = path.join(workDir, `${sha256(unit.id).slice(0, 16)}.json`);
    const result = readJson(file);
    if (!result) {
      results.push({ unit, ok: false, error: groupError ?? { code: 'E_CHILD', message: 'worker produced no result' } });
      continue;
    }
    results.push({ ...result, unit });
  }
  return { results, groupCode, groupError };
}

/* ------------------------------------------------------------------ */
/* Eligibility, identity, shortlist                                    */
/* ------------------------------------------------------------------ */

function loadFilterPolicy(options, realData, date, portalsPath) {
  const blacklist = readTextOrNull(path.join(realData, 'blacklist.md'));
  const policyText = portalsPath ? readTextOrNull(portalsPath) : null;
  let portals = null;
  if (policyText !== null) {
    try {
      portals = loadPortalsConfig(portalsPath);
    } catch { /* an unreadable portals.yml is surfaced by the filter defaults */ }
  }
  return {
    portals: portals?.portals ?? options.config.portals,
    blacklist: blacklist ?? null,
    maxPostingAgeDays: options.config.native.lookbackDays.daily,
    now: dayMs(date),
    config: portals ?? {},
    policyHash: sha256(policyText ?? ''),
  };
}

function filterDecisions(jobs, policy) {
  const decisions = [];
  const filtered = [];
  const held = [];
  for (const job of jobs) {
    const result = filterJob(job, policy);
    const jobHash = digest(job);
    if (result.action === 'keep') {
      decisions.push({
        jobHash, action: 'keep', reason: 'ELIGIBLE', otherHash: null, trackerId: null,
      });
      filtered.push({ jobHash, action: result.action, reason: result.reason, job });
    } else {
      decisions.push({
        jobHash, action: result.action, reason: result.reason, otherHash: null, trackerId: null,
      });
      held.push({ jobHash, action: result.action, reason: result.reason, job });
    }
  }
  return { decisions, filtered, held };
}

function canonicalPostingKey(value) {
  if (typeof value !== 'string') return '';
  try {
    const url = new URL(value.trim());
    if (url.protocol !== 'http:' && url.protocol !== 'https:') return '';
    url.hash = '';
    for (const key of [...url.searchParams.keys()]) {
      if (/^(utm_|gclid$|fbclid$|ref$|source$|gh_src$)/i.test(key)) url.searchParams.delete(key);
    }
    url.searchParams.sort();
    let text = url.toString();
    if (url.pathname !== '/' && url.search === '' && text.endsWith('/')) text = text.slice(0, -1);
    return text;
  } catch {
    return '';
  }
}

function pendingHashSet(index) {
  return new Set((index.pendingUrls ?? []).map(canonicalPostingKey).filter(Boolean));
}

function pendingDecision(job, pending) {
  const key = canonicalPostingKey(job.url);
  if (!key || !pending.has(key)) return null;
  return {
    jobHash: digest(job), action: 'duplicate', reason: 'EXACT_PENDING',
    otherHash: null, trackerId: null,
  };
}

function dedupeDecisions(decisions) {
  const seen = new Set();
  const out = [];
  for (const decision of decisions) {
    validate('Decision', decision);
    const key = digest(decision);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(decision);
  }
  out.sort((a, b) => utf8Compare(a.jobHash, b.jobHash)
    || utf8Compare(a.action, b.action)
    || utf8Compare(a.reason, b.reason)
    || utf8Compare(a.otherHash ?? '', b.otherHash ?? '')
    || (a.trackerId ?? 0) - (b.trackerId ?? 0));
  return out;
}

function mergeIdentityDecisions(jobs, index, filterByHash, pending, aliases) {
  const decisions = [...filterByHash.values()];
  for (const job of jobs) {
    const forced = pendingDecision(job, pending);
    if (forced) decisions.push(forced);
  }
  for (const decision of identify(jobs, index, aliases)) decisions.push(decision);
  return dedupeDecisions(decisions);
}

function counterpartJobs(jobs, decisions) {
  const byHash = new Map(jobs.map((job) => [digest(job), job]));
  const out = new Map();
  for (const decision of decisions) {
    if (!decision.otherHash) continue;
    if (!byHash.has(decision.otherHash)) continue;
    out.set(decision.otherHash, byHash.get(decision.otherHash));
  }
  return [...out.values()];
}

function ownerReviewRows(owners) {
  const rows = [];
  const seen = new Set();
  for (const owner of Array.isArray(owners) ? owners : []) {
    const trackerId = Number.isInteger(owner?.trackerId) ? owner.trackerId : null;
    const company = String(owner?.company ?? '').trim();
    const title = String(owner?.title ?? '').trim();
    if (!company && !title) continue;
    const jobHash = digest({
      v: 1, source: 'unresolved-owner', company, title,
      req: owner?.req ?? null, trackerId,
    });
    if (seen.has(jobHash)) continue;
    seen.add(jobHash);
    rows.push({
      job_hash: jobHash, company, title, url: '', reason: 'ROLE_UNRESOLVED', tracker_id: trackerId,
    });
  }
  return rows;
}

function shortlistInputs(jobs, decisions, index, judgements = []) {
  const byHash = new Map(jobs.map((job) => [digest(job), job]));
  const counterpart = counterpartJobs(jobs, decisions);
  for (const job of counterpart) byHash.set(digest(job), job);
  const allJobs = [...byHash.values()];
  const result = buildShortlist(allJobs, decisions, judgements);
  const batch = new Set(jobs.map((job) => digest(job)));
  const keep = (rows) => rows.filter((row) => batch.has(row.job_hash));
  return {
    result: {
      shortlist: keep(result.shortlist),
      review: keep(result.review),
      rejected: keep(result.rejected),
    },
    jobs: allJobs,
    jobsByHash: byHash,
  };
}

function persistShortlist(runDir, shortlistResult, owners) {
  writeJsonl(path.join(runDir, 'shortlist.jsonl'), shortlistResult.shortlist);
  writeJsonl(path.join(runDir, 'review.jsonl'), shortlistResult.review);
  writeJsonl(path.join(runDir, 'rejected.jsonl'), shortlistResult.rejected);
  const reviewRows = [...shortlistResult.review, ...ownerReviewRows(owners)];
  atomicWrite(path.join(runDir, 'shortlist.tsv'), renderTsv(shortlistResult.shortlist));
  atomicWrite(path.join(runDir, 'review.tsv'), renderTsv(reviewRows));
  return reviewRows;
}

function completedJobs(runDir) {
  const jobs = [];
  const meta = readJson(path.join(runDir, 'run.json')) ?? {};
  const strict = meta.incremental?.enabled === true || meta.jobsProtocol === 2;
  const push = (values) => {
    for (const job of Array.isArray(values) ? values : []) {
      try {
        validate('Job', job);
        jobs.push(job);
      } catch { /* a corrupt result is visible through its failed event */ }
    }
  };
  // Select only the latest event's artifact for each unit. This preserves
  // other successful units while preventing an older partial file from being
  // published after a retry completed empty.
  const latest = latestUnitEvents(runDir);
  for (const unit of readJsonl(path.join(runDir, 'units.jsonl'))) {
    push(unitJobsForPublish(runDir, unit, latest.get(unit.id), strict));
  }
  return jobs;
}

function dedupeJobs(jobs) {
  const seen = new Set();
  const out = [];
  for (const job of jobs) {
    const hash = digest(job);
    if (seen.has(hash)) continue;
    seen.add(hash);
    out.push(job);
  }
  return out.sort((a, b) => utf8Compare(digest(a), digest(b)));
}

async function persistResults(runDir, results) {
  ensureDir(path.join(runDir, 'jobs'));
  for (const result of results) {
    const unit = result.unit;
    if (!result.ok) {
      storeEventAttempt(runDir, unit, failureEvent(unit, result.error));
      continue;
    }
    const jobs = Array.isArray(result.jobs) ? result.jobs : [];
    let event = result.event;
    try {
      // Jobs must be durable and verified before the terminal event is stored.
      const jobsHash = writeJobsArtifact(runDir, unit, jobs);
      const issue = terminalCoverageIssue(unit, event, jobs);
      if (issue) {
        event = {
          ...event,
          state: 'partial',
          reason: `proof:${issue}`,
          jobsHash,
        };
      } else {
        event = { ...event, jobsHash };
      }
      storeEventAttempt(runDir, unit, event);
    } catch (error) {
      const failed = failureEvent(unit, {
        code: error?.code || 'E_JOB_PROOF',
        message: error?.message || String(error),
      });
      storeEventAttempt(runDir, unit, failed);
    }
  }
}

/* ------------------------------------------------------------------ */
/* Publication                                                         */
/* ------------------------------------------------------------------ */

function ledgerPaths(realData, runDir) {
  return {
    applications: path.join(realData, 'applications.md'),
    pipeline: path.join(realData, 'pipeline.md'),
    history: path.join(realData, 'scan-history.tsv'),
    reports: path.join(realData, 'reports'),
    journal: path.join(runDir, 'journal.jsonl'),
  };
}

function readIndexFor(options, paths, date, filterOptions = {}) {
  const trackerOnly = filterOptions.trackerOnly === true;
  const index = readIndex({
    applications: paths.applications,
    pipeline: trackerOnly ? null : paths.pipeline,
    history: trackerOnly ? null : paths.history,
    reports: paths.reports,
    now: date,
    policy: {},
  });
  for (const job of index.jobs) validate('Job', job);
  return index;
}

function singleVerdict(job, index, aliases) {
  const jobHash = digest(job);
  const forced = pendingDecision(job, pendingHashSet(index));
  if (forced) return forced;
  const decisions = identify([job], index, aliases).filter((item) => item.jobHash === jobHash);
  const duplicate = decisions.find((item) => item.action === 'duplicate');
  if (duplicate) return duplicate;
  const hold = decisions.find((item) => item.action === 'hold');
  if (hold) return hold;
  const reject = decisions.find((item) => item.action === 'reject');
  if (reject) return reject;
  return { jobHash, action: 'keep', reason: 'ELIGIBLE', otherHash: null, trackerId: null };
}

function publishContext(options, paths, date) {
  const aliases = options.config.identity.aliases;
  return {
    runId: options.runId,
    date,
    paths: {
      pipeline: paths.pipeline,
      history: paths.history,
      journal: paths.journal,
    },
    historyPolicy: null,
    readIndex: (_ctx, callbackPaths, filterOptions) => {
      // B14 only knows pipeline/history/journal. Merge the coordinator's full
      // ledger view so the per-write tracker recheck and trackerOnly repair see
      // applications.md and reports/ too.
      const merged = { ...paths, ...(callbackPaths ?? {}) };
      return readIndexFor(options, merged, date, filterOptions);
    },
    identify: (job, index) => singleVerdict(job, index, aliases),
    withCoordinatorLock: options.withCoordinatorLock,
    replay: options.replay === true,
    now: () => new Date().toISOString(),
  };
}

async function publishShortlist(options, runDir, rows, withCoordinatorLock = null) {
  if (rows.length === 0) return { added: 0, repaired: 0, skipped: 0 };
  const paths = ledgerPaths(options.realData, runDir);
  const ctx = publishContext({
    ...options,
    withCoordinatorLock: withCoordinatorLock ?? options.withCoordinatorLock,
  }, paths, options.date);
  return publish(ctx, rows);
}

/* ------------------------------------------------------------------ */
/* Judgement lane                                                      */
/* ------------------------------------------------------------------ */

function boundJudgements(judgements) {
  const out = new Map();
  for (const item of judgements) {
    if (item === null || typeof item !== 'object' || typeof item.key !== 'string') continue;
    out.set(item.key, item);
  }
  return [...out.values()].sort((a, b) => utf8Compare(a.key, b.key));
}

function judgementTasks(jobs, decisions, review) {
  const byHash = new Map(jobs.map((job) => [digest(job), job]));
  const reviewHashes = new Set(review.map((row) => row.job_hash));
  const tasks = [];
  const pairKeys = new Set();
  for (const decision of decisions) {
    if (!reviewHashes.has(decision.jobHash)) continue;
    if (decision.action !== 'hold' || !decision.otherHash) continue;
    const left = byHash.get(decision.jobHash);
    const right = byHash.get(decision.otherHash);
    if (!left || !right) continue;
    const key = bindingKey({ task: 'pair', jobHash: decision.jobHash, otherHash: decision.otherHash });
    if (pairKeys.has(key)) continue;
    pairKeys.add(key);
    tasks.push({ task: 'pair', jobHash: decision.jobHash, otherHash: decision.otherHash, inputs: { left, right } });
  }
  for (const hash of reviewHashes) {
    const job = byHash.get(hash);
    if (!job) continue;
    const forced = (decisionsByJob(decisions, hash).some((item) =>
      item.action === 'hold' && item.otherHash === null && item.reason === 'PAIR_UNRESOLVED'));
    if (forced) continue;
    const needs = (job.source === 'freehire' || job.source === 'query'
      || decisionsByJob(decisions, hash).some((item) => item.action === 'hold' && item.reason === 'ROLE_UNRESOLVED'));
    if (!needs) continue;
    const key = bindingKey({ task: 'relevance', jobHash: hash });
    if (pairKeys.has(key)) continue;
    pairKeys.add(key);
    tasks.push({ task: 'relevance', jobHash: hash, otherHash: null, inputs: { job } });
  }
  return tasks;
}

function decisionsByJob(decisions, hash) {
  return decisions.filter((item) => item.jobHash === hash);
}

/* ------------------------------------------------------------------ */
/* Commands                                                            */
/* ------------------------------------------------------------------ */

function baseOptions(options, env, paths, date, config) {
  return {
    ...options,
    env,
    paths,
    date,
    config,
    configPath: options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH,
    realData: paths.realData,
    dataRoot: paths.dataRoot,
    curatedLock: paths.curatedLock,
    legacyRoots: paths.legacyRoots,
    checkout: options.checkout ? path.resolve(options.checkout) : paths.checkout,
    fetchCli: env.CAREER_OPS_FETCH_CLI || null,
    fetchCliSha256: env.CAREER_OPS_FETCH_CLI_SHA256 || null,
  };
}

function leaseOptions(options) {
  const opts = { curatedLock: options.curatedLock };
  if (typeof options.legacyCheck === 'function') opts.legacyCheck = options.legacyCheck;
  else opts.legacyRoots = options.legacyRoots;
  if (options.legacyProc) opts.legacyProc = options.legacyProc;
  return opts;
}

function materialInputs(options, universe, jobseek, realData, checkout = RUN_ROOT, portalsPath = null) {
  const upstream = {};
  for (const rel of ['scan-ats-full.mjs', 'scan.mjs', 'path-resolver.mjs']) {
    upstream[rel] = sha256(readTextOrNull(path.join(checkout, rel)) ?? '');
  }
  return {
    date: options.date,
    configHash: configHash(options.config),
    universeHash: digest(universe),
    jobseekHash: jobseek.digest,
    portalsHash: sha256((portalsPath ? readTextOrNull(portalsPath) : null) ?? ''),
    blacklistHash: sha256(readTextOrNull(path.join(realData, 'blacklist.md')) ?? ''),
    preloadHash: sha256(readTextOrNull(PRELOAD) ?? ''),
    upstreamHash: digest(upstream),
  };
}

/**
 * One resolved portal policy path for both native layouts. The default nested
 * checkout keeps `portals.yml` at the scanner root while `realData` is
 * `<checkout>/data`; an explicit private data root keeps it under that root.
 * There is no cross-layout fallback: a configured checkout policy cannot be
 * silently replaced by an absent `<data>/portals.yml`.
 */
function resolvedPortalsPath({ realData, checkout }) {
  const resolvedReal = path.resolve(realData);
  const resolvedCheckout = path.resolve(checkout || RUN_ROOT);
  if (sameResolvedPath(resolvedReal, path.join(resolvedCheckout, 'data'))) {
    return path.join(resolvedCheckout, 'portals.yml');
  }
  return path.join(resolvedReal, 'portals.yml');
}

function policySnapshotPath(runDir) {
  return path.join(runDir, 'policy', 'portals.yml');
}

function policySnapshotMarker(snapshot) {
  return {
    v: 1,
    path: 'policy/portals.yml',
    present: snapshot !== null && snapshot !== undefined,
    hash: snapshot?.hash ?? sha256(''),
  };
}

/**
 * Strict validation for a run that records the snapshot schema. A missing,
 * non-regular or altered artifact fails closed. An explicit `present:false`
 * record means the source policy was genuinely absent and must still be absent.
 */
function readPolicySnapshotArtifact(runDir, marker, code = 'E_INPUT_CHANGED') {
  const file = policySnapshotPath(runDir);
  let stat = null;
  try {
    stat = fs.lstatSync(file);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (!marker?.present) {
    if (stat) throw fail(code, `unexpected policy snapshot artifact: ${file}`);
    return null;
  }
  if (!stat || !stat.isFile()) {
    throw fail(code, `policy snapshot artifact is missing or not a regular file: ${file}`);
  }
  const bytes = fs.readFileSync(file);
  const hash = sha256(bytes.toString('utf8'));
  if (marker.hash !== hash) {
    throw fail(code, `policy snapshot artifact changed: ${file}`);
  }
  return { path: file, hash, bytes };
}

/**
 * Persist the exact resolved policy bytes once per run. Resume reuses the
 * snapshot; a legacy run without one gets a fresh snapshot from the resolved
 * path, which still has to match the pinned inputs hash. No mutable symlink is
 * handed to the scanner or read by the filter.
 */
function ensurePolicySnapshot(runDir, sourcePath) {
  const dest = policySnapshotPath(runDir);
  let existing = null;
  try {
    existing = fs.lstatSync(dest);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (existing) {
    if (!existing.isFile()) throw fail('E_INPUT_CHANGED', `policy snapshot is not a regular file: ${dest}`);
    const bytes = fs.readFileSync(dest);
    return { path: dest, hash: sha256(bytes.toString('utf8')), bytes };
  }
  if (!sourcePath) return null;
  let source;
  try {
    source = fs.lstatSync(sourcePath);
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
  if (!source.isFile()) throw fail('E_INPUT_CHANGED', `resolved portals policy is not a regular file: ${sourcePath}`);
  const bytes = fs.readFileSync(sourcePath);
  ensureDir(path.dirname(dest));
  try {
    fs.writeFileSync(dest, bytes, { flag: 'wx', mode: 0o600 });
  } catch (error) {
    if (error.code !== 'EEXIST') throw error;
    const current = fs.readFileSync(dest);
    if (!current.equals(bytes)) {
      throw fail('E_INPUT_CHANGED', `policy snapshot changed while admitting the run: ${dest}`);
    }
  }
  return { path: dest, hash: sha256(bytes.toString('utf8')), bytes };
}

function skippedReceipt({ id, date, mode, configHash, reason }) {
  const at = new Date().toISOString();
  return {
    v: 1, runId: id, period: `${date}/daily`, mode, startedAt: at, endedAt: at,
    state: 'skipped', configHash, manifestHash: null,
    events: [{
      unitId: 'coordinator', source: 'coordinator', state: 'skipped', reason,
      wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
      wireBytes: null, candidates: null, added: 0, apiUsd: 0,
    }],
    supersedes: null,
  };
}

async function cmdPlan(cli, options, env, paths) {
  const date = cli.date;
  const config = readConfig(options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH);
  const opts = baseOptions(options, env, paths, date, config);
  const incrementalEnabled = config.native.incremental?.enabled === true;
  if (incrementalEnabled) {
    opts.windowStart = new Date(clockMs(options.now)).toISOString();
    opts.checkpoints = readCheckpoints(paths.dataRoot);
  }
  const id = runId();
  const runDir = ensureDir(path.join(paths.dataRoot, 'runs', id));
  writeReceipt(runDir, initialReceipt({ id, date, mode: 'plan', configHash: configHash(config) }));
  const policySnapshot = ensurePolicySnapshot(
    runDir,
    resolvedPortalsPath({ realData: paths.realData, checkout: opts.checkout }),
  );
  opts.policyPortalsPath = policySnapshot?.path ?? null;
  const universe = readUniverse(path.join(paths.dataRoot, 'input', 'universe.tsv'));
  const jobseek = readJobseekInputs(paths.dataRoot, universe);
  const inputs = materialInputs(
    opts, universe, jobseek, paths.realData, opts.checkout, opts.policyPortalsPath,
  );
  const built = await buildPlan({
    options: opts, env, paths, dataRoot: paths.dataRoot, runDir, universe, jobseek,
  });
  const meta = {
    v: 1, runId: id, date, mode: 'plan', period: periodFor(built.units, date),
    configHash: configHash(config), inputs, inputsHash: digest(inputs),
    policySnapshot: policySnapshotMarker(policySnapshot),
    snapshots: {}, pins: {}, notes: ['offline plan: no directory refresh or collection'],
    ...(incrementalEnabled ? {
      windowStart: opts.windowStart, incremental: built.incremental,
    } : {}),
  };
  writeJson(path.join(runDir, 'run.json'), meta);
  const receipt = refreshReceipt(runDir, {
    mode: 'plan', period: meta.period, endedAt: new Date().toISOString(), state: 'complete',
  });
  return { code: 0, receipt, runId: id, text: renderStatus(receipt) };
}

async function executeRun(cli, options, env, paths, mode) {
  let date = cli.date ?? options.date;
  const config = readConfig(options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH);
  let resumeTarget = null;
  if (mode === 'resume') {
    resumeTarget = loadRun(paths.dataRoot, cli.runId);
    if (!resumeTarget.meta?.date) throw fail('E_INPUT_CHANGED', `run ${cli.runId} has no pinned date`);
    date = resumeTarget.meta.date;
  }
  if (!DATE_PATTERN.test(String(date))) throw fail('E_FLAG', 'run requires --date', 2);
  const opts = baseOptions(options, env, paths, date, config);
  if (mode === 'run') {
    const existing = findRunByDate(paths.dataRoot, date);
    if (existing) {
      const id = runId();
      const runDir = ensureDir(path.join(paths.dataRoot, 'runs', id));
      const receipt = skippedReceipt({
        id, date, mode: 'run', configHash: configHash(config), reason: `period-complete: ${existing.id}`,
      });
      writeReceipt(runDir, receipt);
      writeJson(path.join(runDir, 'run.json'), {
        v: 1, runId: id, date, mode: 'run', period: receipt.period,
        configHash: configHash(config), inputsHash: null, supersedes: existing.id, pins: {},
      });
      return { code: 0, receipt, runId: id, text: renderStatus(receipt) };
    }
  }

  const startedAt = new Date(clockMs(options.now)).toISOString();
  const universe = readUniverse(path.join(paths.dataRoot, 'input', 'universe.tsv'));
  const jobseek = readJobseekInputs(paths.dataRoot, universe);

  let id;
  let runDir;
  let priorMeta = null;
  let assignedUnits = null;
  let pendingDirectories = null;
  let units = null;
  let resume = false;
  if (mode === 'resume') {
    id = resumeTarget.id;
    runDir = resumeTarget.dir;
    priorMeta = resumeTarget.meta;
  } else {
    id = runId();
    runDir = ensureDir(path.join(paths.dataRoot, 'runs', id));
  }
  let policySnapshot = null;
  let inputs;
  let inputsHash;
  let legacyMigration = false;
  const priorSnapshotMarker = priorMeta?.policySnapshot ?? null;
  const snapshotArtifactPresent = fs.existsSync(policySnapshotPath(runDir));
  if (mode === 'resume' && !priorSnapshotMarker && !snapshotArtifactPresent) {
    // Genuine pre-U7 runs pinned <realData>/portals.yml, which is usually
    // absent in the default nested checkout layout. Validate that exact legacy
    // pin before creating any new snapshot or marker. A run with the current
    // schema, or a snapshot artifact already present, never takes this path.
    const legacyPortalsPath = path.join(paths.realData, 'portals.yml');
    const legacyInputs = materialInputs(
      opts, universe, jobseek, paths.realData, opts.checkout, legacyPortalsPath,
    );
    if (priorMeta.inputsHash !== digest(legacyInputs)) {
      throw fail('E_INPUT_CHANGED', `run ${id} inputs changed; refusing resume`);
    }
    if (resumeTarget.receipt.state === 'complete') {
      return { code: 0, receipt: resumeTarget.receipt, runId: id, text: renderStatus(resumeTarget.receipt) };
    }
    policySnapshot = ensurePolicySnapshot(
      runDir,
      resolvedPortalsPath({ realData: paths.realData, checkout: opts.checkout }),
    );
    opts.policyPortalsPath = policySnapshot?.path ?? null;
    inputs = materialInputs(
      opts, universe, jobseek, paths.realData, opts.checkout, opts.policyPortalsPath,
    );
    inputsHash = digest(inputs);
    legacyMigration = true;
  } else {
    if (priorSnapshotMarker) {
      policySnapshot = readPolicySnapshotArtifact(runDir, priorSnapshotMarker, 'E_INPUT_CHANGED');
    } else {
      policySnapshot = ensurePolicySnapshot(
        runDir,
        resolvedPortalsPath({ realData: paths.realData, checkout: opts.checkout }),
      );
    }
    opts.policyPortalsPath = policySnapshot?.path ?? null;
    inputs = materialInputs(
      opts, universe, jobseek, paths.realData, opts.checkout, opts.policyPortalsPath,
    );
    inputsHash = digest(inputs);
    if (mode === 'resume') {
      if (priorMeta.inputsHash !== inputsHash) {
        throw fail('E_INPUT_CHANGED', `run ${id} inputs changed; refusing resume`);
      }
      if (resumeTarget.receipt.state === 'complete') {
        return {
          code: 0, receipt: resumeTarget.receipt, runId: id,
          text: renderStatus(resumeTarget.receipt),
        };
      }
    }
  }
  if (legacyMigration) {
    // Only after the old pin validated: persist the new snapshot schema so a
    // later resume uses strict current-snapshot validation.
    const current = readJson(path.join(runDir, 'run.json')) ?? priorMeta;
    const updated = {
      ...current, inputs, inputsHash,
      policySnapshot: policySnapshotMarker(policySnapshot),
    };
    writeJson(path.join(runDir, 'run.json'), updated);
    priorMeta = updated;
    opts.inputsHash = inputsHash;
  }
  let incrementalEnabled = config.native.incremental?.enabled === true;
  if (mode === 'resume') {
    const target = resumeTarget;
    incrementalEnabled = priorMeta.incremental?.enabled === true;
    const pinnedRun = priorMeta.incremental?.enabled === true;
    const unitsPath = path.join(runDir, 'units.jsonl');
    if (pinnedRun) {
      if (!fs.existsSync(unitsPath)) {
        throw fail('E_INPUT_CHANGED', `run ${id} is missing its pinned units manifest`);
      }
      if (!priorMeta.unitsHash) {
        throw fail('E_INPUT_CHANGED', `run ${id} has no pinned units manifest hash`);
      }
      const priorUnits = readJsonl(unitsPath);
      if (digest(priorUnits) !== priorMeta.unitsHash) {
        throw fail('E_INPUT_CHANGED', `run ${id} pinned units manifest changed; refusing resume`);
      }
      const pinned = readJson(path.join(runDir, RUN_CHECKPOINTS_FILE));
      if (!pinned || !pinned.windowStart || pinned.checkpoints === null
        || typeof pinned.checkpoints !== 'object') {
        throw fail('E_INPUT_CHANGED', `run ${id} is missing its pinned incremental checkpoints`);
      }
      if (!priorMeta.checkpointHash
        || checkpointPin(pinned.windowStart, pinned.checkpoints) !== priorMeta.checkpointHash) {
        throw fail('E_INPUT_CHANGED', `run ${id} incremental checkpoints changed; refusing resume`);
      }
      if (!priorMeta.incremental || !priorMeta.windowPlanHash
        || digest(priorMeta.incremental) !== priorMeta.windowPlanHash) {
        throw fail('E_INPUT_CHANGED', `run ${id} effective window plan changed; refusing resume`);
      }
      opts.windowStart = pinned.windowStart;
      opts.pinnedWindowStart = pinned.windowStart;
      opts.checkpoints = pinned.checkpoints;
      opts.checkpointHash = priorMeta.checkpointHash;
      opts.previousRunId = pinned.previousRunId ?? priorMeta.previousRunId ?? null;
    } else {
      // Legacy run: keep the original resume path and hashes. No new
      // checkpoint artifact is required or consulted.
      opts.windowStart = priorMeta.windowStart ?? null;
      opts.pinnedWindowStart = null;
      opts.checkpoints = {};
      opts.previousRunId = priorMeta.previousRunId ?? null;
    }
    const priorUnits = readJsonl(unitsPath);
    const latest = latestUnitEvents(runDir);
    const strict = incrementalEnabled || priorMeta.jobsProtocol === 2;
    const isFinished = (unit) => {
      const event = latest.get(unit.id);
      if (!event) return false;
      return strict ? unitCompleteProof(runDir, unit, event, true)
        : (event.state === 'complete' || event.state === 'cached');
    };
    const unfinished = priorUnits.filter((unit) => !isFinished(unit));
    pendingDirectories = unfinished.filter((unit) => unit.kind === 'directory');
    assignedUnits = priorUnits.filter((unit) => unit.kind !== 'directory');
    units = assignedUnits.filter((unit) => !isFinished(unit));
    resume = true;
    opts.runId = id;
    opts.mode = 'resume';
  } else {
    opts.runId = id;
    opts.windowStart = startedAt;
    opts.pinnedWindowStart = incrementalEnabled ? startedAt : null;
    if (incrementalEnabled) {
      opts.previousRunId = latestRunBefore(paths.dataRoot, id)?.id ?? null;
      opts.checkpoints = readCheckpoints(paths.dataRoot);
      opts.checkpointHash = checkpointPin(opts.windowStart, opts.checkpoints);
    } else {
      opts.previousRunId = null;
      opts.checkpoints = {};
      opts.checkpointHash = null;
    }
    writeReceipt(runDir, initialReceipt({ id, date, mode, configHash: configHash(config) }));
    if (incrementalEnabled) {
      writeJson(path.join(runDir, RUN_CHECKPOINTS_FILE), {
        v: 1,
        windowStart: opts.windowStart,
        previousRunId: opts.previousRunId,
        checkpoints: sortedBoards(opts.checkpoints),
      });
    }
    writeJson(path.join(runDir, 'run.json'), {
      v: 1, runId: id, date, mode, period: `${date}/daily`,
      configHash: configHash(config), inputs, inputsHash,
      policySnapshot: policySnapshotMarker(policySnapshot), supersedes: null,
      ...(incrementalEnabled ? {
        windowStart: opts.windowStart,
        previousRunId: opts.previousRunId,
        checkpointHash: opts.checkpointHash,
        incremental: { enabled: true },
      } : {}),
    });
  }

  const body = async () => {
    if (typeof options.beforeAssignment === 'function') {
      await options.beforeAssignment({ runId: id, runDir });
    }
    let built = null;
    let period = priorMeta?.period ?? `${date}/daily`;
    let rebuild = !resume;
    if (resume && !fs.existsSync(path.join(runDir, 'units.jsonl'))
      && priorMeta?.incremental?.enabled !== true) rebuild = true;
    if (rebuild) {
      built = await buildRunInputs({
        options: { ...opts, mode: resume ? 'run' : mode },
        env, paths, dataRoot: paths.dataRoot, runDir, universe, jobseek, mode,
      });
      period = periodFor(built.units, date);
      const writtenUnits = readJsonl(path.join(runDir, 'units.jsonl'));
      const unitsHash = digest(writtenUnits);
      writeJson(path.join(runDir, 'run.json'), {
        v: 1, runId: id, date, mode, period,
        configHash: configHash(config), inputs, inputsHash,
        policySnapshot: policySnapshotMarker(policySnapshot),
        snapshots: built.snapshots, supersedes: null,
        jobsProtocol: 2,
        ...(incrementalEnabled ? {
          windowStart: opts.windowStart,
          previousRunId: opts.previousRunId ?? null,
          checkpointHash: opts.checkpointHash,
          windowPlanHash: digest(built.incremental),
          unitsHash,
          incremental: built.incremental,
        } : {}),
      });
      for (const event of directoryFailureEvents(built.units, built.directoryFailures)) {
        storeEventAttempt(runDir, { id: event.unitId }, event);
      }
      assignedUnits = built.units.filter((unit) => unit.kind !== 'directory');
      units = assignedUnits;
    } else if (resume) {
      // A directory refresh is its own stage, not a worker collection. Retry
      // the unfinished sources once and keep the persisted assignment untouched.
      const directoryUnits = pendingDirectories ?? [];
      if (directoryUnits.length > 0) {
        const sources = [...new Set(directoryUnits.map((unit) => unit.source))];
        const loaded = await loadDirectoriesForRun(opts, env, paths.dataRoot, sources);
        for (const event of directoryFailureEvents(directoryUnits, loaded.failures)) {
          storeEventAttempt(runDir, { id: event.unitId }, event);
        }
        for (const source of sources) {
          if (!loaded.directories[source]) continue;
          const unit = directoryUnits.find((item) => item.source === source);
          if (!unit) continue;
          storeEventAttempt(runDir, unit, {
            unitId: unit.id, source, state: 'complete', reason: 'directory-refreshed',
            wallMs: 0, boards: null, requests: null, retries: null, http429: null,
            wireBytes: null, candidates: null, added: 0, apiUsd: 0,
          });
        }
      }
    }
    const attempt = eventKeys(runDir).length + 1;
    const collected = await collectUnits(opts, env, paths.dataRoot, runDir, units ?? [], attempt);
    await persistResults(runDir, collected.results);
    const interim = eventState(latestEvents(runDir));
    refreshReceipt(runDir, {
      state: interim === 'complete' ? 'running' : (interim === 'failed' ? 'partial' : interim),
    });
    if (typeof options.afterCollection === 'function') {
      await options.afterCollection({ runId: id, runDir });
    }
    return finishRun({
      options: { ...opts, period },
      paths, runDir,
      units: assignedUnits ?? [],
      priorMeta: built?.snapshots
        ? { ...priorMeta, snapshots: built.snapshots, inputs, inputsHash, configHash: configHash(config) }
        : priorMeta,
      resume,
    });
  };

  const leaseOpts = leaseOptions(opts);
  try {
    return await withLease(paths.realData, 'ats', async () =>
      withLease(paths.realData, 'curated', body, leaseOpts), leaseOpts);
  } catch (error) {
    if (error?.simulatedCrash) {
      const receipt = readJson(receiptPath(runDir));
      return { code: 1, receipt, runId: id, text: renderStatus(receipt), error };
    }
    if (error.code === E_BUSY_ATS || error.code === E_BUSY_CURATED
      || (error.code === E_ORPHAN && error.receipt?.state === 'legacy')) {
      const unfinished = mode === 'resume' && Array.isArray(units) && units.length > 0;
      storeEventAttempt(runDir, { id: 'coordinator' }, {
        unitId: 'coordinator', source: 'coordinator', state: 'skipped',
        reason: `${error.code}${unfinished ? ': deferred' : ''}`,
        wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
        wireBytes: null, candidates: null, added: 0, apiUsd: 0,
      });
      const receipt = refreshReceipt(runDir, {
        state: unfinished ? 'partial' : 'skipped', endedAt: new Date().toISOString(),
      });
      writeJson(path.join(runDir, 'run.json'), {
        ...(priorMeta ?? {}), runId: id, date, mode, period: priorMeta?.period ?? `${date}/daily`,
        configHash: configHash(config), inputs, inputsHash,
        pins: priorMeta?.pins ?? {}, skippedReason: error.code,
      });
      return { code: 0, receipt, runId: id, text: renderStatus(receipt) };
    }
    const receipt = refreshReceipt(runDir, { state: 'failed', endedAt: new Date().toISOString() });
    return { code: 1, receipt, runId: id, text: renderStatus(receipt), error };
  }
}

async function finishRun({ options, paths, runDir, units, priorMeta, resume }) {
  const runMeta = readJson(path.join(runDir, 'run.json')) ?? priorMeta ?? {};
  const incremental = runMeta.incremental?.enabled === true ? runMeta.incremental : null;
  let authenticatedWindowStart = null;
  if (incremental) {
    const pinned = readJson(path.join(runDir, RUN_CHECKPOINTS_FILE));
    if (!pinned || !runMeta.checkpointHash
      || checkpointPin(pinned.windowStart, pinned.checkpoints) !== runMeta.checkpointHash) {
      throw fail('E_INPUT_CHANGED',
        `run ${options.runId} authenticated checkpoint/window state is missing or changed`);
    }
    authenticatedWindowStart = pinned.windowStart;
  }

  // Advance checkpoints only for durable complete native units. This happens
  // before publication so a collection that really succeeded keeps its
  // checkpoint even if a later deterministic stage fails. The full pinned
  // assignment is inspected, so a unit completed in an earlier attempt of the
  // same run can still provide its durable proof. The window start comes only
  // from the authenticated checkpoint artifact, never mutable run.json.
  if (incremental) {
    updateCheckpoints({
      dataRoot: options.dataRoot,
      runDir,
      units,
      windowPlan: incremental,
      windowStart: authenticatedWindowStart,
      runId: options.runId,
      date: options.date,
    });
  }

  // Deterministic post-collection pipeline (inside the same leases).
  const batchJobs = dedupeJobs(completedJobs(runDir));
  writeJsonl(path.join(runDir, 'jobs.jsonl'), batchJobs);
  const indexPaths = ledgerPaths(options.realData, runDir);
  const index = readIndexFor(options, indexPaths, options.date);
  writeJsonl(path.join(runDir, 'index-jobs.jsonl'), index.jobs);
  writeJson(path.join(runDir, 'index.json'), index);

  const policy = loadFilterPolicy(
    options, options.realData, options.date, options.policyPortalsPath ?? null,
  );
  const filtered = filterDecisions(batchJobs, policy);
  writeJsonl(path.join(runDir, 'filtered.jsonl'), filtered.filtered);
  writeJsonl(path.join(runDir, 'held.jsonl'), filtered.held);
  const filterByHash = new Map(filtered.decisions.map((decision) => [decision.jobHash, decision]));
  const decisions = mergeIdentityDecisions(
    batchJobs, index, filterByHash, pendingHashSet(index), options.config.identity.aliases,
  );
  writeJsonl(path.join(runDir, 'decisions.jsonl'), decisions);

  const judged = readJsonl(path.join(runDir, 'judgements.jsonl'));
  const built = shortlistInputs(batchJobs, decisions, index, boundJudgements(judged));
  persistShortlist(runDir, built.result, index.unresolvedOwners);
  writeJsonl(path.join(runDir, 'shortlist-jobs.jsonl'), built.jobs);

  // Publish only deterministically eligible rows. The outer ATS+curated leases
  // already own publication, so B14 gets a no-op coordinator lock.
  let added = 0;
  let repaired = 0;
  let skipped = 0;
  if (built.result.shortlist.length > 0) {
    const rows = built.result.shortlist.map((row) => ({
      ...row, job: built.jobsByHash.get(row.job_hash),
    }));
    const outcome = await publishShortlist(
      { ...options, withCoordinatorLock: (fn) => fn() }, runDir, rows, null,
    );
    added = outcome.added;
    repaired = outcome.repaired;
    skipped = outcome.skipped;
  }
  storeEventAttempt(runDir, { id: `publish:${options.runId}` }, {
    unitId: `publish:${options.runId}`, source: 'publish', state: 'complete',
    reason: `added:${added};repaired:${repaired};skipped:${skipped}`,
    wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
    wireBytes: null, candidates: built.result.shortlist.length, added, apiUsd: 0,
  });

  const pins = {
    evidence: digest(readJsonl(path.join(runDir, 'evidence.jsonl'))),
    boards: digest(parseTsv(readTextOrNull(path.join(runDir, 'boards.tsv')) ?? '')),
    units: digest(readJsonl(path.join(runDir, 'units.jsonl'))),
    jobs: digest(batchJobs),
    decisions: digest(decisions),
    shortlist: digest(built.result),
  };
  if (incremental) pins.incremental = digest(incremental);
  const meta = {
    ...(priorMeta ?? {}),
    ...runMeta,
    runId: options.runId,
    date: options.date,
    period: options.period ?? priorMeta?.period ?? runMeta.period ?? `${options.date}/daily`,
    snapshots: priorMeta?.snapshots ?? runMeta.snapshots ?? {},
    ...(incremental ? {
      windowStart: authenticatedWindowStart,
      previousRunId: runMeta.previousRunId ?? options.previousRunId ?? null,
      checkpointHash: runMeta.checkpointHash ?? options.checkpointHash ?? null,
      incremental,
    } : {}),
    pins,
    inputsHash: options.inputsHash ?? priorMeta?.inputsHash ?? runMeta.inputsHash ?? null,
  };
  writeJson(path.join(runDir, 'run.json'), meta);
  if (incremental) {
    writeJson(path.join(runDir, 'incremental-report.json'), incrementalReport({
      dataRoot: options.dataRoot,
      runDir,
      units,
      incremental: {
        ...incremental,
        previousRunId: meta.previousRunId,
      },
      date: options.date,
      nativeSources: nativeSourceSet(options.config),
    }));
    if (Array.isArray(incremental.ignoredSources) && incremental.ignoredSources.length > 0) {
      storeEventAttempt(runDir, { id: 'incremental:sources' }, {
        unitId: 'incremental:sources', source: 'incremental', state: 'complete',
        reason: `ignored-provider-sources:${incremental.ignoredSources.join(',')}`,
        wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
        wireBytes: null, candidates: null, added: 0, apiUsd: 0,
      });
    }
    const uncovered = incremental.windows.filter((window) => window.advance === false);
    if (uncovered.length > 0) {
      const sources = [...new Set(uncovered.map((window) => window.source))].sort(utf8Compare);
      storeEventAttempt(runDir, { id: 'incremental:uncovered' }, {
        unitId: 'incremental:uncovered', source: 'incremental', state: 'partial',
        reason: `uncovered:${uncovered.length}:${sources.join(',')}`,
        wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
        wireBytes: null, candidates: null, added: 0, apiUsd: 0,
      });
    }
  }
  // Only now, after verification, publication and uncovered classification,
  // may the receipt become terminal. A crash before this point leaves the
  // persisted interim running/partial receipt resumable.
  const receipt = refreshReceipt(runDir, {
    mode: resume ? 'resume' : 'run',
    period: meta.period,
    manifestHash: digest(units),
  });
  const code = receipt.state === 'complete' ? 0 : 1;
  return { code, receipt, runId: options.runId, text: renderStatus(receipt) };
}

async function cmdReplay(cli, options, env, paths) {
  const target = loadRun(paths.dataRoot, cli.runId);
  const meta = target.meta;
  if (!meta) throw fail('E_REPLAY_MISS', `run ${cli.runId} has no pinned artifacts`);
  if (!meta.inputsHash) throw fail('E_INPUT_CHANGED', `run ${cli.runId} has no input pins`);
  const config = readConfig(options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH);
  const checks = [];
  if (meta.policySnapshot) {
    readPolicySnapshotArtifact(target.dir, meta.policySnapshot, 'E_REPLAY_MISS');
    if (meta.policySnapshot.present && meta.inputs?.portalsHash
      && meta.inputs.portalsHash !== meta.policySnapshot.hash) {
      throw fail('E_REPLAY_MISS', `run ${cli.runId} policy snapshot pin is incoherent`);
    }
    checks.push('policySnapshot');
  }
  const files = {
    evidence: () => digest(readJsonl(path.join(target.dir, 'evidence.jsonl'))),
    boards: () => digest(parseTsv(readTextOrNull(path.join(target.dir, 'boards.tsv')) ?? '')),
    units: () => digest(readJsonl(path.join(target.dir, 'units.jsonl'))),
    jobs: () => digest(dedupeJobs(completedJobs(target.dir))),
    decisions: () => digest(readJsonl(path.join(target.dir, 'decisions.jsonl'))),
  };
  for (const [name, read] of Object.entries(files)) {
    if (meta.pins?.[name] === undefined) throw fail('E_REPLAY_MISS', `run ${cli.runId} does not pin ${name}`);
    const actual = read();
    if (actual !== meta.pins[name]) {
      throw fail('E_REPLAY_MISS', `replay digest mismatch for ${name}`, 1);
    }
    checks.push(name);
  }
  if (meta.incremental) {
    if (meta.pins?.incremental === undefined) {
      throw fail('E_REPLAY_MISS', `run ${cli.runId} does not pin the effective windows`);
    }
    if (digest(meta.incremental) !== meta.pins.incremental) {
      throw fail('E_REPLAY_MISS', `replay digest mismatch for incremental windows`, 1);
    }
    if (!meta.windowPlanHash || digest(meta.incremental) !== meta.windowPlanHash) {
      throw fail('E_REPLAY_MISS', `run ${cli.runId} effective window plan is not pinned`);
    }
    checks.push('incremental');
  }
  if (meta.checkpointHash) {
    const pinned = readJson(path.join(target.dir, RUN_CHECKPOINTS_FILE));
    if (!pinned || !pinned.windowStart || pinned.checkpoints === null
      || typeof pinned.checkpoints !== 'object') {
      throw fail('E_REPLAY_MISS', `run ${cli.runId} has no pinned checkpoints`);
    }
    if (checkpointPin(pinned.windowStart, pinned.checkpoints) !== meta.checkpointHash) {
      throw fail('E_REPLAY_MISS', `pinned incremental checkpoints changed`, 1);
    }
    checks.push('checkpoints');
  }
  for (const [source, pin] of Object.entries(meta.snapshots ?? {})) {
    const key = typeof pin === 'string' ? pin : pin?.key;
    if (!key) throw fail('E_REPLAY_MISS', `snapshot pin for ${source} is incomplete`);
    const snapshot = storeGet(paths.dataRoot, 'directories', key);
    if (!snapshot) {
      throw fail('E_REPLAY_MISS', `pinned directory snapshot is missing: ${source}/${key}`);
    }
    const expected = typeof pin === 'object' ? pin?.digest : null;
    if (expected && digest(snapshot.entries ?? []) !== expected) {
      throw fail('E_REPLAY_MISS', `pinned directory snapshot digest changed: ${source}/${key}`);
    }
    checks.push(`snapshot:${source}`);
  }
  if (meta.pins?.shortlist === undefined) {
    throw fail('E_REPLAY_MISS', `run ${cli.runId} does not pin the shortlist`);
  }
  const jobs = dedupeJobs([
    ...completedJobs(target.dir),
    ...readJsonl(path.join(target.dir, 'shortlist-jobs.jsonl')),
  ]);
  const decisions = readJsonl(path.join(target.dir, 'decisions.jsonl'));
  const judged = boundJudgements(readJsonl(path.join(target.dir, 'judgements.jsonl')));
  const index = readJson(path.join(target.dir, 'index.json')) ?? { jobs: [], origins: {}, unresolvedOwners: [], pendingUrls: [] };
  const rebuilt = shortlistInputs(jobs, decisions, index, judged);
  if (digest(rebuilt.result) !== meta.pins?.shortlist) {
    throw fail('E_REPLAY_MISS', 'replay shortlist does not match the pinned result');
  }
  const priorState = target.receipt.state;
  const replayState = priorState === 'running' ? 'partial' : priorState;
  const receipt = refreshReceipt(target.dir, {
    mode: 'replay', endedAt: new Date().toISOString(), state: replayState,
  });
  writeJson(path.join(target.dir, 'replay.json'), {
    v: 1, runId: cli.runId, checked: checks, startedAt: new Date().toISOString(),
    requests: 0, published: false, offline: true, verified: true,
    priorState, state: replayState, configHash: configHash(config),
  });
  return {
    code: replayState === 'complete' || replayState === 'skipped' ? 0 : 1,
    receipt, runId: cli.runId, text: renderStatus(receipt),
  };
}

async function cmdJudge(cli, options, env, paths) {
  const target = loadRun(paths.dataRoot, cli.runId);
  if (!target.meta) throw fail('E_INPUT_CHANGED', `run ${cli.runId} has no pinned inputs`);
  const config = readConfig(options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH);
  const jobs = dedupeJobs([
    ...completedJobs(target.dir),
    ...readJsonl(path.join(target.dir, 'shortlist-jobs.jsonl')),
  ]);
  const decisions = readJsonl(path.join(target.dir, 'decisions.jsonl'));
  const index = readJson(path.join(target.dir, 'index.json')) ?? { jobs: [], origins: {}, unresolvedOwners: [], pendingUrls: [] };
  const before = shortlistInputs(jobs, decisions, index, []);
  const tasks = judgementTasks(jobs, decisions, before.result.review);
  const accountPath = path.join(target.dir, 'judge-account.json');
  const account = readJson(accountPath) ?? createAccount(config.judgement.maxMisses);
  const modelDigest = options.judge?.modelDigest
    ?? env.CAREER_OPS_JUDGE_MODEL_DIGEST
    ?? config.judgement?.modelDigest
    ?? null;
  const judgeCtx = {
    root: paths.dataRoot,
    local: true,
    account,
    modelDigest,
    transport: options.judge?.transport,
    journal: (item) => fs.appendFileSync(
      path.join(target.dir, 'judge-accounting.jsonl'),
      `${JSON.stringify({ ...item, at: new Date().toISOString() })}\n`,
    ),
  };
  const bound = [];
  let held = 0;
  for (const task of tasks) {
    let verdict = null;
    try {
      verdict = await judge(judgeCtx, task.task, task.inputs);
    } catch (error) {
      verdict = null;
    }
    if (!verdict) {
      held++;
      continue;
    }
    const key = bindingKey({ task: task.task, jobHash: task.jobHash, otherHash: task.otherHash });
    const value = { ...verdict, key };
    try {
      validate('Judgement', value);
      bound.push(value);
    } catch {
      held++;
    }
  }
  writeJson(accountPath, account);
  const existing = boundJudgements(readJsonl(path.join(target.dir, 'judgements.jsonl')));
  const merged = boundJudgements([...existing, ...bound]);
  writeJsonl(path.join(target.dir, 'judgements.jsonl'), merged);
  const rebuilt = shortlistInputs(jobs, decisions, index, merged);
  persistShortlist(target.dir, rebuilt.result, index.unresolvedOwners);
  storeEventAttempt(target.dir, { id: `judge:${cli.runId}` }, {
    unitId: `judge:${cli.runId}`, source: 'judge', state: 'complete',
    reason: `tasks:${tasks.length};bound:${bound.length};held:${held}`,
    wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
    wireBytes: null, candidates: tasks.length, added: 0, apiUsd: account.apiUsd,
  });
  const receipt = refreshReceipt(target.dir, {
    mode: 'judge', endedAt: new Date().toISOString(), state: 'complete',
  });
  return { code: 0, receipt, runId: cli.runId, text: renderStatus(receipt) };
}

async function cmdPublish(cli, options, env, paths) {
  const target = loadRun(paths.dataRoot, cli.runId);
  const config = readConfig(options.configPath || env.CAREER_OPS_INGEST_CONFIG || CONFIG_PATH);
  const date = target.meta?.date ?? localDay();
  const opts = baseOptions(options, env, paths, date, config);
  opts.runId = cli.runId;
  const rows = readJsonl(path.join(target.dir, 'shortlist.jsonl'));
  if (rows.length === 0 && !fs.existsSync(path.join(target.dir, 'shortlist.tsv'))) {
    throw fail('E_NO_SHORTLIST', `run ${cli.runId} has no shortlist`);
  }
  const jobs = new Map();
  for (const job of readJsonl(path.join(target.dir, 'shortlist-jobs.jsonl'))) {
    jobs.set(digest(job), job);
  }
  const publishRows = rows.map((row) => ({ ...row, job: jobs.get(row.job_hash) }));
  const coordinator = (fn) => withLease(opts.realData, 'ats', async () =>
    withLease(opts.realData, 'curated', fn, leaseOptions(opts)), leaseOptions(opts));
  let outcome;
  try {
    outcome = await publishShortlist(
      { ...opts, withCoordinatorLock: coordinator }, target.dir, publishRows, coordinator,
    );
  } catch (error) {
    if (error.code === E_BUSY_ATS || error.code === E_BUSY_CURATED) {
      const receipt = refreshReceipt(target.dir, { state: 'skipped', mode: 'publish' });
      return { code: 0, receipt, runId: cli.runId, text: renderStatus(receipt) };
    }
    const receipt = refreshReceipt(target.dir, { state: 'failed', mode: 'publish' });
    return { code: 1, receipt, runId: cli.runId, text: renderStatus(receipt), error };
  }
  storeEventAttempt(target.dir, { id: `publish:${cli.runId}` }, {
    unitId: `publish:${cli.runId}`, source: 'publish', state: 'complete',
    reason: `added:${outcome.added};repaired:${outcome.repaired};skipped:${outcome.skipped}`,
    wallMs: 0, boards: null, requests: 0, retries: 0, http429: null,
    wireBytes: null, candidates: publishRows.length, added: outcome.added, apiUsd: 0,
  });
  const receipt = refreshReceipt(target.dir, {
    mode: 'publish', endedAt: new Date().toISOString(), state: 'complete',
  });
  return { code: 0, receipt, runId: cli.runId, text: renderStatus(receipt) };
}

async function cmdStatus(cli, options, env, paths) {
  const receipt = await readStatus(paths.dataRoot, cli.runId ?? null, {
    realData: paths.realData,
    curatedLock: paths.curatedLock,
  });
  const locks = await inspectLeases(paths.realData, { curatedLock: paths.curatedLock });
  if (cli.json) {
    return {
      code: 0,
      receipt,
      locks,
      runId: receipt.runId,
      text: `${JSON.stringify({ receipt, locks }, null, 2)}\n`,
    };
  }
  return { code: 0, receipt, locks, runId: receipt.runId, text: renderStatus(receipt) };
}

/* ------------------------------------------------------------------ */
/* Entry point                                                         */
/* ------------------------------------------------------------------ */

/**
 * Execute one CLI invocation. `options` is a test-only injection seam:
 *   fetchImpl, recognizer, discoveryStages, hooks, scenario, legacyCheck,
 *   legacyProc, judge {modelDigest,transport}, now, env, configPath.
 * The real CLI calls this with none of them.
 */
export async function execute(argv, options = {}) {
  const env = options.env ?? process.env;
  const paths = envPaths(env);
  let cli;
  try {
    cli = parseCli(argv);
  } catch (error) {
    return { code: 2, text: `${error.message}\n`, error };
  }
  try {
    switch (cli.command) {
      case 'plan':
        return await cmdPlan(cli, options, env, paths);
      case 'run':
        return await executeRun(cli, options, env, paths, 'run');
      case 'resume':
        return await executeRun(cli, options, env, paths, 'resume');
      case 'replay':
        return await cmdReplay(cli, options, env, paths);
      case 'judge':
        return await cmdJudge(cli, options, env, paths);
      case 'publish':
        return await cmdPublish(cli, options, env, paths);
      case 'status':
        return await cmdStatus(cli, options, env, paths);
      default:
        return { code: 2, text: `E_FLAG: unknown command ${cli.command}\n` };
    }
  } catch (error) {
    const exit = error instanceof IngestError ? error.exit
      : (error.code === 'E_FLAG' || error.code === 'E_SCHEMA' ? 2 : 1);
    return { code: exit, error, text: `${error.message ?? error}\n` };
  }
}

async function main() {
  const workerSpec = process.env.CAREER_OPS_INGEST_WORKER;
  if (workerSpec) {
    try {
      await runWorker(workerSpec);
    } catch (error) {
      process.stderr.write(`${error.message ?? error}\n`);
      process.exit(1);
    }
    return;
  }
  const result = await execute(process.argv.slice(2));
  if (result.text) process.stdout.write(result.text);
  process.exitCode = result.code;
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(SELF)) {
  main();
}
