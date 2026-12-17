#!/usr/bin/env node
/**
 * native.mjs — deterministic native/feed collection for one admitted Unit.
 *
 * WHAT THIS IS
 *   `collectNative(ctx, unit)` runs the stock native scanner for exactly one
 *   source through `tools/ats-sweep-observe.mjs`, captures the scanner's
 *   single `--dry-run --json` result document, validates it against the unit,
 *   projects it to Job records and returns `{jobs, event}`.
 *
 * MANAGED LEASE PROOF
 *   A network-active collector must run inside A3's managed group. It accepts
 *   only the frozen descriptor layout (`CAREER_OPS_LEASE_FDS=10,11`,
 *   `CAREER_OPS_LEASE_FENCE_FD=12`), requires the caller's canonical lock
 *   paths, and proves each inherited descriptor still carries a kernel FLOCK
 *   on the expected inode via `/proc/self/fdinfo/<fd>`. Tokens are strict
 *   canonical decimal text; a spoofed, malformed or unlocked set is refused
 *   before any private directory or child is created. `forwardLeaseFds()` is
 *   the only stdio source for the observer, and the observer re-proves the
 *   locks before spawning the scanner.
 *
 * PRIVATE ROOT AND GUARD (until C1 wiring)
 *   The scanner runs with an explicit private `CAREER_OPS_ROOT` and every
 *   inherited `CAREER_OPS_*` override is stripped (only an explicit
 *   `CAREER_OPS_CONNECTION_SCOPE` from the caller survives). Canonical ledger
 *   files are exposed as verified read-only symlinks; a non-symlink or a link
 *   to anything else is refused. Projection files are checked for symlinks
 *   before writing, so the B5 projection cannot overwrite a canonical ledger
 *   through a link.
 *
 *   When the coordinator supplies `ctx.ledgerDataRoot` (the real data root), it
 *   is the only ledger source: private `root/data/{pipeline.md,
 *   scan-history.tsv,blacklist.md}` link the same-named flat files under
 *   `<ledgerDataRoot>`. There is no checkout fallback. Older direct callers
 *   without that option retain the nested `<ctx.dataRoot>/data/...` layout.
 *   `root/portals.yml` is never a mutable link: the coordinator's immutable
 *   policy snapshot (`ctx.portalsSnapshot`) is written there as a regular file
 *   so the scanner and the proof hash read the same bytes. The scanner entry
 *   and cwd remain `ctx.root` (the checkout).
 *
 *   `ctx.guard` is the exact B5 contract:
 *     { project(root, unit), verifyProjection(root, unit), preload }
 *   `project` and `verifyProjection` are called before provider I/O and their
 *   B5-shaped result (manifest + projectionHash inside the private root) is
 *   required. `preload` is the child-only `native-preload.mjs` path, passed to
 *   the observer; there is no no-op default. The child also receives the five
 *   values B5's preload hard-requires: CAREER_OPS_NATIVE_MANIFEST,
 *   _DATA_ROOT, _EXPECT_UNIT_ID, _EXPECT_INPUT_HASH, _EXPECT_DIGEST and
 *   _EXPECT_SOURCE. B5 is not merged into this base, so C1 must inject the
 *   real module; tests use a contract-shaped fixture.
 *
 * UNITS
 *   Native units (B3 colon ids) and Workable's `kind:"feed"` unit are accepted.
 *   Unit ids are never used as filesystem spellings: the private directory is
 *   `<source>-<sha256(unit.id)[:16]>`.
 *
 * RESULT VALIDATION
 *   The stock `--dry-run --json` document is checked for the exact source, the
 *   effective day/window, `offers`/`postingsKept` agreement, the real
 *   `datasetStatus` map (per-source `ok|stale|empty`), cap/count consistency,
 *   and capped/unreachable boards. `--since` is the assigned unit window on a
 *   normal run; a resume launch conservatively adds the elapsed days since the
 *   pinned admission start (plus one startup margin) because the stock child
 *   derives its cutoff from Date.now() at startup. Observer telemetry is
 *   preserved even when the document cannot be parsed. Unknown body bytes stay
 *   null, never zero. HTTP 429/Retry-After and abnormal exits are exposed as
 *   `event.cooldown` for the scheduler; nothing is patched upstream.
 *
 * BOARD-DOMAIN PROOF (U7)
 *   The stock domain gate is a board decision made before any posting reaches
 *   the title/date/content filters. The coordinator pins one policy snapshot
 *   and passes it here; this collector installs those exact bytes as a regular
 *   private portals file, so the scanner and the proof hash can never see a
 *   different A -> B -> A state. Proof is emitted only when the summary says
 *   the gate was active, the offers came from the audited directory cohort
 *   ("<source>-full", not history seeds), the source is in
 *   contracts.mjs DOMAIN_PROOF_SOURCES, and the executed scanner files/deps
 *   match the reviewed implementation pin. Greenhouse qualifies today;
 *   Workday/iCIMS do not because of their ungated truncated/retry fallback.
 *   The filter compares the proof policy hash with its pinned snapshot and
 *   holds DOMAIN_UNKNOWN on any mismatch, so a stale or injected positive flag
 *   can never release a native row.
 */

import { spawn as nodeSpawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { buildDomainFilter } from '../../career-ops/title-keywords.mjs';
import { loadYaml } from '../../career-ops/lib/yaml-document.mjs';
import {
  AUDITED_SCANNER_DIGEST,
  domainProofFor,
  policySnapshotHash,
  scannerImplementationDigest,
} from './contracts.mjs';
import { forwardLeaseFds, leaseFdNumbers, leaseFenceFd } from './lease.mjs';

export const E_CHILD_RESULT = 'E_CHILD_RESULT';
export const E_LEASE_FDS = 'E_LEASE_FDS';

const SELF_DIR = path.dirname(fileURLToPath(import.meta.url));
export const DEFAULT_OBSERVER = path.resolve(SELF_DIR, '..', 'ats-sweep-observe.mjs');
const NATIVE_SOURCES = Object.freeze([
  'greenhouse', 'lever', 'ashby', 'workday', 'icims', 'workable',
  'bamboohr', 'join', 'paylocity',
]);
const DENSE_FDS = '10,11';
const DENSE_FENCE = '12';
const LOCK_PATHS_ENV = 'CAREER_OPS_LEASE_LOCK_PATHS';
const FREEZE_MS = 120_000;
const MAX_CAPTURE = 8 * 1024 * 1024;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const LEDGER_READ_VIEWS = Object.freeze([
  { dest: 'portals.yml', legacy: 'portals.yml', flat: 'portals.yml' },
  { dest: 'data/scan-history.tsv', legacy: 'data/scan-history.tsv', flat: 'scan-history.tsv' },
  { dest: 'data/pipeline.md', legacy: 'data/pipeline.md', flat: 'pipeline.md' },
  { dest: 'data/blacklist.md', legacy: 'data/blacklist.md', flat: 'blacklist.md' },
]);
const FORBIDDEN_CALLER_ENV = new Set([
  'CAREER_OPS_ROOT',
  'CAREER_OPS_DATA_DIR',
  'CAREER_OPS_PORTALS',
  'CAREER_OPS_PIPELINE',
  'CAREER_OPS_SCAN_HISTORY',
  'CAREER_OPS_NATIVE_MANIFEST',
]);

function childError(message, cause) {
  const error = new Error(`E_CHILD_RESULT: ${message}`);
  error.name = 'ChildResultError';
  error.code = E_CHILD_RESULT;
  if (cause !== undefined) error.cause = cause;
  return error;
}

function leaseError(message) {
  const error = new Error(`E_LEASE_FDS: ${message}`);
  error.name = 'LeaseFdError';
  error.code = E_LEASE_FDS;
  return error;
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function realDir(value, label) {
  let real;
  try {
    real = fs.realpathSync(value);
    if (!fs.statSync(real).isDirectory()) throw new Error('not a directory');
  } catch (error) {
    throw childError(`${label} is not a usable directory: ${value}`, error);
  }
  return real;
}

function isInside(child, parent) {
  const rel = path.relative(parent, child);
  return rel !== '' && rel !== '..' && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel);
}

function pathIdentity(stat) {
  const dev = BigInt(stat.dev);
  const major = Number((dev >> 8n) & 0xfffn);
  const minor = Number((dev & 0xffn) | ((dev >> 12n) & ~0xffn));
  return { major, minor, ino: stat.ino };
}

function fdCarriesFlock(fd, expected) {
  let text;
  try {
    text = fs.readFileSync(`/proc/self/fdinfo/${fd}`, 'utf8');
  } catch (error) {
    throw leaseError(`cannot read fdinfo for descriptor ${fd}`, error);
  }
  const want = pathIdentity(expected);
  for (const line of text.split('\n')) {
    const match = /^lock:\s+\d+:\s+FLOCK\s+\S+\s+\S+\s+\d+\s+([0-9a-fA-F]+):([0-9a-fA-F]+):(\d+)/.exec(line);
    if (!match) continue;
    if (
      Number.parseInt(match[1], 16) === want.major &&
      Number.parseInt(match[2], 16) === want.minor &&
      Number(match[3]) === want.ino
    ) return true;
  }
  return false;
}

function expectedLockInode(file) {
  let stat;
  try {
    stat = fs.statSync(file);
  } catch (error) {
    throw leaseError(`expected lock file is missing: ${file}`, error);
  }
  if (!stat.isFile()) throw leaseError(`expected lock is not a regular file: ${file}`);
  return stat;
}

/**
 * Prove the frozen A3 descriptor layout and the kernel FLOCK on each inherited
 * open file description. `expected` is {ats,curated,fence} canonical paths.
 * No default paths and no unlocked fallback.
 */
export function verifyLeaseFds(env, expected) {
  const fdTokens = env?.['CAREER_OPS_LEASE_FDS'];
  const fenceToken = env?.['CAREER_OPS_LEASE_FENCE_FD'];
  if (fdTokens !== DENSE_FDS) {
    throw leaseError(`lease descriptor tokens are not the dense ${DENSE_FDS} pair`);
  }
  if (fenceToken !== DENSE_FENCE) {
    throw leaseError(`group fence token is not ${DENSE_FENCE}`);
  }
  const fds = leaseFdNumbers(env);
  const fence = leaseFenceFd(env);
  if (fds.length !== 2 || fds[0] !== 10 || fds[1] !== 11 || fence !== 12) {
    throw leaseError('parsed lease descriptors do not match the dense layout');
  }
  if (!isPlainObject(expected)) throw leaseError('canonical lease lock paths were not supplied');
  for (const key of ['ats', 'curated', 'fence']) {
    if (typeof expected[key] !== 'string' || !path.isAbsolute(expected[key])) {
      throw leaseError(`canonical ${key} lock path is missing`);
    }
  }
  const stats = {
    ats: expectedLockInode(expected.ats),
    curated: expectedLockInode(expected.curated),
    fence: expectedLockInode(expected.fence),
  };
  const ids = new Set(Object.values(stats).map((stat) => {
    const id = pathIdentity(stat);
    return `${id.major}:${id.minor}:${id.ino}`;
  }));
  if (ids.size !== 3) throw leaseError('ATS, curated and group-fence locks are not distinct inodes');
  for (const [fd, stat, label] of [
    [10, stats.ats, 'ATS'],
    [11, stats.curated, 'curated'],
    [12, stats.fence, 'group fence'],
  ]) {
    let fdStat;
    try {
      fdStat = fs.fstatSync(fd);
    } catch (error) {
      throw leaseError(`descriptor ${fd} (${label}) is not open`, error);
    }
    if (!fdStat.isFile()) throw leaseError(`descriptor ${fd} (${label}) is not a lock file`);
    if (!fdCarriesFlock(fd, stat)) {
      throw leaseError(`descriptor ${fd} does not hold a FLOCK on the ${label} lock inode`);
    }
  }
  return { fds: [10, 11], fence: 12 };
}

function validateUnit(unit) {
  if (!isPlainObject(unit)) throw childError('unit must be an object');
  if (!NATIVE_SOURCES.includes(unit.source)) {
    throw childError(`unsupported native source ${JSON.stringify(unit.source)}`);
  }
  if (unit.kind === 'feed') {
    if (unit.source !== 'workable') throw childError('only Workable may use a feed unit');
    if (!Array.isArray(unit.entries) || unit.entries.length !== 0) {
      throw childError('a Workable feed unit must have entries: []');
    }
  } else if (unit.kind !== 'native') {
    throw childError(`unit kind ${JSON.stringify(unit.kind)} is not native or feed`);
  }
  if (typeof unit.id !== 'string' || unit.id.length === 0) {
    throw childError('unit id must be a non-empty string');
  }
  if (!Number.isInteger(unit.windowDays) || unit.windowDays < 1) {
    throw childError('unit windowDays must be a positive integer');
  }
  if (unit.kind === 'native' && !Array.isArray(unit.entries)) {
    throw childError('unit entries must be an array');
  }
  return unit;
}

function unitDirName(unit) {
  const hash = createHash('sha256').update(unit.id, 'utf8').digest('hex').slice(0, 16);
  const source = unit.source.replace(/[^a-z0-9-]/gi, '');
  return `${source}-${hash}`;
}

function ensurePlainDir(dir) {
  let stat = null;
  try {
    stat = fs.lstatSync(dir);
  } catch (error) {
    if (error.code !== 'ENOENT') throw childError(`cannot inspect private path ${dir}`, error);
  }
  if (stat) {
    if (stat.isSymbolicLink()) throw childError(`wrong symlink at private path: ${dir}`);
    if (!stat.isDirectory()) throw childError(`private path is not a directory: ${dir}`);
    return dir;
  }
  try {
    fs.mkdirSync(dir, { recursive: true });
  } catch (error) {
    throw childError(`cannot create private directory ${dir}`, error);
  }
  return dir;
}

function prepareOutputDir(runDir, unit, expectedRun) {
  if (typeof runDir !== 'string' || runDir.length === 0) {
    throw childError('ctx.runDir is required for isolated native outputs');
  }
  const realRun = realDir(runDir, 'ctx.runDir');
  if (expectedRun != null) {
    const expected = realDir(expectedRun, 'ctx.realRunDir');
    if (realRun !== expected) {
      throw childError(`wrong symlink target for run directory: ${realRun} != ${expected}`);
    }
  }
  const base = ensurePlainDir(path.join(realRun, 'native'));
  return ensurePlainDir(path.join(base, unitDirName(unit)));
}

function preparePrivateRoot(outDir) {
  const root = ensurePlainDir(path.join(outDir, 'root'));
  ensurePlainDir(path.join(root, 'data'));
  ensurePlainDir(path.join(root, 'data', 'cache'));
  ensurePlainDir(path.join(root, 'data', 'cache', 'ats-companies'));
  return root;
}

function linkLedgerViews(privateRoot, sourceRoot, { flat = false, includePortals = false } = {}) {
  const links = {};
  for (const view of LEDGER_READ_VIEWS) {
    // portals.yml is always a regular pinned snapshot, never a read-view
    // symlink. Keeping it out of this loop also means a retry does not need
    // the mutable live policy source to exist.
    if (view.dest === 'portals.yml' && !includePortals) continue;
    const target = path.join(sourceRoot, flat ? view.flat : view.legacy);
    let targetReal = null;
    try {
      targetReal = fs.realpathSync(target);
      if (!fs.statSync(targetReal).isFile()) throw new Error('not a file');
    } catch (error) {
      if (error.code !== 'ENOENT') {
        throw childError(`canonical ledger view is unusable: ${target}`, error);
      }
    }
    const dest = path.join(privateRoot, view.dest);
    ensurePlainDir(path.dirname(dest));
    let stat = null;
    try {
      stat = fs.lstatSync(dest);
    } catch (error) {
      if (error.code !== 'ENOENT') throw childError(`cannot inspect ledger view ${dest}`, error);
    }
    if (targetReal === null) {
      // The source is genuinely absent. Any pre-existing destination is an
      // unverified/staged view and must fail closed before transport.
      if (stat) {
        throw childError(`preexisting ledger read view for an absent source: ${dest}`);
      }
      continue;
    }
    if (stat) {
      if (!stat.isSymbolicLink()) throw childError(`ledger read view is not a symlink: ${dest}`);
      let current;
      try {
        current = fs.realpathSync(dest);
      } catch (error) {
        throw childError(`ledger read view does not resolve: ${dest}`, error);
      }
      if (current !== targetReal) throw childError(`ledger read view points elsewhere: ${dest}`);
    } else {
      try {
        fs.symlinkSync(targetReal, dest);
      } catch (error) {
        throw childError(`cannot create ledger read view ${dest}`, error);
      }
    }
    links[view.dest] = dest;
  }
  return links;
}

function assertProjectionTargets(privateRoot, unit) {
  const targets = [path.join(privateRoot, 'manifest.json')];
  if (unit.kind === 'native') {
    targets.push(path.join(privateRoot, 'data', 'cache', 'ats-companies', `${unit.source}.json`));
  }
  for (const target of targets) {
    let stat = null;
    try {
      stat = fs.lstatSync(target);
    } catch (error) {
      if (error.code !== 'ENOENT') throw childError(`cannot inspect projection target ${target}`, error);
    }
    if (stat && stat.isSymbolicLink()) {
      throw childError(`projection target is a symlink and will not be overwritten: ${target}`);
    }
  }
}

function callerEnv(ctx) {
  const env = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (!key.startsWith('CAREER_OPS_') || key.startsWith('CAREER_OPS_LEASE_')) env[key] = value;
  }
  for (const [key, value] of Object.entries(ctx.env || {})) {
    if (key.startsWith('CAREER_OPS_LEASE_')) continue;
    if (FORBIDDEN_CALLER_ENV.has(key)) continue;
    env[key] = value;
  }
  return env;
}

/**
 * Install the exact policy bytes the scanner will read as a regular private
 * file. The coordinator passes an immutable snapshot under its run directory;
 * direct callers without one get a one-time copy of the resolved canonical
 * file. Either way the child reads this file, not a mutable ledger symlink, so
 * an A -> B -> A edit around the child cannot change what was executed.
 */
function snapshotGateActive(bytes) {
  try {
    const config = loadYaml(bytes.toString('utf8'));
    return Boolean(buildDomainFilter(config?.domain_filter));
  } catch {
    return false;
  }
}

function installPortalsSnapshot(privateRoot, snapshotPath, canonicalRoot) {
  const dest = path.join(privateRoot, 'portals.yml');
  let stat = null;
  try {
    stat = fs.lstatSync(dest);
  } catch (error) {
    if (error.code !== 'ENOENT') throw childError(`cannot inspect policy snapshot target ${dest}`, error);
  }

  const existingSnapshot = () => {
    if (!stat) return null;
    if (stat.isSymbolicLink()) {
      // A pre-U7 attempt may have left a read view. It is private state, never
      // a canonical ledger file, and cannot be trusted as a pinned snapshot.
      throw childError(`unverified policy read view remains in the run directory: ${dest}`);
    }
    if (!stat.isFile()) throw childError(`policy snapshot target is not a regular file: ${dest}`);
    let current;
    try {
      current = fs.readFileSync(dest);
    } catch (error) {
      throw childError(`cannot read existing policy snapshot ${dest}`, error);
    }
    return {
      path: dest,
      hash: policySnapshotHash(current),
      gateActive: snapshotGateActive(current),
      bytes: current,
    };
  };

  let source = snapshotPath;
  if (source == null) {
    const canonical = path.join(canonicalRoot, 'portals.yml');
    if (!fs.existsSync(canonical)) {
      // No source to copy. A retry may still reuse the regular snapshot this
      // unit wrote on an earlier attempt; a stale symlink fails closed.
      const existing = existingSnapshot();
      if (existing) return existing;
      return null;
    }
    source = canonical;
  }
  let bytes;
  try {
    const sourceStat = fs.lstatSync(source);
    if (!sourceStat.isFile()) throw new Error('policy snapshot is not a regular file');
    bytes = fs.readFileSync(source);
  } catch (error) {
    throw childError(`policy snapshot is unusable: ${source}`, error);
  }

  if (stat?.isSymbolicLink()) {
    // Older runs created a read view here. It is private state, never a
    // canonical ledger file, so replacing the link with the snapshot is safe.
    fs.unlinkSync(dest);
    stat = null;
  } else if (stat) {
    const existing = existingSnapshot();
    if (!existing.bytes.equals(bytes)) {
      throw childError(`policy snapshot changed inside the run directory: ${dest}`);
    }
    return existing;
  }
  try {
    fs.writeFileSync(dest, bytes, { flag: 'wx', mode: 0o600 });
  } catch (error) {
    throw childError(`cannot write private policy snapshot ${dest}`, error);
  }
  return { path: dest, hash: policySnapshotHash(bytes), gateActive: snapshotGateActive(bytes) };
}

function auditedImplementationDigest(root) {
  try {
    const digest = scannerImplementationDigest(root);
    return digest === AUDITED_SCANNER_DIGEST ? digest : null;
  } catch {
    return null;
  }
}

/**
 * Board-domain proof for this scan result. It is emitted only when the stock
 * summary says its gate was active, the exact policy snapshot is known, the
 * executed implementation matches the reviewed pin, and the offers came from
 * the audited directory cohort (see contracts.mjs). Workday/iCIMS fallback
 * offers therefore never receive proof, and history seeds are refused.
 */
function boardDomainProof(unit, summary, policyHash, scannerDigest, snapshotGate) {
  if (unit.kind !== 'native') return null;
  if (summary?.domainFilterActive !== true || snapshotGate !== true) return null;
  // The main directory sweep names its offers "<source>-full". The opt-in
  // history-seed pass uses a different suffix, so refuse to certify it even if
  // a caller ever enables that pass.
  if (!Array.isArray(summary.offers)
    || !summary.offers.every((offer) => offer?.source === `${unit.source}-full`)) {
    return null;
  }
  return domainProofFor(unit.source, policyHash, scannerDigest);
}

function scannerArgv(unit, sinceDays = unit.windowDays) {
  return [
    '--dry-run', '--json',
    '--ats', unit.source,
    '--since', String(sinceDays),
    '--include-undated',
  ];
}

const DAY_MS = 86_400_000;
// Explicit conservative launch bound: one day absorbs day-boundary rounding and
// one day covers child startup/scheduling latency after the relative value is
// computed. The incremental narrower path is disabled, so over-scanning is the
// safe choice.
const LAUNCH_MARGIN_DAYS = 2;

/**
 * The stock scanner computes its cutoff from Date.now() at child startup and
 * accepts only a relative day count. Every enabled shard (initial or resumed)
 * gets the pinned admission start; at launch we add whole elapsed days plus the
 * explicit launch margin so the child's absolute cutoff cannot move forward.
 * This is per launched child and never rewrites the pinned unit assignment.
 */
function effectiveSinceDays(unit, ctx) {
  const startMs = Date.parse(String(ctx?.pinnedWindowStart ?? ''));
  if (!Number.isFinite(startMs)) return unit.windowDays;
  const now = typeof ctx?.clock === 'function' ? ctx.clock() : Date.now();
  if (!Number.isFinite(now)) return unit.windowDays;
  const elapsed = now - startMs;
  if (!(elapsed >= 0)) return unit.windowDays;
  return unit.windowDays + Math.floor(elapsed / DAY_MS) + LAUNCH_MARGIN_DAYS;
}

export function projectStockOffers(summary, unit) {
  return summary.offers.map((offer) => ({
    company: offer.company,
    title: offer.title,
    url: offer.url,
    employerUrl: null,
    req: null,
    reqAuthority: null,
    location: offer.location ?? null,
    postedAt: offer.postedAt ?? null,
    description: null,
    source: unit.source,
    board: null,
    geo: offer.geographyEvidence ?? null,
    nativeKept: true,
  }));
}

function validateJobs(jobs, unit) {
  if (!Array.isArray(jobs)) throw childError('projector did not return an array');
  for (const job of jobs) {
    if (!isPlainObject(job)) throw childError('projected job is not an object');
    for (const field of ['company', 'title', 'url']) {
      if (typeof job[field] !== 'string' || job[field].length === 0) {
        throw childError(`projected job is missing ${field}`);
      }
    }
    if (job.source !== unit.source) throw childError('projected job has the wrong source');
    if (job.nativeKept !== true) throw childError('projected job is not marked nativeKept');
  }
  return jobs;
}

function normalizedSources(summary) {
  const sources = summary.sources;
  if (typeof sources === 'string') return [sources];
  if (Array.isArray(sources) && sources.every((source) => typeof source === 'string')) return sources;
  return null;
}

function effectiveDay(unit) {
  const raw = String(unit.epoch ?? '');
  if (DATE_RE.test(raw)) return raw;
  if (/^\d+$/.test(raw)) {
    const ms = Number(raw) * 1000;
    if (Number.isFinite(ms)) return new Date(ms).toISOString().slice(0, 10);
  }
  return null;
}

/**
 * The scanner reports the local day it actually ran. A resumed unit keeps its
 * pinned assignment day in `epoch`; the caller supplies the real collection day
 * so resume after local midnight does not look like a mismatched scan.
 */
function collectionDay(unit, ctx) {
  const forced = ctx?.collectionDay;
  if (forced !== undefined && forced !== null) {
    if (typeof forced !== 'string' || !DATE_RE.test(forced)) {
      throw childError('ctx.collectionDay must be YYYY-MM-DD');
    }
    return forced;
  }
  return effectiveDay(unit);
}

function datasetStatusReasons(status) {
  if (status == null) return [];
  if (!isPlainObject(status)) throw childError('scanner datasetStatus is not an object');
  const reasons = [];
  for (const [source, value] of Object.entries(status)) {
    if (!['ok', 'stale', 'empty'].includes(value)) {
      throw childError(`scanner datasetStatus for ${source} is invalid: ${JSON.stringify(value)}`);
    }
    if (value !== 'ok') reasons.push(`datasetStatus:${source}:${value}`);
  }
  return reasons;
}

function validateSummary(summary, unit, collectionDayValue, sinceDays) {
  if (!isPlainObject(summary)) throw childError('scanner stdout is not a JSON object');
  const sources = normalizedSources(summary);
  if (!sources) throw childError('scanner result has no source list');
  if (sources.length !== 1 || sources[0] !== unit.source) {
    throw childError(`scanner covered ${sources.join(',') || '(none)'}, expected ${unit.source}`);
  }
  if (summary.sinceDays != null && summary.sinceDays !== sinceDays) {
    throw childError(`scanner window ${summary.sinceDays} does not match launched window ${sinceDays}`);
  }
  // The runner passes the actual collection day explicitly; unit.epoch stays
  // the pinned assignment day for resume/replay artifacts.
  if (summary.date != null && collectionDayValue != null && summary.date !== collectionDayValue) {
    throw childError(`scanner effective day ${summary.date} does not match unit day ${collectionDayValue}`);
  }
  if (!Array.isArray(summary.offers)) throw childError('scanner result has no offers array');
  if (Number.isInteger(summary.postingsKept) && summary.postingsKept !== summary.offers.length) {
    throw childError('scanner offers length disagrees with postingsKept');
  }
  for (const field of ['companiesAvailable', 'companiesScanned', 'cappedBoards', 'unreachableBoards']) {
    if (summary[field] != null && (!Number.isInteger(summary[field]) || summary[field] < 0)) {
      throw childError(`scanner ${field} is not a non-negative integer`);
    }
  }
  if (
    Number.isInteger(summary.companiesAvailable) &&
    Number.isInteger(summary.companiesScanned) &&
    summary.companiesScanned > summary.companiesAvailable
  ) {
    throw childError('scanner companiesScanned exceeds companiesAvailable');
  }
  datasetStatusReasons(summary.datasetStatus);
  return summary;
}

function partialReasons(summary, exitCode) {
  const reasons = datasetStatusReasons(summary?.datasetStatus);
  if (summary?.stoppedEarly === true) reasons.push('stoppedEarly');
  if (summary?.stoppedByOutage === true) reasons.push('stoppedByOutage');
  if (summary?.capHit === true) reasons.push('capHit');
  if (Number.isInteger(summary?.cappedBoards) && summary.cappedBoards > 0) reasons.push('cappedBoards');
  if (Number.isInteger(summary?.unreachableBoards) && summary.unreachableBoards > 0) {
    reasons.push('unreachableBoards');
  }
  if (Number.isInteger(exitCode) && exitCode !== 0) reasons.push(`exit:${exitCode}`);
  return reasons;
}

function transportMetrics(summary) {
  const transport = summary?.transport;
  if (!transport || typeof transport !== 'object') {
    return { requests: null, retries: null, http429: null, wireBytes: null, retryAfterMs: null };
  }
  const statuses = isPlainObject(transport.statuses) ? transport.statuses : {};
  const bytes = isPlainObject(transport.bytes) ? transport.bytes : {};
  const known = Number.isFinite(bytes.complete_known) ? bytes.complete_known : null;
  const partial = Number.isFinite(bytes.partial_observed) ? bytes.partial_observed : null;
  const unknown = Number.isInteger(bytes.unknown_requests) ? bytes.unknown_requests : 0;
  let wireBytes = null;
  if (unknown === 0 && (known !== null || partial !== null)) {
    wireBytes = (known ?? 0) + (partial ?? 0);
  }
  return {
    requests: Number.isInteger(transport.attempts) ? transport.attempts : null,
    retries: Number.isInteger(transport.retries_inferred) ? transport.retries_inferred : null,
    http429: Number.isInteger(statuses['429']) ? statuses['429'] : 0,
    wireBytes,
    retryAfterMs: Number.isInteger(transport.retry_after_ms) ? transport.retry_after_ms : null,
  };
}

function readObserverSummary(file) {
  if (!file) return null;
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return null;
  }
}

function parseFinalJson(stdout) {
  const text = String(stdout ?? '').trim();
  if (text.length === 0) throw childError('scanner produced no final JSON');
  try {
    return JSON.parse(text);
  } catch (error) {
    throw childError('scanner stdout is not one valid JSON document', error);
  }
}

function runChild({ spawnFn, command, argv, options, timeoutMs }) {
  return new Promise((resolve, reject) => {
    let child;
    try {
      child = spawnFn(command, argv, options);
    } catch (error) {
      reject(childError('cannot launch the observer', error));
      return;
    }
    let stdout = '';
    let stderr = '';
    let truncated = false;
    let settled = false;
    let timer = null;
    let killTimer = null;
    const take = (chunk) => {
      if (stdout.length + stderr.length >= MAX_CAPTURE) {
        truncated = true;
        return;
      }
      return chunk.toString();
    };
    child.stdout?.on('data', (chunk) => {
      const text = take(chunk);
      if (text) stdout += text.slice(0, MAX_CAPTURE);
    });
    child.stderr?.on('data', (chunk) => {
      const text = take(chunk);
      if (text) stderr += text.slice(0, MAX_CAPTURE);
    });
    const finish = (value) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (killTimer) clearTimeout(killTimer);
      resolve(value);
    };
    child.once('error', (error) => finish({ error, stdout, stderr, truncated }));
    child.once('close', (code, signal) => finish({ code, signal, stdout, stderr, truncated }));
    if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
      timer = setTimeout(() => {
        try { child.kill?.('SIGTERM'); } catch { /* already gone */ }
        killTimer = setTimeout(() => {
          try { child.kill?.('SIGKILL'); } catch { /* already gone */ }
        }, 5000);
        killTimer.unref?.();
      }, timeoutMs);
      timer.unref?.();
    }
  });
}

function cooldownFor(metrics, abnormal, state) {
  if (metrics.http429 != null && metrics.http429 > 0) {
    const retryAfterMs = metrics.retryAfterMs;
    return {
      kind: 'http-429',
      retryAfterMs,
      deferUntilNextDaily: retryAfterMs == null || retryAfterMs > FREEZE_MS || state !== 'complete',
    };
  }
  if (abnormal) {
    return { kind: 'abnormal-exit', retryAfterMs: null, deferUntilNextDaily: true };
  }
  return null;
}

function failedEvent(unit, wallMs, reason, metrics) {
  return {
    unitId: unit?.id ?? '',
    source: unit?.source ?? '',
    state: 'failed',
    reason,
    wallMs: Math.max(0, Math.round(wallMs)),
    boards: null,
    requests: metrics?.requests ?? null,
    retries: metrics?.retries ?? null,
    http429: metrics?.http429 ?? null,
    wireBytes: metrics?.wireBytes ?? null,
    candidates: null,
    added: 0,
    apiUsd: 0,
    rateLimited: (metrics?.http429 ?? 0) > 0,
    cooldown: cooldownFor(metrics || {}, true, 'failed'),
  };
}

function guardInjection(ctx) {
  const guard = ctx?.guard;
  if (!isPlainObject(guard) || typeof guard.project !== 'function'
    || typeof guard.verifyProjection !== 'function' || typeof guard.preload !== 'string') {
    throw childError('B5 guard injection {project,verifyProjection,preload} is required');
  }
  let preload;
  try {
    preload = fs.realpathSync(guard.preload);
    if (!fs.statSync(preload).isFile()) throw new Error('not a file');
  } catch (error) {
    throw childError(`B5 guard preload is not usable: ${guard.preload}`, error);
  }
  return { project: guard.project, verifyProjection: guard.verifyProjection, preload };
}

function assertProjection(projected, privateRoot, unit) {
  if (!isPlainObject(projected) || !isPlainObject(projected.manifest)
    || typeof projected.projectionHash !== 'string') {
    throw childError('B5 project() did not return a manifest and projectionHash');
  }
  let manifestPath;
  try {
    manifestPath = fs.realpathSync(projected.manifestPath);
  } catch (error) {
    throw childError('B5 project() did not create its manifest', error);
  }
  if (!isInside(manifestPath, privateRoot)) {
    throw childError('B5 manifest path escaped the private root');
  }
  if (projected.datasetPath != null) {
    let datasetPath;
    try {
      datasetPath = fs.realpathSync(projected.datasetPath);
    } catch (error) {
      throw childError('B5 projected dataset is missing', error);
    }
    if (!isInside(datasetPath, privateRoot)) {
      throw childError('B5 dataset path escaped the private root');
    }
  }
  if (unit.kind === 'native' && projected.datasetPath == null) {
    throw childError('B5 project() omitted the native dataset projection');
  }
  return manifestPath;
}

/**
 * Collect one native or Workable feed unit. See the file header for the
 * managed-descriptor proof, private root and B5 guard contract.
 */
export async function collectNative(ctx, unit) {
  const started = Date.now();
  let metrics = { requests: null, retries: null, http429: null, wireBytes: null, retryAfterMs: null };
  let observerSummaryPath = null;
  try {
    validateUnit(unit);
    if (!isPlainObject(ctx)) throw childError('ctx must be an object');
    const root = realDir(ctx.root, 'ctx.root');
    if (ctx.realRoot != null && realDir(ctx.realRoot, 'ctx.realRoot') !== root) {
      throw childError(`wrong symlink target for scanner root: ${root} != ${realDir(ctx.realRoot, 'ctx.realRoot')}`);
    }
    if (!isPlainObject(ctx.lease)) throw childError('ctx.lease lock paths are required');
    const realData = realDir(ctx.lease.realData, 'ctx.lease.realData');
    if (typeof ctx.lease.curatedLock !== 'string'
      || path.basename(ctx.lease.curatedLock) !== '.scan.lock') {
      throw childError('ctx.lease.curatedLock must name .scan.lock');
    }
    const curatedDir = realDir(path.dirname(ctx.lease.curatedLock), 'curated lock directory');
    const lockPaths = {
      ats: path.join(realData, '.scan-ats.lock'),
      curated: path.join(curatedDir, '.scan.lock'),
      fence: path.join(realData, 'ingest-v1', 'leases', 'group.fence'),
    };
    verifyLeaseFds(process.env, lockPaths);

    const outDir = prepareOutputDir(ctx.runDir, unit, ctx.realRunDir);
    const privateRoot = preparePrivateRoot(outDir);
    // The coordinator supplies an explicit flat real-data ledger root separate
    // from the scanner checkout. Older direct callers keep the nested
    // ctx.dataRoot layout. There is no fallback to the checkout when an
    // explicit ledger root was passed.
    const explicitLedgerRoot = ctx.ledgerDataRoot === undefined || ctx.ledgerDataRoot === null
      ? null : realDir(ctx.ledgerDataRoot, 'ctx.ledgerDataRoot');
    const canonicalRoot = explicitLedgerRoot ?? realDir(ctx.dataRoot || realData, 'canonical data root');
    linkLedgerViews(privateRoot, canonicalRoot, { flat: explicitLedgerRoot !== null });
    assertProjectionTargets(privateRoot, unit);
    // Replace the mutable portal read view with the exact snapshot bytes the
    // coordinator pinned (or a one-time copy for direct callers). The scanner
    // reads this regular file, so the proof hash is stable across A -> B -> A.
    const policy = installPortalsSnapshot(privateRoot, ctx.portalsSnapshot ?? null, canonicalRoot);
    const scannerDigest = auditedImplementationDigest(root);

    const env = callerEnv(ctx);
    env.CAREER_OPS_ROOT = privateRoot;
    env.CAREER_OPS_PORTALS = policy?.path ?? path.join(privateRoot, 'portals.yml');
    env.CAREER_OPS_SCAN_HISTORY = path.join(privateRoot, 'data', 'scan-history.tsv');
    env.CAREER_OPS_PIPELINE = path.join(privateRoot, 'data', 'pipeline.md');
    env[LOCK_PATHS_ENV] = JSON.stringify(lockPaths);
    delete env.CAREER_OPS_DATA_DIR;
    delete env.CAREER_OPS_NATIVE_MANIFEST;

    if (unit.source === 'paylocity') {
      const floor = Math.max(400, Number(ctx.config?.paylocity?.minDispatchSpacingMs) || 0);
      env.CAREER_OPS_PAYLOCITY_MIN_INTERVAL_MS = String(floor);
    }

    const guard = guardInjection(ctx);
    let projected;
    try {
      projected = guard.project(privateRoot, unit);
    } catch (error) {
      if (typeof error?.code === 'string' && error.code.startsWith('E_')) {
        error.event = failedEvent(unit, Date.now() - started, error.code, metrics);
        throw error;
      }
      throw childError('B5 project() refused the unit', error);
    }
    const manifestPath = assertProjection(projected, privateRoot, unit);
    let verified;
    try {
      verified = guard.verifyProjection(privateRoot, unit);
    } catch (error) {
      if (typeof error?.code === 'string' && error.code.startsWith('E_')) {
        error.event = failedEvent(unit, Date.now() - started, error.code, metrics);
        throw error;
      }
      throw childError('B5 verifyProjection() refused the projection', error);
    }
    if (!isPlainObject(verified) || verified.v !== 1) {
      throw childError('B5 verifyProjection() did not return a versioned manifest');
    }
    env.CAREER_OPS_NATIVE_MANIFEST = manifestPath;
    env.CAREER_OPS_NATIVE_DATA_ROOT = fs.realpathSync(privateRoot);
    env.CAREER_OPS_NATIVE_EXPECT_UNIT_ID = unit.id;
    env.CAREER_OPS_NATIVE_EXPECT_INPUT_HASH = unit.inputHash;
    env.CAREER_OPS_NATIVE_EXPECT_DIGEST = projected.projectionHash;
    env.CAREER_OPS_NATIVE_EXPECT_SOURCE = unit.source;

    const stdio = forwardLeaseFds(['ignore', 'pipe', 'pipe'], env);
    const observer = ctx.observer || DEFAULT_OBSERVER;
    const observerReal = fs.realpathSync(observer);
    observerSummaryPath = path.join(outDir, 'observer.json');
    // Compute immediately before launch: the stock child derives its cutoff
    // from Date.now() when it starts, not when the coordinator admitted work.
    const sinceDays = effectiveSinceDays(unit, ctx);
    const argv = [
      observerReal,
      '--root', root,
      '--out', observerSummaryPath,
      '--quiet',
      '--preload', guard.preload,
      '--',
      ...scannerArgv(unit, sinceDays),
    ];

    const child = await runChild({
      spawnFn: ctx.spawn || nodeSpawn,
      command: process.execPath,
      argv,
      options: { cwd: ctx.cwd || root, env, stdio },
      timeoutMs: ctx.timeoutMs,
    });
    metrics = transportMetrics(readObserverSummary(observerSummaryPath));
    if (child.error) {
      const error = childError('observer child failed to start', child.error);
      error.event = failedEvent(unit, Date.now() - started, E_CHILD_RESULT, metrics);
      throw error;
    }

    const summary = validateSummary(parseFinalJson(child.stdout), unit, collectionDay(unit, ctx), sinceDays);
    const projector = ctx.projector || projectStockOffers;
    let jobs;
    try {
      jobs = validateJobs(projector(summary, unit), unit);
    } catch (error) {
      if (error?.code === E_CHILD_RESULT) throw error;
      const wrapped = childError('injected projector failed', error);
      wrapped.event = failedEvent(unit, Date.now() - started, E_CHILD_RESULT, metrics);
      throw wrapped;
    }
    // The collector is the trusted seam: it owns the scanner summary, the
    // source cohort and the gate input, so it overwrites any projector-supplied
    // proof and removes one when this result cannot prove admission.
    const proof = boardDomainProof(
      unit, summary, policy?.hash ?? null, scannerDigest, policy?.gateActive === true,
    );
    for (const job of jobs) {
      if (proof) job.domainProof = { ...proof };
      else delete job.domainProof;
    }

    const reasons = partialReasons(summary, child.code);
    const abnormal = child.signal != null || child.code !== 0;
    if (child.signal) reasons.push(`signal:${child.signal}`);
    const state = reasons.length > 0 ? 'partial' : 'complete';
    const event = {
      unitId: unit.id,
      source: unit.source,
      state,
      reason: reasons.length > 0 ? reasons.join('+') : 'complete',
      wallMs: Math.max(0, Math.round(Date.now() - started)),
      // Additive telemetry beyond the fixed Event contract (validators allow
      // extra fields); lets the report show the actual launched window.
      sinceDays,
      boards: Number.isInteger(summary.companiesScanned) ? summary.companiesScanned : null,
      requests: metrics.requests,
      retries: metrics.retries,
      http429: metrics.http429,
      wireBytes: metrics.wireBytes,
      candidates: summary.offers.length,
      added: 0,
      apiUsd: 0,
      rateLimited: (metrics.http429 ?? 0) > 0,
      cooldown: cooldownFor(metrics, abnormal, state),
    };
    return { jobs, event };
  } catch (error) {
    const metricsNow = metrics || transportMetrics(readObserverSummary(observerSummaryPath));
    if (error?.code === E_CHILD_RESULT) {
      if (!error.event) error.event = failedEvent(unit, Date.now() - started, E_CHILD_RESULT, metricsNow);
      throw error;
    }
    if (error?.event && typeof error.code === 'string' && error.code !== E_LEASE_FDS) {
      throw error;
    }
    const wrapped = childError(error?.message || 'native collection failed', error);
    wrapped.event = failedEvent(unit, Date.now() - started, E_CHILD_RESULT, metricsNow);
    throw wrapped;
  }
}
