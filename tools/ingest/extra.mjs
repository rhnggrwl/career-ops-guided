/**
 * extra.mjs — canonical extra-ATS collection (B7).
 *
 * `collectExtra(ctx, unit)` accepts one already-admitted `extra` Unit, pins the
 * freehire sidecar, runs its boards one at a time with the existing
 * `runBoard`/`mapPosting` mapping, and returns `{jobs,event}`. It never writes
 * a live ledger. The legacy independent `fetch-extra.mjs --write` is retired
 * and fails with `E_USE_PUBLISHER`.
 *
 * Process-invariant notes:
 *   - Every sidecar launch inherits the ATS, curated and group-fence
 *     descriptors through `forwardLeaseFds()`; default stdio 0-2 is not enough.
 *   - The sidecar bytes are read through one opened descriptor, hashed, and
 *     copied to a private executable that is re-hashed before dispatch. A
 *     later swap of the supplied path cannot change what runs.
 *   - Provider timeout overrides come from config `extra.providerTimeoutSeconds`
 *     and are capped by the pinned Go sidecar's own hard 240 s context. The
 *     Node timer can shorten that limit but never extend it; a longer internal
 *     deadline is an upstream sidecar dependency, not a wrapper setting.
 *   - Stale-board cooldown imports the legacy TSV read-only and persists new
 *     observations only under the real `D/extra/stale-boards.tsv`.
 *   - A failed board is never success even when it printed valid JSON first.
 *
 * Public API:
 *   collectExtra(ctx, unit) -> { jobs: Job[], event: Event, limits }
 *   ExtraError.code: E_UNIT | E_PROVIDER | E_TALEO_SHAPE | E_SIDECAR |
 *                    E_STALE_PATH
 *
 * ctx:
 *   fetchCli          explicit path to freehire fetch-cli. Managed collection
 *                     has no default: eligible work without this is E_SIDECAR.
 *                     Empty and stale-only work returns before this is needed.
 *   dataRoot          D (required); stale writes stay under <real D>/extra
 *   stalePath         optional; must resolve to <real D>/extra/stale-boards.tsv
 *   legacyStalePath   read-only legacy TSV (default fetch-extra's DEFAULT_STALE_PATH)
 *   fetchCliSha256    required for every non-canonical path; the literal
 *                     pinned canonical freehire path keeps the fixed reviewed
 *                     anchor. FREEHIRE_FETCH_CLI cannot move that exception.
 *   privateDir        optional parent for the immutable sidecar copy
 *   registry          provider Set/lookup; defaults to the sidecar snapshot
 *   timeoutMs         default per-board timeout
 *   config            validated ingest config (timeout and cooldown policy)
 *   now               millisecond clock for cooldown tests
 *
 * The standalone `coverage/extra-ats/fetch-extra.mjs` CLI keeps its historical
 * default path; this module is the managed path and never borrows that default.
 */

import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { validate } from './contracts.mjs';
import { forwardLeaseFds } from './lease.mjs';
import {
  BUILTIN_REGISTRY,
  DEFAULT_STALE_PATH,
  DEFAULT_TIMEOUT_SECONDS,
  PROVIDER_TIMEOUT_MS,
  STALE_404_DAYS,
  STALE_TIMEOUT_DAYS,
  boardShapeProblem,
  effectiveTimeoutFor,
  loadStaleBoards,
  mapPosting,
  nativeProviderFor,
  recordStale,
  runBoards,
  saveStaleBoards,
  timeoutFor,
} from '../../coverage/extra-ats/fetch-extra.mjs';

export const E_UNIT = 'E_UNIT';
export const E_PROVIDER = 'E_PROVIDER';
export const E_TALEO_SHAPE = 'E_TALEO_SHAPE';
export const E_SIDECAR = 'E_SIDECAR';
export const E_STALE_PATH = 'E_STALE_PATH';

/** Offline anchor for freehire's fetch-cli. */
export const FETCH_CLI_SHA256 = '8f76ea3730d00be02e3769198da70d161359111474fa2715df35089a0aac7f2a';

/**
 * Literal canonical production path for the digest exception. This must not
 * follow `FREEHIRE_FETCH_CLI`; the standalone adapter owns that environment
 * default, while managed collection matches U2's fixed canonical path.
 */
export const PINNED_FETCH_CLI = '/tmp/opencode/freehire/fetch-cli';

/**
 * The pinned Go sidecar creates its own 4-minute context (cmd/fetch-cli). The
 * Node timer cannot extend it; longer provider budgets are therefore only an
 * upstream dependency, never something this wrapper can grant.
 */
export const SIDECAR_INTERNAL_TIMEOUT_MS = 240_000;

const DAY_MS = 86_400_000;
const PRIVATE_BASE = fs.existsSync('/tmp/opencode') ? '/tmp/opencode' : os.tmpdir();

export class ExtraError extends Error {
  constructor(code, message) {
    super(`${code}: ${message}`);
    this.name = 'ExtraError';
    this.code = code;
  }
}

const fail = (code, message) => new ExtraError(code, message);

function sha256Bytes(bytes) {
  return createHash('sha256').update(bytes).digest('hex');
}

function sha256File(file) {
  return sha256Bytes(fs.readFileSync(file));
}

/**
 * Every sidecar path must carry an expected digest. The pinned production
 * anchor is fixed and cannot be replaced by a caller-supplied digest. A
 * managed caller must pass the path explicitly; there is no default lookup.
 */
export function resolveExpectedSidecarSha(ctx = {}, fetchCli) {
  if (!fetchCli) throw fail(E_SIDECAR, 'fetch-cli path is required');
  const resolved = path.resolve(fetchCli);
  if (resolved === path.resolve(PINNED_FETCH_CLI)) {
    if (ctx.fetchCliSha256 && String(ctx.fetchCliSha256).toLowerCase() !== FETCH_CLI_SHA256) {
      throw fail(E_SIDECAR, 'production sidecar digest is fixed; override refused');
    }
    return FETCH_CLI_SHA256;
  }
  const expected = ctx.fetchCliSha256;
  if (!expected) throw fail(E_SIDECAR, `expected SHA-256 required for ${resolved}`);
  return String(expected).toLowerCase();
}

/**
 * Verify the bytes from one opened descriptor, then write those same bytes to
 * an immutable private executable and verify the copy before dispatch. A later
 * swap of the supplied path therefore cannot change what executes.
 */
export function prepareSidecar(fetchCli, expectedSha, options = {}) {
  if (!expectedSha) throw fail(E_SIDECAR, 'expected SHA-256 is required');
  if (!fetchCli) throw fail(E_SIDECAR, 'fetch-cli path is required');
  const expected = String(expectedSha).toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(expected)) {
    throw fail(E_SIDECAR, 'expected SHA-256 must be 64 hexadecimal characters');
  }
  let bytes;
  let actual;
  try {
    const configured = fs.lstatSync(fetchCli);
    if (configured.isSymbolicLink()) throw fail(E_SIDECAR, 'fetch-cli must not be a symlink');
    if (!configured.isFile()) throw fail(E_SIDECAR, 'fetch-cli must be a regular file');
  } catch (error) {
    if (error instanceof ExtraError) throw error;
    throw fail(E_SIDECAR, `fetch-cli is unavailable: ${error?.message || error}`);
  }
  try {
    const fd = fs.openSync(fetchCli, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW);
    try {
      if (!fs.fstatSync(fd).isFile()) throw fail(E_SIDECAR, 'fetch-cli is not a regular file');
      bytes = fs.readFileSync(fd);
    } finally {
      fs.closeSync(fd);
    }
  } catch (error) {
    if (error instanceof ExtraError) throw error;
    throw fail(E_SIDECAR, `fetch-cli is unreadable: ${error?.message || error}`);
  }
  actual = sha256Bytes(bytes);
  if (actual !== expected) {
    throw fail(E_SIDECAR, `fetch-cli digest ${actual} does not match ${expected}`);
  }

  const base = options.privateDir ?? PRIVATE_BASE;
  fs.mkdirSync(base, { recursive: true });
  const dir = fs.mkdtempSync(path.join(base, 'extra-sidecar-'));
  const copy = path.join(dir, 'fetch-cli');
  try {
    fs.writeFileSync(copy, bytes, { flag: 'wx', mode: 0o500 });
    fs.chmodSync(copy, 0o500);
    if (sha256File(copy) !== expected) {
      throw fail(E_SIDECAR, 'private sidecar copy digest mismatch');
    }
  } catch (error) {
    fs.rmSync(dir, { recursive: true, force: true });
    throw error instanceof ExtraError ? error : fail(E_SIDECAR, `cannot prepare sidecar: ${error?.message || error}`);
  }
  return {
    path: copy,
    digest: actual,
    dispose() {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

function defaultTimeoutMs(ctx) {
  if (Number.isFinite(ctx.timeoutMs) && ctx.timeoutMs > 0) return ctx.timeoutMs;
  const seconds = ctx.config?.extra?.defaultTimeoutSeconds;
  if (Number.isFinite(seconds) && seconds > 0) return seconds * 1000;
  return DEFAULT_TIMEOUT_SECONDS * 1000;
}

function cooldownDays(kind, config) {
  const policy = config?.extra?.staleBoardCooldown;
  if (kind === 'gone') return policy?.cooldownDays ?? STALE_404_DAYS;
  return policy?.timeoutCooldownDays ?? STALE_TIMEOUT_DAYS;
}

function staleSkipReason(row, config, now) {
  const days = cooldownDays(row.kind, config);
  const ageDays = Math.max(0, Math.floor((now - row.since) / DAY_MS));
  return `${row.provider}/${row.board} stale ${row.kind} cooldown (${ageDays}d of ${days}d)`;
}

function staleIsActive(row, config, now) {
  return now - row.since < cooldownDays(row.kind, config) * DAY_MS;
}

function providerTimeoutMap(config) {
  const map = { ...PROVIDER_TIMEOUT_MS };
  const configured = config?.extra?.providerTimeoutSeconds ?? {};
  for (const [provider, seconds] of Object.entries(configured)) {
    if (Number.isFinite(seconds) && seconds > 0) {
      map[String(provider).toLowerCase()] = seconds * 1000;
    }
  }
  return map;
}

function isSymlink(file) {
  try {
    return fs.lstatSync(file).isSymbolicLink();
  } catch (error) {
    if (error?.code === 'ENOENT') return false;
    throw fail(E_STALE_PATH, `cannot inspect ${file}: ${error?.message || error}`);
  }
}

function realDir(dir, label) {
  let real;
  try {
    real = fs.realpathSync(dir);
  } catch (error) {
    throw fail(E_STALE_PATH, `${label} is unavailable: ${error?.message || error}`);
  }
  try {
    if (!fs.statSync(real).isDirectory()) throw fail(E_STALE_PATH, `${label} is not a directory`);
  } catch (error) {
    if (error instanceof ExtraError) throw error;
    throw fail(E_STALE_PATH, `${label} cannot be inspected: ${error?.message || error}`);
  }
  return real;
}

/**
 * The only writable stale location is <real D>/extra/stale-boards.tsv. A
 * caller-supplied path must resolve to exactly that file; symlinked parents or
 * a symlinked final component are refused. The legacy TSV stays read-only.
 */
export function resolveStalePath(ctx = {}) {
  const dataRoot = ctx.dataRoot ?? ctx.root;
  if (!dataRoot) throw fail(E_STALE_PATH, 'dataRoot is required to persist stale observations');
  const realData = realDir(dataRoot, 'dataRoot');
  const extraDir = path.join(realData, 'extra');
  try {
    const stat = fs.lstatSync(extraDir);
    if (stat.isSymbolicLink() || !stat.isDirectory()) {
      throw fail(E_STALE_PATH, 'D/extra must be a real directory');
    }
  } catch (error) {
    if (error instanceof ExtraError) throw error;
    if (error?.code !== 'ENOENT') {
      throw fail(E_STALE_PATH, `cannot inspect D/extra: ${error?.message || error}`);
    }
    fs.mkdirSync(extraDir, { recursive: true });
  }
  const realExtra = realDir(extraDir, 'D/extra');
  if (realExtra !== extraDir) throw fail(E_STALE_PATH, 'D/extra resolves outside real D');

  const stalePath = path.join(realExtra, 'stale-boards.tsv');
  if (ctx.stalePath) {
    const supplied = path.resolve(ctx.stalePath);
    let parent;
    try {
      parent = fs.realpathSync(path.dirname(supplied));
    } catch (error) {
      throw fail(E_STALE_PATH, `stale path parent is unavailable: ${error?.message || error}`);
    }
    if (parent !== realExtra || path.basename(supplied) !== 'stale-boards.tsv') {
      throw fail(E_STALE_PATH, `stale path must be ${stalePath}`);
    }
    if (isSymlink(supplied)) throw fail(E_STALE_PATH, 'stale path must not be a symlink');
  }
  if (isSymlink(stalePath)) throw fail(E_STALE_PATH, 'stale path must not be a symlink');

  const legacyPath = path.resolve(ctx.legacyStalePath ?? DEFAULT_STALE_PATH);
  let legacyReal = null;
  try {
    legacyReal = fs.realpathSync(legacyPath);
  } catch {
    // A missing legacy observation file is a valid empty input.
  }
  if (legacyPath === stalePath || legacyReal === stalePath) {
    throw fail(E_STALE_PATH, 'legacy stale path must not be the write target');
  }
  if (fs.existsSync(stalePath) && fs.existsSync(legacyPath)) {
    const writeStat = fs.statSync(stalePath);
    const legacyStat = fs.statSync(legacyPath);
    if (writeStat.dev === legacyStat.dev && writeStat.ino === legacyStat.ino) {
      throw fail(E_STALE_PATH, 'legacy stale path must not share the write target inode');
    }
  }
  return { stalePath, legacyPath };
}

function registryFor(ctx) {
  const source = ctx.registry ?? BUILTIN_REGISTRY;
  if (typeof source.has === 'function') {
    return {
      has(value) {
        const lower = String(value).toLowerCase();
        return source.has(value) || (lower !== value && source.has(lower));
      },
    };
  }
  const values = Array.isArray(source) ? source : Object.keys(source);
  return new Set(values.map((value) => String(value).toLowerCase()));
}

function normalizeCandidate(entry, registry) {
  const company = String(entry.company ?? '').trim();
  const provider = String(entry.provider ?? '').trim().toLowerCase();
  const board = String(entry.board ?? '').trim();
  if (!provider) throw fail(E_PROVIDER, `empty provider for ${company || '(unknown company)'}`);
  const native = nativeProviderFor(provider);
  if (native) {
    throw fail(E_PROVIDER, `${provider} is a native provider alias (${native}) and cannot enter the extra lane`);
  }
  if (!registry.has(provider)) {
    throw fail(E_PROVIDER, `unknown extra provider alias: ${provider}`);
  }
  const shape = boardShapeProblem(provider, board);
  if (shape) throw fail(provider === 'taleo' ? E_TALEO_SHAPE : E_PROVIDER, shape);
  return { company, provider, board, origin: 'unit' };
}

function isoPostedAt(value) {
  if (value === undefined || value === null) return null;
  try {
    const date = new Date(value);
    return Number.isFinite(date.getTime()) ? date.toISOString() : null;
  } catch {
    return null;
  }
}

/** Existing mapPosting output plus the canonical Job contract's extra fields. */
function canonicalJob(posting, candidate) {
  const mapped = mapPosting(posting, candidate);
  if (!mapped.title || !mapped.url || !mapped.company) return null;
  const job = {
    company: mapped.company,
    title: mapped.title,
    url: mapped.url,
    employerUrl: null,
    req: null,
    reqAuthority: null,
    location: mapped.location === '' ? null : mapped.location,
    postedAt: isoPostedAt(mapped.postedAt),
    description: mapped.description === '' ? null : mapped.description,
    source: mapped.source || candidate.provider,
    board: candidate.board,
    geo: null,
    nativeKept: false,
  };
  return validate('Job', job);
}

function failureText(result) {
  return `${result.candidate.provider}/${result.candidate.board}: ${result.error}`;
}

/**
 * Collect one extra Unit. No live ledger is touched; new stale observations
 * are the only durable output and live under the run data root.
 */
export async function collectExtra(ctx = {}, unit) {
  if (!ctx || typeof ctx !== 'object' || Array.isArray(ctx)) {
    throw fail(E_UNIT, 'ctx must be an object');
  }
  validate('Unit', unit);
  if (unit.kind !== 'extra') {
    throw fail(E_UNIT, `collectExtra requires an extra Unit (got ${unit.kind})`);
  }

  const registry = registryFor(ctx);
  const seen = new Set();
  const candidates = [];
  for (const entry of unit.entries) {
    const candidate = normalizeCandidate(entry, registry);
    const key = `${candidate.provider}\u0000${candidate.board}`;
    if (seen.has(key)) continue;
    seen.add(key);
    candidates.push(candidate);
  }

  const fetchCli = ctx.fetchCli ? path.resolve(ctx.fetchCli) : null;
  const now = Number.isFinite(ctx.now) ? ctx.now : Date.now();
  const { stalePath, legacyPath } = resolveStalePath(ctx);

  // Legacy records are read-only input. Only the durable D copy is rewritten.
  const allRows = loadStaleBoards(legacyPath, now);
  const persistedRows = loadStaleBoards(stalePath, now);
  for (const [key, row] of persistedRows) allRows.set(key, row);

  const eligible = [];
  const staleSkips = [];
  for (const candidate of candidates) {
    const row = allRows.get(`${candidate.provider}\u0000${candidate.board}`);
    if (row && staleIsActive(row, ctx.config, now)) {
      staleSkips.push(staleSkipReason(row, ctx.config, now));
    } else {
      eligible.push(candidate);
    }
  }

  const defaultMs = defaultTimeoutMs(ctx);
  const providerTimeouts = providerTimeoutMap(ctx.config);
  const usedProviders = [...new Set(candidates.map((candidate) => candidate.provider))];
  const cappedProviders = usedProviders.filter((provider) => (
    timeoutFor({ provider }, defaultMs, providerTimeouts) > SIDECAR_INTERNAL_TIMEOUT_MS
  ));
  const limits = {
    sidecarTimeoutMs: SIDECAR_INTERNAL_TIMEOUT_MS,
    defaultTimeoutMs: Math.min(defaultMs, SIDECAR_INTERNAL_TIMEOUT_MS),
    providerTimeoutMs: Object.fromEntries(usedProviders.map((provider) => [
      provider,
      effectiveTimeoutFor({ provider }, defaultMs, providerTimeouts, SIDECAR_INTERNAL_TIMEOUT_MS),
    ])),
    staleCooldownDays: {
      gone: cooldownDays('gone', ctx.config),
      timeout: cooldownDays('timeout', ctx.config),
    },
  };

  const startedAt = Date.now();
  let sidecar = null;
  let results = [];
  try {
    if (eligible.length > 0) {
      // Empty and stale-only units return above without a sidecar requirement.
      if (!fetchCli) {
        throw fail(
          E_SIDECAR,
          'CAREER_OPS_FETCH_CLI is required for eligible extra work; '
            + 'managed collection has no default fetch-cli path',
        );
      }
      const expected = resolveExpectedSidecarSha(ctx, fetchCli);
      sidecar = prepareSidecar(fetchCli, expected, { privateDir: ctx.privateDir });
      results = await runBoards(eligible, {
        fetchCli: sidecar.path,
        timeoutMs: defaultMs,
        providerTimeouts,
        timeoutCapMs: SIDECAR_INTERNAL_TIMEOUT_MS,
        concurrency: 1,
        stdio: forwardLeaseFds(['ignore', 'pipe', 'pipe']),
      });
    }
  } finally {
    sidecar?.dispose();
  }
  const wallMs = Math.max(0, Date.now() - startedAt);

  let recorded = 0;
  for (const result of results) {
    if (recordStale(persistedRows, result, now)) recorded++;
  }
  if (recorded > 0) saveStaleBoards(stalePath, persistedRows);

  const jobs = [];
  let postings = 0;
  let invalid = 0;
  const failures = [];
  for (const result of results) {
    if (!result.ok) {
      failures.push(failureText(result));
      continue; // failed partial stdout is explicitly not success
    }
    postings += result.postings.length;
    for (const posting of result.postings) {
      const job = canonicalJob(posting, result.candidate);
      if (job) jobs.push(job);
      else invalid++;
    }
  }

  const okBoards = results.length - failures.length;
  const reasonBits = [];
  if (results.length > 0) reasonBits.push(`${okBoards}/${results.length} board(s) ok`);
  if (failures.length > 0) reasonBits.push(`failed: ${failures.join('; ')}`);
  if (staleSkips.length > 0) reasonBits.push(`stale board cooldown: ${staleSkips.join(', ')}`);
  if (invalid > 0) reasonBits.push(`${invalid} invalid posting(s) ignored`);
  if (cappedProviders.length > 0) {
    reasonBits.push(
      `sidecar internal ${SIDECAR_INTERNAL_TIMEOUT_MS}ms deadline caps ${cappedProviders.join(',')}`,
    );
  }
  if (reasonBits.length === 0) reasonBits.push('no boards');

  let state = 'complete';
  if (results.length === 0) {
    state = staleSkips.length > 0 ? 'cached' : 'complete';
  } else if (okBoards === 0) {
    state = 'failed';
  } else if (failures.length > 0 || staleSkips.length > 0 || invalid > 0) {
    state = 'partial';
  }

  const event = {
    unitId: unit.id,
    source: unit.source,
    state,
    reason: reasonBits.join('; '),
    wallMs,
    boards: results.length,
    // The Go sidecar does not expose an HTTP request count; null is unmeasured.
    requests: null,
    retries: null,
    http429: null,
    wireBytes: null,
    candidates: postings,
    added: 0,
    apiUsd: 0,
  };
  validate('Event', event);

  return { jobs, event, limits };
}
