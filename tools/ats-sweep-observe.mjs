#!/usr/bin/env node
/**
 * ats-sweep-observe.mjs — opt-in, read-only observer for the reverse ATS sweep.
 *
 * WHAT THIS IS
 *   A wrapper around an existing scanner child (`scan-ats-full.mjs`) that
 *   reports per-source wall time and what the HTTP transport actually did:
 *   attempts, retries, statuses, compressed/declared bytes, conditional
 *   requests, 304 revalidations, and disk-cache reads. It never changes the
 *   scanner's code, arguments, filters, concurrency, or write path.
 *
 * WHY A PRELOAD
 *   `scan-ats-full.mjs` builds its HTTP context with `makeHttpCtx()` and runs
 *   each board inside `withConnectionScope()`, which uses the npm `undici`
 *   fetch (not only the global fetch). Patching `globalThis.fetch` would miss
 *   those requests. Node/undici publish `undici:request:*` diagnostics
 *   channels, and installing a subscriber through `--import` observes both
 *   native and npm undici traffic without wrapping either one.
 *
 * OPTIONAL SCANNER PRELOADS
 *   When the child is `scan-ats-full.mjs`, the observer forwards three
 *   independent opt-in preloads: CAREER_OPS_WORKDAY_TITLE_DETAILS,
 *   CAREER_OPS_ICIMS_PAGE_REUSE and CAREER_OPS_JOIN_ISLAND_PAGE (accepted
 *   values: 1/true/yes/on). It also sets CAREER_OPS_SCANNER_ROOT to the actual
 *   `--root`, so the preloads load the scanner being spawned rather than their
 *   own sibling install. Non-scanner children (tests/fixtures) get none.
 *
 * WHAT IT CANNOT OBSERVE
 *   - The HTTP cache's in-memory hits (`_http-cache.mjs` keeps a Map per
 *     `withHttpCache` store). Only disk reads are observable. `scan-ats-full`
 *     does not enable `withHttpCache` at all in this checkout, so for that
 *     child the cache layer is reported as "not observed", never "0 hits".
 *   - A request that throws before `fetch` is called (for example the IP guard)
 *     has no transport event. It is a scanner error, not an HTTP attempt.
 *   - Byte counts from `undici:request:bodyChunkReceived` are WIRE bytes. With
 *     `content-encoding: gzip` they are the compressed bytes; decoded size is
 *     unknown at that layer and is reported as null, not zero.
 *   - Per-source attribution of HTTP events is by time window between the
 *     scanner's own `⚙`/`🌱` source lines and their `done` lines. Lines that
 *     arrive at a boundary can be attributed to the adjacent source.
 *
 * PRIVACY
 *   No URL, host, path, query string, request header value, response body, or
 *   error message is written to the events file or the summary. Requests are
 *   grouped by a truncated SHA-256 of method+origin+path; only the hash is
 *   kept. The events file is a temp file and is deleted unless --keep-events.
 *
 * USAGE
 *   # observe the real scanner (still whatever flags you pass after --)
 *   node ../tools/ats-sweep-observe.mjs --root /path/to/career-ops \
 *     --out /tmp/ats-observe.json -- \
 *     node scan-ats-full.mjs --ats greenhouse --limit 5 --dry-run
 *
 *   # default child is `node scan-ats-full.mjs` under --root
 *   node ../tools/ats-sweep-observe.mjs -- --dry-run --ats ashby --limit 5
 *
 *   # tests use any child that speaks the same source markers
 *   node ../tools/ats-sweep-observe.mjs --child ./fixtures/x.mjs -- --scenario cache
 *
 * MANAGED LEASE DESCRIPTORS
 *   When the observer itself inherits a managed lease (CAREER_OPS_LEASE_FDS,
 *   CAREER_OPS_LEASE_FENCE_FD and CAREER_OPS_LEASE_LOCK_PATHS), it proves the
 *   frozen dense descriptor layout and each descriptor's kernel FLOCK on the
 *   canonical ATS/curated/group-fence inode before giving the same numbers to
 *   the child via forwardLeaseFds(). A spoofed, malformed or incomplete set
 *   fails closed (exit 70) before any child starts. With no lease environment
 *   the observer keeps its legacy stdio behavior. Extra --preload files are
 *   passed only to a scan-ats-full.mjs child, after the existing preloads.
 *
 * EXIT CODE
 *   The child's exit code (128+signal when it died from a signal). The observer
 *   never adds a blanket permission/auto-approve flag and never takes a second
 *   scan lock: it inherits the caller's environment, including data/.scan-ats.lock.
 */

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import { fileURLToPath, pathToFileURL } from 'node:url';
import dc from 'node:diagnostics_channel';
import { forwardLeaseFds } from './ingest/lease.mjs';
import { verifyLeaseFds } from './ingest/native.mjs';

const SELF = fileURLToPath(import.meta.url);
const SELF_DIR = path.dirname(SELF);
const DEFAULT_ROOT = path.resolve(SELF_DIR, '..', 'career-ops');
const SCHEMA = 'ats-sweep-observe/v1';
const PROBE_ENV = 'ATS_SWEEP_OBSERVE_PROBE';
const EVENTS_ENV = 'ATS_SWEEP_OBSERVE_EVENTS';
const CACHE_DIR_ENV = 'ATS_SWEEP_OBSERVE_CACHE_DIR';

// The scanner entry this observer knows how to wrap. Only a child with this
// basename is a scanner: preloads and the scanner-root env are for it alone.
const SCANNER_ENTRY = 'scan-ats-full.mjs';
const WORKDAY_OPT_IN_ENV = 'CAREER_OPS_WORKDAY_TITLE_DETAILS';
const ICIMS_OPT_IN_ENV = 'CAREER_OPS_ICIMS_PAGE_REUSE';
const JOIN_OPT_IN_ENV = 'CAREER_OPS_JOIN_ISLAND_PAGE';
const WORKDAY_PRELOAD = new URL('./workday-title-details-preload.mjs', import.meta.url).href;
const ICIMS_PRELOAD = new URL('./icims-page-reuse.mjs', import.meta.url).href;
const JOIN_PRELOAD = new URL('./join-island-page.mjs', import.meta.url).href;

/**
 * Same conservative opt-in spellings as the preloads in tools/: 1/true/yes/on.
 * A value of "0"/"false"/"off" (or anything else) opts out, so the runner can
 * default each one to 1 and a user can disable any one independently.
 *
 * @param {unknown} value
 * @returns {boolean}
 */
function truthy(value) {
  const v = String(value ?? '').trim().toLowerCase();
  return v === '1' || v === 'true' || v === 'yes' || v === 'on';
}

// ───────────────────────────────────────────────────────────────────────────
// Child-side probe. Activated only when --import'ed with PROBE_ENV=1.
// ───────────────────────────────────────────────────────────────────────────

function isMainModule() {
  if (!process.argv[1]) return false;
  try {
    return pathToFileURL(path.resolve(process.argv[1])).href === import.meta.url;
  } catch {
    return false;
  }
}

function headerMap(raw) {
  const out = new Map();
  if (!raw) return out;
  const put = (name, value) => {
    if (name == null || value == null) return;
    const key = (Buffer.isBuffer(name) ? name.toString() : String(name)).toLowerCase();
    const val = Buffer.isBuffer(value) ? value.toString() : String(value);
    out.set(key, val);
  };
  if (Array.isArray(raw)) {
    // undici publishes a flat [name, value, name, value, ...] Buffer array.
    for (let i = 0; i + 1 < raw.length; i += 2) put(raw[i], raw[i + 1]);
    return out;
  }
  if (typeof raw === 'object') {
    for (const [name, value] of Object.entries(raw)) {
      if (Array.isArray(value)) put(name, value.join(', '));
      else put(name, value);
    }
  }
  return out;
}

function cacheTtlFromEnv() {
  const raw = process.env.CAREER_OPS_HTTP_CACHE_TTL_MS;
  if (raw === undefined || raw === null || String(raw).trim() === '') return 15 * 60 * 1000;
  const n = Number(raw);
  // Same acceptance rule as providers/_http-cache.mjs: 0 is valid and means
  // "never fresh"; unusable values fall back to 15 minutes.
  if (!Number.isFinite(n) || n < 0 || n > 2_147_483_647) return 15 * 60 * 1000;
  return n;
}

function installProbe() {
  const eventsPath = process.env[EVENTS_ENV];
  if (!eventsPath) return;
  let fd = null;
  try {
    fd = fs.openSync(eventsPath, 'a');
  } catch {
    return;
  }

  const ttlMs = cacheTtlFromEnv();
  const cacheDir = process.env[CACHE_DIR_ENV]
    ? path.resolve(process.env[CACHE_DIR_ENV])
    : null;
  const startedAt = Date.now();
  const states = new WeakMap();
  const live = new Set();
  const pendingLines = [];
  const failures = { subscriber: 0, cache: 0, write: 0 };

  const flush = () => {
    if (!fd || pendingLines.length === 0) return;
    const text = pendingLines.join('');
    pendingLines.length = 0;
    try {
      fs.writeSync(fd, text);
    } catch {
      failures.write++;
      try { fs.closeSync(fd); } catch {}
      fd = null;
    }
  };

  const emit = (event) => {
    if (!fd) return;
    try {
      pendingLines.push(`${JSON.stringify(event)}\n`);
    } catch {
      failures.subscriber++;
      return;
    }
    if (pendingLines.length >= 100) flush();
  };

  const requestKey = (request) => {
    let material = '';
    try {
      material = `${request?.method ?? 'GET'}\n${request?.origin ?? ''}\n${request?.path ?? ''}`;
    } catch {
      material = `unknown\n${Math.random()}`;
    }
    return createHash('sha256').update(material).digest('hex').slice(0, 16);
  };

  const sanitizeError = (error) => {
    if (!error) return null;
    const code = error.code
      || error.cause?.code
      || error.cause?.errno
      || (typeof error.errno === 'string' ? error.errno : null);
    const cleanCode = code
      ? String(code).replace(/[^A-Za-z0-9_-]+/g, '').slice(0, 40)
      : '';
    if (cleanCode === '20') return 'ABORT_ERR';
    if (cleanCode) return cleanCode;
    const name = typeof error.name === 'string' ? error.name : '';
    const message = typeof error.message === 'string' ? error.message : '';
    // Known messages are mapped to a category. The raw message can carry a
    // host or URL, so it is never stored.
    if (/unexpected redirect/i.test(message)) return 'redirect_refused';
    if (/aborted|abort/i.test(message) || name === 'AbortError') return 'aborted_or_timeout';
    if (/socket hang up/i.test(message)) return 'socket_hang_up';
    if (/other side closed|closed/i.test(message)) return 'connection_closed';
    if (/timeout|timed out/i.test(message)) return 'timeout';
    return name.replace(/[^A-Za-z0-9_-]+/g, '').slice(0, 40) || 'transport_error';
  };

  const finalize = (state, { complete = false, error = null } = {}) => {
    if (!state || state.finalized) return;
    state.finalized = true;
    live.delete(state);
    let wire = null;
    let bytesComplete = false;
    const noBodyStatus = state.method === 'HEAD'
      || state.status === 204 || state.status === 205 || state.status === 304;
    if (state.complete || complete) {
      if (state.sawChunk) {
        wire = state.wire;
        bytesComplete = true;
      } else if (noBodyStatus || state.cl === 0) {
        // A genuinely bodyless response is a known zero.
        wire = 0;
        bytesComplete = true;
      } else {
        // Some Node/undici combinations do not publish bodyChunkReceived
        // (Node 22's built-in undici is one). A complete response with a
        // declared/possible body but no chunk events is UNKNOWN, not zero.
        wire = null;
        bytesComplete = false;
      }
    } else if (state.sawChunk) {
      // Cancelled mid-body: the bytes observed are real but partial.
      wire = state.wire;
      bytesComplete = false;
    }
    const event = {
      kind: 'req',
      t: state.t,
      dur: Math.max(0, Date.now() - state.t),
      key: state.key,
      method: state.method,
      cond: state.cond,
      status: state.status,
      enc: state.enc,
      cl: state.cl,
      ra: state.ra,
      wire,
      bytes_complete: bytesComplete,
      err: state.err || error || null,
    };
    emit(event);
  };

  const safeSubscribe = (name, fn) => {
    try {
      dc.subscribe(name, (message) => {
        try { fn(message); } catch { failures.subscriber++; }
      });
    } catch { /* channel may not exist on this Node/undici version */ }
  };

  safeSubscribe('undici:request:create', (message) => {
    const request = message?.request;
    if (!request || states.has(request)) return;
    const requestHeaders = headerMap(request.headers);
    const conditional = requestHeaders.has('if-none-match')
      || requestHeaders.has('if-modified-since');
    const state = {
      t: Date.now(),
      key: requestKey(request),
      method: String(request.method || 'GET').toUpperCase(),
      cond: conditional,
      status: null,
      enc: null,
      cl: null,
      ra: null,
      wire: 0,
      sawChunk: false,
      complete: false,
      finalized: false,
      err: null,
    };
    states.set(request, state);
    live.add(state);
  });

  safeSubscribe('undici:request:headers', (message) => {
    const state = states.get(message?.request);
    const response = message?.response;
    if (!state || !response) return;
    const status = Number(response.statusCode);
    // Ignore 1xx informational responses; keep the final one.
    if (!Number.isFinite(status) || status < 200) return;
    if (state.status !== null) return;
    state.status = status;
    const headers = headerMap(response.headers);
    const encoding = headers.get('content-encoding');
    // Header values are server-controlled. Keep a token-shaped value so a
    // hostile response cannot inject arbitrary text into the summary.
    state.enc = encoding
      ? (encoding.toLowerCase().replace(/[^a-z0-9,._-]+/g, '').slice(0, 40) || 'other')
      : null;
    const declared = Number(headers.get('content-length'));
    state.cl = Number.isFinite(declared) && declared >= 0 ? declared : null;
    const retryAfter = headers.get('retry-after');
    if (retryAfter != null) {
      const raw = String(retryAfter).trim();
      let ms = null;
      if (/^\d+$/.test(raw)) ms = Number(raw) * 1000;
      else {
        const at = Date.parse(raw);
        if (Number.isFinite(at)) ms = Math.max(0, at - Date.now());
      }
      state.ra = Number.isFinite(ms) && ms >= 0 ? Math.min(ms, 86_400_000) : null;
    }
  });

  safeSubscribe('undici:request:bodyChunkReceived', (message) => {
    const state = states.get(message?.request);
    if (!state) return;
    const chunk = message?.chunk;
    if (!chunk) return;
    const size = typeof chunk.length === 'number' ? chunk.length : 0;
    if (size > 0) {
      state.sawChunk = true;
      state.wire += size;
    }
  });

  safeSubscribe('undici:request:trailers', (message) => {
    const state = states.get(message?.request);
    if (!state) return;
    state.complete = true;
    finalize(state, { complete: true });
  });

  safeSubscribe('undici:request:error', (message) => {
    const state = states.get(message?.request);
    if (!state) return;
    state.err = sanitizeError(message?.error);
    finalize(state, { error: state.err });
  });

  // Disk cache reads. `_http-cache.mjs` imports `readFile` from
  // `node:fs/promises`; patching the module object alone does not change that
  // binding, so syncBuiltinESMExports() republishes it. The wrapper always
  // calls the original and only inspects a successful read of a 64-hex cache
  // entry. Memory hits never reach the filesystem and are not observable here.
  if (cacheDir) {
    const realReadFile = fsp.readFile;
    const inspect = (file, result) => {
      try {
        const resolved = path.resolve(String(file));
        if (path.dirname(resolved) !== cacheDir) return;
        if (!/^[a-f0-9]{64}$/.test(path.basename(resolved))) return;
        const text = Buffer.isBuffer(result) ? result.toString('utf8', 0, 96) : String(result).slice(0, 96);
        const match = /^\{"storedAt":(\d+)/.exec(text);
        if (!match) return;
        const storedAt = Number(match[1]);
        const age = Date.now() - storedAt;
        const fresh = ttlMs > 0 && age >= 0 && age < ttlMs;
        emit({
          kind: 'cache',
          t: Date.now(),
          key: path.basename(resolved).slice(0, 16),
          fresh,
          age_ms: Number.isFinite(age) ? age : null,
        });
      } catch {
        failures.cache++;
      }
    };
    try {
      fsp.readFile = async (...args) => {
        const result = await realReadFile(...args);
        inspect(args[0], result);
        return result;
      };
      syncBuiltinESMExports();
    } catch {
      failures.cache++;
    }
  }

  const finish = () => {
    for (const state of [...live]) finalize(state, { complete: false });
    try {
      emit({
        kind: 'probe_end',
        t: Date.now(),
        started_at: startedAt,
        failures,
      });
    } catch { /* best effort */ }
    flush();
    if (fd) {
      try { fs.closeSync(fd); } catch {}
      fd = null;
    }
  };

  // Only the exit hook. The scanner installs its own SIGTERM/SIGINT handlers
  // to write a checkpoint; the observer must never pre-empt them.
  process.on('exit', finish);

}

if (process.env[PROBE_ENV] === '1' && !isMainModule()) {
  try { installProbe(); } catch { /* never take the scanner down for an observer */ }
}

// ───────────────────────────────────────────────────────────────────────────
// Parent side: spawn, tee, parse source markers, aggregate, report.
// ───────────────────────────────────────────────────────────────────────────

function parseArgs(argv) {
  const opts = {
    root: DEFAULT_ROOT,
    child: null,
    out: null,
    events: null,
    cacheDir: null,
    keepEvents: false,
    quiet: false,
    noCacheHits: false,
    preloads: [],
    help: false,
    childArgs: [],
  };
  const take = (i, name) => {
    if (i + 1 >= argv.length) throw new Error(`${name} needs a value`);
    return argv[i + 1];
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--') {
      opts.childArgs = argv.slice(i + 1);
      break;
    }
    if (arg === '--help' || arg === '-h') opts.help = true;
    else if (arg === '--root') { opts.root = path.resolve(take(i, arg)); i++; }
    else if (arg === '--child') { opts.child = take(i, arg); i++; }
    else if (arg === '--out') { opts.out = path.resolve(take(i, arg)); i++; }
    else if (arg === '--events') { opts.events = path.resolve(take(i, arg)); i++; }
    else if (arg === '--cache-dir') { opts.cacheDir = path.resolve(take(i, arg)); i++; }
    else if (arg === '--preload') { opts.preloads.push(path.resolve(take(i, arg))); i++; }
    else if (arg === '--keep-events') opts.keepEvents = true;
    else if (arg === '--quiet' || arg === '--no-summary') opts.quiet = true;
    else if (arg === '--no-cache-hits') opts.noCacheHits = true;
    else if (arg.startsWith('-')) throw new Error(`unknown observer option ${arg} (put child options after --)`);
    else throw new Error(`unexpected argument ${arg} (use -- before child arguments)`);
  }
  return opts;
}

const HELP = `Usage:
  node ats-sweep-observe.mjs [observer options] [-- child args]

Observer options:
  --root <dir>       career-ops checkout (default: ../career-ops beside this tool)
  --child <file>     child script (default: <root>/scan-ats-full.mjs)
  --out <file>       write the JSON summary atomically to this path
  --events <file>    keep child probe events at this path (temp otherwise)
  --cache-dir <dir>  HTTP cache dir to watch for disk reads (default: <root>/data/cache/http)
  --no-cache-hits    do not watch the HTTP cache
  --preload <file>   extra child-only --import; only for scan-ats-full.mjs (repeatable)
  --quiet            do not print the human summary to stderr
  --keep-events      keep the temporary events file
  -h, --help         this help

Everything after -- is passed to the child unchanged. The observer adds no
permission or auto-approve flags.

Examples:
  node ../tools/ats-sweep-observe.mjs -- --dry-run --ats ashby --limit 5
  node ../tools/ats-sweep-observe.mjs --root . --out /tmp/observe.json -- \\
    --since 25 --include-undated --resume-if-compatible
`;

class LineTap {
  constructor(streamName, onLine) {
    this.streamName = streamName;
    this.onLine = onLine;
    this.decoder = new StringDecoder('utf8');
    this.carry = '';
  }
  push(chunk) {
    this.carry += this.decoder.write(chunk);
    let index;
    while ((index = this.carry.indexOf('\n')) !== -1) {
      const line = this.carry.slice(0, index).replace(/\r$/, '');
      this.carry = this.carry.slice(index + 1);
      this.onLine(this.streamName, line);
    }
  }
  end() {
    this.carry += this.decoder.end();
    if (this.carry) {
      const line = this.carry.replace(/\r$/, '');
      this.carry = '';
      this.onLine(this.streamName, line);
    }
  }
}

const START_RE = /^(?:⚙|🌱)\s+(.+?)\s+[—–-]\s+/u;
const DONE_RE = /^\s*done\b/;

function recordMarker(markers, line, now) {
  if (DONE_RE.test(line)) {
    markers.push({ type: 'done', t: now });
    return;
  }
  const start = START_RE.exec(line);
  if (start) {
    const name = start[1].replace(/[\u0000-\u001f\u007f]/g, '').trim();
    if (name && name.length <= 80) markers.push({ type: 'start', name, t: now });
  }
}

function buildWindows(markers, childStart, childEnd) {
  const windows = [];
  let current = { name: 'startup', start: childStart, end: null, closedByDone: false, pushed: false };
  const push = () => {
    if (!current.pushed) {
      windows.push(current);
      current.pushed = true;
    }
  };
  for (const marker of markers) {
    if (marker.type === 'start') {
      if (current.name === 'startup' && current.end === null) {
        current.name = marker.name;
        push();
        continue;
      }
      if (current.end === null) current.end = marker.t;
      const start = current.end ?? marker.t;
      current = { name: marker.name, start, end: null, closedByDone: false, pushed: false };
      push();
    } else if (marker.type === 'done') {
      if (current.end === null) {
        current.end = marker.t;
        current.closedByDone = true;
        push();
      }
    }
  }
  if (current.end === null) current.end = childEnd;
  push();
  return windows.filter((w) => w.name !== 'startup' || w.end > w.start);
}

function windowFor(windows, t) {
  for (const win of windows) {
    if (t >= win.start && (win.end === null || t <= win.end)) return win;
  }
  return null;
}

function emptyAgg() {
  return {
    attempts: 0,
    requests: 0,
    completed: 0,
    retries_inferred: 0,
    retried_requests: 0,
    conditional_requests: 0,
    revalidated_304: 0,
    revalidated_200: 0,
    statuses: {},
    transport_errors: 0,
    aborted_requests: 0,
    error_codes: {},
    retry_after_ms: null,
    bytes: {
      complete_known: 0,
      partial_observed: 0,
      partial_requests: 0,
      unknown_requests: 0,
      content_encoding: {},
    },
    cache: {
      layer_observed: false,
      local_hits: 0,
      stale_reads: 0,
    },
  };
}

function addBytes(target, event) {
  if (event.wire == null) {
    target.bytes.unknown_requests++;
  } else if (event.bytes_complete) {
    target.bytes.complete_known += event.wire;
  } else {
    target.bytes.partial_observed += event.wire;
    target.bytes.partial_requests++;
  }
  if (event.status != null) {
    const enc = event.enc || 'identity';
    target.bytes.content_encoding[enc] = (target.bytes.content_encoding[enc] || 0) + 1;
  }
}

function addRequest(target, event) {
  target.attempts++;
  if (event.status != null) {
    const key = String(event.status);
    target.statuses[key] = (target.statuses[key] || 0) + 1;
  }
  if (event.cond) target.conditional_requests++;
  if (event.status === 304) target.revalidated_304++;
  else if (event.cond && event.status != null && event.status >= 200 && event.status < 300) {
    target.revalidated_200++;
  }
  if (Number.isInteger(event.ra)) {
    target.retry_after_ms = Math.max(target.retry_after_ms ?? 0, event.ra);
  }
  if (event.err) {
    target.error_codes[event.err] = (target.error_codes[event.err] || 0) + 1;
    if (isAbortCode(event.err)) target.aborted_requests++;
    else target.transport_errors++;
  }
  if (event.bytes_complete) target.completed++;
  addBytes(target, event);
}

const ABORT_CODES = new Set(['20', 'ABORT_ERR', 'aborted_or_timeout', 'UND_ERR_ABORTED']);

function isAbortCode(code) {
  return ABORT_CODES.has(String(code));
}

function countRetries(target, events) {
  const byKey = new Map();
  for (const event of events) {
    const list = byKey.get(event.key) || [];
    list.push(event);
    byKey.set(event.key, list);
  }
  target.requests = byKey.size;
  for (const list of byKey.values()) {
    list.sort((a, b) => a.t - b.t);
    let retried = false;
    for (let i = 1; i < list.length; i++) {
      const previous = list[i - 1];
      const previousFailed = Boolean(previous.err)
        || previous.status === 429
        || (typeof previous.status === 'number' && previous.status >= 500)
        || (!previous.bytes_complete && previous.status == null);
      if (previousFailed) {
        target.retries_inferred++;
        retried = true;
      }
    }
    if (retried) target.retried_requests++;
  }
}

function addCacheEvent(target, event) {
  target.cache.layer_observed = true;
  if (event.fresh) target.cache.local_hits++;
  else target.cache.stale_reads++;
}

function humanBytes(n) {
  if (n == null) return 'unknown';
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
}

function renderHuman(summary) {
  const lines = [];
  const t = summary.transport;
  lines.push(`observer: child exit ${summary.child.exit_code}${summary.child.signal ? ` (${summary.child.signal})` : ''} in ${(summary.child.duration_ms / 1000).toFixed(1)}s`);
  if (!t) {
    lines.push('transport: unknown — the child probe did not report (values are not zero)');
  } else {
    const statuses = Object.entries(t.statuses).sort((a, b) => Number(a[0]) - Number(b[0])).map(([k, v]) => `${k}:${v}`).join(' ');
    lines.push(`transport: ${t.attempts} attempt(s), ${t.requests} request key(s), ${t.retries_inferred} retr${t.retries_inferred === 1 ? 'y' : 'ies'} inferred${t.retried_requests ? ` across ${t.retried_requests} key(s)` : ''}${t.truncated ? ' [partial: probe end missing]' : ''}`);
    if (statuses) lines.push(`statuses:  ${statuses}`);
    if (t.conditional_requests) lines.push(`conditional: ${t.conditional_requests} (304: ${t.revalidated_304}, 200 re-download: ${t.revalidated_200})`);
    if (t.transport_errors || t.aborted_requests) {
      const codes = Object.entries(t.error_codes).map(([k, v]) => `${k}:${v}`).join(' ');
      const parts = [];
      if (t.transport_errors) parts.push(`${t.transport_errors} transport`);
      if (t.aborted_requests) parts.push(`${t.aborted_requests} aborted/cancelled`);
      lines.push(`errors:    ${parts.join(', ')}${codes ? ` (${codes})` : ''}`);
    }
    const enc = Object.entries(t.bytes.content_encoding).map(([k, v]) => `${k}:${v}`).join(' ');
    lines.push(`bytes:     ${humanBytes(t.bytes.complete_known)} complete, ${humanBytes(t.bytes.partial_observed)} partial (${t.bytes.partial_requests}), ${t.bytes.unknown_requests} unknown${enc ? ` | ${enc}` : ''}`);
    lines.push(`cache:     ${t.cache.layer_observed ? `${t.cache.local_hits} local hit(s), ${t.cache.stale_reads} stale read(s)` : 'layer not observed (not the same as 0 hits)'}`);
  }
  if (summary.sources.length) {
    lines.push('sources:');
    for (const s of summary.sources) {
      const shape = [];
      if (s.transport) {
        shape.push(`${s.transport.attempts} attempt(s)`);
        if (s.transport.transport_errors) shape.push(`${s.transport.transport_errors} error(s)`);
        if (s.transport.revalidated_304) shape.push(`${s.transport.revalidated_304} 304`);
      }
      lines.push(`  ${s.name.padEnd(20)} ${(s.elapsed_ms / 1000).toFixed(1)}s${s.complete ? '' : ' (incomplete)'}  ${shape.join(', ')}`);
    }
  }
  if (summary.unassigned.transport.attempts) {
    lines.push(`  ${'(unattributed)'.padEnd(20)} ${summary.unassigned.transport.attempts} attempt(s) outside a source window`);
  }
  for (const note of summary.notes) lines.push(`note: ${note}`);
  return lines.join('\n');
}

function aggregate(opts, childInfo, markers, events, eventsMeta) {
  const windows = buildWindows(markers, childInfo.start, childInfo.end);
  const total = emptyAgg();
  const perWindow = new Map(windows.map((w) => [w, emptyAgg()]));
  const allRequests = [];
  const unassigned = emptyAgg();

  for (const event of events) {
    if (event.kind === 'req') {
      allRequests.push(event);
      addRequest(total, event);
      const win = windowFor(windows, event.t);
      if (win) addRequest(perWindow.get(win), event);
      else addRequest(unassigned, event);
    } else if (event.kind === 'cache') {
      addCacheEvent(total, event);
      const win = windowFor(windows, event.t);
      if (win) addCacheEvent(perWindow.get(win), event);
      else addCacheEvent(unassigned, event);
    }
  }
  countRetries(total, allRequests);
  for (const win of windows) {
    const group = perWindow.get(win);
    countRetries(group, allRequests.filter((e) => windowFor(windows, e.t) === win));
  }
  countRetries(unassigned, allRequests.filter((e) => !windowFor(windows, e.t)));

  const debug = process.env.ATS_SWEEP_OBSERVE_DEBUG === '1'
    ? { child_start: childInfo.start, child_end: childInfo.end, markers, windows: windows.map((w) => ({ name: w.name, start: w.start, end: w.end, done: w.closedByDone })), events }
    : undefined;
  const sources = windows
    .filter((w) => w.name !== 'startup' || perWindow.get(w).attempts > 0)
    .map((w) => ({
      name: w.name === 'startup' ? '(pre-source)' : w.name,
      start_offset_ms: Math.max(0, w.start - childInfo.start),
      elapsed_ms: Math.max(0, w.end - w.start),
      complete: w.closedByDone,
      transport: perWindow.get(w),
    }));

  const notes = [];
  if (!eventsMeta.present) {
    notes.push('Probe events missing: transport metrics are unknown, not zero.');
  } else if (!eventsMeta.probeEnded) {
    notes.push('Probe end marker missing (child killed or event write lost): transport metrics may be truncated, not complete.');
  }
  if (eventsMeta.failures && Object.values(eventsMeta.failures).some((n) => n > 0)) {
    notes.push(`Probe reported internal failures: ${JSON.stringify(eventsMeta.failures)}; counts may be incomplete.`);
  }
  if (eventsMeta.present && eventsMeta.badLines) {
    notes.push(`${eventsMeta.badLines} malformed event line(s) were ignored.`);
  }
  if (total.cache.layer_observed) {
    notes.push('Cache counts cover disk reads only; in-memory HTTP-cache hits are not observable from outside the process.');
  } else {
    notes.push('No HTTP cache layer activity observed; cache distinctions are not applicable rather than zero.');
  }
  if (total.aborted_requests) {
    notes.push('Aborted/cancelled requests are reported separately; the transport cannot tell a consumer cancel (fetchTextHead) from a board-watchdog abort.');
  }
  if (total.bytes.unknown_requests) {
    notes.push(`${total.bytes.unknown_requests} response(s) had no complete/observed body, so their byte count is unknown and excluded from the known total.`);
  }
  if (total.bytes.partial_requests) {
    notes.push(`${total.bytes.partial_requests} response(s) were read partially (the provider cancelled the body); their bytes are reported separately.`);
  }
  if (opts.noCacheHits) notes.push('Cache-dir watching was disabled with --no-cache-hits.');
  notes.push('Only undici/fetch transport is observed; Playwright/browser subrequests and non-HTTP work are not.');
  notes.push('Per-source HTTP attribution is by time window between source markers; boundary events can land in the adjacent source.');

  // An empty file with no probe_end is not proof of zero requests: the probe
  // may have failed to start or the child may have been killed. An empty file
  // WITH probe_end is a genuine zero-attempt run.
  let transport = null;
  if (eventsMeta.present && (eventsMeta.probeEnded || events.length > 0)) {
    transport = {
      ...total,
      complete: eventsMeta.probeEnded,
      truncated: !eventsMeta.probeEnded,
    };
    if (total.bytes.unknown_requests && !eventsMeta.probeEnded) {
      notes.push('The byte total is partial because the probe did not report a clean end.');
    }
  }

  return {
    schema: SCHEMA,
    generated_at: new Date().toISOString(),
    child: {
      exit_code: childInfo.exitCode,
      signal: childInfo.signal,
      duration_ms: childInfo.end - childInfo.start,
    },
    probe: {
      events_present: eventsMeta.present,
      probe_end: eventsMeta.probeEnded,
      event_count: events.length,
      started_at: eventsMeta.startedAt ?? null,
      failures: eventsMeta.failures ?? null,
    },
    transport,
    sources,
    unassigned: {
      elapsed_ms: null,
      transport: unassigned,
    },
    ...(debug ? { debug } : {}),
    notes,
  };
}

/**
 * The child's stdio. Legacy observers keep the historical ['inherit','pipe',
 * 'pipe']; a managed observer must prove the frozen dense descriptor layout,
 * the canonical lock paths passed by the collector, and the kernel FLOCK on
 * each inherited open file description. There is no partial/default fallback.
 */
function childStdio(env) {
  const declared = env.CAREER_OPS_LEASE_FDS !== undefined
    || env.CAREER_OPS_LEASE_FENCE_FD !== undefined
    || env.CAREER_OPS_LEASE_TOKEN !== undefined;
  if (!declared) return ['inherit', 'pipe', 'pipe'];

  const fail = (message) => {
    const error = new Error(message);
    error.code = 'E_LEASE_FDS';
    return error;
  };
  const raw = env.CAREER_OPS_LEASE_LOCK_PATHS;
  let expected;
  try {
    expected = JSON.parse(String(raw));
  } catch {
    throw fail('canonical lease lock paths are missing or malformed');
  }
  try {
    verifyLeaseFds(env, expected);
  } catch (error) {
    throw fail(error.message);
  }
  const stdio = forwardLeaseFds(['inherit', 'pipe', 'pipe'], env);
  for (const fd of [10, 11, 12]) {
    if (stdio[fd] !== fd) throw fail(`managed lease descriptor ${fd} was not forwarded`);
  }
  return stdio;
}

function readEvents(file) {
  const meta = { present: false, probeEnded: false, badLines: 0, startedAt: null, failures: null };
  const events = [];
  let raw;
  try {
    raw = fs.readFileSync(file, 'utf8');
    meta.present = true;
  } catch {
    return { events, meta };
  }
  for (const line of raw.split('\n')) {
    if (!line.trim()) continue;
    let parsed;
    try {
      parsed = JSON.parse(line);
    } catch {
      meta.badLines++;
      continue;
    }
    if (parsed?.kind === 'probe_end') {
      meta.probeEnded = true;
      meta.startedAt = parsed.started_at ?? null;
      meta.failures = parsed.failures ?? null;
      continue;
    }
    if (parsed?.kind === 'req' || parsed?.kind === 'cache') events.push(parsed);
  }
  return { events, meta };
}

function runChild(opts, eventsPath, cacheDir) {
  return new Promise((resolve) => {
    const root = opts.root;
    const childScript = opts.child
      ? path.resolve(process.cwd(), opts.child)
      : path.join(root, SCANNER_ENTRY);
    const childArgs = [...opts.childArgs];
    // A child is only a scanner when it is the real scanner entry, whether it
    // came from --root or an explicit --child. Fixtures and other children get
    // neither the preloads nor a scanner-root override.
    const isScannerChild = path.basename(childScript) === SCANNER_ENTRY;
    // The default child is a scanner, not an argv command. When --child is
    // given, it is always a Node script too, so tests only need one form.
    const argv = ['--import', pathToFileURL(SELF).href];
    if (isScannerChild) {
      // Each preload is independently opt-in and independently opt-out. The
      // runner defaults all three to 1; "0"/"false"/"off" disables just that one.
      if (truthy(process.env[WORKDAY_OPT_IN_ENV])) argv.push('--import', WORKDAY_PRELOAD);
      if (truthy(process.env[ICIMS_OPT_IN_ENV])) argv.push('--import', ICIMS_PRELOAD);
      if (truthy(process.env[JOIN_OPT_IN_ENV])) argv.push('--import', JOIN_PRELOAD);
      for (const preload of opts.preloads) {
        if (!fs.existsSync(preload)) throw new Error(`child preload not found: ${preload}`);
        argv.push('--import', pathToFileURL(preload).href);
      }
    }
    argv.push(childScript, ...childArgs);
    const env = {
      ...process.env,
      [PROBE_ENV]: '1',
      [EVENTS_ENV]: eventsPath,
    };
    // The preloads default to the sibling career-ops checkout beside this tool.
    // An explicit --root (or a relocated tool) must win: point them at the
    // scanner we are actually spawning, not their own install location.
    if (isScannerChild) env.CAREER_OPS_SCANNER_ROOT = root;
    if (cacheDir) env[CACHE_DIR_ENV] = cacheDir;
    else delete env[CACHE_DIR_ENV];
    const stdio = childStdio(env);

    const start = Date.now();
    const markers = [];
    const child = spawn(process.execPath, argv, {
      cwd: root,
      env,
      stdio,
    });
    const info = { start, end: null, exitCode: null, signal: null };

    const tap = (streamName, stream, out) => {
      const lineTap = new LineTap(streamName, (_stream, line) => {
        recordMarker(markers, line, Date.now());
      });
      stream.on('data', (chunk) => {
        out.write(chunk);
        lineTap.push(chunk);
      });
      stream.on('end', () => lineTap.end());
    };
    tap('stdout', child.stdout, process.stdout);
    tap('stderr', child.stderr, process.stderr);

    const forward = (signal) => {
      try { child.kill(signal); } catch {}
    };
    const onSigterm = () => forward('SIGTERM');
    const onSigint = () => forward('SIGINT');
    const onSighup = () => forward('SIGHUP');
    process.on('SIGTERM', onSigterm);
    process.on('SIGINT', onSigint);
    process.on('SIGHUP', onSighup);

    const done = (code, signal, error) => {
      if (info.end !== null) return;
      info.end = Date.now();
      info.exitCode = error ? 1 : (code ?? (signal ? 128 + ({ SIGINT: 2, SIGTERM: 15, SIGHUP: 1 }[signal] || 0) : 1));
      info.signal = signal ?? null;
      process.off('SIGTERM', onSigterm);
      process.off('SIGINT', onSigint);
      process.off('SIGHUP', onSighup);
      resolve({ info, markers, error });
    };
    child.on('error', (error) => done(null, null, error));
    child.on('close', (code, signal) => done(code, signal, null));
  });
}

async function main() {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (error) {
    process.stderr.write(`ats-sweep-observe: ${error.message}\n\n${HELP}`);
    process.exitCode = 2;
    return;
  }
  if (opts.help) {
    process.stdout.write(HELP);
    return;
  }
  if (!fs.existsSync(opts.root)) {
    process.stderr.write(`ats-sweep-observe: root not found: ${opts.root}\n`);
    process.exitCode = 2;
    return;
  }

  const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ats-sweep-observe-'));
  const eventsPath = opts.events || path.join(tempDir, 'events.jsonl');
  if (opts.events) {
    try {
      fs.mkdirSync(path.dirname(eventsPath), { recursive: true });
      fs.writeFileSync(eventsPath, '');
    } catch { /* probe appends */ }
  }
  const cacheDir = opts.noCacheHits
    ? null
    : (opts.cacheDir || path.join(opts.root, 'data', 'cache', 'http'));

  let result;
  try {
    result = await runChild(opts, eventsPath, cacheDir);
  } catch (error) {
    process.stderr.write(`ats-sweep-observe: failed to run child: ${error.message}\n`);
    process.exitCode = error.code === 'E_LEASE_FDS' ? 70 : 1;
    return;
  }

  const { events, meta } = readEvents(eventsPath);
  const summary = aggregate(opts, result.info, result.markers, events, meta);

  if (opts.out) {
    try {
      const tmp = `${opts.out}.${process.pid}.tmp`;
      fs.mkdirSync(path.dirname(opts.out), { recursive: true });
      fs.writeFileSync(tmp, `${JSON.stringify(summary, null, 2)}\n`);
      fs.renameSync(tmp, opts.out);
    } catch (error) {
      process.stderr.write(`ats-sweep-observe: could not write ${opts.out}: ${error.message}\n`);
    }
  }

  if (!opts.quiet) process.stderr.write(`${renderHuman(summary)}\n`);

  if (opts.events) {
    // An explicit --events path is the user's file; keep it.
    if (!opts.quiet) process.stderr.write(`ats-sweep-observe: events at ${eventsPath}\n`);
  } else if (opts.keepEvents) {
    process.stderr.write(`ats-sweep-observe: events kept at ${eventsPath}\n`);
  } else {
    try { fs.rmSync(tempDir, { recursive: true, force: true }); } catch {}
  }

  process.exitCode = result.info.exitCode ?? 1;
}

if (isMainModule()) {
  main().catch((error) => {
    process.stderr.write(`ats-sweep-observe: ${error.message}\n`);
    process.exitCode = 1;
  });
}
