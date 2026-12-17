#!/usr/bin/env node
/**
 * freehire.mjs — freehire.me company resolution plus the shared guarded
 * transport used by every discovery adapter.
 *
 * Import-safe: no top-level I/O. The canonical collector is
 * tools/ingest/discover.mjs.
 *
 * Name matching is deliberately conservative: only one exact normalized match
 * is accepted. Prefix-only (fuzzy) results are recorded as `ambiguous` and
 * never become evidence; no fuzzy company merge is allowed.
 *
 * Every HTTP attempt goes through createTransport():
 *   - manual redirect handling (never `redirect: follow`),
 *   - destination URL validated as public HTTP(S) before dispatch,
 *   - destination host gated at >= spacingMs,
 *   - every actual hop counted against the shared budget/report.
 */

import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { Gates, Semaphore, withGates } from './resolve.mjs';
import { registrableDomain, sharedPlatform } from './domains.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, '..', '..');

export const API = 'https://freehire.me/api/v1/companies?q=';
export const USER_AGENT = 'career-ops-coverage/1.0 (personal job search)';
export const FRESH_DAYS = 30;
export const DEFAULT_SPACING_MS = 333; // ~3 requests/second, one host
export const DEFAULT_TIMEOUT_MS = 15_000;
const STOP_STATUSES = new Set([403, 429]);
const REDIRECT_STATUS = new Set([301, 302, 303, 307, 308]);

export class DestinationRejected extends Error {
  constructor(message) {
    super(`E_DESTINATION: ${message}`);
    this.code = 'E_DESTINATION';
  }
}

export class BudgetExhausted extends Error {
  constructor() {
    super('E_BUDGET: discovery request budget exhausted');
    this.code = 'E_BUDGET';
  }
}

function privateHost(hostname) {
  const host = String(hostname ?? '').toLowerCase().replace(/^\[|\]$/g, '').replace(/\.$/, '');
  if (!host) return true;
  if (host === 'localhost' || host.endsWith('.localhost')
    || host.endsWith('.local') || host.endsWith('.internal') || host.endsWith('.home.arpa')) {
    return true;
  }
  const v4 = host.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (v4) {
    const [a, b] = v4.slice(1).map(Number);
    if (a === 0 || a === 10 || a === 127) return true;
    if (a === 169 && b === 254) return true;
    if (a === 172 && b >= 16 && b <= 31) return true;
    if (a === 192 && b === 168) return true;
    if (a === 100 && b >= 64 && b <= 127) return true; // CGNAT
    if (a === 198 && (b === 18 || b === 19)) return true;
    if (a >= 224) return true;
    return false;
  }
  if (net.isIP(host) === 6) {
    if (host === '::' || host === '::1') return true;
    if (host.startsWith('::ffff:')) return true; // IPv4-mapped; conservative
    if (/^f[cd]/.test(host) || /^fe[89ab]/.test(host) || /^ff/.test(host)) return true;
    return false;
  }
  if (!host.includes('.')) return true; // single-label / internal
  if (/^\d+(\.\d+){1,3}$/.test(host)) return true; // numeric shorthand (127.1)
  if (/^0x[0-9a-f]+$/i.test(host) || /^\d+$/.test(host)) return true;
  return false;
}

/** Validate one URL before dispatch; throws DestinationRejected. */
export function validateDestination(input, base) {
  let url;
  try {
    url = new URL(String(input), base);
  } catch {
    throw new DestinationRejected(`invalid URL ${input}`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new DestinationRejected(`unsupported protocol ${url.protocol}`);
  }
  if (url.username || url.password) throw new DestinationRejected('credentials in URL');
  if (privateHost(url.hostname)) throw new DestinationRejected(`private/local host ${url.hostname}`);
  return url;
}

function decorate(res, url) {
  return {
    status: res.status,
    ok: res.ok ?? (res.status >= 200 && res.status < 300),
    headers: res.headers ?? new Headers(),
    body: res.body ?? null,
    url,
    text: () => res.text(),
    json: () => res.json(),
    clone: () => (typeof res.clone === 'function' ? res.clone() : res),
  };
}

/**
 * Wrap a raw fetch in the only transport discovery may use.
 * runtime: {gates, global, budget, report?}
 * opts: {spacingMs, maxRedirects}
 */
export function createTransport(inner, runtime, opts = {}) {
  const spacing = opts.spacingMs ?? 1000;
  const maxRedirects = opts.maxRedirects ?? 2;
  return async function transport(input, init = {}) {
    let current = validateDestination(input);
    for (let hop = 0; ; hop++) {
      const host = current.hostname.toLowerCase();
      const specs = [];
      const platform = sharedPlatform(host);
      if (platform) specs.push({ key: `platform:${platform}`, spacing: spacing * 2 });
      specs.push({ key: `domain:${registrableDomain(host)}`, spacing });
      let res;
      await withGates(runtime.gates, specs, async () => {
        await runtime.global.acquire();
        try {
          if (runtime.budget.used >= runtime.budget.max) throw new BudgetExhausted();
          runtime.budget.used++;
          if (runtime.report) runtime.report.requests++;
          res = await inner(current.href, { ...init, redirect: 'manual' });
        } finally {
          runtime.global.release();
        }
      });
      if (!REDIRECT_STATUS.has(res.status)) return decorate(res, current.href);
      const location = res.headers?.get?.('location');
      if (!location) return decorate(res, current.href);
      if (hop >= maxRedirects) {
        throw new DestinationRejected(`redirect limit ${maxRedirects} at ${current.href}`);
      }
      // Validate the destination before the next dispatch: a private/local or
      // malformed Location is rejected instead of silently followed.
      current = validateDestination(location, current.href);
    }
  };
}

/* ------------------------------------------------------------------ */
/* Name matching                                                       */
/* ------------------------------------------------------------------ */

export function normCompany(input) {
  return String(input ?? '').toLowerCase().replace(/&/g, 'and')
    .replace(/\b(inc|incorporated|corp|corporation|company|co|technologies|technology|systems|group|holdings|ltd|llc|plc|the)\b/g, ' ')
    .replace(/[^a-z0-9]/g, '');
}

export function matchFreehire(name, list) {
  const query = normCompany(name);
  if (!query) return { match: 'none', pick: null, candidates: [] };
  const rows = Array.isArray(list) ? list.filter((x) => x && x.name) : [];
  const exact = rows.filter((x) => normCompany(x.name) === query);
  if (exact.length === 1) return { match: 'exact', pick: exact[0], candidates: exact };
  if (exact.length > 1) return { match: 'ambiguous', pick: null, candidates: exact };
  const prefix = rows.filter((x) => {
    const other = normCompany(x.name);
    return other && (other.startsWith(query) || query.startsWith(other));
  });
  if (prefix.length) return { match: 'ambiguous', pick: null, candidates: prefix };
  return { match: 'none', pick: null, candidates: [] };
}

export function freehireCacheKey(name) {
  // Stable per-company identity: lowercase raw name only. Never use
  // normCompany() here — stripping "technologies"/"systems"/etc. would make
  // distinct employers collide, which violates the no-fuzzy-merge rule.
  // Legacy rows without cache_key derive this same raw-name key; an old
  // norm-keyed row is a cheap conservative miss, not a blocker.
  return `fh:${String(name ?? '').trim().toLowerCase().replace(/\s+/g, ' ')}`;
}

export function freehireRecordKey(row) {
  return row?.cache_key ?? freehireCacheKey(row?.company);
}

function recordFor(name, match, candidateCount, now, extra = {}) {
  return {
    cache_key: freehireCacheKey(name),
    company: name,
    match: match.match,
    matched_name: match.pick?.name ?? null,
    slug: match.pick?.slug ?? null,
    website: match.pick?.website ?? null,
    job_count: match.pick?.job_count ?? 0,
    candidates: candidateCount,
    checked_at: new Date(now).toISOString(),
    status: 200,
    definitive: true,
    ...extra,
  };
}

/* ------------------------------------------------------------------ */
/* Query / collect                                                     */
/* ------------------------------------------------------------------ */

export async function queryFreehire(name, runtime, opts = {}) {
  const timeout = opts.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const now = runtime.now ?? Date.now();
  const res = await runtime.fetchImpl(`${API}${encodeURIComponent(name)}`, {
    headers: { 'user-agent': USER_AGENT, accept: 'application/json' },
    signal: AbortSignal.timeout(timeout),
  });
  if (STOP_STATUSES.has(res.status)) {
    const err = new Error(`HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }
  if (res.status === 404 || res.status === 410) {
    return {
      record: recordFor(name, { match: 'none', pick: null }, 0, now, {
        status: res.status, outcome: `http_${res.status}`, definitive: true,
      }),
    };
  }
  if (!res.ok) {
    const err = new Error(`HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }
  let body;
  try {
    body = await res.json();
  } catch (err) {
    const parseErr = new Error(`invalid freehire JSON: ${err?.message ?? err}`);
    parseErr.status = 0;
    throw parseErr;
  }
  const list = Array.isArray(body?.data) ? body.data : [];
  return { record: recordFor(name, matchFreehire(name, list), list.length, now) };
}

function isFresh(row, days, now) {
  const t = Date.parse(row?.checked_at ?? '');
  return Number.isFinite(t) && now - t < days * 86_400_000;
}

export async function collectFreehire({ companies, cache = new Map(), runtime, opts = {} }) {
  const now = runtime.now ?? Date.now();
  const freshDays = opts.freshDays ?? FRESH_DAYS;
  const reused = [];
  const misses = [];
  // Cache hits are resolved before the budget is consulted: an exhausted run
  // still consumes everything it already knows.
  for (const company of companies) {
    const key = freehireCacheKey(company);
    const prev = cache.get(key);
    if (prev && prev.match !== 'error' && !(Number(prev.status) >= 500)
      && !opts.refresh && isFresh(prev, freshDays, now)) reused.push(prev);
    else misses.push(company);
  }

  const records = [];
  let pending = 0;
  let errors = 0;
  let stopped = false;
  for (let i = 0; i < misses.length; i++) {
    if (runtime.budget.used >= runtime.budget.max) {
      pending += misses.length - i;
      break;
    }
    let out;
    try {
      out = await queryFreehire(misses[i], runtime, opts);
    } catch (err) {
      if (err instanceof BudgetExhausted) {
        pending += misses.length - i;
        break;
      }
      if (err instanceof DestinationRejected) {
        const record = recordFor(misses[i], { match: 'none', pick: null }, 0, now, {
          status: 0, outcome: 'blocked_destination', definitive: true,
          reason: String(err.message),
        });
        records.push(record);
        cache.set(freehireCacheKey(misses[i]), record);
        opts.onRecord?.(record);
        continue;
      }
      errors++;
      pending++;
      if (STOP_STATUSES.has(err?.status)) {
        stopped = true;
        pending += misses.length - i - 1;
        break;
      }
      continue;
    }
    records.push(out.record);
    cache.set(out.record.cache_key, out.record);
    opts.onRecord?.(out.record);
  }

  return {
    records,
    reused,
    pending,
    errors,
    stopped,
    requests: runtime.report?.requests ?? 0,
    definitiveMisses: records.filter((row) => (
      row.outcome !== 'blocked_destination'
      && (row.match === 'none' || String(row.outcome ?? '').startsWith('http_4'))
    )).length,
    rejected: records.filter((row) => row.outcome === 'blocked_destination').length,
  };
}

/* ------------------------------------------------------------------ */
/* Standalone entry point                                              */
/* ------------------------------------------------------------------ */

function readUniverse(file) {
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/).filter(Boolean);
  const header = lines.shift().split('\t').map((h) => h.trim().toLowerCase());
  return lines.map((line) => {
    const cells = line.split('\t');
    const row = {};
    header.forEach((h, i) => { row[h] = cells[i] ?? ''; });
    return row;
  }).filter((row) => row.company);
}

function loadCache(file) {
  const latest = new Map();
  if (!fs.existsSync(file)) return latest;
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (!line.trim()) continue;
    try {
      const row = JSON.parse(line);
      if (row.company) latest.set(freehireRecordKey(row), row);
    } catch { /* ignore a torn line */ }
  }
  return latest;
}

async function main() {
  const args = process.argv.slice(2);
  const arg = (name, dflt) => {
    const i = args.indexOf(name);
    if (i === -1) return dflt;
    const v = args[i + 1];
    return v === undefined || v.startsWith('--') ? dflt : v;
  };
  const input = path.resolve(ROOT, arg('--input', 'coverage/universe.tsv'));
  const out = path.resolve(ROOT, arg('--out', 'coverage/discovery/freehire.jsonl'));
  const rps = Math.max(0.5, Number(arg('--rps', '3')) || 3);
  const limit = Number(arg('--limit', '0')) || Infinity;
  const refresh = args.includes('--refresh');

  const rows = readUniverse(input).slice(0, limit === Infinity ? undefined : limit);
  const cache = loadCache(out);
  const report = { requests: 0 };
  const runtime = {
    gates: new Gates({ domainSpacing: 1000 / rps, platformSpacing: 2000 / rps }),
    global: new Semaphore(1),
    budget: { used: 0, max: Number.MAX_SAFE_INTEGER },
    report,
    now: Date.now(),
  };
  runtime.fetchImpl = createTransport(globalThis.fetch, runtime, { spacingMs: 1000 / rps });

  const result = await collectFreehire({
    companies: rows.map((row) => row.company),
    cache,
    runtime,
    opts: { refresh, spacingMs: 1000 / rps, onRecord: (row) => {
      fs.mkdirSync(path.dirname(out), { recursive: true });
      fs.appendFileSync(out, JSON.stringify(row) + '\n', 'utf8');
    } },
  });
  process.stderr.write(
    `freehire: ${rows.length} companies, ${result.records.length} recorded, ` +
      `${result.reused.length} cached, ${result.pending} pending, ${result.errors} errors` +
      `${result.stopped ? ', stopped early' : ''}\n`,
  );
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  main().catch((err) => {
    process.stderr.write(`freehire: fatal ${err?.stack || err}\n`);
    process.exit(1);
  });
}
