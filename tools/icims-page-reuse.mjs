#!/usr/bin/env node
/**
 * icims-page-reuse.mjs — opt-in, external speedup for the iCIMS pass of the
 * reverse ATS sweep (`career-ops/scan-ats-full.mjs`).
 *
 * WHAT IT DOES
 *   The public iCIMS directory stores some tenants bare ("acmefreight") and
 *   some as a full portal subdomain ("careers-acmefreight"). scan-ats-full
 *   converts both into synthetic entries whose PRIMARY host is the same
 *   portal (see `icimsHostCandidates`), so a sweep fetches that portal's search
 *   pages, and later its detail pages, twice. The listings are byte-identical;
 *   only `entry.name` (the per-entry label) differs.
 *
 *   This preload wraps `providers/icims.mjs`'s `fetch` and `enrichDate` and
 *   reuses the first successful result for a duplicate-primary portal. It is
 *   scoped to the reverse scanner: nothing happens unless the caller's ctx has
 *   `syntheticEntries === true`, the flag scan-ats-full sets, so curated
 *   scan.mjs entries are untouched.
 *
 *   Two caches, both in-process and both keyed by the URL the provider would
 *   otherwise request:
 *     - board result: the jobs array from one successful `fetch`, re-labelled
 *       with the current entry's name. It carries the provider's real
 *       `icimsTruncated` flag, so a capped board stays visibly capped.
 *     - detail result: the posted/close date and any location that
 *       `enrichDate` learned from a posting's detail page.
 *   Concurrent aliases are coalesced onto one in-flight request, so a
 *   shuffled or adjacent pair does not race into two fetches.
 *
 * WHY A PRELOAD / WRAPPER
 *   `scan-ats-full.mjs` and `providers/icims.mjs` are system-layer files that
 *   an update may replace, so the optimization lives outside the repo. It does
 *   not edit, copy, or reimplement the provider's pagination, truncation,
 *   fallback, timeout or parse rules: the real provider still runs, and only a
 *   duplicate alias skips the network.
 *
 * WHAT IS *NOT* REUSED
 *   - Failed fetches and failed detail enrichments are never stored. If two
 *     entries share a primary and it fails, each runs its own fetch (and its
 *     own fallback chain).
 *   - A result served from a fallback host is never handed to an entry whose
 *     primary is a different host. The in-flight share is accepted only when
 *     the shared fetch succeeded on the entry's own primary, so "failed
 *     primary, different fallbacks" keeps each entry's fallback order.
 *   - Challenge / unknown content is not retained. A page must look like real
 *     iCIMS markup (or a JobPosting detail page) before its result is cached;
 *     a WAF interstitial that answers 200 is fetched again by the next alias.
 *
 * MEMORY
 *   Caching every board would be large (about 10k entries). Only portals the
 *   local directory says have more than one primary entry are cached, and both
 *   caches are byte- and entry-bounded LRUs. Defaults: 32 MiB / 4,096 board
 *   results and 8 MiB / 8,192 detail results. Eviction is a miss, never an
 *   error; the provider then runs normally.
 *
 * OPT-IN
 *   Nothing is patched unless
 *     CAREER_OPS_ICIMS_PAGE_REUSE=1
 *   (also accepted: true/yes/on). No other env var changes behaviour.
 *
 * USAGE
 *   CAREER_OPS_ICIMS_PAGE_REUSE=1 \
 *   NODE_OPTIONS="--import /absolute/path/to/tools/icims-page-reuse.mjs" \
 *   node career-ops/scan-ats-full.mjs --ats icims --since 25 --include-undated --dry-run
 *
 *   The preload defaults its scanner root to the sibling `career-ops` checkout.
 *   Override with CAREER_OPS_SCANNER_ROOT if the wrapper lives elsewhere. The
 *   duplicate-primary set is read once, lazily, from the same
 *   `data/cache/ats-companies/icims.json` the scanner just loaded (a local
 *   file; no network). If that file is missing or unreadable the preload
 *   disables itself and the scanner behaves exactly as before.
 *
 * TESTING
 *   node --test tools/icims-page-reuse.test.mjs
 *   The test drives the real provider (and the real scanner) against a
 *   loopback-style synthetic fetch fixture. No external network or live boards.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const SELF_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_SCANNER_ROOT = path.resolve(SELF_DIR, '..', 'career-ops');
const OPT_IN_ENV = 'CAREER_OPS_ICIMS_PAGE_REUSE';
const SCANNER_ROOT_ENV = 'CAREER_OPS_SCANNER_ROOT';
const DATASET_REL = path.join('data', 'cache', 'ats-companies', 'icims.json');

// Same conservative slug gate scan-ats-full.mjs applies before building a URL.
const SLUG_RE = /^[A-Za-z0-9._-]+$/;

const DEFAULT_MAX_RESULT_BYTES = 32 * 1024 * 1024;
const DEFAULT_MAX_RESULT_ENTRIES = 4096;
const DEFAULT_MAX_DETAIL_BYTES = 8 * 1024 * 1024;
const DEFAULT_MAX_DETAIL_ENTRIES = 8192;

// A real iCIMS board page carries at least one of these listings-specific
// class tokens. A challenge page does not, and neither does a generic error
// template, so a WAF interstitial or 200-status error page is not stored as an
// "empty board".
const ICIMS_SEARCH_MARKER = /iCIMS_(?:JobCardItem|JobsTable|ListingsPage)\b/;
// Detail pages may be themed, but still expose iCIMS markup or JobPosting JSON-LD.
const ICIMS_DETAIL_MARKER = /iCIMS_|["']@type["']\s*:\s*(?:\[[^\]]*)?["']JobPosting["']/;
// Known WAF/bot interstitials. A page matching this is never retained, even if
// it also echoes an iCIMS class token. Deliberately specific: a real portal can
// load a reCAPTCHA script for its application form, so a bare "captcha" must not
// disqualify the page. Unknown content is still rejected by the positive marker
// requirement in isIcimsSearchPage/isIcimsDetailPage.
const CHALLENGE_RE = /(?:cf-chl|challenge-platform|just a moment|attention required!?\s*\|\s*cloudflare|pardon our interruption|incapsula incident id|_incapsula_resource|request unsuccessful\.\s*incapsula|px-captcha|please verify you are a human|captcha-delivery\.com|datadome|checking your browser before accessing|verifying you are human)/i;

function truthy(value) {
  const v = String(value ?? '').trim().toLowerCase();
  return v === '1' || v === 'true' || v === 'yes' || v === 'on';
}

/**
 * The reverse scanner's host candidates for one iCIMS directory slug.
 *
 * Kept byte-for-byte in step with `scan-ats-full.mjs`'s exported
 * `icimsHostCandidates`. This file deliberately copies the three-line rule
 * rather than importing the scanner: a later import of scan-ats-full under a
 * different path spelling could re-run its CLI tail. The test asserts the two
 * implementations agree.
 *
 * @param {unknown} slug
 * @returns {string[]}
 */
export function icimsHostCandidates(slug) {
  const s = String(slug ?? '').toLowerCase().replace(/^-+/, '');
  if (!s) return [];
  const asIs = `${s}.icims.com`;
  const prefixed = `careers-${s}.icims.com`;
  if (s.startsWith('careers-')) return [asIs];
  return s.includes('careers') ? [asIs, prefixed] : [prefixed, asIs];
}

/**
 * Primary origin a synthetic entry will fetch, using the provider's own
 * precedence: entry.api, then entry.careers_url, https + *.icims.com only.
 *
 * @param {unknown} entry
 * @returns {string | null} e.g. "https://careers-acme.icims.com"
 */
export function resolveEntryOrigin(entry) {
  for (const raw of [entry?.api, entry?.careers_url]) {
    if (typeof raw !== 'string' || !raw) continue;
    let parsed;
    try { parsed = new URL(raw); } catch { continue; }
    if (parsed.protocol !== 'https:') continue;
    if (!parsed.hostname.endsWith('.icims.com')) continue;
    return parsed.origin;
  }
  return null;
}

/**
 * The distinct fallback hosts an entry can reach, in provider order. The
 * primary is never repeated.
 *
 * @param {unknown} entry
 * @returns {string[]}
 */
export function fallbackOrigins(entry) {
  const primary = resolveEntryOrigin(entry);
  const out = [];
  for (const raw of Array.isArray(entry?.fallback_urls) ? entry.fallback_urls : []) {
    const origin = resolveEntryOrigin({ careers_url: raw });
    if (origin && origin !== primary && !out.includes(origin)) out.push(origin);
  }
  return out;
}

/**
 * From a raw directory list, the primary origins claimed by more than one
 * entry. These are the only portals whose successful result is worth keeping.
 *
 * @param {unknown[]} slugs
 * @param {(slug: unknown) => string[]} [hostCandidates]
 * @returns {Set<string>}
 */
export function computeDuplicatePrimaryOrigins(slugs, hostCandidates = icimsHostCandidates) {
  const counts = new Map();
  for (const slug of Array.isArray(slugs) ? slugs : []) {
    if (!SLUG_RE.test(String(slug))) continue;
    const hosts = hostCandidates(slug);
    if (!Array.isArray(hosts) || hosts.length === 0) continue;
    const origin = `https://${hosts[0]}`;
    counts.set(origin, (counts.get(origin) || 0) + 1);
  }
  return new Set([...counts].filter(([, count]) => count > 1).map(([origin]) => origin));
}

/**
 * Read the scanner's own cached iCIMS directory and return its duplicate
 * primary origins. Called lazily on the first synthetic fetch, by which time
 * `loadCompanyList` has written the file. Never fetches.
 *
 * @param {{
 *   scannerRoot?: string,
 *   dataRoot?: string,
 *   readFile?: (file: string, encoding: string) => string,
 * }} [opts]
 * @returns {Promise<Set<string>>}
 */
export async function loadDuplicateOrigins({
  scannerRoot = process.env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT,
  dataRoot,
  readFile = fs.readFileSync,
} = {}) {
  let root = dataRoot;
  if (!root) {
    const resolver = await import(pathToFileURL(path.join(scannerRoot, 'path-resolver.mjs')).href);
    if (typeof resolver.getCareerOpsRoot !== 'function') throw new Error('scanner has no getCareerOpsRoot()');
    root = resolver.getCareerOpsRoot();
  }
  const list = JSON.parse(readFile(path.join(root, DATASET_REL), 'utf-8'));
  if (!Array.isArray(list)) throw new Error(`${DATASET_REL} is not an array`);
  return computeDuplicatePrimaryOrigins(list);
}

/** True when an HTML body is a WAF/bot challenge rather than a board page. */
export function looksLikeChallenge(html) {
  return CHALLENGE_RE.test(String(html ?? ''));
}

/** A search page is retainable only when it is real iCIMS markup, not a challenge. */
export function isIcimsSearchPage(html) {
  const body = String(html ?? '');
  if (!body.trim() || looksLikeChallenge(body)) return false;
  return ICIMS_SEARCH_MARKER.test(body);
}

/** A detail page is retainable only when it is real iCIMS/JobPosting content. */
export function isIcimsDetailPage(html) {
  const body = String(html ?? '');
  if (!body.trim() || looksLikeChallenge(body)) return false;
  return ICIMS_DETAIL_MARKER.test(body);
}

function originOf(raw) {
  try { return new URL(raw).origin; } catch { return null; }
}

function isSearchUrl(raw) {
  try { return new URL(raw).pathname.replace(/\/+$/, '') === '/jobs/search'; } catch { return false; }
}

function isDetailUrl(raw) {
  try { return /^\/jobs\/\d+\/[^/]+\/job\/?$/.test(new URL(raw).pathname); } catch { return false; }
}

function estimateBytes(value) {
  try {
    const encoded = JSON.stringify(value);
    return Math.max(1, Buffer.byteLength(encoded, 'utf8')) + 64;
  } catch {
    return 1024;
  }
}

/**
 * A Map-backed LRU bounded by total estimated bytes AND entry count. Eviction
 * removes the oldest insertion; a hit refreshes the key's recency.
 *
 * @param {{ maxBytes: number, maxEntries: number }} opts
 */
export function createLru({ maxBytes, maxEntries }) {
  const map = new Map();
  let bytes = 0;
  const stats = { evictions: 0 };
  return {
    get(key) {
      const item = map.get(key);
      if (!item) return undefined;
      map.delete(key);
      map.set(key, item);
      return item.value;
    },
    peek(key) {
      return map.get(key)?.value;
    },
    has(key) {
      return map.has(key);
    },
    set(key, value, size = estimateBytes(value)) {
      if (map.has(key)) {
        bytes -= map.get(key).size;
        map.delete(key);
      }
      map.set(key, { value, size });
      bytes += size;
      while (map.size > 0 && (map.size > maxEntries || bytes > maxBytes)) {
        const [oldestKey, oldest] = map.entries().next().value;
        map.delete(oldestKey);
        bytes -= oldest.size;
        stats.evictions++;
      }
    },
    delete(key) {
      const item = map.get(key);
      if (!item) return false;
      map.delete(key);
      bytes -= item.size;
      return true;
    },
    clear() {
      map.clear();
      bytes = 0;
    },
    get size() { return map.size; },
    get bytes() { return bytes; },
    stats,
  };
}

function snapshotJobs(jobs) {
  return jobs.map((job) => ({ ...job, company: '' }));
}

function materialize(record, name) {
  const jobs = record.jobs.map((job) => ({ ...job, company: name }));
  if (record.truncated) jobs.icimsTruncated = true;
  return jobs;
}

function applyDetail(job, record) {
  if (record.postedAt != null) job.postedAt = record.postedAt;
  if (record.closesAt != null) job.closesAt = record.closesAt;
  const current = String(job.location ?? '').trim();
  if (record.location && (!current || /^n\/?a$/i.test(current))) job.location = record.location;
}

/**
 * Wrap a transport ctx so successful text fetches can be inspected. The
 * wrapper is transparent: the original method's return value and errors pass
 * through unchanged, and a throw in the inspector never affects the fetch.
 */
function observingCtx(ctx, inspect) {
  const base = ctx && typeof ctx === 'object' ? ctx : {};
  const proxied = Object.create(base);
  proxied.fetchText = async function fetchTextObserved(url, opts) {
    const text = await base.fetchText.call(base, url, opts);
    try { inspect(url, text); } catch { /* observation is advisory */ }
    return text;
  };
  return proxied;
}

/**
 * Build the reuse wrapper around the real iCIMS provider methods.
 *
 * @param {{
 *   duplicateOrigins: Set<string>,
 *   maxBytes?: number,
 *   maxEntries?: number,
 *   detailMaxBytes?: number,
 *   detailMaxEntries?: number,
 *   validateSearch?: (html: string) => boolean,
 *   validateDetail?: (html: string) => boolean,
 * }} opts
 */
export function createIcimsReuse({
  duplicateOrigins,
  maxBytes = DEFAULT_MAX_RESULT_BYTES,
  maxEntries = DEFAULT_MAX_RESULT_ENTRIES,
  detailMaxBytes = DEFAULT_MAX_DETAIL_BYTES,
  detailMaxEntries = DEFAULT_MAX_DETAIL_ENTRIES,
  validateSearch = isIcimsSearchPage,
  validateDetail = isIcimsDetailPage,
} = {}) {
  if (!(duplicateOrigins instanceof Set)) throw new TypeError('duplicateOrigins must be a Set');
  const results = createLru({ maxBytes, maxEntries });
  const details = createLru({ maxBytes: detailMaxBytes, maxEntries: detailMaxEntries });
  const inflight = new Map();
  const detailInflight = new Map();
  const stats = {
    resultHits: 0,
    resultMisses: 0,
    resultStored: 0,
    resultSkipped: 0,
    coalesced: 0,
    pagesSaved: 0,
    detailHits: 0,
    detailMisses: 0,
    detailStored: 0,
    detailSkipped: 0,
    detailCoalesced: 0,
  };

  const scoped = (ctx) => ctx != null && ctx.syntheticEntries === true;
  const isDuplicateOrigin = (origin) => typeof origin === 'string' && duplicateOrigins.has(origin);

  function wrapFetch(originalFetch) {
    if (typeof originalFetch !== 'function') return originalFetch;
    return async function icimsFetchWithReuse(entry, ctx = {}) {
      if (!scoped(ctx)) return originalFetch.call(this, entry, ctx);

      const primary = resolveEntryOrigin(entry);
      const candidates = [primary, ...fallbackOrigins(entry)].filter(Boolean);
      if (candidates.length === 0 || !candidates.some(isDuplicateOrigin)) {
        return originalFetch.call(this, entry, ctx);
      }

      // A successful primary result is the only cache a later entry can use
      // before doing any work. A fallback result is keyed under the fallback,
      // so it is reachable only by an entry whose primary is that host.
      if (primary && isDuplicateOrigin(primary)) {
        const cached = results.get(primary);
        if (cached) {
          stats.resultHits++;
          stats.pagesSaved += cached.pages;
          return materialize(cached, entry?.name);
        }
      }

      // A concurrent alias with the same primary waits for the in-flight
      // fetch, but only reuses it when it succeeded on that primary. If the
      // first entry fell back to a different host, this entry runs its own
      // chain so its distinct fallbacks are still honored.
      if (primary && isDuplicateOrigin(primary) && inflight.has(primary)) {
        try {
          const shared = await inflight.get(primary);
          if (shared && shared.winningOrigin === primary && shared.record) {
            stats.resultHits++;
            stats.coalesced++;
            stats.pagesSaved += shared.pages;
            return materialize(shared.record, entry?.name);
          }
        } catch {
          // Errors are not shared: fall through and fetch independently.
        }
      }

      const run = async () => {
        stats.resultMisses++;
        const observations = [];
        const proxied = observingCtx(ctx, (url, html) => {
          if (!isSearchUrl(url)) return;
          observations.push({ origin: originOf(url), valid: validateSearch(html) });
        });
        const jobs = await originalFetch.call(this, entry, proxied);
        const winningOrigin = observations.length ? observations[observations.length - 1].origin : null;
        const winningPages = observations.filter((o) => o.origin === winningOrigin);
        const validated = Boolean(winningOrigin) && winningPages.every((o) => o.valid);
        let record = null;
        if (Array.isArray(jobs) && validated && isDuplicateOrigin(winningOrigin)) {
          record = {
            jobs: snapshotJobs(jobs),
            truncated: jobs.icimsTruncated === true,
            pages: winningPages.length,
          };
          results.set(winningOrigin, record);
          stats.resultStored++;
        } else if (observations.length) {
          // Either the content was not recognisably iCIMS (challenge/unknown)
          // or the winning host is not a duplicate primary. Do not retain it.
          stats.resultSkipped++;
        }
        return { jobs, winningOrigin, record, pages: winningPages.length };
      };

      if (primary && isDuplicateOrigin(primary)) {
        const promise = run();
        inflight.set(primary, promise);
        try {
          return (await promise).jobs;
        } finally {
          if (inflight.get(primary) === promise) inflight.delete(primary);
        }
      }
      return (await run()).jobs;
    };
  }

  function wrapEnrichDate(originalEnrichDate) {
    if (typeof originalEnrichDate !== 'function') return originalEnrichDate;
    return async function icimsEnrichDateWithReuse(job, ctx = {}) {
      if (!scoped(ctx) || !job || typeof job.url !== 'string') {
        return originalEnrichDate.call(this, job, ctx);
      }
      const origin = originOf(job.url);
      if (!isDuplicateOrigin(origin)) return originalEnrichDate.call(this, job, ctx);

      const cached = details.get(job.url);
      if (cached) {
        applyDetail(job, cached);
        stats.detailHits++;
        return;
      }

      if (detailInflight.has(job.url)) {
        try { await detailInflight.get(job.url); } catch { /* retry below */ }
        const shared = details.get(job.url);
        if (shared) {
          applyDetail(job, shared);
          stats.detailHits++;
          stats.detailCoalesced++;
          return;
        }
        // No shared result: the first fetch failed, was not recognisably an
        // iCIMS detail page, or learned nothing. Fetch this entry's own copy.
      }

      const promise = (async () => {
        stats.detailMisses++;
        let seen = false;
        let valid = true;
        const proxied = observingCtx(ctx, (url, html) => {
          if (!isDetailUrl(url)) return;
          seen = true;
          if (!validateDetail(html)) valid = false;
        });
        const before = { postedAt: job.postedAt, closesAt: job.closesAt, location: job.location };
        const result = await originalEnrichDate.call(this, job, proxied);
        const enriched = job.postedAt !== before.postedAt
          || job.closesAt !== before.closesAt
          || job.location !== before.location;
        if (seen && valid && enriched) {
          const record = {};
          if (job.postedAt !== before.postedAt && job.postedAt != null) record.postedAt = job.postedAt;
          if (job.closesAt !== before.closesAt && job.closesAt != null) record.closesAt = job.closesAt;
          if (job.location !== before.location && job.location) record.location = job.location;
          if (Object.keys(record).length > 0) {
            details.set(job.url, record);
            stats.detailStored++;
          }
        } else if (seen) {
          stats.detailSkipped++;
        }
        return result;
      })();
      detailInflight.set(job.url, promise);
      try {
        return await promise;
      } finally {
        if (detailInflight.get(job.url) === promise) detailInflight.delete(job.url);
      }
    };
  }

  return {
    duplicateOrigins,
    wrapFetch,
    wrapEnrichDate,
    resultCache: results,
    detailCache: details,
    getStats() {
      return {
        duplicateOrigins: duplicateOrigins.size,
        ...stats,
        resultCacheEntries: results.size,
        resultCacheBytes: results.bytes,
        detailCacheEntries: details.size,
        detailCacheBytes: details.bytes,
        evictions: results.stats.evictions + details.stats.evictions,
      };
    },
  };
}

// Set by install... so a same-process test or a later caller can read what the
// active preload actually did. The caches themselves are per process.
let activeReuse = null;

/** Snapshot of the active preload's counters, or null when it never installed. */
export function getIcimsPageReuseStats() {
  return activeReuse ? activeReuse.getStats() : null;
}

/**
 * Patch the real iCIMS provider. Lazy: the duplicate set is read on the first
 * synthetic fetch, after the scanner has loaded (or written) its directory.
 *
 * @param {{
 *   scannerRoot?: string,
 *   providerModule?: any,
 *   duplicateOrigins?: Set<string>,
 *   maxBytes?: number,
 *   maxEntries?: number,
 *   detailMaxBytes?: number,
 *   detailMaxEntries?: number,
 *   warn?: (message: string) => void,
 * }} [opts]
 * @returns {Promise<boolean>} true when the provider is patched.
 */
export async function installIcimsPageReusePreload({
  scannerRoot = process.env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT,
  providerModule,
  duplicateOrigins,
  maxBytes,
  maxEntries,
  detailMaxBytes,
  detailMaxEntries,
  warn = (message) => console.error(message),
} = {}) {
  let icims;
  try {
    icims = providerModule
      ?? (await import(pathToFileURL(path.join(scannerRoot, 'providers/icims.mjs')).href)).default;
  } catch (err) {
    warn(`⚠️  iCIMS page-reuse preload disabled (fail-open): ${err?.message || err}`);
    return false;
  }
  if (!icims || typeof icims.fetch !== 'function') {
    warn('⚠️  iCIMS page-reuse preload disabled (fail-open): provider has no fetch()');
    return false;
  }
  if (icims.__careerOpsIcimsPageReusePatched) return true;

  const originalFetch = icims.fetch;
  const originalEnrichDate = icims.enrichDate;
  let loadPromise = null;

  const getWrapped = async () => {
    if (!loadPromise) {
      loadPromise = (async () => {
        const origins = duplicateOrigins instanceof Set
          ? duplicateOrigins
          : await loadDuplicateOrigins({ scannerRoot, warn });
        const reuse = createIcimsReuse({
          duplicateOrigins: origins,
          maxBytes,
          maxEntries,
          detailMaxBytes,
          detailMaxEntries,
        });
        activeReuse = reuse;
        return {
          fetch: reuse.wrapFetch(originalFetch),
          enrichDate: reuse.wrapEnrichDate(originalEnrichDate),
        };
      })().catch((err) => {
        warn(`⚠️  iCIMS page-reuse preload disabled (fail-open): ${err?.message || err}`);
        return null;
      });
    }
    return loadPromise;
  };

  icims.fetch = async function icimsFetchLazyReuse(entry, ctx = {}) {
    if (!ctx || ctx.syntheticEntries !== true) return originalFetch.call(this, entry, ctx);
    const state = await getWrapped();
    if (!state) return originalFetch.call(this, entry, ctx);
    return state.fetch.call(this, entry, ctx);
  };

  if (typeof originalEnrichDate === 'function') {
    icims.enrichDate = async function icimsEnrichDateLazyReuse(job, ctx = {}) {
      if (!ctx || ctx.syntheticEntries !== true) return originalEnrichDate.call(this, job, ctx);
      const state = await getWrapped();
      if (!state) return originalEnrichDate.call(this, job, ctx);
      return state.enrichDate.call(this, job, ctx);
    };
  }

  Object.defineProperty(icims, '__careerOpsIcimsPageReusePatched', {
    value: true,
    enumerable: false,
    configurable: false,
  });
  return true;
}

// --import evaluates this module before the scanner. Only opt-in runs patch.
if (truthy(process.env[OPT_IN_ENV])) {
  await installIcimsPageReusePreload();
}
