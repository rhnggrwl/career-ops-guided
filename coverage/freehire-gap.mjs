#!/usr/bin/env node
/**
 * freehire-gap.mjs — pure retrieval for the fixed gap queries.
 *
 * Retrieval only: the fixed query list is a hint set, never a title or role
 * filter. collectQuery() keeps every posting the index returns (including
 * graphic/civil design titles and distinct postings with the same title).
 *
 * Posting identity is the stable public page, not a tracking/apply redirect:
 *   https://freehire.me/jobs/{public_slug}
 * direct_apply means the vacancy takes applications on Freehire, so it is not
 * employer authority. The gap wire shape has no verified direct-employer field;
 * employerUrl therefore stays null. The row's source url and apply url are
 * kept separately in the result's evidence map, never mislabelled on the Job.
 * Redirects are allowed only back to the assigned search endpoint with exactly
 * the assigned query parameters.
 *
 * Job.geo is an open object in the A1 contract. This module keeps the index's
 * `countries` list (two/three-letter codes uppercased, names left intact) and
 * mirrors it as `eligibleCountries`, the structured field upstream
 * providers/_country.mjs reads. It is projected evidence, not an admission
 * decision.
 *
 * Deterministic: no model, no role dedupe, no tracker/pipeline reads. The
 * transport, shared attempt budget, deadline and cancellation signal are
 * injected. Redirects are followed manually so every hop consumes the budget,
 * and a final 429 leaves a shared same-host cooldown for the next query.
 *
 * The legacy report CLI is retired. Running this file only points at the
 * canonical ingest gap stage; it performs no network or artifact writes.
 */
import { pathToFileURL } from 'node:url';

import { validate } from '../tools/ingest/contracts.mjs';
import { digest } from '../tools/ingest/store.mjs';

const UA = 'career-ops-gap-check/1.0 (personal job search)';

/** The frozen gap query set from the existing retrieval job. */
export const GAP_QUERIES = Object.freeze([
  'RTL design intern',
  'digital design intern',
  'design verification intern',
  'DV engineer intern',
  'ASIC intern',
  'FPGA intern',
  'hardware engineering intern',
  'CPU architecture intern',
  'microarchitecture intern',
  'silicon validation intern',
  'physical design intern',
  'accelerator architecture intern',
]);

export const GAP_SOURCE = 'freehire';
export const GAP_ENDPOINT = 'https://freehire.me/api/v1/jobs/search';
export const GAP_POSTING_BASE = 'https://freehire.me/jobs/';
export const GAP_ROWS_PER_QUERY = 100;
export const GAP_PAGES_PER_QUERY = 1;
export const GAP_MAX_ATTEMPTS = 48;
export const GAP_MAX_ATTEMPTS_PER_QUERY = 4;

const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const SEARCH_PARAMS = ['q', 'limit', 'offset'];
/** Fallback same-host cooldown when a final 429 carries no Retry-After. */
export const GAP_429_COOLDOWN_MS = 60_000;

const text = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const gapError = (code, message) => Object.assign(new Error(`${code}: ${message}`), { code });

function firstHeader(res, name) {
  const get = res?.headers?.get;
  return typeof get === 'function' ? get.call(res.headers, name) : null;
}

function contentLength(res) {
  const raw = firstHeader(res, 'content-length');
  const value = Number(raw);
  return raw !== null && raw !== '' && Number.isFinite(value) && value >= 0 ? value : null;
}

function retryAfterMs(res, nowMs) {
  const raw = firstHeader(res, 'retry-after');
  if (raw === null || raw === '') return 0;
  const seconds = Number(raw);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.round(seconds * 1000);
  const at = Date.parse(raw);
  return Number.isFinite(at) ? Math.max(0, at - nowMs) : 0;
}

function queryUrl(query, rowsPerQuery) {
  if (GAP_PAGES_PER_QUERY !== 1) throw gapError('E_SCHEMA', 'gap uses exactly one page per query');
  const url = new URL(GAP_ENDPOINT);
  url.searchParams.set('q', query);
  url.searchParams.set('limit', String(rowsPerQuery));
  url.searchParams.set('offset', '0');
  return url;
}

/** A redirect may only repeat the assigned endpoint and query. */
function sameSearchTarget(candidate, assigned) {
  const keys = [...candidate.searchParams.keys()];
  return candidate.origin === assigned.origin
    && candidate.pathname === assigned.pathname
    && keys.length === SEARCH_PARAMS.length
    && keys.every((key) => SEARCH_PARAMS.includes(key))
    && SEARCH_PARAMS.every((key) => (
      candidate.searchParams.getAll(key).length === 1
      && candidate.searchParams.get(key) === assigned.searchParams.get(key)
    ));
}

/** Preserve the index's country list; normalize codes without renaming. */
function countryList(row) {
  const raw = row.countries ?? row.country;
  const values = Array.isArray(raw) ? raw
    : typeof raw === 'string' && raw.trim()
      ? (/^[a-z]{2,3}(?:\s*[,;]\s*[a-z]{2,3})+$/i.test(raw.trim())
        ? raw.split(/[,;]/)
        : [raw])
      : [];
  const out = [];
  for (const value of values) {
    const country = text(value);
    if (!country) continue;
    const normalized = /^[a-z]{2,3}$/i.test(country) ? country.toUpperCase() : country;
    if (!out.includes(normalized)) out.push(normalized);
  }
  return out;
}

function geoEvidence(row) {
  const countries = countryList(row);
  if (countries.length === 0) return null;
  return { countries, eligibleCountries: countries };
}

/** Prefer the public page; a freehire jobs URL is the only fallback identity. */
function stablePostingUrl(row) {
  const publicSlug = text(row.public_slug);
  if (publicSlug) return `${GAP_POSTING_BASE}${encodeURIComponent(publicSlug)}`;
  const raw = text(row.url);
  if (!raw) return '';
  try {
    const url = new URL(raw);
    if (url.protocol === 'https:' && url.hostname === 'freehire.me'
      && url.pathname.startsWith('/jobs/')) {
      return `https://freehire.me${url.pathname}`;
    }
  } catch { /* not a stable posting URL */ }
  return '';
}

function mapPosting(row, query) {
  if (row === null || typeof row !== 'object' || Array.isArray(row)) return null;
  const company = text(row.company) || text(row.normalized_company);
  const title = text(row.title);
  const publicSlug = text(row.public_slug);
  const stableUrl = stablePostingUrl(row);
  if (!company || !title || !stableUrl) return null;

  const sourceUrl = text(row.url) || null;
  const applyUrl = text(row.apply_url) || null;
  const directApply = row.direct_apply === true;
  const job = validate('Job', {
    company,
    title,
    url: stableUrl,
    // direct_apply is hosted-on-Freehire, not employer authority. The gap
    // wire shape carries no verified direct-employer field, so this stays null.
    // sourceUrl/applyUrl live in `evidence` instead of being mislabelled here.
    employerUrl: null,
    req: null,
    reqAuthority: null,
    location: text(row.location) || text(row.country) || null,
    postedAt: text(row.posted_at) || text(row.postedAt) || null,
    description: typeof row.description === 'string' ? row.description : null,
    source: GAP_SOURCE,
    board: null,
    geo: geoEvidence(row),
    nativeKept: false,
  });
  return {
    job,
    evidence: {
      query, publicSlug: publicSlug || null, sourceUrl, applyUrl, directApply,
    },
  };
}

function addEvidence(map, hash, { query, publicSlug, sourceUrl, applyUrl, directApply }) {
  const entry = map[hash] ?? (map[hash] = {
    queries: [], publicSlugs: [], sourceUrls: [], applyUrls: [], directApply: false,
  });
  if (!entry.queries.includes(query)) entry.queries.push(query);
  if (publicSlug && !entry.publicSlugs.includes(publicSlug)) entry.publicSlugs.push(publicSlug);
  if (sourceUrl && !entry.sourceUrls.includes(sourceUrl)) entry.sourceUrls.push(sourceUrl);
  if (applyUrl && !entry.applyUrls.includes(applyUrl)) entry.applyUrls.push(applyUrl);
  entry.directApply ||= directApply;
}

/**
 * Retrieve one fixed gap query.
 *
 * ctx:
 *   transport(url, init) -> Response-like  required; performs the request
 *   budget {maxAttempts, attempts}         required shared attempt state;
 *                                          maxAttempts is 1..48 and attempts
 *                                          is mutated for every request/hop
 *   cooldown {until}                       shared same-host cooldown state;
 *                                          attached to ctx when omitted. A
 *                                          final 429 sets it; the next query
 *                                          waits or defers before dispatch.
 *   deadline                               optional epoch ms; stop before a
 *                                          request or retry past this point
 *   signal                                 optional AbortSignal; stop on abort
 *   sleep(ms) -> Promise<void>             optional retry delay
 *   now() -> milliseconds                  optional wall clock
 *   retry.maxAttemptsPerQuery              optional per-query attempt cap
 *   retry.delayMs(attempt)                 optional backoff, default 1500*attempt
 *   rowsPerQuery                           optional result page size, default 100
 *
 * The returned event counts every request, including manual redirect hops and
 * failed attempts. candidates and wireBytes stay null when they were not
 * measured; a thrown attempt makes wireBytes null even if a later attempt
 * succeeds. A result with some invalid rows is `partial` (`DEGRADED`); all
 * invalid rows fail. The optional evidence map is keyed by Job digest and
 * retains query/source-url/apply-url detail that the A1 Job schema cannot
 * represent.
 */
export async function collectQuery(ctx, unit) {
  validate('Unit', unit);
  if (unit.kind !== 'query') {
    throw gapError('E_SCHEMA', `expected query unit, got ${unit.kind}`);
  }
  const query = unit.entries[0];
  const transport = ctx?.transport;
  if (typeof transport !== 'function') {
    throw gapError('E_TRANSPORT', 'ctx.transport must be a function');
  }
  const budget = ctx.budget;
  if (budget === null || typeof budget !== 'object' || Array.isArray(budget)) {
    throw gapError('E_BUDGET', 'ctx.budget must be the shared attempt state');
  }
  if (!Number.isInteger(budget.maxAttempts)
    || budget.maxAttempts < 1 || budget.maxAttempts > GAP_MAX_ATTEMPTS) {
    throw gapError('E_BUDGET', `maxAttempts must be an integer 1..${GAP_MAX_ATTEMPTS}`);
  }
  if (budget.attempts === undefined) budget.attempts = 0;
  if (!Number.isInteger(budget.attempts) || budget.attempts < 0) {
    throw gapError('E_BUDGET', 'attempts must be a non-negative integer');
  }

  const perQuery = Number.isInteger(ctx.retry?.maxAttemptsPerQuery)
    && ctx.retry.maxAttemptsPerQuery > 0
    ? ctx.retry.maxAttemptsPerQuery : GAP_MAX_ATTEMPTS_PER_QUERY;
  const rowsPerQuery = Number.isInteger(ctx.rowsPerQuery) && ctx.rowsPerQuery > 0
    ? ctx.rowsPerQuery : GAP_ROWS_PER_QUERY;
  const sleep = typeof ctx.sleep === 'function' ? ctx.sleep
    : (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const now = typeof ctx.now === 'function' ? ctx.now : () => Date.now();
  const delayMs = typeof ctx.retry?.delayMs === 'function'
    ? ctx.retry.delayMs : (attempt) => 1500 * attempt;
  const deadline = Number.isFinite(ctx.deadline) ? ctx.deadline : null;
  const signal = ctx.signal;
  const cooldown = ctx.cooldown ?? (ctx.cooldown = { until: 0 });
  if (!Number.isFinite(cooldown.until) || cooldown.until < 0) cooldown.until = 0;

  const started = now();
  const assignedUrl = queryUrl(query, rowsPerQuery);
  let currentUrl = assignedUrl;
  const init = {
    headers: { 'user-agent': ctx.userAgent || UA, accept: 'application/json' },
    redirect: 'manual',
    signal,
  };

  let requests = 0;
  let retries = 0;
  let http429 = 0;
  let responses = 0;
  let wireBytes = 0;
  let wireBytesKnown = true;
  let candidates = null;
  let jobs = [];
  const evidence = {};
  let lastError = 'BUDGET_EXHAUSTED';
  let state = 'skipped';
  let budgetStopped = false;
  let deadlineStopped = false;
  let deferredCooldown = false;
  let waitFailed = false;
  let aborted = false;
  let retryPending = false;
  let success = false;

  const markCooldown = (res) => {
    const at = now();
    const wait = retryAfterMs(res, at) || GAP_429_COOLDOWN_MS;
    cooldown.until = Math.max(cooldown.until, at + wait);
  };

  /** Abort-aware wait; false means the caller must stop. */
  const waitFor = async (ms) => {
    if (signal?.aborted) { aborted = true; return false; }
    if (deadline !== null && now() + ms >= deadline) {
      deadlineStopped = true;
      return false;
    }
    try {
      if (signal && typeof signal.addEventListener === 'function') {
        let onAbort;
        const aborting = new Promise((resolve) => {
          onAbort = () => resolve('aborted');
          signal.addEventListener('abort', onAbort, { once: true });
        });
        const sleeping = sleep(ms).then(() => 'slept');
        sleeping.catch(() => {});
        const result = await Promise.race([sleeping, aborting]);
        if (typeof signal.removeEventListener === 'function') {
          signal.removeEventListener('abort', onAbort);
        }
        if (result === 'aborted' || signal.aborted) { aborted = true; return false; }
      } else {
        await sleep(ms);
        if (signal?.aborted) { aborted = true; return false; }
      }
      return true;
    } catch (err) {
      if (signal?.aborted) { aborted = true; return false; }
      lastError = `E_WAIT: ${err?.message || String(err)}`;
      waitFailed = true;
      return false;
    }
  };

  if (signal?.aborted) aborted = true;
  else if (deadline !== null && now() >= deadline) deadlineStopped = true;
  else if (budget.attempts >= budget.maxAttempts) budgetStopped = true;
  else if (cooldown.until > now()) {
    const wait = cooldown.until - now();
    if (deadline !== null && now() + wait >= deadline) deferredCooldown = true;
    else await waitFor(wait);
  }

  for (let attempt = 1; attempt <= perQuery; attempt += 1) {
    if (deferredCooldown || waitFailed) break;
    if (signal?.aborted) { aborted = true; break; }
    if (deadline !== null && now() >= deadline) { deadlineStopped = true; break; }
    if (budget.attempts >= budget.maxAttempts) { budgetStopped = true; break; }

    budget.attempts += 1;
    requests += 1;
    if (retryPending) { retries += 1; retryPending = false; }

    let res;
    try {
      res = await transport(currentUrl.toString(), init);
    } catch (err) {
      // A thrown attempt has no measurable response; the aggregate stays null
      // even if a later attempt succeeds.
      wireBytesKnown = false;
      lastError = `E_TRANSPORT: ${err?.message || String(err)}`;
      if (signal?.aborted) { aborted = true; break; }
      if (attempt >= perQuery) break;
      if (budget.attempts >= budget.maxAttempts) { budgetStopped = true; break; }
      retryPending = true;
      if (!(await waitFor(delayMs(attempt)))) break;
      continue;
    }

    responses += 1;
    const length = contentLength(res);
    if (length === null) wireBytesKnown = false;
    else wireBytes += length;

    const status = Number(res?.status);
    const ok = typeof res?.ok === 'boolean' ? res.ok : status >= 200 && status < 300;
    if (status === 429) http429 += 1;

    if (REDIRECT_STATUSES.has(status)) {
      const location = firstHeader(res, 'location');
      if (!location) {
        lastError = `E_REDIRECT: HTTP ${status} without Location`;
        break;
      }
      let next;
      try {
        next = new URL(location, currentUrl);
      } catch {
        lastError = 'E_REDIRECT: invalid Location';
        break;
      }
      if (!sameSearchTarget(next, assignedUrl)) {
        lastError = 'E_REDIRECT: foreign host or changed query';
        break;
      }
      currentUrl = next;
      lastError = `HTTP ${status}`;
      if (attempt >= perQuery) {
        lastError = `E_REDIRECT: HTTP ${status} without remaining attempt`;
        break;
      }
      if (budget.attempts >= budget.maxAttempts) { budgetStopped = true; break; }
      if (deadline !== null && now() >= deadline) { deadlineStopped = true; break; }
      continue;
    }

    if (ok) {
      let body;
      try {
        body = await res.json();
      } catch (err) {
        lastError = `E_RESPONSE_JSON: ${err?.message || String(err)}`;
        break;
      }
      if (body === null || typeof body !== 'object' || !Array.isArray(body.data)) {
        lastError = 'E_RESPONSE_SCHEMA: data is not an array';
        break;
      }
      candidates = body.data.length;
      let skipped = 0;
      for (const row of body.data) {
        const mapped = mapPosting(row, query);
        if (!mapped) {
          skipped += 1;
          continue;
        }
        let hash;
        try {
          hash = digest(mapped.job);
        } catch {
          // Ill-formed evidence is a bad row, not a reason to lose the batch.
          skipped += 1;
          continue;
        }
        jobs.push(mapped.job);
        addEvidence(evidence, hash, mapped.evidence);
      }
      success = true;
      if (candidates > 0 && jobs.length === 0) {
        state = 'failed';
        lastError = `E_RESPONSE_SCHEMA: ${skipped} posting(s) missing company/title/stable URL`;
      } else if (skipped > 0) {
        state = 'partial';
        lastError = `DEGRADED: ${skipped} posting(s) missing company/title/stable URL`;
      } else {
        state = 'complete';
        lastError = 'OK';
      }
      break;
    }

    lastError = `HTTP ${status}`;
    if (status === 429 || status >= 500) {
      const cannotRetry = attempt >= perQuery
        || budget.attempts >= budget.maxAttempts
        || signal?.aborted;
      if (cannotRetry) {
        if (status === 429) markCooldown(res);
        if (budget.attempts >= budget.maxAttempts) budgetStopped = true;
        if (signal?.aborted) aborted = true;
        break;
      }
      const wait = Math.max(delayMs(attempt), retryAfterMs(res, now()));
      retryPending = true;
      if (!(await waitFor(wait))) {
        // A final 429 still leaves the shared host cooldown behind.
        if (status === 429) markCooldown(res);
        break;
      }
      continue;
    }
    break;
  }

  if (!success) {
    if (requests === 0) {
      state = waitFailed ? 'failed' : 'skipped';
      lastError = aborted ? 'ABORTED'
        : deadlineStopped ? 'DEADLINE_EXCEEDED'
          : deferredCooldown ? 'COOLDOWN_DEFERRED'
            : budgetStopped ? 'BUDGET_EXHAUSTED' : lastError;
    } else if (aborted || deadlineStopped || budgetStopped) {
      state = 'partial';
      const cause = aborted ? 'ABORTED'
        : deadlineStopped ? 'DEADLINE_EXCEEDED' : 'BUDGET_EXHAUSTED';
      lastError = `${cause} after ${lastError}`;
    } else {
      state = 'failed';
    }
  }

  const event = validate('Event', {
    unitId: unit.id,
    source: unit.source || GAP_SOURCE,
    state,
    reason: lastError,
    wallMs: Math.max(0, Math.round(now() - started)),
    boards: null,
    requests,
    retries,
    http429,
    wireBytes: responses > 0 && wireBytesKnown ? wireBytes : null,
    candidates,
    added: jobs.length,
    apiUsd: 0,
  });
  return { jobs, event, evidence };
}

const isMain = process.argv[1]
  && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  process.stderr.write('freehire-gap: legacy report retired; run the canonical gap stage via tools/ingest.mjs (collectQuery). No network or artifact writes performed.\n');
  process.exit(0);
}
