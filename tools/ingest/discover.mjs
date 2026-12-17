#!/usr/bin/env node
/**
 * discover.mjs — deterministic discovery evidence.
 *
 * Public API:
 *   discover(ctx, universe) -> Evidence[]      (tools/ingest/contracts.mjs)
 *   recognise(ctx, pairs)   -> recognizer rows (exported for wiring/tests)
 *
 * Injected side effects (no live defaults):
 *   ctx.fetchImpl        raw transport (wrapped by the guarded transport)
 *   ctx.paths            caches/TSVs/report paths
 *   ctx.jobseekEvidence  B2 adapter output (Evidence[], validated here)
 *   ctx.recognizer       {test:true, run} or pinned {command, sha256}
 *
 * Every HTTP attempt: manual redirects, public HTTP(S) destination validation,
 * destination-host gate >= spacingMs, and counted against the shared budget.
 *
 * Legacy inputs are imported even when the universe row has no domain:
 *   recognized.tsv, careers.tsv, boards.tsv, domains.tsv, domains-cache.jsonl,
 *   and saved probe rows in resolve cache. Enrichment reuses the pipeline's
 *   runEnrichment phase. runPipeline itself is not reused for resolve/redetect:
 *   it reads the universe from a TSV path, keys its caches by company rather
 *   than actual input, and treats transient failures as definitive unresolved
 *   rows. Those phases are preserved explicitly here under the guarded
 *   transport so the redirect/cache policy is enforced rather than inherited.
 */

import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import { classifyUrl, extractUrls, detectFromBody, isChallenge, looksLikeCareersPage, nameEvidence } from '../../coverage/discovery/ats.mjs';
import { collectFreehire, freehireRecordKey, createTransport, DestinationRejected, BudgetExhausted } from '../../coverage/discovery/freehire.mjs';
import { collectLinkFollow, linkFollowRecordKey } from '../../coverage/discovery/link-follow.mjs';
import { Budget, loadJsonlLatest, planEnrichment, runEnrichment } from '../../coverage/discovery/domains-enrich.mjs';
import { Gates, Semaphore } from '../../coverage/discovery/resolve.mjs';
import { validate } from './contracts.mjs';

export const DEFAULTS = {
  concurrency: 4,
  spacingMs: 1000,
  requestBudget: 2500,
  freshDays: 30,
  timeoutMs: 8000,
  bodyLimit: 400_000,
  maxRedirects: 2,
  enrichBudget: 700,
  stages: {
    enrich: true, freehire: true, linkFollow: true, probe: true,
    redetect: true, recognize: true,
  },
};

const USER_AGENT = 'careerops-coverage-research/1.0 (careers URL discovery; low-rate, robots-aware)';
const NETWORK_STAGES = ['enrich', 'freehire', 'linkFollow', 'probe', 'redetect'];
const CONFIDENCE_RANK = { low: 0, medium: 1, high: 2 };

function err(code, message) {
  const error = new Error(`${code}: ${message}`);
  error.code = code;
  return error;
}

function byteCompare(a, b) {
  return Buffer.compare(Buffer.from(a, 'utf8'), Buffer.from(b, 'utf8'));
}

function iso(now) {
  return new Date(now).toISOString();
}

function isFresh(row, days, now) {
  const t = Date.parse(row?.checked_at ?? '');
  return Number.isFinite(t) && now - t < days * 86_400_000;
}

function normalizeUrl(value) {
  try {
    const url = new URL(String(value));
    url.hash = '';
    return url.href.replace(/\/$/, '');
  } catch {
    return String(value ?? '').trim();
  }
}

function readJsonl(file) {
  if (!file || !fs.existsSync(file)) return [];
  const rows = [];
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (!line.trim()) continue;
    try { rows.push(JSON.parse(line)); } catch { /* malformed legacy line */ }
  }
  return rows;
}

function loadByKey(file, keyFn) {
  const map = new Map();
  for (const row of readJsonl(file)) {
    if (!row || typeof row !== 'object') continue;
    map.set(keyFn(row), row);
  }
  return map;
}

function appendJsonl(file, row) {
  if (!file) return;
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.appendFileSync(file, JSON.stringify(row) + '\n', 'utf8');
}

function readTsv(file) {
  if (!file || !fs.existsSync(file)) return [];
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/).filter(Boolean);
  if (!lines.length) return [];
  const header = lines.shift().split('\t').map((h) => h.trim().toLowerCase());
  const rows = [];
  for (const line of lines) {
    const cells = line.split('\t');
    if (cells.length !== header.length) continue; // malformed legacy row
    const row = {};
    header.forEach((h, i) => { row[h] = cells[i] ?? ''; });
    rows.push(row);
  }
  return rows;
}

/* ------------------------------------------------------------------ */
/* Evidence helpers                                                    */
/* ------------------------------------------------------------------ */

function evidenceOf(company, kind, value, url, confidence, ats = null) {
  return {
    company,
    kind,
    value: String(value ?? ''),
    url: url || null,
    confidence: CONFIDENCE_RANK[confidence] === undefined ? 'medium' : confidence,
    ats: ats || null,
  };
}

function addEvidence(map, item) {
  if (!item?.company || !item?.value) return;
  const key = [item.company, item.kind, item.value, item.ats ?? ''].join('\u0000');
  const prev = map.get(key);
  if (!prev || (CONFIDENCE_RANK[item.confidence] ?? 0) > (CONFIDENCE_RANK[prev.confidence] ?? 0)) {
    map.set(key, item);
  }
}

function normalizeUniverse(universe) {
  if (!Array.isArray(universe)) throw err('E_SCHEMA', 'universe must be an array');
  const rows = [];
  const seen = new Set();
  for (const item of universe) {
    const company = String(typeof item === 'string' ? item : item?.company ?? '').trim();
    if (!company || seen.has(company.toLowerCase())) continue;
    seen.add(company.toLowerCase());
    rows.push(typeof item === 'string' ? { company } : { ...item, company });
  }
  return rows;
}

function validJobseekEvidence(list) {
  if (list === undefined) return [];
  if (!Array.isArray(list)) throw err('E_SCHEMA', 'ctx.jobseekEvidence must be an array');
  return list.map((item, i) => {
    validate('Evidence', item);
    if (item.kind !== 'jobseek') throw err('E_SCHEMA', `ctx.jobseekEvidence[${i}] must be kind jobseek`);
    return { ...item };
  });
}

/* ------------------------------------------------------------------ */
/* Legacy inputs                                                       */
/* ------------------------------------------------------------------ */

function importLegacy(paths, rows, evidence) {
  const universe = new Set(rows.map((row) => row.company.toLowerCase()));
  const display = new Map(rows.map((row) => [row.company.toLowerCase(), row.company]));
  const own = (company) => universe.has(String(company ?? '').toLowerCase());
  const nameOf = (company) => display.get(String(company ?? '').toLowerCase()) ?? company;

  for (const row of rows) {
    if (row.domain) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'domain', row.domain,
        /^https?:\/\//i.test(row.domain) ? row.domain : `https://${row.domain}`,
        row.confidence ?? 'medium'));
    }
  }

  // recognized.tsv: company, source, board, canonical, 0|1 (no header).
  if (paths.recognized && fs.existsSync(paths.recognized)) {
    for (const raw of fs.readFileSync(paths.recognized, 'utf8').split(/\r?\n/)) {
      if (!raw.trim()) continue;
      const cells = raw.split('\t');
      if (cells.length !== 5) continue;
      const [company, source, board, canonical, ok] = cells;
      if (String(company).toLowerCase() === 'company') continue;
      if (ok !== '1' || !source || !board || !own(company)) continue;
      addEvidence(evidence, evidenceOf(nameOf(company), 'recognized', board, canonical, 'high', source));
    }
  }

  // careers.tsv: company ring domain careers_url ats board_key confidence source checked_at
  for (const row of readTsv(paths.careers)) {
    if (!own(row.company)) continue;
    if (row.domain) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'domain', row.domain,
        /^https?:\/\//i.test(row.domain) ? row.domain : `https://${row.domain}`,
        row.confidence || 'medium'));
    }
    if (row.ats && row.board_key && row.ats !== 'custom') {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'probe', row.board_key,
        row.careers_url || null, row.confidence || 'medium', row.ats));
    } else if (row.careers_url) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'careers', row.careers_url,
        row.careers_url, row.confidence || 'low'));
    }
  }

  // boards.tsv: company ring ats board_key careers_url source confidence note
  for (const row of readTsv(paths.boards)) {
    if (!own(row.company)) continue;
    if (row.ats && row.board_key && row.ats !== 'custom') {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'probe', row.board_key,
        row.careers_url || null, row.confidence || 'medium', row.ats));
    } else if (row.careers_url) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'careers', row.careers_url,
        row.careers_url, row.confidence || 'low'));
    }
  }

  // domains.tsv: company domain source confidence checked_at reason
  for (const row of readTsv(paths.domains)) {
    if (!own(row.company) || !row.domain) continue;
    addEvidence(evidence, evidenceOf(nameOf(row.company), 'domain', row.domain,
      /^https?:\/\//i.test(row.domain) ? row.domain : `https://${row.domain}`,
      row.confidence || 'medium'));
  }

  // domains-cache.jsonl: latest enrichment rows (read-only legacy input).
  for (const row of readJsonl(paths.domainCache)) {
    if (!own(row.company) || !row.domain) continue;
    addEvidence(evidence, evidenceOf(nameOf(row.company), 'domain', row.domain,
      `https://${String(row.domain).replace(/^https?:\/\//, '')}`, row.confidence || 'medium'));
  }

  // Saved probes: import even when the universe row has no domain.
  for (const row of readJsonl(paths.resolveCache)) {    if (!own(row.company)) continue;
    if (row.domain) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'domain', row.domain,
        `https://${String(row.domain).replace(/^https?:\/\//, '')}`, row.confidence || 'medium'));
    }
    if (row.ats && row.board_key && row.ats !== 'custom') {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'probe', row.board_key,
        row.final_url || row.url || null, row.confidence || 'medium', row.ats));
    } else if (row.final_url || row.url) {
      addEvidence(evidence, evidenceOf(nameOf(row.company), 'careers', row.final_url || row.url,
        row.final_url || row.url, row.confidence || 'low'));
    }
  }
}

function domainHost(value) {
  try {
    return new URL(/^https?:\/\//i.test(value) ? value : `https://${value}`).hostname.replace(/^www\./, '');
  } catch {
    return null;
  }
}

function domainsFromEvidence(evidence) {
  const map = new Map();
  for (const item of evidence.values()) {
    if (item.kind !== 'domain' || !item.value) continue;
    const host = domainHost(item.value);
    if (!host) continue;
    const key = item.company.toLowerCase();
    const prev = map.get(key);
    if (!prev || (CONFIDENCE_RANK[item.confidence] ?? 0) > (CONFIDENCE_RANK[prev.confidence] ?? 0)) {
      map.set(key, { domain: host, confidence: item.confidence });
    }
  }
  return map;
}

/* ------------------------------------------------------------------ */
/* Recognizer                                                          */
/* ------------------------------------------------------------------ */

function sha256File(file) {
  return createHash('sha256').update(fs.readFileSync(file)).digest('hex');
}

/**
 * Production recognizers must be digest-pinned and checked before any cache
 * write or network request. Function injection is allowed only when explicitly
 * marked `test: true`.
 */
export function preflightRecognizer(spec) {
  if (!spec) throw err('E_RECOGNIZER', 'ctx.recognizer is required');
  if (typeof spec === 'function') {
    throw err('E_RECOGNIZER_INJECTION', 'function recognizer must be passed as {test:true,run}');
  }
  if (typeof spec.run === 'function') {
    if (spec.test !== true) throw err('E_RECOGNIZER_INJECTION', 'test recognizer must set test:true');
    return 'test';
  }
  if (typeof spec.command === 'string') {
    if (!spec.sha256) throw err('E_RECOGNIZER_PIN', 'production recognizer requires a pinned sha256');
    let actual;
    try {
      actual = sha256File(spec.command);
    } catch (readErr) {
      throw err('E_RECOGNIZER_PIN', `cannot read pinned recognizer ${spec.command}: ${readErr?.message ?? readErr}`);
    }
    if (actual !== spec.sha256) throw err('E_RECOGNIZER_PIN', `recognizer digest drift for ${spec.command}`);
    return 'command';
  }
  throw err('E_RECOGNIZER', 'unsupported recognizer descriptor');
}

export function parseRecognizerOutput(text) {
  const out = [];
  for (const raw of String(text).split('\n')) {
    const line = raw.replace(/\r$/, '');
    if (!line.trim()) continue;
    const cells = line.split('\t');
    if (cells.length !== 5) throw err('E_RECOGNIZER', `expected 5 cells, got ${cells.length}`);
    const [company, source, board, canonical, flag] = cells;
    if (flag !== '0' && flag !== '1') throw err('E_RECOGNIZER', `invalid ok flag ${flag}`);
    if (flag === '1' && (!source || !board)) throw err('E_RECOGNIZER', 'positive row lacks source/board');
    if (!company) throw err('E_RECOGNIZER', 'missing company');
    out.push({ company, source, board, canonical, ok: flag === '1' });
  }
  return out;
}

export async function recognise(ctx, pairs) {
  if (!pairs.length) return [];
  const spec = ctx.recognizer;
  if (!spec) throw err('E_RECOGNIZER', 'ctx.recognizer is required');
  const kind = preflightRecognizer(spec);
  const input = pairs.map((pair) => `${pair.company}\t${pair.url}`).join('\n') + '\n';
  let text;
  if (kind === 'test') {
    text = await spec.run(input);
  } else {
    const run = spawnSync(spec.command, spec.args ?? [], {
      input, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024,
    });
    if (run.error) throw err('E_RECOGNIZER', String(run.error.message));
    if (run.status !== 0) throw err('E_RECOGNIZER', `recognizer exited ${run.status}`);
    text = run.stdout;
  }
  if (Array.isArray(text)) text = text.join('\n');
  return parseRecognizerOutput(text ?? '');
}

/* ------------------------------------------------------------------ */
/* Enrichment (reuse pipeline phase)                                   */
/* ------------------------------------------------------------------ */

async function enrichPhase({ rows, paths, runtime, opts, now, evidence, report }) {
  const companies = rows.map((row) => ({
    company: row.company, ring: row.ring ?? '', match_kind: row.match_kind ?? '',
    stratum: row.stratum ?? '',
  }));
  const domainCache = loadJsonlLatest(paths.domainCache);
  const resolveCache = loadJsonlLatest(paths.resolveCache);
  const plan = planEnrichment({ companies, domainCache, resolveCache, opts: { ...opts, now } });
  const remaining = Math.max(0, runtime.budget.max - runtime.budget.used);
  if (!plan.sample.length) return { attempted: 0, pending: 0 };
  if (remaining === 0) {
    report.pending += plan.sample.length;
    return { attempted: 0, pending: plan.sample.length };
  }
  // runEnrichment builds its own inner scheduler so the guarded transport is
  // not asked to re-acquire the same gate and deadlock. Its transport gets a
  // private budget (so a mid-flight BudgetExhausted is never misclassified and
  // cached as an error row); actual attempts are charged to the shared budget
  // when the phase returns.
  const localBudget = new Budget(Math.min(opts.enrichBudget, remaining));
  const startAttempts = report.requests;
  const transportRuntime = { ...runtime, budget: { used: 0, max: Number.MAX_SAFE_INTEGER } };
  const enrichFetch = createTransport(runtime.rawFetch, transportRuntime, {
    spacingMs: opts.spacingMs, maxRedirects: opts.maxRedirects,
  });
  const transient = (row) => /error|blocked|timeout|cap|budget|429|403|5\d\d|no_response/i.test(String(row?.reason ?? ''));
  const append = (row) => {
    // Never persist a transient enrichment failure as a definitive negative.
    if (transient(row)) return;
    if (paths.domainCache) appendJsonl(paths.domainCache, row);
  };
  const result = await runEnrichment({
    ...opts,
    plan,
    domainCache: paths.domainCache,
    resolveCache,
    now,
    fetchImpl: enrichFetch,
    budget: localBudget,
    hostStopped: new Map(),
    append,
  });
  runtime.budget.used = Math.min(runtime.budget.max, runtime.budget.used + (report.requests - startAttempts));
  let pending = result.not_run ?? 0;
  for (const row of result.results ?? []) {
    if (transient(row)) pending++;
    if (!row.domain) continue;
    addEvidence(evidence, evidenceOf(row.company, 'domain', row.domain,
      `https://${String(row.domain).replace(/^https?:\/\//, '')}`, row.confidence || 'medium'));
  }
  report.pending += pending;
  return { attempted: result.attempted ?? 0, pending };
}

/* ------------------------------------------------------------------ */
/* Probe                                                               */
/* ------------------------------------------------------------------ */

export function probeCacheKey(company, domain) {
  return `pr:${String(company).toLowerCase()}\u0000${String(domain ?? '').toLowerCase()}`;
}

export function probeRecordKey(row) {
  return row?.cache_key ?? probeCacheKey(row?.company, row?.domain ?? '');
}

function boardConfidence(cls, evidence) {
  if (!cls) return 'low';
  if (cls.source === 'host' && cls.board_key && cls.key_confidence === 'high') {
    return evidence ? 'high' : 'medium';
  }
  if (cls.source === 'host' && cls.key_confidence === 'medium') return 'medium';
  if (cls.source === 'host') return evidence ? 'medium' : 'low';
  if (cls.source === 'body-link') return evidence ? 'medium' : 'low';
  return 'low';
}

function detectPage(page, company) {
  const evidence = nameEvidence(company, page.body ?? '');
  const direct = classifyUrl(page.finalUrl);
  if (direct) {
    return {
      ats: direct.ats, board_key: direct.board_key,
      confidence: boardConfidence(direct, evidence),
      detected_via: 'final_host',
    };
  }
  for (const href of extractUrls(page.body ?? '', page.finalUrl)) {
    const cls = classifyUrl(href);
    if (!cls) continue;
    if (cls.ats === 'workday' && !cls.board_key) continue;
    return {
      ats: cls.ats, board_key: cls.board_key,
      confidence: evidence ? 'medium' : 'low', detected_via: 'body_link',
    };
  }
  const bodyHit = detectFromBody(page.body ?? '');
  if (bodyHit) {
    return { ats: bodyHit.ats, board_key: null, confidence: 'medium', detected_via: 'body_marker' };
  }
  if (looksLikeCareersPage(page.finalUrl, page.status, page.body ?? '')) {
    return { ats: 'custom', board_key: null, confidence: 'low', detected_via: 'careers_page' };
  }
  return null;
}

function probeBlocked(target, key, now, attempts, reason) {
  return {
    record: {
      cache_key: key, company: target.company, domain: target.domain,
      checked_at: iso(now), status: 0, ats: null, board_key: null,
      confidence: 'low', outcome: 'blocked', reason, requests: attempts,
      definitive: true,
    },
  };
}

async function probeOne(target, runtime, opts, now) {
  const key = probeCacheKey(target.company, target.domain);
  const startRequests = runtime.report?.requests ?? 0;
  const actualRequests = () => (runtime.report?.requests ?? startRequests) - startRequests;
  async function get(pathname) {
    const url = `https://${target.domain}${pathname}`;
    const res = await runtime.fetchImpl(url, {
      headers: { 'user-agent': USER_AGENT, accept: 'text/html,application/xhtml+xml;q=0.9,*/*;q=0.8' },
      signal: AbortSignal.timeout(opts.timeoutMs),
    });
    const body = res.status >= 200 && res.status < 300
      ? (await res.text()).slice(0, opts.bodyLimit) : '';
    return { status: res.status, finalUrl: res.url || url, body, url };
  }
  function caught(error) {
    if (error instanceof DestinationRejected) return probeBlocked(target, key, now, actualRequests(), 'destination_rejected');
    return { pending: true };
  }

  let page;
  try {
    page = await get('/careers');
  } catch (error) {
    return caught(error);
  }
  if (page.status === 429 || page.status === 403 || page.status >= 500) return { pending: true };
  if (isChallenge(page.status, page.body)) return { pending: true };
  let detected = detectPage(page, target.company);
  if (!detected) {
    try {
      page = await get('/jobs');
    } catch (error) {
      return caught(error);
    }
    if (page.status === 429 || page.status === 403 || page.status >= 500) return { pending: true };
    if (isChallenge(page.status, page.body)) return { pending: true };
    detected = detectPage(page, target.company);
  }
  const definitive = page.status === 404 || page.status === 410
    || (page.status >= 200 && page.status < 300);
  if (!definitive) return { pending: true };

  const base = {
    cache_key: key, company: target.company, domain: target.domain,
    checked_at: iso(now), url: page.url, final_url: page.finalUrl,
    status: page.status, requests: actualRequests(), definitive: true,
  };
  if (detected?.board_key && detected.ats && detected.ats !== 'custom') {
    return {
      record: {
        ...base, ats: detected.ats, board_key: detected.board_key,
        confidence: detected.confidence, outcome: 'resolved',
        reason: 'ats_detected', detected_via: detected.detected_via,
      },
    };
  }
  if (detected?.ats === 'custom') {
    return {
      record: {
        ...base, ats: 'custom', board_key: null, confidence: 'low',
        outcome: 'custom', reason: 'own_domain_careers_page',
      },
    };
  }
  return {
    record: {
      ...base, ats: null, board_key: null, confidence: 'low', outcome: 'unresolved',
      reason: page.status === 404 || page.status === 410 ? 'http_404_both' : 'no_careers_signals',
    },
  };
}

async function probePhase({ rows, domains, cache, runtime, opts, now }) {
  const targets = rows
    .map((row) => ({ company: row.company, domain: domains.get(row.company.toLowerCase())?.domain }))
    .filter((target) => target.domain);
  const reused = [];
  const queue = [];
  for (const target of targets) {
    const prev = cache.get(probeCacheKey(target.company, target.domain));
    if (prev && prev.outcome !== 'error' && !(Number(prev.status) >= 500)
      && !opts.refresh && isFresh(prev, opts.freshDays, now)) reused.push(prev);
    else queue.push(target);
  }
  const records = [];
  let pending = 0;
  const concurrency = Math.min(opts.concurrency, Math.max(1, queue.length));
  async function worker() {
    for (;;) {
      const target = queue.shift();
      if (!target) return;
      if (runtime.budget.used >= runtime.budget.max) { pending++; continue; }
      const out = await probeOne(target, runtime, opts, now);
      if (out.pending) { pending++; continue; }
      records.push(out.record);
      cache.set(out.record.cache_key, out.record);
      appendJsonl(opts.resolveCache, out.record);
    }
  }
  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  return { records, reused, pending };
}

/* ------------------------------------------------------------------ */
/* Redetect (explicit guarded phase)                                   */
/* ------------------------------------------------------------------ */

export function redetectCacheKey(company, finalUrl) {
  return `rd:${String(company).toLowerCase()}\u0000${normalizeUrl(finalUrl)}`;
}

export function redetectRecordKey(row) {
  return row?.cache_key ?? redetectCacheKey(row?.company, row?.final_url ?? row?.url ?? '');
}

async function redetectPhase({ rows, probeCache, cache, runtime, opts, now }) {
  const universe = new Set(rows.map((row) => row.company.toLowerCase()));
  const candidates = [...probeCache.values()].filter((row) => (
    universe.has(String(row.company).toLowerCase())
    && row.final_url
    && !row.board_key
    && [null, '', 'custom', 'unknown', 'none'].includes(row.ats ?? '')
  ));
  const records = [];
  const resolved = [];
  let pending = 0;
  let skipped = 0;
  for (const row of candidates) {
    const key = redetectCacheKey(row.company, row.final_url);
    const prev = cache.get(key);
    if (prev && prev.outcome !== 'error'
      && !opts.refresh && isFresh(prev, opts.freshDays, now)) { skipped++; continue; }
    if (runtime.budget.used >= runtime.budget.max) { pending++; continue; }
    let page;
    try {
      const res = await runtime.fetchImpl(row.final_url, {
        headers: { 'user-agent': USER_AGENT, accept: 'text/html,application/xhtml+xml' },
        signal: AbortSignal.timeout(opts.timeoutMs),
      });
      if (res.status === 429 || res.status === 403 || res.status >= 500) { pending++; continue; }
      if (res.status === 404 || res.status === 410) {
        const negative = {
          cache_key: key, company: row.company, final_url: row.final_url,
          checked_at: iso(now), ats: row.ats ?? null, board_key: null,
          outcome: 'unresolved', reason: `http_${res.status}`, definitive: true,
        };
        records.push(negative);
        cache.set(key, negative);
        appendJsonl(opts.redetectCache, negative);
        continue;
      }
      const body = res.status >= 200 && res.status < 300
        ? (await res.text()).slice(0, opts.bodyLimit) : '';
      page = { status: res.status, finalUrl: res.url || row.final_url, body };
    } catch (error) {
      if (error instanceof DestinationRejected) {
        const rejected = {
          cache_key: key, company: row.company, final_url: row.final_url,
          checked_at: iso(now), ats: row.ats ?? null, board_key: null,
          outcome: 'blocked', reason: 'destination_rejected', definitive: true,
        };
        records.push(rejected);
        cache.set(key, rejected);
        appendJsonl(opts.redetectCache, rejected);
        continue;
      }
      pending++;
      continue;
    }
    if (!(page.status >= 200 && page.status < 300)) { pending++; continue; }
    const detected = detectPage(page, row.company);
    if (detected?.board_key && detected.ats && detected.ats !== 'custom') {
      const updated = {
        ...row,
        cache_key: probeRecordKey(row),
        checked_at: iso(now), final_url: page.finalUrl,
        ats: detected.ats, board_key: detected.board_key,
        confidence: detected.confidence, outcome: 'resolved', reason: 'redetected',
        requests: 1, definitive: true,
      };
      probeCache.set(updated.cache_key, updated);
      resolved.push(updated);
      appendJsonl(opts.resolveCache, updated);
      const positive = {
        cache_key: key, company: row.company, final_url: page.finalUrl,
        checked_at: iso(now), ats: detected.ats, board_key: detected.board_key,
        outcome: 'resolved', definitive: true,
      };
      records.push(positive);
      cache.set(key, positive);
      appendJsonl(opts.redetectCache, positive);
    } else {
      const negative = {
        cache_key: key, company: row.company, final_url: page.finalUrl,
        checked_at: iso(now), ats: detected?.ats ?? row.ats ?? null, board_key: null,
        outcome: 'unresolved', reason: detected ? 'no_board_key' : 'no_careers_signals',
        definitive: true,
      };
      records.push(negative);
      cache.set(key, negative);
      appendJsonl(opts.redetectCache, negative);
    }
  }
  return { records, resolved, pending, skipped };
}

/* ------------------------------------------------------------------ */
/* Main                                                                */
/* ------------------------------------------------------------------ */

export async function discover(ctx, universe) {
  if (!ctx || typeof ctx !== 'object') throw err('E_SCHEMA', 'ctx is required');
  const rows = normalizeUniverse(universe);
  const paths = ctx.paths ?? {};
  const opts = { ...DEFAULTS, ...(ctx.discovery ?? {}) };
  for (const key of Object.keys(DEFAULTS)) {
    if (key !== 'stages' && ctx[key] !== undefined) opts[key] = ctx[key];
  }
  opts.refresh = Boolean(ctx.refresh ?? opts.refresh);
  opts.resolveCache = paths.resolveCache;
  opts.redetectCache = paths.redetectCache;
  const stages = { ...DEFAULTS.stages, ...(ctx.stages ?? {}) };
  const now = ctx.now ?? Date.now();

  // Pin/validate the recognizer before any cache write or network request.
  if (stages.recognize) preflightRecognizer(ctx.recognizer);

  const report = {
    requests: 0, cacheHits: 0, pending: 0, definitiveMisses: 0,
    rejected: 0, partial: false, stages: {},
  };
  const runtime = {
    gates: ctx.gates ?? new Gates({ domainSpacing: opts.spacingMs, platformSpacing: opts.spacingMs * 2 }),
    global: ctx.global ?? new Semaphore(opts.concurrency),
    budget: ctx.budget ?? { used: 0, max: opts.requestBudget },
    report,
    now,
    rawFetch: ctx.fetchImpl ?? null,
    fetchImpl: null,
  };
  runtime.fetchImpl = createTransport(ctx.fetchImpl ?? null, runtime, {
    spacingMs: opts.spacingMs, maxRedirects: opts.maxRedirects,
  });
  if (NETWORK_STAGES.some((stage) => stages[stage]) && typeof ctx.fetchImpl !== 'function') {
    throw err('E_TRANSPORT', 'ctx.fetchImpl is required for network stages');
  }

  const evidence = new Map();
  importLegacy(paths, rows, evidence);
  for (const item of validJobseekEvidence(ctx.jobseekEvidence)) {
    addEvidence(evidence, item);
  }

  if (stages.enrich) {
    const out = await enrichPhase({ rows, paths, runtime, opts, now, evidence, report });
    report.stages.enrich = out;
  }

  let domains = domainsFromEvidence(evidence);

  if (stages.freehire) {
    const cache = loadByKey(paths.freehireCache, freehireRecordKey);
    const out = await collectFreehire({
      companies: rows.map((row) => row.company),
      cache,
      runtime,
      opts: {
        freshDays: opts.freshDays, timeoutMs: opts.timeoutMs,
        refresh: opts.refresh,
        onRecord: (row) => appendJsonl(paths.freehireCache, row),
      },
    });
    for (const row of [...out.records, ...out.reused]) {
      if (row.match === 'exact' && row.website) {
        addEvidence(evidence, evidenceOf(row.company, 'freehire', row.slug || row.website, row.website, 'medium'));
      }
    }
    report.stages.freehire = {
      cacheHits: out.reused.length, pending: out.pending,
      definitiveMisses: out.definitiveMisses, rejected: out.rejected,
    };
    report.cacheHits += out.reused.length;
    report.pending += out.pending;
    report.definitiveMisses += out.definitiveMisses;
    report.rejected += out.rejected;
  }

  if (stages.linkFollow) {
    const cache = loadByKey(paths.linkFollowCache, linkFollowRecordKey);
    const urlByCompany = new Map();
    for (const item of evidence.values()) {
      if (item.url && ['freehire', 'careers', 'domain'].includes(item.kind)) {
        urlByCompany.set(item.company.toLowerCase(), item.url);
      }
    }
    const candidates = rows.map((row) => ({
      company: row.company,
      careers_url: row.careers_url || row.website || row.url
        || urlByCompany.get(row.company.toLowerCase()),
    })).filter((row) => row.careers_url);
    const out = await collectLinkFollow({
      companies: candidates,
      cache,
      runtime,
      opts: {
        concurrency: opts.concurrency, timeoutMs: opts.timeoutMs,
        bodyLimit: opts.bodyLimit, freshDays: opts.freshDays,
        refresh: opts.refresh,
        onRecord: (row) => appendJsonl(paths.linkFollowCache, row),
      },
    });
    for (const row of [...out.records, ...out.reused]) {
      if (row.outcome === 'resolved' && row.board_key && row.ats) {
        addEvidence(evidence, evidenceOf(row.company, 'probe', row.board_key, row.final_url, 'medium', row.ats));
      } else if (row.final_url && !row.board_key && row.outcome !== 'blocked_destination') {
        addEvidence(evidence, evidenceOf(row.company, 'careers', row.final_url, row.final_url,
          row.outcome === 'custom' ? 'low' : 'medium'));
      }
    }
    report.stages.linkFollow = {
      cacheHits: out.reused.length, pending: out.pending,
      definitiveMisses: out.definitiveMisses, rejected: out.rejected,
    };
    report.cacheHits += out.reused.length;
    report.pending += out.pending;
    report.definitiveMisses += out.definitiveMisses;
    report.rejected += out.rejected;
  }

  if (stages.probe) {
    domains = domainsFromEvidence(evidence);
    const cache = loadByKey(paths.resolveCache, probeRecordKey);
    const out = await probePhase({ rows, domains, cache, runtime, opts, now });
    for (const row of [...out.records, ...out.reused]) {
      if (row.board_key && row.ats && row.ats !== 'custom') {
        addEvidence(evidence, evidenceOf(row.company, 'probe', row.board_key,
          row.final_url ?? row.url ?? null, row.confidence ?? 'medium', row.ats));
      } else if (row.final_url && row.status >= 200 && row.status < 300
        && (row.outcome === 'custom' || row.outcome === 'unresolved')) {
        addEvidence(evidence, evidenceOf(row.company, 'careers', row.final_url, row.final_url, 'low'));
      }
    }
    const rejected = out.records.filter((row) => row.outcome === 'blocked').length;
    report.stages.probe = {
      cacheHits: out.reused.length, pending: out.pending,
      definitiveMisses: out.records.filter((row) => row.outcome === 'unresolved').length,
      rejected,
    };
    report.cacheHits += out.reused.length;
    report.pending += out.pending;
    report.definitiveMisses += report.stages.probe.definitiveMisses;
    report.rejected += rejected;
  }

  if (stages.redetect) {
    const probeCache = loadByKey(paths.resolveCache, probeRecordKey);
    const cache = loadByKey(paths.redetectCache, redetectRecordKey);
    const out = await redetectPhase({ rows, probeCache, cache, runtime, opts, now });
    for (const row of out.resolved) {
      addEvidence(evidence, evidenceOf(row.company, 'probe', row.board_key,
        row.final_url ?? null, row.confidence ?? 'medium', row.ats));
    }
    report.stages.redetect = {
      cacheHits: out.skipped, pending: out.pending,
      definitiveMisses: out.records.filter((row) => row.outcome === 'unresolved').length,
      rejected: out.records.filter((row) => row.outcome === 'blocked').length,
    };
    report.cacheHits += out.skipped;
    report.pending += out.pending;
    report.definitiveMisses += report.stages.redetect.definitiveMisses;
    report.rejected += report.stages.redetect.rejected;
  }

  if (stages.recognize) {
    const pairs = [];
    const seen = new Set();
    const pair = (company, url) => {
      if (!url) return;
      let abs;
      try { abs = new URL(/^https?:\/\//i.test(url) ? url : `https://${url}`).href; } catch { return; }
      const key = `${company}\u0000${abs}`;
      if (seen.has(key)) return;
      seen.add(key);
      pairs.push({ company, url: abs });
    };
    for (const row of rows) pair(row.company, row.website || row.careers_url || row.url);
    for (const item of evidence.values()) pair(item.company, item.url);
    pairs.sort((a, b) => byteCompare(a.company, b.company) || byteCompare(a.url, b.url));
    for (const row of await recognise(ctx, pairs)) {
      if (!row.ok || !row.source || !row.board) continue;
      addEvidence(evidence, evidenceOf(row.company, 'recognized', row.board, row.canonical || null, 'high', row.source));
    }
  }

  report.partial = report.pending > 0;
  ctx.discoveryReport = report;
  if (paths.report) {
    fs.mkdirSync(path.dirname(paths.report), { recursive: true });
    fs.writeFileSync(paths.report, JSON.stringify(report, null, 2) + '\n', 'utf8');
  }

  return [...evidence.values()].sort((a, b) => (
    byteCompare(a.company, b.company)
    || byteCompare(a.kind, b.kind)
    || byteCompare(a.value, b.value)
    || byteCompare(a.ats ?? '', b.ats ?? '')
  ));
}

export default discover;
