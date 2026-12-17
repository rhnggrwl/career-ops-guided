#!/usr/bin/env node
/**
 * link-follow.mjs — last mile for a company whose site is known but whose
 * careers page is not /careers or /jobs.
 *
 * Import-safe adapter. Fetch the homepage through the shared guarded transport
 * (manual redirects, public-destination validation, per-host gate, counted
 * attempts), look for an embedded ATS, otherwise follow the best
 * careers-looking anchor and classify the destination. Two logical requests
 * per company; cached negatives are keyed by the actual base URL.
 *
 * Canonical collector: tools/ingest/discover.mjs.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { classifyUrl, extractUrls, detectFromBody, isChallenge } from './ats.mjs';
import { createTransport, DestinationRejected, BudgetExhausted } from './freehire.mjs';
import { Gates, Semaphore } from './resolve.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, '..', '..');

export const USER_AGENT = 'Mozilla/5.0 (compatible; career-ops-coverage/1.0)';
export const FRESH_DAYS = 30;
export const DEFAULTS = {
  budget: 2500,
  concurrency: 8,
  spacingMs: 1000,
  timeoutMs: 12_000,
  bodyLimit: 400_000,
  freshDays: FRESH_DAYS,
};

export const CAREERS_TEXT = /(^|\b)(careers?|jobs?|join us|work with us|open roles|opportunities|hiring|employment)(\b|$)/i;
export const CAREERS_HREF = /\/(careers?|jobs?|join-?us|work-with-us|opportunities|hiring|en\/careers|company\/careers)(\/|$|\?|#)/i;
const BAD_HREF = /\.(pdf|jpg|jpeg|png|gif|svg|webp|zip|docx?)$/i;

function absoluteBaseUrl(value) {
  const raw = String(value ?? '').trim();
  if (!raw) return '';
  try {
    const url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(raw) ? raw : `https://${raw}`);
    url.hash = '';
    return url.href.replace(/\/$/, '');
  } catch {
    return raw;
  }
}

/** Negative/positive cache key is the actual input URL, not just the company. */
export function linkFollowCacheKey(company, baseUrl) {
  // Both the lookup and the write go through absoluteBaseUrl(), so a
  // scheme-less "acme.example" hits the same entry as "https://acme.example".
  // Legacy rows without a cache_key are keyed from base_url when present;
  // otherwise the old careers_url may differ and simply re-probe. That is a
  // conservative, non-blocking legacy miss.
  return `lf:${String(company ?? '').toLowerCase()}\u0000${absoluteBaseUrl(baseUrl)}`;
}

export function linkFollowRecordKey(row) {
  return row?.cache_key
    ?? linkFollowCacheKey(row?.company, row?.base_url ?? row?.careers_url ?? row?.url ?? '');
}

export function pickCareersLink(html, baseUrl) {
  const anchors = [];
  const re = /<a\b[^>]*href=["']([^"']+)["'][^>]*>([\s\S]{0,240}?)<\/a>/gi;
  let m;
  while ((m = re.exec(html)) && anchors.length < 400) {
    const raw = m[1].trim();
    if (!raw || raw.startsWith('#') || raw.startsWith('javascript:') || raw.startsWith('mailto:')) continue;
    if (BAD_HREF.test(raw)) continue;
    let abs;
    try { abs = new URL(raw, baseUrl).href; } catch { continue; }
    const text = m[2].replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
    const hrefScore = CAREERS_HREF.test(new URL(abs).pathname) ? 2 : 0;
    const textScore = CAREERS_TEXT.test(text) ? 2 : 0;
    const hostScore = new URL(abs).hostname === new URL(baseUrl).hostname ? 1 : 0;
    if (hrefScore + textScore === 0) continue;
    anchors.push({ url: abs, score: hrefScore + textScore + hostScore, text });
  }
  anchors.sort((a, b) => b.score - a.score);
  const atsLink = anchors.find((a) => {
    const cls = classifyUrl(a.url);
    return cls && (cls.board_key || cls.key_confidence === 'high');
  });
  return atsLink?.url || anchors[0]?.url || null;
}

async function fetchPage(url, runtime, opts) {
  const res = await runtime.fetchImpl(url, {
    headers: { 'user-agent': USER_AGENT, accept: 'text/html,application/xhtml+xml' },
    signal: AbortSignal.timeout(opts.timeoutMs ?? DEFAULTS.timeoutMs),
  });
  const body = res.status >= 200 && res.status < 300
    ? (await res.text()).slice(0, opts.bodyLimit ?? DEFAULTS.bodyLimit)
    : '';
  return { status: res.status, finalUrl: res.url || url, body };
}

function terminal(company, key, baseUrl, now, fields) {
  return {
    cache_key: key,
    company,
    base_url: baseUrl,
    checked_at: new Date(now).toISOString(),
    definitive: true,
    ...fields,
  };
}

function caught(err, company, key, baseUrl, now) {
  if (err instanceof DestinationRejected) {
    return {
      record: terminal(company, key, baseUrl, now, {
        outcome: 'blocked_destination', reason: String(err.message),
      }),
    };
  }
  if (err instanceof BudgetExhausted) return { pending: true };
  return { error: err };
}

function statusNegative(status) {
  return status === 404 || status === 410 ? `http_${status}` : null;
}

function isTransientStatus(status) {
  // 404/410 are classified before this call; every other non-2xx status is a
  // partial observation, never a definitive miss.
  return !(status >= 200 && status < 300);
}

async function followCareers(row, runtime, opts = {}, now = Date.now()) {
  const company = row.company;
  const rawBase = String(row.careers_url || row.website || row.url || '').trim();
  if (!rawBase) return { record: terminal(company, linkFollowCacheKey(company, ''), '', now, { outcome: 'no_url' }) };
  let baseUrl;
  try {
    baseUrl = new URL(rawBase.startsWith('http') ? rawBase : `https://${rawBase}`).href;
  } catch {
    return { record: terminal(company, linkFollowCacheKey(company, rawBase), rawBase, now, { outcome: 'bad_url' }) };
  }
  const key = linkFollowCacheKey(company, baseUrl);

  let home;
  try {
    home = await fetchPage(baseUrl, runtime, opts);
  } catch (err) {
    return caught(err, company, key, baseUrl, now);
  }
  const homeNegative = statusNegative(home.status);
  if (homeNegative) {
    return { record: terminal(company, key, baseUrl, now, { outcome: homeNegative, status: home.status }) };
  }
  if (isTransientStatus(home.status)) {
    return { error: new Error(`HTTP ${home.status} for ${baseUrl}`) };
  }
  if (isChallenge(home.status, home.body)) {
    return { error: new Error(`challenge at ${baseUrl}`) };
  }

  const direct = classifyUrl(home.finalUrl);
  if (direct?.board_key) {
    return {
      record: terminal(company, key, baseUrl, now, {
        outcome: 'resolved', ats: direct.ats, board_key: direct.board_key,
        final_url: home.finalUrl, source: 'final_host',
      }),
    };
  }

  const embedded = extractUrls(home.body, home.finalUrl)
    .map(classifyUrl)
    .filter((x) => x && x.board_key);
  if (embedded.length) {
    const best = embedded[0];
    return {
      record: terminal(company, key, baseUrl, now, {
        outcome: 'resolved', ats: best.ats, board_key: best.board_key,
        final_url: home.finalUrl, source: 'embedded',
      }),
    };
  }

  const link = pickCareersLink(home.body, home.finalUrl);
  if (!link) {
    return { record: terminal(company, key, baseUrl, now, { outcome: 'no_careers_link', final_url: home.finalUrl }) };
  }

  let page;
  try {
    page = await fetchPage(link, runtime, opts);
  } catch (err) {
    return caught(err, company, key, baseUrl, now);
  }
  const pageNegative = statusNegative(page.status);
  if (pageNegative) {
    return {
      record: terminal(company, key, baseUrl, now, {
        outcome: pageNegative, status: page.status, careers_url: link,
      }),
    };
  }
  if (isTransientStatus(page.status)) {
    return { error: new Error(`HTTP ${page.status} for ${link}`) };
  }
  if (isChallenge(page.status, page.body)) {
    return { error: new Error(`challenge at ${link}`) };
  }

  const byUrl = classifyUrl(page.finalUrl);
  const inBody = extractUrls(page.body, page.finalUrl)
    .map(classifyUrl)
    .filter((x) => x && x.board_key);
  const best = byUrl?.board_key ? byUrl : inBody[0] || null;
  const body = detectFromBody(page.body);
  if (best?.board_key) {
    return {
      record: terminal(company, key, baseUrl, now, {
        outcome: 'resolved', ats: best.ats, board_key: best.board_key,
        final_url: page.finalUrl, careers_url: link, source: 'link',
      }),
    };
  }
  return {
    record: terminal(company, key, baseUrl, now, {
      outcome: body ? 'ats_without_key' : 'custom',
      ats: body?.ats || null, final_url: page.finalUrl, careers_url: link,
    }),
  };
}

function isFresh(row, days, now) {
  const t = Date.parse(row?.checked_at ?? '');
  return Number.isFinite(t) && now - t < days * 86_400_000;
}

export async function collectLinkFollow({ companies, cache = new Map(), runtime, opts = {} }) {
  const now = runtime.now ?? Date.now();
  const freshDays = opts.freshDays ?? FRESH_DAYS;
  const reused = [];
  const queue = [];
  for (const row of companies) {
    const base = row.careers_url || row.website || row.url || '';
    const key = linkFollowCacheKey(row.company, base);
    const prev = cache.get(key);
    if (prev && prev.outcome !== 'error'
      && !opts.refresh && isFresh(prev, freshDays, now)) reused.push(prev);
    else queue.push({ ...row, _key: key, _base: base });
  }

  const records = [];
  let pending = 0;
  let errors = 0;
  const concurrency = Math.min(opts.concurrency ?? DEFAULTS.concurrency, Math.max(1, queue.length));
  async function worker() {
    for (;;) {
      const row = queue.shift();
      if (!row) return;
      if (runtime.budget.used >= runtime.budget.max) {
        pending++;
        continue;
      }
      const out = await followCareers(row, runtime, opts, now);
      if (out.pending) { pending++; continue; }
      if (out.error) { errors++; pending++; continue; }
      records.push(out.record);
      cache.set(row._key, out.record);
      opts.onRecord?.(out.record);
    }
  }
  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  records.sort((a, b) => String(a.company).localeCompare(String(b.company)));

  return {
    records,
    reused,
    pending,
    errors,
    requests: runtime.report?.requests ?? 0,
    definitiveMisses: records.filter((row) => !row.board_key && row.outcome !== 'blocked_destination').length,
    rejected: records.filter((row) => row.outcome === 'blocked_destination').length,
  };
}

/* ------------------------------------------------------------------ */
/* Standalone entry point                                              */
/* ------------------------------------------------------------------ */

function readBoards(file) {
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/).filter(Boolean);
  const header = lines.shift().split('\t');
  return lines.map((line) => {
    const cells = line.split('\t');
    const row = {};
    header.forEach((h, i) => { row[h.trim()] = cells[i] ?? ''; });
    return row;
  }).filter((row) => !row.board_key && row.careers_url);
}

function loadCache(file) {
  const map = new Map();
  if (!fs.existsSync(file)) return map;
  for (const line of fs.readFileSync(file, 'utf8').split('\n')) {
    if (!line.trim()) continue;
    try {
      const row = JSON.parse(line);
      if (row.company) map.set(linkFollowRecordKey(row), row);
    } catch { /* ignore a torn line */ }
  }
  return map;
}

async function main() {
  const args = process.argv.slice(2);
  const arg = (name, dflt) => {
    const i = args.indexOf(name);
    return i === -1 ? dflt : (args[i + 1] ?? dflt);
  };
  const limit = Number(arg('--limit', '0')) || Infinity;
  const out = path.join(ROOT, 'coverage/discovery/link-follow.jsonl');
  const rows = readBoards(path.join(ROOT, 'coverage/discovery/boards.tsv'))
    .slice(0, limit === Infinity ? undefined : limit);
  const cache = loadCache(out);
  const report = { requests: 0 };
  const runtime = {
    gates: new Gates({ domainSpacing: 1000, platformSpacing: 2000 }),
    global: new Semaphore(Number(arg('--concurrency', '8'))),
    budget: { used: 0, max: Number(arg('--budget', '2500')) },
    report,
    now: Date.now(),
  };
  runtime.fetchImpl = createTransport(globalThis.fetch, runtime, { spacingMs: 1000 });
  const result = await collectLinkFollow({
    companies: rows,
    cache,
    runtime,
    opts: {
      refresh: args.includes('--refresh'),
      concurrency: runtime.global.limit,
      onRecord: (row) => {
        fs.mkdirSync(path.dirname(out), { recursive: true });
        fs.appendFileSync(out, JSON.stringify(row) + '\n', 'utf8');
      },
    },
  });
  process.stderr.write(
    `link-follow: ${rows.length} companies, ${result.records.length} recorded, ` +
      `${result.reused.length} cached, ${result.pending} pending, ${result.requests} requests\n`,
  );
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  main().catch((err) => {
    process.stderr.write(`link-follow: fatal ${err?.stack || err}\n`);
    process.exit(1);
  });
}
