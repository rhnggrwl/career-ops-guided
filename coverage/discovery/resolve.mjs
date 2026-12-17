#!/usr/bin/env node
// careers-URL discovery resolver.
//
// For each company: derive ONE likely domain, then try /careers and /jobs (at
// most two initial URLs). Follow at most two redirects, 4s timeout. Detect the
// ATS from the final URL host and the page body. Cache every result.
//
// Two scheduling modes share the same probe logic:
//   --mode sequential   1 request in flight
//   --mode parallel     12 in flight by default, 1 per registrable domain,
//                       >=1s between requests to the same domain, 2s and one
//                       slot for shared site-builder platforms.
//
// Usage:
//   node resolve.mjs --input pilot.tsv --mode sequential --out results-seq.jsonl
//   node resolve.mjs --input pilot.tsv --mode parallel   --out results-par.jsonl
// Options: --budget 120 --concurrency 12 --refresh --run-label label
//          --cache cache.jsonl --fresh-days 30 --limit N

import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { resolveDomain, registrableDomain, sharedPlatform } from "./domains.mjs";
import {
  classifyUrl,
  extractUrls,
  detectFromBody,
  isChallenge,
  looksLikeCareersPage,
  nameEvidence,
} from "./ats.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));

const DEFAULTS = {
  input: path.join(HERE, "..", "universe.tsv"),
  mode: "sequential",
  budget: 120,
  concurrency: 12,
  timeout: 4000,
  maxRedirects: 2,
  domainSpacing: 1000,
  platformSpacing: 2000,
  bodyLimit: 400_000,
  cache: path.join(HERE, "cache.jsonl"),
  out: null,
  refresh: false,
  freshDays: 30,
  limit: 0,
  companyRequestCap: 4,
  runLabel: "",
};

const USER_AGENT =
  "careerops-coverage-research/1.0 (careers URL discovery; low-rate, robots-aware; contact via repo)";

class BudgetExceeded extends Error {}
class CompanyLimitExceeded extends Error {}
class DomainStopped extends Error {
  constructor(domain, reason) {
    super(`domain stopped: ${domain} (${reason})`);
    this.domain = domain;
    this.reason = reason;
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseArgs(argv) {
  const opts = { ...DEFAULTS };
  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i];
    if (!arg.startsWith("--")) continue;
    const key = arg.slice(2);
    const next = argv[i + 1];
    switch (key) {
      case "input": opts.input = next; i++; break;
      case "mode": opts.mode = next; i++; break;
      case "budget": opts.budget = Number(next); i++; break;
      case "concurrency": opts.concurrency = Number(next); i++; break;
      case "timeout": opts.timeout = Number(next); i++; break;
      case "cache": opts.cache = next; i++; break;
      case "out": opts.out = next; i++; break;
      case "refresh": opts.refresh = true; break;
      case "fresh-days": opts.freshDays = Number(next); i++; break;
      case "limit": opts.limit = Number(next); i++; break;
      case "run-label": opts.runLabel = next; i++; break;
      case "domains": opts.domainsFile = next; i++; break;
      case "help": printHelp(); process.exit(0); break;
      default: throw new Error(`unknown option: ${arg}`);
    }
  }
  if (!opts.out) opts.out = path.join(HERE, `results-${opts.mode}.jsonl`);
  if (!["sequential", "parallel"].includes(opts.mode)) {
    throw new Error(`--mode must be sequential or parallel`);
  }
  return opts;
}

function printHelp() {
  console.log(`careers URL discovery resolver
  --input <tsv>        universe or pilot TSV (default coverage/universe.tsv)
  --mode <mode>        sequential | parallel (default sequential)
  --budget <n>         hard cap on live HTTP requests (default 120)
  --concurrency <n>    parallel worker count (default 12)
  --refresh            ignore fresh cache rows (still append-only)
  --fresh-days <n>     cache freshness window (default 30)
  --limit <n>          cap companies processed
  --out <file>         results JSONL (default results-<mode>.jsonl)
  --domains <tsv>      company<TAB>domain map; overrides name guessing
  --run-label <text>   recorded on every row
  --domains <tsv>      company<TAB>domain map; overrides name-derived guessing`);
}

function readInput(file) {
  const text = fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n");
  const lines = text.split("\n").filter((l) => l.trim());
  if (lines.length === 0) return [];
  const header = lines[0].split("\t").map((h) => h.trim());
  return lines.slice(1).map((line) => {
    const cells = line.split("\t");
    const row = {};
    header.forEach((h, i) => (row[h] = cells[i] ?? ""));
    return row;
  });
}

function loadCache(file) {
  const latest = new Map();
  if (!fs.existsSync(file)) return latest;
  for (const line of fs.readFileSync(file, "utf8").split("\n")) {
    if (!line.trim()) continue;
    try {
      const row = JSON.parse(line);
      if (row.company) latest.set(row.company.toLowerCase(), row);
    } catch {
      // ignore a torn last line
    }
  }
  return latest;
}

function isFresh(row, days) {
  if (!row?.checked_at) return false;
  const t = Date.parse(row.checked_at);
  if (!Number.isFinite(t)) return false;
  return Date.now() - t < days * 86_400_000;
}

/* ------------------------------------------------------------------ */
/* Concurrency primitives                                              */
/* ------------------------------------------------------------------ */

class Semaphore {
  constructor(limit) {
    this.limit = limit;
    this.active = 0;
    this.queue = [];
    this.peak = 0;
  }
  async acquire() {
    if (this.active < this.limit) {
      this.active++;
      this.peak = Math.max(this.peak, this.active);
      return;
    }
    await new Promise((resolve) => this.queue.push(resolve));
    this.active++;
    this.peak = Math.max(this.peak, this.active);
  }
  release() {
    this.active--;
    const next = this.queue.shift();
    if (next) next();
  }
}

class Gates {
  constructor({ domainSpacing, platformSpacing }) {
    this.domainSpacing = domainSpacing;
    this.platformSpacing = platformSpacing;
    this.states = new Map();
    this.stopped = new Map();
  }
  state(key) {
    let st = this.states.get(key);
    if (!st) {
      st = { tail: Promise.resolve(), last: 0, fails: 0, blockedUntil: 0 };
      this.states.set(key, st);
    }
    return st;
  }
  isStopped(domain) {
    return this.stopped.get(domain) || null;
  }
  stop(domain, reason) {
    if (!this.stopped.has(domain)) this.stopped.set(domain, reason);
  }
  // Returns a release function. The lock is held until the caller releases it,
  // so the request itself runs under the per-domain (or per-platform) slot.
  async acquire(key, spacing) {
    const st = this.state(key);
    let release;
    const gate = new Promise((resolve) => (release = resolve));
    const prev = st.tail;
    st.tail = prev.then(() => gate);
    await prev;
    const now = Date.now();
    const wait = Math.max(0, st.blockedUntil - now, st.last + spacing - now);
    if (wait > 0) await sleep(wait);
    st.last = Date.now();
    return () => release();
  }
  recordFailure(domain) {
    const st = this.state("domain:" + domain);
    st.fails++;
    if (st.fails >= 2) {
      this.stop(domain, "two_failures");
      return;
    }
    st.blockedUntil = Date.now() + 5000;
  }
}

// Acquire several gates (platform first, then domain) and hold them for the
// duration of one request. Spacing is applied at acquisition; because the
// domain mutex is held across the request, only one request per domain runs.
async function withGates(gates, specs, fn) {
  const releases = [];
  try {
    for (const spec of specs) {
      releases.push(await gates.acquire(spec.key, spec.spacing));
    }
    return await fn();
  } finally {
    for (const release of releases.reverse()) release();
  }
}

/* ------------------------------------------------------------------ */
/* HTTP                                                                */
/* ------------------------------------------------------------------ */

const REDIRECTS = new Set([301, 302, 303, 307, 308]);

async function readLimited(res, limit) {
  if (!res.body) return "";
  const reader = res.body.getReader();
  const chunks = [];
  let size = 0;
  try {
    while (size < limit) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(value);
      size += value.length;
      if (size >= limit) {
        try {
          await reader.cancel();
        } catch {
          // ignore
        }
        break;
      }
    }
  } catch {
    // a truncated body is still useful for fingerprinting
  }
  const merged = new Uint8Array(Math.min(size, limit));
  let offset = 0;
  for (const chunk of chunks) {
    if (offset + chunk.length > merged.length) {
      merged.set(chunk.subarray(0, merged.length - offset), offset);
      break;
    }
    merged.set(chunk, offset);
    offset += chunk.length;
  }
  return new TextDecoder("utf-8", { fatal: false }).decode(merged);
}

async function fetchOnce(url, ctx, state) {
  await ctx.global.acquire();
  // Re-check after the wait: several workers may have queued while budget was
  // still available. The check-and-increment below is synchronous, so the cap
  // is exact even with 12 workers.
  if (ctx.budget.used >= ctx.budget.max) {
    ctx.global.release();
    throw new BudgetExceeded();
  }
  if (state.used >= ctx.opts.companyRequestCap) {
    ctx.global.release();
    throw new CompanyLimitExceeded();
  }
  state.used++;
  ctx.budget.used++;
  ctx.stats.requests++;
  try {
    const doFetch = ctx.fetchImpl ?? fetch;
    const res = await doFetch(url, {
      redirect: "manual",
      headers: {
        "user-agent": USER_AGENT,
        accept: "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "accept-language": "en-US,en;q=0.8",
      },
      signal: AbortSignal.timeout(ctx.opts.timeout),
    });
    const body = await readLimited(res, ctx.opts.bodyLimit);
    return {
      status: res.status,
      headers: Object.fromEntries(res.headers.entries()),
      body,
      request_url: url,
    };
  } finally {
    ctx.global.release();
  }
}

function gateSpecs(url, opts) {
  const host = new URL(url).hostname.toLowerCase();
  const domain = registrableDomain(host);
  const platform = sharedPlatform(host);
  const specs = [];
  if (platform) specs.push({ key: "platform:" + platform, spacing: opts.platformSpacing });
  specs.push({ key: "domain:" + domain, spacing: opts.domainSpacing });
  return { specs, domain, platform, host };
}

async function requestWithPolicies(url, ctx, state) {
  const { specs, domain } = gateSpecs(url, ctx.opts);
  const stopped = ctx.gates.isStopped(domain);
  if (stopped) throw new DomainStopped(domain, stopped);

  return withGates(ctx.gates, specs, async () => {
    if (ctx.gates.isStopped(domain)) {
      throw new DomainStopped(domain, ctx.gates.isStopped(domain));
    }
    const res = await fetchOnce(url, ctx, state);
    const challenge = isChallenge(res.status, res.body);
    res.challenge = challenge;

    // 429/403: back off, stop the domain after a second failure.
    // A 200/503 bot wall: abort this domain for the rest of the run.
    if (res.status === 429 || res.status === 403) {
      ctx.gates.recordFailure(domain);
      res.blocked = true;
      res.block_reason = res.status === 429 ? "http_429" : "http_403";
    } else if (challenge) {
      ctx.gates.stop(domain, "challenge");
      res.blocked = true;
      res.block_reason = "challenge";
    }
    return res;
  });
}

async function followRedirects(url, ctx, state) {
  let current = url;
  let redirects = 0;
  const chain = [];
  for (;;) {
    const res = await requestWithPolicies(current, ctx, state);
    chain.push({ url: current, status: res.status });
    if (REDIRECTS.has(res.status)) {
      if (redirects >= ctx.opts.maxRedirects || state.redirects >= ctx.opts.maxRedirects) {
        return { final_url: current, status: "redirect_limit", chain, redirects, blocked: false };
      }
      const location = res.headers.location;
      if (!location) {
        return { final_url: current, status: res.status, chain, redirects, blocked: false, body: res.body };
      }
      let next;
      try {
        next = new URL(location, current);
      } catch {
        return { final_url: current, status: res.status, chain, redirects, blocked: false, body: res.body };
      }
      if (next.protocol !== "http:" && next.protocol !== "https:") {
        return { final_url: current, status: res.status, chain, redirects, blocked: false, body: res.body };
      }
      // The redirect target itself is often the ATS board. Fingerprint it from
      // Location and stop: no need to spend a request fetching the board page.
      const locationAts = classifyUrl(next.href);
      if (locationAts) {
        return {
          final_url: next.href,
          status: res.status,
          chain,
          redirects: redirects + 1,
          blocked: false,
          redirect_detection: locationAts,
        };
      }
      redirects++;
      state.redirects++;
      current = next.href;
      continue;
    }
    return {
      final_url: current,
      status: res.status,
      body: res.body,
      chain,
      redirects,
      blocked: Boolean(res.blocked),
      block_reason: res.block_reason,
      challenge: Boolean(res.challenge),
    };
  }
}

/* ------------------------------------------------------------------ */
/* Detection                                                           */
/* ------------------------------------------------------------------ */

function confidenceFor(cls, evidence) {
  if (!cls) return "low";
  if (cls.source === "host" && cls.board_key && cls.key_confidence === "high") {
    return evidence ? "high" : "medium"; // no name match: possible wrong domain
  }
  if (cls.source === "host" && cls.key_confidence === "medium") return "medium";
  if (cls.source === "host") return evidence ? "medium" : "low";
  if (cls.source === "body-link") return evidence ? "medium" : "low";
  return "low";
}

function detectResult(page, company) {
  const finalUrl = page.final_url;
  const evidence = nameEvidence(company, page.body);

  const direct = classifyUrl(finalUrl);
  if (direct) {
    return {
      ats: direct.ats,
      board_key: direct.board_key,
      confidence: confidenceFor(direct, evidence),
      evidence,
      detected_via: "final_host",
    };
  }

  // Links in the body pointing at a known ATS host.
  const links = extractUrls(page.body || "", finalUrl);
  for (const href of links) {
    const cls = classifyUrl(href);
    if (!cls) continue;
    // Prefer a link that yields a usable key; skip bare workday links.
    if (cls.ats === "workday" && !cls.board_key) continue;
    return {
      ats: cls.ats,
      board_key: cls.board_key,
      confidence: evidence ? "medium" : "low",
      evidence,
      detected_via: "body_link",
    };
  }

  const bodyHit = detectFromBody(page.body || "");
  if (bodyHit) {
    return {
      ats: bodyHit.ats,
      board_key: null,
      confidence: "medium",
      evidence,
      detected_via: "body_marker",
    };
  }

  if (looksLikeCareersPage(finalUrl, page.status, page.body || "")) {
    return {
      ats: "custom",
      board_key: null,
      confidence: "low",
      evidence,
      detected_via: "careers_page",
    };
  }
  return null;
}

/* ------------------------------------------------------------------ */
/* Company probe                                                       */
/* ------------------------------------------------------------------ */

function baseRow(companyRow, opts) {
  return {
    company: companyRow.company,
    ring: companyRow.ring ?? "",
    match_kind: companyRow.match_kind ?? companyRow.match ?? "",
    stratum: companyRow.stratum ?? "",
    checked_at: new Date().toISOString(),
    mode: opts.mode,
    run_label: opts.runLabel,
  };
}

function stateFor(companyRow, domainMap) {
  const given = domainMap?.get(String(companyRow.company).toLowerCase());
  const resolved = given ? { domain: given, source: 'provided' } : resolveDomain(companyRow.company);
  return {
    domain: resolved.domain,
    source: resolved.source,
    canonicalOrigin: null,
    used: 0,
    redirects: 0,
    attempts: [],
    lastPage: null,
    lastUrl: null,
    started: Date.now(),
  };
}

function loadDomainMap(file) {
  const map = new Map();
  const lines = fs.readFileSync(file, "utf8").split(/\r?\n/).filter(Boolean);
  const header = lines.shift().split("\t").map((h) => h.trim().toLowerCase());
  const ci = header.indexOf("company"), di = header.indexOf("domain");
  if (ci === -1 || di === -1) throw new Error("--domains needs company and domain columns");
  for (const line of lines) {
    const c = line.split("\t");
    const name = String(c[ci] || "").trim().toLowerCase();
    let d = String(c[di] || "").trim().replace(/^https?:\/\//, "").replace(/\/.*$/, "");
    if (name && d) map.set(name, d);
  }
  return map;
}

function completedRow(companyRow, state, ctx, fields) {
  const base = baseRow(companyRow, ctx.opts);
  return {
    ...base,
    url: state.lastUrl,
    final_url: fields.final_url ?? state.lastPage?.final_url ?? null,
    status: fields.status ?? state.lastPage?.status ?? "error",
    ats: fields.ats ?? null,
    board_key: fields.board_key ?? null,
    confidence: fields.confidence ?? "low",
    outcome: fields.outcome ?? "unresolved",
    reason: fields.reason ?? "no_response",
    detected_via: fields.detected_via,
    name_evidence: fields.name_evidence,
    redirects: fields.redirects ?? state.redirects,
    domain: state.domain,
    domain_source: state.source,
    requests: state.used,
    attempts: state.attempts,
    duration_ms: Date.now() - state.started,
  };
}

// One candidate path for one company. Returns either a terminal row or a
// retry marker that the orchestrator feeds into the second phase.
async function probePath(companyRow, state, ctx, pathname) {
  if (!state.domain) {
    return {
      type: "terminal",
      row: completedRow(companyRow, state, ctx, {
        status: "no_domain",
        reason: "no_domain",
        outcome: "unresolved",
      }),
    };
  }

  let url = `https://${state.domain}${pathname}`;
  if (state.canonicalOrigin) {
    try {
      url = state.canonicalOrigin + pathname;
    } catch {
      // keep the base-domain URL
    }
  }
  state.lastUrl = url;
  state.attempts.push({ url });

  let page;
  try {
    page = await followRedirects(url, ctx, state);
  } catch (err) {
    if (err instanceof CompanyLimitExceeded) {
      return {
        type: "terminal",
        row: completedRow(companyRow, state, ctx, {
          status: "company_request_cap",
          reason: "company_request_cap",
        }),
      };
    }
    if (err instanceof BudgetExceeded) {
      return {
        type: "terminal",
        row: completedRow(companyRow, state, ctx, {
          status: "budget_exhausted",
          reason: "budget_exhausted",
        }),
      };
    }
    if (err instanceof DomainStopped) {
      return {
        type: "terminal",
        row: completedRow(companyRow, state, ctx, {
          status: "blocked",
          reason: err.reason,
          outcome: "blocked",
        }),
      };
    }
    state.attempts.at(-1).status = "error";
    state.attempts.at(-1).error = err.name || "Error";
    return { type: "retry" };
  }

  state.lastPage = page;
  try {
    if (page.final_url) state.canonicalOrigin = new URL(page.final_url).origin;
  } catch {
    // ignore
  }
  Object.assign(state.attempts.at(-1), {
    final_url: page.final_url,
    status: page.status,
    redirects: page.redirects,
  });

  if (page.blocked) {
    return {
      type: "terminal",
      row: completedRow(companyRow, state, ctx, {
        final_url: page.final_url,
        status: page.status,
        reason: page.block_reason || "blocked",
        outcome: "blocked",
        redirects: page.redirects,
      }),
    };
  }

  if (page.redirect_detection) {
    const rd = page.redirect_detection;
    return {
      type: "terminal",
      row: completedRow(companyRow, state, ctx, {
        final_url: page.final_url,
        status: page.status,
        ats: rd.ats,
        board_key: rd.board_key,
        confidence: rd.board_key ? "high" : "medium",
        outcome: "resolved",
        reason: "ats_detected",
        detected_via: "redirect_location",
        name_evidence: null,
        redirects: page.redirects,
      }),
    };
  }

  const detected = detectResult(page, companyRow.company);
  if (detected) {
    return {
      type: "terminal",
      row: completedRow(companyRow, state, ctx, {
        final_url: page.final_url,
        status: page.status,
        ats: detected.ats,
        board_key: detected.board_key,
        confidence: detected.confidence,
        outcome: detected.ats === "custom" ? "custom" : "resolved",
        reason: detected.ats === "custom" ? "own_domain_careers_page" : "ats_detected",
        detected_via: detected.detected_via,
        name_evidence: detected.evidence,
        redirects: page.redirects,
      }),
    };
  }

  return { type: "retry" };
}

function exhaustedRow(companyRow, state, ctx) {
  return completedRow(companyRow, state, ctx, {
    status: "budget_exhausted",
    reason: "budget_exhausted",
  });
}

function unresolvedRow(companyRow, state, ctx) {
  const lastStatus = state.lastPage?.status ?? state.attempts.at(-1)?.status ?? "error";
  return completedRow(companyRow, state, ctx, {
    status: lastStatus,
    reason:
      lastStatus === 404 || lastStatus === 410
        ? "http_404_both"
        : lastStatus === "redirect_limit"
          ? "redirect_limit"
          : typeof lastStatus === "number" && lastStatus >= 200 && lastStatus < 300
            ? "no_careers_signals"
            : "no_response",
  });
}

/* ------------------------------------------------------------------ */
/* Orchestration                                                       */
/* ------------------------------------------------------------------ */

function interleaveByGroup(rows) {
  const groups = new Map();
  for (const row of rows) {
    const key = row.stratum || row.match_kind || row.match || "all";
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(row);
  }
  const buckets = [...groups.values()];
  const out = [];
  let added = true;
  while (added && out.length < rows.length) {
    added = false;
    for (const bucket of buckets) {
      if (bucket.length) {
        out.push(bucket.shift());
        added = true;
      }
    }
  }
  return out;
}

function makeWriter(file) {
  let chain = Promise.resolve();
  return (row) => {
    const line = JSON.stringify(row) + "\n";
    chain = chain.then(() => fsp.appendFile(file, line, "utf8")).catch(() => {});
    return chain;
  };
}

// Two global phases: every company gets its /careers probe before any company
// spends a second request on /jobs. With a hard total budget this guarantees
// breadth (all 50 companies) instead of depth-first starvation of the tail.
async function runPhase(items, pathname, ctx, onResult) {
  const queue = [...items];
  const workers = Math.min(
    ctx.opts.mode === "parallel" ? ctx.opts.concurrency : 1,
    Math.max(1, queue.length),
  );
  async function worker() {
    for (;;) {
      const item = queue.shift();
      if (!item) return;
      if (ctx.budget.used >= ctx.budget.max) {
        onResult(item, { type: "terminal", row: exhaustedRow(item.companyRow, item.state, ctx) });
        continue;
      }
      const res = await probePath(item.companyRow, item.state, ctx, pathname);
      onResult(item, res);
    }
  }
  await Promise.all(Array.from({ length: workers }, () => worker()));
}

async function run() {
  const opts = parseArgs(process.argv);
  if (opts.domainsFile) opts.domainMap = loadDomainMap(opts.domainsFile);
  await fsp.mkdir(path.dirname(opts.cache), { recursive: true });
  await fsp.mkdir(path.dirname(opts.out), { recursive: true });

  let companies = readInput(opts.input);
  if (opts.limit > 0) companies = companies.slice(0, opts.limit);

  const cache = loadCache(opts.cache);
  const todo = [];
  let skipped = 0;
  let skippedBlocked = 0;
  for (const row of companies) {
    const hit = cache.get(String(row.company).toLowerCase());
    // A challenge/block is never retried, even with --refresh.
    if (hit && hit.outcome === "blocked") {
      skippedBlocked++;
      continue;
    }
    if (!opts.refresh && hit && isFresh(hit, opts.freshDays)) {
      skipped++;
      continue;
    }
    todo.push(row);
  }

  const ctx = {
    opts,
    global: new Semaphore(opts.mode === "parallel" ? opts.concurrency : 1),
    gates: new Gates({
      domainSpacing: opts.domainSpacing,
      platformSpacing: opts.platformSpacing,
    }),
    budget: { used: 0, max: opts.budget },
    stats: { requests: 0, blocked: 0, failed: 0 },
  };

  const appendCache = makeWriter(opts.cache);
  const writes = [];
  const results = [];
  const t0 = Date.now();

  const prepared = interleaveByGroup(todo).map((companyRow) => ({
    companyRow,
    state: stateFor(companyRow, opts.domainMap),
  }));

  function finish(item, res) {
    if (res.type === "retry") return false;
    results.push(res.row);
    if (res.row.outcome === "blocked") ctx.stats.blocked++;
    if (res.row.outcome === "error") ctx.stats.failed++;
    writes.push(appendCache(res.row));
    return true;
  }

  // Phase 1: /careers for every company.
  const pending = [];
  await runPhase(prepared, "/careers", ctx, (item, res) => {
    if (!finish(item, res)) pending.push(item);
  });

  // Phase 2: /jobs only for companies that did not resolve on /careers.
  const stillPending = [];
  await runPhase(pending, "/jobs", ctx, (item, res) => {
    if (!finish(item, res)) stillPending.push(item);
  });

  for (const item of stillPending) {
    const row = unresolvedRow(item.companyRow, item.state, ctx);
    results.push(row);
    writes.push(appendCache(row));
  }

  await Promise.all(writes);
  const wallMs = Date.now() - t0;

  results.sort((a, b) => String(a.company).localeCompare(String(b.company)));
  await fsp.writeFile(opts.out, results.map((r) => JSON.stringify(r)).join("\n") + "\n");

  const summary = {
    mode: opts.mode,
    run_label: opts.runLabel || null,
    companies_input: companies.length,
    companies_skipped_fresh_cache: skipped,
    companies_skipped_blocked: skippedBlocked,
    companies_probed: results.length,
    requests: ctx.stats.requests,
    budget: opts.budget,
    budget_used_pct: Math.round((ctx.stats.requests / opts.budget) * 1000) / 10,
    wall_seconds: Math.round((wallMs / 1000) * 100) / 100,
    requests_per_second: Math.round((ctx.stats.requests / (wallMs / 1000)) * 1000) / 1000,
    peak_in_flight: ctx.global.peak,
    concurrency_limit: ctx.global.limit,
    resolved: results.filter((r) => r.outcome === "resolved").length,
    custom: results.filter((r) => r.outcome === "custom").length,
    blocked: results.filter((r) => r.outcome === "blocked").length,
    unresolved: results.filter((r) => r.outcome === "unresolved").length,
    errors: results.filter((r) => r.outcome === "error").length,
    company_request_cap_hits: results.filter((r) => r.reason === "company_request_cap").length,
    avg_requests_per_resolved:
      results.filter((r) => r.outcome === "resolved").length > 0
        ? Math.round(
            (results
              .filter((r) => r.outcome === "resolved")
              .reduce((n, r) => n + (r.requests || 0), 0) /
              results.filter((r) => r.outcome === "resolved").length) *
              100,
          ) / 100
        : 0,
    stopped_domains: [...ctx.gates.stopped.entries()].map(([domain, reason]) => ({ domain, reason })),
  };

  console.log(JSON.stringify(summary, null, 2));
  return summary;
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  run().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}

export { Semaphore, Gates, withGates, gateSpecs, probePath, followRedirects, DEFAULTS };
