#!/usr/bin/env node
// Resumable, deterministic coverage pipeline.
//
// One command chains three stages:
//   1. enrich   -- company-domain enrichment for companies without a real domain
//                  (domains-enrich.mjs; existing evidence first, then Wikidata,
//                  then Wikipedia external links).
//   2. resolve  -- careers-page/ATS detection for companies with a known domain
//                  and no usable board_key (reuses resolve.mjs probePath).
//   3. redetect -- re-fetch rows whose ATS is custom/unknown but which have a
//                  final_url, looking for a usable job-board key.
//
// Every stage is append-only and freshness-checked, so Ctrl-C or a crash loses
// at most the in-flight companies. Stages run sequentially over one shared
// scheduler (Semaphore + Gates), so two stages can never hit the same host at
// once, and no stage ever runs past its budget.
//
// No model calls, no agent loop, no shelling out: all decisions are code.
//
// Usage:
//   node pipeline.mjs --dry-run
//   node pipeline.mjs --concurrency 8 --budget 5000
//   node pipeline.mjs --budget-enrich 80 --sample 30   # sample validation
// Options: --input --domains --domain-cache --resolve-cache --redetect-cache
//          --careers --summary --concurrency --per-host-spacing --fresh-days
//          --budget --budget-enrich --budget-resolve --budget-redetect
//          --limit --sample --refresh --dry-run

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  DEFAULTS as ENRICH_DEFAULTS,
  Budget,
  BudgetExceeded,
  buildDomainRows,
  buildDomainsMarkdown,
  evidenceForCompany,
  isFresh,
  loadJsonlLatest,
  planEnrichment,
  readCompanies,
  runEnrichment,
  writeDomainsTsv,
} from "./domains-enrich.mjs";
import { Semaphore, Gates } from "./resolve.mjs";
import { probePath } from "./resolve.mjs";
import { classifyUrl, extractUrls, detectFromBody } from "./ats.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));

export const DEFAULTS = {
  input: path.join(HERE, "..", "universe.tsv"),
  domainCache: path.join(HERE, "domains-cache.jsonl"),
  resolveCache: path.join(HERE, "cache.jsonl"),
  redetectCache: path.join(HERE, "redetect-cache.jsonl"),
  domains: path.join(HERE, "domains.tsv"),
  markdown: path.join(HERE, "DOMAINS.md"),
  careers: path.join(HERE, "careers.tsv"),
  summaryFile: path.join(HERE, "pipeline-summary.json"),
  concurrency: 8,
  hostSpacing: 1000,
  wikimediaSpacing: 6000,
  timeout: 8000,
  bodyLimit: 400_000,
  maxRedirects: 2,
  companyRequestCap: 2,
  freshDays: 30,
  limit: 0,
  sample: 0,
  refresh: false,
  dryRun: false,
  budget: 6000,
  budgetEnrich: 700,
  budgetResolve: 5000,
  budgetRedetect: 500,
};

const USER_AGENT =
  "careerops-coverage-research/1.0 (careers URL discovery; low-rate, robots-aware; contact via repo)";

/* ------------------------------------------------------------------ */
/* Selection                                                           */
/* ------------------------------------------------------------------ */

export function domainsMap(domainRows) {
  const map = new Map();
  for (const row of domainRows) {
    if (row.domain) map.set(row.company.toLowerCase(), row);
  }
  return map;
}

/**
 * Companies with a known domain, no usable board_key, and no fresh cache row.
 * A blocked row is never retried automatically (same policy as resolve.mjs).
 */
export function selectResolve(companies, domains, resolveCache, opts) {
  const todo = [];
  let fresh = 0;
  let blocked = 0;
  let haveBoard = 0;
  let noDomain = 0;

  for (const companyRow of companies) {
    const key = companyRow.company.toLowerCase();
    const dom = domains.get(key);
    if (!dom) {
      noDomain++;
      continue;
    }
    const hit = resolveCache.get(key);
    if (hit?.board_key) {
      haveBoard++;
      continue;
    }
    // A fresh row for a different domain is not a valid checkpoint: the domain
    // was derived by a slug guess or has since been corrected by enrichment.
    const domainChanged = Boolean(hit?.domain && hit.domain !== dom.domain);
    const stillFresh = !opts.refresh && hit && !domainChanged && isFresh(hit, opts.freshDays, opts.now);

    // A blocked row is retried only after the freshness window (or --refresh,
    // or a corrected domain): the host may still be blocking us.
    if (hit?.outcome === "blocked") {
      if (stillFresh) {
        blocked++;
        continue;
      }
    } else if (stillFresh) {
      fresh++;
      continue;
    }
    todo.push({ companyRow, domain: dom });
  }

  return { todo, fresh, blocked, haveBoard, noDomain };
}

/**
 * Rows to re-detect: custom/unknown ATS but a final_url, not already
 * re-detected recently for the same URL.
 */
export function selectRedetect(companies, resolveCache, redetectCache, opts) {
  const todo = [];
  let fresh = 0;

  for (const companyRow of companies) {
    const key = companyRow.company.toLowerCase();
    const hit = resolveCache.get(key);
    if (!hit || hit.board_key) continue;
    if (hit.outcome === "blocked" || hit.outcome === "error") continue;
    if (!hit.final_url) continue;
    const ats = hit.ats == null ? "" : String(hit.ats);
    if (!["", "custom", "unknown", "none"].includes(ats)) continue;

    const rd = redetectCache.get(key);
    if (rd && rd.final_url === hit.final_url && !opts.refresh && isFresh(rd, opts.freshDays, opts.now)) {
      fresh++;
      continue;
    }
    todo.push({ companyRow, hit });
  }

  return { todo, fresh };
}

/* ------------------------------------------------------------------ */
/* Row builders (mirrors resolve.mjs's terminal rows)                  */
/* ------------------------------------------------------------------ */

function baseRow(companyRow, opts, now) {
  return {
    company: companyRow.company,
    ring: companyRow.ring ?? "",
    match_kind: companyRow.match_kind ?? companyRow.match ?? "",
    stratum: companyRow.stratum ?? "",
    checked_at: new Date(now).toISOString(),
    mode: "parallel",
    run_label: opts.runLabel ?? "pipeline",
  };
}

function completedRow(companyRow, state, opts, now, fields) {
  return {
    ...baseRow(companyRow, opts, now),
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
    duration_ms: 0,
  };
}

function unresolvedRow(companyRow, state, opts, now) {
  const lastStatus = state.lastPage?.status ?? state.attempts.at(-1)?.status ?? "error";
  return completedRow(companyRow, state, opts, now, {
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
/* Stage 2: careers detection                                          */
/* ------------------------------------------------------------------ */

async function runResolveStage({ selection, opts, gates, global, budget, fetchImpl, now, append, cache }) {
  const items = selection.todo.map(({ companyRow, domain }) => ({
    companyRow,
    state: {
      domain: domain.domain,
      source: domain.source,
      canonicalOrigin: null,
      used: 0,
      redirects: 0,
      attempts: [],
      lastPage: null,
      lastUrl: null,
      started: now,
    },
  }));

  const ctx = {
    opts: {
      ...opts,
      mode: "parallel",
      concurrency: opts.concurrency,
      timeout: opts.timeout,
      bodyLimit: opts.bodyLimit,
      maxRedirects: opts.maxRedirects,
      domainSpacing: opts.hostSpacing,
      platformSpacing: opts.hostSpacing * 2,
      companyRequestCap: opts.companyRequestCap,
    },
    global,
    gates,
    budget,
    fetchImpl,
    stats: { requests: 0, blocked: 0, failed: 0 },
  };

  const stats = { probed: 0, cached: 0, blocked: 0, notRun: 0, requests: 0 };
  let pending = [];

  async function phase(list, pathname) {
    const queue = [...list];
    const workers = Math.min(opts.concurrency, Math.max(1, queue.length));
    async function worker() {
      for (;;) {
        const item = queue.shift();
        if (!item) return;
        if (budget.used >= budget.max) {
          stats.notRun++;
          continue;
        }
        stats.probed++;
        const res = await probePath(item.companyRow, item.state, ctx, pathname);
        if (res.type === "retry") {
          pending.push(item);
          continue;
        }
        // Never cache a budget-aborted row: it would look "fresh" next run and
        // silently drop the company. Leave it to resume instead.
        if (res.row.reason === "budget_exhausted" || res.row.status === "budget_exhausted") {
          stats.notRun++;
          continue;
        }
        if (res.row.outcome === "blocked") stats.blocked++;
        append(res.row);
        cache.set(String(res.row.company).toLowerCase(), res.row);
        stats.cached++;
      }
    }
    await Promise.all(Array.from({ length: workers }, () => worker()));
  }

  await phase(items, "/careers");
  const afterFirst = pending;
  pending = [];
  await phase(afterFirst, "/jobs");

  for (const item of pending) {
    if (budget.used >= budget.max) {
      stats.notRun++;
      continue;
    }
    const row = unresolvedRow(item.companyRow, item.state, opts, now);
    append(row);
    cache.set(String(row.company).toLowerCase(), row);
    stats.cached++;
  }

  stats.requests = ctx.stats.requests;
  return stats;
}

/* ------------------------------------------------------------------ */
/* Stage 3: re-detection                                               */
/* ------------------------------------------------------------------ */

async function fetchPage(url, { gates, global, budget, opts, fetchImpl }) {
  if (budget.used >= budget.max) throw new BudgetExceeded();
  budget.used++;
  const host = new URL(url).hostname.toLowerCase();
  const release = await gates.acquire(`host:${host}`, opts.hostSpacing);
  try {
    await global.acquire();
    let res;
    try {
      res = await (fetchImpl ?? fetch)(url, {
        redirect: "follow",
        headers: {
          "user-agent": USER_AGENT,
          accept: "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        },
        signal: AbortSignal.timeout(opts.timeout),
      });
    } finally {
      global.release();
    }
    const body = (await res.text()).slice(0, opts.bodyLimit);
    return { status: res.status, final_url: res.url || url, body };
  } finally {
    release();
  }
}

function detectRedetect(page, company) {
  const direct = classifyUrl(page.final_url);
  if (direct) return { ats: direct.ats, board_key: direct.board_key, via: "final_host" };
  const links = extractUrls(page.body || "", page.final_url);
  for (const href of links) {
    const cls = classifyUrl(href);
    if (!cls) continue;
    if (cls.ats === "workday" && !cls.board_key) continue;
    return { ats: cls.ats, board_key: cls.board_key, via: "body_link" };
  }
  const bodyHit = detectFromBody(page.body || "");
  if (bodyHit) return { ats: bodyHit.ats, board_key: null, via: "body_marker" };
  return null;
}

async function runRedetectStage({ selection, opts, gates, global, budget, fetchImpl, now, appendRedetect, appendResolve, resolveCache, redetectCache }) {
  const queue = [...selection.todo];
  const stats = { probed: 0, resolved: 0, negative: 0, notRun: 0, requests: 0 };
  const workers = Math.min(opts.concurrency, Math.max(1, queue.length));

  async function worker() {
    for (;;) {
      const item = queue.shift();
      if (!item) return;
      if (budget.used >= budget.max) {
        stats.notRun++;
        continue;
      }
      stats.probed++;
      let page = null;
      let blocked = null;
      try {
        page = await fetchPage(item.hit.final_url, { gates, global, budget, opts, fetchImpl });
      } catch (err) {
        if (err instanceof BudgetExceeded) {
          stats.notRun++;
          continue;
        }
        blocked = err;
      }

      const checkedAt = new Date(now).toISOString();
      const base = {
        company: item.companyRow.company,
        final_url: item.hit.final_url,
        checked_at: checkedAt,
        requests: page ? 1 : 0,
      };

      if (!page || page.status === 429 || page.status === 403) {
        const reason = !page ? "error" : page.status === 429 ? "blocked_429" : "blocked_403";
        const rd = { ...base, ats: null, board_key: null, confidence: "", outcome: "blocked", reason };
        appendRedetect(rd);
        redetectCache.set(String(rd.company).toLowerCase(), rd);
        continue;
      }

      const detected = page.status >= 200 && page.status < 400 ? detectRedetect(page, item.companyRow.company) : null;
      if (detected && detected.board_key) {
        const row = {
          ...item.hit,
          checked_at: checkedAt,
          final_url: page.final_url || item.hit.final_url,
          ats: detected.ats,
          board_key: detected.board_key,
          confidence: "medium",
          outcome: "resolved",
          reason: "redetected",
          detected_via: detected.via,
          requests: 1,
        };
        appendResolve(row);
        resolveCache.set(String(row.company).toLowerCase(), row);
        stats.resolved++;
        const rd = { ...base, final_url: row.final_url, ats: row.ats, board_key: row.board_key, confidence: "medium", outcome: "resolved", reason: "redetected" };
        appendRedetect(rd);
        redetectCache.set(String(rd.company).toLowerCase(), rd);
      } else {
        const rd = {
          ...base,
          ats: detected?.ats ?? item.hit.ats ?? "custom",
          board_key: null,
          confidence: "",
          outcome: "unresolved",
          reason: detected ? "no_board_key" : "no_careers_signals",
        };
        appendRedetect(rd);
        redetectCache.set(String(rd.company).toLowerCase(), rd);
        stats.negative++;
      }
    }
  }

  await Promise.all(Array.from({ length: workers }, () => worker()));
  stats.requests = budget.used;
  return stats;
}

/* ------------------------------------------------------------------ */
/* Careers output                                                      */
/* ------------------------------------------------------------------ */

export function buildCareersRows(companies, domains, resolveCache) {
  return companies.map((companyRow) => {
    const key = companyRow.company.toLowerCase();
    const dom = domains.get(key);
    const hit = resolveCache.get(key);
    // Only trust a cached careers result that was probed on the domain we now
    // believe in. A row from an old slug guess (or none at all) is not usable.
    const usable = Boolean(dom && hit && hit.domain === dom.domain);
    return {
      company: companyRow.company,
      ring: companyRow.ring ?? "",
      domain: dom?.domain ?? "",
      careers_url: usable ? hit.final_url ?? hit.url ?? "" : "",
      ats: usable ? hit.ats ?? "" : "",
      board_key: usable ? hit.board_key ?? "" : "",
      confidence: usable ? hit.confidence ?? "" : "",
      source: usable ? hit.domain_source ?? dom?.source ?? "" : dom?.source ?? "",
      checked_at: usable ? hit.checked_at ?? dom?.checked_at ?? "" : dom?.checked_at ?? "",
    };
  });
}

function tsvCell(v) {
  return String(v ?? "").replace(/[\t\r\n]+/g, " ").trim();
}

export function writeCareersTsv(rows, file) {
  const header = "company\tring\tdomain\tcareers_url\tats\tboard_key\tconfidence\tsource\tchecked_at";
  const lines = rows.map((r) =>
    [r.company, r.ring, r.domain, r.careers_url, r.ats, r.board_key, r.confidence, r.source, r.checked_at]
      .map(tsvCell)
      .join("\t"),
  );
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, [header, ...lines].join("\n") + "\n", "utf8");
}

/* ------------------------------------------------------------------ */
/* Planning                                                            */
/* ------------------------------------------------------------------ */

export function planPipeline(opts) {
  const config = { ...DEFAULTS, ...opts };
  let companies = readCompanies(config.input);
  if (config.limit > 0) companies = companies.slice(0, config.limit);
  const domainCache = loadJsonlLatest(config.domainCache);
  const resolveCache = loadJsonlLatest(config.resolveCache);
  const redetectCache = loadJsonlLatest(config.redetectCache);
  const now = config.now ?? Date.now();

  const enrich = planEnrichment({
    companies,
    domainCache,
    resolveCache,
    opts: { ...config, now },
  });

  // --sample applies to the whole plan, not just enrichment, so a sample run
  // cannot silently scan the entire universe in later stages.
  if (config.sample > 0) {
    const allowed = new Set(enrich.sample.map((c) => c.company));
    companies = companies.filter((c) => allowed.has(c.company));
  }

  const domainRows = buildDomainRows({ companies, domainCache, resolveCache });
  const domains = domainsMap(domainRows);
  const resolve = selectResolve(companies, domains, resolveCache, { ...config, now });
  const redetect = selectRedetect(companies, resolveCache, redetectCache, { ...config, now });

  return {
    companies,
    domainCache,
    resolveCache,
    redetectCache,
    domainRows,
    domains,
    enrich,
    resolve,
    redetect,
    now,
  };
}

/* ------------------------------------------------------------------ */
/* Run                                                                 */
/* ------------------------------------------------------------------ */

export async function runPipeline(rawOpts = {}) {
  const opts = { ...DEFAULTS, ...rawOpts };
  const now = opts.now ?? Date.now();
  const fetchImpl = opts.fetchImpl ?? globalThis.fetch;
  let companies = readCompanies(opts.input);
  if (opts.limit > 0) companies = companies.slice(0, opts.limit);

  const gates = new Gates({ domainSpacing: opts.hostSpacing, platformSpacing: opts.hostSpacing * 2 });
  const global = new Semaphore(opts.concurrency);
  const globalBudget = new Budget(opts.budget);
  const summary = {
    mode: opts.dryRun ? "dry-run" : "run",
    concurrency: opts.concurrency,
    per_host: 1,
    stages: {},
    totals: { requests: 0, budget: opts.budget, companies: companies.length },
  };

  // ---- Stage 1: enrichment -----------------------------------------
  let domainCache = loadJsonlLatest(opts.domainCache);
  let resolveCache = loadJsonlLatest(opts.resolveCache);
  let redetectCache = loadJsonlLatest(opts.redetectCache);

  const enrichPlan = planEnrichment({
    companies,
    domainCache,
    resolveCache,
    opts: { ...opts, now },
  });

  if (opts.sample > 0) {
    const allowed = new Set(enrichPlan.sample.map((c) => c.company));
    companies = companies.filter((c) => allowed.has(c.company));
  }

  let enrichStats = {
    planned: enrichPlan.sample.length,
    eligible: enrichPlan.eligible.length,
    evidence: enrichPlan.evidence,
    fresh: enrichPlan.fresh,
    cachedPositive: enrichPlan.cachedPositive,
    cachedNegative: enrichPlan.cachedNegative,
    attempted: 0,
    resolved: 0,
    conflicts: 0,
    unresolved: 0,
    not_run: 0,
    requests: 0,
    budget: 0,
    budget_exhausted: false,
    blocked_hosts: [],
    by_source: {},
    results: [],
  };

  if (!opts.dryRun && enrichPlan.sample.length) {
    const stageBudget = new Budget(Math.min(opts.budgetEnrich, globalBudget.remaining()));
    enrichStats = await runEnrichment({
      ...opts,
      plan: enrichPlan,
      domainCache: opts.domainCache,
      resolveCache,
      now,
      fetchImpl,
      gates,
      global,
      budget: stageBudget,
      hostStopped: new Map(),
    });
    globalBudget.used += stageBudget.used;
    domainCache = loadJsonlLatest(opts.domainCache);
  }
  summary.stages.enrich = {
    planned: enrichStats.planned,
    eligible: enrichStats.eligible,
    existing_evidence: enrichStats.evidence,
    fresh_cache: enrichStats.fresh,
    cached_positive: enrichStats.cachedPositive,
    cached_negative: enrichStats.cachedNegative,
    attempted: enrichStats.attempted,
    resolved: enrichStats.resolved,
    conflicts: enrichStats.conflicts,
    unresolved: enrichStats.unresolved,
    not_run_budget: enrichStats.not_run,
    requests: enrichStats.requests,
    budget: opts.budgetEnrich,
    remaining: enrichStats.not_run,
    blocked_hosts: enrichStats.blocked_hosts,
  };

  // Stage 1 output is the shared domain table used by every later stage.
  const domainRows = buildDomainRows({ companies, domainCache, resolveCache });
  if (!opts.dryRun) {
    writeDomainsTsv(domainRows, opts.domains);
    enrichStats.conflict_examples = (enrichStats.results || [])
      .filter((r) => r.conflict)
      .slice(0, 10)
      .map((r) => `${r.company}: ${r.conflict_reason}${r.label ? ` (${r.label}, ${r.qid})` : ""}`);
    fs.writeFileSync(
      opts.markdown,
      buildDomainsMarkdown({
        rows: domainRows,
        summary: enrichStats,
        generatedAt: new Date(now).toISOString(),
      }),
      "utf8",
    );
  }
  const domains = domainsMap(domainRows);
  summary.domains_known = domains.size;

  // ---- Stage 2: careers detection ----------------------------------
  const resolveSelection = selectResolve(companies, domains, resolveCache, { ...opts, now });
  let resolveStats = { probed: 0, cached: 0, blocked: 0, notRun: 0, requests: 0 };

  if (!opts.dryRun && resolveSelection.todo.length) {
    const stageBudget = new Budget(Math.min(opts.budgetResolve, globalBudget.remaining()));
    resolveStats = await runResolveStage({
      selection: resolveSelection,
      opts,
      gates,
      global,
      budget: stageBudget,
      fetchImpl,
      now,
      append: (row) => fs.appendFileSync(opts.resolveCache, JSON.stringify(row) + "\n", "utf8"),
      cache: resolveCache,
    });
    globalBudget.used += stageBudget.used;
    resolveCache = loadJsonlLatest(opts.resolveCache);
  }
  summary.stages.resolve = {
    planned: resolveSelection.todo.length,
    skipped_fresh: resolveSelection.fresh,
    skipped_blocked: resolveSelection.blocked,
    already_have_board_key: resolveSelection.haveBoard,
    no_domain: resolveSelection.noDomain,
    completed: resolveStats.cached,
    blocked: resolveStats.blocked,
    not_run_budget: resolveStats.notRun,
    requests: resolveStats.requests,
    budget: opts.budgetResolve,
    remaining: resolveStats.notRun,
  };

  // ---- Stage 3: re-detection ---------------------------------------
  const redetectSelection = selectRedetect(companies, resolveCache, redetectCache, { ...opts, now });
  let redetectStats = { probed: 0, resolved: 0, negative: 0, notRun: 0, requests: 0 };

  if (!opts.dryRun && redetectSelection.todo.length) {
    const stageBudget = new Budget(Math.min(opts.budgetRedetect, globalBudget.remaining()));
    redetectStats = await runRedetectStage({
      selection: redetectSelection,
      opts,
      gates,
      global,
      budget: stageBudget,
      fetchImpl,
      now,
      appendRedetect: (row) => fs.appendFileSync(opts.redetectCache, JSON.stringify(row) + "\n", "utf8"),
      appendResolve: (row) => fs.appendFileSync(opts.resolveCache, JSON.stringify(row) + "\n", "utf8"),
      resolveCache,
      redetectCache,
    });
    globalBudget.used += stageBudget.used;
    resolveCache = loadJsonlLatest(opts.resolveCache);
  }
  summary.stages.redetect = {
    planned: redetectSelection.todo.length,
    skipped_fresh: redetectSelection.fresh,
    completed: redetectStats.probed,
    resolved: redetectStats.resolved,
    negative: redetectStats.negative,
    not_run_budget: redetectStats.notRun,
    requests: redetectStats.requests,
    budget: opts.budgetRedetect,
    remaining: redetectStats.notRun,
  };

  // ---- Final artifacts ---------------------------------------------
  const careersRows = buildCareersRows(companies, domains, resolveCache);
  if (!opts.dryRun) {
    writeCareersTsv(careersRows, opts.careers);
  }

  summary.totals.requests = globalBudget.used;
  summary.totals.budget_remaining = globalBudget.remaining();
  summary.totals.budget_exhausted = globalBudget.used >= opts.budget;
  summary.totals.domains = domains.size;
  summary.totals.careers_with_board_key = careersRows.filter((r) => r.board_key).length;
  summary.totals.careers_custom = careersRows.filter((r) => r.ats === "custom").length;
  summary.remaining = {
    enrich: summary.stages.enrich.remaining,
    resolve: summary.stages.resolve.remaining,
    redetect: summary.stages.redetect.remaining,
  };

  if (!opts.dryRun) {
    fs.mkdirSync(path.dirname(opts.summaryFile), { recursive: true });
    fs.writeFileSync(opts.summaryFile, JSON.stringify(summary, null, 2) + "\n", "utf8");
  }

  return summary;
}

/* ------------------------------------------------------------------ */
/* CLI                                                                 */
/* ------------------------------------------------------------------ */

export function parseArgs(argv) {
  const opts = { ...DEFAULTS };
  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i];
    if (!arg.startsWith("--")) continue;
    const key = arg.slice(2);
    const next = argv[i + 1];
    const take = () => {
      i++;
      return next;
    };
    switch (key) {
      case "input": opts.input = take(); break;
      case "domains": opts.domains = take(); break;
      case "md": opts.markdown = take(); break;
      case "domain-cache": opts.domainCache = take(); break;
      case "resolve-cache": opts.resolveCache = take(); break;
      case "redetect-cache": opts.redetectCache = take(); break;
      case "careers": opts.careers = take(); break;
      case "summary": opts.summaryFile = take(); break;
      case "concurrency": opts.concurrency = Number(take()); break;
      case "per-host-spacing": opts.hostSpacing = Number(take()); break;
      case "wikimedia-spacing": opts.wikimediaSpacing = Number(take()); break;
      case "fresh-days": opts.freshDays = Number(take()); break;
      case "budget": opts.budget = Number(take()); break;
      case "budget-enrich": opts.budgetEnrich = Number(take()); break;
      case "budget-resolve": opts.budgetResolve = Number(take()); break;
      case "budget-redetect": opts.budgetRedetect = Number(take()); break;
      case "limit": opts.limit = Number(take()); break;
      case "sample": opts.sample = Number(take()); break;
      case "refresh": opts.refresh = true; break;
      case "dry-run": opts.dryRun = true; break;
      case "help": printHelp(); process.exit(0); break;
      default: throw new Error(`unknown option: ${arg}`);
    }
  }
  return opts;
}

export function printHelp() {
  console.log(`coverage pipeline
  --dry-run              print the work plan, no writes and no network
  --input <tsv>          universe TSV
  --domains <tsv>        domain table (stage 1 output)
  --domain-cache <jsonl> enrichment cache
  --resolve-cache <jsonl> careers cache (append-only)
  --redetect-cache <jsonl> re-detection cache
  --careers <tsv>        final output
  --summary <json>       summary output
  --concurrency <n>      global in-flight cap (default 8)
  --per-host-spacing <ms> same-host spacing (default 1000)
  --wikimedia-spacing <ms> global Wikimedia API spacing (default 6000)
  --budget <n>           global request ceiling (default 6000)
  --budget-enrich <n>    stage 1 ceiling (default 700)
  --budget-resolve <n>   stage 2 ceiling (default 5000)
  --budget-redetect <n>  stage 3 ceiling (default 500)
  --fresh-days <n>       cache window (default 30)
  --limit <n> / --sample <n>  cap / evenly-spaced sample
  --refresh              ignore fresh cache rows`);
}

async function main() {
  const opts = parseArgs(process.argv);
  if (opts.dryRun) {
    const plan = planPipeline(opts);
    const maxRequests =
      plan.enrich.sample.length * ENRICH_DEFAULTS.companyRequestCap +
      plan.resolve.todo.length * 2 +
      plan.redetect.todo.length * 1;
    console.log(
      JSON.stringify(
        {
          mode: "dry-run",
          companies: plan.companies.length,
          concurrency: opts.concurrency,
          per_host: 1,
          stages: {
            enrich: {
              eligible: plan.enrich.eligible.length,
              selected: plan.enrich.sample.length,
              already_evidence: plan.enrich.evidence,
              fresh_cache: plan.enrich.fresh,
              cached_positive: plan.enrich.cachedPositive,
              cached_negative: plan.enrich.cachedNegative,
              budget: opts.budgetEnrich,
            },
            resolve: {
              planned: plan.resolve.todo.length,
              already_board_key: plan.resolve.haveBoard,
              fresh_cache: plan.resolve.fresh,
              blocked: plan.resolve.blocked,
              no_domain: plan.resolve.noDomain,
              budget: opts.budgetResolve,
            },
            redetect: {
              planned: plan.redetect.todo.length,
              fresh_cache: plan.redetect.fresh,
              budget: opts.budgetRedetect,
            },
          },
          known_domains_before: plan.domains.size,
          max_requests_if_all_attempted: maxRequests,
          global_budget: opts.budget,
        },
        null,
        2,
      ),
    );
    return;
  }

  const summary = await runPipeline(opts);
  console.log(JSON.stringify(summary, null, 2));
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
