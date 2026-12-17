#!/usr/bin/env node
// Company-domain enrichment.
//
// The resolver (resolve.mjs) needs ONE real corporate domain per company, then
// probes /careers and /jobs on it. domains.mjs derived domains from a hand
// override map, a local registry snapshot, and finally a single slug guess.
// Slug guesses are not evidence: this stage replaces them with sourced domains.
//
// Source order (cheapest / highest confidence first):
//   1. coverage/discovery/cache.jsonl -- a previous probe left a final_url on
//      the company's own site. Free, local, highest confidence. (No requests.)
//   2. Wikidata P856 ("official website"). We resolve the QID from a
//      generator=search hit on en.wikipedia (pageprops.wikibase_item) and read
//      the claims with wbgetentities. The search request also returns extlinks,
//      which keeps the Wikipedia fallback inside the 2-request cap.
//   3. Wikipedia external links, only when the page title matches the company.
//
// Hard rules:
//   * 2 HTTP requests max per company.
//   * 8 concurrent, 1 request per host at a time, >=1s between same-host calls.
//   * A 429/403 stops that company immediately (and trips the host for the run).
//   * Negative results are cached with a timestamp and revalidated after 30d.
//   * Never invent a domain from the company name. If nothing resolves, the
//     domain is blank and a reason is recorded.
//
// Output: coverage/discovery/domains.tsv (company, domain, source, confidence,
// checked_at, reason) and coverage/discovery/DOMAINS.md (per-source yield).

import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { normalizeName } from "./domains.mjs";
import { classifyUrl } from "./ats.mjs";
import { Semaphore, Gates, withGates } from "./resolve.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));

export const DEFAULTS = {
  input: path.join(HERE, "..", "universe.tsv"),
  domainCache: path.join(HERE, "domains-cache.jsonl"),
  resolveCache: path.join(HERE, "cache.jsonl"),
  out: path.join(HERE, "domains.tsv"),
  markdown: path.join(HERE, "DOMAINS.md"),
  concurrency: 8,
  hostSpacing: 1000,
  wikimediaSpacing: 6000,
  timeout: 8000,
  budget: 700,
  freshDays: 30,
  companyRequestCap: 2,
  limit: 0,
  sample: 0,
  refresh: false,
  dryRun: false,
  offline: false,
};

const USER_AGENT =
  "careerops-coverage-research/1.0 (company domain enrichment; low-rate; contact via repo)";

/* ------------------------------------------------------------------ */
/* Errors                                                              */
/* ------------------------------------------------------------------ */

export class BudgetExceeded extends Error {}
export class CompanyCapExceeded extends Error {}
export class BlockedError extends Error {
  constructor(host, status) {
    super(`blocked by ${host}: ${status}`);
    this.host = host;
    this.status = status;
  }
}
export class HostStoppedError extends Error {
  constructor(host, reason) {
    super(`host stopped: ${host} (${reason})`);
    this.host = host;
    this.reason = reason;
  }
}

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function readTsv(file) {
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

export function readCompanies(file) {
  return readTsv(file)
    .map((r) => ({ ...r, company: String(r.company ?? "").trim() }))
    .filter((r) => r.company);
}

/** Latest row per company from an append-only JSONL cache. */
export function loadJsonlLatest(file) {
  const latest = new Map();
  if (!file || !fs.existsSync(file)) return latest;
  const text = fs.readFileSync(file, "utf8");
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    try {
      const row = JSON.parse(line);
      if (row.company) latest.set(String(row.company).toLowerCase(), row);
    } catch {
      // A torn final line from Ctrl-C is expected; ignore it.
    }
  }
  return latest;
}

export function isFresh(row, days, now = Date.now()) {
  if (!row?.checked_at) return false;
  const t = Date.parse(row.checked_at);
  if (!Number.isFinite(t)) return false;
  return now - t < days * 86_400_000;
}

/**
 * A 429/403 is a transport block, not evidence that the company has no domain.
 * Hold it for six hours (so a burst cannot hammer the host) instead of the full
 * negative-result window.
 */
export function isFreshForPlan(row, opts) {
  const reason = String(row?.reason ?? "");
  const days = reason.startsWith("blocked_") ? Math.min(opts.freshDays, 0.25) : opts.freshDays;
  return isFresh(row, days, opts.now);
}

export class Budget {
  constructor(max) {
    this.max = max;
    this.used = 0;
    this.exhausted = false;
  }
  remaining() {
    return Math.max(0, this.max - this.used);
  }
  /** Synchronous check-and-increment, safe with concurrent workers. */
  take() {
    if (this.used >= this.max) {
      this.exhausted = true;
      return false;
    }
    this.used++;
    return true;
  }
  /**
   * Reserve a company's worst-case request count before it starts, so a small
   * budget cannot strand a company mid-lookup. Unused requests are refunded.
   */
  reserve(n) {
    if (this.used + n > this.max) {
      this.exhausted = true;
      return false;
    }
    this.used += n;
    return true;
  }
  refund(n) {
    if (n > 0) this.used = Math.max(0, this.used - n);
  }
}

/** One cache line per completed company, flushed immediately (resumable). */
export function makeAppender(file) {
  return (row) => {
    fs.appendFileSync(file, JSON.stringify(row) + "\n", "utf8");
  };
}

/* ------------------------------------------------------------------ */
/* Host / domain policy                                                */
/* ------------------------------------------------------------------ */

/** Subdomains that are safe to drop when recovering the corporate root. */
const STRIP_SUBDOMAINS = new Set([
  "www", "careers", "career", "jobs", "job", "corporate", "investors",
  "investor", "about", "global", "en", "join", "work", "apply",
]);

export function canonicalHost(rawHost) {
  let host = String(rawHost ?? "").trim().toLowerCase().replace(/\.$/, "");
  if (!host || host.includes(":") || /^\d+\.\d+\.\d+\.\d+$/.test(host)) return "";
  const labels = host.split(".").filter(Boolean);
  if (!labels.length) return "";
  while (labels.length > 2 && STRIP_SUBDOMAINS.has(labels[0])) labels.shift();
  return labels.join(".");
}

/** Hosts that are never a company's own domain. */
const DENY_SUFFIXES = [
  // Applicant tracking systems / job boards.
  "myworkdayjobs.com", "workday.com", "greenhouse.io", "lever.co", "ashbyhq.com",
  "smartrecruiters.com", "icims.com", "taleo.net", "successfactors.com",
  "brassring.com", "ultipro.com", "paylocity.com", "bamboohr.com", "jobvite.com",
  "workable.com", "recruitee.com", "personio.de", "teamtailor.com",
  "applytojob.com", "breezy.hr", "rippling.com", "jobscore.com", "jazz.co",
  "wellfound.com", "builtin.com", "ycombinator.com", "angel.co",
  // Parked / for-sale / site builders.
  "hugedomains.com", "afternic.com", "sedo.com", "dan.com", "buydomains.com",
  "domainmarket.com", "parklogic.com", "above.com", "wixsite.com",
  "squarespace.com", "godaddy.com", "business.site", "myshopify.com",
  "webflow.io", "wordpress.com", "blogspot.com", "weebly.com", "site123.me",
  "jimdo.com", "strikingly.com", "carrd.co", "notion.site", "github.io",
  // Social / profiles / aggregators / references.
  "linkedin.com", "facebook.com", "twitter.com", "x.com", "instagram.com",
  "youtube.com", "crunchbase.com", "bloomberg.com", "glassdoor.com",
  "indeed.com", "ziprecruiter.com", "levels.fyi", "wikipedia.org",
  "wikimedia.org", "wikidata.org", "mediawiki.org", "sec.gov", "reuters.com",
  "forbes.com", "nytimes.com", "wsj.com", "doi.org", "jstor.org",
  "archive.org", "google.com", "amazon.com",
];

function isDeniedHost(host) {
  const h = String(host ?? "").toLowerCase();
  if (!h) return true;
  for (const suffix of DENY_SUFFIXES) {
    if (h === suffix || h.endsWith("." + suffix)) return true;
  }
  // An ATS URL classifier catches hosts/paths the suffix list misses.
  try {
    if (classifyUrl(`https://${h}/careers`)) return true;
  } catch {
    // ignore
  }
  return false;
}

/**
 * Turn a website URL into a probeable domain, or null if it is not a company
 * site (ATS, parked, social, IP, etc.).
 */
export function domainFromUrl(input) {
  let url;
  try {
    url = new URL(String(input ?? ""));
  } catch {
    return null;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return null;
  const host = canonicalHost(url.hostname);
  if (!host || !host.includes(".")) return null;
  if (isDeniedHost(host)) return null;
  return host;
}

/* ------------------------------------------------------------------ */
/* Name matching                                                       */
/* ------------------------------------------------------------------ */

/**
 * Loose company-name match: case/punctuation-insensitive, or one name
 * contained in the other at a word boundary. Returns {ok, kind}.
 */
export function namesMatch(company, other) {
  // Encyclopedia pages about a class of things or a disambiguation page are
  // never the company, even when the company name is a token in the title.
  if (/\b(disambiguation|list of|index of)\b/i.test(String(other ?? ""))) {
    return { ok: false, kind: null };
  }
  const a = normalizeName(company);
  const b = normalizeName(other);
  if (!a || !b) return { ok: false, kind: null };
  const ka = a.replace(/[^a-z0-9]+/g, "");
  const kb = b.replace(/[^a-z0-9]+/g, "");
  if (!ka || !kb) return { ok: false, kind: null };
  if (ka === kb) return { ok: true, kind: "exact" };
  const paddedA = ` ${a} `;
  const paddedB = ` ${b} `;
  if (kb.length >= 4 && paddedA.includes(` ${b} `)) return { ok: true, kind: "contains" };
  if (ka.length >= 4 && paddedB.includes(` ${a} `)) return { ok: true, kind: "contains" };
  return { ok: false, kind: null };
}

/* ------------------------------------------------------------------ */
/* Wikidata organisation classes                                       */
/* ------------------------------------------------------------------ */

// P31 (instance of) values that count as an organisation. Verified against the
// Wikidata API; a company with none of these is treated as ambiguous.
const ORG_CLASSES = new Set([
  783794, // company
  4830453, // business
  891723, // public company
  6881511, // enterprise
  13235160, // manufacturer
  3918, // university
  327333, // government agency
  43229, // organization
  1589009, // privately held company
  18388277, // technology company
  1058914, // software company
  167037, // corporation
  155076, // juridical person
  613142, // law firm
  46970, // airline
  483242, // laboratory
  31855, // research institute
  2085381, // publishing house
  431289, // brand
  136675070, // semiconductor company
  1934969, // defense contractor
  658255, // subsidiary company
  936518, // aerospace manufacturer
  17505024, // space agency
  210167, // video game developer
]);

function entityP31Ids(entity) {
  const claims = entity?.claims?.P31;
  if (!Array.isArray(claims)) return [];
  const ids = [];
  for (const c of claims) {
    const v = c?.mainsnak?.datavalue?.value;
    if (v && typeof v === "object" && Number.isFinite(v["numeric-id"])) ids.push(v["numeric-id"]);
  }
  return ids;
}

function isOrganisation(entity) {
  return entityP31Ids(entity).some((id) => ORG_CLASSES.has(id));
}

/* ------------------------------------------------------------------ */
/* MediaWiki helpers                                                   */
/* ------------------------------------------------------------------ */

const WIKI_API = "https://en.wikipedia.org/w/api.php";
const WIKIDATA_API = "https://www.wikidata.org/w/api.php";

/** Strip a trailing parenthetical before using a name as a page title. */
function titleName(company) {
  const base = String(company ?? "").replace(/\([^()]*\)/g, " ").replace(/\s+/g, " ").trim();
  return base || String(company ?? "").trim();
}

function searchUrl(company) {
  const u = new URL(WIKI_API);
  u.searchParams.set("action", "query");
  u.searchParams.set("format", "json");
  u.searchParams.set("formatversion", "2");
  u.searchParams.set("generator", "search");
  u.searchParams.set("gsrsearch", `${titleName(company)} company`);
  u.searchParams.set("gsrnamespace", "0");
  u.searchParams.set("gsrlimit", "1");
  u.searchParams.set("prop", "pageprops|extlinks|info");
  u.searchParams.set("ellimit", "50");
  u.searchParams.set("redirects", "1");
  return u.toString();
}

function entityUrl(qid) {
  const u = new URL(WIKIDATA_API);
  u.searchParams.set("action", "wbgetentities");
  u.searchParams.set("format", "json");
  u.searchParams.set("formatversion", "2");
  u.searchParams.set("ids", qid);
  u.searchParams.set("props", "claims|labels|aliases|sitelinks");
  u.searchParams.set("languages", "en");
  u.searchParams.set("sitefilter", "enwiki");
  return u.toString();
}

function titlesUrl(company) {
  const u = new URL(WIKI_API);
  u.searchParams.set("action", "query");
  u.searchParams.set("format", "json");
  u.searchParams.set("formatversion", "2");
  u.searchParams.set("titles", titleName(company));
  u.searchParams.set("prop", "extlinks|info");
  u.searchParams.set("ellimit", "50");
  u.searchParams.set("redirects", "1");
  return u.toString();
}

function firstPage(json) {
  const pages = json?.query?.pages;
  if (!Array.isArray(pages) || pages.length === 0) return null;
  const page = pages[0];
  if (!page || page.missing) return null;
  return page;
}

function extlinkUrls(page) {
  const links = page?.extlinks;
  if (!Array.isArray(links)) return [];
  return links
    .map((e) => (typeof e === "string" ? e : e?.url))
    .filter((u) => typeof u === "string" && /^https?:\/\//i.test(u));
}

/** The official-website value from a Wikidata entity (first usable P856). */
function p856(entity) {
  const claims = entity?.claims?.P856;
  if (!Array.isArray(claims)) return null;
  for (const c of claims) {
    const v = c?.mainsnak?.datavalue?.value;
    if (typeof v === "string" && v.trim()) return v.trim();
  }
  return null;
}

/* ------------------------------------------------------------------ */
/* Existing evidence (free)                                            */
/* ------------------------------------------------------------------ */

/**
 * Reuse a previous resolver result for this company. final_url is the strongest
 * signal; a cached non-slug domain (override/registry) is the fallback.
 */
export function evidenceForCompany(company, resolveRow) {
  if (!resolveRow) return null;

  if (resolveRow.final_url) {
    const domain = domainFromUrl(resolveRow.final_url);
    if (domain) {
      return {
        domain,
        source: "existing_cache",
        confidence: "high",
        reason: "final_url_domain",
        checked_at: resolveRow.checked_at ?? "",
      };
    }
  }

  if (resolveRow.domain && ["override", "registry"].includes(resolveRow.domain_source)) {
    const domain = domainFromUrl(`https://${resolveRow.domain}`);
    if (domain) {
      return {
        domain,
        source: "existing_domain",
        confidence: "high",
        reason: "cached_domain",
        checked_at: resolveRow.checked_at ?? "",
      };
    }
  }

  return null;
}

/* ------------------------------------------------------------------ */
/* HTTP                                                                */
/* ------------------------------------------------------------------ */

async function fetchJson(url, companyState, ctx) {
  const host = new URL(url).hostname.toLowerCase();
  const groupStopped = ctx.groupStopped ?? (ctx.groupStopped = new Map());
  const stopped = groupStopped.get("wikimedia") || ctx.hostStopped.get(host);
  if (stopped) throw new HostStoppedError(host, stopped);

  if (companyState.requests >= ctx.opts.companyRequestCap) throw new CompanyCapExceeded();
  companyState.requests++;

  const attempt = { url, host, status: null };
  companyState.attempts.push(attempt);

  // Wikimedia applies its anonymous API limit per IP, not per hostname. The
  // shared group gate serialises en.wikipedia.org and www.wikidata.org at one
  // request per second so a sample cannot trip the proxy's 429 wall.
  const releases = [];
  try {
    releases.push(await ctx.gates.acquire("group:wikimedia", ctx.opts.wikimediaSpacing));
    releases.push(await ctx.gates.acquire(`host:${host}`, 0));
    await ctx.global.acquire();
    let res;
    try {
      res = await ctx.fetchImpl(url, {
        redirect: "follow",
        headers: {
          "user-agent": USER_AGENT,
          "api-user-agent": USER_AGENT,
          accept: "application/json",
        },
        signal: AbortSignal.timeout(ctx.opts.timeout),
      });
    } finally {
      ctx.global.release();
    }
    attempt.status = res.status;

    if (res.status === 429 || res.status === 403) {
      const reason = res.status === 429 ? "http_429" : "http_403";
      attempt.retry_after = res.headers?.get?.("retry-after") ?? null;
      // Stop this company and the whole Wikimedia group for the rest of the
      // stage. Retrying the remaining companies would only deepen the block.
      groupStopped.set("wikimedia", reason);
      ctx.stats.blocked++;
      throw new BlockedError(host, res.status);
    }
    if (!res.ok) {
      const err = new Error(`HTTP ${res.status} for ${url}`);
      err.status = res.status;
      throw err;
    }
    return await res.json();
  } finally {
    for (const release of releases.reverse()) release();
  }
}

/* ------------------------------------------------------------------ */
/* External-link selection (Wikipedia fallback)                        */
/* ------------------------------------------------------------------ */

/** Reference/social hosts that are not a company website. */
const EXTLINK_DENY = new Set([
  "wikipedia.org", "wikimedia.org", "wikidata.org", "mediawiki.org",
  "facebook.com", "twitter.com", "x.com", "linkedin.com", "instagram.com",
  "youtube.com", "tiktok.com", "threads.net", "reddit.com",
  "bloomberg.com", "reuters.com", "nytimes.com", "wsj.com", "forbes.com",
  "ft.com", "cnbc.com", "sec.gov", "crunchbase.com", "glassdoor.com",
  "indeed.com", "doi.org", "jstor.org", "archive.org", "books.google.com",
  "google.com", "maps.google.com", "apple.com", "play.google.com",
  "web.archive.org", "worldcat.org", "isbn.org",
]);

function isExtlinkDenied(host) {
  const h = String(host ?? "").toLowerCase();
  for (const suffix of EXTLINK_DENY) {
    if (h === suffix || h.endsWith("." + suffix)) return true;
  }
  return isDeniedHost(h);
}

/** Does an observed external-link domain plausibly belong to the company? */
export function domainFitsCompany(company, domain) {
  const labels = String(domain ?? "").split(".").filter(Boolean);
  if (labels.length < 2) return false;
  const label = labels[labels.length - 2].replace(/[^a-z0-9]/gi, "").toLowerCase();
  const key = normalizeName(company).replace(/[^a-z0-9]/g, "");
  if (!label || !key) return false;
  return label === key || (label.length >= 4 && key.includes(label)) || (key.length >= 4 && label.includes(key));
}

/** First non-Wikipedia external link that looks like a company site. */
export function firstExternalLink(links, { company = null, requireFit = false } = {}) {
  for (const raw of links) {
    const domain = domainFromUrl(raw);
    if (!domain) continue;
    let host;
    try {
      host = new URL(raw).hostname.toLowerCase();
    } catch {
      continue;
    }
    if (isExtlinkDenied(host)) continue;
    if (requireFit && company && !domainFitsCompany(company, domain)) continue;
    return { domain, url: raw };
  }
  return null;
}

/* ------------------------------------------------------------------ */
/* Per-company enrichment                                              */
/* ------------------------------------------------------------------ */

function baseRow(company, now) {
  return {
    company,
    checked_at: now,
    domain: "",
    source: "",
    confidence: "",
    reason: "",
    conflict: false,
    qid: null,
    label: null,
    requests: 0,
    attempts: [],
  };
}

function finish(row, state, reason, extra = {}) {
  row.requests = state.requests;
  row.attempts = state.attempts;
  row.reason = reason;
  return { ...row, ...extra };
}

/**
 * Resolve one company. Returns a cache row. Never throws for expected network
 * failures; BudgetExceeded is re-thrown so the caller can stop cleanly.
 */
export async function enrichCompany(company, ctx) {
  const state = { requests: 0, attempts: [] };
  const row = baseRow(company, ctx.now);

  // Source 3 (evaluated first): free existing evidence.
  const evidence = evidenceForCompany(company, ctx.resolveCache?.get(company.toLowerCase()));
  if (evidence) {
    row.domain = evidence.domain;
    row.source = evidence.source;
    row.confidence = evidence.confidence;
    row.checked_at = evidence.checked_at || ctx.now;
    return finish(row, state, evidence.reason);
  }

  let title = null;
  let qid = null;
  let extlinks = [];
  let searchStatus = "none";

  // Request 1: find the enwiki article and its QID in one call.
  try {
    const json = await fetchJson(searchUrl(company), state, ctx);
    const page = firstPage(json);
    if (page) {
      title = page.title ?? null;
      qid = page.pageprops?.wikibase_item ?? null;
      extlinks = extlinkUrls(page);
      searchStatus = "hit";
    } else {
      searchStatus = "miss";
    }
  } catch (err) {
    if (err instanceof BudgetExceeded) throw err;
    if (err instanceof BlockedError || err instanceof HostStoppedError) {
      return finish(row, state, err instanceof BlockedError ? `blocked_${err.status}` : `host_blocked`);
    }
    // A transient network/HTTP failure is a negative result, cached with a
    // timestamp so it is revalidated later rather than retried in a loop.
    return finish(row, state, "search_error", { detail: String(err?.message ?? err) });
  }

  if (title && !namesMatch(company, title).ok) {
    // The search hit is a different thing (disambiguation, a person, ...).
    // Do not take its links; try an exact-title Wikipedia lookup below.
    row.conflict = true;
    row.conflict_reason = "title_mismatch";
    row.detail = { title };
    title = null;
    qid = null;
    extlinks = [];
  }

  // Source 1: Wikidata P856.
  let conflictReason = null;
  let entityP31 = null;
  let entityOrgOk = null;
  if (qid) {
    try {
      const json = await fetchJson(entityUrl(qid), state, ctx);
      const entity = json?.entities?.[qid];
      if (entity) {
        row.qid = qid;
        const label = entity.labels?.en?.value ?? null;
        row.label = label;
        const aliases = (entity.aliases?.en ?? []).map((a) => a.value).filter(Boolean);
        const nameOk =
          namesMatch(company, label).ok || aliases.some((a) => namesMatch(company, a).ok);
        entityP31 = entityP31Ids(entity);
        entityOrgOk = isOrganisation(entity);
        const orgOk = entityOrgOk;
        const website = p856(entity);

        if (website) {
          const domain = domainFromUrl(website);
          if (!nameOk) {
            row.conflict = true;
            row.conflict_reason = "entity_name_mismatch";
            row.detail = { title, qid, label };
          } else if (!orgOk) {
            row.conflict = true;
            row.conflict_reason = "not_organisation";
            row.detail = { title, qid, label, p31: entityP31Ids(entity) };
          } else if (!domain) {
            row.conflict = true;
            row.conflict_reason = "website_not_corporate";
            row.detail = { title, qid, label, website };
          } else {
            row.domain = domain;
            row.source = "wikidata";
            row.confidence =
              namesMatch(company, label).kind === "exact" && domainFitsCompany(company, domain)
                ? "high"
                : "medium";
            row.detail = { title, qid, label, website };
            return finish(row, state, "wikidata_p856");
          }
        } else {
          conflictReason = "no_p856";
          row.detail = { title, qid, label };
        }
      } else {
        conflictReason = "entity_missing";
        row.detail = { title, qid };
      }
    } catch (err) {
      if (err instanceof BudgetExceeded) throw err;
      if (err instanceof BlockedError || err instanceof HostStoppedError) {
        return finish(row, state, err instanceof BlockedError ? `blocked_${err.status}` : "host_blocked");
      }
      conflictReason = "entity_error";
      row.detail = { title, qid, error: String(err?.message ?? err) };
    }
  } else if (!searchStatus.startsWith("error")) {
    conflictReason = "no_wikidata_item";
  }

  // Source 2: Wikipedia external links. Prefer links already returned by the
  // search request (same page), so this normally costs no extra request.
  // A page that resolved to a non-organisation entity (e.g. the mathematical
  // concept "quadric") is not a company page; do not harvest its references.
  if (entityP31 && entityP31.length && !entityOrgOk) {
    row.conflict = true;
    row.conflict_reason = row.conflict_reason ?? "not_organisation";
    row.detail = { title, qid, label: row.label, p31: entityP31 };
    return finish(row, state, "not_organisation");
  }
  if (title && namesMatch(company, title).ok && extlinks.length) {
    const link = firstExternalLink(extlinks, { company, requireFit: !entityOrgOk });
    if (link) {
      row.domain = link.domain;
      row.source = "wikipedia";
      row.confidence = "medium";
      row.conflict = false;
      row.conflict_reason = null;
      row.detail = { title, link: link.url };
      return finish(row, state, "wikipedia_extlinks");
    }
    row.conflict = true;
    row.conflict_reason = row.conflict_reason ?? "no_usable_external_link";
    row.detail = { title, extlinks: extlinks.slice(0, 10) };
  }

  // No usable article from the search: one exact-title lookup, if a request is
  // left. This is the only path that can spend the second request after the
  // Wikidata entity call was skipped.
  if (state.requests < ctx.opts.companyRequestCap) {
    try {
      const json = await fetchJson(titlesUrl(company), state, ctx);
      const page = firstPage(json);
      if (page) {
        const pageTitle = page.title ?? null;
        if (pageTitle && namesMatch(company, pageTitle).ok) {
          const link = firstExternalLink(extlinkUrls(page), { company, requireFit: true });
          if (link) {
            row.domain = link.domain;
            row.source = "wikipedia";
            row.confidence = "medium";
            row.conflict = false;
            row.conflict_reason = null;
            row.detail = { title: pageTitle, link: link.url };
            return finish(row, state, "wikipedia_extlinks");
          }
          row.conflict = true;
          row.conflict_reason = row.conflict_reason ?? "no_usable_external_link";
          row.detail = { title: pageTitle };
        } else {
          row.conflict = true;
          row.conflict_reason = row.conflict_reason ?? "title_mismatch";
          row.detail = { title: pageTitle };
        }
      } else {
        row.conflict = true;
        row.conflict_reason = row.conflict_reason ?? "no_wikipedia_page";
        row.detail = { title: titleName(company) };
      }
    } catch (err) {
      if (err instanceof BudgetExceeded) throw err;
      if (err instanceof BlockedError || err instanceof HostStoppedError) {
        return finish(row, state, err instanceof BlockedError ? `blocked_${err.status}` : "host_blocked");
      }
      if (!conflictReason) conflictReason = "wikipedia_error";
      row.detail = { title: titleName(company), error: String(err?.message ?? err) };
    }
  }

  row.conflict = row.conflict || Boolean(conflictReason === "no_p856");
  const finalReason =
    row.conflict && row.conflict_reason ? row.conflict_reason : conflictReason ?? (row.conflict_reason || "no_source");
  return finish(row, state, finalReason);
}

/* ------------------------------------------------------------------ */
/* Planning                                                            */
/* ------------------------------------------------------------------ */

/**
 * Decide which companies need a network lookup.
 * @returns {{eligible: object[], evidence: number, fresh: number,
 *            cachedPositive: number, cachedNegative: number, sample: object[]}}
 */
export function planEnrichment({ companies, domainCache, resolveCache, opts }) {
  const eligible = [];
  let evidence = 0;
  let fresh = 0;
  let cachedPositive = 0;
  let cachedNegative = 0;

  for (const companyRow of companies) {
    const key = companyRow.company.toLowerCase();
    if (evidenceForCompany(companyRow.company, resolveCache.get(key))) {
      evidence++;
      continue;
    }
    const hit = domainCache.get(key);
    if (hit && !opts.refresh && isFreshForPlan(hit, opts)) {
      fresh++;
      if (hit.domain) cachedPositive++;
      else cachedNegative++;
      continue;
    }
    eligible.push(companyRow);
  }

  let sample = [];
  if (opts.sample > 0 && eligible.length > opts.sample) {
    const step = eligible.length / opts.sample;
    for (let i = 0; i < opts.sample; i++) {
      sample.push(eligible[Math.floor(i * step)]);
    }
  } else {
    sample = eligible.slice();
  }

  if (opts.limit > 0) sample = sample.slice(0, opts.limit);

  return { eligible, sample, evidence, fresh, cachedPositive, cachedNegative };
}

/* ------------------------------------------------------------------ */
/* Run                                                                 */
/* ------------------------------------------------------------------ */

/**
 * Execute enrichment for a plan. Accepts a shared scheduler/budget from the
 * pipeline so no two stages hit the same host at once.
 */
export async function runEnrichment(opts) {
  const plan = opts.plan ?? planEnrichment({ ...opts, opts });
  const queue = [...plan.sample];
  const now = opts.now ?? Date.now();
  const stats = {
    attempted: 0,
    resolved: 0,
    conflicts: 0,
    unresolved: 0,
    blockedRows: 0,
    not_run: 0,
    requests: 0,
    blocked: 0,
    bySource: {
      existing_cache: 0,
      existing_domain: 0,
      wikidata: 0,
      wikipedia: 0,
    },
  };

  const ctx = {
    opts: {
      hostSpacing: opts.hostSpacing ?? DEFAULTS.hostSpacing,
      wikimediaSpacing: opts.wikimediaSpacing ?? DEFAULTS.wikimediaSpacing,
      timeout: opts.timeout ?? DEFAULTS.timeout,
      companyRequestCap: opts.companyRequestCap ?? DEFAULTS.companyRequestCap,
    },
    fetchImpl: opts.fetchImpl ?? globalThis.fetch,
    gates: opts.gates ?? new Gates({ domainSpacing: opts.hostSpacing ?? 1000, platformSpacing: 1000 }),
    global: opts.global ?? new Semaphore(opts.concurrency ?? DEFAULTS.concurrency),
    budget:
      opts.budget instanceof Budget
        ? opts.budget
        : new Budget(opts.budgetMax ?? opts.budget ?? DEFAULTS.budget),
    stats,
    hostStopped: opts.hostStopped ?? new Map(),
    groupStopped: opts.groupStopped ?? new Map(),
    resolveCache: opts.resolveCache ?? new Map(),
    now: new Date(now).toISOString(),
  };

  const append = opts.append ?? makeAppender(opts.domainCache);
  const results = [];
  const workers = Math.min(opts.concurrency ?? DEFAULTS.concurrency, Math.max(1, queue.length));

  async function worker() {
    for (;;) {
      const companyRow = queue.shift();
      if (!companyRow) return;
      const cap = ctx.opts.companyRequestCap;
      if (!ctx.budget.reserve(cap)) {
        stats.not_run++;
        continue;
      }
      stats.attempted++;
      let row;
      try {
        row = await enrichCompany(companyRow.company, ctx);
      } catch (err) {
        if (err instanceof BudgetExceeded) {
          stats.not_run++;
          continue;
        }
        row = baseRow(companyRow.company, ctx.now);
        row.reason = "error";
        row.detail = { error: String(err?.message ?? err) };
      } finally {
        ctx.budget.refund(cap - (row?.requests ?? 0));
      }
      if (row.reason === "not_run") {
        stats.not_run++;
        continue;
      }
      // A host-level block is collateral damage from another company's 429/403.
      // Do not cache it: the company was not actually evaluated.
      if (row.reason === "host_blocked") {
        stats.not_run++;
        continue;
      }
      stats.requests += row.requests;
      if (row.domain) {
        stats.resolved++;
        stats.bySource[row.source] = (stats.bySource[row.source] ?? 0) + 1;
      } else if (String(row.reason ?? "").startsWith("blocked_")) {
        stats.blockedRows++;
      } else if (row.conflict) {
        stats.conflicts++;
      } else {
        stats.unresolved++;
      }
      results.push(row);
      append(row);
    }
  }

  await Promise.all(Array.from({ length: workers }, () => worker()));

  const blockedHosts = [...(ctx.hostStopped.entries())].map(([host, reason]) => ({ host, reason }));
  for (const [group, reason] of ctx.groupStopped.entries()) {
    blockedHosts.push({ host: group, reason });
  }
  stats.blockedHosts = blockedHosts;

  return {
    planned: plan.sample.length,
    evidence: plan.evidence,
    fresh: plan.fresh,
    cachedPositive: plan.cachedPositive,
    cachedNegative: plan.cachedNegative,
    attempted: stats.attempted,
    resolved: stats.resolved,
    conflicts: stats.conflicts,
    unresolved: stats.unresolved,
    blocked: stats.blockedRows,
    not_run: stats.not_run,
    requests: ctx.budget.used,
    budget: ctx.budget.max,
    budget_exhausted: ctx.budget.exhausted,
    remaining: Math.max(0, plan.sample.length - results.length),
    blocked_hosts: blockedHosts,
    by_source: stats.bySource,
    results,
  };
}

/* ------------------------------------------------------------------ */
/* Output                                                              */
/* ------------------------------------------------------------------ */

function tsvCell(value) {
  return String(value ?? "").replace(/[\t\r\n]+/g, " ").trim();
}

/**
 * Confidence from a source row. A P856 whose host does not resemble the company
 * (e.g. a subsidiary pointing at its parent's site) is kept but not labelled
 * high-confidence.
 */
function effectiveConfidence(company, row) {
  if (row?.confidence !== "high") return row?.confidence ?? "";
  if (row.source === "wikidata" && row.domain && !domainFitsCompany(company, row.domain)) {
    return "medium";
  }
  return row.confidence;
}

/**
 * Build the final per-company domain rows. Existing evidence wins (it is real
 * observed data), then the enrichment cache, then a blank with a reason.
 */
export function buildDomainRows({ companies, domainCache, resolveCache }) {
  return companies.map((companyRow) => {
    const company = companyRow.company;
    const key = company.toLowerCase();
    const evidence = evidenceForCompany(company, resolveCache.get(key));
    if (evidence) {
      return {
        company,
        domain: evidence.domain,
        source: evidence.source,
        confidence: evidence.confidence,
        checked_at: evidence.checked_at,
        reason: evidence.reason,
      };
    }
    const hit = domainCache.get(key);
    const storedReason = String(hit?.reason ?? "");
    const reason = storedReason.startsWith("blocked_")
      ? storedReason
      : hit?.conflict_reason || storedReason || "not_checked";
    return {
      company,
      domain: hit?.domain ?? "",
      source: hit?.source ?? "",
      confidence: effectiveConfidence(company, hit),
      checked_at: hit?.checked_at ?? "",
      reason: hit?.domain ? storedReason || "resolved" : reason,
    };
  });
}

export function writeDomainsTsv(rows, file) {
  const header = "company\tdomain\tsource\tconfidence\tchecked_at\treason";
  const lines = rows.map((r) =>
    [r.company, r.domain, r.source, r.confidence, r.checked_at, r.reason].map(tsvCell).join("\t"),
  );
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, [header, ...lines].join("\n") + "\n", "utf8");
}

function pct(n, d) {
  if (!d) return "0.0%";
  return `${((n / d) * 100).toFixed(1)}%`;
}

/** Per-source yield table + conflicts + blocked hosts. */
export function buildDomainsMarkdown({ rows, summary, generatedAt }) {
  const total = rows.length;
  const resolved = rows.filter((r) => r.domain).length;
  const bySource = new Map();
  for (const r of rows) {
    const key = r.domain ? r.source : "unresolved";
    bySource.set(key, (bySource.get(key) ?? 0) + 1);
  }
  const byReason = new Map();
  for (const r of rows) {
    if (!r.domain) byReason.set(r.reason || "unknown", (byReason.get(r.reason || "unknown") ?? 0) + 1);
  }

  const sourceOrder = ["existing_cache", "existing_domain", "wikidata", "wikipedia"];
  const sourceRows = sourceOrder
    .filter((s) => bySource.has(s))
    .map((s) => `| ${s} | ${bySource.get(s)} | ${pct(bySource.get(s), total)} |`)
    .join("\n");

  const reasonRows = [...byReason.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 15)
    .map(([reason, n]) => `| ${reason} | ${n} |`)
    .join("\n");

  const run = summary ?? {};
  const blocked = (run.blocked_hosts ?? []).map((b) => `- \`${b.host}\`: ${b.reason}`).join("\n");

  return `# Company-domain enrichment

Generated ${generatedAt}. Every row comes from a source, never from a name
guess. Cache: \`coverage/discovery/domains-cache.jsonl\` (append-only, 30-day
revalidation). Output: \`coverage/discovery/domains.tsv\`. A 429/403 is held for
six hours, not the full 30-day negative window, because it is a transport block
rather than evidence that the company has no domain.

**Coverage: ${resolved} / ${total} (${pct(resolved, total)})** across the companies in this run.
${run.pending ? `**Partial run:** ${run.pending} companies still have no cache row and were not looked up.\n` : ""}

## Per-source yield

| source | domains | share of all rows |
|---|---:|---:|
${sourceRows || "| (none) | 0 | 0.0% |"}

Source definitions:
- \`existing_cache\`: a real \`final_url\` already in \`cache.jsonl\` (free, highest confidence).
- \`existing_domain\`: a cached non-slug domain (override/registry) from \`cache.jsonl\`.
- \`wikidata\`: Wikidata P856, gated on a loose name match and an organisation P31 class.
- \`wikipedia\`: first non-Wikipedia external link from the matching article.

## Unresolved reasons

| reason | companies |
|---|---:|
${reasonRows || "| (none) | 0 |"}

## Conflicts

Conflicts are name-mismatched entities and non-organisation entities whose P856
was deliberately **not** taken. Count this run: ${run.conflicts ?? 0}.
${run.conflict_examples?.length ? run.conflict_examples.map((c) => `- ${c}`).join("\n") : "- (none in this run)"}

## Rate-limit blocks

${blocked || "- none"}

## This run

- companies planned: ${run.planned ?? 0}
- already satisfied by existing evidence: ${run.evidence ?? 0}
- skipped as fresh cache: ${run.fresh ?? 0} (${run.cachedPositive ?? 0} positive, ${run.cachedNegative ?? 0} negative)
- attempted: ${run.attempted ?? 0}, resolved: ${run.resolved ?? 0}, conflicts: ${run.conflicts ?? 0}, unresolved: ${run.unresolved ?? 0}, blocked: ${run.blocked ?? 0}
- budget: ${run.requests ?? 0} / ${run.budget ?? 0}${run.budget_exhausted ? " (exhausted; remaining companies were not cached and resume on the next run)" : ""}
- not run (budget): ${run.not_run ?? 0}
- pending (no cache row yet): ${run.pending ?? 0}
`;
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
      case "domain-cache": opts.domainCache = take(); break;
      case "resolve-cache": opts.resolveCache = take(); break;
      case "out": opts.out = take(); break;
      case "md": opts.markdown = take(); break;
      case "concurrency": opts.concurrency = Number(take()); break;
      case "per-host-spacing": opts.hostSpacing = Number(take()); break;
      case "wikimedia-spacing": opts.wikimediaSpacing = Number(take()); break;
      case "timeout": opts.timeout = Number(take()); break;
      case "budget": opts.budget = Number(take()); break;
      case "fresh-days": opts.freshDays = Number(take()); break;
      case "limit": opts.limit = Number(take()); break;
      case "sample": opts.sample = Number(take()); break;
      case "refresh": opts.refresh = true; break;
      case "dry-run": opts.dryRun = true; break;
      case "offline": opts.offline = true; break;
      case "help": printHelp(); process.exit(0); break;
      default: throw new Error(`unknown option: ${arg}`);
    }
  }
  return opts;
}

export function printHelp() {
  console.log(`company-domain enrichment
  --input <tsv>          universe TSV (default coverage/universe.tsv)
  --domain-cache <jsonl> enrichment cache (default coverage/discovery/domains-cache.jsonl)
  --resolve-cache <jsonl> existing resolver cache (default coverage/discovery/cache.jsonl)
  --out <tsv>            output (default coverage/discovery/domains.tsv)
  --md <file>            markdown report (default coverage/discovery/DOMAINS.md)
  --concurrency <n>      global in-flight cap (default 8)
  --per-host-spacing <ms> same-host spacing (default 1000)
  --wikimedia-spacing <ms> global Wikimedia API spacing (default 6000)
  --budget <n>           hard request cap for this stage (default 700)
  --fresh-days <n>       cache freshness window (default 30)
  --limit <n>            cap companies processed
  --sample <n>           deterministic evenly-spaced sample of eligible companies
  --refresh              ignore fresh cache rows
  --offline              rewrite domains.tsv/DOMAINS.md from cache only
  --dry-run              print the plan, do not write or call the network`);
}

async function runCli() {
  const opts = parseArgs(process.argv);
  const companies = readCompanies(opts.input);
  const domainCache = loadJsonlLatest(opts.domainCache);
  const resolveCache = loadJsonlLatest(opts.resolveCache);
  const now = Date.now();

  const plan = planEnrichment({ companies, domainCache, resolveCache, opts: { ...opts, now } });

  if (opts.dryRun) {
    const rows = buildDomainRows({ companies, domainCache, resolveCache });
    console.log(
      JSON.stringify(
        {
          mode: "dry-run",
          companies: companies.length,
          existing_evidence: plan.evidence,
          fresh_cache: plan.fresh,
          eligible: plan.eligible.length,
          selected: plan.sample.length,
          known_domains_before: rows.filter((r) => r.domain).length,
          max_requests: plan.sample.length * opts.companyRequestCap,
          budget: opts.budget,
        },
        null,
        2,
      ),
    );
    return;
  }

  await fsp.mkdir(path.dirname(opts.domainCache), { recursive: true });

  if (opts.offline) {
    const cached = [...domainCache.values()];
    const negative = cached.filter((r) => !r.domain);
    const isBlocked = (r) => String(r.reason ?? "").startsWith("blocked_");
    const summary = {
      planned: 0,
      evidence: plan.evidence,
      fresh: plan.fresh,
      cachedPositive: cached.filter((r) => r.domain).length,
      cachedNegative: negative.length,
      attempted: cached.length,
      resolved: cached.filter((r) => r.domain).length,
      conflicts: negative.filter((r) => !isBlocked(r) && r.conflict).length,
      unresolved: negative.filter((r) => !isBlocked(r) && !r.conflict).length,
      blocked: negative.filter(isBlocked).length,
      requests: 0,
      budget: 0,
      budget_exhausted: false,
      not_run: 0,
      pending: plan.eligible.length,
      blocked_hosts: [
        ...new Set(
          negative
            .filter(isBlocked)
            .flatMap((r) =>
              (r.attempts ?? []).filter((a) => a.status === 429 || a.status === 403).map((a) => a.host),
            )
            .filter(Boolean),
        ),
      ].map((host) => ({ host, reason: "http_429" })),
      by_source: {},
      conflict_examples: cached
        .filter((r) => r.conflict && !r.domain && !String(r.reason ?? "").startsWith("blocked_"))
        .slice(0, 10)
        .map((r) => `${r.company}: ${r.conflict_reason}${r.label ? ` (${r.label}, ${r.qid})` : ""}`),
    };
    const rows = buildDomainRows({ companies, domainCache, resolveCache });
    writeDomainsTsv(rows, opts.out);
    fs.writeFileSync(
      opts.markdown,
      buildDomainsMarkdown({ rows, summary, generatedAt: new Date(now).toISOString() }),
      "utf8",
    );
    console.log(JSON.stringify({ ...summary, results: undefined }, null, 2));
    return;
  }

  const summary = await runEnrichment({
    ...opts,
    plan,
    domainCache: opts.domainCache,
    resolveCache,
    now,
  });

  const after = loadJsonlLatest(opts.domainCache);
  const rows = buildDomainRows({ companies, domainCache: after, resolveCache });
  writeDomainsTsv(rows, opts.out);

  const conflictExamples = summary.results
    .filter((r) => r.conflict && !String(r.reason ?? "").startsWith("blocked_"))
    .slice(0, 10)
    .map((r) => `${r.company}: ${r.conflict_reason}${r.label ? ` (${r.label}, ${r.qid})` : ""}`);
  summary.conflict_examples = conflictExamples;

  fs.writeFileSync(
    opts.markdown,
    buildDomainsMarkdown({ rows, summary, generatedAt: new Date(now).toISOString() }),
    "utf8",
  );

  console.log(JSON.stringify({ ...summary, results: undefined }, null, 2));
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  runCli().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
