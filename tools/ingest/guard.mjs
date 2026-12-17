// guard.mjs — manifest enforcement for the native reverse-ATS scanner.
//
// Public API (offline, no network, no process.exit):
//   project(root, unit)            -> {root, manifestPath, manifest, projectionHash}
//   verifyProjection(root, unit)   -> manifest   (throws E_MANIFEST_ESCAPE)
//   loadManifest(rootOrPath)       -> manifest   (throws E_MANIFEST_ESCAPE)
//   buildManifest(unit)            -> manifest
//   boardForEntry(manifest,source,entry) -> board (throws E_MANIFEST_ESCAPE)
//   boardForJobUrl(manifest,source,url)  -> board (throws E_MANIFEST_ESCAPE)
//   assertRequestAllowed(manifest,url,{board}) -> {host,boardKey?}
//   isDirectoryUrl(url)            -> boolean
//
// WHAT THIS IS
//   A native collection unit is a bounded set of ATS boards. The pinned
//   scanner still owns discovery, provider selection and parsing, but it must
//   never reach a board, host or public company directory that is not in the
//   unit. `project()` turns that unit into a small immutable manifest; the
//   child-only `native-preload.mjs` loads the same manifest and hard-fails any
//   provider or transport attempt outside it. Nothing here touches upstream
//   code, and nothing here performs I/O except reading/writing the manifest
//   file under the caller's private root.
//
// ERROR CONTRACT
//   E_MANIFEST_ESCAPE — missing/stale/malformed manifest, an unassigned board
//                       or host, or a request outside an assigned endpoint.
//   E_DIRECTORY_FETCH — an attempt to download a public company directory.
//                       Dataset downloads belong to directory acquisition,
//                       never to a native scan. The one exception is the single
//                       assigned Workable feed, which is a feed unit, not a
//                       native board walk.
//
// The manifest is intentionally explicit: it carries the assigned entry keys,
// the hosts each entry may resolve to, and the URL path prefixes its provider
// may request. A source this module does not know is refused rather than
// guessed at.

import fs from "node:fs";
import path from "node:path";
import { digest } from "./store.mjs";
import { validate } from "./contracts.mjs";

export const MANIFEST_VERSION = 1;
export const E_MANIFEST_ESCAPE = "E_MANIFEST_ESCAPE";
export const E_DIRECTORY_FETCH = "E_DIRECTORY_FETCH";

const MANIFEST_FILE = "manifest.json";
const DATASET_CACHE_REL = path.join("data", "cache", "ats-companies");
const SLUG_RE = /^[A-Za-z0-9._-]+$/;
const GUID_RE = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i;

// Public company-directory documents. Native scans project their entries and
// must never reload these. The Workable feed is listed because it is the one
// document a feed unit may request; assertRequestAllowed lifts the denial only
// for the manifest's explicit global endpoint.
const DATASET_BASE = "https://raw.githubusercontent.com/Feashliaa/job-board-aggregator";
export const DIRECTORY_DATASETS = Object.freeze([
  `${DATASET_BASE}/main/data/greenhouse_companies.json`,
  `${DATASET_BASE}/main/data/lever_companies.json`,
  `${DATASET_BASE}/main/data/ashby_companies.json`,
  `${DATASET_BASE}/main/data/workday_companies.json`,
  `${DATASET_BASE}/main/data/icims_companies.json`,
  `${DATASET_BASE}/main/data/bamboohr_companies.json`,
  `${DATASET_BASE}/main/data/paylocity_companies_clean.json`,
  "https://join.com/companies/sitemap.xml",
  "https://www.workable.com/boards/workable.xml",
]);
const DIRECTORY_PATTERNS = Object.freeze([
  /^https:\/\/raw\.githubusercontent\.com\/Feashliaa\/job-board-aggregator\//i,
  /^https:\/\/join\.com\/companies\/sitemap\.xml\/?$/i,
  /^https:\/\/www\.workable\.com\/boards\/workable\.xml\/?$/i,
]);

export class GuardError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "GuardError";
    this.code = code;
  }
}

function escapeError(message) {
  return new GuardError(E_MANIFEST_ESCAPE, message);
}

function directoryError(url) {
  return new GuardError(E_DIRECTORY_FETCH, `public directory download refused: ${url}`);
}

function cloneJson(value) {
  return JSON.parse(JSON.stringify(value));
}

function hostOf(raw) {
  try {
    const parsed = new URL(String(raw));
    if (parsed.protocol !== "https:" && parsed.protocol !== "http:") return null;
    return parsed.hostname.toLowerCase();
  } catch {
    return null;
  }
}

function uniqueSorted(values) {
  return [...new Set(values.filter((v) => typeof v === "string" && v))].sort();
}

/**
 * The stable identity of one unit entry, as the scanner's synthetic entry
 * names it. Exported so collection code and the guard agree without copies.
 *
 * @param {string} source
 * @param {unknown} value - a raw unit entry or a scanner entry object.
 * @returns {string|null}
 */
export function entryKey(source, value) {
  if (source === "paylocity") {
    if (typeof value === "string") {
      const match = value.match(GUID_RE);
      return match ? match[0].toLowerCase() : null;
    }
    if (value && typeof value === "object") {
      if (typeof value.guid === "string") return value.guid.trim().toLowerCase();
      for (const raw of [value.api, value.careers_url]) {
        if (typeof raw === "string") {
          const match = raw.match(GUID_RE);
          if (match) return match[0].toLowerCase();
        }
      }
    }
    return null;
  }
  if (source === "workday") {
    const triple = workdayTriple(value);
    return triple ? `${triple.tenant}|${triple.instance}|${triple.site}` : null;
  }
  const raw = typeof value === "string" ? value : value && typeof value === "object" ? value.name : null;
  if (typeof raw !== "string" || raw.trim() === "") return null;
  return raw.trim().toLowerCase();
}

/**
 * The full Workday board identity: tenant, instance and site. A tenant may
 * have several instances/hosts, so tenant alone (the scanner's entry.name) is
 * never enough to identify a board.
 *
 * @param {unknown} value - a raw `tenant|instance|site` row or a scanner entry.
 * @returns {{tenant:string,instance:string,site:string}|null}
 */
function workdayTriple(value) {
  if (typeof value === "string") {
    const [tenant, instance, site] = value.split("|");
    if (![tenant, instance, site].every((part) => part && SLUG_RE.test(part))) return null;
    return { tenant: tenant.toLowerCase(), instance: instance.toLowerCase(), site: site.toLowerCase() };
  }
  if (!value || typeof value !== "object") return null;
  for (const raw of [value.careers_url, value.api]) {
    if (typeof raw !== "string" || !raw) continue;
    let parsed;
    try {
      parsed = new URL(raw);
    } catch {
      continue;
    }
    const labels = parsed.hostname.toLowerCase().split(".");
    const segments = parsed.pathname.split("/").filter(Boolean);
    if (labels.length === 4 && labels[2] === "myworkdayjobs" && labels[3] === "com") {
      const [tenant, instance] = labels;
      const cxs = segments[0] === "wday" && segments[1] === "cxs" && segments[2] === tenant;
      const site = cxs ? segments[3] : segments[0];
      if (tenant && instance && site && SLUG_RE.test(site)) {
        return { tenant, instance, site: site.toLowerCase() };
      }
    }
    if (labels.length === 3 && labels[1] === "myworkdaysite" && labels[2] === "com") {
      const instance = labels[0];
      const tenant = segments[0] === "recruiting" ? segments[1] : null;
      const site = segments[0] === "recruiting" ? segments[2] : null;
      if (instance && tenant && site && SLUG_RE.test(site)) {
        return { tenant, instance, site: site.toLowerCase() };
      }
    }
  }
  return null;
}

function icimsHostCandidates(slug) {
  const s = String(slug || "").toLowerCase().replace(/^-+/, "");
  if (!s) return [];
  const asIs = `${s}.icims.com`;
  const prefixed = `careers-${s}.icims.com`;
  if (s.startsWith("careers-")) return [asIs];
  return s.includes("careers") ? [asIs, prefixed] : [prefixed, asIs];
}

/**
 * Build one board's allowlist from its raw unit entry. Unknown sources fail
 * closed: a new ATS needs an explicit mapping here before native cutover.
 */
function boardForRawEntry(source, value) {
  const key = entryKey(source, value);
  if (!key) throw escapeError(`invalid ${source} entry`);
  switch (source) {
    case "greenhouse": {
      if (!SLUG_RE.test(key)) throw escapeError(`invalid greenhouse board ${key}`);
      return {
        source, key,
        entryHosts: ["boards-api.greenhouse.io", "boards.greenhouse.io", "job-boards.greenhouse.io"],
        requestHosts: ["boards-api.greenhouse.io"],
        prefixes: [`/v1/boards/${key}`],
      };
    }
    case "lever": {
      if (!SLUG_RE.test(key)) throw escapeError(`invalid lever board ${key}`);
      return {
        source, key,
        entryHosts: ["api.lever.co", "api.eu.lever.co", "jobs.lever.co", "jobs.eu.lever.co"],
        requestHosts: ["api.lever.co", "api.eu.lever.co"],
        prefixes: [`/v0/postings/${key}`],
      };
    }
    case "ashby": {
      if (!SLUG_RE.test(key)) throw escapeError(`invalid ashby board ${key}`);
      return {
        source, key,
        entryHosts: ["api.ashbyhq.com", "jobs.ashbyhq.com"],
        requestHosts: ["api.ashbyhq.com"],
        prefixes: [`/posting-api/job-board/${key}`],
      };
    }
    case "workday": {
      const triple = workdayTriple(value);
      if (!triple) throw escapeError(`invalid workday entry ${JSON.stringify(value)}`);
      const { tenant, instance, site } = triple;
      const host = `${tenant}.${instance}.myworkdayjobs.com`;
      return {
        source,
        key: `${tenant}|${instance}|${site}`,
        entryHosts: [host],
        requestHosts: [host],
        // CXS API/detail plus the public careers page (dead-board probe).
        prefixes: [`/wday/cxs/${tenant}/${site}`, `/${site}`],
      };
    }
    case "icims": {
      const hosts = icimsHostCandidates(key);
      if (hosts.length === 0) throw escapeError(`invalid icims board ${key}`);
      return { source, key, entryHosts: hosts, requestHosts: hosts, prefixes: [] };
    }
    case "bamboohr": {
      if (!SLUG_RE.test(key)) throw escapeError(`invalid bamboohr board ${key}`);
      const host = `${key}.bamboohr.com`;
      return { source, key, entryHosts: [host], requestHosts: [host], prefixes: [] };
    }
    case "paylocity": {
      const host = "recruiting.paylocity.com";
      return {
        source, key,
        entryHosts: [host],
        requestHosts: [host],
        prefixes: [`/recruiting/jobs/all/${key}`, `/recruiting/v2/api/feed/jobs/${key}`],
      };
    }
    case "join": {
      const slug = typeof value === "string" ? value.trim() : "";
      if (!SLUG_RE.test(slug)) throw escapeError(`invalid join board ${slug}`);
      return {
        source, key: slug.toLowerCase(),
        entryHosts: ["join.com"],
        requestHosts: ["join.com"],
        // The careers page carries the company id; publicJobs is a POST whose
        // board identity lives in the body, so the shared GraphQL endpoint is
        // board-independent and the provider-level entry guard is what holds
        // it to the assigned company.
        prefixes: [`/companies/${slug.toLowerCase()}`, "/candidate-api/graphql"],
      };
    }
    default:
      throw escapeError(`unsupported native source ${source}`);
  }
}

/**
 * Build the canonical manifest for a Unit. Deterministic: identical input
 * produces byte-identical JSON (keys are sorted by digest(), arrays retain
 * unit order).
 *
 * @param {object} unit - contracts.Unit
 * @returns {object}
 */
export function buildManifest(unit) {
  validate("Unit", unit);
  if (unit.kind !== "native" && unit.kind !== "feed") {
    throw escapeError(`guard only admits native or feed units, got ${unit.kind}`);
  }

  let boards;
  let globalEndpoints = [];
  if (unit.kind === "feed") {
    if (unit.source !== "workable") throw escapeError(`unsupported feed source ${unit.source}`);
    if (unit.entries.length !== 0) throw escapeError("feed unit entries must be empty");
    globalEndpoints = ["https://www.workable.com/boards/workable.xml"];
    boards = [{
      source: "workable",
      key: "workable:feed",
      entryHosts: ["www.workable.com"],
      requestHosts: ["www.workable.com"],
      prefixes: ["/boards/workable.xml"],
    }];
  } else {
    boards = unit.entries.map((entry) => boardForRawEntry(unit.source, entry));
  }

  const body = {
    v: MANIFEST_VERSION,
    unitId: unit.id,
    source: unit.source,
    kind: unit.kind,
    inputHash: unit.inputHash,
    entries: cloneJson(unit.entries),
    hosts: uniqueSorted([
      ...unit.hosts.map((host) => String(host).toLowerCase()),
      ...boards.flatMap((board) => [...board.entryHosts, ...board.requestHosts]),
    ]),
    boards,
    datasets: [...DIRECTORY_DATASETS],
    globalEndpoints,
  };
  return { ...body, projectionHash: digest(body) };
}

function stripHash(manifest) {
  const body = { ...manifest };
  delete body.projectionHash;
  return body;
}

function readManifestFile(rootOrPath) {
  const file = path.basename(String(rootOrPath)) === MANIFEST_FILE
    ? String(rootOrPath)
    : path.join(String(rootOrPath), MANIFEST_FILE);
  let text;
  try {
    text = fs.readFileSync(file, "utf8");
  } catch (cause) {
    throw Object.assign(escapeError(`manifest missing at ${file}`), { cause });
  }
  let value;
  try {
    value = JSON.parse(text);
  } catch (cause) {
    throw Object.assign(escapeError(`manifest at ${file} is not valid JSON`), { cause });
  }
  return { file, value };
}

function validateManifestShape(manifest, file) {
  if (manifest === null || typeof manifest !== "object" || Array.isArray(manifest)) {
    throw escapeError(`manifest at ${file} is not an object`);
  }
  if (manifest.v !== MANIFEST_VERSION) {
    throw escapeError(`manifest at ${file} has unsupported version ${JSON.stringify(manifest.v)}`);
  }
  for (const field of ["unitId", "source", "kind", "inputHash", "projectionHash"]) {
    if (typeof manifest[field] !== "string" || manifest[field] === "") {
      throw escapeError(`manifest at ${file} is missing ${field}`);
    }
  }
  if (manifest.kind !== "native" && manifest.kind !== "feed") {
    throw escapeError(`manifest at ${file} has unsupported kind ${JSON.stringify(manifest.kind)}`);
  }
  if (!Array.isArray(manifest.entries)) throw escapeError(`manifest at ${file} has no entries array`);
  if (!Array.isArray(manifest.hosts) || !manifest.hosts.every((h) => typeof h === "string")) {
    throw escapeError(`manifest at ${file} has an invalid hosts array`);
  }
  if (!Array.isArray(manifest.boards)) throw escapeError(`manifest at ${file} has no boards array`);
  for (const board of manifest.boards) {
    if (!board || typeof board !== "object") throw escapeError(`manifest at ${file} has an invalid board`);
    for (const field of ["source", "key"]) {
      if (typeof board[field] !== "string" || board[field] === "") {
        throw escapeError(`manifest at ${file} has a board without ${field}`);
      }
    }
    for (const field of ["entryHosts", "requestHosts", "prefixes"]) {
      if (!Array.isArray(board[field]) || !board[field].every((h) => typeof h === "string")) {
        throw escapeError(`manifest at ${file} board ${board.key} has an invalid ${field} array`);
      }
    }
  }
  if (!Array.isArray(manifest.datasets)) throw escapeError(`manifest at ${file} has no datasets array`);
  if (!Array.isArray(manifest.globalEndpoints)) {
    throw escapeError(`manifest at ${file} has no globalEndpoints array`);
  }
  const actualHash = digest(stripHash(manifest));
  if (actualHash !== manifest.projectionHash) {
    throw escapeError(`manifest at ${file} failed its projection digest`);
  }
  return manifest;
}

/**
 * Load and validate a manifest from a private root directory or a direct
 * manifest.json path. Never falls back to a sibling/older file: a missing or
 * unreadable manifest is a hard failure.
 *
 * @param {string} rootOrPath
 * @returns {object}
 */
export function loadManifest(rootOrPath) {
  const { file, value } = readManifestFile(rootOrPath);
  return validateManifestShape(value, file);
}

/**
 * Write the unit's manifest and its private company-list projection under
 * `root`. `root` is the scanner's private CAREER_OPS_ROOT for this run, so the
 * pinned scanner's existing 24h directory cache reads the assigned entries
 * without a public download. The manifest is what the child-only preload
 * enforces. No other path is created; the caller owns the private root.
 *
 * @param {string} root
 * @param {object} unit
 * @returns {{root:string,manifestPath:string,datasetPath:string|null,
 *   manifest:object,projectionHash:string}}
 */
export function project(root, unit) {
  const manifest = buildManifest(unit);
  const dir = path.resolve(String(root));
  fs.mkdirSync(dir, { recursive: true });
  const target = path.join(dir, MANIFEST_FILE);
  const temp = path.join(dir, `.${MANIFEST_FILE}.${process.pid}.${Date.now()}.tmp`);
  const bytes = `${JSON.stringify(manifest, null, 2)}\n`;
  let datasetPath = null;
  // Native entries are projected into the exact cache file the pinned scanner
  // would read, so child startup can compare the projection byte-for-byte.
  // The child's loader seam also replaces source.loadDataset with these
  // assigned entries, so even a stale mtime cannot cause a directory download.
  // A feed unit has no company list (Workable's one feed is read by its own
  // loader).
  if (unit.kind === "native") {
    const cacheDir = path.join(dir, DATASET_CACHE_REL);
    fs.mkdirSync(cacheDir, { recursive: true });
    datasetPath = path.join(cacheDir, `${unit.source}.json`);
    fs.writeFileSync(datasetPath, JSON.stringify(unit.entries), "utf8");
  }
  try {
    fs.writeFileSync(temp, bytes, { encoding: "utf8", flag: "wx" });
    fs.renameSync(temp, target);
  } catch (cause) {
    try { fs.rmSync(temp, { force: true }); } catch { /* best effort */ }
    throw cause;
  }
  return { root: dir, manifestPath: target, datasetPath, manifest, projectionHash: manifest.projectionHash };
}

/**
 * Prove that the private data root's projected company list is exactly the
 * manifest's assigned entries. Used both by `verifyProjection` and by the
 * child preload's startup checks.
 *
 * @param {string} root - exact private CAREER_OPS_ROOT for the child.
 * @param {object} manifest
 * @returns {object} the manifest
 */
export function verifyManifestProjection(root, manifest) {
  if (manifest.kind !== "native") return manifest;
  const cacheFile = path.join(path.resolve(String(root)), DATASET_CACHE_REL, `${manifest.source}.json`);
  let text;
  try {
    text = fs.readFileSync(cacheFile, "utf8");
  } catch (cause) {
    throw Object.assign(escapeError(`projected company list missing at ${cacheFile}`), { cause });
  }
  let list;
  try {
    list = JSON.parse(text);
  } catch (cause) {
    throw Object.assign(escapeError(`projected company list at ${cacheFile} is not valid JSON`), { cause });
  }
  if (!Array.isArray(list) || digest(list) !== digest(manifest.entries)) {
    throw escapeError("projected company list does not match the assigned unit");
  }
  return manifest;
}

/**
 * Read the projection at `root` and prove it is exactly the manifest for
 * `unit`. A missing file, malformed JSON, old version, edited body or a
 * different unit all raise E_MANIFEST_ESCAPE.
 *
 * @param {string} root
 * @param {object} unit
 * @returns {object} the validated manifest
 */
export function verifyProjection(root, unit) {
  const manifest = loadManifest(root);
  const expected = buildManifest(unit);
  if (digest(stripHash(manifest)) !== digest(stripHash(expected))) {
    throw escapeError("projection does not match the assigned unit");
  }
  return verifyManifestProjection(root, manifest);
}

function boardForSourceKey(manifest, source, key) {
  return manifest.boards.find((board) => board.source === source && board.key === key) || null;
}

function entryUrls(entry) {
  if (!entry || typeof entry !== "object") return [];
  return [
    entry.api,
    entry.careers_url,
    ...(Array.isArray(entry.fallback_urls) ? entry.fallback_urls : []),
  ].filter((value) => typeof value === "string" && value);
}

/**
 * Resolve the manifest board for a provider entry, and prove the entry's own
 * URLs stay on that board's entry hosts. Throws E_MANIFEST_ESCAPE otherwise.
 *
 * @param {object} manifest
 * @param {string} source
 * @param {object|string} entry
 * @returns {object} board
 */
export function boardForEntry(manifest, source, entry) {
  const key = entryKey(source, entry);
  if (!key) throw escapeError(`unidentifiable ${source} board entry`);
  const board = boardForSourceKey(manifest, source, key);
  if (!board) throw escapeError(`unassigned board ${source}/${key}`);
  for (const raw of entryUrls(entry)) {
    const host = hostOf(raw);
    if (!host || !board.entryHosts.includes(host)) {
      throw escapeError(`board ${source}/${key} entry points at an unassigned host`);
    }
  }
  return board;
}

/**
 * Resolve the manifest board for a job URL (detail-page enrichment).
 *
 * @param {object} manifest
 * @param {string} source
 * @param {string} url
 * @returns {object} board
 */
export function boardForJobUrl(manifest, source, url) {
  const host = hostOf(url);
  if (!host) throw escapeError(`unidentifiable ${source} job URL`);
  const board = manifest.boards.find(
    (candidate) => candidate.source === source && candidate.requestHosts.includes(host),
  );
  if (!board) throw escapeError(`unassigned job host ${host}`);
  return board;
}

/** True when `url` is a public company-directory document. */
export function isDirectoryUrl(url) {
  return DIRECTORY_PATTERNS.some((pattern) => pattern.test(String(url)));
}

function endpointMatches(url, endpoint) {
  try {
    return new URL(url).href === new URL(endpoint).href;
  } catch {
    return false;
  }
}

// A path prefix is a segment boundary, not a string prefix: an assigned
// Greenhouse board "acme" must not admit "/v1/boards/acmeevil/jobs".
function pathMatchesPrefix(pathname, prefix) {
  const path = pathname.toLowerCase();
  const p = prefix.toLowerCase();
  if (path === p) return true;
  return path.startsWith(p.endsWith("/") ? p : `${p}/`);
}

const ALLOWED_REDIRECT_MODES = new Set(["error", "manual"]);

/**
 * Reject automatic redirect following. The scanner's providers either want a
 * transport error on 3xx (`redirect: 'error'`) or want to inspect a 3xx
 * without following it (`redirect: 'manual'`, dead-board detection). The fetch
 * default is `follow`, so an omitted mode is refused too.
 *
 * @param {unknown} redirect
 */
export function assertRedirectMode(redirect) {
  if (!ALLOWED_REDIRECT_MODES.has(redirect)) {
    throw escapeError(`fetch redirect mode ${JSON.stringify(redirect)} refused; use error or manual`);
  }
}

/**
 * The transport-level gate: the request URL must be an assigned endpoint and
 * redirects must never be followed automatically. Callers pass the effective
 * redirect mode (init.redirect, or a Request's own redirect).
 *
 * @param {object} manifest
 * @param {string} url
 * @param {{redirect?: string}} [init]
 * @param {{board?: object|null}} [context]
 * @returns {{host:string,boardKey:string|null}}
 */
export function assertFetchAllowed(manifest, url, init = {}, context = {}) {
  const result = assertRequestAllowed(manifest, url, context);
  assertRedirectMode(init && typeof init === "object" ? init.redirect : undefined);
  return result;
}

/**
 * The last gate before outbound: refuse a URL that is not an assigned board
 * endpoint. The optional board is the async-context board established by the
 * provider wrapper. With no board, only the manifest's explicit global
 * endpoints (the one assigned Workable feed) are allowed.
 *
 * @param {object} manifest
 * @param {string} url
 * @param {{board?: object|null}} [context]
 * @returns {{host:string,boardKey:string|null}}
 */
export function assertRequestAllowed(manifest, url, { board = null } = {}) {
  if (typeof url !== "string" || url === "") {
    throw escapeError("request without a URL");
  }
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    throw escapeError(`unparseable request URL ${JSON.stringify(url)}`);
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw escapeError(`unsupported request protocol ${parsed.protocol}`);
  }
  const host = parsed.hostname.toLowerCase();

  const globalAllowed = manifest.globalEndpoints.some((endpoint) => endpointMatches(url, endpoint));
  if (isDirectoryUrl(url) && !globalAllowed) throw directoryError(url);

  if (board) {
    // Re-resolve the board from the manifest so a mutated in-process object
    // cannot widen the allowlist.
    const canonical = boardForSourceKey(manifest, board.source, board.key);
    if (!canonical) {
      throw escapeError(`unassigned board ${board.source}/${board.key}`);
    }
    if (!canonical.requestHosts.includes(host)) {
      throw escapeError(`unassigned host ${host} for ${canonical.source}/${canonical.key}`);
    }
    const pathname = parsed.pathname.toLowerCase();
    if (canonical.prefixes.length > 0
      && !canonical.prefixes.some((prefix) => pathMatchesPrefix(pathname, prefix))) {
      throw escapeError(`unassigned endpoint ${pathname} for ${canonical.source}/${canonical.key}`);
    }
    return { host, boardKey: canonical.key };
  }

  if (globalAllowed) return { host, boardKey: null };
  throw escapeError(`request outside an assigned board: ${host}${parsed.pathname}`);
}
