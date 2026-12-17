#!/usr/bin/env node
/**
 * merge-sources.mjs — pure board/URL resolution over discovery evidence.
 *
 * Input is the canonical Evidence stream produced by discovery:
 *   { company, kind, value, url?, confidence, ats? }
 *   kind jobseek|recognized|probe          -> board evidence (ats required)
 *   kind freehire|domain|careers           -> URL/domain evidence only
 *
 * Resolution rules (deterministic, offline):
 *   - Employers join by the identity-normalized company key (NFKC, lowercase,
 *     punctuation-to-space, collapsed whitespace). No fuzzy company merge: two
 *     distinct universe names that collapse to one key are held unresolved.
 *   - Workday keys are normalized to `tenant|wdN|site` before grouping, so a
 *     recognized host/site, a probed triple and a jobseek triple are one board.
 *   - For the same (ats, board_key), precedence is jobseek > recognized >
 *     probe. A URL fallback never rewrites who supplied the board.
 *   - Multiple distinct verified boards are retained; an unsupported jobseek
 *     ATS does not displace a verified native/extra board, and recognized
 *     extra boards are kept for the extra-collection lane.
 *   - careers_url and url_source are tracked separately from board_source so
 *     a freehire/domain fallback cannot relabel board provenance.
 *
 * Public API:
 *   resolveBoards(universe, evidence) -> { boards, unresolved }
 *   writeResolved(result, { boardsPath, unresolvedPath })
 *   parseJobseekBoard(type, url, configRaw) -> {ats,key,...}|null
 *   jobseekEvidence(companies, boards, universe?) -> Evidence[]
 *   readJobseekEvidence({companiesPath, boardsPath, universe?}) -> Evidence[]
 *
 * Importing this module performs no I/O. The CLI keeps the legacy `--out`
 * invocation and is only for offline table generation.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..", "..");

/** Native sources the stock scanner can walk (assignment owns host policy). */
export const NATIVE_ATS = Object.freeze([
  "greenhouse", "lever", "ashby", "workday", "icims", "workable",
  "bamboohr", "join", "paylocity",
]);
const NATIVE = new Set(NATIVE_ATS);

const BOARD_PRECEDENCE = new Map([["jobseek", 3], ["recognized", 2], ["probe", 1]]);
const URL_PRECEDENCE = new Map([["careers", 3], ["freehire", 2], ["domain", 1]]);
const CONFIDENCE_RANK = new Map([["high", 3], ["medium", 2], ["low", 1]]);
const NON_BOARD_ATS = new Set(["", "custom", "unknown", "none"]);

const SLUG_RE = /^[A-Za-z0-9._-]+$/;
const PAYLOCITY_GUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const PAYLOCITY_PATH_RE = /\/recruiting\/jobs\/all\/([^/?#]+)/i;
const WORKDAY_TRIPLE_RE = /^([a-z0-9-]+)\|(wd\d+)\|(.+)$/i;
const WORKDAY_JOBS_HOST_RE = /^([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com$/i;
const WORKDAY_SITE_HOST_RE = /^(wd\d+)\.myworkdaysite\.com$/i;
// A Workday locale is hyphenated (`en-US`); bare two-letter board sites such
// as UR and WB are legitimate and must not be mistaken for locales.
const LOCALE_RE = /^[a-z]{2}-[a-z]{2,4}$/i;

const BOARDS_HEADER = ["company", "ats", "board_key", "careers_url",
  "board_source", "url_source", "confidence"];
const UNRESOLVED_HEADER = ["company", "reason", "careers_url"];

/* ------------------------------------------------------------------ */
/* Identity, URL and board-key normalization                           */
/* ------------------------------------------------------------------ */

function utf8(a, b) {
  return Buffer.compare(Buffer.from(String(a ?? "")), Buffer.from(String(b ?? "")));
}

/** Preserves punctuation; used only to tell distinct universe names apart. */
function nameForm(name) {
  return String(name ?? "").normalize("NFKC").toLowerCase().replace(/\s+/g, " ").trim();
}

/** Canonical employer join key from the identity decisions. */
export function employerKey(name) {
  return String(name ?? "")
    .normalize("NFKC")
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim()
    .replace(/\s+/g, " ");
}

function httpUrl(value) {
  if (typeof value !== "string" || value.length === 0) return "";
  const candidate = /^[a-z][a-z0-9+.-]*:\/\//i.test(value) ? value : `https://${value}`;
  try {
    const url = new URL(candidate);
    return url.protocol === "http:" || url.protocol === "https:" ? url.href : "";
  } catch {
    return "";
  }
}

function workdaySite(segments) {
  if (segments[0] && LOCALE_RE.test(segments[0]) && segments[1]) return segments[1];
  return segments[0] || "";
}

/** Recover a Workday triple from a host/site, never from a locale alone. */
function workdayFromUrl(input) {
  if (typeof input !== "string" || input.length === 0) return "";
  let url;
  try {
    url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(input) ? input : `https://${input}`);
  } catch {
    return "";
  }
  const host = url.hostname.toLowerCase();
  const segments = url.pathname.split("/").filter(Boolean);
  let match = host.match(WORKDAY_JOBS_HOST_RE);
  if (match) {
    const site = workdaySite(segments);
    if (site && !LOCALE_RE.test(site)) return `${match[1]}|${match[2]}|${site}`;
  }
  match = host.match(WORKDAY_SITE_HOST_RE);
  if (match && segments[0]?.toLowerCase() === "recruiting" && segments[1] && segments[2]) {
    return `${segments[1]}|${match[1]}|${segments[2]}`;
  }
  return "";
}

/**
 * Normalize a board value to the key shape the native scanner expects.
 * Workday accepts a host/site (as the recognizer emits) or an existing triple;
 * `url` is the evidence URL, used only to recover a real site when the value
 * carries a locale-only triple (e.g. `tenant|wd1|en-US`). Paylocity accepts a
 * GUID directly or a public board URL.
 */
export function normalizeBoardKey(ats, value, url = null) {
  if (typeof value !== "string" || value.length === 0) return value;
  const trimmed = value.trim();

  if (ats === "workday") {
    const triple = trimmed.match(WORKDAY_TRIPLE_RE);
    if (triple) {
      const normalized = `${triple[1].toLowerCase()}|${triple[2].toLowerCase()}|${triple[3]}`;
      if (!LOCALE_RE.test(triple[3])) return normalized;
      // A locale is not a site. Recover the actual site from the evidence URL
      // if it names one; otherwise reject rather than hand back a fake triple.
      return workdayFromUrl(url) || "";
    }
    const fromValue = workdayFromUrl(trimmed);
    if (fromValue) return fromValue;
    const fromUrl = workdayFromUrl(url);
    if (fromUrl) return fromUrl;
    return value;
  }

  if (ats === "paylocity") {
    if (PAYLOCITY_GUID_RE.test(trimmed)) return trimmed;
    const match = trimmed.match(PAYLOCITY_PATH_RE);
    if (match) return match[1];
    const fromUrl = typeof url === "string" ? url.match(PAYLOCITY_PATH_RE) : null;
    return fromUrl ? fromUrl[1] : value;
  }

  return value;
}

/** A board key must be usable by the native scanner. */
export function validBoardKey(ats, key) {
  if (typeof key !== "string" || key.length === 0 || key.length > 256) return false;
  if (key !== key.trim()) return false;
  if (/[\u0000-\u001f\u007f\s]/.test(key)) return false;
  if (ats === "workday") {
    const match = key.match(/^([^|]+)\|(wd\d+)\|([^|]+)$/i);
    if (!match || LOCALE_RE.test(match[3])) return false;
  }
  if (ats === "paylocity" && !PAYLOCITY_GUID_RE.test(key)) return false;
  return true;
}

function confidence(value) {
  return CONFIDENCE_RANK.has(value) ? value : "low";
}

/* ------------------------------------------------------------------ */
/* Jobseek sources (pure adapter; owned here, not by discovery)        */
/* ------------------------------------------------------------------ */

function configObject(configRaw) {
  if (configRaw && typeof configRaw === "object" && !Array.isArray(configRaw)) return configRaw;
  if (typeof configRaw !== "string" || configRaw.trim() === "") return {};
  try {
    const parsed = JSON.parse(configRaw);
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function configToken(configRaw) {
  const cfg = configObject(configRaw);
  const token = cfg.token ?? cfg.slug ?? cfg.board ?? cfg.board_key;
  return typeof token === "string" && token.length > 0 ? token : "";
}

/**
 * Pure conversion of one jobseek board row to a board identity. Mirrors the
 * scanner's row shape: Workday is a triple, Paylocity is a GUID, and ATSs the
 * scanner cannot walk return `{unsupported:true}` so they never displace one.
 */
export function parseJobseekBoard(type, url, configRaw) {
  let parsedUrl;
  try {
    parsedUrl = new URL(url);
  } catch {
    return null;
  }
  const ats = String(type ?? "").toLowerCase();
  const host = parsedUrl.hostname.toLowerCase();
  const segments = parsedUrl.pathname.split("/").filter(Boolean);
  const token = configToken(configRaw);

  switch (ats) {
    case "greenhouse": {
      const key = token || segments[segments.length - 1];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "lever": {
      const key = token || segments[segments.length - 1];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "ashby": {
      const key = token || segments[0];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "icims": {
      if (token) return { ats, key: token };
      const match = host.match(/^(careers-)?([a-z0-9-]+)\.icims\.com$/);
      if (!match) return null;
      const key = match[1] ? `careers-${match[2]}` : match[2];
      return SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "bamboohr": {
      const match = host.match(/^([a-z0-9-]+)\.bamboohr\.com$/);
      const key = token || match?.[1];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "join": {
      const key = token || segments[segments.length - 1];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    case "workday": {
      // monitor_config can carry the board slug (e.g. "External"); use it only
      // when it normalizes to a full triple, otherwise derive from board_url.
      const key = normalizeBoardKey("workday", token || url, url);
      return validBoardKey("workday", key) ? { ats, key, url } : null;
    }
    case "paylocity": {
      const key = normalizeBoardKey("paylocity", token || url, url);
      return PAYLOCITY_GUID_RE.test(key) ? { ats, key } : null;
    }
    case "workable": {
      const match = host.match(/^([a-z0-9-]+)\.workable\.com$/);
      const key = token || match?.[1] || segments[0];
      return key && SLUG_RE.test(key) ? { ats, key } : null;
    }
    default:
      // The scanner has no walker (oracle_hcm, smartrecruiters, eightfold,
      // phenom, dom, rss, …). Keep the URL for the unresolved table only.
      return { ats, key: "", unsupported: true, url };
  }
}

/** Join jobseek companies.csv and boards.csv rows into canonical Evidence. */
const LEGAL_NAME_FIELDS = ["legal_name", "legalName", "legalname"];

const LEGAL_SUFFIX_RE =
  /(?:^|\s)(?:inc|incorporated|corp|corporation|llc|l\s+l\s+c|ltd|limited|plc|company|co)$/i;

function extrasObject(row) {
  const raw = row?.extras;
  if (raw && typeof raw === "object" && !Array.isArray(raw)) return raw;
  if (typeof raw !== "string" || raw.trim() === "") return null;
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function legalNameOf(row) {
  for (const field of LEGAL_NAME_FIELDS) {
    const value = row?.[field];
    if (typeof value === "string" && value.trim()) return value.trim();
  }
  // The legacy jobseek CSV carries the verified legal name inside its JSON
  // `extras` cell. The base evidence uses camelCase `legalName`; keep the
  // snake_case alias accepted earlier as well.
  const extras = extrasObject(row);
  for (const field of LEGAL_NAME_FIELDS) {
    const value = extras?.[field];
    if (typeof value === "string" && value.trim()) return value.trim();
  }
  return "";
}

/**
 * Suffix-stripped key used only for a legal-name candidate. Direct company
 * names never use this, so exact name matching and collisions stay intact.
 */
function legalAliasKey(name) {
  let key = employerKey(name);
  let previous;
  do {
    previous = key;
    key = key.replace(LEGAL_SUFFIX_RE, "").trim();
  } while (key && key !== previous);
  return key;
}

function addIndex(map, key, name) {
  if (!key) return;
  if (!map.has(key)) map.set(key, new Set());
  map.get(key).add(name);
}

function universeIndex(universe) {
  const exact = new Map();
  const alias = new Map();
  for (const row of Array.isArray(universe) ? universe : []) {
    const name = typeof row === "string" ? row : row?.company;
    if (typeof name !== "string" || !name) continue;
    addIndex(exact, employerKey(name), name);
    addIndex(alias, legalAliasKey(name), name);
  }
  return { exact, alias };
}

function onlyName(names) {
  return names?.size === 1 ? [...names][0] : "";
}

/**
 * Resolve a verified legal-name candidate: exact normalized legal match first,
 * then the suffix-stripped alias only when it names one universe company.
 */
function legalTarget(raw, exact, alias) {
  if (!raw) return "";
  const exactLegal = onlyName(exact.get(employerKey(raw)));
  if (exactLegal) return exactLegal;
  return onlyName(alias.get(legalAliasKey(raw)));
}

/**
 * Join jobseek companies.csv and boards.csv rows into canonical Evidence.
 * With a universe, a company row maps to the universe through exact normalized
 * name first, then through the verified CSV legal name (`extras.legalName`,
 * with `legal_name` retained) only when it is unique. That joins known aliases
 * (Cisco vs Cisco Systems) without any fuzzy match; conflicting or ambiguous
 * candidates are left to the resolver's holds.
 */
export function jobseekEvidence(companies, boards, universe = null) {
  const { exact: names, alias: aliases } = universeIndex(universe);
  const targetBySlug = new Map();
  for (const company of Array.isArray(companies) ? companies : []) {
    const slug = company?.slug ?? company?.company_slug;
    const name = company?.name ?? company?.company;
    if (typeof slug !== "string" || !slug || typeof name !== "string" || !name) continue;
    if (targetBySlug.has(slug)) continue;

    let target = name;
    if (names.size > 0) {
      const exact = names.get(employerKey(name));
      const exactName = onlyName(exact);
      if (exactName) {
        target = exactName; // exact name always wins when it is unambiguous
      } else if (!exact) {
        const legalName = legalTarget(legalNameOf(company), names, aliases);
        if (legalName) target = legalName;
      }
    }
    targetBySlug.set(slug, target);
  }

  const out = [];
  for (const board of Array.isArray(boards) ? boards : []) {
    let companyName = targetBySlug.get(String(board?.company_slug ?? ""));
    const boardUrl = board?.board_url ?? board?.url ?? "";
    if (!companyName || !boardUrl) continue;
    if (names.size > 0 && !names.has(employerKey(companyName))) {
      // A board row may carry the verified legal candidate when the company
      // row did not; still require a unique exact or suffix-stripped match.
      const legalName = legalTarget(legalNameOf(board), names, aliases);
      if (legalName) companyName = legalName;
    }
    const parsed = parseJobseekBoard(board?.monitor_type, boardUrl, board?.monitor_config);
    if (!parsed) continue;
    out.push({
      company: companyName,
      kind: "jobseek",
      value: parsed.key || boardUrl,
      url: boardUrl,
      confidence: "high",
      ats: parsed.ats,
    });
  }
  return out;
}

/** Read the two jobseek CSVs and return the same Evidence shape. */
export function readJobseekEvidence({ companiesPath, boardsPath, universe = null }) {
  return jobseekEvidence(
    readCsv(companiesPath, { required: true }),
    readCsv(boardsPath, { required: true }),
    universe,
  );
}

/* ------------------------------------------------------------------ */
/* Evidence selection                                                  */
/* ------------------------------------------------------------------ */

function evidenceKind(ev) {
  return BOARD_PRECEDENCE.has(ev?.kind) || URL_PRECEDENCE.has(ev?.kind)
    ? ev.kind
    : null;
}

function collect(evidence) {
  const boardCandidates = new Map(); // employer key -> candidate[]
  const urls = new Map(); // employer key -> {kind,url,confidence,rank}[]
  const unsupported = new Map(); // employer key -> {url,kind,confidence}[]
  const invalid = new Set(); // employer keys with unusable board evidence

  for (const ev of Array.isArray(evidence) ? evidence : []) {
    const kind = evidenceKind(ev);
    const key = employerKey(ev?.company);
    if (!kind || !key) continue;

    if (BOARD_PRECEDENCE.has(kind)) {
      const ats = String(ev.ats ?? "").toLowerCase();
      const boardKey = normalizeBoardKey(ats, ev.value, ev.url);
      const supported =
        kind === "jobseek"
          ? NATIVE.has(ats)
          : !NON_BOARD_ATS.has(ats);
      if (!supported) {
        const url = httpUrl(ev.url);
        if (url) {
          if (!unsupported.has(key)) unsupported.set(key, []);
          unsupported.get(key).push({ url, kind, confidence: confidence(ev.confidence) });
        }
        continue;
      }
      if (!validBoardKey(ats, boardKey)) {
        invalid.add(key);
        continue;
      }
      if (!boardCandidates.has(key)) boardCandidates.set(key, []);
      boardCandidates.get(key).push({
        ats,
        board_key: boardKey,
        source: kind,
        precedence: BOARD_PRECEDENCE.get(kind),
        confidence: confidence(ev.confidence),
        url: httpUrl(ev.url),
      });
      continue;
    }

    const raw =
      kind === "domain" && typeof ev.value === "string" && !/:\/\//.test(ev.value)
        ? `https://${ev.value}`
        : ev.url || ev.value;
    const url = httpUrl(raw);
    if (!url) continue;
    if (!urls.has(key)) urls.set(key, []);
    urls.get(key).push({
      kind,
      url,
      rank: URL_PRECEDENCE.get(kind),
      confidence: confidence(ev.confidence),
    });
  }
  return { boardCandidates, urls, unsupported, invalid };
}

/** Legacy employer-URL order: careers > freehire website > domain. */
function bestUrl(list) {
  if (!list?.length) return null;
  return [...list].sort(
    (a, b) =>
      b.rank - a.rank ||
      CONFIDENCE_RANK.get(b.confidence) - CONFIDENCE_RANK.get(a.confidence) ||
      utf8(a.url, b.url),
  )[0];
}

/** Deterministic choice among unsupported jobseek board URLs. */
function bestUnsupported(list) {
  if (!list?.length) return null;
  return [...list].sort(
    (a, b) =>
      CONFIDENCE_RANK.get(b.confidence) - CONFIDENCE_RANK.get(a.confidence) ||
      utf8(a.url, b.url) ||
      utf8(a.kind, b.kind),
  )[0];
}

/** One candidate per (ats, board_key), highest precedence then confidence. */
function selectBoards(candidates) {
  const byId = new Map();
  for (const candidate of candidates) {
    const id = `${candidate.ats}\u0000${candidate.board_key}`;
    if (!byId.has(id)) byId.set(id, []);
    byId.get(id).push(candidate);
  }
  const selected = [];
  for (const [id, group] of [...byId.entries()].sort(([a], [b]) => utf8(a, b))) {
    const ordered = [...group].sort(
      (a, b) =>
        b.precedence - a.precedence ||
        CONFIDENCE_RANK.get(b.confidence) - CONFIDENCE_RANK.get(a.confidence) ||
        utf8(a.ats, b.ats) ||
        utf8(a.board_key, b.board_key) ||
        utf8(a.url, b.url),
    );
    const winner = ordered[0];
    // A board may be named by several sources; borrow a direct board URL from
    // a lower-precedence source without moving board_source.
    const withUrl = ordered.find((c) => c.url);
    selected.push({
      id,
      ats: winner.ats,
      board_key: winner.board_key,
      board_source: winner.source,
      confidence: winner.confidence,
      careers_url: withUrl?.url ?? "",
      url_source: withUrl ? withUrl.source : "",
    });
  }
  return selected;
}

/* ------------------------------------------------------------------ */
/* Resolution                                                          */
/* ------------------------------------------------------------------ */

/**
 * Pure evidence join. Retains every distinct verified board per employer and
 * returns an unresolved row for every universe company that cannot be joined.
 * @param {Array<object|string>} universe
 * @param {Array<object>} evidence
 * @returns {{boards: object[], unresolved: object[]}}
 */
export function resolveBoards(universe, evidence) {
  const groups = new Map(); // employer key -> {forms:Map, names:Map}
  for (const row of Array.isArray(universe) ? universe : []) {
    const name = typeof row === "string" ? row : row?.company;
    if (typeof name !== "string" || name.length === 0) continue;
    const key = employerKey(name);
    if (!key) continue;
    if (!groups.has(key)) groups.set(key, { forms: new Map(), names: new Map() });
    const group = groups.get(key);
    group.forms.set(nameForm(name), name);
    group.names.set(name, name);
  }

  const { boardCandidates, urls, unsupported, invalid } = collect(evidence);
  const boards = [];
  const unresolved = [];

  for (const [key, group] of [...groups.entries()].sort(([a], [b]) => utf8(a, b))) {
    const names = [...group.names.values()].sort(utf8);
    const ambiguous = group.forms.size > 1;
    const employerUrl = bestUrl(urls.get(key));
    const unsupportedUrl = bestUnsupported(unsupported.get(key));
    const fallback = employerUrl?.url || unsupportedUrl?.url || "";

    if (ambiguous) {
      // Two distinct employer names collapse to one key. Merging them would be
      // a fuzzy merge, so hold every name rather than guess an owner.
      for (const company of names) {
        unresolved.push({ company, reason: "AMBIGUOUS_EMPLOYER", careers_url: fallback });
      }
      continue;
    }

    const chosen = selectBoards(boardCandidates.get(key) ?? []);
    if (chosen.length === 0) {
      const reason = invalid.has(key)
        ? "INVALID_BOARD"
        : unsupported.has(key)
          ? "UNSUPPORTED_ATS"
          : "NO_BOARD";
      unresolved.push({ company: names[0], reason, careers_url: fallback });
      continue;
    }

    for (const board of chosen) {
      let careersUrl = board.careers_url;
      let urlSource = board.url_source;
      if (!careersUrl && employerUrl) {
        // A resolved board takes only a relevant employer URL (careers >
        // freehire website > domain). An unsupported jobseek board URL belongs
        // to a different board and is never borrowed here.
        careersUrl = employerUrl.url;
        urlSource = employerUrl.kind;
      }
      boards.push({
        company: names[0],
        ats: board.ats,
        board_key: board.board_key,
        careers_url: careersUrl,
        board_source: board.board_source,
        url_source: urlSource,
        confidence: board.confidence,
      });
    }
  }

  boards.sort(
    (a, b) =>
      utf8(a.company, b.company) ||
      utf8(a.ats, b.ats) ||
      utf8(a.board_key, b.board_key),
  );
  unresolved.sort((a, b) => utf8(a.company, b.company) || utf8(a.reason, b.reason));
  return { boards, unresolved };
}

/* ------------------------------------------------------------------ */
/* Table output (integration input)                                    */
/* ------------------------------------------------------------------ */

function tsvCell(value) {
  return String(value ?? "").replace(/[\t\r\n]+/g, " ").trim();
}

function writeTsv(file, header, rows) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const lines = rows.map((row) => header.map((column) => tsvCell(row[column])).join("\t"));
  fs.writeFileSync(file, `${[header.join("\t"), ...lines].join("\n")}\n`, "utf8");
}

function canonicalPath(file) {
  const absolute = path.resolve(file);
  try {
    return fs.realpathSync(absolute);
  } catch {
    // Not created yet: canonicalize the existing parent (handles symlinked
    // output directories) and keep the requested basename.
    try {
      return path.join(fs.realpathSync(path.dirname(absolute)), path.basename(absolute));
    } catch {
      return absolute;
    }
  }
}

/** Two existing paths are the same output if they share a device and inode. */
function sameExistingFile(a, b) {
  try {
    const left = fs.statSync(a, { bigint: true });
    const right = fs.statSync(b, { bigint: true });
    return left.dev === right.dev && left.ino === right.ino;
  } catch {
    return false;
  }
}

function assertDistinctOutputs(boardsPath, unresolvedPath) {
  const sharedPath = canonicalPath(boardsPath) === canonicalPath(unresolvedPath);
  const hardlinked = !sharedPath && sameExistingFile(boardsPath, unresolvedPath);
  if (sharedPath || hardlinked) {
    throw new Error(
      `refusing to write boards and unresolved to the same canonical path or hardlinked file: ${boardsPath}`,
    );
  }
}

/** Write the prescribed boards.tsv / unresolved.tsv integration tables. */
export function writeResolved(result, { boardsPath, unresolvedPath }) {
  if (!boardsPath || !unresolvedPath) {
    throw new TypeError("writeResolved needs boardsPath and unresolvedPath");
  }
  assertDistinctOutputs(boardsPath, unresolvedPath);
  writeTsv(boardsPath, BOARDS_HEADER, result.boards);
  writeTsv(unresolvedPath, UNRESOLVED_HEADER, result.unresolved);
  return { boards: result.boards.length, unresolved: result.unresolved.length };
}

/* ------------------------------------------------------------------ */
/* Offline CLI (legacy --out compatible)                               */
/* ------------------------------------------------------------------ */

function readTsv(file, { required = false } = {}) {
  if (!fs.existsSync(file)) {
    if (required) throw new Error(`missing input: ${file}`);
    return [];
  }
  const lines = fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n").split("\n").filter(Boolean);
  if (lines.length === 0) return [];
  const header = lines.shift().split("\t").map((h) => h.trim().toLowerCase());
  return lines.map((line) => {
    const cells = line.split("\t");
    const row = {};
    header.forEach((h, i) => { row[h] = cells[i] ?? ""; });
    return row;
  });
}

function readCsv(file, { required = false } = {}) {
  if (!fs.existsSync(file)) {
    if (required) throw new Error(`missing input: ${file}`);
    return [];
  }
  const text = fs.readFileSync(file, "utf8");
  const rows = [];
  let row = [];
  let cell = "";
  let quoted = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (quoted) {
      if (ch === '"' && text[i + 1] === '"') { cell += '"'; i++; }
      else if (ch === '"') quoted = false;
      else cell += ch;
    } else if (ch === '"') quoted = true;
    else if (ch === ",") { row.push(cell); cell = ""; }
    else if (ch === "\n") { row.push(cell); rows.push(row); row = []; cell = ""; }
    else if (ch !== "\r") cell += ch;
  }
  if (cell || row.length) { row.push(cell); rows.push(row); }
  if (rows.length === 0) return [];
  const header = rows.shift().map((h) => h.trim().toLowerCase());
  return rows.filter((r) => r.length === header.length).map((r) => {
    const out = {};
    header.forEach((h, i) => { out[h] = r[i]; });
    return out;
  });
}

function readJsonl(file, { required = false } = {}) {
  if (!fs.existsSync(file)) {
    if (required) throw new Error(`missing input: ${file}`);
    return [];
  }
  return fs.readFileSync(file, "utf8").split("\n").filter((line) => line.trim()).map((line, i) => {
    try {
      return JSON.parse(line);
    } catch {
      throw new Error(`invalid JSON on line ${i + 1} of ${file}`);
    }
  });
}

function readRecognized(file) {
  if (!fs.existsSync(file)) return [];
  const lines = fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n").split("\n").filter(Boolean);
  const out = [];
  for (const line of lines) {
    const cells = line.split("\t");
    if (cells[0]?.trim().toLowerCase() === "company") continue;
    const [company, source, board, canonical, ok] = cells.map((c) => (c ?? "").trim());
    if (!company || !source || !board || ok !== "1") continue;
    out.push({
      company,
      kind: "recognized",
      value: normalizeBoardKey(source.toLowerCase(), board, canonical || null),
      url: canonical || null,
      confidence: "high",
      ats: source.toLowerCase(),
    });
  }
  return out;
}

/** Build Evidence from the legacy four-source layout (no live request). */
function legacyEvidence(opts, universe) {
  const out = [
    ...jobseekEvidence(readCsv(opts.jobseekCompanies), readCsv(opts.jobseekBoards), universe),
    ...readRecognized(opts.recognized),
  ];
  for (const row of readJsonl(opts.freehire)) {
    const website = row?.website || row?.url;
    if (!row?.company || !website) continue;
    out.push({
      company: row.company,
      kind: "freehire",
      value: website,
      url: website,
      confidence: row.match === "exact" ? "medium" : "low",
      ats: null,
    });
  }
  for (const row of readTsv(opts.domains)) {
    if (!row.company || !row.domain) continue;
    out.push({
      company: row.company,
      kind: "domain",
      value: row.domain,
      url: `https://${String(row.domain).replace(/^https?:\/\//, "")}`,
      confidence: row.confidence || "medium",
      ats: null,
    });
  }
  for (const row of readJsonl(opts.cache)) {
    if (!["full-1836", "sourced-domains"].includes(row?.run_label)) continue;
    const url = row.final_url || row.url;
    if (row.ats && row.board_key && !["custom", "unknown"].includes(row.ats)) {
      out.push({
        company: row.company,
        kind: "probe",
        value: normalizeBoardKey(String(row.ats).toLowerCase(), row.board_key, url || null),
        url: url || null,
        confidence: row.confidence || "medium",
        ats: String(row.ats).toLowerCase(),
      });
    } else if (url) {
      out.push({
        company: row.company,
        kind: "careers",
        value: url,
        url,
        confidence: row.confidence || "low",
        ats: null,
      });
    }
  }
  return out;
}

function main(argv) {
  const opts = {
    universe: path.join(ROOT, "coverage/universe.tsv"),
    evidence: null,
    jobseekCompanies: path.join(ROOT, "coverage/sources/jobseek-companies.csv"),
    jobseekBoards: path.join(ROOT, "coverage/sources/jobseek-boards.csv"),
    recognized: path.join(ROOT, "coverage/discovery/recognized.tsv"),
    freehire: path.join(ROOT, "coverage/discovery/freehire.jsonl"),
    domains: path.join(ROOT, "coverage/discovery/domains.tsv"),
    cache: path.join(ROOT, "coverage/discovery/cache.jsonl"),
    boards: path.join(ROOT, "coverage/discovery/boards.tsv"),
    unresolved: path.join(ROOT, "coverage/discovery/unresolved.tsv"),
  };
  const flags = new Set();
  const paths = new Map([
    ["universe", "universe"],
    ["evidence", "evidence"],
    ["boards", "boards"],
    ["out", "boards"],
    ["unresolved", "unresolved"],
    ["jobseek-companies", "jobseekCompanies"],
    ["jobseek-boards", "jobseekBoards"],
    ["recognized", "recognized"],
    ["freehire", "freehire"],
    ["domains", "domains"],
    ["cache", "cache"],
  ]);
  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--help") {
      process.stdout.write(
        "usage: node merge-sources.mjs [--universe tsv] [--evidence jsonl] " +
        "[--out boards.tsv] [--unresolved tsv]\n" +
        "       (legacy sources: --jobseek-companies csv --jobseek-boards csv " +
        "--recognized tsv --freehire jsonl --domains tsv --cache jsonl)\n",
      );
      return;
    }
    const flag = arg.replace(/^--/, "");
    const target = paths.get(flag);
    if (!target) throw new Error(`unknown option: ${arg}`);
    const value = argv[++i];
    if (!value) throw new Error(`missing value for ${arg}`);
    opts[target] = path.resolve(value);
    flags.add(target);
  }

  const universeRows = readTsv(opts.universe, { required: true });
  if (universeRows.length === 0) throw new Error(`no universe rows in ${opts.universe}`);

  if (flags.has("boards") && !flags.has("unresolved")) {
    // Legacy --out wrote only the boards table beside the requested path.
    opts.unresolved = path.join(path.dirname(opts.boards), "unresolved.tsv");
  }

  const evidence = flags.has("evidence")
    ? readJsonl(opts.evidence, { required: true })
    : legacyEvidence(opts, universeRows);
  const result = resolveBoards(universeRows, evidence);
  writeResolved(result, { boardsPath: opts.boards, unresolvedPath: opts.unresolved });
  process.stdout.write(`${JSON.stringify({
    universe: universeRows.length,
    boards: result.boards.length,
    unresolved: result.unresolved.length,
  }, null, 1)}\n`);
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  try {
    main(process.argv);
  } catch (err) {
    console.error(err.message || err);
    process.exit(2);
  }
}
