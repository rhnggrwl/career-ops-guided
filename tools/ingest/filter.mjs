// Ingest eligibility gate (stage 5 of the ordered pipeline).
//
// Public API (offline, deterministic given its inputs, no I/O):
//   filterJob(job, policy) -> { action: 'keep'|'hold'|'reject', reason }
//
// The gate reuses the upstream scanner's own admission pieces rather than
// growing a second copy: title matching (including the full override
// machinery), the location/workplace policy, the description filter, the
// posting-age window, the board-level domain gate and the company/domain
// blacklist all come from career-ops. The one rule the upstream scans do not
// provide is positive US evidence, because their location filter is allowed to
// pass missing data. Here "no signal" is never an admission:
//
//   * trusted US display/structured evidence, or an explicit candidate
//     eligibility clause -> keep
//   * explicit non-US-only evidence -> reject
//   * no usable evidence -> hold (GEO_UNKNOWN)
//   * US plus a non-US place -> keep only when the portals policy permits
//     US+non-US, else hold
//   * a displayed US role with a contradictory foreign residency restriction
//     -> hold (GEO_CONFLICT), never a mixed pass
//
// Incidental country mentions ("our US office", "we serve Canadian customers")
// are not eligibility evidence; only a trusted location/structured field or an
// explicit candidate-eligibility clause is.
//
// A native projection is already the output of the upstream title/date/domain/
// content gates. Re-running those with a lossy projection would undo stock
// observations, so they are skipped for nativeKept; blacklist and explicit US
// evidence still apply. Gap queries are retrieval hints, not title
// qualifications: their titles are not re-gated, but blacklist, window,
// content (non-native) and geography still apply.
//
// The board-level domain gate belongs to the native reverse sweep only.
// Collection emits a source/cohort-bound `domainProof` (contracts.mjs) only
// for a source whose pinned scanner path proves every offer passed the gate.
// A native posting with a missing, stale or foreign proof holds as
// DOMAIN_UNKNOWN; the filter never re-derives admission from a lossy projected
// title. Extra-ATS boards are pre-selected relevant and gap hits are
// query-retrieved, so both lanes are domain-admitted by construction and keep
// only their individual filters.

import { verifyDomainProof } from "./contracts.mjs";
import { buildDomainFilter, buildTitleFilter } from "../../career-ops/title-keywords.mjs";
import {
  buildContentFilter,
  buildLocationFilter,
  buildPostingAgeFilter,
  buildTitleFilterOverrides,
  buildTitleFilterWithOverrides,
  findBlacklistEntry,
  matchedTitleKeywords,
  parseBlacklist,
} from "../../career-ops/scan.mjs";
import {
  countryName,
  countryNameFromIso,
  isAssignedCountryCode,
  namesPlaceOutsideHome,
} from "../../career-ops/providers/_country.mjs";
import { normalizeCompany } from "../../career-ops/tracker-utils.mjs";

const KEEP = "keep";
const HOLD = "hold";
const REJECT = "reject";
const ELIGIBLE = "ELIGIBLE";
const INELIGIBLE = "INELIGIBLE";
const GEO_UNKNOWN = "GEO_UNKNOWN";
const GEO_CONFLICT = "GEO_CONFLICT";
const DOMAIN_UNKNOWN = "DOMAIN_UNKNOWN";

const DEFAULT_PORTALS = Object.freeze({
  allowUsPlusNonUs: true,
  allowNonUsOnly: false,
  allowUnknownGeography: false,
});

const fold = (value) => typeof value === "string"
  ? value.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase()
    .replace(/[–—−]/g, "-").replace(/\s+/g, " ").trim()
  : "";

const escapeRe = (value) => value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const wordRe = (value) => new RegExp(`(?<![\\p{L}\\p{N}])${escapeRe(value)}(?![\\p{L}\\p{N}])`, "u");

// Positive US tokens. Bare "us" is safe in a trusted location/structured
// field; prose is read only through the explicit candidate-eligibility clause
// scanner below, never by scanning the whole body for country words.
const US_COUNTRY_RE = /(?<![\p{L}\p{N}])(?:united states(?: of america)?|usa|u\.s\.a?\.?|us)(?![\p{L}\p{N}])/u;

// Regions that cannot be a US-eligible label on their own. "North America",
// "Americas", "worldwide" and "global" are deliberately absent: they may
// include the US, so they are unknown, not foreign-only.
const NON_US_REGION_RE = /(?<![\p{L}\p{N}])(?:emea|apac|apj|europe|european union|eu|latam|latin america|south america|central america|caribbean|asia|asia pacific|asia-pacific|southeast asia|south asia|east asia|africa|middle east|oceania|anz)(?![\p{L}\p{N}])/u;

// A named foreign subdivision the upstream state expansion would otherwise
// mistake for a US state ("Baja California" -> California).
const NON_US_PLACE_HINT_RE = /(?<![\p{L}\p{N}])baja(?: california)?(?![\p{L}\p{N}])/u;

// US states that are also country names. Alone they are ambiguous: holding is
// safer than releasing a non-US role, and it avoids rejecting "Atlanta, GA"
// merely because "Georgia" is also a country.
const AMBIGUOUS_US_STATE_COUNTRY = new Set(["georgia"]);
const US_STATE_NAMES = [
  "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
  "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
  "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine",
  "maryland", "massachusetts", "michigan", "minnesota", "mississippi",
  "missouri", "montana", "nebraska", "nevada", "new hampshire", "new jersey",
  "new mexico", "new york", "north carolina", "north dakota", "ohio",
  "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina",
  "south dakota", "tennessee", "texas", "utah", "vermont", "virginia",
  "washington", "west virginia", "wisconsin", "wyoming",
];
const US_STATE_NAME_MATCHERS = US_STATE_NAMES.map(wordRe);
const US_STATE_ABBREVS = new Set([
  "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga", "hi", "id",
  "il", "in", "ia", "ks", "ky", "la", "me", "md", "ma", "mi", "mn", "ms",
  "mo", "mt", "ne", "nv", "nh", "nj", "nm", "ny", "nc", "nd", "oh", "ok",
  "or", "pa", "ri", "sc", "sd", "tn", "tx", "ut", "vt", "va", "wa", "wv",
  "wi", "wy",
]);

// Upstream's US-targeted location filter already knows US country aliases and
// only treats a two-letter state code as a state in a "City, ST" position (so
// "Remote, Belgium or France" is not Indiana/Oregon/Maine). Remote-title
// rescue is disabled: a remote title must never supply the US proof itself.
// US territories are US places, not foreign ones.
const US_TERRITORY_CODES = new Set(["AS", "GU", "MP", "PR", "UM", "VI"]);
const US_TERRITORY_NAMES = new Set(
  [...US_TERRITORY_CODES].map((code) => fold(countryName(code))).filter(Boolean),
);
const US_HOME_CODES = new Set(["US", ...US_TERRITORY_CODES]);
const US_LOCATION_GATE = buildLocationFilter({
  always_allow: [
    "united states", "usa", "u.s.", "u.s.a.", "puerto rico", "guam",
    "u.s. virgin islands", "american samoa", "northern mariana islands",
  ],
  allow: [
    "united states", "usa", "u.s.", "u.s.a.", "us", "puerto rico", "guam",
    "u.s. virgin islands", "american samoa", "northern mariana islands",
  ],
  remote_title_fallback: false,
  strict: true,
});
// A territory code only counts in the country slot, never as an ordinary word
// ("Remote as needed" is not American Samoa).
const US_TERRITORY_CODE_RE = /(?:,\s*|\(\s*)(?:pr|gu|vi|as|mp)(?=\)|\s*$)/u;

// Country names come from the same CLDR table the upstream policy uses.
const FOREIGN_COUNTRY_NAMES = new Set();
for (let a = 65; a <= 90; a++) {
  for (let b = 65; b <= 90; b++) {
    const code = String.fromCharCode(a) + String.fromCharCode(b);
    if (code === "US" || US_TERRITORY_CODES.has(code) || !isAssignedCountryCode(code)) continue;
    const name = countryName(code);
    if (name && name !== "Unknown Region") FOREIGN_COUNTRY_NAMES.add(fold(name));
  }
}
// Everyday spellings that CLDR's long names miss in job text.
for (const alias of [
  "uk", "u.k.", "great britain", "england", "scotland", "wales",
  "turkey", "czech republic", "ivory coast", "uae", "hong kong", "macau",
  "macao", "burma", "myanmar", "south korea", "north korea", "russia",
  "vietnam", "taiwan", "bolivia", "venezuela", "iran", "syria", "laos",
  "moldova", "tanzania", "cape verde", "swaziland", "macedonia",
]) FOREIGN_COUNTRY_NAMES.add(alias);
const FOREIGN_COUNTRY_MATCHERS = [...FOREIGN_COUNTRY_NAMES]
  .sort((a, b) => b.length - a.length)
  .map((name) => ({ name, re: wordRe(name) }));

function foreignCountries(text) {
  const found = new Set();
  if (!text) return found;
  for (const { name, re } of FOREIGN_COUNTRY_MATCHERS) {
    if (re.test(text)) found.add(name);
  }
  return found;
}

// A location often ends in an ISO code ("Toronto, ON, CA", "Bengaluru,
// Karnataka, IN"). A three-part place puts the country in the last slot; a
// two-part place only does so when that code is not a USPS state ("Paris, FR"
// vs "Austin, CA"). Territories are home, not foreign.
function trailingForeignCountries(text) {
  const found = new Set();
  if (!text) return found;
  for (const place of text.split(/[;·]/)) {
    const parts = place.split(",").map((part) => part.trim()).filter(Boolean);
    if (parts.length < 2) continue;
    const last = parts.at(-1);
    if (!/^[a-z]{2,3}$/.test(last)) continue;
    const name = fold(countryNameFromIso(last));
    if (!name || name === "united states" || US_TERRITORY_NAMES.has(name)) continue;
    if (parts.length === 2 && US_STATE_ABBREVS.has(last)) continue;
    found.add(name);
  }
  return found;
}

const namesUsState = (segment) => US_STATE_NAME_MATCHERS.some((re) => re.test(segment));

// ── Policy inputs ───────────────────────────────────────────────────

const titleCache = new WeakMap();
const locationCache = new WeakMap();
const contentCache = new WeakMap();
const domainCache = new WeakMap();

function cachedFilter(cache, config, build) {
  if (!config || typeof config !== "object") return build(config);
  if (!cache.has(config)) cache.set(config, build(config));
  return cache.get(config);
}

function titleFilterFor(config, overrides, explicit) {
  if (typeof explicit === "function") return explicit;
  if (!config && !overrides) return () => true;
  if (!overrides) return cachedFilter(titleCache, config, buildTitleFilter);
  const map = overrides instanceof Map ? overrides : buildTitleFilterOverrides(overrides);
  return buildTitleFilterWithOverrides(config, map);
}

function locationFilterFor(config, explicit) {
  if (typeof explicit === "function") return explicit;
  return cachedFilter(locationCache, config, buildLocationFilter);
}

function contentFilterFor(config, explicit) {
  if (typeof explicit === "function") return explicit;
  return cachedFilter(contentCache, config, buildContentFilter);
}

function domainFilterFor(config, explicit) {
  if (typeof explicit === "function") return explicit;
  if (explicit === null) return null;
  return cachedFilter(domainCache, config, buildDomainFilter);
}

function blacklistFor(value) {
  if (!value) return new Map();
  if (value instanceof Map) return value;
  if (typeof value === "string") return parseBlacklist(value);
  const entries = Array.isArray(value)
    ? value
    : Object.entries(value).map(([company, detail]) => (
      detail && typeof detail === "object" ? { company, ...detail } : { company, reason: String(detail ?? "") }
    ));
  const map = new Map();
  for (const item of entries) {
    if (typeof item === "string") {
      map.set(normalizeCompany(item), { company: item, since: "", scope: "company", reason: "" });
      continue;
    }
    if (!item || typeof item !== "object" || typeof item.company !== "string") continue;
    const scope = item.scope === "domain" ? "domain" : "company";
    const key = scope === "domain"
      ? `domain:${item.company.trim().toLowerCase().replace(/\.$/, "")}`
      : normalizeCompany(item.company);
    if (!key || map.has(key)) continue;
    map.set(key, {
      company: item.company,
      since: typeof item.since === "string" ? item.since : "",
      scope,
      reason: typeof item.reason === "string" ? item.reason : "",
    });
  }
  return map;
}

function pinnedCutoff(policy) {
  if (Number.isFinite(policy.now)) return policy.now;
  if (Number.isFinite(policy.cutoffEpochMs)) return policy.cutoffEpochMs;
  if (policy.now instanceof Date && Number.isFinite(policy.now.getTime())) return policy.now.getTime();
  const raw = policy.cutoff;
  if (typeof raw === "string" && raw.trim() !== "") {
    const parsed = Date.parse(raw);
    if (Number.isFinite(parsed)) return parsed;
  }
  if (raw instanceof Date && Number.isFinite(raw.getTime())) return raw.getTime();
  return null;
}

function parts(policy = {}) {
  const config = policy.config && typeof policy.config === "object" ? policy.config : policy;
  const portals = { ...DEFAULT_PORTALS, ...(policy.portals ?? config.portals ?? {}) };
  // The full scanner uses title_filter_full in place of title_filter; keep the
  // same selection here so a sweep config cannot silently get a narrower net.
  const titleConfig = policy.title_filter_full ?? config.title_filter_full
    ?? policy.title_filter ?? config.title_filter;
  const titleOverrides = policy.title_filter_overrides ?? config.title_filter_overrides;
  const domainConfig = policy.domain_filter ?? config.domain_filter;
  return {
    config,
    portals,
    titleConfig,
    titleOverrides,
    titleFilter: titleFilterFor(titleConfig, titleOverrides, policy.titleFilter),
    locationFilter: locationFilterFor(policy.location_filter ?? config.location_filter, policy.locationFilter),
    contentFilter: contentFilterFor(policy.content_filter ?? config.content_filter, policy.contentFilter),
    domainFilter: domainFilterFor(domainConfig, policy.domainFilter),
    policyHash: policy.policyHash ?? config.policyHash ?? null,
    blacklist: blacklistFor(policy.blacklist),
    maxPostingAgeDays: policy.maxPostingAgeDays ?? policy.max_posting_age_days
      ?? config.max_posting_age_days,
    now: pinnedCutoff(policy),
  };
}

const isGap = (job) => {
  const source = String(job.source ?? "").toLowerCase();
  return job.gap === true || source === "gap" || source === "freehire"
    || source.includes("gap") || source.includes("freehire");
};

// Map the Job.geo object to the offer shape the upstream location/workplace
// gate reads: `geographyEvidence` plus the relevant workplace and country
// fields. Keep the Job's own display fields authoritative when present.
function offerFor(job) {
  const geo = job.geo && typeof job.geo === "object" && !Array.isArray(job.geo) ? job.geo : null;
  if (!geo) return job;
  return {
    ...geo,
    ...job,
    location: job.location ?? geo.location ?? "",
    description: job.description ?? geo.description ?? null,
    geographyEvidence: geo,
  };
}

function postedEpoch(value) {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || value.trim() === "") return null;
  if (/^\d+$/.test(value.trim())) return Number(value.trim());
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

// Structured geography from the Job's `geo` object. Only authoritative country
// fields are used for country evidence; description text inside geo is read
// only through the explicit candidate-eligibility clause scanner below.
const COUNTRY_KEYS = [
  "country", "countries", "eligibleCountries", "allowedCountries",
  "remoteCountries", "hiringCountries", "countriesAllowed",
  "applicantLocationRequirements",
];
const GEO_TEXT_KEYS = ["location", "workplaceType", "workplace_type", "workArrangement", "isRemote"];
const GEO_DESCRIPTION_KEYS = ["description", "eligibilityText"];

function flattenStrings(value, out = []) {
  if (typeof value === "string") out.push(value);
  else if (Array.isArray(value)) value.forEach((item) => flattenStrings(item, out));
  else if (value && typeof value === "object") {
    for (const key of ["name", "country", "addressCountry"]) flattenStrings(value[key], out);
  }
  return out;
}

function expandCountryCodes(text) {
  return text.split(/[;|]+/).map((chunk) => chunk.split(",").map((raw) => {
    const token = raw.trim();
    if (!/^[A-Za-z]{2,3}$/.test(token)) return token;
    return countryNameFromIso(token) || token;
  }).join(", ")).join("; ");
}

function structuredGeography(job) {
  const geo = job.geo && typeof job.geo === "object" && !Array.isArray(job.geo) ? job.geo : null;
  if (!geo) return { countryText: "", locationText: "", descriptionText: "" };
  const countryParts = [];
  const locationParts = [];
  const descriptionParts = [];
  for (const key of COUNTRY_KEYS) {
    if (geo[key] === undefined) continue;
    countryParts.push(...flattenStrings(geo[key]));
  }
  for (const key of GEO_TEXT_KEYS) {
    if (geo[key] === undefined) continue;
    if (key === "location") locationParts.push(...flattenStrings(geo[key]));
  }
  for (const key of GEO_DESCRIPTION_KEYS) {
    if (geo[key] === undefined) continue;
    descriptionParts.push(...flattenStrings(geo[key]));
  }
  return {
    countryText: expandCountryCodes(countryParts.join("; ")),
    locationText: locationParts.join("; "),
    descriptionText: descriptionParts.join("\n"),
  };
}

// Only candidate-eligibility clauses can add geography from prose. A country
// word elsewhere ("our US office", "Canadian customers") is incidental and must
// not admit or reject a role.
const ELIGIBILITY_CUE_RE = /(?<![\p{L}\p{N}])(?:must (?:be |currently |be currently )?(?:based|located|residing|reside|live)|only (?:open )?(?:to|in)|restricted to|eligible to work in|authorized to work in|open (?:only )?to|candidates? (?:must|need to)|applicants? (?:must|need to)|must (?:have|possess|provide|maintain) (?:valid )?(?:us )?work authorization|work authorization (?:in|for) the (?:us|united states)|(?:u\.?s\.?|us|united states)[ -]?based (?:candidates|applicants|residents)|(?:u\.?s\.?|us|united states) (?:citizens?|residents?|work authorization)|remote (?:in|within|from) (?:the )?(?:us|united states)|eligible (?:countries|locations)|us[ -]?only)(?![\p{L}\p{N}])/u;
const DESCRIPTION_CLAUSE_SPLIT_RE = /[.!?;\n]+|\b(?:but|however|yet|although|while)\b/gu;

function clauseHasUs(clause) {
  return US_COUNTRY_RE.test(clause)
    || US_TERRITORY_CODE_RE.test(clause)
    || US_LOCATION_GATE(clause, "", "");
}

function clauseHasForeign(clause) {
  return foreignCountries(clause).size > 0
    || trailingForeignCountries(clause).size > 0
    || NON_US_REGION_RE.test(clause)
    || NON_US_PLACE_HINT_RE.test(clause)
    || namesPlaceOutsideHome(clause, US_HOME_CODES, namesUsState);
}

function descriptionGeography(description) {
  // Fold U.S./U.K. before clause splitting, or the internal periods would
  // break an explicit clause into fragments.
  const text = fold(description)
    .replace(/(?<![\p{L}\p{N}])u\.s\.a\.?(?![\p{L}\p{N}])/gu, "usa")
    .replace(/(?<![\p{L}\p{N}])u\.s\.(?![\p{L}\p{N}])/gu, "us")
    .replace(/(?<![\p{L}\p{N}])u\.k\.(?![\p{L}\p{N}])/gu, "uk");
  if (!text) return { us: false, foreign: false, foreignOnly: false, mixed: false };
  let us = false;
  let foreignOnly = false;
  let mixed = false;
  for (const clause of text.split(DESCRIPTION_CLAUSE_SPLIT_RE)) {
    if (!ELIGIBILITY_CUE_RE.test(clause)) continue;
    const hasUs = clauseHasUs(clause);
    const hasForeign = clauseHasForeign(clause);
    if (hasUs && hasForeign) mixed = true;
    else if (hasUs) us = true;
    else if (hasForeign) foreignOnly = true;
  }
  return { us: us || mixed, foreign: foreignOnly || mixed, foreignOnly, mixed };
}

// ── Geography decision ──────────────────────────────────────────────

function geography(job, policy) {
  const displayed = fold(job.location);
  const geo = structuredGeography(job);
  const structured = fold(geo.countryText);
  const structuredLocation = fold(geo.locationText);
  const locationText = [displayed, structuredLocation].filter(Boolean).join("; ");
  const description = descriptionGeography(
    [job.description, geo.descriptionText].filter((part) => typeof part === "string" && part.trim() !== "").join("\n"),
  );
  const allowMixed = policy.portals.allowUsPlusNonUs === true;

  // Trusted evidence is a displayed location or a structured country field,
  // never an incidental country word in prose.
  const trustedCountry = US_COUNTRY_RE.test(locationText)
    || US_TERRITORY_CODE_RE.test(locationText)
    || US_COUNTRY_RE.test(structured);
  const trustedLocal = locationText !== "" && US_LOCATION_GATE(locationText, "", "");

  const locatedForeign = foreignCountries(locationText);
  for (const name of trailingForeignCountries(locationText)) locatedForeign.add(name);
  const declaredForeign = foreignCountries(structured);
  for (const name of foreignCountries(structuredLocation)) declaredForeign.add(name);
  for (const name of trailingForeignCountries(structuredLocation)) declaredForeign.add(name);
  const region = NON_US_REGION_RE.test(locationText) || NON_US_REGION_RE.test(structured);
  const hint = NON_US_PLACE_HINT_RE.test(locationText) || NON_US_PLACE_HINT_RE.test(structured);
  const outsideHome = locationText !== ""
    && namesPlaceOutsideHome(locationText, US_HOME_CODES, namesUsState);
  const trustedForeign = locatedForeign.size > 0 || declaredForeign.size > 0
    || region || hint || outsideHome;

  // "Georgia" alone is both a country and a US state; without an explicit US
  // country token it stays unknown. Non-US-only roles are rejected.
  const allForeign = new Set([...locatedForeign, ...declaredForeign]);
  const ambiguousOnly = allForeign.size > 0
    && [...allForeign].every((name) => AMBIGUOUS_US_STATE_COUNTRY.has(name))
    && !region && !hint && !outsideHome;

  // A displayed/structured US role plus an explicit foreign-only clause is a
  // contradiction, not a genuine mixed posting (e.g. "Remote - US" and "must
  // live in Canada"). The same holds in reverse for a foreign display with an
  // explicit US-only clause, or for separate US-only and foreign-only clauses
  // in the body. Contradictions hold; they never take the mixed pass.
  const descriptionConflict = description.us && description.foreignOnly && !description.mixed;
  const contradiction = descriptionConflict
    || (trustedCountry && description.foreignOnly)
    || (trustedForeign && !trustedCountry && description.us && !description.mixed);
  if (contradiction) return { action: HOLD, reason: GEO_CONFLICT };

  if (!trustedCountry) {
    if (description.us) {
      if (description.foreign) return allowMixed
        ? { action: KEEP, reason: ELIGIBLE }
        : { action: HOLD, reason: GEO_UNKNOWN };
      return { action: KEEP, reason: ELIGIBLE };
    }
    if (ambiguousOnly) return { action: HOLD, reason: GEO_UNKNOWN };
    if (trustedForeign || description.foreignOnly) return { action: REJECT, reason: INELIGIBLE };
    // A state name/code is positive US evidence only when no foreign country
    // was named in the same location. "Baja California, Mexico" is the case
    // this ordering exists for.
    if (trustedLocal) return { action: KEEP, reason: ELIGIBLE };
    return { action: HOLD, reason: GEO_UNKNOWN };
  }

  if (trustedForeign || description.foreign) return allowMixed
    ? { action: KEEP, reason: ELIGIBLE }
    : { action: HOLD, reason: GEO_UNKNOWN };
  return { action: KEEP, reason: ELIGIBLE };
}

// ── Public gate ─────────────────────────────────────────────────────

/**
 * Decide one posting's eligibility.
 *
 * @param {object} job - A collected job. `job.geo` is mapped to
 *   the upstream offer's `geographyEvidence` plus its workplace/country fields.
 * @param {object} [policy] - `portals` (allowUsPlusNonUs); optional
 *   `title_filter`, `title_filter_full`, `title_filter_overrides`,
 *   `location_filter`, `content_filter`, `domain_filter` config blocks;
 *   `blacklist` (Map, parsed table text, array, or object);
 *   `maxPostingAgeDays`; a pinned `now`/`cutoff` (epoch ms or date string) when
 *   a posting-age gate applies; `companySlug(job)` for title_filter_overrides
 *   when the board key is not the company slug. A `config` wrapper is accepted
 *   for the full portals.yml shape.
 *
 *   U7 contract: the board-level `domain_filter` proof is produced by native
 *   collection, not re-derived from one posting's title. It gates native
 *   boards only: a native posting with no proof, an audited-source mismatch,
 *   a history-seed cohort, or a proof made under different gate bytes holds
 *   (`DOMAIN_UNKNOWN`). Gap queries have no board to gate, and extra boards
 *   are pre-selected relevant, so both are domain-admitted by construction.
 *
 * @returns {{action: 'keep'|'hold'|'reject',
 *   reason: 'ELIGIBLE'|'INELIGIBLE'|'GEO_UNKNOWN'|'GEO_CONFLICT'|
 *           'DOMAIN_UNKNOWN'}}
 */
export function filterJob(job, policy = {}) {
  if (!job || typeof job !== "object" || Array.isArray(job)) {
    throw new TypeError("filterJob requires a Job object");
  }
  const p = parts(policy);
  const gap = isGap(job);
  const native = job.nativeKept === true;
  const reject = () => ({ action: REJECT, reason: INELIGIBLE });

  // The user's do-not-apply list applies to every source, company-scope and
  // domain-scope alike (findBlacklistEntry owns both).
  if (findBlacklistEntry(p.blacklist, job.company || "", job.url)) return reject();

  // NativeKept already carries the stock date observation. For everything else
  // the window needs a pinned cutoff: Date.now() is not a reproducible input.
  if (!native) {
    const maxAge = Number(p.maxPostingAgeDays);
    if (Number.isInteger(maxAge) && maxAge > 0) {
      if (!Number.isFinite(p.now)) {
        throw Object.assign(
          new Error("E_CUTOFF: maxPostingAgeDays requires a pinned policy.now/cutoff"),
          { code: "E_CUTOFF" },
        );
      }
      const ageFilter = buildPostingAgeFilter(maxAge, p.now);
      if (!ageFilter(postedEpoch(job.postedAt), job.minAgeDays)) return reject();
    }
  }

  // NativeKept already carries the stock title/domain/content observations;
  // re-running them with a lossy projection would undo the scanner's result.
  // Blacklist and explicit US evidence still apply below.
  const offer = offerFor(job);
  if (!native && !gap) {
    const slug = typeof policy.companySlug === "function"
      ? policy.companySlug(job)
      : (job.board || job.company || "");
    if (!p.titleFilter(job.title || "", slug)) return reject();
  }

  // Domain is a board-level native reverse-sweep gate. Collection must supply a
  // policy-bound proof; without one a configured policy holds rather than
  // guessing from the projected title. Gap queries have no board, and extra
  // boards are pre-selected relevant, so both are domain-admitted by
  // construction and never held here.
  if (!gap && native && p.domainFilter) {
    if (!verifyDomainProof(job.domainProof, job.source, p.policyHash)) {
      return { action: HOLD, reason: DOMAIN_UNKNOWN };
    }
  }

  // Upstream location/workplace tiers (including hard blocks) still veto. The
  // Job.geo object is exposed as geographyEvidence plus workplace/country
  // fields so the upstream policy sees the same evidence shape it expects.
  if (!p.locationFilter(offer.location ?? "", job.url || "", job.title || "", offer)) return reject();

  if (!native && !p.contentFilter(
    offer.description,
    p.titleConfig ? matchedTitleKeywords(job.title || "", p.titleConfig) : [],
  )) return reject();

  return geography(job, p);
}
