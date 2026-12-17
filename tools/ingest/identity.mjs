/**
 * identity.mjs — exact-identity dedupe, ambiguity holds and stable winners.
 *
 * Public API (offline, deterministic, no model/network):
 *   identify(jobs, index?, aliases?) -> Decision[]
 *
 * `jobs` is the current batch (Job[]). `index` is B11's
 * `{jobs, origins}`: historical rows plus origins keyed by canonical
 * digest(Job) hash -> {trackerId, pending, tracked}. `aliases` is the
 * versioned company alias map supplied by config (TI -> Texas Instruments).
 *
 * Canonical keys:
 *   company    NFKC, lowercase, punctuation-to-space, collapsed whitespace,
 *              then the alias map; no generic subsidiary collapse.
 *   title      same normalization. Numbers, season, seniority and discipline
 *              are preserved. Req is trim-only and counts as an employer req
 *              only when its authority is `employer`; Handshake/board IDs are
 *              not employer evidence.
 *   postingUrl upstream canonical posting key (career-ops url-key.mjs
 *              canonicalJobKey); recognized identity fragments are promoted,
 *              placeholders yield no key.
 *   employerUrl separate employer evidence via the upstream normalizeUrl,
 *              which also rejects placeholders instead of stringifying them.
 *   triple     [normalized company, employer req, normalized title].
 *   boardId    [source, board, req] only for `reqAuthority: "board"`, so a
 *              board posting id is never a cross-board or employer identity.
 *
 * Exact rules: same canonical posting key, employer URL key, board id or triple
 * is a duplicate unless authoritative employer reqs conflict. Authority is
 * checked over the whole exact connected component before any merge: a sparse
 * bridge cannot transitively erase a contradiction elsewhere in the component.
 * Conflicting reqs on one URL are held; same company+req with a title variation
 * is held; identical title with distinct authoritative reqs stays distinct. A
 * current row whose digest is already tracked/pending is always a duplicate,
 * never a keep, with the tracker id from the matched ledger row.
 *
 * Ambiguity: within a company, normalized title equality, >=2 shared
 * non-generic title tokens, or an aggregator origin (reqAuthority, source or
 * posting-URL host) lacking an employer req are pair candidates. Pairs are
 * never merged. Exact historical rows are collapsed to one representative per
 * component before fuzzy checks. Up to 50 genuinely unresolved pairs per
 * employer carry `otherHash`; explicit conflicts count toward that same hash
 * cap, and overflow always remains held (otherHash null). Every tracker id on
 * a duplicate/hold comes from the referenced record.
 *
 * Winners: tracked > pending > new, then lowest tracker #, then direct
 * employer URL > non-aggregator > aggregator, then lexical jobHash. A new
 * exact-cluster winner is still checked for ambiguity against reference rows,
 * and any resulting hold overrides its keep.
 *
 * jobHash is always store.digest(Job), the repository's canonical hash.
 */

import { validate } from "./contracts.mjs";
import { digest } from "./store.mjs";
import {
  canonicalJobKey,
  isAggregatorUrl,
  normalizeUrl,
} from "../../career-ops/url-key.mjs";

const GENERIC_TOKENS = new Set([
  "intern", "internship", "engineer", "engineering", "summer", "spring",
  "fall", "co", "op", "the", "of", "and",
]);
const MAX_PAIRS_PER_EMPLOYER = 50;
const HEX_ORDER = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const AGGREGATOR_SOURCES = new Set([
  "handshake", "freehire", "linkedin", "indeed", "glassdoor", "ziprecruiter",
  "simplify", "jobright", "wellfound", "builtin", "hiringcafe",
]);
const AGGREGATOR_DOMAINS = [
  "joinhandshake.com", "handshake.com", "freehire.me", "linkedin.com",
  "indeed.com", "glassdoor.com", "ziprecruiter.com", "simplify.jobs",
  "jobright.ai", "wellfound.com", "builtin.com", "hiring.cafe",
];

function hostMatches(host, domain) {
  return host === domain || host.endsWith(`.${domain}`);
}

function aggregatorOrigin(job) {
  if (job.reqAuthority === "aggregator") return true;
  const source = typeof job.source === "string" ? job.source.trim().toLowerCase() : "";
  if (AGGREGATOR_SOURCES.has(source)) return true;
  if (isAggregatorUrl(job.url)) return true;
  if (typeof job.url !== "string") return false;
  try {
    const host = new URL(job.url.trim()).hostname.toLowerCase();
    return AGGREGATOR_DOMAINS.some((domain) => hostMatches(host, domain));
  } catch {
    return false;
  }
}

function normalizeText(value) {
  if (typeof value !== "string") return "";
  return value
    .normalize("NFKC")
    .toLowerCase()
    .replace(/\p{P}/gu, " ")
    .replace(/\s+/gu, " ")
    .trim();
}

function aliasTable(input) {
  const source = input && typeof input === "object" && input.aliases
    && typeof input.aliases === "object" && !Array.isArray(input.aliases)
    ? input.aliases
    : input;
  const table = new Map();
  if (source && typeof source === "object" && !Array.isArray(source)) {
    for (const [from, to] of Object.entries(source)) {
      if (typeof from !== "string" || typeof to !== "string" || !to.trim()) continue;
      table.set(normalizeText(from), normalizeText(to));
    }
  }
  return table;
}

function companyKey(raw, table) {
  const base = normalizeText(raw);
  return table.get(base) ?? base;
}

function postingIdentity(job) {
  if (typeof job.url !== "string") return "";
  return canonicalJobKey(job.url);
}

function employerIdentity(job) {
  if (typeof job.employerUrl !== "string") return "";
  return normalizeUrl(job.employerUrl);
}

function boardIdentity(job) {
  if (job.reqAuthority !== "board" || typeof job.req !== "string") return null;
  const req = job.req.trim();
  const board = typeof job.board === "string" ? job.board.trim() : "";
  const source = typeof job.source === "string" ? job.source.trim().toLowerCase() : "";
  if (!req || !board || !source) return null;
  return `${source}\u0000${board}\u0000${req}`;
}

function employerReq(job) {
  if (job.reqAuthority !== "employer" || typeof job.req !== "string") return null;
  const req = job.req.trim();
  return req || null;
}

function originFor(origins, hash) {
  const raw = Object.hasOwn(origins, hash) ? origins[hash] : null;
  if (!raw || typeof raw !== "object") return { trackerId: null, pending: false, tracked: false };
  return {
    trackerId: Number.isInteger(raw.trackerId) && raw.trackerId >= 1 ? raw.trackerId : null,
    pending: raw.pending === true,
    tracked: raw.tracked === true,
  };
}

function describe(hash, job, table, origins) {
  const title = normalizeText(job.title);
  return {
    hash,
    job,
    company: companyKey(job.company, table),
    title,
    req: employerReq(job),
    postingKey: postingIdentity(job),
    employerKey: employerIdentity(job),
    boardId: boardIdentity(job),
    tokens: new Set(title.split(" ").filter((token) => token && !GENERIC_TOKENS.has(token))),
    aggregator: aggregatorOrigin(job),
    origin: originFor(origins, hash),
  };
}

function pairKey(a, b) {
  return a < b ? `${a}\u0000${b}` : `${b}\u0000${a}`;
}

function addConflict(conflicts, a, b, kind) {
  if (a === b) return;
  const key = pairKey(a, b);
  if (conflicts.has(key)) return;
  const [first, second] = a < b ? [a, b] : [b, a];
  conflicts.set(key, { a: first, b: second, kind });
}

function sharedTokens(a, b) {
  let count = 0;
  for (const token of a.tokens) if (b.tokens.has(token)) count += 1;
  return count;
}

function pairCandidate(a, b) {
  if (a.title && a.title === b.title) return true;
  const shared = sharedTokens(a, b);
  if (shared >= 2) return true;
  // Aggregator records that lack an employer id are always weak candidates;
  // title overlap is not required because their titles are often rewritten.
  return (a.aggregator && !a.req) || (b.aggregator && !b.req);
}

function rank(entry) {
  const { origin } = entry;
  const tier = origin.tracked ? 0 : origin.pending ? 1 : 2;
  const tracker = origin.tracked && origin.trackerId !== null
    ? origin.trackerId : Number.POSITIVE_INFINITY;
  const direct = entry.employerKey ? 0 : entry.aggregator ? 2 : 1;
  return [tier, tracker, direct, entry.hash];
}

function compareRank(a, b) {
  for (let i = 0; i < a.length; i++) {
    if (a[i] < b[i]) return -1;
    if (a[i] > b[i]) return 1;
  }
  return 0;
}

export function identify(jobs, index = {}, aliases = {}) {
  const current = Array.isArray(jobs) ? jobs : [];
  const prior = index && Array.isArray(index.jobs) ? index.jobs : [];
  const origins = index && index.origins && typeof index.origins === "object"
    ? index.origins : {};
  const table = aliasTable(aliases);

  const entries = new Map();
  for (const job of prior) {
    const hash = digest(job);
    if (!entries.has(hash)) entries.set(hash, describe(hash, job, table, origins));
  }
  const currentHashes = new Set();
  for (const job of current) {
    const hash = digest(job);
    currentHashes.add(hash);
    entries.set(hash, describe(hash, job, table, origins));
  }
  const hashes = [...entries.keys()].sort(HEX_ORDER);

  const parent = new Map(hashes.map((hash) => [hash, hash]));
  const find = (hash) => {
    let root = hash;
    while (parent.get(root) !== root) root = parent.get(root);
    while (parent.get(hash) !== root) {
      const next = parent.get(hash);
      parent.set(hash, root);
      hash = next;
    }
    return root;
  };
  const union = (a, b) => {
    const ra = find(a);
    const rb = find(b);
    if (ra !== rb) parent.set(ra, rb);
  };

  const postingUrlGroups = new Map();
  const employerUrlGroups = new Map();
  const tripleGroups = new Map();
  const boardGroups = new Map();
  const companyReqGroups = new Map();
  for (const entry of entries.values()) {
    if (!entry.company) continue;
    if (entry.postingKey) {
      if (!postingUrlGroups.has(entry.postingKey)) postingUrlGroups.set(entry.postingKey, []);
      postingUrlGroups.get(entry.postingKey).push(entry);
    }
    if (entry.employerKey) {
      if (!employerUrlGroups.has(entry.employerKey)) employerUrlGroups.set(entry.employerKey, []);
      employerUrlGroups.get(entry.employerKey).push(entry);
    }
    if (entry.boardId) {
      if (!boardGroups.has(entry.boardId)) boardGroups.set(entry.boardId, []);
      boardGroups.get(entry.boardId).push(entry);
    }
    if (entry.req) {
      const companyReq = `${entry.company}\u0000${entry.req}`;
      if (!companyReqGroups.has(companyReq)) companyReqGroups.set(companyReq, []);
      companyReqGroups.get(companyReq).push(entry);
      if (entry.title) {
        const triple = `${companyReq}\u0000${entry.title}`;
        if (!tripleGroups.has(triple)) tripleGroups.set(triple, []);
        tripleGroups.get(triple).push(entry);
      }
    }
  }

  const conflicts = new Map();

  // A canonical posting URL or verified employer URL is exact identity. If
  // both sides assert different employer reqs on the same URL, hold instead.
  const urlGroups = [postingUrlGroups, employerUrlGroups];
  for (const groups of urlGroups) {
    for (const group of groups.values()) {
      for (let i = 0; i < group.length; i++) {
        for (let j = i + 1; j < group.length; j++) {
          const a = group[i];
          const b = group[j];
          if (a.req && b.req && a.req !== b.req) addConflict(conflicts, a.hash, b.hash, "url");
          else union(a.hash, b.hash);
        }
      }
    }
  }

  // Exact [company, employer req, normalized title].
  for (const group of tripleGroups.values()) {
    for (let i = 1; i < group.length; i++) union(group[0].hash, group[i].hash);
  }

  // Board ids are namespaced by source+board; equal namespaced ids duplicate.
  for (const group of boardGroups.values()) {
    for (let i = 1; i < group.length; i++) union(group[0].hash, group[i].hash);
  }

  // Same company + employer req with a title variation -> role hold. A shared
  // canonical posting or employer URL already proved the posting.
  for (const group of companyReqGroups.values()) {
    for (let i = 0; i < group.length; i++) {
      for (let j = i + 1; j < group.length; j++) {
        const a = group[i];
        const b = group[j];
        if (a.title === b.title) continue;
        if (a.postingKey && a.postingKey === b.postingKey) continue;
        if (a.employerKey && a.employerKey === b.employerKey) continue;
        addConflict(conflicts, a.hash, b.hash, "role");
      }
    }
  }

  const conflictNodes = new Set();
  for (const pair of conflicts.values()) {
    conflictNodes.add(pair.a);
    conflictNodes.add(pair.b);
  }

  const components = new Map();
  const componentOf = new Map();
  for (const hash of hashes) {
    const root = find(hash);
    componentOf.set(hash, root);
    if (!components.has(root)) components.set(root, []);
    components.get(root).push(hash);
  }

  // Authority is a property of the whole exact component, not just a pair
  // that happens to share a key. Collect every nonnull employer req per
  // canonical company; two distinct ids anywhere in the component hold it,
  // even when the records that own them never share a direct key.
  const reqBuckets = new Map(); // root -> company -> req -> hashes
  const authorityConflicts = new Set();
  for (const [root, members] of components) {
    const byCompany = new Map();
    for (const hash of members) {
      const entry = entries.get(hash);
      if (!entry.company) continue;
      if (!byCompany.has(entry.company)) byCompany.set(entry.company, new Map());
      const reqMap = byCompany.get(entry.company);
      const req = entry.req ?? "";
      if (!reqMap.has(req)) reqMap.set(req, []);
      reqMap.get(req).push(hash);
    }
    reqBuckets.set(root, byCompany);
    for (const reqMap of byCompany.values()) {
      const distinct = [...reqMap.keys()].filter((req) => req !== "");
      if (distinct.length > 1) authorityConflicts.add(root);
    }
  }

  const exact = new Map(); // current hash -> keep/duplicate decision
  const holds = new Map(); // current hash -> Map(otherKey -> {otherHash, reason})
  const addHold = (hash, otherHash, reason) => {
    if (!currentHashes.has(hash)) return;
    const decided = exact.get(hash);
    // Exact duplicates are already excluded; a tentative keep may be upgraded
    // to a hold by ambiguity against a reference row.
    if (decided && decided.action === "duplicate") return;
    let bucket = holds.get(hash);
    if (!bucket) {
      bucket = new Map();
      holds.set(hash, bucket);
    }
    const key = otherHash ?? "";
    if (!bucket.has(key)) bucket.set(key, { otherHash, reason });
  };

  for (const [root, members] of components) {
    const currentMembers = members.filter((hash) => currentHashes.has(hash));
    if (currentMembers.length === 0) continue;
    const conflictMembers = members.filter((hash) => conflictNodes.has(hash));
    if (authorityConflicts.has(root) || conflictMembers.length > 0) {
      // Hard conflict: no exact decision. Unified conflict pairs below carry
      // explicit references; unresolved members fall back to a null hold.
      continue;
    }
    if (members.length < 2) continue;
    const winner = members
      .map((hash) => entries.get(hash))
      .sort((a, b) => compareRank(rank(a), rank(b)))[0];
    for (const hash of currentMembers) {
      if (hash === winner.hash) {
        exact.set(hash, {
          action: "keep", reason: "ELIGIBLE", otherHash: null,
          trackerId: entries.get(hash).origin.trackerId,
        });
      } else {
        const reason = winner.origin.tracked ? "EXACT_TRACKER"
          : winner.origin.pending ? "EXACT_PENDING" : "EXACT_BATCH";
        exact.set(hash, {
          action: "duplicate", reason, otherHash: winner.hash,
          trackerId: winner.origin.trackerId,
        });
      }
    }
  }

  // A current row whose digest is already tracked/pending is never a new
  // winner: emit a duplicate with the tracker id from the matched ledger row.
  for (const hash of currentHashes) {
    const origin = originFor(origins, hash);
    if (!origin.tracked && !origin.pending) continue;
    const previous = exact.get(hash);
    const otherHash = previous && previous.action === "duplicate" ? previous.otherHash : null;
    const owner = otherHash ? entries.get(otherHash) : entries.get(hash);
    const reason = owner.origin.tracked ? "EXACT_TRACKER"
      : owner.origin.pending ? "EXACT_PENDING" : "EXACT_BATCH";
    exact.set(hash, {
      action: "duplicate",
      reason,
      otherHash,
      trackerId: owner.origin.trackerId,
    });
  }

  const relevant = (hash) => currentHashes.has(hash)
    && exact.get(hash)?.action !== "duplicate";

  // Canonical reference for conflict accounting: one member per exact
  // component + canonical company + authoritative req. Prefer a current
  // representative, otherwise the lowest historical hash.
  const canonicalConflictRef = (hash) => {
    const entry = entries.get(hash);
    const root = componentOf.get(hash);
    const byCompany = reqBuckets.get(root);
    const reqMap = byCompany?.get(entry.company);
    const bucket = reqMap?.get(entry.req ?? "");
    if (!bucket || bucket.length === 0) return hash;
    const current = bucket.filter((candidate) => relevant(candidate)).sort(HEX_ORDER);
    return current.length > 0 ? current[0] : [...bucket].sort(HEX_ORDER)[0];
  };

  // Collapse each exact component to its current representatives. An exact
  // historical cluster contributes one representative (lowest hash) so it
  // cannot multiply fuzzy pairs, while conflicting current members are not
  // collapsed away before their ambiguity is recorded.
  const representativeGroups = new Map();
  for (const members of components.values()) {
    const current = members.filter((hash) => relevant(hash));
    const historical = members.filter((hash) => !currentHashes.has(hash));
    const fallback = historical.length > 0 ? historical : members;
    const chosen = current.length > 0 ? current : [fallback[0]];
    for (const hash of chosen) {
      const entry = entries.get(hash);
      if (!entry || !entry.company) continue;
      if (!representativeGroups.has(entry.company)) representativeGroups.set(entry.company, []);
      representativeGroups.get(entry.company).push(entry);
    }
  }

  // One unresolved-pair set, shared by fuzzy candidates and explicit
  // conflicts. Only pairs that touch a current representative are retained.
  const unresolved = new Map();
  const addUnresolved = (a, b, reason) => {
    if (a === b) return;
    const key = pairKey(a, b);
    if (!unresolved.has(key)) {
      const [first, second] = a < b ? [a, b] : [b, a];
      unresolved.set(key, { a: first, b: second, reason });
    }
  };

  for (const { a, b, kind } of conflicts.values()) {
    const refA = canonicalConflictRef(a);
    const refB = canonicalConflictRef(b);
    if (refA === refB) continue;
    if (!relevant(refA) && !relevant(refB)) continue;
    addUnresolved(refA, refB, kind === "role" ? "ROLE_UNRESOLVED" : "PAIR_UNRESOLVED");
  }

  // Distinct authoritative reqs anywhere in one exact component are a hard
  // conflict, even without a direct key shared by the owners.
  for (const root of authorityConflicts) {
    const byCompany = reqBuckets.get(root);
    if (!byCompany) continue;
    for (const reqMap of byCompany.values()) {
      const reqs = [...reqMap.keys()].filter((req) => req !== "").sort(HEX_ORDER);
      for (let i = 0; i < reqs.length; i++) {
        for (let j = i + 1; j < reqs.length; j++) {
          const refA = canonicalConflictRef(reqMap.get(reqs[i])[0]);
          const refB = canonicalConflictRef(reqMap.get(reqs[j])[0]);
          if (refA === refB) continue;
          if (!relevant(refA) && !relevant(refB)) continue;
          addUnresolved(refA, refB, "PAIR_UNRESOLVED");
        }
      }
    }
  }

  for (const group of representativeGroups.values()) {
    group.sort((a, b) => HEX_ORDER(a.hash, b.hash));
    for (let i = 0; i < group.length; i++) {
      for (let j = i + 1; j < group.length; j++) {
        const a = group[i];
        const b = group[j];
        if (!relevant(a.hash) && !relevant(b.hash)) continue;
        if (find(a.hash) === find(b.hash)) continue; // same exact component
        if (a.req && b.req && a.req !== b.req) continue; // distinct authoritative IDs
        if (!pairCandidate(a, b)) continue;
        addUnresolved(a.hash, b.hash, "PAIR_UNRESOLVED");
      }
    }
  }

  // Apply the 50-pair hash cap per employer across fuzzy pairs and conflicts.
  // Explicit conflicts are part of the count; overflow remains held as a
  // generic hold rather than being released.
  const employerPairs = new Map();
  for (const pair of unresolved.values()) {
    const companies = new Set();
    if (relevant(pair.a)) companies.add(entries.get(pair.a).company);
    if (relevant(pair.b)) companies.add(entries.get(pair.b).company);
    for (const company of companies) {
      if (!employerPairs.has(company)) employerPairs.set(company, []);
      employerPairs.get(company).push(pair);
    }
  }
  for (const pairs of employerPairs.values()) {
    pairs.sort((a, b) => HEX_ORDER(a.a, b.a) || HEX_ORDER(a.b, b.b));
    for (const { a, b, reason } of pairs.slice(0, MAX_PAIRS_PER_EMPLOYER)) {
      addHold(a, b, reason);
      addHold(b, a, reason);
    }
    for (const { a, b } of pairs.slice(MAX_PAIRS_PER_EMPLOYER)) {
      if (relevant(a)) addHold(a, null, "PAIR_UNRESOLVED");
      if (relevant(b)) addHold(b, null, "PAIR_UNRESOLVED");
    }
  }

  // Any current representative in a hard-conflict component is held even when
  // no explicit pair survived the cap. This is a null hold, not an uncapped
  // fallback explicit pair.
  const conflictedComponents = new Set(authorityConflicts);
  for (const hash of conflictNodes) conflictedComponents.add(componentOf.get(hash));
  for (const hash of currentHashes) {
    if (!relevant(hash)) continue;
    if (!conflictedComponents.has(componentOf.get(hash))) continue;
    if (!holds.has(hash)) addHold(hash, null, "PAIR_UNRESOLVED");
  }

  // An ambiguous (empty) employer cannot be safely merged or published.
  for (const hash of currentHashes) {
    if (entries.get(hash).company !== "") continue;
    exact.delete(hash);
    addHold(hash, null, "PAIR_UNRESOLVED");
  }

  const decisions = [];
  for (const hash of [...currentHashes].sort(HEX_ORDER)) {
    const decided = exact.get(hash);
    if (decided && decided.action === "duplicate") {
      decisions.push(validate("Decision", { jobHash: hash, ...decided }));
      continue;
    }
    const bucket = holds.get(hash);
    if (bucket && bucket.size > 0) {
      const ordered = [...bucket.values()].sort((a, b) => {
        const ak = a.otherHash ?? "";
        const bk = b.otherHash ?? "";
        if (ak !== bk) return HEX_ORDER(ak, bk);
        return a.reason < b.reason ? -1 : a.reason > b.reason ? 1 : 0;
      });
      for (const { otherHash, reason } of ordered) {
        const referenced = otherHash !== null ? entries.get(otherHash) : entries.get(hash);
        decisions.push(validate("Decision", {
          jobHash: hash, action: "hold", reason, otherHash,
          trackerId: referenced.origin.trackerId,
        }));
      }
      continue;
    }
    if (decided) {
      decisions.push(validate("Decision", { jobHash: hash, ...decided }));
      continue;
    }
    decisions.push(validate("Decision", {
      jobHash: hash, action: "keep", reason: "ELIGIBLE", otherHash: null,
      trackerId: entries.get(hash).origin.trackerId,
    }));
  }
  return decisions;
}
