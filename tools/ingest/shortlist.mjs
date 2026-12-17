/**
 * shortlist.mjs — deterministic shortlist/review handoff (B13).
 *
 * Public API:
 *   shortlist(jobs, decisions, judgements) -> {shortlist, review, rejected}
 *   bindingKey({task, jobHash, otherHash?}) -> canonical exact-input key
 *   renderTsv(rows) -> prescribed shortlist.tsv/review.tsv text
 *
 * Every `job_hash` is digest(Job) from store.mjs. Decisions are grouped by that
 * hash; a job may have several decisions, including several pair decisions with
 * different `otherHash` values. All of them are evaluated. A pair is never
 * decided from one side: the supplied full counterpart Job must exist in `jobs`
 * and its digest must equal `otherHash`; otherwise the pair holds. Pair verdict
 * evidence must quote each side verbatim. A judgement never creates a lead and
 * a hold is never released without an explicit eligibility decision.
 *
 * Rows use the prescribed columns:
 *   job_hash company title url reason tracker_id
 * `tracker_id` is null when absent. `rejected` is returned for audit only; this
 * module writes no files, tracker rows, reports or journals. C1 persists
 * shortlist/review with renderTsv().
 *
 * REASONS (closed set): EXACT_TRACKER EXACT_PENDING EXACT_BATCH
 *   PAIR_UNRESOLVED ROLE_UNRESOLVED GEO_UNKNOWN INELIGIBLE ELIGIBLE
 * A matched tracker reference on ANY decision is authoritative: the job is
 * excluded as EXACT_TRACKER and its lowest tracker id is retained for the
 * audit. An EXACT_TRACKER claim without a matched tracker id is not trusted;
 * the job is held for review instead (B10 must fix that root cause). A reject
 * wins over a keep. An irrelevant role is INELIGIBLE. Missing, invalid,
 * uncertain, one-sided, unbound or conflicting judgement always holds.
 *
 * Pair holds are any hold with `otherHash`, plus PAIR_UNRESOLVED with a null
 * other. ROLE_UNRESOLVED with `otherHash` is a PAIR decision, not relevance.
 * Relevance applies to ROLE_UNRESOLVED with a null other and to every gap
 * candidate (nativeKept=false from freehire/query/gap). Relevance alone never
 * admits: a job needs an upstream `keep` decision with reason ELIGIBLE (C1
 * supplies the genuine positive-US filter verdict). This also applies to
 * native candidates; B13 never infers eligibility.
 *
 * For resolved `same` edges B13 collapses connected components and chooses one
 * canonical winner per component: tracked with the lowest matched trackerId >
 * pending (EXACT_PENDING) > current; then a direct employer URL; then the lower
 * UTF-8 job hash. Other members are duplicates. If the winner is tracked the
 * others are EXACT_TRACKER with that matched id; a pending winner propagates
 * EXACT_PENDING; a current winner propagates EXACT_BATCH. Any explicit
 * `different` edge inside a same component, or any unresolved/conflicting edge
 * touching a member, holds the whole component, so a potential winner cannot be
 * shortlisted and a sandwiched member cannot be hidden. C1 supplies index
 * origins through decisions (matched trackerId = tracked, EXACT_PENDING =
 * pending); B13 never fabricates an id.
 *
 * Authoritative identity comparison uses the upstream canonical Job.url (and
 * the canonical verified employerUrl when present) plus trim-only req and the
 * normalized company/title triple, comparable to B10. A `same` verdict cannot
 * survive distinct authoritative reqs; a `different` verdict cannot release a
 * pair that is authoritatively the same. A judgement alone never admits a job.
 *
 * C1 BINDING OF B12 VERDICTS (no evaluator here):
 *   B13 is pure. It never imports judge.mjs, calls a model, reads a prompt,
 *   consults Ollama, or performs network I/O. Only C1 may call B12 `judge()`.
 *   C1 is the adapter and MUST bind each verdict to the exact input it was
 *   produced for:
 *     1. A pair hold needs task "pair" with both job hashes and BOTH full
 *        counterpart Job records supplied in `jobs` (including tracked/pending
 *        index records). A missing or hash-mismatched counterpart holds.
 *        A role hold, or any gap candidate, needs task "relevance" with the
 *        single job hash.
 *     2. Call B12 with those exact hashes/inputs, pinned model and prompt
 *        policy. Never reuse a verdict from another input, task, model or
 *        prompt. Pair evidence must contain a verbatim quote from each side.
 *     3. Set the Judgement `key` presented to B13 to
 *        bindingKey({task, jobHash, otherHash}) (or verify B12's input key is
 *        byte-identical), retaining modelDigest/promptHash/evidence in the
 *        Judgement. An opaque cache key from B12 is not a binding.
 *     4. Pass only bound judgements. B13 recomputes the same key from the
 *        decision. A judgement whose key does not match exactly is absent for
 *        that input; two verdicts for one exact key are conflict; non-verbatim
 *        per-side evidence is invalid. None of these releases a hold. C1 must
 *        not synthesize a verdict or treat a judge miss as approval.
 *     5. C1 must also supply the genuine filter decisions: only a keep with
 *        reason ELIGIBLE carries positive-US eligibility. B13 does not read
 *        Job.geo, infer geography, or turn relevance into admission.
 *
 * Error codes: E_SCHEMA for contract/argument failures, E_ACTION for an
 * unknown Decision action, E_HASH_MISMATCH when a decision does not name an
 * input job, E_BINDING for an invalid bindingKey call.
 */

import { validate } from "./contracts.mjs";
import { digest } from "./store.mjs";

export const REASONS = Object.freeze([
  "EXACT_TRACKER", "EXACT_PENDING", "EXACT_BATCH", "PAIR_UNRESOLVED",
  "ROLE_UNRESOLVED", "GEO_UNKNOWN", "INELIGIBLE", "ELIGIBLE",
]);
export const BINDING_VERSION = 1;

const ACTIONS = new Set(["keep", "duplicate", "hold", "reject"]);
const DUPLICATE_REASONS = new Set(["EXACT_TRACKER", "EXACT_PENDING", "EXACT_BATCH"]);
const GAP_SOURCES = new Set(["freehire", "query", "gap"]);
const HEADER = ["job_hash", "company", "title", "url", "reason", "tracker_id"];
const SHA256 = /^[0-9a-f]{64}$/;
const AUTHORITATIVE = new Set(["employer", "board"]);

const fail = (code, message) => Object.assign(new Error(`${code}: ${message}`), { code });
const byteCompare = (a, b) => Buffer.compare(Buffer.from(a, "utf8"), Buffer.from(b, "utf8"));
const isSha = (value) => typeof value === "string" && SHA256.test(value);

function pairHashes(a, b) {
  return byteCompare(a, b) <= 0 ? [a, b] : [b, a];
}

/**
 * Canonical exact-input binding key. Pair inputs are unordered and sorted by
 * UTF-8 bytes; relevance binds one hash. The task and version are included, so
 * a relevance verdict can never release a pair hold (or vice versa).
 */
export function bindingKey({ task, jobHash, otherHash = null } = {}) {
  if (!isSha(jobHash)) throw fail("E_BINDING", "jobHash must be lowercase SHA-256");
  if (task === "relevance") {
    if (otherHash !== null && otherHash !== undefined) {
      throw fail("E_BINDING", "relevance binding must not have otherHash");
    }
    return `relevance:v${BINDING_VERSION}:${digest({
      v: BINDING_VERSION, task: "relevance", inputs: [jobHash],
    })}`;
  }
  if (task === "pair") {
    if (!isSha(otherHash)) throw fail("E_BINDING", "pair binding needs two SHA-256 hashes");
    return `pair:v${BINDING_VERSION}:${digest({
      v: BINDING_VERSION, task: "pair", inputs: pairHashes(jobHash, otherHash),
    })}`;
  }
  throw fail("E_BINDING", `unknown judgement task ${String(task)}`);
}

function jobText(job) {
  return [job.company, job.title, job.url, job.employerUrl, job.req, job.location,
    job.postedAt, job.description, job.source, job.board]
    .filter((value) => typeof value === "string" && value.length > 0)
    .join("\n");
}

function isGapJob(job) {
  return job.nativeKept === false && GAP_SOURCES.has(String(job.source).toLowerCase());
}

function trimReq(job) {
  return typeof job.req === "string" ? job.req.trim() : null;
}

function authoritativeReq(job) {
  const req = trimReq(job);
  return req !== null && req.length > 0 && AUTHORITATIVE.has(job.reqAuthority);
}

function canonicalUrl(value) {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function normalizeText(value) {
  return String(value ?? "").normalize("NFKC").toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ").trim();
}

// Authoritative identity evidence can contradict a verdict. A `same` verdict
// cannot survive distinct authoritative reqs (trim-only, as B10 compares them).
// A `different` verdict cannot survive a shared upstream canonical posting URL,
// a shared canonical employer URL, or an exact company/req/normalized-title
// triple. Direct employer URL remains only a winner preference, not a req.
function authoritativeConflict(left, right) {
  return authoritativeReq(left) && authoritativeReq(right)
    && trimReq(left) !== trimReq(right);
}

function authoritativeSame(left, right) {
  const leftUrl = canonicalUrl(left.url);
  const rightUrl = canonicalUrl(right.url);
  if (leftUrl !== null && leftUrl === rightUrl) return true;
  const leftEmployer = canonicalUrl(left.employerUrl);
  const rightEmployer = canonicalUrl(right.employerUrl);
  if (leftEmployer !== null && leftEmployer === rightEmployer) return true;
  return authoritativeReq(left) && authoritativeReq(right)
    && trimReq(left) === trimReq(right)
    && normalizeText(left.company) === normalizeText(right.company)
    && normalizeText(left.title) === normalizeText(right.title);
}

// Structural validity is deliberately separate from release validity: an
// exact-key but malformed/uncertain judgement must block, not be ignored.
function structurallyValid(judgement) {
  if (judgement === null || typeof judgement !== "object" || Array.isArray(judgement)) return false;
  const { task, verdict, evidence, modelDigest, promptHash, elapsedMs, apiUsd } = judgement;
  if (typeof judgement.key !== "string" || judgement.key.length === 0) return false;
  if (task !== "pair" && task !== "relevance") return false;
  if (typeof verdict !== "string") return false;
  const allowed = task === "pair"
    ? ["same", "different", "uncertain"]
    : ["relevant", "irrelevant", "uncertain"];
  if (!allowed.includes(verdict)) return false;
  if (!Array.isArray(evidence) || evidence.some((item) => typeof item !== "string")) return false;
  if (typeof modelDigest !== "string" || modelDigest.length === 0) return false;
  if (!isSha(promptHash)) return false;
  if (!Number.isInteger(elapsedMs) || elapsedMs < 0) return false;
  if (typeof apiUsd !== "number" || !Number.isFinite(apiUsd) || apiUsd < 0) return false;
  for (const tokens of [judgement.inputTokens, judgement.outputTokens]) {
    if (tokens !== null && tokens !== undefined
        && (!Number.isInteger(tokens) || tokens < 0)) return false;
  }
  return true;
}

function hasReleaseEvidence(judgement, task) {
  if (task === "pair") return judgement.evidence.length >= 2;
  return judgement.evidence.length >= 1;
}

// Pair evidence must quote each supplied record verbatim. A one-sided or
// missing counterpart quote is invalid, never a release.
function pairEvidenceCoversBoth(judgement, jobHash, otherHash, jobsByHash) {
  if (judgement.evidence.length < 2) return false;
  if (judgement.evidence.some((item) => item.trim().length === 0)) return false;
  const left = jobsByHash.get(jobHash);
  const right = jobsByHash.get(otherHash);
  if (!left || !right) return false;
  const leftText = jobText(left);
  const rightText = jobText(right);
  let coversLeft = false;
  let coversRight = false;
  for (const item of judgement.evidence) {
    if (leftText.includes(item)) coversLeft = true;
    if (rightText.includes(item)) coversRight = true;
  }
  return coversLeft && coversRight;
}

function releaseValid(judgement, task, jobHash, otherHash, jobsByHash) {
  if (!hasReleaseEvidence(judgement, task)) return false;
  if (judgement.evidence.some((item) => item.trim().length === 0)) return false;
  if (task === "pair") {
    if (!jobsByHash.has(jobHash) || !jobsByHash.has(otherHash)) return false;
    if (!pairEvidenceCoversBoth(judgement, jobHash, otherHash, jobsByHash)) return false;
    const left = jobsByHash.get(jobHash);
    const right = jobsByHash.get(otherHash);
    if (judgement.verdict === "same" && authoritativeConflict(left, right)) return false;
    if (judgement.verdict === "different" && authoritativeSame(left, right)) return false;
  }
  return true;
}

/**
 * Resolve one exact binding. Returns {state, judgement?}; `state` is one of
 * absent|invalid|uncertain|conflict|same|different|relevant|irrelevant.
 * Only a uniquely determined, release-valid verdict is returned as a release.
 */
function resolveBinding(index, task, jobHash, otherHash, jobsByHash) {
  if (task === "pair" && (!jobsByHash.has(jobHash) || !jobsByHash.has(otherHash))) {
    return { state: "absent" }; // no full counterpart: never a pair release
  }
  const key = bindingKey({ task, jobHash, otherHash });
  const found = index.get(key);
  if (!found || found.length === 0) return { state: "absent" };
  for (const judgement of found) {
    if (!structurallyValid(judgement) || judgement.task !== task) {
      return { state: "invalid" };
    }
  }
  const verdicts = new Set(found.map((judgement) => judgement.verdict));
  if (verdicts.size > 1) {
    return { state: "conflict", verdicts: [...verdicts].sort(byteCompare) };
  }
  const verdict = found[0].verdict;
  if (verdict === "uncertain") return { state: "uncertain" };
  for (const judgement of found) {
    if (!releaseValid(judgement, task, jobHash, otherHash, jobsByHash)) {
      return { state: "invalid" };
    }
  }
  return { state: verdict, judgement: found[0] };
}

function pickDuplicate(decisions) {
  return decisions.slice().sort((left, right) => {
    if (left.trackerId !== right.trackerId) {
      if (left.trackerId === null) return 1;
      if (right.trackerId === null) return -1;
      return left.trackerId - right.trackerId;
    }
    return byteCompare(left.reason, right.reason)
      || byteCompare(left.otherHash ?? "", right.otherHash ?? "");
  })[0];
}

// Index origins come from C1's decisions: a matched trackerId marks tracked,
// EXACT_PENDING marks pending; everything else is current. Never fabricate.
function originInfo(jobHash, decisionsByJob) {
  const decisions = decisionsByJob.get(jobHash) ?? [];
  const trackerIds = decisions.filter((item) => item.trackerId !== null)
    .map((item) => item.trackerId)
    .sort((left, right) => left - right);
  if (trackerIds.length > 0) return { rank: 0, trackerId: trackerIds[0] };
  if (decisions.some((item) => item.reason === "EXACT_PENDING")) {
    return { rank: 1, trackerId: null };
  }
  return { rank: 2, trackerId: null };
}

function hasDirectUrl(job) {
  return typeof job.employerUrl === "string" && job.employerUrl.length > 0;
}

// Tracked lowest id > pending > current; then direct employer URL; then hash.
function compareCanonical(leftHash, rightHash, decisionsByJob, jobsByHash) {
  const leftOrigin = originInfo(leftHash, decisionsByJob);
  const rightOrigin = originInfo(rightHash, decisionsByJob);
  if (leftOrigin.rank !== rightOrigin.rank) return leftOrigin.rank - rightOrigin.rank;
  if (leftOrigin.rank === 0 && leftOrigin.trackerId !== rightOrigin.trackerId) {
    return leftOrigin.trackerId - rightOrigin.trackerId;
  }
  const leftDirect = hasDirectUrl(jobsByHash.get(leftHash));
  const rightDirect = hasDirectUrl(jobsByHash.get(rightHash));
  if (leftDirect !== rightDirect) return leftDirect ? -1 : 1;
  return byteCompare(leftHash, rightHash);
}

function chooseCanonical(members, decisionsByJob, jobsByHash) {
  let winner = null;
  for (const member of [...members].sort(byteCompare)) {
    if (winner === null
        || compareCanonical(member, winner, decisionsByJob, jobsByHash) < 0) {
      winner = member;
    }
  }
  return winner;
}

function loserOutcome(winnerHash, decisionsByJob) {
  const origin = originInfo(winnerHash, decisionsByJob);
  if (origin.rank === 0) return { reason: "EXACT_TRACKER", trackerId: origin.trackerId };
  if (origin.rank === 1) return { reason: "EXACT_PENDING", trackerId: null };
  return { reason: "EXACT_BATCH", trackerId: null };
}

function components(samePairs) {
  const parent = new Map();
  const find = (value) => {
    if (!parent.has(value)) return null;
    let root = value;
    while (parent.get(root) !== root) root = parent.get(root);
    let current = value;
    while (parent.get(current) !== current) {
      const next = parent.get(current);
      parent.set(current, root);
      current = next;
    }
    return root;
  };
  const union = (left, right) => {
    const leftRoot = find(left);
    const rightRoot = find(right);
    if (leftRoot !== rightRoot) parent.set(rightRoot, leftRoot);
  };
  for (const [left, right] of samePairs) {
    if (!parent.has(left)) parent.set(left, left);
    if (!parent.has(right)) parent.set(right, right);
    union(left, right);
  }
  const grouped = new Map();
  for (const node of parent.keys()) {
    const root = find(node);
    const members = grouped.get(root) ?? new Set();
    members.add(node);
    grouped.set(root, members);
  }
  return { grouped, find };
}

/**
 * Resolve every referenced pair once, then collapse the resolved `same` edges
 * into connected components. One canonical winner is chosen per component.
 * Explicit `different` edges inside a same component and unresolved/conflicting
 * edges touching any member hold the entire component.
 */
function computePairFacts(decisionsByJob, index, jobsByHash) {
  const facts = { lose: new Map(), unresolved: new Set() };
  const pairs = new Map();

  for (const [jobHash, decisions] of decisionsByJob) {
    for (const decision of decisions) {
      if (decision.action !== "hold") continue;
      const isPair = decision.otherHash !== null || decision.reason === "PAIR_UNRESOLVED";
      if (!isPair) continue;
      if (!isSha(decision.otherHash) || decision.otherHash === jobHash
          || !jobsByHash.has(decision.otherHash)) {
        facts.unresolved.add(jobHash); // missing or non-matching full counterpart
        continue;
      }
      const [left, right] = pairHashes(jobHash, decision.otherHash);
      pairs.set(`${left}:${right}`, [left, right]);
    }
  }

  const ordered = [...pairs.values()].sort((left, right) =>
    byteCompare(left[0], right[0]) || byteCompare(left[1], right[1]));
  const samePairs = [];
  const differentPairs = [];
  for (const [left, right] of ordered) {
    const resolved = resolveBinding(index, "pair", left, right, jobsByHash);
    if (resolved.state === "same") samePairs.push([left, right]);
    else if (resolved.state === "different") differentPairs.push([left, right]);
    else {
      facts.unresolved.add(left);
      facts.unresolved.add(right);
    }
  }

  const { grouped, find } = components(samePairs);
  for (const [left, right] of differentPairs) {
    // An explicit different edge inside a same component is a contradiction.
    const leftRoot = find(left);
    const rightRoot = find(right);
    if (leftRoot !== null && leftRoot === rightRoot) {
      for (const member of grouped.get(leftRoot)) facts.unresolved.add(member);
    }
  }
  for (const members of grouped.values()) {
    if ([...members].some((member) => facts.unresolved.has(member))) {
      for (const member of members) facts.unresolved.add(member);
    }
  }
  for (const members of grouped.values()) {
    if ([...members].some((member) => facts.unresolved.has(member))) continue;
    const winner = chooseCanonical(members, decisionsByJob, jobsByHash);
    const outcome = loserOutcome(winner, decisionsByJob);
    for (const member of members) {
      if (member !== winner) facts.lose.set(member, outcome);
    }
  }
  return facts;
}

function classify(job, jobHash, decisions, pairFacts, index, jobsByHash) {
  // A matched tracker reference is authoritative even if a caller mislabeled
  // the action keep. This is the local tracker-reference audit.
  const tracked = decisions.filter((item) => item.trackerId !== null);
  if (tracked.length > 0) {
    const chosen = tracked.slice().sort((left, right) => left.trackerId - right.trackerId)[0];
    return { bucket: "rejected", reason: "EXACT_TRACKER", trackerId: chosen.trackerId };
  }

  // An EXACT_TRACKER claim without a matched id is not accepted as a duplicate.
  // B10 must supply the matched id; B13 holds instead of fabricating one.
  const unmatchedTracker = decisions.some((item) =>
    item.reason === "EXACT_TRACKER" && item.trackerId === null);
  const duplicates = decisions.filter((item) => item.action === "duplicate"
    && !(item.reason === "EXACT_TRACKER" && item.trackerId === null));
  if (duplicates.length > 0) {
    const chosen = pickDuplicate(duplicates);
    const reason = DUPLICATE_REASONS.has(chosen.reason) ? chosen.reason : "EXACT_BATCH";
    return { bucket: "rejected", reason, trackerId: null };
  }

  if (decisions.some((item) => item.action === "reject")) {
    return { bucket: "rejected", reason: "INELIGIBLE", trackerId: null };
  }

  if (unmatchedTracker) {
    return { bucket: "review", reason: "ROLE_UNRESOLVED", trackerId: null };
  }

  const holds = decisions.filter((item) => item.action === "hold");
  const unhandledHold = holds.some((item) => ![
    "PAIR_UNRESOLVED", "ROLE_UNRESOLVED", "GEO_UNKNOWN",
  ].includes(item.reason));

  // Pair holds are keyed by otherHash, whatever the hold reason. A
  // ROLE_UNRESOLVED hold with an otherHash is therefore a pair, not relevance.
  const pairUnresolved = pairFacts.unresolved.has(jobHash)
    || holds.some((item) => item.reason === "PAIR_UNRESOLVED" && item.otherHash === null);
  const sameLose = pairFacts.lose.get(jobHash);

  const roleHolds = holds.filter((item) =>
    item.reason === "ROLE_UNRESOLVED" && item.otherHash === null);
  const gap = isGapJob(job);
  const relevanceNeeded = roleHolds.length > 0 || gap;
  let role = null;
  if (relevanceNeeded) {
    role = resolveBinding(index, "relevance", jobHash, null, jobsByHash);
  }
  const roleIrrelevant = role !== null && role.state === "irrelevant";
  const roleUnresolved = relevanceNeeded
    && role.state !== "relevant" && role.state !== "irrelevant";
  const geoUnresolved = holds.some((item) => item.reason === "GEO_UNKNOWN");

  // A definitive same loss excludes; a potential same winner stays held while
  // any pair is unresolved, so an unrelated same can never hide the hold.
  if (sameLose) {
    return { bucket: "rejected", reason: sameLose.reason, trackerId: sameLose.trackerId };
  }
  if (roleIrrelevant) return { bucket: "rejected", reason: "INELIGIBLE", trackerId: null };

  if (geoUnresolved || pairUnresolved || roleUnresolved || unhandledHold) {
    let reason = "ROLE_UNRESOLVED";
    if (pairUnresolved) reason = "PAIR_UNRESOLVED";
    else if (geoUnresolved) reason = "GEO_UNKNOWN";
    return { bucket: "review", reason, trackerId: null };
  }

  // Relevance or identity resolution alone is not admission. C1 must supply a
  // genuine upstream eligibility keep (positive US) for every shortlisted job.
  const eligible = decisions.some((item) =>
    item.action === "keep" && item.reason === "ELIGIBLE");
  if (!eligible) return { bucket: "review", reason: "ROLE_UNRESOLVED", trackerId: null };

  return { bucket: "shortlist", reason: "ELIGIBLE", trackerId: null };
}

function row(job, jobHash, reason, trackerId) {
  return {
    job_hash: jobHash,
    company: job.company,
    title: job.title,
    url: job.url,
    reason,
    tracker_id: trackerId,
  };
}

/**
 * Pure shortlist handoff. Inputs are Job objects, Decision objects and bound
 * Judgement objects (see the C1 binding protocol above). Returns three arrays
 * of prescribed rows sorted by job_hash. Inputs are never mutated.
 */
export function shortlist(jobs, decisions, judgements = []) {
  if (!Array.isArray(jobs)) throw fail("E_SCHEMA", "jobs must be an array");
  if (!Array.isArray(decisions)) throw fail("E_SCHEMA", "decisions must be an array");
  if (!Array.isArray(judgements)) throw fail("E_SCHEMA", "judgements must be an array");

  const jobsByHash = new Map();
  for (const job of jobs) {
    validate("Job", job);
    const hash = digest(job);
    if (!jobsByHash.has(hash)) jobsByHash.set(hash, job);
  }

  const decisionsByJob = new Map();
  for (const decision of decisions) {
    if (decision !== null && typeof decision === "object" && !ACTIONS.has(decision.action)) {
      throw fail("E_ACTION", `unknown decision action ${String(decision.action)}`);
    }
    validate("Decision", decision);
    if (!jobsByHash.has(decision.jobHash)) {
      throw fail("E_HASH_MISMATCH",
        `decision names ${decision.jobHash}, which is not a supplied Job digest`);
    }
    const list = decisionsByJob.get(decision.jobHash) ?? [];
    list.push(decision);
    decisionsByJob.set(decision.jobHash, list);
  }

  const judgementIndex = new Map();
  for (const judgement of judgements) {
    if (judgement === null || typeof judgement !== "object") continue;
    if (typeof judgement.key !== "string" || judgement.key.length === 0) continue;
    const list = judgementIndex.get(judgement.key) ?? [];
    list.push(judgement);
    judgementIndex.set(judgement.key, list);
  }

  const pairFacts = computePairFacts(decisionsByJob, judgementIndex, jobsByHash);
  const result = { shortlist: [], review: [], rejected: [] };
  for (const jobHash of [...jobsByHash.keys()].sort(byteCompare)) {
    const job = jobsByHash.get(jobHash);
    const outcome = classify(job, jobHash, decisionsByJob.get(jobHash) ?? [],
      pairFacts, judgementIndex, jobsByHash);
    result[outcome.bucket].push(row(job, jobHash, outcome.reason, outcome.trackerId));
  }
  return result;
}

function cell(value) {
  // Display cells flatten embedded control whitespace and keep tabs from
  // breaking the prescribed TSV shape.
  return String(value ?? "").replace(/\s+/g, " ").trim();
}

/** Render prescribed rows (shortlist or review) with a literal TSV header. */
export function renderTsv(rows) {
  if (!Array.isArray(rows)) throw fail("E_SCHEMA", "rows must be an array");
  const lines = [HEADER.join("\t")];
  for (const item of rows) {
    lines.push([
      item.job_hash, item.company, item.title, item.url, item.reason,
      item.tracker_id === null || item.tracker_id === undefined ? "" : item.tracker_id,
    ].map(cell).join("\t"));
  }
  return `${lines.join("\n")}\n`;
}
