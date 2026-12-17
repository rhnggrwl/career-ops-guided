// Ingestion configuration and data contracts (Wave A foundation).
//
// Public API (offline, no dependencies, no process.exit):
//   readConfig(path?) -> Config   reads/validates/deep-freezes JSON (E_SCHEMA)
//   validate(type, value) -> value  Evidence|Unit|Job|Decision|Judgement|
//                                    Event|Receipt|Config (E_SCHEMA)
//   parseCli(argv) -> { command, date, runId, json, local }  stable frozen
//     keys; argv excludes node/script; no arbitrary child flags (E_FLAG).
//
// "?" fields are required-present but nullable. null = unmeasured; 0 = a
// measured zero.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import path from "node:path";

export const CONFIG_VERSION = 1;
export const CONFIG_PATH = new URL("./config.json", import.meta.url);
export const RUN_ID_PATTERN = /^\d{8}T\d{9}Z-[0-9a-f]{8}$/;
export const SHA256_PATTERN = /^[0-9a-f]{64}$/;
export const DATE_PATTERN = /^\d{4}-\d{2}-\d{2}$/;

// Positive board-domain evidence is only produced for a source whose pinned
// scanner execution path proves it. Greenhouse's directory sweep has no
// truncated/retry admit-ungated fallback: every emitted offer came from a board
// that passed the configured domain gate. Workday and iCIMS deliberately stay
// out of this map because `boardGateDecision`/`retryGateDecision` can admit
// their truncated boards without a gate decision. `cohort` records that the
// proof came from the directory walk, never the opt-in history-seed pass.
export const DOMAIN_PROOF_VERSION = 1;
export const DOMAIN_PROOF_SOURCES = Object.freeze({
  greenhouse: Object.freeze({ cohort: "directory", historySeeds: false }),
});

// Small, explicit implementation scope for the proof-capable path. The release
// gitlink names a commit, but a no-.git recipient has no object database, so
// the coordinator proves the actual bytes it executed instead. The list covers
// the board gate, the policy loader, the Greenhouse provider and its local
// helpers, plus the declared runtime package. It is deliberately not a whole
// tree digest: unrelated files must not change whether a board proof holds.
export const AUDITED_SCANNER_FILES = Object.freeze([
  "package.json",
  "scan-ats-full.mjs",
  "scan.mjs",
  "title-keywords.mjs",
  "lib/yaml-document.mjs",
  "lib/board-truncation.mjs",
  "providers/greenhouse.mjs",
  "providers/_http.mjs",
  "providers/_ids.mjs",
  "providers/_html-to-text.mjs",
  "providers/_department-team.mjs",
  "providers/_config-utils.mjs",
]);
// Digest of the pinned upstream 22a615dd3907d924bbb2995dbe76f64056a73f2e
// bytes for AUDITED_SCANNER_FILES. Recompute only with a reviewed upstream pin.
export const AUDITED_SCANNER_DIGEST =
  "eadef387d66919a0c8a24778e8579f2b8912fc9283fd9d3dff69d2cddf3650cd";

const EVIDENCE_KINDS = ["jobseek", "recognized", "probe", "freehire", "domain", "careers"];
const CONFIDENCE = ["high", "medium", "low"];
const BOARD_KINDS = new Set(["jobseek", "recognized", "probe"]);
const UNIT_KINDS = ["native", "feed", "extra", "query", "directory"];
const DECISIONS = ["keep", "duplicate", "hold", "reject"];
const RUN_STATES = ["running", "complete", "partial", "failed", "skipped"];
const EVENT_STATES = [...RUN_STATES, "cached", "held"];
const MODES = ["plan", "run", "resume", "replay", "judge", "publish", "status"];
const NATIVE_SOURCES = ["greenhouse", "lever", "ashby", "workday", "icims", "workable",
  "bamboohr", "join", "paylocity"];
const GENERIC_TOKENS = ["intern", "internship", "engineer", "engineering", "summer",
  "spring", "fall", "co", "op", "the", "of", "and"];

// --- primitives ------------------------------------------------------------

const fail = (path, msg) => {
  const err = new Error(`E_SCHEMA: ${path}: ${msg}`);
  err.code = "E_SCHEMA";
  return err;
};
function str(v, path, { pattern, allowEmpty = false } = {}) {
  if (typeof v !== "string" || (!allowEmpty && v.length === 0)) {
    throw fail(path, "expected non-empty string");
  }
  if (pattern && !pattern.test(v)) throw fail(path, "invalid format");
  return v;
}
function int(v, path, { min, max, exact } = {}) {
  if (!Number.isInteger(v)) throw fail(path, "expected integer");
  if (exact !== undefined && v !== exact) throw fail(path, `expected ${exact}`);
  if (min !== undefined && v < min) throw fail(path, `must be >= ${min}`);
  if (max !== undefined && v > max) throw fail(path, `must be <= ${max}`);
  return v;
}
function num(v, path, { min, exact } = {}) {
  if (typeof v !== "number" || !Number.isFinite(v)) throw fail(path, "expected number");
  if (exact !== undefined && v !== exact) throw fail(path, `expected ${exact}`);
  if (min !== undefined && v < min) throw fail(path, `must be >= ${min}`);
  return v;
}
function obj(v, path) {
  if (v === null || typeof v !== "object" || Array.isArray(v)) throw fail(path, "expected object");
  return v;
}
function arr(v, path) {
  if (!Array.isArray(v)) throw fail(path, "expected array");
  return v;
}
function bool(v, path) {
  if (typeof v !== "boolean") throw fail(path, "expected boolean");
  return v;
}
function oneOf(v, allowed, path) {
  if (!allowed.includes(v)) throw fail(path, `expected one of ${allowed.join("|")}`);
  return v;
}
function strings(v, path) {
  arr(v, path).forEach((item, i) => str(item, `${path}[${i}]`));
  return v;
}
function mustBeTrue(v, path) {
  bool(v, path);
  if (v !== true) throw fail(path, "must be enabled");
  return v;
}

// Descriptor dispatch: shorthand string, {type,...}, {enum}, {check}, or a
// bare shape object. This keeps every contract declarative.
function check(desc, value, path) {
  if (typeof desc === "string") {
    switch (desc) {
      case "string": return str(value, path);
      case "string?": return value === null ? null : str(value, path);
      case "int": return int(value, path);
      case "number": return num(value, path);
      case "bool": return bool(value, path);
      case "object": return obj(value, path);
      case "str[]": return strings(value, path);
      default: throw new Error(`bad descriptor ${desc}`);
    }
  }
  if (desc.nullable && value === null) return null;
  if (desc.enum) return oneOf(value, desc.enum, path);
  let out = value;
  if (desc.type === "object") {
    obj(value, path);
    if (desc.shape) shape(value, path, desc.shape);
  } else if (desc.type === "array") {
    arr(value, path);
    if (desc.length !== undefined && value.length !== desc.length) {
      throw fail(path, `expected ${desc.length} entries`);
    }
    if (desc.items) value.forEach((item, i) => check(desc.items, item, `${path}[${i}]`));
  } else if (desc.type === "string") out = str(value, path, desc);
  else if (desc.type === "int") out = int(value, path, desc);
  else if (desc.type === "number") out = num(value, path, desc);
  else if (desc.type === "bool") out = bool(value, path);
  else if (desc.type) throw new Error(`bad type ${desc.type}`);
  if (desc.check) out = desc.check(value, path) ?? value;
  if (!desc.type && !desc.check) shape(obj(value, path), path, desc);
  return out;
}
function shape(value, path, spec) {
  obj(value, path); // guard before own-property access (null/scalars -> E_SCHEMA)
  for (const [key, desc] of Object.entries(spec)) {
    if (!Object.hasOwn(value, key)) {
      if (desc && desc.optional === true) continue;
      throw fail(`${path}.${key}`, "missing");
    }
    check(desc, value[key], `${path}.${key}`);
  }
  return value;
}
function optional(desc) {
  return { ...desc, optional: true };
}

// --- board-domain proof ----------------------------------------------------
//
// The domain gate is a BOARD decision made by the pinned scanner before a
// posting reaches the title/date/content filters. The coordinator must not
// re-derive it from a lossy projected title, nor trust a portals.yml boolean a
// caller injected. Instead the coordinator snapshots the resolved policy bytes,
// the worker gives those exact bytes to the scanner and the filter, and
// collection emits a proof bound to the snapshot hash and to the actual
// executed source implementation. A mutable symlink read before/after the
// scanner is not used; pre/post sampling is vulnerable to an A -> B -> A edit.

function canonicalDomain(value) {
  if (value === null) return "null";
  if (typeof value === "string" || typeof value === "boolean") return JSON.stringify(value);
  if (typeof value === "number" && Number.isFinite(value)) return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalDomain).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value).sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalDomain(value[key])}`).join(",")}}`;
  }
  throw fail("domain proof", "value is not canonicalizable");
}

/** Digest of the exact policy snapshot bytes the scanner and filter share. */
export function policySnapshotHash(bytes) {
  const value = Buffer.isBuffer(bytes) ? bytes : Buffer.from(String(bytes ?? ""), "utf8");
  return createHash("sha256").update(value).digest("hex");
}

/**
 * Compact digest of the explicit audited implementation scope. Missing or
 * unreadable files throw: an unverified executable must not produce proof.
 */
export function scannerImplementationDigest(root) {
  const records = AUDITED_SCANNER_FILES.map((rel) => {
    const file = path.join(root, rel);
    let bytes;
    try {
      bytes = readFileSync(file);
    } catch (cause) {
      throw Object.assign(fail("scanner", `cannot read audited file ${rel}`), { cause });
    }
    return {
      path: rel,
      sha256: createHash("sha256").update(bytes).digest("hex"),
    };
  });
  return createHash("sha256").update(canonicalDomain(records), "utf8").digest("hex");
}

/**
 * Build collection-side proof for one source, or null when the source is not
 * in the audited cohort or either binding digest is unavailable. The proof is
 * data, not authority: the filter still re-checks source, cohort, history-seed
 * flag, policy snapshot and implementation pin.
 */
export function domainProofFor(source, policyHash, scannerDigest) {
  const cohort = DOMAIN_PROOF_SOURCES[source];
  if (!cohort) return null;
  if (typeof policyHash !== "string" || !SHA256_PATTERN.test(policyHash)) return null;
  if (typeof scannerDigest !== "string" || !SHA256_PATTERN.test(scannerDigest)) return null;
  return {
    v: DOMAIN_PROOF_VERSION,
    source,
    cohort: cohort.cohort,
    historySeeds: false,
    gate: "active",
    policyHash,
    scannerDigest,
  };
}

/**
 * True only for a proof that this build knows how to audit, that was made
 * against the same exact policy snapshot, and whose implementation digest
 * matches the reviewed pin. A public release gitlink alone is not proof.
 */
export function verifyDomainProof(proof, source, policyHash) {
  const cohort = DOMAIN_PROOF_SOURCES[source];
  if (!cohort || !proof || typeof proof !== "object" || Array.isArray(proof)) return false;
  if (proof.v !== DOMAIN_PROOF_VERSION || proof.source !== source) return false;
  if (proof.cohort !== cohort.cohort || proof.historySeeds !== false) return false;
  if (proof.gate !== "active") return false;
  if (typeof proof.policyHash !== "string" || !SHA256_PATTERN.test(proof.policyHash)) return false;
  if (typeof policyHash !== "string" || proof.policyHash !== policyHash) return false;
  if (proof.scannerDigest !== AUDITED_SCANNER_DIGEST) return false;
  return true;
}

// --- contracts -------------------------------------------------------------

const EVIDENCE = {
  company: "string", kind: { enum: EVIDENCE_KINDS }, value: "string", url: "string?",
  confidence: { enum: CONFIDENCE }, ats: "string?",
};
function evidence(v, path) {
  shape(v, path, EVIDENCE);
  if (BOARD_KINDS.has(v.kind) && v.ats === null) {
    throw fail(`${path}.ats`, `required for ${v.kind} board evidence`);
  }
  return v;
}

const UNIT = {
  id: "string", source: "string", kind: { enum: UNIT_KINDS }, epoch: "string",
  windowDays: { type: "int", min: 1 }, entries: { type: "array" }, hosts: "str[]",
  inputHash: { type: "string", pattern: SHA256_PATTERN },
};
const EXTRA_ENTRY = { company: "string", provider: "string", board: "string", url: "string" };
function unit(v, path) {
  shape(v, path, UNIT);
  const entries = v.entries;
  if (v.kind === "native") {
    // Upstream rows: Workday triple/simple-slug strings or Paylocity GUID objects.
    entries.forEach((item, i) => (typeof item === "string" ? str(item, `${path}.entries[${i}]`)
      : obj(item, `${path}.entries[${i}]`)));
  } else if (v.kind === "feed") {
    if (entries.length !== 0) throw fail(`${path}.entries`, "feed entries must be []");
  } else if (v.kind === "extra") {
    entries.forEach((item, i) => shape(item, `${path}.entries[${i}]`, EXTRA_ENTRY));
  } else {
    // query: [queryString], directory: [upstreamDatasetUrl]
    if (entries.length !== 1) throw fail(`${path}.entries`, "expected exactly one entry");
    str(entries[0], `${path}.entries[0]`);
  }
  return v;
}

const DOMAIN_PROOF = {
  v: { type: "int", exact: DOMAIN_PROOF_VERSION },
  source: "string",
  cohort: { enum: ["directory"] },
  historySeeds: { check: (value, path) => {
    bool(value, path);
    if (value !== false) throw fail(path, "history-seed offers have no board proof");
    return value;
  } },
  gate: { enum: ["active"] },
  policyHash: { type: "string", pattern: SHA256_PATTERN },
  scannerDigest: { type: "string", pattern: SHA256_PATTERN },
};
function domainProof(value, path) {
  shape(value, path, DOMAIN_PROOF);
  if (!Object.hasOwn(DOMAIN_PROOF_SOURCES, value.source)) {
    throw fail(`${path}.source`, "source has no audited board-gate path");
  }
  const expected = DOMAIN_PROOF_SOURCES[value.source];
  if (value.cohort !== expected.cohort || value.historySeeds !== expected.historySeeds) {
    throw fail(`${path}.cohort`, "source cohort does not match the audited path");
  }
  if (value.scannerDigest !== AUDITED_SCANNER_DIGEST) {
    throw fail(`${path}.scannerDigest`, "implementation is not the audited pin");
  }
  return value;
}

const JOB = {
  company: "string", title: "string", url: "string", employerUrl: "string?", req: "string?",
  reqAuthority: { nullable: true, enum: ["employer", "board", "aggregator"] },
  location: { type: "string", nullable: true, allowEmpty: true },
  postedAt: "string?",
  description: { type: "string", nullable: true, allowEmpty: true },
  source: "string", board: "string?", geo: { nullable: true, type: "object" },
  nativeKept: "bool",
  // Optional so Jobs pinned by older runs still load; absence means the board
  // gate was not proven and the configured gate holds as DOMAIN_UNKNOWN.
  domainProof: optional({ check: domainProof }),
};
const DECISION = {
  jobHash: { type: "string", pattern: SHA256_PATTERN }, action: { enum: DECISIONS },
  reason: "string", otherHash: { type: "string", pattern: SHA256_PATTERN, nullable: true },
  trackerId: { type: "int", min: 1, nullable: true },
};
const JUDGEMENT = {
  key: "string", task: { enum: ["pair", "relevance"] }, verdict: "string", evidence: "str[]",
  modelDigest: "string", promptHash: { type: "string", pattern: SHA256_PATTERN },
  inputTokens: { type: "int", min: 0, nullable: true },
  outputTokens: { type: "int", min: 0, nullable: true },
  elapsedMs: { type: "int", min: 0 }, apiUsd: { type: "number", min: 0 },
};
function judgement(v, path) {
  shape(v, path, JUDGEMENT);
  const verdicts = v.task === "pair" ? ["same", "different", "uncertain"]
    : ["relevant", "irrelevant", "uncertain"];
  oneOf(v.verdict, verdicts, `${path}.verdict`);
  return v;
}
const EVENT = {
  unitId: "string", source: "string", state: { enum: EVENT_STATES }, reason: "string",
  wallMs: { type: "int", min: 0 }, boards: { type: "int", min: 0, nullable: true },
  requests: { type: "int", min: 0, nullable: true },
  retries: { type: "int", min: 0, nullable: true },
  http429: { type: "int", min: 0, nullable: true },
  wireBytes: { type: "int", min: 0, nullable: true },
  candidates: { type: "int", min: 0, nullable: true },
  added: { type: "int", min: 0, nullable: true }, apiUsd: { type: "number", min: 0 },
};
const RECEIPT = {
  v: { type: "int", exact: CONFIG_VERSION },
  runId: { type: "string", pattern: RUN_ID_PATTERN }, period: "string",
  mode: { enum: MODES }, startedAt: "string", endedAt: "string?",
  state: { enum: RUN_STATES }, configHash: { type: "string", pattern: SHA256_PATTERN },
  manifestHash: { type: "string", pattern: SHA256_PATTERN, nullable: true },
  events: { type: "array" },
  supersedes: { type: "string", pattern: RUN_ID_PATTERN, nullable: true },
};
function receipt(v, path) {
  shape(v, path, RECEIPT);
  v.events.forEach((event, i) => shape(event, `${path}.events[${i}]`, EVENT));
  return v;
}

// --- configuration ---------------------------------------------------------

function sourceList(v, path) {
  const seen = new Set();
  strings(v, path).forEach((source, i) => {
    if (!NATIVE_SOURCES.includes(source)) throw fail(`${path}[${i}]`, `unknown source ${source}`);
    if (seen.has(source)) throw fail(`${path}[${i}]`, `duplicate source ${source}`);
    seen.add(source);
  });
  return v;
}
function shards(v, path) {
  for (const [source, count] of Object.entries(obj(v, path))) {
    if (!["workday", "icims", "bamboohr"].includes(source)) {
      throw fail(`${path}.${source}`, "unknown shard source");
    }
    int(count, `${path}.${source}`, { min: 1, max: 2 });
  }
  return v;
}
function timeoutMap(v, path) {
  for (const [provider, seconds] of Object.entries(obj(v, path))) {
    str(provider, `${path} key`);
    int(seconds, `${path}.${provider}`, { min: 1 }); // tunable; defaults live in config
  }
  return v;
}
function statusCodes(v, path) {
  arr(v, path);
  if (v.length !== 2 || !v.includes(404) || !v.includes(410)) {
    throw fail(path, "expected [404, 410]");
  }
  return v;
}
function aliases(v, path) {
  for (const [from, to] of Object.entries(obj(v, path))) {
    str(from, `${path} key`);
    str(to, `${path}.${from}`);
  }
  if (v.TI !== "Texas Instruments") throw fail(`${path}.TI`, "must map TI -> Texas Instruments");
  return v;
}
function genericTokens(v, path) {
  const list = strings(v, path);
  for (const token of GENERIC_TOKENS) {
    if (!list.includes(token)) throw fail(path, `missing generic token ${token}`);
  }
  return list;
}
function portals(v, path) {
  if (v.allowNonUsOnly !== false) throw fail(`${path}.allowNonUsOnly`, "non-US-only is not permitted");
  if (v.allowUnknownGeography !== false) {
    throw fail(`${path}.allowUnknownGeography`, "unknown geography must be held");
  }
  return v; // allowUsPlusNonUs may be false for a stricter policy.
}
function nativePolicy(v, path) {
  const expected = NATIVE_SOURCES.filter((source) => source !== "workable");
  const dirs = v.groups.monthlyDirectories;
  if (dirs.length !== expected.length || !expected.every((s) => dirs.includes(s))) {
    throw fail(`${path}.groups.monthlyDirectories`, "must list the eight non-Workable directories");
  }
  const feeds = v.groups.monthlyFeeds;
  if (feeds.length !== 1 || feeds[0] !== "workable") {
    throw fail(`${path}.groups.monthlyFeeds`, "must be exactly [workable]");
  }
  return v;
}

const CONFIG = {
  configVersion: { type: "int", exact: CONFIG_VERSION }, timezone: "string",
  schedule: { type: "object", shape: {
    timerEnabled: "bool",
    wallBudgetMinutes: { type: "object", shape: {
      daily: { type: "int", min: 1 }, weekly: { type: "int", min: 1 }, monthly: { type: "int", min: 1 },
    } },
    drainReserveMinutes: { type: "int", min: 0 },
  } },
  native: { type: "object", shape: {
    maxWorkers: { type: "int", min: 1, max: 4 }, shards: { check: shards },
    lookbackDays: { type: "object", shape: {
      daily: { type: "int", exact: 25 }, weekly: { type: "int", exact: 25 }, monthly: { type: "int", exact: 25 },
    } },
    // Opt-in incremental coverage. The block is optional so existing v1
    // configuration files keep loading; the fixed 25-day lookback above stays
    // the baseline. `sources` is recorded for state/parity only: no provider
    // date seam is proven, so runtime never narrows below the baseline.
    incremental: optional({ type: "object", shape: {
      enabled: "bool",
      overlapHours: { type: "int", min: 0, max: 720 },
      sources: { check: sourceList },
      maxCatchupDays: optional({ type: "int", min: 1, max: 3650 }),
    } }),
    includeUndated: { check: mustBeTrue },
    groups: { type: "object", shape: {
      daily: { check: sourceList }, weekly: { check: sourceList },
      monthlyDirectories: { check: sourceList }, monthlyFeeds: { check: sourceList },
    } },
    upstreamConcurrency: { type: "object", shape: {
      mode: { enum: ["per-source"] }, onMissingOverride: { enum: ["serialize"] },
    } },
  }, check: nativePolicy },
  discovery: { type: "object", shape: {
    concurrency: { type: "int", min: 1 }, perDomainConcurrency: { type: "int", exact: 1 },
    domainStartSpacingMs: { type: "int", min: 1000 },
    weeklyRequestBudget: { type: "int", min: 1 },
  } },
  gap: { type: "object", shape: {
    queries: { type: "int", min: 1 }, rowsPerQuery: { type: "int", min: 1 },
    pagesPerQuery: { type: "int", min: 1 }, maxAttempts: { type: "int", min: 1, max: 48 },
  } },
  extra: { type: "object", shape: {
    maxConcurrentChildren: { type: "int", exact: 1 },
    defaultTimeoutSeconds: { type: "int", min: 1 },
    providerTimeoutSeconds: { check: timeoutMap },
    separateNetworkPhase: { check: mustBeTrue },
    staleBoardCooldown: { type: "object", shape: {
      statusCodes: { check: statusCodes }, cooldownDays: { type: "int", min: 1 },
      timeoutCooldownDays: { type: "int", min: 1 },
    } },
  } },
  paylocity: { type: "object", shape: { minDispatchSpacingMs: { type: "int", min: 400 } } },
  judgement: { type: "object", shape: {
    maxMisses: { type: "int", min: 0, max: 50 }, concurrency: { type: "int", exact: 1 },
    marginalApiUsd: { type: "number", exact: 0 },
  } },
  identity: { type: "object", shape: {
    aliases: { check: aliases }, genericTitleTokens: { check: genericTokens },
  } },
  portals: { type: "object", shape: {
    allowUsPlusNonUs: "bool", allowNonUsOnly: "bool", allowUnknownGeography: "bool",
  }, check: portals },
};

const VALIDATORS = {
  Evidence: evidence, Unit: unit, Job: (v, p) => shape(v, p, JOB),
  Decision: (v, p) => shape(v, p, DECISION), Judgement: judgement,
  Event: (v, p) => shape(v, p, EVENT), Receipt: receipt,
  Config: (v, p) => check(CONFIG, v, p),
};

/** Validate value against a contract; returns it unchanged. */
export function validate(type, value) {
  if (typeof type !== "string" || !Object.hasOwn(VALIDATORS, type)) {
    throw fail("type", `unknown contract type ${String(type)}`);
  }
  return VALIDATORS[type](value, type);
}

/** Read, validate and deep-freeze the configuration. */
export function readConfig(path = CONFIG_PATH) {
  let text;
  try {
    text = readFileSync(path, "utf8");
  } catch (cause) {
    throw Object.assign(fail("Config", `cannot read ${String(path)}`), { cause });
  }
  let value;
  try {
    value = JSON.parse(text);
  } catch (cause) {
    throw Object.assign(fail("Config", "invalid JSON"), { cause });
  }
  validate("Config", value);
  return deepFreeze(value);
}
function deepFreeze(v) {
  if (v !== null && typeof v === "object") {
    for (const key of Object.keys(v)) deepFreeze(v[key]);
    Object.freeze(v);
  }
  return v;
}

// --- CLI -------------------------------------------------------------------

const COMMANDS = {
  plan: { values: ["date"], booleans: [], required: ["date"] },
  run: { values: ["date"], booleans: [], required: ["date"] },
  resume: { values: ["run"], booleans: [], required: ["run"] },
  replay: { values: ["run"], booleans: [], required: ["run"] },
  judge: { values: ["run"], booleans: ["local"], required: ["run", "local"] },
  publish: { values: ["run"], booleans: [], required: ["run"] },
  status: { values: ["run"], booleans: ["json"], required: [] },
};
const flagError = (msg) => Object.assign(new Error(`E_FLAG: ${msg}`), { code: "E_FLAG" });

function parseDate(value) {
  if (!DATE_PATTERN.test(value)) throw flagError(`invalid --date ${value}`);
  const date = new Date(`${value}T00:00:00Z`);
  if (Number.isNaN(date.getTime()) || date.toISOString().slice(0, 10) !== value) {
    throw flagError(`invalid --date ${value}`);
  }
  return value;
}

/** Parse argv (without node/script) into a frozen stable invocation object. */
export function parseCli(argv) {
  if (!Array.isArray(argv)) throw flagError("argv must be an array");
  const rest = argv.slice();
  const command = rest.shift();
  if (typeof command !== "string" || !Object.hasOwn(COMMANDS, command)) {
    throw flagError(`unknown command ${String(command)}`);
  }
  const spec = COMMANDS[command];
  const out = { command, date: null, runId: null, json: false, local: false };
  const seen = new Set();

  while (rest.length > 0) {
    const token = rest.shift();
    if (typeof token !== "string" || !token.startsWith("--")) {
      throw flagError(`unexpected argument ${String(token)}`);
    }
    const name = token.slice(2);
    const isValue = spec.values.includes(name);
    const isBoolean = spec.booleans.includes(name);
    if (!isValue && !isBoolean) throw flagError(`unknown flag --${name}`);
    if (seen.has(name)) throw flagError(`duplicate flag --${name}`);
    seen.add(name);

    if (isBoolean) {
      out[name] = true;
      continue;
    }
    const value = rest.shift();
    if (typeof value !== "string" || value.startsWith("--")) {
      throw flagError(`missing value for --${name}`);
    }
    if (name === "date") out.date = parseDate(value);
    else {
      if (!RUN_ID_PATTERN.test(value)) throw flagError(`invalid --run ${value}`);
      out.runId = value;
    }
  }

  for (const required of spec.required) {
    if (!seen.has(required)) throw flagError(`missing required flag --${required}`);
  }
  return Object.freeze(out);
}
