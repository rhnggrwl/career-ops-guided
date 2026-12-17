#!/usr/bin/env node
/**
 * publish.mjs — deterministic shortlist publication (B14 revision).
 *
 * `publish(ctx, shortlist) -> {added, repaired, skipped}`
 *
 * Publication uses the REAL upstream writers:
 *   appendToPipeline  -> pipeline inbox (takes the upstream pipeline lock)
 *   appendToScanHistory -> scan history (takes the upstream history lock)
 * They are called directly, sequentially, with canonical target paths. The
 * coordinator exclusion supplied by `ctx` is a separate lock (the A3 curated
 * lease or an injected coordinator lock); it must never be the upstream
 * pipeline/history lock, so no nonreentrant upstream lock is nested.
 *
 * The tracker (never the pipeline it just wrote) is rechecked per write and
 * per repair through the injected index/identity callbacks. A repair request
 * passes `{ phase: "repair", trackerOnly: true }`, so our own marked pending row
 * cannot block recovery.
 *
 * ATTEMPT / MARKER
 *   Each publication attempt gets a full id `${jobHash}-${ordinal}` (never a
 *   truncated hash). An intent, including the full validated Job, is durably
 *   journaled BEFORE the pipeline write. The upstream formatter then writes the
 *   normal fields plus `note: b14-attempt=<attempt>`. Recovery repairs history
 *   only when exactly that marker is present on exactly one pipeline row whose
 *   URL matches the intent. Plain URL presence and ambiguous/multiple markers
 *   never count as ownership.
 *
 * JOURNAL (append-only JSONL; complete transitions validated before persist)
 *   intent: {type,v,runId,date,attempt,jobHash,job,marker,at}
 *   done:   {type,v,runId,attempt,jobHash,added,reason,at}
 *   Validation rejects wrong jobHash (including digest(job) mismatch), done
 *   before intent, duplicate done, attempt/marker collisions, and more than one
 *   open intent for the same canonical posting.
 *
 * HISTORY
 *   Both upstream writers receive `ctx.historyPolicy`, so history TTL/recheck
 *   semantics stay upstream-owned. Repair credits the row only when
 *   appendToScanHistory returns 1; an unrelated existing history row returns 0
 *   and is never credited. Only `reqAuthority === "employer"` maps to upstream
 *   `requisitionId`.
 *
 * CONTEXT
 *   runId, date, paths.{pipeline,history,journal}, historyPolicy?,
 *   readIndex(ctx,paths,options), identify(job,index,ctx,options),
 *   withCoordinatorLock(fn) | withWriterLock(fn) | lease {realData,curatedLock},
 *   jobFor?(row) / jobs?(map|array) when rows do not carry the full Job,
 *   now?, onPhase?(phase,info), replay?.
 *
 * Error codes: E_SCHEMA, E_PATH, E_LOCK, E_JOURNAL, E_OWNERSHIP.
 */

import fs from "node:fs";
import path from "node:path";

import { appendToPipeline, appendToScanHistory } from "../../career-ops/scan.mjs";
import { DATE_PATTERN, RUN_ID_PATTERN, validate } from "./contracts.mjs";
import { withLease } from "./lease.mjs";
import { digest } from "./store.mjs";

const SHA256_PATTERN = /^[0-9a-f]{64}$/;
const ATTEMPT_PATTERN = /^[0-9a-f]{64}-[1-9]\d*$/;
const ACTIONS = new Set(["keep", "duplicate", "hold", "reject"]);
const MARKER_PREFIX = "b14-attempt=";

class PublishError extends Error {
  constructor(code, message, cause) {
    super(message);
    this.name = "PublishError";
    this.code = code;
    if (cause !== undefined) this.cause = cause;
  }
}

const fail = (code, message) => new PublishError(code, message);

function isObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function validDate(value) {
  if (typeof value !== "string" || !DATE_PATTERN.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00Z`);
  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value;
}

function nowIso() {
  return new Date().toISOString();
}

export function markerFor(attempt) {
  return `${MARKER_PREFIX}${attempt}`;
}

// Canonical posting identity: absolute http(s), no fragment, common tracking
// parameters dropped, sorted query, trailing slash ignored without a query.
export function postingKey(value) {
  if (typeof value !== "string") return "";
  let url;
  try {
    url = new URL(value.trim());
  } catch {
    return "";
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return "";
  url.hash = "";
  for (const key of [...url.searchParams.keys()]) {
    if (/^(utm_|gclid$|fbclid$|ref$|source$|gh_src$)/i.test(key)) url.searchParams.delete(key);
  }
  url.searchParams.sort();
  let text = url.toString();
  if (url.pathname !== "/" && url.search === "" && text.endsWith("/")) text = text.slice(0, -1);
  return text;
}

function readText(file) {
  try {
    return fs.readFileSync(file, "utf8");
  } catch (error) {
    if (error && error.code === "ENOENT") return null;
    throw fail("E_PATH", `cannot read ${file}: ${error.message}`, error);
  }
}

function fsyncDir(dir) {
  try {
    const fd = fs.openSync(dir, fs.constants.O_RDONLY);
    try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  } catch {
    // Best effort, as in the artifact store.
  }
}

function appendDurable(file, text) {
  let fd = null;
  try {
    fd = fs.openSync(file, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND, 0o644);
    fs.writeFileSync(fd, text, "utf8");
    fs.fsyncSync(fd);
    fsyncDir(path.dirname(file));
  } catch (error) {
    throw fail("E_PATH", `cannot append ${file}: ${error.message}`, error);
  } finally {
    if (fd !== null) { try { fs.closeSync(fd); } catch { /* best effort */ } }
  }
}

// Resolve a file target to its canonical real path. Symlinks are read views and
// are followed; a non-file or missing parent is rejected. Upstream append and
// lock calls therefore see one inode for every spelling of a target.
function canonicalFile(value, label) {
  if (typeof value !== "string" || value === "") throw fail("E_PATH", `${label} path is required`);
  const absolute = path.resolve(value);
  let stat = null;
  try {
    stat = fs.lstatSync(absolute);
  } catch (error) {
    if (!error || error.code !== "ENOENT") throw fail("E_PATH", `cannot inspect ${absolute}: ${error.message}`, error);
  }
  if (stat !== null) {
    if (stat.isSymbolicLink()) {
      try {
        const target = fs.realpathSync(absolute);
        if (!fs.statSync(target).isFile()) throw fail("E_PATH", `${label} is not a regular file`);
        return target;
      } catch (error) {
        if (error instanceof PublishError) throw error;
        throw fail("E_PATH", `cannot resolve ${absolute}: ${error.message}`, error);
      }
    }
    if (!stat.isFile()) throw fail("E_PATH", `${label} is not a regular file`);
  }
  let realDir;
  try {
    realDir = fs.realpathSync(path.dirname(absolute));
  } catch (error) {
    throw fail("E_PATH", `${label} parent does not exist: ${error.message}`, error);
  }
  return path.join(realDir, path.basename(absolute));
}

function resolvePaths(paths) {
  if (!isObject(paths)) throw fail("E_SCHEMA", "ctx.paths is required");
  const resolved = {
    pipeline: canonicalFile(paths.pipeline, "pipeline"),
    history: canonicalFile(paths.history, "history"),
    journal: canonicalFile(paths.journal, "journal"),
  };
  const values = Object.values(resolved);
  if (new Set(values).size !== values.length) throw fail("E_PATH", "pipeline, history and journal must differ");
  return resolved;
}

function validateContext(ctx) {
  if (!isObject(ctx)) throw fail("E_SCHEMA", "ctx must be an object");
  if (typeof ctx.runId !== "string" || !RUN_ID_PATTERN.test(ctx.runId)) {
    throw fail("E_SCHEMA", "ctx.runId must be a run id");
  }
  if (!validDate(ctx.date)) throw fail("E_SCHEMA", "ctx.date must be an exact YYYY-MM-DD date");
  if (typeof ctx.readIndex !== "function") throw fail("E_SCHEMA", "ctx.readIndex callback is required");
  if (typeof ctx.identify !== "function") throw fail("E_SCHEMA", "ctx.identify callback is required");
  if (ctx.historyPolicy !== undefined && ctx.historyPolicy !== null && !isObject(ctx.historyPolicy)) {
    throw fail("E_SCHEMA", "ctx.historyPolicy must be an object or null");
  }
  if (ctx.replay !== undefined && typeof ctx.replay !== "boolean") {
    throw fail("E_SCHEMA", "ctx.replay must be a boolean");
  }
  if (ctx.onPhase !== undefined && typeof ctx.onPhase !== "function") {
    throw fail("E_SCHEMA", "ctx.onPhase must be a function");
  }
  if (ctx.now !== undefined && typeof ctx.now !== "function") {
    throw fail("E_SCHEMA", "ctx.now must be a function");
  }
  return ctx;
}

function validateJob(job, code) {
  try {
    validate("Job", job);
  } catch (error) {
    throw fail(code, `invalid Job: ${error.message}`, error);
  }
  return job;
}

function resolveJob(ctx, row, index) {
  let job = isObject(row.job) ? row.job : null;
  if (!job && typeof ctx.jobFor === "function") job = ctx.jobFor(row);
  if (!job && Array.isArray(ctx.jobs)) {
    job = ctx.jobs.find((candidate) => {
      try { return digest(candidate) === row.job_hash; } catch { return false; }
    }) ?? null;
  }
  if (!job && isObject(ctx.jobs) && Object.hasOwn(ctx.jobs, row.job_hash)) {
    job = ctx.jobs[row.job_hash];
  }
  if (!isObject(job)) throw fail("E_SCHEMA", `shortlist[${index}] needs a full Job (row.job or ctx.jobFor/ctx.jobs)`);
  validateJob(job, "E_SCHEMA");
  if (digest(job) !== row.job_hash) {
    throw fail("E_SCHEMA", `shortlist[${index}].job_hash does not match its Job digest`);
  }
  return job;
}

function validateShortlist(ctx, shortlist) {
  if (!Array.isArray(shortlist)) throw fail("E_SCHEMA", "shortlist must be an array");
  const rows = [];
  const hashes = new Set();
  for (let i = 0; i < shortlist.length; i++) {
    const row = shortlist[i];
    if (!isObject(row)) throw fail("E_SCHEMA", `shortlist[${i}] must be an object`);
    if (typeof row.job_hash !== "string" || !SHA256_PATTERN.test(row.job_hash)) {
      throw fail("E_SCHEMA", `shortlist[${i}].job_hash must be lowercase SHA-256`);
    }
    if (hashes.has(row.job_hash)) throw fail("E_SCHEMA", `duplicate shortlist job_hash ${row.job_hash}`);
    hashes.add(row.job_hash);
    const trackerId = row.tracker_id ?? null;
    if (trackerId !== null && (!Number.isInteger(trackerId) || trackerId < 1)) {
      throw fail("E_SCHEMA", `shortlist[${i}].tracker_id must be null or a positive integer`);
    }
    const job = resolveJob(ctx, row, i);
    rows.push({ job_hash: row.job_hash, job, tracker_id: trackerId });
  }
  return rows;
}

function exclusive(ctx) {
  if (typeof ctx.withCoordinatorLock === "function") return ctx.withCoordinatorLock;
  if (typeof ctx.withWriterLock === "function") return ctx.withWriterLock;
  if (isObject(ctx.lease) && typeof ctx.lease.realData === "string"
      && typeof ctx.lease.curatedLock === "string") {
    const { realData, curatedLock } = ctx.lease;
    return (fn) => withLease(realData, "curated", fn, { curatedLock });
  }
  throw fail("E_LOCK", "publish needs a coordinator lock or an explicit ATS/curated lease");
}

// --- journal -----------------------------------------------------------------

const JOURNAL_TYPES = new Set(["intent", "done"]);

function validateIntentRecord(record) {
  if (
    record.v !== 1 || record.type !== "intent" ||
    typeof record.attempt !== "string" || !ATTEMPT_PATTERN.test(record.attempt) ||
    typeof record.jobHash !== "string" || !SHA256_PATTERN.test(record.jobHash) ||
    !record.attempt.startsWith(`${record.jobHash}-`) ||
    !validDate(record.date) ||
    typeof record.marker !== "string" || record.marker !== markerFor(record.attempt) ||
    !isObject(record.job)
  ) {
    throw fail("E_JOURNAL", `journal intent ${String(record.attempt)} is not attributable`);
  }
  validateJob(record.job, "E_JOURNAL");
  if (digest(record.job) !== record.jobHash) {
    throw fail("E_JOURNAL", `journal intent ${record.attempt} has the wrong jobHash`);
  }
  if (postingKey(record.job.url) === "") {
    throw fail("E_JOURNAL", `journal intent ${record.attempt} has no posting URL`);
  }
}

/**
 * Validate the COMPLETE transition sequence before anything is persisted.
 * Catches wrong jobHash, done-before-intent and duplicate done, attempt and
 * marker collisions, and overlapping open intents for one posting.
 */
function validateJournal(records, runId) {
  const intents = new Map();
  const markers = new Set();
  const openByPosting = new Map();
  const attemptsByJob = new Map();
  for (const record of records) {
    if (!isObject(record) || !JOURNAL_TYPES.has(record.type) || record.v !== 1) {
      throw fail("E_JOURNAL", "journal record has unknown attribution");
    }
    if (record.runId !== runId) throw fail("E_JOURNAL", "journal record belongs to another run");
    if (record.type === "intent") {
      validateIntentRecord(record);
      const ordinal = Number(record.attempt.slice(record.jobHash.length + 1));
      const expected = (attemptsByJob.get(record.jobHash) ?? 0) + 1;
      if (ordinal !== expected) throw fail("E_JOURNAL", `attempt ${record.attempt} is out of order`);
      attemptsByJob.set(record.jobHash, ordinal);
      if (intents.has(record.attempt)) throw fail("E_JOURNAL", `attempt collision ${record.attempt}`);
      if (markers.has(record.marker)) throw fail("E_JOURNAL", `marker collision ${record.marker}`);
      const key = postingKey(record.job.url);
      if (openByPosting.has(key)) {
        throw fail("E_JOURNAL", `overlapping open intent for ${key}`);
      }
      intents.set(record.attempt, record);
      markers.add(record.marker);
      openByPosting.set(key, record.attempt);
      continue;
    }
    const intent = intents.get(record.attempt);
    if (!intent) throw fail("E_JOURNAL", `done ${String(record.attempt)} appears before its intent`);
    if (record.jobHash !== intent.jobHash) {
      throw fail("E_JOURNAL", `done ${record.attempt} has the wrong jobHash`);
    }
    if (openByPosting.get(postingKey(intent.job.url)) !== record.attempt) {
      throw fail("E_JOURNAL", `done ${record.attempt} is out of order or duplicated`);
    }
    if (typeof record.added !== "boolean") {
      throw fail("E_JOURNAL", `done ${record.attempt} has no added verdict`);
    }
    openByPosting.delete(postingKey(intent.job.url));
  }
}

function readJournal(file, runId) {
  const text = readText(file);
  if (text === null) return [];
  const records = [];
  const lines = text.split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (lines[i].trim() === "") continue;
    let record;
    try {
      record = JSON.parse(lines[i]);
    } catch (error) {
      throw fail("E_JOURNAL", `journal line ${i + 1} is not JSON`, error);
    }
    records.push(record);
  }
  validateJournal(records, runId);
  return records;
}

function appendRecord(file, records, record, runId) {
  // Validate the complete next state BEFORE the durable append.
  const next = [...records, record];
  validateJournal(next, runId);
  appendDurable(file, `${JSON.stringify(record)}\n`);
  records.push(record);
}

function nextAttempt(records, jobHash) {
  let count = 0;
  for (const record of records) {
    if (record.type === "intent" && record.jobHash === jobHash) count++;
  }
  return `${jobHash}-${count + 1}`;
}

// --- pipeline evidence -------------------------------------------------------

function noteOf(line) {
  const match = /\|\s*note:\s*([^|]*)$/.exec(line.trimEnd());
  return match ? match[1].trim() : "";
}

function markerLines(text, marker) {
  if (text === null) return [];
  return text.split("\n").filter((line) => {
    const trimmed = line.trim();
    return /^- \[[ xX]\]/.test(trimmed) && noteOf(trimmed) === marker;
  });
}

// Exact ownership evidence. More than one marker, or a marker on another
// posting, fails closed instead of guessing.
function markerEvidence(text, marker, expectedKey) {
  const lines = markerLines(text, marker);
  if (lines.length > 1) throw fail("E_OWNERSHIP", `marker ${marker} is ambiguous`);
  if (lines.length === 0) return null;
  const match = /^- \[[ xX]\]\s+(\S+)/.exec(lines[0].trim());
  if (!match || postingKey(match[1]) !== expectedKey) {
    throw fail("E_OWNERSHIP", `marker ${marker} belongs to another posting`);
  }
  return lines[0];
}

function pipelineKeys(text) {
  const keys = new Set();
  if (text === null) return keys;
  for (const line of text.split("\n")) {
    const match = /^\s*-\s*\[[ xX]\]\s+(\S+)/.exec(line);
    if (!match) continue;
    const key = postingKey(match[1]);
    if (key !== "") keys.add(key);
  }
  return keys;
}

function offerFor(job, marker) {
  const offer = {
    company: job.company,
    title: job.title,
    url: job.url,
    source: job.source,
    location: job.location ?? "",
    description: job.description ?? undefined,
    note: marker,
  };
  if (typeof job.postedAt === "string") {
    const posted = Date.parse(job.postedAt);
    if (Number.isFinite(posted)) offer.postedAt = posted;
  }
  // Only a proper employer requisition is authoritative enough for upstream.
  if (job.reqAuthority === "employer" && typeof job.req === "string" && job.req !== "") {
    offer.requisitionId = job.req;
  }
  return offer;
}

// --- index helpers -----------------------------------------------------------

function asIndex(value) {
  if (!isObject(value)) throw fail("E_SCHEMA", "readIndex must return {jobs,origins}");
  if (value.jobs !== undefined && !Array.isArray(value.jobs)) {
    throw fail("E_SCHEMA", "readIndex.jobs must be an array");
  }
  return {
    jobs: Array.isArray(value.jobs) ? value.jobs : [],
    origins: isObject(value.origins) ? value.origins : {},
  };
}

// Defensive tracker-only view: drop pending-only origins and their jobs, so a
// callback that forgets the option still cannot block repair on our own row.
// B11 returns raw Job objects with no job_hash field, so the origin key is the
// Job digest and must be recomputed here.
function trackerOnlyIndex(index) {
  const origins = {};
  const dropped = new Set();
  for (const [hash, origin] of Object.entries(index.origins)) {
    if (origin && origin.pending === true && origin.tracked !== true) dropped.add(hash);
    else origins[hash] = origin;
  }
  const jobs = index.jobs.filter((job) => {
    let hash;
    try { hash = digest(job); } catch { return true; }
    return !dropped.has(hash);
  });
  return { jobs, origins };
}

function mergedIndex(index, published) {
  // Keep the raw Job shape the index callback returned (B11 has no job_hash on
  // jobs); batch rows are appended as the same shape.
  return {
    jobs: [...index.jobs, ...published],
    origins: { ...index.origins },
  };
}

async function verdictOf(ctx, job, index, options) {
  const verdict = await ctx.identify(job, index, ctx, options);
  if (!isObject(verdict) || !ACTIONS.has(verdict.action)) {
    throw fail("E_SCHEMA", `identify returned an invalid verdict for ${job.url}`);
  }
  return verdict;
}

// --- recovery ----------------------------------------------------------------

function isClosed(records, attempt) {
  return records.some((record) => record.type === "done" && record.attempt === attempt);
}

function finish(ctx, paths, records, intent, added, reason) {
  appendRecord(paths.journal, records, {
    type: "done", v: 1, runId: ctx.runId, attempt: intent.attempt,
    jobHash: intent.jobHash, added, reason, at: ctx.now ? ctx.now() : nowIso(),
  }, ctx.runId);
}

async function recover(ctx, paths, records) {
  let repaired = 0;
  const intents = records.filter((record) => record.type === "intent");
  for (const intent of intents) {
    if (isClosed(records, intent.attempt)) continue;
    const key = postingKey(intent.job.url);
    const text = readText(paths.pipeline);
    const evidence = markerEvidence(text, intent.marker, key);
    if (evidence === null) {
      // Never infer our write from a plain URL. If someone else already has the
      // posting, close as ambiguous ownership without touching history.
      const reason = pipelineKeys(text).has(key) ? "ownership-ambiguous" : "not-published";
      finish(ctx, paths, records, intent, false, reason);
      continue;
    }
    // Our marked pending row exists. Recheck the TRACKER only (trackerOnly),
    // so the pending row itself cannot block the repair.
    const options = { phase: "repair", trackerOnly: true };
    let index = asIndex(await ctx.readIndex(ctx, paths, options));
    if (options.trackerOnly) index = trackerOnlyIndex(index);
    const verdict = await verdictOf(ctx, intent.job, index, options);
    if (verdict.action !== "keep") {
      finish(ctx, paths, records, intent, false, `tracker:${verdict.reason || verdict.action}`);
      continue;
    }
    // Upstream owns history TTL/policy and returns the number of rows it wrote.
    // Zero means an existing unrelated row pinned it: never credit that.
    const written = await appendToScanHistory([offerFor(intent.job, intent.marker)], intent.date, "added", {
      historyPath: paths.history,
      historyPolicy: ctx.historyPolicy,
    });
    if (written === 1) {
      repaired++;
      finish(ctx, paths, records, intent, true, "repaired");
    } else {
      finish(ctx, paths, records, intent, false, "history-not-added");
    }
  }
  return repaired;
}

// --- entry point -------------------------------------------------------------

export async function publish(ctx, shortlist) {
  validateContext(ctx);
  const rows = validateShortlist(ctx, shortlist);
  const runExclusive = exclusive(ctx);

  return runExclusive(async () => {
    const paths = resolvePaths(ctx.paths);
    const records = readJournal(paths.journal, ctx.runId);
    let repaired = 0;
    if (!ctx.replay) repaired = await recover(ctx, paths, records);

    const published = [];
    let added = 0;
    let skipped = 0;

    for (const item of rows) {
      const job = item.job;
      const key = postingKey(job.url);

      // A pipeline row is already-surfaced. This is a duplicate skip, never
      // ownership evidence for a repair.
      if (pipelineKeys(readText(paths.pipeline)).has(key)) {
        skipped++;
        continue;
      }

      // Per-row tracker recheck. Published batch rows are merged so aliases
      // converge within this call; the tracker itself is re-read every row.
      const writeOptions = { phase: "write", trackerOnly: false };
      const index = asIndex(await ctx.readIndex(ctx, paths, writeOptions));
      const verdict = await verdictOf(ctx, job, mergedIndex(index, published), writeOptions);
      if (verdict.action !== "keep") {
        skipped++;
        continue;
      }
      if (ctx.replay) {
        skipped++;
        continue;
      }

      const attempt = nextAttempt(records, item.job_hash);
      const marker = markerFor(attempt);
      const intent = {
        type: "intent", v: 1, runId: ctx.runId, date: ctx.date, attempt,
        jobHash: item.job_hash, job, marker, at: ctx.now ? ctx.now() : nowIso(),
      };
      // Intent first, validated as a complete transition before persistence.
      appendRecord(paths.journal, records, intent, ctx.runId);
      ctx.onPhase?.("intent", { attempt, marker });

      // Real upstream writer, canonical pipeline path, its own lock.
      const inserted = await appendToPipeline([offerFor(job, marker)], {
        pipelinePath: paths.pipeline,
        scanHistoryPath: paths.history,
        historyPolicy: ctx.historyPolicy,
      });
      const evidence = markerEvidence(readText(paths.pipeline), marker, key);
      if (inserted === 0) {
        if (evidence !== null) throw fail("E_OWNERSHIP", `marker ${marker} appeared without an insert`);
        finish(ctx, paths, records, intent, false, "pipeline-not-added");
        skipped++;
        continue;
      }
      if (evidence === null) {
        // Exact insertion evidence was lost: report a blocker, do not fabricate.
        throw fail("E_OWNERSHIP", `pipeline insert for ${marker} has no exact marker evidence`);
      }
      ctx.onPhase?.("pipeline", { attempt, marker });

      // Real upstream history writer, canonical history path, its own lock and
      // the upstream TTL/policy supplied by the caller.
      const written = await appendToScanHistory([offerFor(job, marker)], ctx.date, "added", {
        historyPath: paths.history,
        historyPolicy: ctx.historyPolicy,
      });
      ctx.onPhase?.("history", { attempt, marker, written });

      finish(ctx, paths, records, intent, true, written === 1 ? "published" : "published-history-exists");
      published.push(job);
      added++;
      ctx.onPhase?.("done", { attempt, marker });
    }
    return { added, repaired, skipped };
  });
}
