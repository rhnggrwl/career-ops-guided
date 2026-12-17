// Monthly public ATS directory acquisition (Wave B4).
//
// loadDirectories(ctx, sources?) -> Record<source, entries[]>
//
// Sources are the eight public directory sources scan-ats-full.mjs already
// walks. The dataset URL, parser and row validator are read from that upstream
// module rather than duplicated here, so a dataset/parser move in upstream is
// picked up instead of silently pinning a dead URL. Workable is deliberately
// absent: it has no company directory, only one XML feed, and is collected by
// the feed lane (B3/B6).
//
// PERIOD IDENTITY
// A cache lookup is stable for (epoch, source, dataset URL), never "newest
// global". ctx.epoch is the assigned directory unit's stable period (for
// example a monthly period key); it falls back to ctx.date only for
// compatibility. A snapshot key is deterministic from those identities plus
// its date/status/digest/reason:
//   <source>-<token(epoch)>-<token(url)>-<status>-<date>-<digest>-<token(reason)>
// under <ctx.cacheRoot|ctx.root>/directories/ via A2's immutable store.put.
// The deterministic key plus a per-(source,epoch,dataset) kernel flock gives
// one canonical fresh winner and prevents duplicate cold downloads. The lock
// file is private, no-follow, never unlinked; its descriptor is held until the
// work finishes, so process death releases the lock in the kernel.
//
// NORMAL
//   * a fresh snapshot for the exact period is a cache hit: zero requests,
//     including resume/repeated same-period calls.
//   * a stale snapshot is not completion; the snapshot is retried. A successful
//     retry records fresh. A failed retry keeps returning the recorded stale
//     snapshot (with its recorded status/reason), it does not become fresh.
//   * no exact snapshot: fetch; on outage carry forward the newest prior
//     snapshot for the same source/dataset as a NEW stale snapshot for the
//     requested period, so replay preserves the outage. With nothing to carry
//     forward the call is E_DIRECTORY.
//
// REPLAY
//   * ctx.replay / ctx.cacheOnly / ctx.mode==='replay' issues zero requests and
//     requires the exact period. It never falls back to another period.
//   * Every source needs an exact pin: ctx.snapshots[source] = key|digest|
//     {key|digest}. A scalar ctx.snapshot is accepted only when exactly one
//     source was requested. Missing pins or missing snapshots are E_DIRECTORY;
//     replay never chooses an oldest/current snapshot by itself.
//
// Rows are normalized only through upstream SOURCES[source].toEntry; unusable
// rows are dropped and an empty result is E_DIRECTORY. Supported upstream row
// shapes are preserved (slug strings, Workday "tenant|instance|site" triples
// with exactly three non-empty parts, Paylocity {guid,name,...} objects).
//
// Every returned array carries a non-enumerable frozen `snapshot` metadata
// object:
//   {source,url,epoch,date,status,stale,reason,digest,count,key,fallbackFrom}
// `key` is the snapshot key usable as a replay pin. The result also carries a
// non-enumerable `snapshots` map of the same objects.

import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

import { SOURCES as UPSTREAM_SOURCES } from "../../career-ops/scan-ats-full.mjs";
import { digest, get, put } from "./store.mjs";

const CACHE_NAMESPACE = "directories";
const SNAPSHOT_VERSION = 1;
const UPSTREAM_NAMES = Object.freeze([
  "greenhouse", "lever", "ashby", "workday", "icims", "bamboohr", "paylocity", "join",
]);
const DATE_PATTERN = /^\d{4}-\d{2}-\d{2}$/;
const GUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const UA = "career-ops-ingest/1.0 (offline directory acquisition)";
const DEFAULT_TIMEOUT_MS = 30_000;
const DEFAULT_LOCK_WAIT_MS = 120_000;
const LOCK_POLL_MS = 20;
const SNAPSHOT_FIELDS = Object.freeze([
  "v", "source", "url", "epoch", "date", "status", "reason",
  "digest", "count", "entries", "fallback",
]);
const FALLBACK_FIELDS = Object.freeze(["key", "source", "epoch", "date", "digest"]);

export class DirectoryError extends Error {
  constructor(message, cause) {
    super(`E_DIRECTORY: ${message}`);
    this.name = "DirectoryError";
    this.code = "E_DIRECTORY";
    if (cause !== undefined) this.cause = cause;
  }
}

function fail(source, message, cause) {
  return new DirectoryError(source ? `${source}: ${message}` : message, cause);
}

function token(value) {
  return createHash("sha256").update(value, "utf8").digest("hex").slice(0, 16);
}

function parseJsonDirectory(text) {
  let value;
  try {
    value = JSON.parse(text);
  } catch (cause) {
    throw new Error("directory is not valid JSON", { cause });
  }
  if (!Array.isArray(value)) throw new Error("directory JSON is not an array");
  return value;
}

function buildSources() {
  const out = {};
  for (const name of UPSTREAM_NAMES) {
    const upstream = UPSTREAM_SOURCES?.[name];
    if (!upstream || typeof upstream.dataset !== "string" || upstream.dataset.length === 0) {
      throw new Error(`upstream scan-ats-full has no dataset for ${name}`);
    }
    if (typeof upstream.toEntry !== "function") {
      throw new Error(`upstream scan-ats-full has no toEntry for ${name}`);
    }
    out[name] = Object.freeze({
      name,
      url: upstream.dataset,
      text: typeof upstream.parseDataset === "function",
      parse: typeof upstream.parseDataset === "function" ? upstream.parseDataset : parseJsonDirectory,
      toEntry: upstream.toEntry,
    });
  }
  return Object.freeze(out);
}

export const DIRECTORY_SOURCES = buildSources();
export const DIRECTORY_SOURCE_NAMES = Object.freeze(Object.keys(DIRECTORY_SOURCES));

function accepts(descriptor, entry) {
  try {
    return Boolean(descriptor.toEntry(entry));
  } catch {
    return false;
  }
}

function workdayParts(value) {
  if (typeof value !== "string") return null;
  const parts = value.split("|");
  if (parts.length !== 3 || parts.some((part) => part.length === 0)) return null;
  return parts;
}

function normalizeEntry(descriptor, entry) {
  if (descriptor.name === "paylocity") {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) return null;
    const guid = typeof entry.guid === "string" ? entry.guid.trim() : "";
    if (!GUID_RE.test(guid)) return null;
    const row = Object.freeze({ ...entry, guid });
    return accepts(descriptor, row) ? row : null;
  }
  if (typeof entry !== "string") return null;
  const value = entry.trim();
  if (value.length === 0) return null;
  // Workday entries are exactly tenant|instance|site; enforce that shape
  // before upstream toEntry sees them.
  if (descriptor.name === "workday" && workdayParts(value) === null) return null;
  return accepts(descriptor, value) ? value : null;
}

function normalizeEntries(source, raw) {
  if (!Array.isArray(raw)) throw new Error("parser did not return an array");
  const descriptor = DIRECTORY_SOURCES[source];
  const entries = [];
  for (const entry of raw) {
    const normalized = normalizeEntry(descriptor, entry);
    if (normalized !== null) entries.push(normalized);
  }
  if (entries.length === 0) throw new Error("directory has no usable entries");
  return Object.freeze(entries);
}

function entriesUsable(source, entries) {
  if (!Array.isArray(entries) || entries.length === 0) return false;
  const descriptor = DIRECTORY_SOURCES[source];
  for (const entry of entries) {
    if (source === "paylocity") {
      if (entry === null || typeof entry !== "object" || Array.isArray(entry)) return false;
      const guid = typeof entry.guid === "string" ? entry.guid.trim() : "";
      if (!GUID_RE.test(guid) || entry.guid !== guid) return false;
      if (!accepts(descriptor, entry)) return false;
    } else {
      if (typeof entry !== "string" || entry.length === 0 || entry.trim() !== entry) return false;
      if (source === "workday" && workdayParts(entry) === null) return false;
      if (!accepts(descriptor, entry)) return false;
    }
  }
  return true;
}

function resolveRoot(ctx) {
  if (ctx === null || typeof ctx !== "object") throw fail(null, "ctx is required");
  const root = ctx.cacheRoot ?? ctx.root;
  if (typeof root !== "string" || root.length === 0) {
    throw fail(null, "ctx.cacheRoot or ctx.root is required");
  }
  return path.resolve(root);
}

function normalizeSources(sources) {
  if (sources === undefined || sources === null) return DIRECTORY_SOURCE_NAMES;
  if (!Array.isArray(sources)) throw fail(null, "sources must be an array");
  if (sources.length === 0) return Object.freeze([]);
  const seen = new Set();
  for (const source of sources) {
    if (typeof source !== "string" || source.length === 0) {
      throw fail(null, "source names must be non-empty strings");
    }
    if (source === "workable") {
      throw fail(source, "Workable has no public directory; its feed is a separate lane");
    }
    if (!Object.hasOwn(DIRECTORY_SOURCES, source)) {
      throw fail(source, "unknown directory source");
    }
    if (seen.has(source)) throw fail(source, "duplicate source");
    seen.add(source);
  }
  return sources;
}

function readNow(ctx) {
  const value = typeof ctx.now === "function" ? ctx.now() : Date.now();
  if (!Number.isFinite(value) || value < 0) throw fail(null, "ctx.now() must return epoch ms");
  return Math.floor(value);
}

function readEpoch(ctx, epochMs) {
  const value = ctx.epoch ?? ctx.period ?? ctx.date ?? new Date(epochMs).toISOString().slice(0, 10);
  if (typeof value !== "string" || value.length === 0) {
    throw fail(null, "ctx.epoch must be a non-empty stable period string");
  }
  return value;
}

function readDate(ctx, epochMs) {
  const value = ctx.date ?? new Date(epochMs).toISOString().slice(0, 10);
  if (!validDate(value)) {
    throw fail(null, `invalid ctx.date ${String(value)}`);
  }
  return value;
}

function validDate(value) {
  if (typeof value !== "string" || !DATE_PATTERN.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00Z`);
  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value;
}

function messageOf(error) {
  return String(error && error.message ? error.message : error);
}

function acceptFor(descriptor) {
  return descriptor.text ? "application/xml,text/xml,*/*" : "application/json";
}

async function download(descriptor, ctx) {
  const fetchFn = ctx.fetch ?? globalThis.fetch;
  if (typeof fetchFn !== "function") throw new Error("fetch is not available");
  const timeoutMs = Number.isInteger(ctx.timeoutMs) && ctx.timeoutMs > 0
    ? ctx.timeoutMs
    : DEFAULT_TIMEOUT_MS;
  const init = {
    headers: { accept: acceptFor(descriptor), "user-agent": UA },
    signal: typeof AbortSignal?.timeout === "function" ? AbortSignal.timeout(timeoutMs) : undefined,
  };
  const response = await fetchFn(descriptor.url, init);
  if (response === null || typeof response !== "object") {
    throw new Error("fetch returned no response");
  }
  const ok = response.ok === true
    || (response.ok === undefined && response.status >= 200 && response.status < 300);
  if (!ok) throw new Error(`HTTP ${response.status ?? "unknown"}`);
  if (typeof response.text !== "function") throw new Error("response has no text()");
  const body = await response.text();
  if (typeof body !== "string") throw new Error("response body is not text");
  return normalizeEntries(descriptor.name, await descriptor.parse(body));
}

function snapshotKey({ source, epoch, url, status, date, reason, digest: contentDigest }) {
  return [
    source, token(epoch), token(url), status, date, contentDigest, token(reason ?? ""),
  ].join("-");
}

function keyPattern(source) {
  return new RegExp(`^${source}-([0-9a-f]{16})-([0-9a-f]{16})-(fresh|stale)-`
    + "(\\d{4}-\\d{2}-\\d{2})-([0-9a-f]{64})-([0-9a-f]{16})\\.json$");
}

function parseKey(source, name) {
  const match = keyPattern(source).exec(name);
  if (!match) return null;
  return {
    key: name.slice(0, -5),
    source,
    epochToken: match[1],
    datasetToken: match[2],
    status: match[3],
    date: match[4],
    digest: match[5],
    reasonToken: match[6],
  };
}

function listKeys(root, source, datasetToken, epochToken) {
  const directory = path.join(root, CACHE_NAMESPACE);
  let names;
  try {
    names = fs.readdirSync(directory);
  } catch (error) {
    if (error && (error.code === "ENOENT" || error.code === "ENOTDIR")) return [];
    throw fail(source, `cannot list cache (${error?.code ?? "unknown"})`, error);
  }
  const out = [];
  for (const name of names) {
    const parsed = parseKey(source, name);
    if (parsed === null) continue;
    if (parsed.datasetToken !== datasetToken) continue;
    if (epochToken !== undefined && parsed.epochToken !== epochToken) continue;
    out.push(parsed);
  }
  out.sort((a, b) => a.date.localeCompare(b.date) || a.key.localeCompare(b.key));
  return out;
}

function isPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function validFallback(value) {
  if (value === null) return true;
  if (!isPlainObject(value)) return false;
  if (Object.keys(value).length !== FALLBACK_FIELDS.length) return false;
  for (const field of FALLBACK_FIELDS) {
    if (!Object.hasOwn(value, field)) return false;
  }
  return typeof value.key === "string" && value.key.length > 0
    && typeof value.source === "string" && value.source.length > 0
    && typeof value.epoch === "string" && value.epoch.length > 0
    && validDate(value.date)
    && typeof value.digest === "string" && /^[0-9a-f]{64}$/.test(value.digest);
}

function validSnapshot(value, parsed, { source, url, epoch }) {
  if (!isPlainObject(value)) return false;
  if (Object.keys(value).length !== SNAPSHOT_FIELDS.length) return false;
  for (const field of SNAPSHOT_FIELDS) {
    if (!Object.hasOwn(value, field)) return false;
  }
  if (value.v !== SNAPSHOT_VERSION) return false;
  if (value.source !== source || value.source !== parsed.source) return false;
  if (typeof value.url !== "string" || value.url !== url) return false;
  if (token(value.url) !== parsed.datasetToken) return false;
  if (typeof value.epoch !== "string" || value.epoch.length === 0) return false;
  if (token(value.epoch) !== parsed.epochToken) return false;
  if (epoch !== undefined && value.epoch !== epoch) return false;
  if (value.status !== parsed.status || !["fresh", "stale"].includes(value.status)) return false;
  if (!validDate(value.date) || value.date !== parsed.date) return false;
  if (typeof value.digest !== "string" || value.digest !== parsed.digest) return false;
  if (value.reason !== null && typeof value.reason !== "string") return false;
  if (token(value.reason ?? "") !== parsed.reasonToken) return false;
  if (!Number.isInteger(value.count) || value.count !== value.entries?.length) return false;
  try {
    if (digest(value.entries) !== value.digest) return false;
  } catch {
    return false;
  }
  if (!entriesUsable(source, value.entries)) return false;
  if (value.status === "fresh" && value.reason !== null) return false;
  if (value.status === "stale"
      && (typeof value.reason !== "string" || value.reason.length === 0)) return false;
  return validFallback(value.fallback);
}

function readCandidates(root, keys, expected) {
  const out = [];
  for (const parsed of keys) {
    let value;
    try {
      value = get(root, CACHE_NAMESPACE, parsed.key);
    } catch (error) {
      if (error && (error.code === "E_CORRUPT" || error.code === "E_PATH")) continue;
      throw fail(expected.source, `cannot read cached snapshot (${error?.code ?? "unknown"})`, error);
    }
    if (validSnapshot(value, parsed, expected)) out.push({ key: parsed, value });
  }
  return out;
}

function exactCandidates(root, descriptor, epoch) {
  const keys = listKeys(root, descriptor.name, token(descriptor.url), token(epoch));
  return readCandidates(root, keys, {
    source: descriptor.name,
    url: descriptor.url,
    epoch,
  });
}

function priorCandidates(root, descriptor) {
  const keys = listKeys(root, descriptor.name, token(descriptor.url));
  return readCandidates(root, keys, {
    source: descriptor.name,
    url: descriptor.url,
  });
}

function persist(root, descriptor, entries, { epoch, date, status, reason, fallback }) {
  const contentDigest = digest(entries);
  const snapshot = Object.freeze({
    v: SNAPSHOT_VERSION,
    source: descriptor.name,
    url: descriptor.url,
    epoch,
    date,
    status,
    reason,
    digest: contentDigest,
    count: entries.length,
    entries,
    fallback,
  });
  const key = snapshotKey({
    source: descriptor.name,
    epoch,
    url: descriptor.url,
    status,
    date,
    reason,
    digest: contentDigest,
  });
  put(root, CACHE_NAMESPACE, key, snapshot);
  return { key: {
    key,
    source: descriptor.name,
    epochToken: token(epoch),
    datasetToken: token(descriptor.url),
    status,
    date,
    digest: contentDigest,
    reasonToken: token(reason ?? ""),
  }, value: snapshot };
}

const sleep = (ms) => new Promise((resolve) => {
  setTimeout(resolve, ms);
});

function openLockFile(file) {
  let stat;
  try {
    stat = fs.lstatSync(file);
  } catch (error) {
    if (error && error.code !== "ENOENT") {
      throw fail(null, `cannot stat collection lock (${error.code})`, error);
    }
    stat = null;
  }
  if (stat && !stat.isFile()) {
    throw fail(null, "collection lock is not a regular file");
  }
  let fd;
  try {
    fd = fs.openSync(
      file,
      fs.constants.O_RDWR | fs.constants.O_CREAT | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK,
      0o600,
    );
  } catch (error) {
    throw fail(null, `cannot open collection lock (${error?.code ?? "unknown"})`, error);
  }
  try {
    if (!fs.fstatSync(fd).isFile()) {
      throw fail(null, "collection lock is not a regular file");
    }
  } catch (error) {
    fs.closeSync(fd);
    if (error instanceof DirectoryError) throw error;
    throw fail(null, `cannot stat collection lock (${error?.code ?? "unknown"})`, error);
  }
  return fd;
}

// Lock an inherited descriptor through flock(1). The lock lives on the open
// file description, so it remains held by this process after the helper exits
// and is released only when this descriptor closes (including process death).
function flockFd(fd) {
  return new Promise((resolve) => {
    const stdio = new Array(fd + 1).fill("ignore");
    stdio[1] = "ignore";
    stdio[2] = "pipe";
    stdio[fd] = fd;
    let stderr = "";
    let child;
    try {
      child = spawn("flock", ["-n", String(fd)], { stdio });
    } catch {
      resolve({ state: "unprovable", reason: "flock could not start" });
      return;
    }
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.once("error", () => resolve({ state: "unprovable", reason: "flock unavailable" }));
    child.once("close", (code) => {
      if (code === 0) resolve({ state: "free" });
      else if (code === 1) resolve({ state: "busy" });
      else resolve({ state: "unprovable", reason: stderr.trim() || `flock exit ${code}` });
    });
  });
}

// One kernel flock per (root, source, epoch, dataset). The canonical lock file
// is private, opened no-follow as a regular file, never unlinked, and its
// descriptor is held until the work finishes. Busy is bounded by lockWaitMs.
// A dead owner releases the lock in the kernel; no waiter steals a live owner.
async function withCollectionLock(root, descriptor, epoch, ctx, fn) {
  let directory;
  try {
    directory = path.join(root, "locks");
    fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
    directory = fs.realpathSync(directory);
  } catch (error) {
    throw fail(descriptor.name, `cannot create lock directory (${error?.code ?? "unknown"})`, error);
  }
  const file = path.join(directory,
    `${descriptor.name}-${token(epoch)}-${token(descriptor.url)}.lock`);
  const fd = openLockFile(file);
  const waitMs = Number.isInteger(ctx.lockWaitMs) && ctx.lockWaitMs >= 0
    ? ctx.lockWaitMs
    : DEFAULT_LOCK_WAIT_MS;
  const deadline = Date.now() + waitMs;
  try {
    for (;;) {
      const locked = await flockFd(fd);
      if (locked.state === "free") break;
      if (locked.state !== "busy") {
        throw fail(descriptor.name,
          `cannot prove collection lock: ${locked.reason || "unknown"}`);
      }
      if (Date.now() >= deadline) {
        throw fail(descriptor.name, `collection lock busy for period ${epoch}`);
      }
      await sleep(LOCK_POLL_MS);
    }
    return await fn();
  } finally {
    try { fs.closeSync(fd); } catch { /* best effort; close releases flock */ }
  }
}

function freshWinner(exact) {
  return exact.find((candidate) => candidate.value.status === "fresh") ?? null;
}

function staleWinner(exact) {
  return exact.find((candidate) => candidate.value.status === "stale") ?? null;
}

async function resolveNormal(root, descriptor, ctx, epoch, date) {
  const initial = exactCandidates(root, descriptor, epoch);
  const completed = freshWinner(initial);
  if (completed) return completed; // completed period: zero requests, resume included.
  const before = new Set(initial.map((candidate) => candidate.key.key));

  return withCollectionLock(root, descriptor, epoch, ctx, async () => {
    const exact = exactCandidates(root, descriptor, epoch);
    const fresh = freshWinner(exact);
    if (fresh) return fresh;
    const stale = staleWinner(exact);
    // A predecessor that finished while we waited published a new terminal
    // event (fresh above, stale here); do not repeat its request. If it died
    // before publishing, no new key exists and the outstanding request is ours
    // to finish, even when contention was observed.
    const publishedDuringWait = exact.some((candidate) => !before.has(candidate.key.key));
    if (stale && publishedDuringWait) return stale;

    try {
      const entries = await download(descriptor, ctx);
      return persist(root, descriptor, entries, {
        epoch, date, status: "fresh", reason: null, fallback: null,
      });
    } catch (error) {
      if (stale) return stale; // recorded outage stays stale; retried, not completed.
      // Only carry forward a snapshot from the requested day or earlier. A later
      // period must never leak backwards through an outage fallback.
      const prior = priorCandidates(root, descriptor)
        .filter((candidate) => candidate.value.date <= date)
        .at(-1);
      if (!prior) {
        throw fail(descriptor.name,
          `refresh failed and no snapshot exists for period ${epoch}: ${messageOf(error)}`, error);
      }
      const fallback = Object.freeze({
        key: prior.key.key,
        source: prior.value.source,
        epoch: prior.value.epoch,
        date: prior.value.date,
        digest: prior.value.digest,
      });
      return persist(root, descriptor, prior.value.entries, {
        epoch, date, status: "stale", reason: messageOf(error), fallback,
      });
    }
  });
}

function resolveReplay(root, descriptor, epoch, pin) {
  const exact = exactCandidates(root, descriptor, epoch);
  if (exact.length === 0) {
    throw fail(descriptor.name, `no cached snapshot for replay period ${epoch}`);
  }
  return pinned(exact, pin, descriptor, epoch);
}

function resolvePins(ctx, names) {
  if (names.length === 0) return {};
  const bySource = ctx.snapshots;
  const scalar = ctx.snapshot;
  if (bySource !== undefined && bySource !== null) {
    if (!isPlainObject(bySource)) {
      throw fail(null, "ctx.snapshots must be an object keyed by source");
    }
    if (scalar !== undefined && scalar !== null) {
      throw fail(null, "use either ctx.snapshots or ctx.snapshot, not both");
    }
    const pins = {};
    for (const name of names) {
      if (!Object.hasOwn(bySource, name)) {
        throw fail(name, "replay requires an exact snapshot pin for every source");
      }
      pins[name] = bySource[name];
    }
    return pins;
  }
  if (scalar !== undefined && scalar !== null) {
    if (names.length !== 1) {
      throw fail(null,
        "scalar ctx.snapshot is only valid for one captured source; use ctx.snapshots");
    }
    return { [names[0]]: scalar };
  }
  throw fail(null, "replay requires ctx.snapshots pins or a single-source ctx.snapshot");
}

function pinned(candidates, pin, descriptor, epoch) {
  let value = pin;
  if (isPlainObject(value)) {
    if (typeof value.source === "string" && value.source !== descriptor.name) {
      throw fail(descriptor.name, `snapshot pin belongs to ${value.source}`);
    }
    if (typeof value.epoch === "string" && value.epoch !== epoch) {
      throw fail(descriptor.name, `snapshot pin belongs to period ${value.epoch}`);
    }
    if (typeof value.key === "string") value = value.key;
    else if (typeof value.digest === "string") value = value.digest;
  }
  if (typeof value !== "string" || value.length === 0) {
    throw fail(descriptor.name, "snapshot pin must be an exact key or digest");
  }
  const key = value.endsWith(".json") ? value.slice(0, -5) : value;
  const byKey = candidates.find((candidate) => candidate.key.key === key);
  if (byKey) return byKey;
  const byDigest = candidates.filter((candidate) => candidate.key.digest === key);
  if (byDigest.length === 1) return byDigest[0];
  if (byDigest.length > 1) {
    throw fail(descriptor.name, `pinned digest ${value} is ambiguous in period ${epoch}`);
  }
  throw fail(descriptor.name, `pinned snapshot ${value} is not present in period ${epoch}`);
}

function metadata(selected) {
  const value = selected.value;
  return Object.freeze({
    source: value.source,
    url: value.url,
    epoch: value.epoch,
    date: value.date,
    status: value.status,
    stale: value.status === "stale",
    reason: value.reason,
    digest: value.digest,
    count: value.count,
    key: selected.key.key,
    fallbackFrom: value.fallback,
  });
}

/**
 * Load (and in normal mode refresh) the public directory snapshots.
 * @param {object} ctx — {root|cacheRoot, epoch, date?, now?, fetch?, timeoutMs?,
 *   lockWaitMs?, replay?, resume?, cacheOnly?, mode?,
 *   snapshots?, snapshot?} Replay needs ctx.snapshots[source] for every
 *   requested source; scalar ctx.snapshot only for one source.
 * @param {string[]|undefined} sources — defaults to all eight non-Workable dirs.
 * @returns {Promise<Record<string, string[]|object[]>>}
 */
export async function loadDirectories(ctx, sources) {
  const root = resolveRoot(ctx);
  const names = normalizeSources(sources);
  const epochMs = readNow(ctx);
  const epoch = readEpoch(ctx, epochMs);
  const date = readDate(ctx, epochMs);
  const replay = ctx.replay === true || ctx.cacheOnly === true || ctx.mode === "replay";
  const pins = replay ? resolvePins(ctx, names) : null;

  const result = {};
  const snapshots = {};

  for (const name of names) {
    const descriptor = DIRECTORY_SOURCES[name];
    const selected = replay
      ? resolveReplay(root, descriptor, epoch, pins[name])
      : await resolveNormal(root, descriptor, ctx, epoch, date);
    const meta = metadata(selected);
    const entries = selected.value.entries.slice();
    Object.defineProperty(entries, "snapshot", { value: meta, enumerable: false });
    result[name] = entries;
    snapshots[name] = meta;
  }

  Object.defineProperty(result, "snapshots", {
    value: Object.freeze(snapshots),
    enumerable: false,
  });
  return Object.freeze(result);
}
