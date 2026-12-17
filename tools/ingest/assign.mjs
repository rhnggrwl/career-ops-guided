/**
 * assign.mjs — pure host/period assignment for native collection.
 *
 *   assign({boards,directories,completed,date,config}) -> Unit[]
 *
 * Due work for the effective local day `date`:
 *
 *   - daily sources (config.native.groups.daily) are always due;
 *   - weekly sources are due until every target board has been collected in
 *     the current Sunday-start week;
 *   - the monthly pass is due until every directory has a valid fresh
 *     current-month snapshot AND every full-cohort board has been collected
 *     this month. Monthly native work is built only from a valid snapshot plus
 *     resolved targets; a missing/stale/invalid snapshot stays incomplete,
 *     emits a refresh unit, and leaves that source on its daily/weekly cadence
 *     so no work is dropped and no board is duplicated.
 *
 * Directory snapshot interface (B4 `loadDirectories`):
 *   directories[source]                       entries array
 *   directories[source].snapshot              non-enumerable metadata
 *   directories.snapshots[source]             non-enumerable metadata map
 * Metadata: {source,url,epoch,date,status,stale,reason,digest,count,key,
 * fallbackFrom}. Only status "fresh" is usable; digest is the store digest of
 * the entries, date must fall in the current calendar month and not be in the
 * future, and count must equal entries.length. Missing/stale/invalid metadata
 * leaves the monthly period incomplete.
 *
 * Feed Unit extension (C1/schema note): Workable feed Units carry an additive
 * top-level `targetCompanies: string[] | null` metadata field (null for the
 * full monthly feed, sorted resolved companies for daily/weekly feeds). It is
 * included in the feed unit's inputHash. The Unit contract in contracts.mjs is
 * intentionally unchanged; C1/schema must preserve this extension.
 *
 * Shards are frozen over the full cohort before any subtraction: ids include
 * a cohort digest, so a remaining shard can never alias a completed unit from
 * a different cohort. Subtraction is per board and requires compatible
 * cadence + period + window + per-board input hash. Monthly accounting spans
 * days within the month; weekly spans the Sunday-start week; daily is same-day.
 *
 * Workable is one feed unit. Daily/weekly feeds pin `targetCompanies`; the
 * monthly feed pins null (full board set). Monthly wins an overlap, so a run
 * never emits two feeds.
 *
 * Duplicate (source, board) input raises E_BOARD_OVERLAP; so do two directory
 * rows that canonicalize to one board but disagree. Distinct aliases that only
 * share a possible host (e.g. iCIMS "acme"/"careers-acme") are preserved in
 * one component. A key that cannot be mapped without guessing, or a host
 * claimed by two units, raises E_HOST_OVERLAP.
 *
 * INCREMENTAL WINDOWS (opt-in, checkpoint/catch-up reporting only)
 *   No provider's narrower date seam is proven at runtime, so enabled
 *   incremental mode never narrows below the fixed `lookbackDays` baseline.
 *   User-configured source names are recorded as ignored; they do not grant a
 *   capability. The feature uses normal scanner enumeration and tracks durable
 *   checkpoints for catch-up reporting.
 *
 *   A compatible checkpoint whose required range exceeds the baseline is never
 *   silently clamped: the monthly lane reconciles at least the required range
 *   up to `maxCatchupDays`. If the range is unsafe or monthly work is not
 *   available, the window detail records the uncovered interval and
 *   `advance:false`; the coordinator must mark the run partial and must not
 *   advance that board's checkpoint. A shard is handed the widest window any of
 *   its kept boards needs. Windows are per board; `assign()` exposes the details
 *   on the returned array as a non-enumerable `.incremental` property.
 *
 *   The window is a coverage/catch-up window, not a promise of fewer HTTP
 *   requests or exhaustive pages/current listings. `--include-undated` keeps
 *   current undated listings; a late post whose provider date is older than the
 *   overlap is only re-covered by the periodic monthly baseline.
 */

import { readConfig, validate } from "./contracts.mjs";
import { digest } from "./store.mjs";
import {
  DATASET_URLS, SOURCES, WORKABLE_FEED_URL, boardEntry,
} from "../../coverage/manifest/build-manifest.mjs";

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const SHA256_RE = /^[0-9a-f]{64}$/;
const NATIVE_SOURCES = new Set(SOURCES.filter((source) => source !== "workable"));
const CADENCE_RANK = { daily: 1, weekly: 2, monthly: 3 };
const FEED_HOST = new URL(WORKABLE_FEED_URL).hostname.toLowerCase();

function failure(code, message) {
  const err = new Error(`${code}: ${message}`);
  err.code = code;
  return err;
}
function utf8Compare(a, b) {
  return Buffer.compare(Buffer.from(String(a), "utf8"), Buffer.from(String(b), "utf8"));
}
const uniqueSorted = (values) => [...new Set(values)].sort(utf8Compare);

function canonicalJson(value) {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    return `{${Object.keys(value).sort(utf8Compare)
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

const boardIdentity = (source, key) =>
  (source === "paylocity" ? String(key).toLowerCase() : String(key));
const boardId = (board) => `${board.source}\u0000${board.key}`;

function entryIdentity(source, entry) {
  if (typeof entry === "string") return boardIdentity(source, entry);
  if (entry !== null && typeof entry === "object") {
    const key = entry.guid ?? entry.key ?? entry.board ?? entry.value;
    if (key !== undefined) return boardIdentity(source, key);
  }
  return canonicalJson(entry);
}

/** Per-board material pin used by completion accounting. */
function boardInputHash(source, entry) {
  return digest({ source, board: entryIdentity(source, entry) });
}

// Stable checkpoint identity used by the coordinator's durable map.
export function boardCheckpointKey(source, entry) {
  return `${source}\u0000${entryIdentity(source, entry)}`;
}
export function boardIdentityOf(source, entry) {
  return entryIdentity(source, entry);
}
export function boardWindowHash(source, entry) {
  return boardInputHash(source, entry);
}

const DAY_MS = 86_400_000;
const HOUR_MS = 3_600_000;

function clockMs(value) {
  if (value === null || value === undefined) return null;
  const ms = typeof value === "number" ? value : Date.parse(String(value));
  return Number.isFinite(ms) ? ms : null;
}

function incrementalPolicy(config) {
  const raw = config?.native?.incremental;
  const requestedSources = Array.isArray(raw?.sources) ? raw.sources : [];
  return {
    enabled: raw?.enabled === true,
    overlapHours: Number.isInteger(raw?.overlapHours) ? raw.overlapHours : 48,
    maxCatchupDays: Number.isInteger(raw?.maxCatchupDays) ? raw.maxCatchupDays : 90,
    // No provider's narrower date seam is proven at runtime. User-configured
    // source names are recorded but never grant the capability to narrow.
    requestedSources: uniqueSorted(requestedSources),
    sources: new Set(),
  };
}

/**
 * The effective window for one board in one cadence scope. Baseline is always
 * the lower bound of coverage; a checkpoint can only narrow it, never widen
 * past `lookbackDays`. Monthly passes stay full (the periodic wider refresh).
 */
function boardWindow(board, scope, context) {
  const baselineDays = context.lookback(scope);
  const detail = {
    source: board.source, board: board.key, scope,
    baselineDays, windowDays: baselineDays, reason: "baseline", advance: true,
    ignoredSource: context.incremental.requestedSources.includes(board.source),
  };
  const monthly = scope === "monthly";
  if (!context.incremental.enabled) {
    detail.reason = monthly ? "monthly-full-refresh" : "incremental-disabled";
    return detail;
  }
  if (context.windowStartMs === null) {
    detail.reason = monthly ? "monthly-full-refresh" : "no-window-start";
    return detail;
  }
  const checkpoint = context.checkpoints?.[boardCheckpointKey(board.source, board.entry)];
  if (checkpoint === null || typeof checkpoint !== "object") {
    detail.reason = monthly ? "monthly-full-refresh" : "first-coverage";
    return detail;
  }
  if (checkpoint.source !== board.source
    || checkpoint.boardHash !== boardInputHash(board.source, board.entry)) {
    detail.reason = monthly ? "monthly-full-refresh" : "incompatible-checkpoint";
    return detail;
  }
  const atMs = clockMs(checkpoint.at);
  if (atMs === null) {
    detail.reason = monthly ? "monthly-full-refresh" : "invalid-checkpoint";
    return detail;
  }
  const ageMs = context.windowStartMs - atMs;
  if (ageMs < 0) {
    detail.reason = monthly ? "monthly-full-refresh" : "clock-skew";
    return detail;
  }
  const overlapMs = context.incremental.overlapHours * HOUR_MS;
  const needed = Math.max(1, Math.ceil((ageMs + overlapMs) / DAY_MS));
  if (monthly) {
    if (needed <= baselineDays) {
      return {
        ...detail, windowDays: baselineDays, reason: "monthly-full-refresh",
        checkpointAt: checkpoint.at, requiredDays: needed,
      };
    }
    if (needed <= context.incremental.maxCatchupDays) {
      return {
        ...detail, windowDays: needed, reason: "monthly-catchup",
        checkpointAt: checkpoint.at, requiredDays: needed,
      };
    }
    return {
      ...detail,
      windowDays: baselineDays,
      reason: "catchup-unsafe",
      checkpointAt: checkpoint.at,
      requiredDays: needed,
      uncoveredDays: Math.max(0, needed - baselineDays),
      uncoveredFrom: new Date(Math.max(0, atMs - overlapMs)).toISOString(),
      uncoveredTo: new Date(Math.max(0, context.windowStartMs - baselineDays * DAY_MS)).toISOString(),
      advance: false,
    };
  }
  if (needed <= baselineDays) {
    return {
      ...detail, windowDays: baselineDays, reason: "checkpoint-current",
      checkpointAt: checkpoint.at, requiredDays: needed,
    };
  }
  return {
    ...detail,
    windowDays: baselineDays,
    reason: "monthly-catchup-needed",
    checkpointAt: checkpoint.at,
    requiredDays: needed,
    uncoveredDays: Math.max(0, needed - baselineDays),
    uncoveredFrom: new Date(Math.max(0, atMs - overlapMs)).toISOString(),
    uncoveredTo: new Date(Math.max(0, context.windowStartMs - baselineDays * DAY_MS)).toISOString(),
    advance: false,
  };
}

function normalizeDate(date) {
  if (typeof date !== "string" || !DATE_RE.test(date)) {
    throw failure("E_SCHEMA", `invalid date ${String(date)}`);
  }
  const parsed = new Date(`${date}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== date) {
    throw failure("E_SCHEMA", `invalid date ${date}`);
  }
  return date;
}

function epochDay(epoch) {
  const text = String(epoch ?? "");
  const ms = /^\d+$/.test(text) ? Number(text) * 1000 : Date.parse(text);
  if (!Number.isFinite(ms)) return null;
  return new Date(ms).toISOString().slice(0, 10);
}

function scopeOf(unit) {
  return unit.kind === "native" ? String(unit.id).split(":")[1] : null;
}

function rowSource(row) {
  const ats = String(row?.ats ?? "").trim().toLowerCase();
  if (ats) return NATIVE_SOURCES.has(ats) ? ats : "";
  const source = String(row?.source ?? "").trim().toLowerCase();
  return NATIVE_SOURCES.has(source) ? source : "";
}
const rowKey = (row) => String(row?.board_key ?? row?.board ?? row?.key ?? "").trim();

/** Resolved target rows: duplicates are an error, unsupported rows are skipped. */
function collectTargetBoards(rows, label) {
  if (!Array.isArray(rows)) throw failure("E_SCHEMA", `${label} must be an array`);
  const seen = new Set();
  const out = [];
  for (const row of rows) {
    const source = rowSource(row);
    const key = rowKey(row);
    if (!source || !key) continue; // unresolved/unsupported board, not assignable
    const keyId = boardIdentity(source, key);
    const dedupe = `${source}\u0000${keyId}`;
    if (seen.has(dedupe)) {
      throw failure("E_BOARD_OVERLAP", `${label}: duplicate ${source} board ${key}`);
    }
    seen.add(dedupe);
    const mapped = boardEntry(source, key, row.company ?? "");
    if (!mapped) {
      throw failure("E_HOST_OVERLAP", `${label}: ${source} board ${key} has no mapped host`);
    }
    out.push({
      source, key: keyId, entry: mapped.entry,
      hosts: mapped.hosts.map((host) => host.toLowerCase()),
    });
  }
  return out;
}

/** Workable target companies pinned into the daily feed unit. */
function collectWorkableTargets(rows) {
  const names = [];
  for (const row of Array.isArray(rows) ? rows : []) {
    if (String(row?.ats ?? row?.source ?? "").trim().toLowerCase() !== "workable") continue;
    const name = String(row?.company ?? "").trim();
    if (name) names.push(name);
  }
  return uniqueSorted(names);
}

/**
 * Full refreshed snapshot rows. Exact duplicate rows are harmless; two rows
 * that canonicalize to one board but disagree are ambiguous and rejected.
 */
function collectDirectoryBoards(entries, source) {
  const seen = new Map();
  const out = [];
  for (const item of entries) {
    let key;
    let company = "";
    let entry;
    let mapped;
    if (source === "paylocity") {
      if (item === null || typeof item !== "object") continue;
      key = item.guid ?? item.key;
      company = typeof item.name === "string" ? item.name : "";
      mapped = boardEntry(source, key, company);
      if (!mapped) continue;
      entry = { ...item, guid: mapped.entry.guid }; // keep the upstream row shape
    } else {
      key = typeof item === "string" ? item
        : item?.key ?? item?.slug ?? item?.board_key ?? item?.value;
      mapped = boardEntry(source, key, company);
      if (!mapped) continue;
      entry = mapped.entry;
    }
    const keyId = boardIdentity(source, key);
    const dedupe = `${source}\u0000${keyId}`;
    const canonical = canonicalJson(entry);
    const prior = seen.get(dedupe);
    if (prior !== undefined) {
      if (prior === canonical) continue;
      throw failure("E_BOARD_OVERLAP", `directory ${source}: conflicting rows for ${keyId}`);
    }
    seen.set(dedupe, canonical);
    out.push({
      source, key: keyId, entry,
      hosts: mapped.hosts.map((host) => host.toLowerCase()),
    });
  }
  return out;
}

/**
 * Valid, fresh, current-period snapshot entries, or null. B4 returns the
 * entries array itself with non-enumerable `.snapshot` metadata, plus the same
 * metadata in a non-enumerable `directories.snapshots` map.
 */
function freshSnapshot(directories, source, day, month) {
  const container = directories?.[source];
  if (!Array.isArray(container) || container.length === 0) return null;
  const meta = container.snapshot
    ?? (directories?.snapshots && typeof directories.snapshots === "object"
      ? directories.snapshots[source] : undefined);
  if (meta === null || typeof meta !== "object") return null;
  if (meta.source !== undefined && meta.source !== source) return null;
  if (String(meta.status ?? "").toLowerCase() !== "fresh") return null;
  const snapshotDay = String(meta.date ?? "");
  if (!DATE_RE.test(snapshotDay) || snapshotDay > day || snapshotDay.slice(0, 7) !== month) return null;
  if (!Number.isInteger(meta.count) || meta.count !== container.length) return null;
  const expected = String(meta.digest ?? "");
  if (!SHA256_RE.test(expected)) return null;
  try {
    if (digest(container) !== expected) return null;
  } catch {
    return null;
  }
  return container;
}

function mergeBoards(first, second) {
  const merged = new Map();
  for (const board of [...first, ...second]) {
    if (!merged.has(board.key)) merged.set(board.key, board);
  }
  return [...merged.values()];
}

/** Connected components of boards that share any possible host. */function hostComponents(boards) {
  const parent = boards.map((_, index) => index);
  const find = (index) => {
    let root = index;
    while (parent[root] !== root) root = parent[root];
    while (parent[index] !== root) {
      const next = parent[index];
      parent[index] = root;
      index = next;
    }
    return root;
  };
  const union = (a, b) => {
    const rootA = find(a);
    const rootB = find(b);
    if (rootA !== rootB) parent[Math.max(rootA, rootB)] = Math.min(rootA, rootB);
  };
  const owner = new Map();
  boards.forEach((board, index) => {
    for (const host of uniqueSorted(board.hosts)) {
      if (owner.has(host)) union(index, owner.get(host));
      else owner.set(host, index);
    }
  });
  const groups = new Map();
  boards.forEach((board, index) => {
    const root = find(index);
    if (!groups.has(root)) groups.set(root, []);
    groups.get(root).push(board);
  });
  return [...groups.values()];
}

function componentKey(component) {
  return component.map((board) => board.key).sort(utf8Compare)[0] ?? "";
}

/**
 * Freeze shards over the full cohort (before subtraction). The cohort digest
 * in the id pins the exact frozen board set, so a later remaining shard can
 * never reuse a completed unit's id after the cohort changes.
 */
function shardPlans(scope, source, boards, context) {
  if (boards.length === 0) return [];
  const components = hostComponents(boards);
  components.sort((a, b) => (b.length - a.length) || utf8Compare(componentKey(a), componentKey(b)));
  const shardCount = Math.min(
    Math.max(1, Number(context.config?.native?.shards?.[source] ?? 1)),
    components.length,
  );
  const buckets = Array.from({ length: shardCount }, () => []);
  const load = new Array(shardCount).fill(0);
  for (const component of components) {
    let target = 0;
    for (let index = 1; index < shardCount; index++) {
      if (load[index] < load[target]) target = index;
    }
    buckets[target].push(...component);
    load[target] += component.length;
  }

  return buckets.map((items, shard) => {
    const frozen = [...items].sort((a, b) =>
      utf8Compare(entryIdentity(source, a.entry), entryIdentity(source, b.entry)));
    const cohort = digest({ source, scope, boards: frozen.map((board) => board.key) });
    return {
      id: `native:${scope}:${source}:${context.date}:${shard}-${cohort.slice(0, 8)}`,
      source, scope, boards: frozen,
    };
  });
}

function materializePlan(plan, boards, context) {
  if (boards.length === 0) return null;
  const details = boards.map((board) => context.windowFor(board, plan.scope));
  const entries = boards.map((board) => board.entry)
    .sort((a, b) => utf8Compare(entryIdentity(plan.source, a), entryIdentity(plan.source, b)));
  const hosts = uniqueSorted(boards.flatMap((board) => board.hosts));
  const unit = {
    id: plan.id, source: plan.source, kind: "native", epoch: context.epoch,
    windowDays: Math.max(...details.map((detail) => detail.windowDays)),
    entries, hosts,
    inputHash: digest({ kind: "native", source: plan.source, entries, hosts }),
  };
  validate("Unit", unit);
  for (const detail of details) context.rememberWindow(detail);
  return unit;
}

function refreshUnit(source, context) {
  const url = DATASET_URLS[source];
  const hosts = [new URL(url).hostname.toLowerCase()];
  const windowDays = context.lookback("monthly");
  const unit = {
    id: `directory:${source}:${context.date.slice(0, 7)}`,
    source, kind: "directory", epoch: context.epoch, windowDays, entries: [url], hosts,
    inputHash: digest({
      kind: "directory", source, entries: [url], hosts,
    }),
  };
  validate("Unit", unit);
  return unit;
}

/** Monthly feed pins null; daily/weekly feeds pin the resolved companies. */
function feedUnit(context, cadence, targetCompanies) {
  const monthly = cadence === "monthly";
  const id = monthly
    ? `feed:monthly:workable:${context.date.slice(0, 7)}`
    : `feed:${cadence}:workable:${context.date}`;
  const windowDays = context.lookback(cadence);
  const unit = {
    id, source: "workable", kind: "feed", epoch: context.epoch, windowDays,
    entries: [], hosts: [FEED_HOST], targetCompanies,
    inputHash: feedHash(targetCompanies),
  };
  validate("Unit", unit);
  return unit;
}
function feedHash(targetCompanies) {
  return digest({
    kind: "feed", source: "workable", entries: [], hosts: [FEED_HOST], targetCompanies,
  });
}

function coverageRecord(unit) {
  const cadence = scopeOf(unit);
  if (!Object.hasOwn(CADENCE_RANK, cadence)) return null;
  const windowDays = unit.windowDays;
  if (!Number.isInteger(windowDays) || windowDays < 1) return null;
  const day = epochDay(unit.epoch);
  if (!day) return null;
  return { cadence, day, windowDays };
}

function periodCovers(recordDay, scope, day, weekStart, month) {
  if (recordDay > day) return false;
  if (scope === "daily") return recordDay === day;
  if (scope === "weekly") return recordDay >= weekStart;
  return recordDay.slice(0, 7) === month;
}

function cadenceCovers(recordCadence, scope, recordDay, day) {
  if (recordDay === day) return true; // no second walk of one board in a day
  return CADENCE_RANK[recordCadence] >= CADENCE_RANK[scope];
}

function isCovered(coverage, board, scope, windowDays, context) {
  const records = coverage.get(boardInputHash(board.source, board.entry));
  if (!records) return false;
  return records.some((record) => record.windowDays >= windowDays
    && periodCovers(record.day, scope, context.date, context.weekStart, context.month)
    && cadenceCovers(record.cadence, scope, record.day, context.date));
}

function assertHostsDisjoint(units) {
  const claimed = new Map();
  for (const unit of units) {
    if (unit.kind === "directory") continue; // declarative refresh, separate phase
    for (const host of unit.hosts) {
      if (claimed.has(host) && claimed.get(host) !== unit.id) {
        throw failure("E_HOST_OVERLAP", `host ${host} claimed by ${claimed.get(host)} and ${unit.id}`);
      }
      claimed.set(host, unit.id);
    }
  }
}

/**
 * Assign all due units. Pure: never reads the network, ledger or filesystem.
 * `date` is the effective America/Los_Angeles calendar day resolved by the
 * caller; epoch is that day at 00:00Z in Unix seconds.
 */
export function assign({
  boards, directories = {}, completed = [], date, config = readConfig(),
  checkpoints = {}, windowStart = null,
} = {}) {
  const day = normalizeDate(date);
  const epoch = String(Math.floor(Date.parse(`${day}T00:00:00Z`) / 1000));
  const lookback = (scope) => config?.native?.lookbackDays?.[scope]
    ?? config?.native?.lookbackDays?.daily ?? 25;
  const month = day.slice(0, 7);
  const weekday = new Date(`${day}T00:00:00Z`).getUTCDay();
  const weekStart = new Date(Date.parse(`${day}T00:00:00Z`) - weekday * 86_400_000)
    .toISOString().slice(0, 10);
  const incremental = incrementalPolicy(config);
  const windowStartMs = clockMs(windowStart);
  const context = {
    date: day, epoch, month, weekStart, config, lookback,
    incremental, windowStartMs,
    checkpoints: checkpoints !== null && typeof checkpoints === "object" ? checkpoints : {},
  };
  const windowCache = new Map();
  const windowDetails = [];
  const seenWindows = new Set();
  context.windowFor = (board, scope) => {
    const cacheKey = `${scope}\u0000${boardCheckpointKey(board.source, board.entry)}`;
    if (!windowCache.has(cacheKey)) {
      windowCache.set(cacheKey, boardWindow(board, scope, context));
    }
    return windowCache.get(cacheKey);
  };
  context.rememberWindow = (detail) => {
    const key = `${detail.scope}\u0000${detail.source}\u0000${detail.board}`;
    if (seenWindows.has(key)) return;
    seenWindows.add(key);
    windowDetails.push(detail);
  };

  const groups = config.native.groups;
  const dailySources = groups.daily.filter((source) => NATIVE_SOURCES.has(source));
  const weeklySources = groups.weekly.filter((source) => NATIVE_SOURCES.has(source));
  const monthlySources = groups.monthlyDirectories.filter((source) => NATIVE_SOURCES.has(source));
  const feedDue = groups.daily.includes("workable") || groups.monthlyFeeds.includes("workable");

  const target = collectTargetBoards(boards, "boards");
  const targetBySource = new Map();
  for (const board of target) {
    if (!targetBySource.has(board.source)) targetBySource.set(board.source, []);
    targetBySource.get(board.source).push(board);
  }
  const targetBoards = (source) => targetBySource.get(source) ?? [];
  const workableTargets = collectWorkableTargets(boards);

  // Completion accounting: one record per completed board.
  const coverage = new Map();
  const dailyFeedHash = feedHash(workableTargets);
  const monthlyFeedHash = feedHash(null);
  let dailyFeedDone = false;
  let monthlyFeedDone = false;

  for (const unit of Array.isArray(completed) ? completed : []) {
    if (unit === null || typeof unit !== "object") continue;
    const unitDay = epochDay(unit.epoch);
    if (!unitDay || unitDay > day) continue;
    if (unit.kind === "feed") {
      const windowDays = Number(unit.windowDays);
      if (unit.targetCompanies === null) {
        if (unitDay.slice(0, 7) === month && windowDays >= lookback("monthly")
          && unit.inputHash === monthlyFeedHash) {
          monthlyFeedDone = true;
          if (unitDay === day) dailyFeedDone = true; // full feed covers today's daily run
        }
      } else if (Array.isArray(unit.targetCompanies)) {
        if (unitDay === day && windowDays >= lookback("daily")
          && unit.inputHash === dailyFeedHash) dailyFeedDone = true;
      }
      continue;
    }
    if (unit.kind !== "native") continue;
    const record = coverageRecord(unit);
    if (!record) continue;
    const source = String(unit.source ?? "");
    for (const entry of Array.isArray(unit.entries) ? unit.entries : []) {
      const inputHash = boardInputHash(source, entry);
      if (!coverage.has(inputHash)) coverage.set(inputHash, []);
      coverage.get(inputHash).push(record);
    }
  }

  // Monthly native work is gated by a valid fresh snapshot; the cohort is
  // snapshot rows plus resolved target rows (never rows from a stale snapshot).
  const snapshots = new Map();
  for (const source of monthlySources) {
    const entries = freshSnapshot(directories, source, day, month);
    if (entries) snapshots.set(source, entries);
  }
  const monthlyCohort = new Map();
  const cohortIds = new Map();
  for (const source of monthlySources) {
    const boards = snapshots.has(source)
      ? mergeBoards(collectDirectoryBoards(snapshots.get(source), source), targetBoards(source))
      : [];
    monthlyCohort.set(source, boards);
    cohortIds.set(source, new Set(boards.map(boardId)));
  }

  const refreshSources = monthlySources.filter((source) => !snapshots.has(source));
  const monthlyBoardsMissing = monthlySources.some((source) => {
    if (!snapshots.has(source)) return false; // handled by refresh + daily/weekly
    return monthlyCohort.get(source).some((board) => {
      const window = context.windowFor(board, "monthly");
      return window.advance === false
        || !isCovered(coverage, board, "monthly", window.windowDays, context);
    });
  });
  const monthlyDue = refreshSources.length > 0 || monthlyBoardsMissing;
  const weeklyMissing = weeklySources.filter((source) =>
    targetBoards(source).some((board) => {
      const window = context.windowFor(board, "weekly");
      return window.advance === false
        || !isCovered(coverage, board, "weekly", window.windowDays, context);
    }));

  // A target already in this run's monthly cohort is walked once, by that
  // monthly unit; otherwise it stays on its registered cadence.
  const inMonthlyRun = (source, board) => {
    if (!monthlyDue || !snapshots.has(source) || !cohortIds.get(source).has(boardId(board))) {
      return false;
    }
    const window = context.windowFor(board, "monthly");
    return window.advance === false
      || !isCovered(coverage, board, "monthly", window.windowDays, context);
  };

  const units = [];
  const emit = (unit) => { if (unit) units.push(unit); };
  const emitPlans = (scope, source, boards) => {
    for (const plan of shardPlans(scope, source, boards, context)) {
      const kept = plan.boards.filter((board) => {
        const window = context.windowFor(board, scope);
        return window.advance === false
          || !isCovered(coverage, board, scope, window.windowDays, context);
      });
      emit(materializePlan(plan, kept, context));
    }
  };

  if (monthlyDue) {
    for (const source of monthlySources) {
      if (snapshots.has(source)) emitPlans("monthly", source, monthlyCohort.get(source));
    }
    for (const source of refreshSources) emit(refreshUnit(source, context));
    for (const source of dailySources) {
      const boards = targetBoards(source).filter((board) => !inMonthlyRun(source, board));
      emitPlans("daily", source, boards);
    }
    for (const source of weeklyMissing) {
      const boards = targetBoards(source).filter((board) => !inMonthlyRun(source, board));
      emitPlans("weekly", source, boards);
    }
    if (feedDue && !monthlyFeedDone) emit(feedUnit(context, "monthly", null));
  } else {
    for (const source of dailySources) emitPlans("daily", source, targetBoards(source));
    for (const source of weeklyMissing) emitPlans("weekly", source, targetBoards(source));
    if (feedDue && !dailyFeedDone) emit(feedUnit(context, "daily", workableTargets));
  }

  assertHostsDisjoint(units);
  units.sort((a, b) => utf8Compare(a.id, b.id));
  const sortedWindows = windowDetails.sort((a, b) =>
    utf8Compare(a.scope, b.scope) || utf8Compare(a.source, b.source) || utf8Compare(a.board, b.board));
  Object.defineProperty(units, "incremental", {
    value: {
      enabled: incremental.enabled,
      overlapHours: incremental.overlapHours,
      maxCatchupDays: incremental.maxCatchupDays,
      baselineDays: {
        daily: lookback("daily"), weekly: lookback("weekly"), monthly: lookback("monthly"),
      },
      windowStart: windowStartMs === null ? null : new Date(windowStartMs).toISOString(),
      providerCapability: "none-proven",
      ignoredSources: incremental.requestedSources,
      sources: uniqueSorted([...incremental.sources]),
      windows: sortedWindows,
    },
    enumerable: false,
  });
  return units;
}
