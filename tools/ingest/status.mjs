/**
 * status.mjs — offline, read-only run status and receipt rendering (B15).
 *
 * status(root, runId?, options?) reads D/runs/<runId>/receipt.json (D = the
 * ingest data root, e.g. <data>/ingest-v1). With no runId it selects the
 * newest run id (fixed-width UTC ids sort chronologically) and never silently
 * falls back to an older run when the newest receipt is missing. The selected
 * receipt is validated against the A1 Receipt/Event contract; a mismatched
 * directory id, invalid schema, or incoherent endedAt/state fails with
 * E_STATUS.
 *
 * OFFLINE / READ-ONLY
 *   Only readdir/readFile/stat-style inspection and `inspectLeases` are used.
 *   No network, no directory or file creation, no lock acquisition/flock, and
 *   no writes of any kind. Null measurements are never coerced to zero.
 *
 * LOCK CONTEXT
 *   The ATS real data root is the parent of D: `status(<data>/ingest-v1)`
 *   inspects `<data>/.scan-ats.lock` via `inspectLeases(<data>, ...)`, because
 *   live state lives under D but the legacy lock sits at the data root. An
 *   explicit `options.realData` overrides that derivation for sandbox/custom
 *   layouts. A3 requires the curated lock path to be explicit because it can
 *   live outside the ATS data root: production callers pass the same
 *   `options.curatedLock` used at admission and status does not guess it. When
 *   omitted, `inspectLeases` reports the curated lease as orphan/unknown
 *   rather than free. The options object is the only injected context; the
 *   real inspection function is always used.
 *
 * RENDER
 *   `render(receipt)` prints the selected receipt bound by `status` with the
 *   prescribed cost columns (source/state/reason/boards/requests/retries/429/
 *   wire_bytes/wall_s/candidates/added/api_usd), lock state, incomplete work
 *   and deferred periods. Unknown nullable cells are `—`; measured zero is `0`
 *   (or `0.00` USD) and a nonzero sub-cent cost never renders as zero.
 */

import fs from 'node:fs';
import path from 'node:path';
import { RUN_ID_PATTERN, validate } from './contracts.mjs';
import { inspectLeases } from './lease.mjs';

export const E_STATUS = 'E_STATUS';
export const DASH = '\u2014';
export const COST_COLUMNS = Object.freeze([
  'source', 'state', 'reason', 'boards', 'requests', 'retries', '429',
  'wire_bytes', 'wall_s', 'candidates', 'added', 'api_usd',
]);

const META = Symbol('career-ops.status');
const RECEIPT = 'receipt.json';
const COLLECTION_MODES = new Set(['run', 'resume']);
const INCOMPLETE_STATES = new Set(['running', 'partial', 'failed']);
// Budget/deadline skips are unfinished work too; a plain source/busy skip is
// not, and must not inflate the incomplete list.
const BUDGET_REASON = /\b(budget|defer(?:red)?|deadline|drain|reserve)\b/i;

function statusError(message) {
  const error = new Error(`E_STATUS: ${message}`);
  error.code = E_STATUS;
  return error;
}

function compareBytes(a, b) {
  return Buffer.compare(Buffer.from(a), Buffer.from(b));
}

function isRunId(name) {
  return RUN_ID_PATTERN.test(name);
}

function runIds(dataRoot) {
  const runsDir = path.join(dataRoot, 'runs');
  let entries;
  try {
    entries = fs.readdirSync(runsDir, { withFileTypes: true });
  } catch (error) {
    if (error.code === 'ENOENT') return [];
    throw statusError(`cannot read ${runsDir}: ${error.message}`);
  }
  return entries
    .filter((entry) => entry.isDirectory() && isRunId(entry.name))
    .map((entry) => entry.name)
    .sort(compareBytes);
}

function parseReceipt(text, runId) {
  let receipt;
  try {
    receipt = JSON.parse(text);
  } catch {
    throw statusError(`receipt for run ${runId} is not valid JSON`);
  }
  try {
    validate('Receipt', receipt);
  } catch (error) {
    throw statusError(`receipt for run ${runId} is invalid: ${error.message}`);
  }
  if (receipt.runId !== runId) {
    throw statusError(`receipt runId ${receipt.runId} does not match run directory ${runId}`);
  }
  // An admission receipt is `running` with no end; every terminal or paused
  // receipt must have been stamped when its invocation ended.
  if (receipt.state === 'running' && receipt.endedAt !== null) {
    throw statusError(`receipt for run ${runId} is running but has endedAt`);
  }
  if (receipt.state !== 'running' && receipt.endedAt === null) {
    throw statusError(`receipt for run ${runId} is ${receipt.state} without endedAt`);
  }
  if (receipt.state === 'complete' && receipt.events.some((event) => event.state === 'running')) {
    throw statusError(`receipt for run ${runId} is complete but has running events`);
  }
  return receipt;
}

function readReceipt(dataRoot, runId) {
  const file = path.join(dataRoot, 'runs', runId, RECEIPT);
  let text;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') throw statusError(`missing receipt for run ${runId}: ${file}`);
    throw statusError(`cannot read receipt for run ${runId}: ${error.message}`);
  }
  return parseReceipt(text, runId);
}

/** Tolerant read used only to summarize other runs; never hides the selected one. */
function readReceiptOptional(dataRoot, runId) {
  try {
    return readReceipt(dataRoot, runId);
  } catch {
    return null;
  }
}

function deferredPeriods(dataRoot, ids) {
  // Walk newest first. Only a collection receipt (run/resume) speaks for its
  // period, and only completion clears deferral. Replay/judge/publish (and
  // plan/status), skipped/busy and running receipts are ignored: they neither
  // clear nor create a fresh collection deferral.
  const latest = new Map();
  const unreadable = [];
  for (const id of [...ids].sort(compareBytes).reverse()) {
    const receipt = readReceiptOptional(dataRoot, id);
    if (!receipt) {
      unreadable.push(id);
      continue;
    }
    if (!COLLECTION_MODES.has(receipt.mode)) continue;
    if (latest.has(receipt.period)) continue;
    if (receipt.state === 'skipped' || receipt.state === 'running') continue;
    latest.set(receipt.period, { period: receipt.period, runId: id, state: receipt.state });
  }
  const deferred = [...latest.values()]
    .filter((item) => item.state === 'partial' || item.state === 'failed')
    .map((item) => ({ period: item.period, runId: item.runId }))
    .sort((a, b) => compareBytes(a.period, b.period));
  return { deferred, unreadable: unreadable.sort(compareBytes) };
}

async function inspectLocks(realData, curatedLock) {
  try {
    // Same explicit curated path as admission; never a guessed sibling path.
    return await inspectLeases(realData, { curatedLock: curatedLock ?? null });
  } catch (error) {
    const reason = `lock inspection unavailable: ${error.message}`;
    return {
      ats: { state: 'unknown', held: null, reason },
      curated: { state: 'unknown', held: null, reason },
    };
  }
}

/**
 * Load and validate the selected run receipt.
 * @param {string} root ingest data root D (contains runs/)
 * @param {string|null} [runId] exact run id; defaults to the newest run
 * @param {{curatedLock?: string|null, realData?: string|null}} [options]
 *   admission's explicit curated lock, plus an optional ATS real data root for
 *   sandbox layouts (defaults to the parent of root)
 * @returns {Promise<object>} A1-valid Receipt (with non-enumerable status metadata)
 */
export async function status(root, runId = null, options = {}) {
  if (typeof root !== 'string' || root.length === 0) {
    throw statusError('root must be a non-empty path');
  }
  const dataRoot = path.resolve(root);
  const realData = options.realData == null ? path.dirname(dataRoot) : path.resolve(options.realData);
  const ids = runIds(dataRoot);

  let selected;
  if (runId === null || runId === undefined) {
    if (ids.length === 0) throw statusError(`no runs under ${path.join(dataRoot, 'runs')}`);
    selected = ids[ids.length - 1];
  } else {
    if (typeof runId !== 'string' || !isRunId(runId)) {
      throw statusError(`invalid run id: ${String(runId)}`);
    }
    selected = runId;
  }

  const receipt = readReceipt(dataRoot, selected);
  const locks = await inspectLocks(realData, options.curatedLock);
  const scanIds = ids.includes(selected) ? ids : [...ids, selected].sort(compareBytes);
  const { deferred, unreadable } = deferredPeriods(dataRoot, scanIds);
  const incomplete = receipt.events.filter((event) =>
    INCOMPLETE_STATES.has(event.state) || (event.state === 'skipped' && BUDGET_REASON.test(event.reason)));

  Object.defineProperty(receipt, META, {
    enumerable: false,
    value: Object.freeze({
      locks,
      incomplete: Object.freeze(incomplete),
      deferred: Object.freeze(deferred),
      unreadable: Object.freeze(unreadable),
      runDir: path.join(dataRoot, 'runs', selected),
      realData,
    }),
  });
  return receipt;
}

function display(value) {
  if (value === null || value === undefined) return DASH;
  const text = String(value).replace(/[\u0000-\u001f\u007f]+/g, ' ').trim();
  return text.length === 0 ? DASH : text;
}

function cell(value) {
  return value === null || value === undefined ? DASH : String(value);
}

function seconds(ms) {
  if (ms === null || ms === undefined) return DASH;
  const value = ms / 1000;
  return Number.isInteger(value) ? String(value) : value.toFixed(3).replace(/0+$/, '').replace(/\.$/, '');
}

function dollars(value) {
  if (value === null || value === undefined) return DASH;
  const amount = Number(value);
  if (!Number.isFinite(amount)) return DASH;
  if (amount === 0) return '0.00';
  // Never collapse a nonzero sub-cent cost (e.g. 0.004) to 0.00.
  const rounded = amount.toFixed(6);
  if (Number(rounded) === 0) return String(amount);
  // toFixed switches to exponent form at 1e21; keep it untouched (no .00).
  if (/[eE]/.test(rounded)) return rounded;
  let text = rounded.replace(/0+$/, '').replace(/\.$/, '');
  const [whole, fraction = ''] = text.split('.');
  if (fraction.length < 2) text = `${whole}.${fraction.padEnd(2, '0')}`;
  return text;
}

function lockState(entry) {
  return entry && typeof entry.state === 'string' ? entry.state : 'unknown';
}

function eventRow(event) {
  return [
    display(event.source), display(event.state), display(event.reason),
    cell(event.boards), cell(event.requests), cell(event.retries), cell(event.http429),
    cell(event.wireBytes), seconds(event.wallMs), cell(event.candidates),
    cell(event.added), dollars(event.apiUsd),
  ].join('\t');
}

/**
 * Deterministic text rendering with the prescribed cost table. Unknown
 * measurements are `—`; measured zero is printed as zero.
 * @param {object} receipt Receipt returned by status (or a persisted Receipt)
 * @returns {string} UTF-8 text ending in one newline
 */
export function render(receipt) {
  if (receipt === null || typeof receipt !== 'object' || Array.isArray(receipt)) {
    throw statusError('render requires a receipt object');
  }
  const meta = receipt[META] || null;
  const lines = [
    `run\t${display(receipt.runId)}`,
    `state\t${display(receipt.state)}`,
    `period\t${display(receipt.period)}`,
    `mode\t${display(receipt.mode)}`,
    `started\t${display(receipt.startedAt)}`,
    `ended\t${display(receipt.endedAt)}`,
    `locks\tats=${lockState(meta?.locks?.ats)} curated=${lockState(meta?.locks?.curated)}`,
    `incomplete\t${meta ? meta.incomplete.length : DASH}`,
    ...(meta ? meta.incomplete.map((event) =>
      `\t${display(event.unitId)}\t${display(event.state)}\t${display(event.reason)}`) : []),
    `deferred\t${meta ? meta.deferred.length : DASH}`,
    ...(meta ? meta.deferred.map((item) =>
      `\t${display(item.period)}\t${display(item.runId)}`) : []),
    `unreadable_runs\t${meta ? meta.unreadable.length : DASH}`,
    '',
    COST_COLUMNS.join('\t'),
  ];
  const events = [...(receipt.events || [])].sort((a, b) =>
    compareBytes(a.source, b.source) || compareBytes(a.unitId, b.unitId));
  for (const event of events) lines.push(eventRow(event));
  return `${lines.join('\n')}\n`;
}
