/**
 * index.mjs — offline legacy index (Wave B, B11).
 *
 * `readIndex({applications,pipeline,history,reports,now,policy})` reads the
 * pre-existing, human-owned ledgers and returns the postings an ingestion run
 * must treat as already seen:
 *
 *   {
 *     jobs,             // Job[] — representable postings (non-empty url)
 *     origins,          // digest(Job) → { trackerId, pending, tracked }
 *     unresolvedOwners, // tracker rows with company/title/ID but no URL
 *     pendingUrls,      // exact pipeline Pending URLs, independent of TTL
 *   }
 *
 * Inputs are paths (or null): `applications` is `data/applications.md`,
 * `pipeline` is `data/pipeline.md` (Pending section), `history` is
 * `data/scan-history.tsv`, and `reports` is the reports directory. `now` is a
 * Date/ISO string/`YYYY-MM-DD` (default: today) and `policy` carries the
 * scan-history recheck TTL (`recheckAfterDays` or
 * `scan_history.recheck_after_days`).
 *
 * Guarantees:
 *   - A tracker row is authoritative for identity even when its status is
 *     Rejected/Applied/SKIP: those rows still exclude a duplicate (tracked).
 *     Two tracker rows for one posting are deterministic: the lowest number is
 *     the canonical `trackerId`.
 *   - A tracker row with no URL and no readable report is NOT dropped and no
 *     URL is invented. It is returned in `unresolvedOwners` as exact
 *     company/title/ID (+ req) so a later stage can hold it conservatively.
 *   - `pendingUrls` keeps every exact Pending URL even when the line has no
 *     company/title or its scan-history row has aged out; `jobs` only carries
 *     rows whose company/title are actually known.
 *   - The employer URL comes from the exact local report file the row links
 *     (resolved relative to the tracker, confined to the reports root by a
 *     lexical traversal guard plus realpath). It is not guessed from the first
 *     file with a matching number. An aggregator-hosted report URL is retained
 *     as the posting URL but is never labelled `employerUrl`.
 *   - Report `**URL:**` is read even when the header is inline with other
 *     fields (`**URL:** … **Score:** …`).
 *   - A req/job id in a Handshake tracker note is not employer evidence; the
 *     note's id is dropped. Other tracker/history ids keep their original case
 *     and are `board`/`aggregator` authority, never `employer`. A history id
 *     is never copied onto a tracker/pending job.
 *   - History follows the upstream dedup classes, including the repeat
 *     `skipped_dup` rule: a repeat takes its verdict from the URL's other rows,
 *     and only a repeat with no original falls back to its own age.
 *
 * The module is offline and side-effect free, and reuses the upstream tracker,
 * scan-history, pipeline and aggregator rules rather than re-deriving them.
 */

import { readFileSync, realpathSync } from 'node:fs';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';

import { validate } from './contracts.mjs';
import { digest } from './store.mjs';
import {
  detectColumns, isUnsetUrlCell, linkedReportNumbers, parseMarkdownLinks,
  parseTrackerRow, REQ_NUMBER_RE, unwrapReportUrlToken,
} from '../../career-ops/tracker-parse.mjs';
import { parsedScanHistory } from '../../career-ops/lib/scan-history-columns.mjs';
import { sectionKind } from '../../career-ops/lib/pipeline-sections.mjs';
import { isAggregatorUrl, normalizeUrl } from '../../career-ops/url-key.mjs';

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

// Mirrors scan.mjs's dedup classes. A posting status can change, so a recheck
// TTL may release it; an observational cut describes the user's config and
// must never pin a URL.
const PERMANENT_HISTORY_STATUSES = new Set(['skipped_invalid_url', 'skipped_blocked_host']);
const OBSERVATIONAL_HISTORY_STATUSES = new Set([
  'skipped_title', 'skipped_location', 'skipped_age', 'skipped_no_apply_control',
  'skipped_content', 'skipped_visa', 'skipped_country_eligibility', 'skipped_experience',
]);
const RECHECKABLE_HISTORY_STATUSES = new Set(['added', 'skipped_expired', 'skipped_dup']);

// scan-history `portal` values that are aggregators even when the URL does not
// reveal it. The URL-based upstream rule is the primary signal.
const AGGREGATOR_PORTALS = new Set([
  'linkedin', 'indeed', 'glassdoor', 'ziprecruiter', 'wellfound', 'angellist',
  'dice', 'monster', 'careerbuilder',
]);

// Labels pipeline.md allows as extra `| label: value` segments. A title can
// legitimately contain a colon ("Engineer: Platform"), so only these count.
const PIPELINE_LABELS = new Set(['posted', 'trust', 'yrs', 'note', 'rank']);
const PIPELINE_LABEL_RE = /^([A-Za-z][A-Za-z ]*):\s*(.*)$/;
const PIPELINE_URL_RE = /https?:\/\/[^\s|]+/;

function clean(value) {
  return String(value ?? '').trim();
}

function makeJob(partial) {
  return {
    company: partial.company,
    title: partial.title,
    url: partial.url,
    employerUrl: partial.employerUrl ?? null,
    req: partial.req ?? null,
    reqAuthority: partial.reqAuthority ?? null,
    location: partial.location ?? null,
    postedAt: partial.postedAt ?? null,
    description: null,
    source: partial.source || 'legacy',
    board: null,
    geo: null,
    nativeKept: false,
  };
}

/** Stable dedup key for a posting URL: scheme/host folded, hash dropped. */
function urlKey(raw) {
  const value = clean(raw).replace(/^<|>$/g, '');
  if (!value) return '';
  try {
    const parsed = new URL(value);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return value;
    const pathname = parsed.pathname === '/' ? '' : parsed.pathname;
    return `${parsed.protocol}//${parsed.host.toLowerCase()}${pathname}${parsed.search}`;
  } catch {
    return value;
  }
}

/**
 * The upstream dedup key: strips tracking params and promotes identity-bearing
 * fragments, so a repeat using a tracking alias maps to its original. Falls
 * back to the local key for a non-URL value upstream refuses to key.
 */
function postingKey(raw) {
  return normalizeUrl(raw) || urlKey(raw);
}

function normalizeDate(value) {
  const text = clean(value);
  if (DATE_RE.test(text)) return text;
  const slice = text.slice(0, 10);
  return DATE_RE.test(slice) ? slice : null;
}

function dayString(now) {
  if (typeof now === 'string' && DATE_RE.test(now.trim())) return now.trim();
  const date = now == null ? new Date() : now instanceof Date ? now : new Date(now);
  if (Number.isNaN(date.getTime())) throw Object.assign(new Error('E_SCHEMA: index: invalid now'), { code: 'E_SCHEMA' });
  return date.toISOString().slice(0, 10);
}

function resolvePolicy(policy) {
  const source = policy && typeof policy === 'object' ? policy : {};
  const raw = source.recheckAfterDays ?? source.recheck_after_days ?? source.scan_history?.recheck_after_days;
  const parsed = Number.parseInt(raw, 10);
  return { recheckAfterDays: Number.isFinite(parsed) && parsed >= 0 ? parsed : null };
}

function daysBetween(start, end) {
  if (!DATE_RE.test(start || '') || !DATE_RE.test(end || '')) return null;
  const from = new Date(`${start}T00:00:00Z`);
  const to = new Date(`${end}T00:00:00Z`);
  if (Number.isNaN(from.getTime()) || Number.isNaN(to.getTime())) return null;
  if (from.toISOString().slice(0, 10) !== start || to.toISOString().slice(0, 10) !== end) return null;
  return Math.floor((to - from) / 86_400_000);
}

/** Whether a scan-history row still pins its URL under the recheck TTL. */
function retainHistoryRow(row, { recheckAfterDays, today }) {
  const status = clean(row.status) || 'added';
  if (PERMANENT_HISTORY_STATUSES.has(status)) return true;
  if (OBSERVATIONAL_HISTORY_STATUSES.has(status)) return false;
  if (status.startsWith('cooldown:')) {
    const parts = status.split(':');
    return today < parts[parts.length - 1];
  }
  if (!RECHECKABLE_HISTORY_STATUSES.has(status)) return true;
  if (recheckAfterDays == null) return true;
  const age = daysBetween(clean(row.first_seen), today);
  return age == null ? true : age < recheckAfterDays;
}

/** A req id from tracker prose, preserving its original case. */
function reqFromNotes(notes) {
  const match = String(notes ?? '').match(REQ_NUMBER_RE);
  return match ? match[1] : null;
}

function authorityForHistory(portal, url) {
  if (isAggregatorUrl(url)) return 'aggregator';
  return AGGREGATOR_PORTALS.has(clean(portal).toLowerCase()) ? 'aggregator' : 'board';
}

function readText(file) {
  if (!file) return null;
  try {
    return readFileSync(file, 'utf-8');
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return null;
    throw Object.assign(new Error(`E_INDEX: cannot read ${file}: ${err.message}`), { code: 'E_INDEX', cause: err });
  }
}

/**
 * The report number a local link target names. This is the path-to-number half
 * of upstream's `reportNumberFromTarget` (not exported); `linkedReportNumbers`
 * remains the identity gate, so this is only used to match a path to the
 * already-validated number.
 */
function reportNumberFromTarget(raw) {
  const target = String(raw).trim().replace(/^<|>$/g, '');
  if (!target || /^(?:[a-z][a-z\d+.-]*:|\/\/)/i.test(target)) return null;
  const pathname = target.split(/[?#]/, 1)[0];
  const match = pathname.match(/(?:^|[\\/])reports[\\/]0*(\d+)-/i)
    || pathname.match(/(?:^|[\\/])0*(\d+)-[^\\/]*\.md$/i);
  if (!match) return null;
  const num = parseInt(match[1], 10);
  return Number.isInteger(num) && num > 0 ? num : null;
}

/** Resolve a link target relative to the tracker, confined to the reports root. */
function resolveReportTarget(baseDir, reportsRoot, target) {
  if (!baseDir || !reportsRoot) return null;
  // A fragment/query is not part of the filesystem path. Strip it before
  // resolving, but never percent-decode: `%2e%2e` stays one literal name and
  // cannot turn into a traversal segment.
  const pathname = String(target).split(/[?#]/, 1)[0];
  if (!pathname) return null;
  const root = resolve(reportsRoot);
  const candidate = resolve(baseDir, pathname);
  const rel = relative(root, candidate);
  if (!rel || isAbsolute(rel) || rel === '..' || rel.startsWith(`..${sep}`)) return null;
  if (!/\.md$/i.test(candidate)) return null;
  let realRoot;
  try {
    realRoot = realpathSync(root);
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return null;
    throw err;
  }
  let realCandidate;
  try {
    realCandidate = realpathSync(candidate);
  } catch {
    return null;
  }
  // A symlink whose target escapes the root is refused; read the verified path.
  if (realCandidate !== realRoot && !realCandidate.startsWith(realRoot + sep)) return null;
  return /\.md$/i.test(realCandidate) ? realCandidate : null;
}

/**
 * The exact local report file a tracker row links, or null when it links none
 * or the link is ambiguous/conflicting. Upstream `linkedReportNumbers` decides
 * whether a single self-consistent report is named; the actual target path is
 * then used rather than the first file with a matching number.
 */
function reportTargetFor(row, baseDir, reportsRoot) {
  const numbers = linkedReportNumbers(row.report, row.notes);
  if (numbers.length !== 1) return null;
  const wanted = numbers[0];

  const cell = clean(row.report);
  const cellLinks = parseMarkdownLinks(cell);
  const pools = [];
  if (cellLinks.length) {
    pools.push(cellLinks.map((link) => link.target));
  } else {
    if (cell && cell !== '-' && cell !== '—') pools.push([cell]);
    pools.push(parseMarkdownLinks(clean(row.notes)).map((link) => link.target));
  }

  for (const pool of pools) {
    const matched = [...new Set(pool
      .map((target) => String(target).trim().replace(/^<|>$/g, ''))
      .filter((target) => reportNumberFromTarget(target) === wanted))];
    if (matched.length > 1) return null; // two files claim the same report number
    if (matched.length === 1) return resolveReportTarget(baseDir, reportsRoot, matched[0]);
  }
  return null;
}

/**
 * `**URL:**` from a report. Take the upstream non-whitespace token first, then
 * unwrap it, so an angle-wrapped URL followed by a comma and `| PDF` does not
 * taint the value. This also reads an inline header (`**URL:** … **Score:** …`).
 */
function reportUrlFromText(text) {
  const match = String(text ?? '').match(/\*\*URL:\*\*[ \t]*(\S+)/i);
  if (!match) return null;
  const url = unwrapReportUrlToken(match[1]);
  if (!/^https?:\/\//i.test(url)) return null;
  try {
    new URL(url);
  } catch {
    return null;
  }
  return url;
}

function trackerRecords(text, baseDir, reportsRoot) {
  if (text == null) return { records: [], unresolved: [] };
  const lines = text.split(/\r?\n/);
  const colmap = detectColumns(lines) || undefined;
  const records = [];
  const unresolved = [];
  for (const line of lines) {
    const row = parseTrackerRow(line, colmap);
    if (!row) continue;
    const company = clean(row.company);
    const title = clean(row.role);
    if (!company || !title) continue;

    const notes = clean(row.notes);
    const handshake = /handshake/i.test(notes);
    const req = handshake ? null : reqFromNotes(notes);
    const postedAt = notes.match(/\bposted:\s*(\d{4}-\d{2}-\d{2})\b/i)?.[1] ?? null;
    const reqAuthority = req ? 'board' : null;

    const reportPath = reportTargetFor(row, baseDir, reportsRoot);
    const reportUrl = reportPath ? reportUrlFromText(readText(reportPath) ?? '') : null;
    const trackerUrl = isUnsetUrlCell(row.url) ? null : clean(row.url);
    const url = trackerUrl || reportUrl;

    if (!url) {
      // No URL and no readable report: keep the owner conservatively instead of
      // inventing a posting URL or dropping the row.
      unresolved.push({ trackerId: row.num, company, title, req, reqAuthority });
      continue;
    }

    // An aggregator report URL is a posting URL, not employer-controlled
    // evidence, so it is never promoted to employerUrl.
    const employerUrl = reportUrl && !isAggregatorUrl(reportUrl) ? reportUrl : null;
    records.push({
      job: makeJob({
        company, title, url, employerUrl, req, reqAuthority,
        location: clean(row.location) || null, postedAt, source: 'legacy',
      }),
      origin: { trackerId: row.num, pending: false, tracked: true },
    });
  }
  records.sort((a, b) => a.origin.trackerId - b.origin.trackerId);
  unresolved.sort((a, b) => a.trackerId - b.trackerId);
  return { records, unresolved };
}

function pendingRecords(text) {
  if (text == null) return { records: [], urls: [] };
  const lines = text.split(/\r?\n/);
  let inPending = false;
  const records = [];
  const urls = [];
  const seenUrls = new Set();

  for (const line of lines) {
    const kind = sectionKind(line);
    if (/^##[ \t]/.test(line)) {
      inPending = kind === 'pending';
      continue;
    }
    if (!inPending) continue;
    const match = /^- \[ \]\s+(.+?)\s*$/.exec(line);
    if (!match) continue;

    let body = match[1];
    if (body.startsWith('~~')) body = body.replace(/^~~/, '').replace(/~~$/, '');
    const urlMatch = body.match(PIPELINE_URL_RE);
    if (!urlMatch) continue;

    const url = urlMatch[0];
    if (!seenUrls.has(url)) {
      seenUrls.add(url);
      urls.push(url);
    }

    const cells = body.split('|').map((cell) => cell.trim());
    const urlIndex = cells.findIndex((cell) => cell.includes(url));
    const after = urlIndex >= 0 ? cells.slice(urlIndex + 1) : [];
    let company = '';
    let title = '';
    let location = null;
    let postedAt = null;
    let position = 0;
    for (const cell of after) {
      const labeled = PIPELINE_LABEL_RE.exec(cell);
      if (labeled && PIPELINE_LABELS.has(labeled[1].toLowerCase())) {
        if (labeled[1].toLowerCase() === 'posted') postedAt = normalizeDate(labeled[2]);
        continue;
      }
      if (position === 0) company = cell;
      else if (position === 1) title = cell;
      else if (position === 2) location = cell || null;
      position++;
    }
    // A URL-only row keeps its exact URL in pendingUrls above; it has no
    // fabricated company/title, so it does not become a Job.
    if (!company || !title) continue;

    records.push({
      job: makeJob({ company, title, url, location, postedAt, source: 'legacy' }),
      origin: { trackerId: null, pending: true, tracked: false },
    });
  }
  return { records, urls };
}

function historyJob(row) {
  const company = clean(row.company);
  const title = clean(row.title);
  const url = clean(row.url);
  if (!company || !title || !url || isUnsetUrlCell(url)) return null;
  const req = clean(row.requisition_id) || null;
  const source = clean(row.portal) || 'legacy';
  return {
    job: makeJob({
      company, title, url,
      req, reqAuthority: req ? authorityForHistory(source, url) : null,
      location: clean(row.location) || null,
      postedAt: normalizeDate(row.posted_at),
      source,
    }),
    origin: { trackerId: null, pending: false, tracked: false },
  };
}

/**
 * Retained history rows, applying scan.mjs's repeat `skipped_dup` rule: with a
 * recheck window, a repeat waits for the URL's other rows. One still pinned
 * keeps it; all released lets it go; only an orphan repeat reads its own age.
 */
function historyRecords(rows, options) {
  const pinned = new Set();
  const released = new Set();
  const keep = new Set();
  const repeats = [];

  rows.forEach((row, index) => {
    const url = clean(row.url);
    if (!url || isUnsetUrlCell(url)) return;
    const status = clean(row.status) || 'added';
    if (OBSERVATIONAL_HISTORY_STATUSES.has(status)) return;
    const key = postingKey(url);
    if (status === 'skipped_dup' && options.recheckAfterDays != null) {
      repeats.push({ row, index, key });
      return;
    }
    if (retainHistoryRow(row, options)) {
      pinned.add(key);
      keep.add(index);
    } else {
      released.add(key);
    }
  });

  for (const { row, index, key } of repeats) {
    if (pinned.has(key)) {
      keep.add(index);
      continue;
    }
    if (released.has(key)) continue;
    if (retainHistoryRow(row, options)) {
      pinned.add(key);
      keep.add(index);
    }
    // An aged orphan repeat is NOT added to `released`: it is not an original,
    // so a later fresh repeat at the same key still reads its own age.
  }

  const records = [];
  rows.forEach((row, index) => {
    if (!keep.has(index)) return;
    const record = historyJob(row);
    if (record) records.push(record);
  });
  return records;
}

/**
 * Read the legacy ledgers into the dedup index.
 *
 * @param {object} [input]
 * @param {string|null} [input.applications] applications.md path
 * @param {string|null} [input.pipeline] pipeline.md path
 * @param {string|null} [input.history] scan-history.tsv path
 * @param {string|null} [input.reports] reports directory
 * @param {Date|string|null} [input.now] evaluation day for the TTL
 * @param {object} [input.policy] `{recheckAfterDays}` or portals config
 * @returns {{jobs: object[], origins: Object, unresolvedOwners: object[], pendingUrls: string[]}}
 */
export function readIndex({
  applications = null, pipeline = null, history = null, reports = null, now = null, policy = {},
} = {}) {
  const today = dayString(now);
  const { recheckAfterDays } = resolvePolicy(policy);

  const tracker = trackerRecords(
    readText(applications),
    applications ? dirname(applications) : null,
    reports,
  );
  const pending = pendingRecords(readText(pipeline));
  const historyList = historyRecords(
    parsedScanHistory(readText(history) ?? ''),
    { recheckAfterDays, today },
  );

  const entries = new Map();
  const add = (record) => {
    const key = postingKey(record.job.url);
    const prior = entries.get(key);
    if (!prior) {
      entries.set(key, record);
      return;
    }
    // Prefer the first (tracker > pending > history) job and keep the lowest
    // tracker number. Never copy a req from history onto another origin.
    prior.origin.tracked ||= record.origin.tracked;
    prior.origin.pending ||= record.origin.pending;
    if (prior.origin.trackerId == null
      || (record.origin.trackerId != null && record.origin.trackerId < prior.origin.trackerId)) {
      prior.origin.trackerId = record.origin.trackerId;
    }
    if (prior.job.employerUrl == null && record.job.employerUrl != null) prior.job.employerUrl = record.job.employerUrl;
    if (prior.job.postedAt == null && record.job.postedAt != null) prior.job.postedAt = record.job.postedAt;
    if (prior.job.location == null && record.job.location != null) prior.job.location = record.job.location;
  };

  for (const record of tracker.records) add(record);
  for (const record of pending.records) add(record);
  for (const record of historyList) add(record);

  const jobs = [];
  const origins = {};
  for (const { job, origin } of entries.values()) {
    validate('Job', job);
    const hash = digest(job);
    jobs.push(job);
    const prior = origins[hash];
    if (prior) {
      prior.tracked ||= origin.tracked;
      prior.pending ||= origin.pending;
      if (prior.trackerId == null
        || (origin.trackerId != null && origin.trackerId < prior.trackerId)) {
        prior.trackerId = origin.trackerId;
      }
    } else {
      origins[hash] = {
        trackerId: origin.trackerId ?? null,
        pending: origin.pending === true,
        tracked: origin.tracked === true,
      };
    }
  }

  return { jobs, origins, unresolvedOwners: tracker.unresolved, pendingUrls: pending.urls };
}
