/**
 * apply-handoff.mjs — resolve one shortlisted posting into the existing
 * evaluation/Apply flow (U3).
 *
 * `prepareHandoff(runId, jobHash, options) -> Promise<Handoff>`
 *
 * This module is a read-only gate between the deterministic shortlist and the
 * interactive `modes/apply.md` workflow. It never opens a browser, submits a
 * form, writes a tracker row, edits a report, or marks a lead applied.
 *
 * WHAT IT REUSES
 *   - coordinator output: shortlist.jsonl / shortlist-jobs.jsonl / receipt.json
 *     with `store.digest(Job)`;
 *   - upstream report parsing: `web/src/lib/report-header.mjs` (`readReport`)
 *     and `tracker-parse.mjs` (`unwrapReportUrlToken`, `normalizeTextKey`);
 *   - upstream posting identity: `url-key.mjs` `canonicalJobKey`;
 *   - upstream liveness: `career-ops/check-liveness.mjs` invoked read-only
 *     (`--no-record`, never `--tracker`, `--discard-expired` or `--apply`),
 *     with its verdict interpreted by `liveness-core.mjs` `isClosureEvidence`;
 *   - upstream tracker/path lookup: `path-resolver.mjs` root + tracker, and
 *     `index.mjs` for the tracker row id behind the Apply UI route.
 *
 * IDENTITY
 *   The selected report must prove BOTH:
 *     1. the same employer (normalized report title company == Job.company), and
 *     2. the same posting (canonical report `**URL:**` == the Job's canonical
 *        posting URL or canonical verified employerUrl).
 *   Company/title alone is never accepted. No report schema in this checkout
 *   carries a truly authoritative requisition, so a missing/unmatched posting
 *   URL holds instead of guessing. A freehire/query/gap shortlist URL without a
 *   verified employerUrl cannot prove employer identity at all; it returns
 *   IDENTITY_HOLD with a confirm-employer step, never a re-evaluate loop.
 *
 * APPLY TARGET
 *   `/pipeline/<id>/apply` uses the TRACKER/application number, not the report
 *   file number (they can drift: app #309 → reports/308-…).
 *
 *   A selector is emitted only when:
 *     - the row's Report cell resolves to the EXACT selected report through a
 *       lowercase `.md` link (first link, canonical confined path) using the
 *       web UI's tracker-link directories and real career root. There is no
 *       numbered-file fallback and Notes are never read, so an uppercase `.MD`
 *       link, a symlinked reports root outside the career root, or a custom
 *       tracker/reports path that differs from the UI's gets manual review;
 *     - the tracker ID appears exactly once across ALL web-parsed tracker
 *       rows, so an earlier duplicate cannot be the row the UI actually opens;
 *     - the UI destination is proven by the tracker URL cell or the structured
 *       report header value (`readReport`'s own `**URL:**` field). The raw
 *       header value is passed unchanged to `applyPostingUrl`, exactly like the
 *       UI; an inline `**URL:**` match elsewhere or an angle-wrapped value the
 *       helper cannot open is not proof;
 *     - every nonempty posting candidate — tracker URL cell, structured header
 *       value (only when `postingHref` can read it), tracker Apply Link —
 *       canonical-matches the shortlisted Job, and
 *       `applyPostingUrl(rawHeaderValue, trackerUrl, applyLink)` also matches.
 *   Right URL/wrong report, right report/wrong tracker URL, a conflicting Apply
 *   Link, inline-only report URLs and duplicate tracker IDs therefore get no
 *   route. `reportNumber` is separate and must never be used as the route id.
 *
 *   Without a route, a `prepare-application.mjs` command is offered only when
 *   the URL is an exact parsed HTTPS URL on a host/path upstream recognizes
 *   (Greenhouse/Ashby/Lever; no HTTP, trailing-dot fold or credentials) and
 *   the selected report has a real, non-empty PDF under output/. Otherwise the
 *   result carries an explicit manual review of the verified posting/report.
 *   No branch submits or marks a lead applied.
 *
 * RESULT (stable shape for the U5 guided CLI)
 *   {
 *     state: "ready" | "blocked" | "cancelled",
 *     reason: null | "RUN_NOT_FOUND" | "RUN_MISMATCH" | "RUN_INVALID"
 *           | "SHORTLIST_MISSING" | "SHORTLIST_INVALID" | "JOB_NOT_SHORTLISTED"
 *           | "REPORT_MISSING" | "REPORT_AMBIGUOUS" | "REPORT_OUTSIDE_ROOT"
 *           | "REPORT_INVALID" | "IDENTITY_MISMATCH" | "IDENTITY_HOLD"
 *           | "LIVENESS_UNVERIFIED" | "POSTING_CLOSED" | "CANCELLED",
 *     detail: string | null,
 *     runId, jobHash, runState,
 *     job: {company,title,url,employerUrl,req,source,board} | null,
 *     report: {number,file,path,company,role,title,url,pdf,identity} | null,
 *     liveness: {state,code,detail,url} | null,
 *     checks: [{name, ok, detail}],
 *     next: EvaluateNext | ApplyNext | ConfirmEmployerNext | null,
 *     apply: {
 *       kind: "apply-ui" | "upstream-command" | "manual-review",
 *       selector: "/pipeline/<trackerId>/apply" | null,
 *       trackerId: int | null, reportNumber: int | null, url: string,
 *       command: {executable,script,args,cwd,readOnly,submit,requires} | null,
 *       manual: {action,url,reportPath,reportNumber,instruction,submit,markApplied} | null,
 *       submit: false, markApplied: false
 *     } | null,
 *     handoff: null | {
 *       mode:"apply", action:"review-application",
 *       runId, jobHash, company, title, url, employerUrl,
 *       reportPath, reportFile, reportNumber,
 *       trackerId, applySelector,
 *       submit:false, markApplied:false
 *     }
 *   }
 *
 * `next` on a missing/mismatched report is an explicit evaluate step:
 *   { action:"evaluate", mode:"auto-pipeline", company, title, url, request }
 * so U5 can hand the posting to the existing evaluation flow instead of
 * stopping at "missing report". A gap/freehire aggregator without a verified
 * employer URL instead returns IDENTITY_HOLD with
 *   { action:"confirm-employer", url, reportPath?, instruction }
 * so a correctly evaluated employer URL is never looped back to evaluate.
 *
 * Malformed arguments are `E_FLAG` (exit 2). Expected refusals are returned.
 */

import { execFile } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { RUN_ID_PATTERN, validate } from './contracts.mjs';
import { digest } from './store.mjs';
import { isClosureEvidence } from '../../career-ops/liveness-core.mjs';
import { getCareerOpsRoot, resolveTrackerPath } from '../../career-ops/path-resolver.mjs';
import {
  firstLinkTarget, normalizeTextKey, unwrapReportUrlToken,
} from '../../career-ops/tracker-parse.mjs';
import { canonicalJobKey, isAggregatorUrl } from '../../career-ops/url-key.mjs';
import { readReport } from '../../career-ops/web/src/lib/report-header.mjs';
import { applyPostingUrl, postingHref } from '../../career-ops/web/src/lib/posting-url.mjs';
import { isReservedReportFile } from '../../career-ops/web/src/lib/report-files.mjs';
import { parseApplications } from '../../career-ops/web/src/lib/tracker-table.mjs';
import { trackerLinkDirs } from '../../career-ops/web/src/lib/core/tracker-files.mjs';

const SELF_DIR = path.dirname(fileURLToPath(import.meta.url));
const WORKSPACE = path.resolve(SELF_DIR, '..', '..');
const DEFAULT_REAL_DATA = path.join(WORKSPACE, 'career-ops', 'data');
const CHECK_LIVENESS = path.join(WORKSPACE, 'career-ops', 'check-liveness.mjs');
const PREPARE_APPLICATION = path.join(WORKSPACE, 'career-ops', 'prepare-application.mjs');
const LIVENESS_TIMEOUT_MS = 120_000;
const SHA256 = /^[0-9a-f]{64}$/;
const REPORT_NAME = /^0*(\d+)-.*\.md$/i;
const VERDICT_LINE = /^(?:✅|❌|⚠️)\s+(active|expired|uncertain)\b(.*)$/u;
const HTTP_URL = /^https?:\/\/\S+$/i;
// Same hosts prepare-application.mjs accepts. A command is offered only when
// that upstream script can actually parse the posting and a real PDF exists.
const PREPARE_APPLICATION_HOSTS = new Set([
  'boards.greenhouse.io',
  'job-boards.greenhouse.io',
  'job-boards.eu.greenhouse.io',
  'greenhouse.io',
  'jobs.ashbyhq.com',
  'ashbyhq.com',
  'jobs.lever.co',
  'jobs.eu.lever.co',
  'lever.co',
]);
const GAP_SOURCES = new Set(['freehire', 'query', 'gap']);
const GREENHOUSE_HOSTS = new Set([
  'boards.greenhouse.io', 'job-boards.greenhouse.io', 'job-boards.eu.greenhouse.io', 'greenhouse.io',
]);
const ASHBY_HOSTS = new Set(['jobs.ashbyhq.com', 'ashbyhq.com']);
const LEVER_HOSTS = new Set(['jobs.lever.co', 'jobs.eu.lever.co', 'lever.co']);
const SAFE_SLUG = /^[a-zA-Z0-9._-]+$/;

const fail = (code, message) => Object.assign(
  new Error(`${code}: ${message}`), { code, exit: 2 },
);

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function cancelled(base) {
  return {
    ...base,
    state: 'cancelled',
    reason: 'CANCELLED',
    detail: 'handoff cancelled before completion',
    next: null,
    apply: null,
    handoff: null,
  };
}

function blocked(base, reason, detail, extra = {}) {
  return {
    ...base,
    ...extra,
    state: 'blocked',
    reason,
    detail,
    apply: null,
    handoff: null,
  };
}

function readJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return null;
  }
}

function readJsonl(file) {
  let text;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch {
    return null;
  }
  const rows = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    try {
      rows.push(JSON.parse(line));
    } catch {
      return null;
    }
  }
  return rows;
}

function within(root, target) {
  const rel = path.relative(root, target);
  return rel === '' || (rel !== '..' && !rel.startsWith(`..${path.sep}`)
    && !path.isAbsolute(rel));
}

function resolveRoots(options) {
  const env = options.env ?? process.env;
  // Reports and the tracker follow the upstream data root from path-resolver,
  // not the coordinator's private realData default. An explicit careerOpsRoot
  // is an injection seam for offline tests; an injected env's explicit root is
  // resolved against the code root exactly as path-resolver does.
  let careerRoot;
  if (options.careerOpsRoot) {
    careerRoot = path.resolve(options.careerOpsRoot);
  } else if (options.env && options.env !== process.env
      && (options.env.CAREER_OPS_ROOT?.trim() || options.env.CAREER_OPS_DATA_DIR?.trim())) {
    const explicit = options.env.CAREER_OPS_ROOT?.trim()
      || options.env.CAREER_OPS_DATA_DIR?.trim();
    careerRoot = path.resolve(path.join(WORKSPACE, 'career-ops'), explicit);
  } else {
    careerRoot = path.resolve(getCareerOpsRoot());
  }
  const realData = path.resolve(
    options.realData || env.CAREER_OPS_INGEST_DATA || DEFAULT_REAL_DATA,
  );
  const dataRoot = path.resolve(
    options.dataRoot || env.CAREER_OPS_INGEST_ROOT || path.join(realData, 'ingest-v1'),
  );
  const reportsRoot = path.resolve(options.reportsRoot || path.join(careerRoot, 'reports'));
  let trackerPath;
  if (options.trackerPath) {
    trackerPath = path.resolve(options.trackerPath);
  } else if (options.env && options.env !== process.env
      && options.env.CAREER_OPS_TRACKER?.trim()) {
    trackerPath = path.resolve(
      path.join(WORKSPACE, 'career-ops'), options.env.CAREER_OPS_TRACKER.trim(),
    );
  } else {
    trackerPath = path.resolve(resolveTrackerPath(careerRoot));
  }
  return { careerRoot, realData, dataRoot, reportsRoot, trackerPath };
}

function reportNumber(file) {
  const match = REPORT_NAME.exec(path.basename(file));
  return match ? Number.parseInt(match[1], 10) : null;
}

function postingKeys(job) {
  const keys = new Set();
  for (const value of [job.url, job.employerUrl]) {
    if (typeof value !== 'string' || value.length === 0) continue;
    const key = canonicalJobKey(value);
    if (key) keys.add(key);
  }
  return keys;
}

function reportParts(title) {
  if (typeof title !== 'string' || title.trim() === '') return { company: null, role: null };
  const parts = title.split(/\s+[—–-]\s+/);
  if (parts.length < 2) return { company: null, role: null };
  const company = parts[0].trim();
  const role = parts.slice(1).join(' — ').trim();
  return {
    company: company.length > 0 ? company : null,
    role: role.length > 0 ? role : null,
  };
}

function resolvePdf(careerRoot, raw) {
  if (typeof raw !== 'string' || !/\.pdf$/i.test(raw.trim())) return null;
  const candidate = path.resolve(careerRoot, raw.trim());
  const output = path.join(careerRoot, 'output');
  let candidateReal;
  let outputReal;
  try {
    candidateReal = fs.realpathSync(candidate);
    outputReal = fs.realpathSync(output);
  } catch {
    return null;
  }
  if (!within(outputReal, candidateReal)) return null;
  try {
    if (!fs.statSync(candidateReal).isFile() || fs.statSync(candidateReal).size === 0) return null;
  } catch {
    return null;
  }
  return path.relative(careerRoot, candidateReal);
}

function readReportFile(file, reportsRoot, rootReal, careerRoot) {
  let real;
  try {
    real = fs.realpathSync(file);
  } catch {
    return { error: 'REPORT_INVALID', detail: `cannot read report ${file}` };
  }
  if (!within(rootReal, real)) {
    return { error: 'REPORT_OUTSIDE_ROOT', detail: `report escapes ${reportsRoot}` };
  }
  let text;
  try {
    text = fs.readFileSync(real, 'utf8');
  } catch {
    return { error: 'REPORT_INVALID', detail: `cannot read report ${file}` };
  }
  const parsed = readReport(text);
  const field = (name) => parsed.fields.find((item) => item.label === name)?.value ?? null;
  // `url` keeps the full-text extraction used for report identity. `headerValue`
  // is the structured header parser's raw trimmed URL field; the Apply route
  // passes it unchanged to applyPostingUrl exactly as the UI does.
  let url = null;
  const urlMatch = /\*\*URL:\*\*[ \t]*(\S+)/.exec(text);
  if (urlMatch) {
    const token = unwrapReportUrlToken(urlMatch[1]);
    if (HTTP_URL.test(token)) url = token;
  }
  let headerValue = field('URL');
  if (headerValue) headerValue = headerValue.trim();
  else headerValue = null;
  let rawPdf = field('PDF');
  if (!rawPdf) {
    const pdfMatch = /\*\*PDF:\*\*[ \t]*([^\s|]+)/.exec(text);
    if (pdfMatch) rawPdf = pdfMatch[1];
  }
  const parts = reportParts(parsed.title);
  return {
    number: reportNumber(file),
    file: path.basename(file),
    path: real,
    company: parts.company,
    role: parts.role,
    title: parsed.title,
    url,
    headerValue,
    pdf: resolvePdf(careerRoot, rawPdf),
  };
}

// Require employer AND posting identity. The report's company must match the
// Job's company, and its canonical posting URL must be one of the Job's
// canonical URLs. A mutable company/title pair alone never passes.
function reportIdentity(job, report) {
  if (isAggregatorBlindSpot(job)) {
    return {
      ok: false,
      blindSpot: true,
      detail: 'shortlist URL is a gap aggregator without a verified employer URL',
    };
  }
  if (!report.company) {
    return { ok: false, detail: `report ${report.file} has no parseable employer title` };
  }
  if (normalizeTextKey(report.company) !== normalizeTextKey(job.company)) {
    return {
      ok: false,
      detail: `report ${report.file} is for ${report.company}, not ${job.company}`,
    };
  }
  if (!report.url) {
    return {
      ok: false,
      detail: `report ${report.file} has no canonical posting URL`,
    };
  }
  if (!postingKeys(job).has(canonicalJobKey(report.url))) {
    return {
      ok: false,
      detail: `report ${report.file} URL is not the shortlisted posting`,
    };
  }
  return { ok: true, detail: 'employer + posting URL' };
}

function listReportFiles(reportsRoot) {
  try {
    return fs.readdirSync(reportsRoot)
      .filter((name) => name.toLowerCase().endsWith('.md'))
      .sort((left, right) => Buffer.compare(
        Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'),
      ));
  } catch {
    return [];
  }
}

function reportsRootReal(reportsRoot) {
  try {
    return fs.realpathSync(reportsRoot);
  } catch {
    return null;
  }
}

function selectReport({ options, reportsRoot, careerRoot, job }) {
  const rootReal = reportsRootReal(reportsRoot);
  if (!rootReal) {
    return { error: 'REPORT_MISSING', detail: `reports directory not found: ${reportsRoot}` };
  }

  if (options.reportPath !== undefined && options.reportPath !== null) {
    const requested = path.resolve(reportsRoot, options.reportPath);
    const report = readReportFile(requested, reportsRoot, rootReal, careerRoot);
    if (report.error) return report;
    const identity = reportIdentity(job, report);
    if (!identity.ok) return { error: 'IDENTITY_MISMATCH', detail: identity.detail };
    return { report: { ...report, identity: identity.detail } };
  }

  const matches = [];
  for (const name of listReportFiles(reportsRoot)) {
    const report = readReportFile(path.join(reportsRoot, name), reportsRoot, rootReal, careerRoot);
    if (report.error) continue;
    const identity = reportIdentity(job, report);
    if (identity.ok) matches.push({ ...report, identity: identity.detail });
  }
  if (matches.length === 0) {
    return {
      error: 'REPORT_MISSING',
      detail: `no evaluated report proves ${job.company} at ${job.url}`,
    };
  }
  if (matches.length > 1) {
    return {
      error: 'REPORT_AMBIGUOUS',
      detail: `${matches.length} reports match the shortlisted posting: `
        + matches.map((report) => report.file).join(', '),
    };
  }
  return { report: matches[0] };
}

function isAggregatorBlindSpot(job) {
  return !job.employerUrl
    && job.nativeKept === false
    && GAP_SOURCES.has(String(job.source).toLowerCase());
}

// Mirror the Apply UI's report lookup: the Report cell only (never Notes), a
// lowercase `.md` link target resolved from the UI's tracker-link directories
// then the career root, canonically contained in the real career root, and the
// exact canonical selected report. There is no numbered-file fallback.
function resolveUiReportPath(row, careerRoot, rootReal) {
  const linked = firstLinkTarget(row.report);
  if (!linked) return null;
  const raw = String(linked).trim().replace(/^<|>$/g, '');
  // UI filter is case-sensitive: an uppercase `.MD` link selects nothing.
  if (!raw.endsWith('.md') || isReservedReportFile(raw)) return null;
  const dirs = [...new Set([...trackerLinkDirs(careerRoot), careerRoot])];
  for (const dir of dirs) {
    const candidate = path.resolve(dir, raw);
    let real;
    try {
      real = fs.realpathSync(candidate);
    } catch {
      continue;
    }
    if (within(rootReal, real) && fs.statSync(real).isFile()) return real;
  }
  return null;
}

function canonicalPath(value) {
  try {
    return fs.realpathSync(value);
  } catch {
    return path.resolve(value);
  }
}

// Route only when the caller's tracker/reports are the same actual files the
// web UI reads. A custom reports/tracker option that does not match the UI
// paths falls back to manual review.
function uiPathsMatch(roots) {
  return canonicalPath(roots.trackerPath) === canonicalPath(resolveTrackerPath(roots.careerRoot))
    && canonicalPath(roots.reportsRoot) === canonicalPath(path.join(roots.careerRoot, 'reports'));
}

// `/pipeline/<id>/apply` takes the tracker/application number. Emit it only
// when the row resolves to the exact selected report, the tracker ID is unique
// across every web-parsed tracker row, and the UI destination is proven by the
// tracker URL cell or the raw structured report header value. The inline
// full-text URL is not proof. Every known Apply Link must also agree, and the
// effective applyPostingUrl destination must match the shortlisted Job.
function resolveTrackerRow({ roots, job, report }) {
  if (!uiPathsMatch(roots)) {
    return { trackerId: null, detail: 'custom paths are not the UI route' };
  }
  if (!fs.existsSync(roots.trackerPath)) {
    return { trackerId: null, detail: 'no tracker rows yet' };
  }
  let rootReal;
  try {
    rootReal = fs.realpathSync(roots.careerRoot);
  } catch {
    return { trackerId: null, detail: 'career root unreadable' };
  }
  let text;
  try {
    text = fs.readFileSync(roots.trackerPath, 'utf8');
  } catch (error) {
    return { trackerId: null, detail: `tracker unreadable: ${error?.message ?? error}` };
  }

  // Same row semantics as the web Apply route (parseApplications, not a local
  // re-parse): indented rows, alias headers and legacy layout all count.
  let rows;
  try {
    rows = parseApplications(
      text, roots.careerRoot, path.join(WORKSPACE, 'career-ops'),
    );
  } catch (error) {
    return { trackerId: null, detail: `tracker parser failed: ${error?.message ?? error}` };
  }
  const idCounts = new Map();
  for (const row of rows) {
    const id = Number.parseInt(row.n, 10);
    if (!Number.isInteger(id)) continue;
    idCounts.set(id, (idCounts.get(id) ?? 0) + 1);
  }

  const wanted = postingKeys(job);
  const ids = new Set();
  const headerValue = report.headerValue ?? '';
  const headerHref = postingHref(headerValue);
  for (const row of rows) {
    const id = Number.parseInt(row.n, 10);
    if (!Number.isInteger(id)) continue;
    if (resolveUiReportPath(row, roots.careerRoot, rootReal) !== report.path) continue;
    const trackerUrl = postingHref(row.url);
    // Without a tracker URL cell or the structured header value there is no
    // non-inline proof of the UI destination.
    if (!trackerUrl && !headerHref) continue;
    const applyLinkCell = row.applyLink ?? '';
    const applyLink = postingHref(applyLinkCell);
    const candidates = [trackerUrl, headerHref, applyLink].filter(Boolean);
    if (candidates.length === 0) continue;
    if (!candidates.every((value) => wanted.has(canonicalJobKey(value)))) continue;
    // Pass the raw header value and raw Apply Link exactly as the UI does.
    const effective = applyPostingUrl(headerValue, row.url, applyLinkCell);
    if (!effective || !wanted.has(canonicalJobKey(effective))) continue;
    ids.add(id);
  }

  const matching = [...ids];
  if (matching.length !== 1) {
    return { trackerId: null, detail: 'tracker route is ambiguous or unproven' };
  }
  const trackerId = matching[0];
  if (idCounts.get(trackerId) !== 1) {
    return { trackerId: null, detail: `tracker #${trackerId} is not unique` };
  }
  return { trackerId, detail: `tracker #${trackerId}` };
}

function evaluateNext(job) {
  const url = job.employerUrl || job.url;
  return {
    action: 'evaluate',
    mode: 'auto-pipeline',
    company: job.company,
    title: job.title,
    url,
    request: `Evaluate this JD with career-ops auto-pipeline: ${url}`,
    submit: false,
  };
}

function employerCandidate(job, reportsRoot, careerRoot) {
  const rootReal = reportsRootReal(reportsRoot);
  if (!rootReal) return null;
  const candidates = [];
  for (const name of listReportFiles(reportsRoot)) {
    const report = readReportFile(path.join(reportsRoot, name), reportsRoot, rootReal, careerRoot);
    if (report.error || !report.company || !report.role) continue;
    if (normalizeTextKey(report.company) !== normalizeTextKey(job.company)) continue;
    if (normalizeTextKey(report.role) !== normalizeTextKey(job.title)) continue;
    candidates.push(report);
  }
  return candidates.length === 0 ? null : candidates;
}

// A gap/freehire shortlist URL is an aggregator without a verified employer
// URL. No report can prove employer identity, so hold and tell the applicant
// how to confirm it instead of evaluating the aggregate URL again.
function identityHoldNext(job, candidates) {
  const employer = (candidates ?? []).find((report) =>
    typeof report.url === 'string' && !isAggregatorUrl(report.url));
  const report = employer ?? candidates?.[0] ?? null;
  const url = employer?.url ?? report?.url ?? job.url;
  return {
    action: 'confirm-employer',
    company: job.company,
    title: job.title,
    url,
    reportPath: report?.path ?? null,
    reportNumber: report?.number ?? null,
    instruction: report
      ? 'The shortlist URL is an aggregator and has no verified employer URL. '
        + 'Review the evaluated report and confirm it is this posting at the employer; '
        + 'record that employer URL before applying.'
      : 'The shortlist URL is an aggregator and has no verified employer URL. '
        + 'Confirm the employer posting before applying; do not re-evaluate the aggregate URL.',
    submit: false,
    markApplied: false,
  };
}

function supportedApplyUrl(job, report) {
  const keys = postingKeys(job);
  for (const value of [job.employerUrl, job.url, report.url]) {
    if (typeof value !== 'string' || !HTTP_URL.test(value) || !prepareApplicationDetects(value)) {
      continue;
    }
    if (keys.has(canonicalJobKey(value))) return value;
  }
  return null;
}

// Mirrors prepare-application.mjs's host + path recognition so a command is
// offered only for a URL that upstream can actually parse.
function prepareApplicationDetects(raw) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  // Exact parsed HTTPS URL and host: no HTTP, no trailing-dot fold, no retry.
  if (url.protocol !== 'https:' || url.hostname.endsWith('.')) return false;
  if (url.username || url.password) return false;
  const host = url.hostname;
  if (!PREPARE_APPLICATION_HOSTS.has(host)) return false;
  const path = url.pathname;
  if (GREENHOUSE_HOSTS.has(host)) {
    const match = /^\/([^/]+)\/jobs\/(\d+)/.exec(path);
    return Boolean(match && SAFE_SLUG.test(match[1]));
  }
  if (ASHBY_HOSTS.has(host) || LEVER_HOSTS.has(host)) {
    const match = /^\/([^/]+)\/([^/?#]+)/.exec(path);
    return Boolean(match && SAFE_SLUG.test(match[1]) && SAFE_SLUG.test(match[2]));
  }
  return false;
}

function applyCommand({ careerRoot, report, url }) {
  return {
    executable: 'node',
    script: PREPARE_APPLICATION,
    args: ['--url', url, '--pdf', report.pdf],
    cwd: careerRoot,
    readOnly: true,
    submit: false,
    requires: [],
  };
}

function manualReview({ url, report }) {
  return {
    action: 'review-manually',
    url,
    reportPath: report.path,
    reportNumber: report.number,
    instruction: 'Open the verified posting and compare it with the selected report. '
      + 'This handoff never submits or marks the lead applied; submit in the employer form.',
    submit: false,
    markApplied: false,
  };
}

function normalizeLiveness(verdict, url) {
  if (isObject(verdict) && typeof verdict.result === 'string') {
    if (verdict.result === 'active') {
      return {
        state: 'active', code: verdict.code ?? null,
        detail: verdict.reason ?? 'active', url,
      };
    }
    if (verdict.result === 'expired') {
      if (isClosureEvidence(verdict)) {
        return {
          state: 'closed', code: verdict.code ?? null,
          detail: verdict.reason ?? 'closed', url,
        };
      }
      return {
        state: 'unverified', code: verdict.code ?? null,
        detail: verdict.reason ?? 'expired verdict without closure evidence', url,
      };
    }
    return {
      state: 'unverified', code: verdict.code ?? null,
      detail: verdict.reason ?? `uncertain liveness result ${verdict.result}`, url,
    };
  }
  if (isObject(verdict) && verdict.state === 'active') {
    return { state: 'active', code: verdict.code ?? null, detail: 'active', url };
  }
  if (isObject(verdict) && verdict.state === 'closed') {
    return { state: 'closed', code: verdict.code ?? null, detail: 'closed', url };
  }
  return { state: 'unverified', code: null, detail: 'liveness probe returned no verdict', url };
}

function parseCliVerdict(stdout, requestedUrl) {
  for (const raw of String(stdout).split('\n')) {
    const line = raw.trim();
    const match = VERDICT_LINE.exec(line);
    if (!match) continue;
    const seenMatch = /\bhttps?:\/\/\S+/.exec(match[2]);
    const seen = seenMatch ? seenMatch[0].replace(/[.,;]+$/, '') : null;
    if (seen && canonicalJobKey(seen) !== canonicalJobKey(requestedUrl)) continue;
    return {
      result: match[1],
      code: null,
      reason: line,
      url: seen ?? requestedUrl,
    };
  }
  return null;
}

function execFileAsync(file, args, options) {
  return new Promise((resolve) => {
    execFile(file, args, options, (error, stdout, stderr) => {
      resolve({ error, stdout: stdout ?? '', stderr: stderr ?? '' });
    });
  });
}

async function checkLivenessViaCli({ url, command, env, signal, timeoutMs }) {
  const script = path.resolve(command || CHECK_LIVENESS);
  if (!fs.existsSync(script)) {
    return {
      result: 'uncertain',
      code: 'check_liveness_missing',
      reason: `check-liveness script not found: ${script}`,
      url,
    };
  }
  // Read-only by construction: --no-record writes no scan-history/liveness row,
  // and this runner never passes --tracker, --discard-expired or --apply.
  const { error, stdout, stderr } = await execFileAsync(
    process.execPath,
    [script, '--no-record', url],
    {
      cwd: WORKSPACE,
      env,
      signal,
      timeout: timeoutMs ?? LIVENESS_TIMEOUT_MS,
      maxBuffer: 4 * 1024 * 1024,
    },
  );
  const parsed = parseCliVerdict(stdout, url);
  if (parsed) return parsed;
  if (signal?.aborted) {
    return { result: 'uncertain', code: 'check_liveness_aborted', reason: 'aborted', url };
  }
  const detail = (stderr || stdout || error?.message || 'no verdict').trim().split('\n')[0];
  return {
    result: 'uncertain',
    code: error?.code === 'ETIMEDOUT' ? 'check_liveness_timeout' : 'check_liveness_unparsed',
    reason: `check-liveness produced no verdict: ${detail}`,
    url,
  };
}

function publicJob(job) {
  return {
    company: job.company,
    title: job.title,
    url: job.url,
    employerUrl: job.employerUrl ?? null,
    req: job.req ?? null,
    source: job.source,
    board: job.board ?? null,
  };
}

/**
 * Resolve one published shortlist row to a reviewable Apply handoff.
 * Read-only and idempotent; see the module comment for the full contract.
 */
export async function prepareHandoff(runId, jobHash, options = {}) {
  if (typeof runId !== 'string' || !RUN_ID_PATTERN.test(runId)) {
    throw fail('E_FLAG', 'runId must be a coordinator run id');
  }
  if (typeof jobHash !== 'string' || !SHA256.test(jobHash)) {
    throw fail('E_FLAG', 'jobHash must be a lowercase SHA-256');
  }
  if (!isObject(options)) throw fail('E_FLAG', 'options must be an object');
  if (options.reportPath !== undefined && options.reportPath !== null
      && (typeof options.reportPath !== 'string' || options.reportPath.trim() === '')) {
    throw fail('E_FLAG', 'reportPath must be a non-empty string');
  }
  if (options.livenessRunner !== undefined && options.livenessRunner !== null
      && typeof options.livenessRunner !== 'function') {
    throw fail('E_FLAG', 'livenessRunner must be a function');
  }
  if (options.livenessCommand !== undefined && options.livenessCommand !== null
      && (typeof options.livenessCommand !== 'string' || options.livenessCommand.trim() === '')) {
    throw fail('E_FLAG', 'livenessCommand must be a non-empty string');
  }

  const signal = options.signal;
  const roots = resolveRoots(options);
  const base = {
    runId,
    jobHash,
    runState: null,
    job: null,
    report: null,
    liveness: null,
    checks: [],
    detail: null,
    next: null,
    apply: null,
    handoff: null,
  };

  if (signal?.aborted) return cancelled(base);

  // Run admission + published shortlist.
  const runDir = path.join(roots.dataRoot, 'runs', runId);
  if (!fs.existsSync(runDir)) {
    return blocked(base, 'RUN_NOT_FOUND', `no run ${runId} under ${roots.dataRoot}`);
  }
  const receipt = readJson(path.join(runDir, 'receipt.json'));
  if (!receipt) return blocked(base, 'RUN_INVALID', `run ${runId} has no readable receipt`);
  try {
    validate('Receipt', receipt);
  } catch (error) {
    return blocked(base, 'RUN_INVALID', `run ${runId} receipt is invalid: ${error.message}`);
  }
  if (receipt.runId !== runId) {
    return blocked(base, 'RUN_MISMATCH',
      `receipt runId ${receipt.runId} does not match selected run ${runId}`);
  }
  const meta = readJson(path.join(runDir, 'run.json'));
  if (meta && meta.runId !== undefined && meta.runId !== runId) {
    return blocked(base, 'RUN_MISMATCH',
      `run.json runId ${meta.runId} does not match selected run ${runId}`);
  }
  base.runState = receipt.state;
  base.checks.push({ name: 'run', ok: true, detail: `${runId} (${receipt.state})` });

  if (signal?.aborted) return cancelled(base);

  const shortRows = readJsonl(path.join(runDir, 'shortlist.jsonl'));
  const jobRows = readJsonl(path.join(runDir, 'shortlist-jobs.jsonl'));
  if (shortRows === null || jobRows === null) {
    return blocked(base, 'SHORTLIST_MISSING', `run ${runId} has no readable published shortlist`);
  }
  base.checks.push({
    name: 'shortlist', ok: true, detail: `${shortRows.length} shortlisted row(s)`,
  });

  const rows = shortRows.filter((row) => isObject(row) && row.job_hash === jobHash);
  if (rows.length === 0) {
    return blocked(base, 'JOB_NOT_SHORTLISTED',
      `${jobHash} is not on run ${runId}'s published shortlist`);
  }
  if (rows.length !== 1) {
    return blocked(base, 'SHORTLIST_INVALID',
      `run ${runId} has ${rows.length} shortlist rows for ${jobHash}`);
  }

  const jobs = jobRows.filter((job) => {
    if (!isObject(job)) return false;
    try {
      validate('Job', job);
      return digest(job) === jobHash;
    } catch {
      return false;
    }
  });
  if (jobs.length !== 1) {
    return blocked(base, 'SHORTLIST_INVALID',
      `run ${runId} does not hold exactly one Job for ${jobHash}`);
  }
  const job = jobs[0];
  base.job = publicJob(job);

  const row = rows[0];
  if (row.company !== job.company || row.title !== job.title || row.url !== job.url) {
    return blocked(base, 'SHORTLIST_INVALID',
      `shortlist row ${jobHash} does not match its pinned Job`);
  }
  base.checks.push({
    name: 'identity', ok: true, detail: `${job.company} — ${job.title}`,
  });

  // Existing evaluation report, matched by employer + posting identity.
  const selected = selectReport({
    options, reportsRoot: roots.reportsRoot, careerRoot: roots.careerRoot, job,
  });
  if (selected.error) {
    if (isAggregatorBlindSpot(job)) {
      const candidates = employerCandidate(job, roots.reportsRoot, roots.careerRoot);
      return blocked(base, 'IDENTITY_HOLD',
        'shortlist URL is a gap aggregator without a verified employer URL',
        { next: identityHoldNext(job, candidates) });
    }
    const next = selected.error === 'REPORT_MISSING' || selected.error === 'IDENTITY_MISMATCH'
      ? evaluateNext(job)
      : null;
    return blocked(base, selected.error, selected.detail, { next });
  }
  base.report = {
    number: selected.report.number,
    file: selected.report.file,
    path: selected.report.path,
    company: selected.report.company,
    title: selected.report.title,
    url: selected.report.url,
    pdf: selected.report.pdf,
    identity: selected.report.identity,
  };
  base.checks.push({
    name: 'report', ok: true, detail: `${selected.report.file} (${selected.report.identity})`,
  });

  if (signal?.aborted) return cancelled(base);

  // Liveness uses the verified employer URL when available. Production is the
  // upstream check-liveness CLI in --no-record mode; a local fixture command or
  // runner is injectable for offline tests.
  const livenessUrl = typeof job.employerUrl === 'string' && HTTP_URL.test(job.employerUrl)
    ? job.employerUrl
    : job.url;
  let verdict;
  try {
    if (typeof options.livenessRunner === 'function') {
      verdict = await options.livenessRunner({
        url: livenessUrl, job, signal, env: options.env ?? process.env,
      });
    } else {
      verdict = await checkLivenessViaCli({
        url: livenessUrl,
        command: options.livenessCommand,
        env: options.env ?? process.env,
        signal,
        timeoutMs: options.livenessTimeoutMs,
      });
    }
  } catch (error) {
    if (signal?.aborted) return cancelled(base);
    base.liveness = {
      state: 'unverified', code: null, detail: error?.message ?? String(error), url: livenessUrl,
    };
    base.checks.push({ name: 'liveness', ok: false, detail: base.liveness.detail });
    return blocked(base, 'LIVENESS_UNVERIFIED', base.liveness.detail);
  }
  if (signal?.aborted) return cancelled(base);

  base.liveness = normalizeLiveness(verdict, livenessUrl);
  if (base.liveness.state === 'closed') {
    base.checks.push({ name: 'liveness', ok: false, detail: base.liveness.detail });
    return blocked(base, 'POSTING_CLOSED', base.liveness.detail);
  }
  if (base.liveness.state !== 'active') {
    base.checks.push({ name: 'liveness', ok: false, detail: base.liveness.detail });
    return blocked(base, 'LIVENESS_UNVERIFIED', base.liveness.detail);
  }
  base.checks.push({ name: 'liveness', ok: true, detail: base.liveness.detail });

  // Apply target: a verified tracker/application route when one exists;
  // otherwise only a command the upstream script actually supports, with a
  // real PDF; otherwise an explicit manual review of the verified posting.
  const tracker = resolveTrackerRow({ roots, job, report: selected.report });
  const selector = tracker.trackerId === null ? null : `/pipeline/${tracker.trackerId}/apply`;
  const supportedUrl = supportedApplyUrl(job, selected.report);
  const command = !selector && supportedUrl && selected.report.pdf
    ? applyCommand({ careerRoot: roots.careerRoot, report: selected.report, url: supportedUrl })
    : null;
  const apply = {
    kind: selector ? 'apply-ui' : (command ? 'upstream-command' : 'manual-review'),
    selector,
    trackerId: tracker.trackerId,
    reportNumber: selected.report.number,
    url: livenessUrl,
    command,
    manual: selector ? null : manualReview({ url: livenessUrl, report: selected.report }),
    submit: false,
    markApplied: false,
  };

  return {
    ...base,
    state: 'ready',
    reason: null,
    detail: `ready for assisted review: ${job.company} — ${job.title}`,
    next: {
      action: 'apply',
      via: apply.kind,
      selector,
      url: livenessUrl,
      submit: false,
    },
    apply,
    handoff: {
      mode: 'apply',
      action: 'review-application',
      runId,
      jobHash,
      company: job.company,
      title: job.title,
      url: job.url,
      employerUrl: job.employerUrl ?? null,
      reportPath: selected.report.path,
      reportFile: selected.report.file,
      reportNumber: selected.report.number,
      trackerId: tracker.trackerId,
      applySelector: selector,
      submit: false,
      markApplied: false,
    },
  };
}
