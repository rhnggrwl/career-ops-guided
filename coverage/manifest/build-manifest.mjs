#!/usr/bin/env node
/**
 * build-manifest.mjs — board rows to the scanner's directory JSON.
 *
 * Import-safe conversion library (no side effects, no network) plus the
 * historical CLI:
 *
 *   node build-manifest.mjs <discovered.tsv> <out-dir> [--allow-low]
 *
 * The CLI writes <out>/data/cache/ats-companies/<ats>.json and
 * <out>/manifest.json. boardEntry() is shared with tools/ingest/assign.mjs so
 * assignment and the manifest agree on every upstream data-row shape:
 *
 *   greenhouse|lever|ashby|bamboohr|join|icims|workable   slug string
 *   workday                                              tenant|instance|site string
 *   paylocity                                            {guid,name,jobs} object
 *
 * Anything without a scanner walker is skipped; Workday junk tenants
 * (wd1, wd5, ...) and malformed keys are skipped rather than guessed.
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const SLUG_RE = /^[A-Za-z0-9._-]+$/;
const GUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const WORKDAY_JUNK_TENANT_RE = /^wd\d+$/i;
const utf8Compare = (a, b) => Buffer.compare(Buffer.from(String(a), "utf8"), Buffer.from(String(b), "utf8"));

export const SOURCES = Object.freeze([
  'greenhouse', 'lever', 'ashby', 'workday', 'icims', 'bamboohr', 'join',
  'paylocity', 'workable',
]);
const SOURCE_SET = new Set(SOURCES);
export const MIN_CONFIDENCE = Object.freeze(['high', 'medium']);

// Mirrors the datasets in career-ops/scan-ats-full.mjs SOURCES.
const DATASET_BASE = 'https://raw.githubusercontent.com/Feashliaa/job-board-aggregator/main/data';
export const DATASET_URLS = Object.freeze({
  greenhouse: `${DATASET_BASE}/greenhouse_companies.json`,
  lever: `${DATASET_BASE}/lever_companies.json`,
  ashby: `${DATASET_BASE}/ashby_companies.json`,
  workday: `${DATASET_BASE}/workday_companies.json`,
  icims: `${DATASET_BASE}/icims_companies.json`,
  bamboohr: `${DATASET_BASE}/bamboohr_companies.json`,
  join: 'https://join.com/companies/sitemap.xml',
  paylocity: `${DATASET_BASE}/paylocity_companies_clean.json`,
});
export const WORKABLE_FEED_URL = 'https://www.workable.com/boards/workable.xml';

// Possible hosts per source, including the real board and API aliases the
// upstream providers contact. All boards in a single-host source share this
// set, so they partition as one unit regardless of which alias is used.
export const SOURCE_HOSTS = Object.freeze({
  greenhouse: Object.freeze([
    'boards-api.greenhouse.io', 'boards.eu.greenhouse.io', 'boards.greenhouse.io',
    'job-boards.eu.greenhouse.io', 'job-boards.greenhouse.io',
  ]),
  lever: Object.freeze([
    'api.eu.lever.co', 'api.lever.co', 'jobs.eu.lever.co', 'jobs.lever.co',
  ]),
  ashby: Object.freeze(['api.ashbyhq.com', 'jobs.ashbyhq.com']),
  join: Object.freeze(['join.com']),
  paylocity: Object.freeze(['recruiting.paylocity.com']),
  workable: Object.freeze(['www.workable.com']),
});

/**
 * iCIMS host candidates, mirroring scan-ats-full.mjs:
 * a bare tenant gets the prefixed host first with the as-is host as fallback;
 * an entry that already starts with "careers-" is a single host. The union of
 * these primary/fallback sets is what assignment partitions on.
 */
export function icimsHostCandidates(slug) {
  const s = String(slug ?? '').toLowerCase().replace(/^-+/, '');
  if (!s) return [];
  const asIs = `${s}.icims.com`;
  const prefixed = `careers-${s}.icims.com`;
  if (s.startsWith('careers-')) return [asIs];
  return s.includes('careers') ? [asIs, prefixed] : [prefixed, asIs];
}

/**
 * Convert one upstream board row to {entry,hosts}. Returns null when the
 * source or key cannot be mapped without guessing. Hosts are lowercase.
 */
export function boardEntry(ats, key, company = '') {
  const source = String(ats ?? '').toLowerCase();
  const raw = String(key ?? '').trim();
  if (!SOURCE_SET.has(source) || !raw) return null;
  const name = typeof company === 'string' ? company : '';

  if (source === 'workday') {
    const parts = raw.split('|');
    if (parts.length !== 3 || !parts.every((p) => SLUG_RE.test(p))) return null;
    if (WORKDAY_JUNK_TENANT_RE.test(parts[0])) return null;
    return { entry: raw, hosts: [`${parts[0]}.${parts[1]}.myworkdayjobs.com`] };
  }
  if (source === 'paylocity') {
    if (!GUID_RE.test(raw)) return null;
    return { entry: { guid: raw, name, jobs: 0 }, hosts: ['recruiting.paylocity.com'] };
  }
  if (!SLUG_RE.test(raw)) return null;
  if (source === 'icims') {
    const hosts = icimsHostCandidates(raw);
    return hosts.length > 0 ? { entry: raw, hosts } : null;
  }
  if (source === 'bamboohr') {
    return { entry: raw, hosts: [`${raw}.bamboohr.com`] };
  }
  const host = SOURCE_HOSTS[source];
  return host ? { entry: raw, hosts: [...host] } : null;
}

/** Convert normalized row objects; returns buckets, skips and the row count. */
export function convertRows(rows, { allowLow = false } = {}) {
  const buckets = new Map();
  const skipped = [];
  const seen = new Set();
  let count = 0;

  for (const [index, row] of rows.entries()) {
    count++;
    const company = String(row.company ?? '').trim();
    const ats = String(row.ats ?? '').trim().toLowerCase();
    const key = String(row.board_key ?? '').trim();
    const confidence = String(row.confidence ?? '').trim().toLowerCase();

    if (!company || !ats) { skipped.push({ line: index + 2, company, why: 'missing company or ats' }); continue; }
    if (!SOURCE_SET.has(ats)) { skipped.push({ company, why: `unsupported ats "${ats}"` }); continue; }
    if (!MIN_CONFIDENCE.includes(confidence) && !(allowLow && confidence === 'low')) {
      skipped.push({ company, why: `confidence "${confidence}" below threshold` }); continue;
    }
    if (!key) { skipped.push({ company, why: 'missing board_key' }); continue; }

    const mapped = boardEntry(ats, key, company);
    if (!mapped) { skipped.push({ company, why: `invalid ${ats} key "${key}"` }); continue; }

    const dedupeKey = `${ats}\t${key}`;
    if (seen.has(dedupeKey)) { skipped.push({ company, why: 'duplicate board_key' }); continue; }
    seen.add(dedupeKey);
    if (!buckets.has(ats)) buckets.set(ats, []);
    buckets.get(ats).push(mapped.entry);
  }
  return { rows: count, buckets, skipped };
}

/** Write the directory JSON and manifest; returns the manifest object. */
export function writeManifest(outDir, result, { input = '', generatedAt = new Date().toISOString() } = {}) {
  const dest = path.join(outDir, 'data', 'cache', 'ats-companies');
  fs.mkdirSync(dest, { recursive: true });
  const written = {};
  for (const [ats, values] of [...result.buckets.entries()].sort(([a], [b]) => utf8Compare(a, b))) {
    const entries = ats === 'paylocity'
      ? values
      : [...new Set(values)].sort(utf8Compare);
    fs.writeFileSync(path.join(dest, `${ats}.json`), `${JSON.stringify(entries)}\n`);
    written[ats] = entries.length;
  }
  const manifest = {
    generatedAt,
    input: input ? path.resolve(input) : '',
    rows: result.rows,
    boards: Object.values(written).reduce((a, b) => a + b, 0),
    written,
    skippedCount: result.skipped.length,
    skipped: result.skipped.slice(0, 200),
  };
  fs.writeFileSync(path.join(outDir, 'manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
  return manifest;
}

function usage(msg) {
  if (msg) process.stderr.write(`build-manifest: ${msg}\n`);
  process.stderr.write('usage: node build-manifest.mjs <discovered.tsv> <out-dir> [--allow-low]\n');
  process.exit(2);
}

function main() {
  const [input, outDir] = process.argv.slice(2).filter((a) => !a.startsWith('--'));
  const allowLow = process.argv.includes('--allow-low');
  if (!input || !outDir) usage('missing arguments');
  if (!fs.existsSync(input)) usage(`input not found: ${input}`);

  const lines = fs.readFileSync(input, 'utf8').split(/\r?\n/).filter(Boolean);
  const header = lines.shift().split('\t').map((h) => h.trim().toLowerCase());
  for (const required of ['company', 'ats', 'board_key', 'confidence']) {
    if (!header.includes(required)) usage(`input header is missing "${required}"`);
  }
  const rows = lines.map((line) => {
    const cells = line.split('\t');
    const row = {};
    header.forEach((name, i) => { row[name] = cells[i] ?? ''; });
    return row;
  });

  const result = convertRows(rows, { allowLow });
  const manifest = writeManifest(outDir, result, { input });
  process.stdout.write(`${JSON.stringify({
    rows: result.rows, boards: manifest.boards, written: manifest.written,
    skipped: result.skipped.length,
  })}\n`);
}

const invoked = process.argv[1]
  ? import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href
  : false;
if (invoked) main();
