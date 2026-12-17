#!/usr/bin/env node
/**
 * fetch-extra.mjs — pull postings for the ATS boards freehire can crawl but
 * career-ops' own scanner does not, then run them through career-ops' filters.
 *
 * Independent writing is retired: `--write` fails early with E_USE_PUBLISHER.
 * The canonical collector (`tools/ingest/extra.mjs`) feeds the coordinated
 * publisher instead of mutating a live pipeline here.
 *
 * The sidecar is freehire's fetch-cli:
 *
 *   fetch-cli <provider> <board> [company]
 *
 * It prints one JSON object per posting on stdout and an `ok provider=… board=…
 * jobs=N` status line on stderr, exiting non-zero when the board fails.
 *
 * Selection:
 *   - recognized.tsv (company, source, board, canonical, ok) is the authority
 *     for provider+board. Rows with ok=1 whose source is in freehire's provider
 *     registry are candidates.
 *   - boards.tsv is the fallback for a company recognized.tsv has no usable
 *     provider+board for: use its `ats` and `board_key` when the ATS is also in
 *     the registry and board_key is set.
 *   - A provider that career-ops already sweeps (greenhouse, lever, ashby,
 *     bamboohr, join, icims, workday, paylocity, workable) is excluded either
 *     way: this is the "extra" lane, not a duplicate of the main scan.
 *
 * Filtering is career-ops' own: title/keyword matching, location, content,
 * seen-URL dedupe. They are imported from career-ops/scan.mjs so this script
 * cannot drift from the scanner. portals.yml is read with scan.mjs' YAML
 * loader. Pipeline and history default to scan.mjs' CAREER_OPS_ROOT-anchored
 * paths (which come from path-resolver.mjs), and are overridable for tests.
 *
 * usage:
 *   node coverage/extra-ats/fetch-extra.mjs
 *   node coverage/extra-ats/fetch-extra.mjs --write
 *   node coverage/extra-ats/fetch-extra.mjs --max-boards 20 --concurrency 2
 *   node coverage/extra-ats/fetch-extra.mjs --select-only --json
 *
 * Defaults: dry-run (no writes), concurrency 2, 240s per board. Two boards
 * that would talk to the same host never run at the same time.
 */

import { spawn } from 'node:child_process';
import { accessSync, constants as fsConstants, existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  buildContentFilterOrExit,
  buildLocationFilter,
  buildTitleFilter,
  buildTitleFilterOverrides,
  buildTitleFilterWithOverrides,
  loadSeenUrls,
  matchedTitleKeywords,
  scanHistoryPolicy,
  seenJobKey,
  APPLICATIONS_PATH,
  PIPELINE_PATH,
  PORTALS_PATH,
  SCAN_HISTORY_PATH,
} from '../../career-ops/scan.mjs';
import { loadYaml } from '../../career-ops/lib/yaml-document.mjs';
import { flagValue, hasFlag, validateFlags } from '../../career-ops/lib/cli-flags.mjs';
import { isMainModule } from '../../career-ops/lib/is-main-module.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, '..', '..');

export const DEFAULT_STALE_PATH = path.join(HERE, 'stale-boards.tsv');
export const DEFAULT_FETCH_CLI = process.env.FREEHIRE_FETCH_CLI
  || '/tmp/opencode/freehire/fetch-cli';
export const DEFAULT_BOARDS_PATH = path.join(REPO_ROOT, 'coverage/discovery/boards.tsv');
export const DEFAULT_RECOGNIZED_PATH = path.join(REPO_ROOT, 'coverage/discovery/recognized.tsv');
export const DEFAULT_CONCURRENCY = 2;
export const DEFAULT_TIMEOUT_SECONDS = 240;

/** Independent ledger writing is retired; acquisition belongs to the publisher. */
export const E_USE_PUBLISHER = 'E_USE_PUBLISHER';
const PUBLISHER_ONLY = Object.assign(
  new Error(`${E_USE_PUBLISHER}: --write is retired; collect through tools/ingest/extra.mjs and publish explicitly`),
  { code: E_USE_PUBLISHER },
);

/** Providers the main career-ops scan already sweeps. */
export const EXCLUDED_PROVIDERS = new Set([
  'greenhouse',
  'lever',
  'ashby',
  'bamboohr',
  'join',
  'icims',
  'workday',
  'paylocity',
  'workable',
]);

/**
 * Pinned-registry aliases that point at a native provider. They are valid
 * freehire adapters but belong to the main scan, not the extra lane:
 * ashbygraphql is Ashby's GraphQL fallback and workablemarketplace is
 * Workable's marketplace API.
 */
export const NATIVE_PROVIDER_ALIASES = Object.freeze({
  ashbygraphql: 'ashby',
  workablemarketplace: 'workable',
});

/** Native source behind a provider name, or null when it is genuinely extra. */
export function nativeProviderFor(provider) {
  const key = String(provider ?? '').trim().toLowerCase();
  if (EXCLUDED_PROVIDERS.has(key)) return key;
  return NATIVE_PROVIDER_ALIASES[key] ?? null;
}

/**
 * freehire's provider registry, extracted from the sidecar's own
 * internal/ingest/sources (`Provider() string` keys). The sidecar has no
 * "list providers" command, and probing fetch-cli would issue a live fetch, so
 * the registry is a snapshot. Override it with --providers-file when the
 * sidecar is rebuilt with new adapters.
 */
const BUILTIN_PROVIDERS = `
  10ml 2gis 4dayweek academictransfer adp adpmyjobs adzuna aijobs airswift alfabank alibaba
  alignerr amazon apple applicantstack applitrack appone arbeitnow arbeitsagentur arc ashby
  ashbygraphql asus authenticjobs avature aviasales avito awwwards bairesdev bamboohr bayt
  beehire beesite betterteam bizneo brassring breezy briefhq bullhorn bumeran cadremploi cake
  careerjet careerplug careersgov careerspage catchtalents catho catsone cbop cerulean
  charityjob civilservicejobs clearancejobs clearedjobs cleverstaff clinch comeet compleo
  computrabajo concludis cornerstone coveto crelate crossover cryptocurrencyjobs
  cryptojobslist cutshort cvbankas cvonline cvwarehouse darwinbox dassault dataart dayforce
  deel devglobaljobs digitalrecruiters djinni dodo domclick dover dribbble dualoo dvinci
  dynamitejobs earcu easycruit echojobs edjoin efinancialcareers eightfold emagine
  employercareers employmenthero emply empregos energyjobline engage enlizt epam eploy
  epreselec erecruiter ess eures factorial feinaactiva feishujobs firefish flatchr
  flexprofessionals foundit foxconn francetravail freework freshteam friendwork
  functionalworks garena geekhunter geekjob gem gemeentebanen gethired getmanfred getmatch
  getonbrd getro glints gohire golangjobs google gr8people gradcracker greenhouse greythr
  gulftalent gupy gusto habr_career hackernews halyk harri hcshiring helixjobs herkey herp hh
  hibob higherme himalayas hirebridge hireclick hirehive hireology hiringroom hiringthing
  homerun hrmanager hrmdirect hrmos hroffice hubstafftalent humanbit huntflow hurma hzz ibm
  icims idealtraits indeed infoempleo infojobs infojobsbr infostud inhire inploi instaffo
  instahyre intervieweb ismartrecruit itechart itjobs itviec japandev jazzhr jettycloud jibe
  job104 jobappnetwork jobbankca jobbankdk jobboardly jobdanmark jobgether jobicy jobindex
  jobkorea jobleads jobnet jobroom jobsacuk jobsch jobscore jobscz jobspage jobspresso
  jobstash jobteaser jobtech jobvite jobylon join jooble joppy joveo jumpit justremote
  kalibrr kariyernet karriereat kaspersky kaspi keka kenjo kontur kuper lamoda landingjobs
  lesta lever levtech likeit linkedin livehire loxo lumenalta luxoft magnit manatal mediatek
  megafon meincheckin meituan meta micro1 mindsight mojedelo mojposao mokahr mts mtslink
  mycareersfuture mynavi naukri naukrigulf neogov netempregos njoyn nodesk nofluffjobs
  northstone nsz occ odoo onapply onlyfy onstrider oorwin opencats optius oracle orion ozon
  pageup paradox paycom paycor paylocity peopleforce peoplesoft personio phenom pinpoint
  polymer posaohr potok powertofly pracuj profession prospective ptsecurity pyjamahr
  pythonorg quanta quickin radancy rapyd realtek recruitee recruiter_co_kr recruiterflow
  recruitify recruitingsolutions recrutei reed refline remotedotcom remoteok remotive remotli
  rexx rippling rostelecom rwb sapoemprego saramin sber scalis schoolspring seamlesshiring
  selectel selfrecruit senior servicepublic shine sitemapldjson skipthedrive smartrecruiters
  softgarden solides solidjobs sourceflow spainjobs spark speedrun staffam staffy
  startupandvc startupjobs successfactors swissdevjobs taleez talentadore talentbrew
  talentclue talentglade talenthr talentlyft talentsoft talentstorm taleo taleobe tbank
  teamex teamtailor techinasia techtree tecla telegramcareers tencent tenstreet thehub
  themuse tochka topco torre traffit trakstar trinethire trudvsem turijobs tyomarkkinatori
  uber ukg ukgready umantis unstop usajobs uzum vagas velorahr vention vietnamworks viterbit
  vk vouch wellfound werecruit werkenvoornederland weworkremotely work180 workable
  workablemarketplace workatastartup workday workingnomads workllama worknew workstream
  workwise wpyoast wttj wuzzuf x5 xing yandex yandexcrowd zohorecruit
`.trim().split(/\s+/);

export const BUILTIN_REGISTRY = new Set(BUILTIN_PROVIDERS);

// ── Input readers ───────────────────────────────────────────────────

function bodyLines(file) {
  return readFileSync(file, 'utf8').split(/\r?\n/).filter((line) => line.trim() !== '');
}

/** Boards table: header row, then company/ring/ats/board_key/…. */
export function readBoards(file = DEFAULT_BOARDS_PATH) {
  const lines = bodyLines(file);
  if (lines.length === 0) return [];
  const header = lines.shift().split('\t').map((h) => h.trim().toLowerCase());
  return lines.map((line) => {
    const cells = line.split('\t');
    const row = {};
    header.forEach((name, i) => { row[name] = (cells[i] ?? '').trim(); });
    return row;
  });
}

/** Recognized table: no header; company, source, board, canonical, ok. */
export function readRecognized(file = DEFAULT_RECOGNIZED_PATH) {
  return bodyLines(file).map((line) => {
    const cells = line.split('\t');
    return {
      company: (cells[0] ?? '').trim(),
      source: (cells[1] ?? '').trim().toLowerCase(),
      board: (cells[2] ?? '').trim(),
      canonical: (cells[3] ?? '').trim(),
      ok: (cells[4] ?? '').trim(),
    };
  }).filter((row) => row.company);
}

/**
 * A provider registry. A --providers-file is a full replacement (one provider
 * per line, blank lines and # comments ignored); otherwise the snapshot is
 * used, plus any FREEHIRE_PROVIDERS env additions.
 */
export function loadProviderRegistry(providersFile) {
  if (providersFile) {
    const keys = readFileSync(providersFile, 'utf8')
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter((line) => line && !line.startsWith('#'))
      .map((line) => line.split(/\s+/)[0].toLowerCase());
    return new Set(keys);
  }
  const registry = new Set(BUILTIN_REGISTRY);
  const env = process.env.FREEHIRE_PROVIDERS;
  if (env) {
    for (const key of env.split(/[,\s]+/)) {
      if (key.trim()) registry.add(key.trim().toLowerCase());
    }
  }
  return registry;
}

/** portals.yml through the loader scan.mjs itself uses. */
export function loadPortalsConfig(file = PORTALS_PATH) {
  if (!existsSync(file)) throw new Error(`portals.yml not found: ${file}`);
  const raw = loadYaml(readFileSync(file, 'utf8'));
  return raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {};
}

// ── Selection ───────────────────────────────────────────────────────

function candidateKey(provider, board) {
  return `${provider}\u0000${board}`;
}

/**
 * Some adapters need a shaped board id. Return a human reason when the board
 * cannot be passed to the sidecar as-is, or null when it is accepted. Taleo
 * requires `host/section`; a bare slug burns a request merely to learn that.
 */
export function boardShapeProblem(provider, board) {
  const key = String(provider ?? '').trim().toLowerCase();
  const value = String(board ?? '');
  if (key === 'taleo' && !/^[^/\s]+\/[^/\s]+/.test(value)) {
    return 'taleo board must be host/section';
  }
  if (key === 'workday' && !/^[^.]+\.wd\d+\.myworkdayjobs\.com\/.+/.test(value)) {
    return 'workday board must be tenant.wdN.myworkdayjobs.com/path';
  }
  return null;
}

/**
 * Pick the extra-lane boards.
 *
 * recognized.tsv wins for every company it has a usable provider+board for;
 * boards.tsv fills in only companies it did not recognize. maxBoards caps the
 * result after selection, so `available` is the uncapped count.
 *
 * @returns {{candidates: object[], available: number, skipped: object}}
 */
export function selectCandidates({
  boards = [],
  recognized = [],
  registry = BUILTIN_REGISTRY,
  excluded = EXCLUDED_PROVIDERS,
  maxBoards = Infinity,
} = {}) {
  const candidates = [];
  const seen = new Set();
  const recognizedCompanies = new Set();
  const skipped = {
    notOk: 0,
    excluded: 0,
    unsupported: 0,
    noBoard: 0,
    alreadyRecognized: 0,
    noAts: 0,
    duplicate: 0,
  };

  const badBoards = [];
  const add = (company, provider, board, origin) => {
    const problem = boardShapeProblem(provider, board);
    if (problem) {
      skipped.badShape = (skipped.badShape || 0) + 1;
      badBoards.push({ company, provider, board, origin, reason: problem });
      return;
    }
    const key = candidateKey(provider, board);
    if (seen.has(key)) {
      skipped.duplicate++;
      return;
    }
    seen.add(key);
    candidates.push({ company, provider, board, origin });
  };

  // recognized.tsv is authoritative: even an excluded/unsupported provider row
  // means this company HAS a recognized board, so do not fall back for it.
  for (const row of recognized) {
    if (row.ok !== '1') {
      skipped.notOk++;
      continue;
    }
    if (!row.source || !row.board) {
      skipped.noBoard++;
      continue;
    }
    recognizedCompanies.add(row.company.toLowerCase());
    if (excluded.has(row.source) || nativeProviderFor(row.source)) {
      skipped.excluded++;
      continue;
    }
    if (!registry.has(row.source)) {
      skipped.unsupported++;
      continue;
    }
    add(row.company, row.source, row.board, 'recognized');
  }

  // boards.tsv fills only the gap recognized.tsv left.
  for (const row of boards) {
    const company = (row.company ?? '').trim();
    if (!company) continue;
    if (recognizedCompanies.has(company.toLowerCase())) {
      skipped.alreadyRecognized++;
      continue;
    }
    const ats = (row.ats ?? '').trim().toLowerCase();
    if (!ats) {
      skipped.noAts++;
      continue;
    }
    if (excluded.has(ats) || nativeProviderFor(ats)) {
      skipped.excluded++;
      continue;
    }
    if (!registry.has(ats)) {
      skipped.unsupported++;
      continue;
    }
    const board = (row.board_key ?? '').trim();
    if (!board) {
      skipped.noBoard++;
      continue;
    }
    add(company, ats, board, 'boards');
  }

  const available = candidates.length;
  const capped = Number.isFinite(maxBoards) && maxBoards >= 0
    ? candidates.slice(0, maxBoards)
    : candidates;
  return { candidates: capped, available, skipped };
}

/**
 * The host a board's fetch talks to. Board keys that carry a hostname (Oracle,
 * SuccessFactors) name their own host; slug-only boards use the provider as a
 * conservative host key, because those adapters share one platform host (all
 * SmartRecruiters boards hit api.smartrecruiters.com, all Jobvite boards hit
 * jobs.jobvite.com). Over-serializing a provider is safe; running two
 * processes against one host is not.
 */
export function hostKeyFor(candidate) {
  const first = String(candidate.board ?? '').split('/')[0].trim().toLowerCase();
  return first.includes('.') ? first : String(candidate.provider ?? '').trim().toLowerCase();
}

// ── Fetching ────────────────────────────────────────────────────────

function decodePostedAt(value) {
  if (typeof value === 'number' && Number.isFinite(value) && value > 0) {
    return value < 1e12 ? Math.round(value * 1000) : value;
  }
  if (typeof value === 'string' && value.trim() !== '') {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return ms;
  }
  return undefined;
}

/** Map one fetch-cli JSON posting onto career-ops' Job shape. */
export function mapPosting(posting, candidate) {
  const company = typeof posting.company === 'string' && posting.company.trim()
    ? posting.company.trim()
    : candidate.company;
  return {
    title: typeof posting.title === 'string' ? posting.title : '',
    url: typeof posting.url === 'string' ? posting.url.trim() : '',
    company,
    location: typeof posting.location === 'string' ? posting.location : '',
    description: typeof posting.description === 'string' ? posting.description : '',
    postedAt: decodePostedAt(posting.postedAt),
    source: typeof posting.provider === 'string' && posting.provider
      ? posting.provider
      : candidate.provider,
  };
}

function shortError(text) {
  const first = String(text ?? '').split(/\r?\n/).find((line) => line.trim() !== '');
  return first ? first.trim() : '';
}

/**
 * Run one board through fetch-cli. Never rejects: a failed board is data for
 * the summary, not a reason to abort the run.
 */
export function runBoard(candidate, { fetchCli, timeoutMs, stdio, env } = {}) {
  return new Promise((resolve) => {
    let child;
    try {
      child = spawn(fetchCli, [candidate.provider, candidate.board, candidate.company], {
        stdio: stdio ?? ['ignore', 'pipe', 'pipe'],
        env: env ?? process.env,
      });
    } catch (err) {
      resolve({ candidate, ok: false, error: `spawn: ${err.message}`, postings: [], badLines: 0 });
      return;
    }

    let stdout = '';
    let stderr = '';
    let timedOut = false;
    let settled = false;

    const timer = setTimeout(() => {
      timedOut = true;
      child.kill('SIGKILL');
    }, timeoutMs);

    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(result);
    };

    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk) => { stdout += chunk; });
    child.stderr.on('data', (chunk) => { stderr += chunk; });

    child.on('error', (err) => {
      finish({
        candidate,
        ok: false,
        error: `spawn: ${err.message}`,
        postings: [],
        badLines: 0,
      });
    });

    child.on('close', (code, signal) => {
      if (timedOut) {
        finish({
          candidate,
          ok: false,
          timedOut: true,
          error: `timeout after ${timeoutMs}ms`,
          postings: [],
          badLines: 0,
        });
        return;
      }
      if (code !== 0) {
        finish({
          candidate,
          ok: false,
          exitCode: code,
          signal: signal ?? undefined,
          error: shortError(stderr) || `exit ${code ?? signal}`,
          postings: [],
          badLines: 0,
        });
        return;
      }
      const postings = [];
      let badLines = 0;
      for (const line of stdout.split(/\r?\n/)) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        try {
          const parsed = JSON.parse(trimmed);
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) postings.push(parsed);
          else badLines++;
        } catch {
          badLines++;
        }
      }
      finish({ candidate, ok: true, exitCode: 0, postings, badLines });
    });
  });
}

/**
 * Per-provider timeout overrides. A whole-board crawl is not one shape: Oracle
 * HCM and SuccessFactors answer a six-figure board in one call list, while the
 * small adapters return in seconds. A single 240s ceiling either kills a big
 * board unfairly or waits too long on a dead host.
 */
export const PROVIDER_TIMEOUT_MS = Object.freeze({
  oracle: 600_000,
  successfactors: 480_000,
  taleo: 300_000,
  smartrecruiters: 420_000,
});

export function timeoutFor(candidate, defaultMs, providerTimeouts = PROVIDER_TIMEOUT_MS) {
  const override = providerTimeouts[String(candidate?.provider || '').toLowerCase()];
  return override && override > defaultMs ? override : defaultMs;
}

/**
 * Effective outer deadline. `capMs` is the pinned sidecar's own hard context
 * limit: the Node timer cannot extend it, only shorten it.
 */
export function effectiveTimeoutFor(
  candidate,
  defaultMs,
  providerTimeouts = PROVIDER_TIMEOUT_MS,
  capMs = Infinity,
) {
  return Math.min(timeoutFor(candidate, defaultMs, providerTimeouts), capMs);
}

/**
 * Boards that consistently fail to fetch are skipped for a while instead of
 * being retried every run. 404/410 means the board is gone: skip 30 days.
 * A timeout is treated as transient: skip 3 days so one huge board cannot
 * burn four minutes on every run.
 */
export const STALE_404_DAYS = 30;
export const STALE_TIMEOUT_DAYS = 3;

export function staleReasonFor(result) {
  if (!result || result.ok) return null;
  const err = String(result.error || '');
  if (/status 404|status 410|no longer exists/i.test(err)) return { kind: 'gone', days: STALE_404_DAYS };
  if (/timeout after|deadline exceeded|context deadline/i.test(err)) return { kind: 'timeout', days: STALE_TIMEOUT_DAYS };
  return null;
}

function staleKey(provider, board) {
  return `${provider}\u0000${board}`;
}

export function loadStaleBoards(file, now = Date.now()) {
  const rows = new Map();
  if (!existsSync(file)) return rows;
  for (const line of readFileSync(file, 'utf8').split(/\r?\n/).slice(1)) {
    const [provider, board, kind, since] = line.split('\t');
    const at = Date.parse(since || '');
    if (!provider || !board || !Number.isFinite(at)) continue;
    rows.set(staleKey(provider, board), { provider, board, kind, since: at, now });
  }
  return rows;
}

export function shouldSkipStale(rows, provider, board, now = Date.now()) {
  const row = rows.get(staleKey(provider, board));
  if (!row) return false;
  const days = row.kind === 'gone' ? STALE_404_DAYS : STALE_TIMEOUT_DAYS;
  return now - row.since < days * 86_400_000;
}

export function recordStale(rows, result, now = Date.now()) {
  const reason = staleReasonFor(result);
  if (!reason) return false;
  rows.set(staleKey(result.candidate.provider, result.candidate.board), {
    provider: result.candidate.provider,
    board: result.candidate.board,
    kind: reason.kind,
    since: now,
  });
  return true;
}

export function saveStaleBoards(file, rows) {
  mkdirSync(path.dirname(file), { recursive: true });
  const body = [...rows.values()]
    .sort((a, b) => a.provider.localeCompare(b.provider) || a.board.localeCompare(b.board))
    .map((r) => `${r.provider}\t${r.board}\t${r.kind}\t${new Date(r.since).toISOString()}`);
  writeFileSync(file, `provider\tboard\tkind\tsince\n${body.join('\n')}${body.length ? '\n' : ''}`);
}

/**
 * Run boards with bounded concurrency and a per-host lock. A pending board
 * whose host is already running waits; a free host starts immediately, so the
 * pool does not head-of-line block on one slow host.
 */
export async function runBoards(candidates, {
  fetchCli,
  timeoutMs,
  concurrency = DEFAULT_CONCURRENCY,
  onResult,
  stdio,
  env,
  providerTimeouts,
  timeoutCapMs = Infinity,
} = {}) {
  const pending = candidates.map((candidate, index) => ({ candidate, index }));
  const results = new Array(candidates.length);
  const activeHosts = new Set();
  let active = 0;

  return new Promise((resolve) => {
    const pump = () => {
      while (active < concurrency) {
        const at = pending.findIndex(({ candidate }) => !activeHosts.has(hostKeyFor(candidate)));
        if (at === -1) break;
        const { candidate, index } = pending.splice(at, 1)[0];
        const host = hostKeyFor(candidate);
        active++;
        activeHosts.add(host);
        runBoard(candidate, {
          fetchCli,
          timeoutMs: effectiveTimeoutFor(candidate, timeoutMs, providerTimeouts, timeoutCapMs),
          stdio,
          env,
        })
          .then((result) => {
            results[index] = result;
            if (onResult) {
              try { onResult(result); } catch { /* progress must not break the run */ }
            }
          })
          .catch((err) => {
            results[index] = {
              candidate,
              ok: false,
              error: String(err?.message || err),
              postings: [],
              badLines: 0,
            };
          })
          .finally(() => {
            active--;
            activeHosts.delete(host);
            pump();
          });
      }
      if (active === 0 && pending.length === 0) resolve(results);
    };
    pump();
  });
}

// ── Filters ─────────────────────────────────────────────────────────

/**
 * Build career-ops' filters from portals.yml. buildTitleFilterWithOverrides()
 * wraps buildTitleFilter() with title_filter_overrides, exactly as
 * scan-ats-full.mjs does.
 */
export function buildFilters(config = {}) {
  const titleFilterOverrides = buildTitleFilterOverrides(config.title_filter_overrides);
  const titleFilter = buildTitleFilterWithOverrides(config.title_filter, titleFilterOverrides);
  const locationFilter = buildLocationFilter(config.location_filter);
  const contentFilter = buildContentFilterOrExit(config.content_filter);
  const rescue = contentFilter.rescueTitleMisses === true;
  // Same rescue rule as scan.mjs' buildTitleGate: a title that misses the
  // positives (and hits no negative) may still be kept by its description.
  const notVetoed = rescue ? buildTitleFilter({ negative: config.title_filter?.negative }) : null;
  return {
    titleFilter,
    locationFilter,
    contentFilter,
    rescue,
    notVetoed,
    titleFilterConfig: config.title_filter ?? {},
  };
}

/** The slug title_filter_overrides matches: the board/tenant key. */
export function companySlugFor(candidate) {
  return String(candidate.board ?? '').trim().toLowerCase();
}

/**
 * Run the title → location → content chain for one Job. Returns the stage that
 * dropped it, or `kept`.
 */
export function applyFilters(job, companySlug, filters) {
  let titleMissed = false;
  if (!filters.titleFilter(job.title, companySlug)) {
    if (filters.rescue && filters.notVetoed(job.title)) titleMissed = true;
    else return { keep: false, stage: 'title' };
  }
  if (!filters.locationFilter(job.location, job.url, job.title, job)) {
    return { keep: false, stage: 'location' };
  }
  if (titleMissed) {
    if (!filters.contentFilter(job.description, [], { titleMissed: true })) {
      return { keep: false, stage: 'content', rescued: true };
    }
    return { keep: true, stage: 'kept', rescued: true };
  }
  if (!filters.contentFilter(job.description, matchedTitleKeywords(job.title, filters.titleFilterConfig))) {
    return { keep: false, stage: 'content' };
  }
  return { keep: true, stage: 'kept' };
}

// ── Result processing ───────────────────────────────────────────────

function blankProviderStat() {
  return { attempted: 0, ok: 0, failed: 0, postings: 0, kept: 0 };
}

function increment(map, key, field, by = 1) {
  if (!map.has(key)) map.set(key, blankProviderStat());
  map.get(key)[field] += by;
}

/**
 * Apply filters and seen-URL dedupe to every posting a run fetched.
 *
 * `seen` comes from loadSeenUrls() and is mutated with the URLs kept during
 * this run, so two boards returning the same posting collapse to one row.
 */
export function processResults(results, {
  filters,
  seen,
  perProvider = new Map(),
} = {}) {
  const dropped = { title: 0, location: 0, content: 0, duplicate: 0, invalid: 0 };
  const keptAfter = { title: 0, location: 0, content: 0, dedupe: 0 };
  const rows = [];
  let postingsSeen = 0;
  let boardsAttempted = 0;
  let boardsOk = 0;
  let boardsFailed = 0;
  let badLines = 0;

  for (const result of results) {
    const { candidate } = result;
    boardsAttempted++;
    increment(perProvider, candidate.provider, 'attempted');
    if (result.ok) {
      boardsOk++;
      increment(perProvider, candidate.provider, 'ok');
    } else {
      boardsFailed++;
      increment(perProvider, candidate.provider, 'failed');
    }
    badLines += result.badLines ?? 0;

    if (!result.ok) continue;
    const slug = companySlugFor(candidate);
    for (const posting of result.postings) {
      const job = mapPosting(posting, candidate);
      postingsSeen++;
      increment(perProvider, candidate.provider, 'postings');

      const verdict = applyFilters(job, slug, filters);
      if (!verdict.keep) {
        dropped[verdict.stage]++;
        continue;
      }

      const key = job.url ? seenJobKey(job.url) : '';
      if (!key || seen.has(key)) {
        if (!key) dropped.invalid++;
        else dropped.duplicate++;
        continue;
      }
      seen.add(key);
      keptAfter.dedupe++;
      increment(perProvider, candidate.provider, 'kept');
      rows.push({ job, candidate });
    }
  }

  // keptAfter.title/location are deliberately recomputed by the explicit
  // counters below so each stage reports the number that survived it.
  keptAfter.title = postingsSeen - dropped.title;
  keptAfter.location = keptAfter.title - dropped.location;
  keptAfter.content = keptAfter.location - dropped.content;
  keptAfter.dedupe = keptAfter.content - dropped.duplicate - dropped.invalid;

  const failures = results
    .filter((result) => !result.ok)
    .map((result) => `${result.candidate.provider}/${result.candidate.board} (${result.candidate.company}): ${result.error}`);

  return {
    rows,
    summary: {
      boards: { attempted: boardsAttempted, ok: boardsOk, failed: boardsFailed },
      postings: { seen: postingsSeen, bad_lines: badLines },
      dropped,
      kept_after: keptAfter,
      new_rows: rows.length,
      failures,
    },
    perProvider,
  };
}

// ── CLI ─────────────────────────────────────────────────────────────

const USAGE = `fetch-extra — freehire ATS boards through career-ops' filters

Usage:
  node coverage/extra-ats/fetch-extra.mjs [options]

Options:
  --write                Retired; fails with E_USE_PUBLISHER (use tools/ingest/extra.mjs)
  --dry-run              Fetch and filter, print what would be added, write nothing
  --select-only          Stop after board selection; no fetch, no writes
  --max-boards <n>       Cap the number of boards (0 = no cap; default 0)
  --concurrency <n>      Boards in flight, never two on one host (default ${DEFAULT_CONCURRENCY})
  --timeout <seconds>    Per-board timeout (default ${DEFAULT_TIMEOUT_SECONDS})
  --fetch-cli <path>     freehire fetch-cli binary (default ${DEFAULT_FETCH_CLI})
  --boards <path>        boards.tsv (default coverage/discovery/boards.tsv)
  --recognized <path>    recognized.tsv (default coverage/discovery/recognized.tsv)
  --providers-file <p>   Replace the embedded freehire provider registry
  --portals <path>       portals.yml (default scan.mjs' PORTALS_PATH)
  --pipeline <path>      pipeline.md (default scan.mjs' PIPELINE_PATH)
  --history <path>       scan-history.tsv (default scan.mjs' SCAN_HISTORY_PATH)
  --applications <path>  applications.md (default scan.mjs' APPLICATIONS_PATH)
  --json                 One JSON object on stdout
  --help, -h             Print this help

Exit codes: 0 normal (individual board failures included), 1 configuration or
I/O failure, 2 every attempted board failed.`;

const VALUE_FLAGS = [
  '--max-boards',
  '--concurrency',
  '--timeout',
  '--fetch-cli',
  '--boards',
  '--recognized',
  '--providers-file',
  '--portals',
  '--pipeline',
  '--history',
  '--applications',
];

const KNOWN_FLAGS = [
  ...VALUE_FLAGS,
  '--write',
  '--dry-run',
  '--select-only',
  '--json',
  '--help',
  '-h',
];

function resolvePath(value, fallback) {
  if (value === undefined) return fallback;
  return path.resolve(process.cwd(), value);
}

function integerFlag(args, flag, fallback, { min = 0 } = {}) {
  const raw = flagValue(args, flag);
  if (raw === undefined) return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < min) {
    throw new Error(`${flag} needs an integer >= ${min} (got ${JSON.stringify(raw)})`);
  }
  return parsed;
}

function numberFlag(args, flag, fallback, { min = 0 } = {}) {
  const raw = flagValue(args, flag);
  if (raw === undefined) return fallback;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < min) {
    throw new Error(`${flag} needs a number >= ${min} (got ${JSON.stringify(raw)})`);
  }
  return parsed;
}

export function parseOptions(argv = process.argv.slice(2)) {
  // Refuse before any file read, sidecar probe or spawn: the legacy command
  // must never be able to mutate a ledger independently.
  if (hasFlag(argv, '--write')) throw PUBLISHER_ONLY;
  const maxBoards = integerFlag(argv, '--max-boards', 0, { min: 0 });
  const concurrency = integerFlag(argv, '--concurrency', DEFAULT_CONCURRENCY, { min: 1 });
  const timeoutSeconds = numberFlag(argv, '--timeout', DEFAULT_TIMEOUT_SECONDS, { min: 0.001 });
  return {
    write: false,
    dryRun: true,
    selectOnly: hasFlag(argv, '--select-only'),
    json: hasFlag(argv, '--json'),
    maxBoards: maxBoards === 0 ? Infinity : maxBoards,
    concurrency,
    timeoutMs: Math.max(1, Math.round(timeoutSeconds * 1000)),
    fetchCli: resolvePath(flagValue(argv, '--fetch-cli'), DEFAULT_FETCH_CLI),
    boardsPath: resolvePath(flagValue(argv, '--boards'), DEFAULT_BOARDS_PATH),
    recognizedPath: resolvePath(flagValue(argv, '--recognized'), DEFAULT_RECOGNIZED_PATH),
    providersFile: flagValue(argv, '--providers-file')
      ? resolvePath(flagValue(argv, '--providers-file'), undefined)
      : undefined,
    portalsPath: resolvePath(flagValue(argv, '--portals'), PORTALS_PATH),
    pipelinePath: resolvePath(flagValue(argv, '--pipeline'), PIPELINE_PATH),
    historyPath: resolvePath(flagValue(argv, '--history'), SCAN_HISTORY_PATH),
    applicationsPath: resolvePath(flagValue(argv, '--applications'), APPLICATIONS_PATH),
  };
}

export function assertFetchCli(fetchCli) {
  if (!existsSync(fetchCli)) {
    throw new Error(`fetch-cli not found: ${fetchCli}`);
  }
  if (!statSync(fetchCli).isFile()) {
    throw new Error(`fetch-cli is not a file: ${fetchCli}`);
  }
  try {
    accessSync(fetchCli, fsConstants.X_OK);
  } catch {
    throw new Error(`fetch-cli is not executable: ${fetchCli}`);
  }
}

function providerCounts(candidates) {
  const counts = {};
  for (const { provider } of candidates) counts[provider] = (counts[provider] ?? 0) + 1;
  return counts;
}

function providerRows(perProvider) {
  return [...perProvider.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([provider, stats]) => ({ provider, ...stats }));
}

/**
 * Execute one run. Returns { exitCode, summary, rows }. No process.exit here,
 * so tests can call it directly.
 */
export async function execute(options) {
  const registry = loadProviderRegistry(options.providersFile);
  const boards = readBoards(options.boardsPath);
  const recognized = readRecognized(options.recognizedPath);
  const selection = selectCandidates({
    boards,
    recognized,
    registry,
    maxBoards: options.maxBoards,
  });

  const stalePath = options.stalePath || DEFAULT_STALE_PATH;
  const stale = loadStaleBoards(stalePath);
  const staleEligible = selection.candidates.filter((c) => !shouldSkipStale(stale, c.provider, c.board));
  const staleSkipped = selection.candidates.length - staleEligible.length;

  if (options.selectOnly) {
    return {
      exitCode: 0,
      summary: {
        mode: 'select-only',
        selection: {
          available: selection.available,
          selected: selection.candidates.length,
          max_boards: Number.isFinite(options.maxBoards) ? options.maxBoards : null,
          providers: providerCounts(selection.candidates),
          skipped: selection.skipped,
        },
      },
      rows: [],
      candidates: selection.candidates,
    };
  }

  assertFetchCli(options.fetchCli);
  const config = loadPortalsConfig(options.portalsPath);
  const filters = buildFilters(config);
  const historyPolicy = scanHistoryPolicy(config);
  const seen = loadSeenUrls(historyPolicy, {
    scanHistoryPath: options.historyPath,
    pipelinePath: options.pipelinePath,
    applicationsPath: options.applicationsPath,
  }).seen;

  const eligible = staleEligible;

  const results = await runBoards(eligible, {
    fetchCli: options.fetchCli,
    timeoutMs: options.timeoutMs,
    concurrency: options.concurrency,
  });
  // This legacy command is an observation path. New stale records are kept in
  // memory here; tools/ingest/extra.mjs owns durable observations under D.
  const recorded = results.filter((r) => recordStale(stale, r)).length;
  const processed = processResults(results, { filters, seen });

  const summary = {
    mode: 'dry-run',
    selection: {
      available: selection.available,
      selected: selection.candidates.length,
      max_boards: Number.isFinite(options.maxBoards) ? options.maxBoards : null,
      stale_skipped: staleSkipped,
      stale_recorded: recorded,
      providers: providerCounts(selection.candidates),
      skipped: selection.skipped,
    },
    ...processed.summary,
    written: 0,
    new_rows: processed.summary.new_rows,
    per_provider: providerRows(processed.perProvider),
  };

  const everyAttemptedFailed = summary.boards.attempted > 0
    && summary.boards.ok === 0
    && summary.boards.failed > 0;

  return {
    exitCode: everyAttemptedFailed ? 2 : 0,
    summary,
    rows: processed.rows.map(({ job, candidate }) => ({
      provider: candidate.provider,
      board: candidate.board,
      company: job.company,
      title: job.title,
      url: job.url,
    })),
  };
}

function printHuman(result, options, out, err) {
  const { summary, rows } = result;

  if (summary.mode === 'select-only') {
    const { selection } = summary;
    out.write(`select-only: ${selection.selected} selected of ${selection.available} available\n`);
    for (const [provider, count] of Object.entries(selection.providers).sort(([a], [b]) => a.localeCompare(b))) {
      out.write(`  ${provider}\t${count}\n`);
    }
    return;
  }

  for (const row of rows) {
    out.write(`${options.write ? 'added' : 'would-add'}\t${row.company}\t${row.title}\t${row.url}\n`);
  }

  const { boards, postings, dropped, kept_after: kept, selection } = summary;
  out.write('\nSummary\n');
  out.write(`  selection:  ${selection.selected} selected of ${selection.available} available\n`);
  out.write(`  boards:     attempted ${boards.attempted}  ok ${boards.ok}  failed ${boards.failed}\n`);
  out.write(`  postings:   ${postings.seen} seen${postings.bad_lines ? ` (${postings.bad_lines} unparseable lines)` : ''}\n`);
  out.write(`  dropped:    title ${dropped.title}  location ${dropped.location}  content ${dropped.content}  duplicate ${dropped.duplicate}  invalid ${dropped.invalid}\n`);
  out.write(`  kept after: title ${kept.title}  location ${kept.location}  content ${kept.content}  dedupe ${kept.dedupe}\n`);
  out.write(`  new rows:   ${summary.new_rows}${options.write ? '' : ' (dry-run, nothing written)'}\n`);
  if (summary.per_provider.length > 0) {
    out.write('  per provider:\n');
    for (const p of summary.per_provider) {
      out.write(`    ${p.provider}\tboards ${p.attempted} (ok ${p.ok}, failed ${p.failed})\tpostings ${p.postings}\tkept ${p.kept}\n`);
    }
  }
  for (const row of result.summary.failures ?? []) err.write(`failed: ${row}\n`);
}

export async function main(argv = process.argv.slice(2), {
  stdout = process.stdout,
  stderr = process.stderr,
} = {}) {
  try {
    // Refuse before --help and unknown-flag handling: `--write --help` must
    // never print usage and exit 0 as if an independent write were supported.
    if (hasFlag(argv, '--write')) throw PUBLISHER_ONLY;
    validateFlags(argv, KNOWN_FLAGS, USAGE, { valueFlags: VALUE_FLAGS, requireOperand: true });
    const options = parseOptions(argv);
    const result = await execute(options);
    if (options.json) {
      stdout.write(`${JSON.stringify({ summary: result.summary, rows: result.rows })}\n`);
    } else {
      printHuman(result, options, stdout, stderr);
    }
    return result.exitCode;
  } catch (err) {
    stderr.write(`fetch-extra: ${err?.message || err}\n`);
    return 1;
  }
}

if (isMainModule(import.meta.url)) {
  main().then((code) => { process.exitCode = code; });
}
