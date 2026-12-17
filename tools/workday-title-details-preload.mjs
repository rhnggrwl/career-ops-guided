#!/usr/bin/env node
/**
 * workday-title-details-preload.mjs — opt-in, external speedup for the Workday
 * pass of the reverse ATS sweep (`career-ops/scan-ats-full.mjs`).
 *
 * WHAT IT DOES
 *   Workday's list endpoint reports a multi-location posting as a count
 *   ("3 Locations"). The provider spends one GET per such posting to learn the
 *   real places and its exact start date. That enrichment is useful only for
 *   postings the scan can actually keep. For the reverse sweep the scanner
 *   builds the same title filter it later applies, but it does not pass that
 *   decision to the provider, so every placeholder on a board is enriched,
 *   including titles that processJobs() drops on the next line.
 *
 *   This preload wraps `providers/workday.mjs`'s `fetch` and supplies the
 *   provider's existing `ctx.titleWanted` hook with the scanner's own compiled
 *   title filter. The provider then resolves placeholders only for titles the
 *   scan keeps. It applies to the first board fetch and to the sequential
 *   retry, because both go through the same `provider.fetch`.
 *
 * WHY A PRELOAD / WRAPPER
 *   `scan-ats-full.mjs` is a system-layer file that an update may replace, so
 *   this change lives outside the repo. The wrapper does not edit, copy, or
 *   reimplement the scanner's filters:
 *     - `resolveTitleFilterConfig`, `buildTitleFilterOverrides` and
 *       `buildTitleFilterWithOverrides` are imported from the scanner itself;
 *     - portals.yml is read from the scanner's own `PORTALS_PATH`;
 *     - the company slug passed to the override lookup is `entry.name`, which
 *       is the same `companySlug` the scanner's `processJobs` uses (for the
 *       Workday directory that is the tenant).
 *
 *   The provider already implements the title-aware detail path (the hook was
 *   added for curated scan.mjs). This wrapper only enables it for the reverse
 *   sweep, which never set it. If a caller already supplies `ctx.titleWanted`
 *   (e.g. scan.mjs), the wrapper leaves that context untouched.
 *
 * FAIL-OPEN, NOT FAIL-CLOSED
 *   A missing/unreadable portals.yml, a malformed title filter, or any error
 *   while loading the scanner functions disables the hook and the provider runs
 *   exactly as before. If the filter throws for one title, that title returns
 *   `true`, so its detail request is spent rather than silently skipped. The
 *   failure direction is always "fetch the detail", never "drop the posting".
 *
 * SAFETY
 *   Opt-in only, and only for the reverse scanner entry: nothing is patched
 *   unless
 *     CAREER_OPS_WORKDAY_TITLE_DETAILS=1
 *   (also accepted: true/yes/on) AND the process was started as
 *   `scan-ats-full.mjs`. A curated `scan.mjs` run, or any process that merely
 *   imports this module for its exported helpers, stays inert. It does not
 *   change curated scan.mjs, the scanner's flags, write paths, concurrency,
 *   retries, or any non-Workday provider. It only changes which placeholder
 *   detail GETs are issued.
 *
 * USAGE
 *   CAREER_OPS_WORKDAY_TITLE_DETAILS=1 \
 *   NODE_OPTIONS="--import /absolute/path/to/tools/workday-title-details-preload.mjs" \
 *   node career-ops/scan-ats-full.mjs --ats workday --since 25 --include-undated --dry-run
 *
 *   The preload defaults its scanner root to the sibling `career-ops` checkout.
 *   Override with CAREER_OPS_SCANNER_ROOT if the wrapper lives elsewhere.
 *
 * TESTING
 *   node --test tools/workday-title-details.test.mjs
 *   The test drives the real scanner + provider against a loopback-style
 *   synthetic fetch fixture. No external network or live boards.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const SELF_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_SCANNER_ROOT = path.resolve(SELF_DIR, '..', 'career-ops');
const OPT_IN_ENV = 'CAREER_OPS_WORKDAY_TITLE_DETAILS';
const SCANNER_ROOT_ENV = 'CAREER_OPS_SCANNER_ROOT';
// The only entry point this preload is designed to patch. `--import` also runs
// for curated scan.mjs (and for tests that import this module), so the entry
// name is part of the opt-in, not just the environment variable.
const TARGET_ENTRY = 'scan-ats-full.mjs';

/**
 * The same conservative opt-in spellings every preload in tools/ accepts.
 * Exported for the tests; the observer deliberately keeps its own copy so it
 * can read the flag without importing this module (and its install hook).
 *
 * @param {unknown} value
 * @returns {boolean}
 */
export function truthy(value) {
  const v = String(value ?? '').trim().toLowerCase();
  return v === '1' || v === 'true' || v === 'yes' || v === 'on';
}

/**
 * True when the current process entry point is the reverse scanner.
 *
 * @param {string | undefined} [entry] - Defaults to process.argv[1].
 * @returns {boolean}
 */
export function isScannerEntry(entry = process.argv[1]) {
  if (!entry) return false;
  try {
    return path.basename(path.resolve(entry)) === TARGET_ENTRY;
  } catch {
    return false;
  }
}

/**
 * The complete activation rule: truthy opt-in AND the reverse scanner entry.
 *
 * @param {{ entry?: string | undefined, env?: NodeJS.ProcessEnv }} [opts]
 * @returns {boolean}
 */
export function shouldActivate({ entry = process.argv[1], env = process.env } = {}) {
  return truthy(env[OPT_IN_ENV]) && isScannerEntry(entry);
}

/**
 * Build the exact scanner title predicate from a parsed portals.yml config.
 *
 * Exported for the tests. It intentionally does not catch: the runtime loader
 * owns the fail-open policy, while this function stays a faithful composition
 * of the scanner's three helpers.
 *
 * @param {{
 *   config: any,
 *   resolveTitleFilterConfig: Function,
 *   buildTitleFilterOverrides: Function,
 *   buildTitleFilterWithOverrides: Function,
 * }} args
 * @returns {(title: string, companySlug?: string) => boolean}
 */
export function buildGate({ config, resolveTitleFilterConfig, buildTitleFilterOverrides, buildTitleFilterWithOverrides }) {
  // `resolveTitleFilterConfig` lives in scan-ats-full.mjs (it is the sweep's
  // title_filter_full selector). The two builders live in scan.mjs and are what
  // scan-ats-full imports; there is no re-export to reach them from that file.
  for (const [name, fn] of Object.entries({
    resolveTitleFilterConfig,
    buildTitleFilterOverrides,
    buildTitleFilterWithOverrides,
  })) {
    if (typeof fn !== 'function') throw new TypeError(`scanner helper ${name} is not a function`);
  }
  const full = resolveTitleFilterConfig(config);
  const overrides = buildTitleFilterOverrides(config?.title_filter_overrides);
  return buildTitleFilterWithOverrides(full, overrides);
}

/**
 * Adapt the compiled gate to `ctx.titleWanted`, which takes only a title.
 *
 * A per-title throw returns `true` (enrich it). That is the fail-open direction
 * the provider's detail loop documents: a failed gate must not look like a
 * discarded posting.
 *
 * @param {((title: string, companySlug?: string) => boolean) | null | undefined} gate
 * @param {unknown} companySlug - the scanner's `entry.name` for this board.
 * @returns {((title: string) => boolean) | null}
 */
export function titleWantedFromGate(gate, companySlug) {
  if (typeof gate !== 'function') return null;
  return (title) => {
    try {
      // `!== false`, not Boolean(): the provider drops a placeholder whenever
      // this returns a falsy value, so an unexpected undefined/null from a
      // degraded or future helper would skip the detail. Only an explicit
      // false is a decision to skip; everything else spends the request.
      return gate(title, companySlug) !== false;
    } catch {
      return true;
    }
  };
}

/**
 * Load the scanner's filter from the same portals.yml the scanner reads.
 *
 * Any failure returns `null`, which the caller treats as "hook disabled". The
 * scanner itself still reads its own config separately; this loader is only
 * deciding whether the optional detail shortcut can be trusted.
 *
 * @param {{
 *   scannerRoot?: string,
 *   portalsPath?: string,
 *   readFile?: (file: string, encoding: string) => string,
 *   scannerModule?: any,
 *   coreModule?: any,
 *   yamlModule?: any,
 *   warn?: (message: string) => void,
 * }} [opts]
 * @returns {Promise<Function | null>}
 */
export async function loadGate({
  scannerRoot = process.env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT,
  portalsPath,
  readFile = fs.readFileSync,
  scannerModule,
  coreModule,
  yamlModule,
  warn = (message) => console.error(message),
} = {}) {
  try {
    const scanner = scannerModule
      ?? await import(pathToFileURL(path.join(scannerRoot, 'scan-ats-full.mjs')).href);
    const core = coreModule
      ?? await import(pathToFileURL(path.join(scannerRoot, 'scan.mjs')).href);
    const yaml = yamlModule
      ?? await import(pathToFileURL(path.join(scannerRoot, 'lib/yaml-document.mjs')).href);
    const file = portalsPath || core.PORTALS_PATH;
    if (!file) throw new Error('scanner has no PORTALS_PATH');
    const config = yaml.loadYaml(readFile(file, 'utf-8'));
    return buildGate({
      config,
      resolveTitleFilterConfig: scanner.resolveTitleFilterConfig,
      buildTitleFilterOverrides: core.buildTitleFilterOverrides,
      buildTitleFilterWithOverrides: core.buildTitleFilterWithOverrides,
    });
  } catch (err) {
    warn(`⚠️  workday title-detail preload disabled (fail-open): ${err?.message || err}`);
    return null;
  }
}

/**
 * Patch the Workday provider's fetch with the title-aware detail hook.
 *
 * @param {{
 *   scannerRoot?: string,
 *   providerModule?: any,
 *   warn?: (message: string) => void,
 * }} [opts]
 * @returns {Promise<boolean>} true when the provider is patched.
 */
export async function installWorkdayTitleDetailsPreload({
  scannerRoot = process.env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT,
  providerModule,
  warn = (message) => console.error(message),
} = {}) {
  let workday;
  try {
    workday = providerModule
      ?? (await import(pathToFileURL(path.join(scannerRoot, 'providers/workday.mjs')).href)).default;
  } catch (err) {
    warn(`⚠️  workday title-detail preload disabled (fail-open): ${err?.message || err}`);
    return false;
  }
  if (!workday || typeof workday.fetch !== 'function') {
    warn('⚠️  workday title-detail preload disabled (fail-open): provider has no fetch()');
    return false;
  }
  if (workday.__careerOpsTitleDetailsPatched) return true;

  // The scanner reads its filters at startup. The first Workday board can
  // arrive hours later: never use a newly edited YAML against the old scan.
  let portalsPath, startupConfig;
  try {
    ({ PORTALS_PATH: portalsPath } = await import(pathToFileURL(path.join(scannerRoot, 'scan.mjs')).href));
    startupConfig = fs.readFileSync(portalsPath, 'utf-8');
  } catch (err) {
    warn(`⚠️  workday title-detail preload disabled (fail-open): ${err.message}`);
    return false;
  }
  const originalFetch = workday.fetch;
  let gatePromise = null;
  let warned = false;
  const logOnce = (message) => {
    if (warned) return;
    warned = true;
    warn(message);
  };
  const getGate = () => {
    if (!gatePromise) {
      gatePromise = loadGate({
        scannerRoot,
        portalsPath,
        readFile(file) {
          if (fs.readFileSync(file, 'utf-8') !== startupConfig) {
            throw new Error('portals.yml changed during this run');
          }
          return startupConfig;
        },
        warn: logOnce,
      });
    }
    return gatePromise;
  };

  workday.fetch = async function workdayFetchWithTitleDetails(entry, ctx = {}) {
    const baseCtx = ctx && typeof ctx === 'object' ? ctx : {};
    // A caller that already decided title eligibility (curated scan.mjs) keeps
    // its own hook; only the reverse sweep needs this injected.
    if (typeof baseCtx.titleWanted === 'function') {
      return originalFetch.call(this, entry, baseCtx);
    }
    let callCtx = baseCtx;
    try {
      const gate = await getGate();
      const titleWanted = titleWantedFromGate(gate, entry?.name);
      if (titleWanted) {
        callCtx = Object.create(baseCtx);
        callCtx.titleWanted = titleWanted;
      }
    } catch (err) {
      logOnce(`⚠️  workday title-detail preload disabled (fail-open): ${err?.message || err}`);
    }
    return originalFetch.call(this, entry, callCtx);
  };

  Object.defineProperty(workday, '__careerOpsTitleDetailsPatched', {
    value: true,
    enumerable: false,
    configurable: false,
  });
  return true;
}

// --import evaluates this module before the scanner. Patch only for an opt-in
// run of the reverse scanner; curated scan.mjs and helper imports stay inert.
if (shouldActivate()) {
  await installWorkdayTitleDetailsPreload();
}
