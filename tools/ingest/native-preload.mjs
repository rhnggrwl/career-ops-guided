#!/usr/bin/env node
/**
 * native-preload.mjs — child-only hard guard for a native reverse-ATS sweep.
 *
 * WHAT THIS IS
 *   `--import` this module in the scanner child. It is active when (and only
 *   when) the process entry resolves, via realpath, to the pinned
 *   `scan-ats-full.mjs`. It then:
 *
 *     1. requires an explicit projection contract — manifest, exact private
 *        data root, unit id, input hash, projection digest and source — and
 *        proves the root's projected company list matches the manifest;
 *     2. registers an ESM loader seam that (a) wraps the assigned source's
 *        `loadDataset` before main() runs, so a native unit can only ever read
 *        its assigned entries and never a public directory, and (b) replaces
 *        `import('undici')` with a guarded facade. The facade re-exports the
 *        pinned undici package, so scoped Agents and the trusted-proxy path
 *        both go through the same guarded fetch without relying on mutable
 *        named-export snapshots;
 *     3. wraps the assigned provider's `fetch`/`fetchListing`/`enrichDate` so
 *        each entry is checked against its full board identity, hosts and URL
 *        path segment before provider I/O;
 *     4. wraps global fetch as the final gate and refuses any request with no
 *        assigned board context, an unassigned host/board/path, or a public
 *        directory URL. Redirects must be explicit `error` or `manual`; the
 *        `follow` default is refused, so an automatic hop can never leave the
 *        assigned endpoint.
 *
 *   The scanner entry is deliberately NOT imported here: `--import`ing
 *   scan-ats-full.mjs would satisfy its own isMainModule check and run main()
 *   inside this preload, before the guard exists.
 *
 * PRELOAD ORDER
 *   Load existing preloads first and this one LAST. Wrapping is outermost: the
 *   provider entry/board check must enclose the Workday title-details, iCIMS
 *   page-reuse and Join island-page wrappers. The installer waits for an
 *   opted-in existing preload's marker and fails closed if it never appears.
 *
 * FAIL-CLOSED
 *   An installed guard never falls back to an older manifest, a public
 *   directory, an unguarded transport or an unsupported ESM seam. Missing
 *   projection/env, a changed scanner source boundary, an unloadable pinned
 *   undici, or a failed named-export seam exits 2 with E_MANIFEST_ESCAPE.
 *   When this preload is not installed, legacy scanner behaviour is unchanged.
 *
 * WHAT IT DOES NOT DO
 *   It does not edit upstream files, copy the scanner, change its flags,
 *   filters, concurrency or write path. It does not add a process manager or
 *   lock; lease ownership stays with the caller. It cannot fence code that
 *   bypasses fetch/undici and writes a socket directly; no provider in the
 *   pinned revision does that.
 */

import fs from "node:fs";
import path from "node:path";
import { createRequire, register } from "node:module";
import { AsyncLocalStorage } from "node:async_hooks";
import { fileURLToPath, pathToFileURL } from "node:url";

import {
  E_DIRECTORY_FETCH,
  E_MANIFEST_ESCAPE,
  assertFetchAllowed,
  assertRedirectMode,
  assertRequestAllowed,
  boardForEntry,
  boardForJobUrl,
  loadManifest,
  verifyManifestProjection,
} from "./guard.mjs";

const SELF = fileURLToPath(import.meta.url);
const SELF_DIR = path.dirname(SELF);
const DEFAULT_SCANNER_ROOT = path.resolve(SELF_DIR, "..", "..", "career-ops");
const MANIFEST_ENV = "CAREER_OPS_NATIVE_MANIFEST";
const DATA_ROOT_ENV = "CAREER_OPS_NATIVE_DATA_ROOT";
const EXPECT_UNIT_ID_ENV = "CAREER_OPS_NATIVE_EXPECT_UNIT_ID";
const EXPECT_INPUT_HASH_ENV = "CAREER_OPS_NATIVE_EXPECT_INPUT_HASH";
const EXPECT_DIGEST_ENV = "CAREER_OPS_NATIVE_EXPECT_DIGEST";
const EXPECT_SOURCE_ENV = "CAREER_OPS_NATIVE_EXPECT_SOURCE";
const SCANNER_ROOT_ENV = "CAREER_OPS_SCANNER_ROOT";
const LOADER_ENV = "CAREER_OPS_NATIVE_LOADER";
const LOADER_SCANNER_ROOT_ENV = "CAREER_OPS_NATIVE_LOADER_SCANNER_ROOT";
const TARGET_ENTRY = "scan-ats-full.mjs";
const PATCHED = Symbol.for("careerOpsNativeGuard.patched");
const GUARD_SYMBOL = Symbol.for("careerOpsNativeGuard");
const INSTALL_SOURCES_SYMBOL = Symbol.for("careerOpsNativeInstallSources");
const GUARDED_SYMBOL = Symbol.for("careerOpsNativeGuarded");
const VIRTUAL_UNDICI = "career-ops-undici-guard:undici";
const IS_LOADER_THREAD = process.env[LOADER_ENV] === "1";

/**
 * The same conservative opt-in spellings every preload in tools/ accepts.
 * @param {unknown} value
 * @returns {boolean}
 */
export function truthy(value) {
  const v = String(value ?? "").trim().toLowerCase();
  return v === "1" || v === "true" || v === "yes" || v === "on";
}

function realpathOrNull(value) {
  try {
    return fs.realpathSync(path.resolve(String(value)));
  } catch {
    return null;
  }
}

function scannerRootOf(env = process.env) {
  return env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT;
}

/**
 * True when `entry` is the pinned scanner through its real path. A symlinked
 * entry resolves to the same file; a different file that merely has the same
 * basename does not.
 *
 * @param {string|undefined} [entry]
 * @param {string} [scannerRoot]
 * @returns {boolean}
 */
export function isScannerEntry(entry = process.argv[1], scannerRoot = scannerRootOf()) {
  if (!entry) return false;
  const actual = realpathOrNull(entry);
  const expected = realpathOrNull(path.join(scannerRoot, TARGET_ENTRY));
  return Boolean(actual && expected && actual === expected);
}

/**
 * Activation intent: the process was started with the scanner entry name.
 * activateNativeGuard() then proves, by realpath, that it is the pinned file.
 */
export function shouldActivate({ entry = process.argv[1] } = {}) {
  if (!entry) return false;
  try {
    return path.basename(path.resolve(entry)) === TARGET_ENTRY;
  } catch {
    return false;
  }
}

function fatal(err) {
  const code = err && typeof err === "object" && err.code ? err.code : E_MANIFEST_ESCAPE;
  const message = err && typeof err === "object" && err.message ? err.message : String(err);
  process.stderr.write(`${code}: ${message}\n`);
  process.exit(2);
}

function manifestError(message, cause) {
  const err = new Error(message, cause === undefined ? undefined : { cause });
  err.code = E_MANIFEST_ESCAPE;
  return err;
}

function urlOf(input) {
  if (typeof input === "string") return input;
  if (input && typeof input === "object") {
    if (typeof input.href === "string") return input.href;
    if (typeof input.url === "string") return input.url;
  }
  return null;
}

function redirectOf(input, init) {
  if (init && typeof init === "object" && "redirect" in init) return init.redirect;
  if (typeof Request === "function" && input instanceof Request) return input.redirect;
  return undefined;
}

function requireEnv(env, name) {
  const value = env[name];
  if (typeof value !== "string" || value.trim() === "") {
    throw manifestError(`${name} is required when the native guard is installed`);
  }
  return value.trim();
}

function compareExpected(manifest, env) {
  const pairs = [
    ["unitId", EXPECT_UNIT_ID_ENV],
    ["inputHash", EXPECT_INPUT_HASH_ENV],
    ["projectionHash", EXPECT_DIGEST_ENV],
    ["source", EXPECT_SOURCE_ENV],
  ];
  for (const [field, name] of pairs) {
    const expected = requireEnv(env, name);
    if (manifest[field] !== expected) {
      throw manifestError(`manifest ${field} does not match ${name}`);
    }
  }
}

/**
 * ESM loader hooks. These run in the loader thread; native-preload.mjs is
 * imported there too, but its top-level activation is skipped by LOADER_ENV.
 */

export function nativeGuardResolve(specifier, context, nextResolve) {
  if (specifier === "undici") {
    return { url: VIRTUAL_UNDICI, shortCircuit: true };
  }
  return nextResolve(specifier, context);
}

function scannerEntryUrls() {
  const root = process.env[LOADER_SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT;
  const urls = new Set();
  for (const candidate of [path.join(root, TARGET_ENTRY), process.argv[1]]) {
    if (!candidate) continue;
    const real = realpathOrNull(candidate);
    if (real) urls.add(pathToFileURL(real).href);
    try { urls.add(pathToFileURL(path.resolve(candidate)).href); } catch { /* ignore */ }
  }
  return urls;
}

function guardedUndiciSource() {
  const root = process.env[LOADER_SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT;
  let realPath;
  try {
    realPath = createRequire(path.join(root, "package.json")).resolve("undici");
  } catch (cause) {
    throw manifestError("cannot resolve pinned undici for the guarded facade", cause);
  }
  const realUrl = pathToFileURL(realPath).href;
  return `
import * as real from ${JSON.stringify(realUrl)};
const realFetch = real.fetch;
if (typeof realFetch !== "function") {
  throw new Error("E_MANIFEST_ESCAPE: pinned undici has no fetch export");
}
const guard = globalThis[Symbol.for("careerOpsNativeGuard")];
if (!guard || typeof guard.fetch !== "function") {
  throw new Error("E_MANIFEST_ESCAPE: native guard is not installed");
}
export * from ${JSON.stringify(realUrl)};
export const fetch = function guardedUndiciFetch(input, init) {
  return guard.fetch(input, init, realFetch);
};
Object.defineProperty(fetch, Symbol.for("careerOpsNativeGuarded"), { value: true });
`;
}

export async function nativeGuardLoad(url, context, nextLoad) {
  if (url === VIRTUAL_UNDICI) {
    return { format: "module", source: guardedUndiciSource(), shortCircuit: true };
  }
  if (scannerEntryUrls().has(url)) {
    const loaded = await nextLoad(url, context);
    let source = loaded.source;
    if (Buffer.isBuffer(source)) source = source.toString("utf8");
    if (typeof source !== "string") {
      throw manifestError("scanner source is not text; cannot install the guarded loadDataset seam");
    }
    const marker = "if (isMainModule(import.meta.url)) {";
    if (source.split(marker).length !== 2) {
      throw manifestError("scanner source boundary changed; refusing to run unguarded");
    }
    const injection = [
      'if (typeof globalThis[Symbol.for("careerOpsNativeInstallSources")] !== "function") {',
      '  throw new Error("E_MANIFEST_ESCAPE: native source adapter is not installed");',
      "}",
      'globalThis[Symbol.for("careerOpsNativeInstallSources")](SOURCES);',
      "",
    ].join("\n");
    return { ...loaded, source: source.replace(marker, injection + marker) };
  }
  return nextLoad(url, context);
}

function registerUndiciLoader(scannerRoot) {
  process.env[LOADER_ENV] = "1";
  process.env[LOADER_SCANNER_ROOT_ENV] = scannerRoot;
  const selfUrl = pathToFileURL(SELF).href;
  const hookSource = [
    `import { nativeGuardResolve, nativeGuardLoad } from ${JSON.stringify(selfUrl)};`,
    "export const resolve = nativeGuardResolve;",
    "export const load = nativeGuardLoad;",
  ].join("\n");
  try {
    register(`data:text/javascript,${encodeURIComponent(hookSource)}`);
  } catch (cause) {
    throw manifestError("cannot register the guarded ESM loader seam", cause);
  }
}

async function waitForExistingPreload(provider, sourceName) {
  const optIns = {
    workday: ["CAREER_OPS_WORKDAY_TITLE_DETAILS", "__careerOpsTitleDetailsPatched"],
    icims: ["CAREER_OPS_ICIMS_PAGE_REUSE", "__careerOpsIcimsPageReusePatched"],
    join: ["CAREER_OPS_JOIN_ISLAND_PAGE", "__careerOpsIslandPagePatched"],
  };
  const opt = optIns[sourceName];
  if (!opt || !truthy(process.env[opt[0]])) return;
  for (let i = 0; i < 200; i++) {
    if (provider[opt[1]]) return;
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw manifestError(`${sourceName} preload must be loaded before the native guard`);
}

/**
 * Install the guard into the current module graph. Exported for tests; the
 * scanner child reaches it through the activation block below.
 *
 * @param {{manifest: object, scannerRoot?: string}} options
 * @returns {Promise<{storage: AsyncLocalStorage, patched: object}>}
 */
export async function installNativeGuard({ manifest, scannerRoot } = {}) {
  if (!manifest || typeof manifest !== "object") throw manifestError("no manifest");
  const root = scannerRoot || scannerRootOf();
  const storage = new AsyncLocalStorage();
  const patched = { sources: [], providers: [], transport: [], undici: false };

  // A directory attempt means the projection was missing or tampered with.
  // Continuing would turn an empty cache into a silently "complete" sweep.
  const guardUrl = (url, board) => {
    try {
      return assertRequestAllowed(manifest, url, { board });
    } catch (err) {
      if (err && err.code === E_DIRECTORY_FETCH) {
        process.stderr.write(`${err.code}: ${err.message}\n`);
        process.exit(2);
      }
      throw err;
    }
  };

  // ── Guarded loadDataset / transport facade ─────────────────────────
  const requireFromScanner = createRequire(path.join(root, "package.json"));
  let undiciAvailable = false;
  try {
    requireFromScanner.resolve("undici");
    undiciAvailable = true;
  } catch {
    // undici is optional upstream. Without it the connection-scope layer uses
    // global fetch, which is guarded below; there is no second transport.
  }
  // The loader is needed for the guarded loadDataset seam even when undici is
  // absent. Its undici facade is only exercised when the package resolves.
  registerUndiciLoader(root);

  const guardFetch = (input, init, realFetch) => {
    const url = urlOf(input);
    if (!url) throw manifestError("unidentifiable request");
    try {
      assertFetchAllowed(manifest, url, { redirect: redirectOf(input, init) }, {
        board: storage.getStore()?.board ?? null,
      });
    } catch (err) {
      if (err && err.code === E_DIRECTORY_FETCH) {
        process.stderr.write(`${err.code}: ${err.message}\n`);
        process.exit(2);
      }
      throw err;
    }
    return realFetch.call(globalThis, input, init);
  };
  globalThis[GUARD_SYMBOL] = { fetch: guardFetch };

  globalThis[INSTALL_SOURCES_SYMBOL] = (SOURCES) => {
    const source = SOURCES && SOURCES[manifest.source];
    if (!source) throw manifestError(`scanner has no source ${manifest.source}`);
    if (manifest.kind === "native") {
      if (typeof source.toEntry !== "function") {
        throw manifestError(`scanner source ${manifest.source} has no toEntry seam`);
      }
      source.loadDataset = async () => ({
        list: JSON.parse(JSON.stringify(manifest.entries)),
        status: "ok",
      });
    } else if (typeof source.loadDataset !== "function") {
      throw manifestError(`scanner source ${manifest.source} has no loadDataset seam`);
    }
    patched.sources.push(manifest.source);
  };

  // ── Provider entry/board guard ─────────────────────────────────────
  const wrapCtx = (ctx, board) => {
    const base = ctx && typeof ctx === "object" ? ctx : {};
    const guarded = { ...base };
    for (const method of ["fetchJson", "fetchText", "fetchResponse", "fetchTextStream"]) {
      const original = base[method];
      if (typeof original !== "function") continue;
      guarded[method] = function guardedTransport(url, opts, ...rest) {
        guardUrl(url, board);
        if (opts && typeof opts === "object" && "redirect" in opts) {
          assertRedirectMode(opts.redirect);
        }
        return original.call(base, url, opts, ...rest);
      };
    }
    return guarded;
  };

  const wrapProvider = (sourceName, provider) => {
    if (!provider || typeof provider !== "object" || provider[PATCHED]) return;
    for (const method of ["fetch", "fetchListing", "enrichDate"]) {
      const original = provider[method];
      if (typeof original !== "function") continue;
      provider[method] = async function guardedProviderMethod(entryOrJob, ctx, ...rest) {
        const board = method === "enrichDate"
          ? boardForJobUrl(manifest, sourceName, entryOrJob && entryOrJob.url)
          : boardForEntry(manifest, sourceName, entryOrJob);
        return storage.run({ board }, () => original.call(this, entryOrJob, wrapCtx(ctx, board), ...rest));
      };
    }
    Object.defineProperty(provider, PATCHED, { value: true, enumerable: false, configurable: false });
    patched.providers.push(provider.id || sourceName);
  };

  const sourcesToWrap = [...new Set(manifest.boards
    .filter((board) => board.key !== "workable:feed")
    .map((board) => board.source))];
  for (const source of sourcesToWrap) {
    const providerUrl = pathToFileURL(path.join(root, "providers", `${source}.mjs`)).href;
    let provider;
    try {
      provider = (await import(providerUrl)).default;
    } catch (err) {
      throw manifestError(`cannot load provider ${source}: ${err.message}`, err);
    }
    if (!provider || typeof provider.fetch !== "function") {
      throw manifestError(`provider ${source} has no fetch`);
    }
    await waitForExistingPreload(provider, source);
    wrapProvider(source, provider);
    patched.sources.push(source);
  }

  // ── Transport guard ────────────────────────────────────────────────
  const originalGlobalFetch = globalThis.fetch;
  if (typeof originalGlobalFetch === "function") {
    globalThis.fetch = function guardedGlobalFetch(input, init) {
      return guardFetch(input, init, originalGlobalFetch);
    };
    patched.transport.push("global.fetch");
  }

  if (undiciAvailable) {
    let undici;
    try {
      undici = await import("undici");
    } catch (err) {
      throw manifestError(`pinned undici could not be loaded through the guarded facade: ${err.message}`, err);
    }
    if (!undici || typeof undici.fetch !== "function" || undici.fetch[GUARDED_SYMBOL] !== true) {
      throw manifestError("pinned undici fetch is not the guarded facade");
    }
    patched.transport.push("undici.fetch");
    patched.undici = true;
  }

  if (patched.transport.length === 0) {
    throw manifestError("no fetch transport to guard");
  }
  return { storage, patched };
}

/**
 * Startup contract: explicit expected unit identity, digest and source, the
 * exact private data root, and the projected company list. Missing anything is
 * fatal.
 */
export async function activateNativeGuard({ env = process.env } = {}) {
  const scannerRoot = scannerRootOf(env);
  if (!isScannerEntry(process.argv[1], scannerRoot)) {
    throw manifestError("scanner entry does not resolve to the pinned scanner");
  }
  const manifestPath = requireEnv(env, MANIFEST_ENV);
  const expectedRoot = path.resolve(requireEnv(env, DATA_ROOT_ENV));
  const manifest = loadManifest(manifestPath);
  compareExpected(manifest, env);

  const actualRaw = env.CAREER_OPS_ROOT?.trim() || env.CAREER_OPS_DATA_DIR?.trim();
  if (!actualRaw) {
    throw manifestError("CAREER_OPS_ROOT is required when the native guard is installed");
  }
  const actualRoot = realpathOrNull(path.resolve(scannerRoot, actualRaw));
  const wantedRoot = realpathOrNull(expectedRoot);
  if (!actualRoot || !wantedRoot || actualRoot !== wantedRoot) {
    throw manifestError("scanner data root is not the expected private data root");
  }
  if (realpathOrNull(path.dirname(path.resolve(manifestPath))) !== wantedRoot) {
    throw manifestError("manifest is not inside the expected private data root");
  }
  verifyManifestProjection(wantedRoot, manifest);
  return installNativeGuard({ manifest, scannerRoot });
}

// `--import` evaluates this module before the scanner. The loader thread also
// imports it for hooks; skip activation there. A non-scanner import stays
// inert, so legacy scanner behaviour is unchanged when this preload is not
// installed.
if (!IS_LOADER_THREAD && shouldActivate()) {
  try {
    await activateNativeGuard();
  } catch (err) {
    fatal(err);
  }
}
