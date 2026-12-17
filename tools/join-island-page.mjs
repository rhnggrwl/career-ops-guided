#!/usr/bin/env node
/**
 * join-island-page.mjs — opt-in, external restore for the join.com source.
 *
 * WHAT BROKE
 *   `providers/join.mjs` resolves a board's numeric company id from the
 *   careers page's Next.js `__NEXT_DATA__` blob, then reads the board from
 *   join.com's public `publicJobs` GraphQL endpoint. join.com has moved the
 *   careers page to a React-islands frontend: the page now carries the same
 *   company record (and its first five jobs) in
 *
 *     <script type="application/json" id="island-page-data">…</script>
 *
 *   and no longer emits `__NEXT_DATA__`. The provider therefore fails every
 *   board with `join: __NEXT_DATA__ not found or has no company id`, before it
 *   ever calls the still-working GraphQL endpoint.
 *
 * WHAT THIS DOES
 *   This preload wraps `providers/join.mjs`'s `fetch` and resolves the company
 *   id from either the new island payload or the old `__NEXT_DATA__` blob. It
 *   then hands the real provider an entry with `company_id` set, which is the
 *   provider's own documented shortcut, so the provider keeps its pagination,
 *   rate-limit handling, retries, job mapping and dedup identity unchanged.
 *
 *   It is intentionally narrow:
 *     - only the join provider's `fetch` is wrapped;
 *     - only `entry.company_id`, `ctx.idCache`, the careers page and the
 *       provider's own `fetchTextWithRetry` are involved;
 *     - no other provider, scanner flag, path, lock or write is touched.
 *
 * ID CACHE
 *   The wrapper uses the same `cachedLookup` rules as the provider: a fresh
 *   `ctx.idCache` value costs no page request, an old one is rechecked, a
 *   404/410 removes the cached id, and any other lookup failure keeps a known
 *   id. When there is no cached id the careers page is read once, exactly as
 *   the provider used to do.
 *
 * IDENTITY
 *   The page's `company.domain` must match the requested slug. A page carrying
 *   another company's domain, or no domain at all, is a board error (409), not
 *   a reason to query that other company. This keeps a slug/identity mismatch
 *   from silently cross-attributing one employer's jobs to another.
 *
 * CHALLENGES
 *   A 200-status Cloudflare/WAF interstitial is rejected as an error instead
 *   of being parsed. A real 403/429 is left to the caller. Nothing here
 *   bypasses a challenge, changes the user agent to evade one, or follows a
 *   redirect (`redirect: 'error'`, same as the provider).
 *
 * OPT-IN
 *   Nothing is patched unless
 *     CAREER_OPS_JOIN_ISLAND_PAGE=1
 *   (also accepted: true/yes/on) AND the entry point is `scan.mjs` or
 *   `scan-ats-full.mjs`. A test or utility that merely imports this module
 *   stays inert.
 *
 * USAGE
 *   CAREER_OPS_JOIN_ISLAND_PAGE=1 \
 *   NODE_OPTIONS="--import /absolute/path/to/tools/join-island-page.mjs" \
 *   node career-ops/scan-ats-full.mjs --ats join --since 7 --include-undated --dry-run
 *
 *   The preload defaults its scanner root to the sibling `career-ops` checkout.
 *   Override with CAREER_OPS_SCANNER_ROOT if this file lives elsewhere.
 *
 * TESTING
 *   node --test tools/join-island-page.test.mjs
 *   Offline only: fake transport contexts, no live join.com requests.
 */

import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const SELF_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_SCANNER_ROOT = path.resolve(SELF_DIR, '..', 'career-ops');
const OPT_IN_ENV = 'CAREER_OPS_JOIN_ISLAND_PAGE';
const SCANNER_ROOT_ENV = 'CAREER_OPS_SCANNER_ROOT';
const TARGET_ENTRIES = new Set(['scan.mjs', 'scan-ats-full.mjs']);
const GRAPHQL_PAGE_SIZE = 100; // documented here only to keep fixtures honest

// Deliberately specific. A real careers page may load a CAPTCHA for an
// application form, so a bare "captcha" must not disqualify it. Unknown
// content still fails the positive island/legacy parse requirement.
const CHALLENGE_RE = /(?:cf-chl|challenge-platform|just a moment|attention required!?\s*\|\s*cloudflare|pardon our interruption|incapsula incident id|_incapsula_resource|request unsuccessful\.\s*incapsula|px-captcha|please verify you are a human|captcha-delivery\.com|datadome|checking your browser before accessing|verifying you are human)/i;

export function truthy(value) {
  const v = String(value ?? '').trim().toLowerCase();
  return v === '1' || v === 'true' || v === 'yes' || v === 'on';
}

export function isScannerEntry(entry = process.argv[1]) {
  if (!entry) return false;
  try {
    return TARGET_ENTRIES.has(path.basename(path.resolve(entry)));
  } catch {
    return false;
  }
}

export function shouldActivate({ entry = process.argv[1], env = process.env } = {}) {
  return truthy(env[OPT_IN_ENV]) && isScannerEntry(entry);
}

/** True when an HTML body looks like a WAF/bot challenge, not a board page. */
export function looksLikeChallenge(html) {
  return CHALLENGE_RE.test(String(html ?? ''));
}

/**
 * The React-islands payload emitted by the current join.com careers page.
 * Null when the script is absent, empty, or not valid JSON.
 *
 * @param {unknown} html
 * @returns {any | null}
 */
export function extractIslandPageData(html) {
  if (typeof html !== 'string') return null;
  const match = html.match(/<script\b[^>]*\sid\s*=\s*["']island-page-data["'][^>]*>([\s\S]*?)<\/script\s*>/i);
  if (!match) return null;
  try {
    const parsed = JSON.parse(match[1]);
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch {
    return null;
  }
}

/**
 * The company record from the island payload. Null when it carries no usable
 * numeric id.
 *
 * @param {any} pageData
 * @returns {{ id: number, name?: string, domain?: string } | null}
 */
export function extractCompanyFromIsland(pageData) {
  const company = pageData?.pageData?.company;
  return Number.isInteger(company?.id) && company.id > 0 ? company : null;
}

/**
 * The legacy Next.js `__NEXT_DATA__` blob, kept byte-for-byte compatible with
 * the production provider so cached/older pages still resolve.
 *
 * @param {unknown} html
 * @returns {any | null}
 */
export function extractLegacyNextData(html) {
  if (typeof html !== 'string') return null;
  const match = html.match(/<script[^>]+__NEXT_DATA__[^>]*>([\s\S]*?)<\/script>/);
  if (!match) return null;
  try { return JSON.parse(match[1]); } catch { return null; }
}

/**
 * The legacy company record, from either frontend shape.
 *
 * @param {any} nextData
 * @returns {{ id: number, name?: string, domain?: string } | null}
 */
export function extractLegacyCompany(nextData) {
  const pageProps = nextData?.props?.pageProps;
  const company = (pageProps?.pageData ?? pageProps?.initialState)?.company;
  return Number.isInteger(company?.id) && company.id > 0 ? company : null;
}

/**
 * Resolve the company record from a careers page in either frontend shape.
 * The island payload is preferred because that is what join.com serves now;
 * the legacy blob remains the fallback for older cached pages.
 *
 * @param {unknown} html
 * @returns {{ id: number, name?: string, domain?: string } | null}
 */
export function extractCompanyFromHtml(html) {
  if (typeof html !== 'string' || looksLikeChallenge(html)) return null;
  return extractCompanyFromIsland(extractIslandPageData(html))
    ?? extractLegacyCompany(extractLegacyNextData(html));
}

/**
 * The page's company domain must name the company whose slug was requested.
 * A page that answers at one slug but carries another company's domain is an
 * identity mismatch, not a reason to query that other company's jobs. A page
 * with no domain is unverifiable and therefore also rejected: cross-employer
 * attribution is worse than a board marked unreachable.
 *
 * @param {{ domain?: unknown } | null | undefined} company
 * @param {string} slug
 * @returns {{ ok: boolean, reason?: string }}
 */
export function companyIdentityMatches(company, slug) {
  const expected = String(slug ?? '').trim();
  if (!expected) return { ok: false, reason: 'missing requested slug' };
  const domain = typeof company?.domain === 'string' ? company.domain.trim() : '';
  if (!domain) return { ok: false, reason: `page has no company domain for ${expected}` };
  if (domain.toLowerCase() !== expected.toLowerCase()) {
    return { ok: false, reason: `page domain ${JSON.stringify(domain)} does not match requested slug ${JSON.stringify(expected)}` };
  }
  return { ok: true };
}

export function extractSlug(url) {
  let parsed;
  try { parsed = new URL(url || ''); } catch { return null; }
  if (parsed.protocol !== 'https:' || parsed.hostname.toLowerCase() !== 'join.com') return null;
  const match = parsed.pathname.match(/^\/companies\/([^/?#]+)/);
  return match?.[1] || null;
}

/**
 * Wrap the join provider's fetch with an island-aware company-id lookup.
 *
 * @param {{
 *   scannerRoot?: string,
 *   providerModule?: any,
 *   warn?: (message: string) => void,
 * }} [opts]
 * @returns {Promise<boolean>} true when the provider is patched.
 */
export async function installJoinIslandPagePreload({
  scannerRoot = process.env[SCANNER_ROOT_ENV] || DEFAULT_SCANNER_ROOT,
  providerModule,
  warn = (message) => console.error(message),
} = {}) {
  let join;
  let cachedLookup;
  let fetchTextWithRetry;
  try {
    join = providerModule
      ?? (await import(pathToFileURL(path.join(scannerRoot, 'providers/join.mjs')).href)).default;
    ({ cachedLookup } = await import(pathToFileURL(path.join(scannerRoot, 'providers/_cached-lookup.mjs')).href));
    ({ fetchTextWithRetry } = await import(pathToFileURL(path.join(scannerRoot, 'providers/_http.mjs')).href));
  } catch (err) {
    warn(`⚠️  join island-page preload disabled (fail-open): ${err?.message || err}`);
    return false;
  }
  if (!join || typeof join.fetch !== 'function') {
    warn('⚠️  join island-page preload disabled (fail-open): provider has no fetch()');
    return false;
  }
  if (join.__careerOpsIslandPagePatched) return true;

  const originalFetch = join.fetch;

  join.fetch = async (entry, ctx) => {
    const slug = extractSlug(entry?.careers_url);
    if (!slug) return originalFetch(entry, ctx);

    // The provider already documents entry.company_id as the shortcut that
    // skips the careers-page read. Reuse that path rather than reimplementing
    // pagination or GraphQL.
    if (Number.isInteger(entry?.company_id) && entry.company_id > 0) {
      return originalFetch(entry, ctx);
    }

    const companyId = await cachedLookup(ctx?.idCache, slug, async () => {
      // redirect:'error' is the provider's rule: a server-side redirect must
      // never be followed to a different host.
      const html = await fetchTextWithRetry(ctx, `https://join.com/companies/${slug}`, { redirect: 'error' });
      if (looksLikeChallenge(html)) {
        // 403 is deliberately not a deletion verdict for cachedLookup: a
        // challenge says nothing about whether the board still exists.
        throw Object.assign(new Error('join: careers page is a bot challenge, not parsed'), { status: 403 });
      }
      const company = extractCompanyFromHtml(html);
      if (!company) {
        throw new Error('join: careers page has no company id (neither island-page-data nor __NEXT_DATA__)');
      }
      // Never query one employer's jobs under another employer's slug. A
      // mismatch is a board-level error, not a reason to cross-attribute; 409
      // is neither retryable nor a deletion verdict for cachedLookup.
      const identity = companyIdentityMatches(company, slug);
      if (!identity.ok) {
        throw Object.assign(new Error(`join: careers page identity check failed (${identity.reason})`), { status: 409 });
      }
      return company.id;
    }, {
      isValid: (v) => Number.isInteger(v) && v > 0,
      // Same as the provider: only a real 404/410 proves the board is gone.
      isGone: (err) => err?.status === 404 || err?.status === 410,
    });

    return originalFetch({ ...entry, company_id: companyId }, ctx);
  };

  join.__careerOpsIslandPagePatched = true;
  return true;
}

/** The GraphQL page size the provider uses; exported for the live canary. */
export const JOIN_GRAPHQL_PAGE_SIZE = GRAPHQL_PAGE_SIZE;

if (shouldActivate()) {
  installJoinIslandPagePreload().catch(() => {});
}
