/**
 * judge.mjs — explicit, cached, local-only semantic judgement (B12).
 *
 * judge(ctx, task, inputs) -> Judgement | null
 *
 *   task "pair"      {left, right}   verdict same|different|uncertain
 *   task "relevance" {job, ...}      verdict relevant|irrelevant|uncertain
 *
 * EXPLICIT + LOCAL ONLY: judgement runs only when `ctx.local` or `ctx.enabled`
 * is true and a pinned model digest is configured. The default transport
 * speaks plain http to a literal loopback IP (127.0.0.1 or ::1), permits only
 * GET /api/tags and POST /api/generate, sends no credentials, never pulls and
 * never follows a redirect. DNS names (including `localhost`) are rejected.
 * Tests inject `ctx.transport`, a function ({method,path,body}) -> object.
 *
 * MODEL DIGEST: generation is addressed by the pinned digest itself because a
 * name can be retagged. /api/tags is a single availability check, not proof of
 * execution and not a pre/post race argument; a digest-shaped request is also
 * not attestation. A verdict is accepted only when the generation response
 * reports the matching execution digest (`modelDigest`) or an injected local
 * provider independently returns that digest (it must be supplied explicitly
 * by the caller and is not trusted via a boolean flag). Unmodified Ollama does
 * not attest execution, so it holds until that gap is closed.
 *
 * SNAPSHOT: inputs are deep-cloned, cycle-checked and frozen once. The same
 * validated snapshot feeds the prompt, prompt hash, cache key, verdict
 * validation and cache validation, so concurrent caller mutation cannot
 * split those views. JSON own `__proto__` keys survive as own data properties
 * on null-prototype objects; no cache alias or model-name alias is used.
 * A null/non-record root, missing task shape, or non-JSON/cyclic input holds
 * before any miss is spent.
 *
 * EVIDENCE: every quote must be a literal substring of one individual string
 * field of a supplied record. A `same` verdict additionally needs a quote
 * from each record and no conflicting authoritative employer req.
 *
 * CACHE: immutable D/judgements/<key>.json via store.put/get. The key covers
 * canonical task/input digest, pinned model digest, prompt hash, decoding
 * (temperature 0, seed 1, num_predict 256, stream false) and prompt/policy
 * versions; model names/aliases never enter it. Reads validate schema, key,
 * task, model, prompt hash, apiUsd 0 and evidence against the snapshot; an
 * invalid entry holds, never regenerates over itself. A hit is zero-call.
 *
 * ACCOUNTING: `ctx.account` is REQUIRED and per-run; there is no module
 * fallback. C1 owns persistence of these counters across process restarts and
 * must inject the restored object into every run. Miss cap is min(config
 * maxMisses, account.maxMisses, 50), shared by every context using that
 * account. `ctx.journal` (or `ctx.onAccounting`) receives cache/fresh/hold
 * spend events including token usage from invalid or unattested verdicts;
 * failed generation reports null token usage because usage is unknown.
 * `apiUsd` is always 0. Judgement's on-disk schema is unchanged.
 */

import http from 'node:http';

import { validate } from './contracts.mjs';
import { digest, get, put } from './store.mjs';

export const JUDGE_PROMPT_VERSION = 'b12-judge-prompt-v3';
export const JUDGE_POLICY_VERSION = 'b12-judge-policy-v3';
export const DEFAULT_ENDPOINT = 'http://127.0.0.1:11434';
export const DECODING = Object.freeze({
  temperature: 0,
  seed: 1,
  numPredict: 256,
  stream: false,
});
export const MAX_MISS_CAP = 50;

const VERDICTS = {
  pair: ['same', 'different', 'uncertain'],
  relevance: ['relevant', 'irrelevant', 'uncertain'],
};
const LOOPBACK_LITERALS = new Set(['127.0.0.1', '::1']);
const TRANSPORT_PATHS = new Set(['/api/tags', '/api/generate']);
const MAX_RESPONSE_BYTES = 1 << 20;
const DEFAULT_TIMEOUT_MS = 120_000;

export function createAccount(maxMisses = MAX_MISS_CAP) {
  return {
    maxMisses,
    misses: 0,
    cacheHits: 0,
    cacheInvalid: 0,
    freshCalls: 0,
    invalidVerdicts: 0,
    apiUsd: 0,
    inputTokens: 0,
    outputTokens: 0,
  };
}

function error(code, message, cause) {
  return Object.assign(new Error(message), { code, cause });
}

// --- shared run accounting --------------------------------------------------

function accountFor(ctx) {
  const account = ctx.account;
  if (!account || typeof account !== 'object' || Array.isArray(account)) {
    throw error('E_SCHEMA', 'judge requires an explicit per-run account');
  }
  for (const key of ['misses', 'cacheHits', 'cacheInvalid', 'freshCalls', 'invalidVerdicts']) {
    if (!Number.isInteger(account[key]) || account[key] < 0) account[key] = 0;
  }
  for (const key of ['apiUsd', 'inputTokens', 'outputTokens']) {
    if (typeof account[key] !== 'number' || !Number.isFinite(account[key])) account[key] = 0;
  }
  return account;
}

function capFor(ctx, account) {
  let cap = MAX_MISS_CAP;
  if (Number.isInteger(ctx.config?.judgement?.maxMisses)) {
    cap = Math.min(cap, ctx.config.judgement.maxMisses);
  }
  if (Number.isInteger(account.maxMisses)) cap = Math.min(cap, account.maxMisses);
  return Math.max(0, cap);
}

function addUsage(account, inputTokens, outputTokens) {
  account.inputTokens += inputTokens ?? 0;
  account.outputTokens += outputTokens ?? 0;
}

function emit(ctx, record) {
  const sink = typeof ctx.journal === 'function'
    ? ctx.journal
    : typeof ctx.onAccounting === 'function' ? ctx.onAccounting : null;
  if (!sink) return;
  try {
    sink({ ...record, apiUsd: 0 });
  } catch {
    // Accounting must never change a fail-closed judgement.
  }
}

function hold(ctx, task, reason, extra = {}) {
  emit(ctx, {
    task,
    source: 'hold',
    invalid: false,
    reason,
    inputTokens: 0,
    outputTokens: 0,
    ...extra,
  });
  return null;
}

// --- one process-wide concurrency-1 lane ------------------------------------

let LANE = Promise.resolve();

function exclusively(work) {
  const run = LANE.then(work, work);
  LANE = run.then(() => undefined, () => undefined);
  return run;
}

// --- immutable task snapshot ------------------------------------------------

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function snapshot(value) {
  const stack = new Set();
  const clone = (item) => {
    if (item === null) return null;
    const type = typeof item;
    if (type === 'string' || type === 'boolean') return item;
    if (type === 'number') {
      if (!Number.isFinite(item)) throw error('E_JUDGE_INPUT', 'non-finite number');
      return item;
    }
    if (type !== 'object') {
      throw error('E_JUDGE_INPUT', `input contains ${type}`);
    }
    if (stack.has(item)) throw error('E_JUDGE_INPUT', 'cyclic input');
    if (Array.isArray(item)) {
      stack.add(item);
      try {
        const out = [];
        for (let i = 0; i < item.length; i++) {
          if (!(i in item)) throw error('E_JUDGE_INPUT', 'sparse array');
          out.push(clone(item[i]));
        }
        return Object.freeze(out);
      } finally {
        stack.delete(item);
      }
    }
    const proto = Object.getPrototypeOf(item);
    if (proto !== Object.prototype && proto !== null) {
      throw error('E_JUDGE_INPUT', 'input contains a non-plain object');
    }
    stack.add(item);
    try {
      // Null prototype + defineProperty keeps an own JSON "__proto__" key from
      // mutating the clone's prototype (no cache/prompt alias).
      const out = Object.create(null);
      for (const key of Object.keys(item)) {
        Object.defineProperty(out, key, {
          value: clone(item[key]),
          enumerable: true,
          writable: false,
          configurable: false,
        });
      }
      return Object.freeze(out);
    } finally {
      stack.delete(item);
    }
  };
  return clone(value);
}

function recordFields(record) {
  if (!isRecord(record)) return [];
  return Object.values(record).filter((value) => typeof value === 'string' && value.length > 0);
}

function hasStringField(record) {
  return recordFields(record).length > 0;
}

function relevanceFields(snap) {
  const fields = recordFields(snap.job);
  for (const [key, value] of Object.entries(snap)) {
    if (key !== 'job' && typeof value === 'string' && value.length > 0) fields.push(value);
  }
  return fields;
}

function taskShapeOk(task, snap) {
  if (task === 'pair') {
    return isRecord(snap.left) && isRecord(snap.right)
      && hasStringField(snap.left) && hasStringField(snap.right);
  }
  return isRecord(snap.job) && hasStringField(snap.job);
}

function literalIn(quote, fields) {
  return fields.some((field) => field.includes(quote));
}

function employerReq(record) {
  if (!isRecord(record) || record.reqAuthority !== 'employer') return null;
  if (typeof record.req !== 'string' || record.req.trim() === '') return null;
  return record.req.trim();
}

function authoritativeConflict(snap) {
  if (snap.conflict === true) return true;
  const left = employerReq(snap.left);
  const right = employerReq(snap.right);
  return left !== null && right !== null && left !== right;
}

function evidenceValid(task, verdict, evidence, snap) {
  if (!VERDICTS[task].includes(verdict)) return false;
  if (!Array.isArray(evidence) || evidence.length === 0) return false;
  if (!evidence.every((quote) => typeof quote === 'string' && quote.trim() !== '')) return false;
  if (task === 'pair') {
    const leftFields = recordFields(snap.left);
    const rightFields = recordFields(snap.right);
    if (!evidence.every((quote) => literalIn(quote, leftFields)
      || literalIn(quote, rightFields))) return false;
    if (verdict === 'same') {
      if (authoritativeConflict(snap)) return false;
      if (!evidence.some((quote) => literalIn(quote, leftFields))) return false;
      if (!evidence.some((quote) => literalIn(quote, rightFields))) return false;
    }
    return true;
  }
  const fields = relevanceFields(snap);
  return evidence.every((quote) => literalIn(quote, fields));
}

// --- deterministic prompt ---------------------------------------------------

function sortValue(value) {
  if (Array.isArray(value)) return value.map(sortValue);
  if (value && typeof value === 'object') {
    const out = Object.create(null);
    const keys = Object.keys(value).sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    for (const key of keys) {
      Object.defineProperty(out, key, {
        value: sortValue(value[key]),
        enumerable: true,
        writable: false,
        configurable: false,
      });
    }
    return out;
  }
  return value;
}

function canonicalJson(value) {
  return JSON.stringify(sortValue(value));
}

function buildPrompt(task, snap) {
  const allowed = VERDICTS[task].join('|');
  const instruction = task === 'pair'
    ? 'Decide whether the two records describe the same employment posting. '
      + 'Return "same" only when identity is unambiguous; otherwise return '
      + '"different" or "uncertain".'
    : 'Decide whether the posting matches the requested real work discipline '
      + 'or relevance target. Do not rely on title tokens alone.';
  return [
    'You are an offline local judge for job-posting identity and relevance.',
    `Task: ${task}`,
    'Use only the supplied input. Do not call tools, browse, fetch, or use outside knowledge.',
    instruction,
    'Return exactly one JSON object with keys "verdict" and "evidence".',
    `verdict must be one of: ${allowed}.`,
    'Each evidence quote must be copied verbatim from one individual string field of the input.',
    task === 'pair'
      ? 'For verdict "same", include at least one quote from each record and do not '
        + 'return "same" when the records carry conflicting authoritative employer requisition ids.'
      : 'For verdict "relevant", quote the input text that supports the decision.',
    '',
    'INPUT (canonical JSON):',
    canonicalJson(snap),
  ].join('\n');
}

// --- model pin and digest-addressed transport ------------------------------

function modelPin(ctx) {
  const source = ctx.model ?? ctx.config?.model ?? ctx.config?.judgement?.model;
  let pinnedDigest;
  if (typeof source === 'string') {
    pinnedDigest = ctx.modelDigest;
  } else if (source && typeof source === 'object') {
    pinnedDigest = source.digest ?? source.modelDigest;
  }
  pinnedDigest = pinnedDigest ?? ctx.modelDigest;
  if (typeof pinnedDigest !== 'string' || pinnedDigest.length === 0) return null;
  return { digest: pinnedDigest };
}

function digestAvailable(tags, model) {
  if (!tags || typeof tags !== 'object' || !Array.isArray(tags.models)) return false;
  return tags.models.some((entry) => entry
    && typeof entry === 'object'
    && entry.digest === model.digest);
}

function attested(model, raw) {
  // Only an execution report that names the pinned digest is attestation.
  // A request addressed by digest, a matching name or a provider flag is not.
  if (!raw || typeof raw !== 'object') return false;
  return typeof raw.modelDigest === 'string' && raw.modelDigest === model.digest;
}

function parseVerdict(text) {
  if (typeof text !== 'string' || text.trim() === '') return null;
  let body = text.trim();
  const fenced = body.match(/```(?:json)?\s*([\s\S]*?)```/i);
  if (fenced) body = fenced[1].trim();
  try {
    return JSON.parse(body);
  } catch {
    const open = body.indexOf('{');
    const close = body.lastIndexOf('}');
    if (open < 0 || close <= open) return null;
    try {
      return JSON.parse(body.slice(open, close + 1));
    } catch {
      return null;
    }
  }
}

function modelText(raw) {
  if (typeof raw === 'string') return raw;
  if (raw && typeof raw === 'object' && typeof raw.response === 'string') return raw.response;
  return null;
}

function readModelVerdict(raw, task, snap) {
  const parsed = parseVerdict(modelText(raw));
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null;
  if (!evidenceValid(task, parsed.verdict, parsed.evidence, snap)) return null;
  return { verdict: parsed.verdict, evidence: parsed.evidence.slice() };
}

function tokenCount(value) {
  return Number.isInteger(value) && value >= 0 ? value : null;
}

// --- cache ------------------------------------------------------------------

function cacheKey(task, snap, model, promptHash) {
  return digest({
    task,
    inputDigest: digest(snap),
    modelDigest: model.digest,
    promptHash,
    promptVersion: JUDGE_PROMPT_VERSION,
    policyVersion: JUDGE_POLICY_VERSION,
    decoding: DECODING,
  });
}

function readCache(ctx, key, task, model, promptHash, snap) {
  let found;
  try {
    found = get(ctx.root, 'judgements', key);
  } catch {
    return { exists: true, judgement: null, reason: 'cache-unreadable' };
  }
  if (found === null) return { exists: false, judgement: null };
  try {
    validate('Judgement', found);
  } catch {
    return { exists: true, judgement: null, reason: 'cache-schema' };
  }
  if (found.key !== key
    || found.task !== task
    || found.modelDigest !== model.digest
    || found.promptHash !== promptHash
    || found.apiUsd !== 0) {
    return { exists: true, judgement: null, reason: 'cache-binding' };
  }
  if (!evidenceValid(task, found.verdict, found.evidence, snap)) {
    return { exists: true, judgement: null, reason: 'cache-evidence' };
  }
  return { exists: true, judgement: found };
}

// --- literal loopback transport --------------------------------------------

function loopbackUrl(raw) {
  let url;
  try {
    url = new URL(String(raw));
  } catch (cause) {
    throw error('E_JUDGE_ENDPOINT', 'invalid judge endpoint', cause);
  }
  if (url.protocol !== 'http:') {
    throw error('E_JUDGE_ENDPOINT', 'judge endpoint must be plain http');
  }
  if (url.username || url.password) {
    throw error('E_JUDGE_ENDPOINT', 'judge endpoint must not carry credentials');
  }
  if (url.search || url.hash || (url.pathname !== '' && url.pathname !== '/')) {
    throw error('E_JUDGE_ENDPOINT', 'judge endpoint must be a bare origin');
  }
  const host = url.hostname.replace(/^\[|\]$/g, '').toLowerCase();
  if (!LOOPBACK_LITERALS.has(host)) {
    throw error('E_JUDGE_ENDPOINT', `judge host ${host} is not a literal loopback IP`);
  }
  return url;
}

function defaultTransport(endpoint) {
  const transport = (request) => new Promise((resolve, reject) => {
    let base;
    try {
      base = loopbackUrl(endpoint);
    } catch (cause) {
      reject(cause);
      return;
    }
    const targetPath = String(request.path ?? '');
    if (!TRANSPORT_PATHS.has(targetPath)) {
      reject(error('E_JUDGE_PATH', `refusing judge path ${targetPath}`));
      return;
    }
    const method = request.method ?? 'POST';
    const payload = request.body == null
      ? null
      : Buffer.from(JSON.stringify(request.body), 'utf8');
    const target = new URL(targetPath, base);
    const req = http.request({
      hostname: target.hostname.replace(/^\[|\]$/g, ''),
      port: target.port || 80,
      path: target.pathname,
      method,
      headers: payload
        ? { 'content-type': 'application/json', 'content-length': payload.length }
        : {},
      timeout: DEFAULT_TIMEOUT_MS,
    }, (res) => {
      const status = res.statusCode ?? 0;
      if (status >= 300 && status < 400) {
        res.resume();
        reject(error('E_JUDGE_REDIRECT', 'judge transport refuses redirects'));
        return;
      }
      if (status !== 200) {
        res.resume();
        reject(error('E_JUDGE_HTTP', `judge transport status ${status}`));
        return;
      }
      let size = 0;
      const chunks = [];
      res.on('data', (chunk) => {
        size += chunk.length;
        if (size > MAX_RESPONSE_BYTES) {
          req.destroy(error('E_JUDGE_RESPONSE', 'judge response too large'));
          return;
        }
        chunks.push(chunk);
      });
      res.on('error', reject);
      res.on('end', () => {
        try {
          resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
        } catch (cause) {
          reject(error('E_JUDGE_JSON', 'judge response is not JSON', cause));
        }
      });
    });
    req.on('timeout', () => req.destroy(error('E_JUDGE_TIMEOUT', 'judge request timed out')));
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
  return transport;
}

// --- public entry point -----------------------------------------------------

export async function judge(ctx, task, inputs) {
  if (!ctx || typeof ctx !== 'object') {
    throw error('E_SCHEMA', 'judge requires a context');
  }
  if (!Object.hasOwn(VERDICTS, task)) {
    throw error('E_SCHEMA', `unknown judge task ${String(task)}`);
  }
  if (typeof ctx.root !== 'string' || ctx.root === '') {
    throw error('E_SCHEMA', 'judge requires an artifact root');
  }

  let snap;
  try {
    snap = snapshot(inputs);
  } catch {
    return hold(ctx, task, 'invalid-input');
  }
  if (!isRecord(snap)) return hold(ctx, task, 'invalid-input');
  if (!taskShapeOk(task, snap)) return hold(ctx, task, 'invalid-task-shape');

  return exclusively(async () => {
    const account = accountFor(ctx);
    if (!(ctx.local === true || ctx.enabled === true)) {
      return hold(ctx, task, 'opt-out');
    }

    const model = modelPin(ctx);
    if (!model) return hold(ctx, task, 'model-unpinned');

    let prompt;
    let promptHash;
    let key;
    try {
      prompt = buildPrompt(task, snap);
      promptHash = digest(prompt);
      key = cacheKey(task, snap, model, promptHash);
    } catch {
      return hold(ctx, task, 'invalid-input');
    }

    const cached = readCache(ctx, key, task, model, promptHash, snap);
    if (cached.exists) {
      if (cached.judgement) {
        account.cacheHits += 1;
        emit(ctx, {
          task,
          key,
          source: 'cache',
          invalid: false,
          verdict: cached.judgement.verdict,
          inputTokens: 0,
          outputTokens: 0,
          elapsedMs: 0,
        });
        return cached.judgement;
      }
      account.cacheInvalid += 1;
      return hold(ctx, task, cached.reason ?? 'cache-invalid', { key });
    }

    const cap = capFor(ctx, account);
    if (account.misses >= cap) return hold(ctx, task, 'miss-cap', { key, cap });

    let endpoint;
    try {
      endpoint = loopbackUrl(ctx.endpoint ?? DEFAULT_ENDPOINT);
    } catch {
      return hold(ctx, task, 'endpoint-rejected', { key });
    }

    account.misses += 1;
    const transport = typeof ctx.transport === 'function'
      ? ctx.transport
      : defaultTransport(endpoint);

    let tags;
    try {
      tags = await transport({ method: 'GET', path: '/api/tags', body: null });
    } catch {
      return hold(ctx, task, 'model-unavailable', { key });
    }
    if (!digestAvailable(tags, model)) {
      return hold(ctx, task, 'model-digest-miss', { key });
    }

    const started = Date.now();
    let raw;
    try {
      raw = await transport({
        method: 'POST',
        path: '/api/generate',
        body: {
          model: model.digest,
          prompt,
          stream: DECODING.stream,
          options: {
            temperature: DECODING.temperature,
            seed: DECODING.seed,
            num_predict: DECODING.numPredict,
          },
        },
      });
    } catch {
      // The generation may have consumed unknown usage; report null, not zero.
      return hold(ctx, task, 'model-unavailable', {
        key,
        inputTokens: null,
        outputTokens: null,
      });
    }
    const elapsedMs = Math.max(0, Date.now() - started);
    const inputTokens = tokenCount(raw?.prompt_eval_count);
    const outputTokens = tokenCount(raw?.eval_count);

    if (!attested(model, raw)) {
      account.invalidVerdicts += 1;
      addUsage(account, inputTokens, outputTokens);
      emit(ctx, {
        task,
        key,
        source: 'invalid',
        invalid: true,
        reason: 'unattested-model',
        inputTokens,
        outputTokens,
        elapsedMs,
      });
      return null;
    }

    const verdict = readModelVerdict(raw, task, snap);
    if (!verdict) {
      account.invalidVerdicts += 1;
      addUsage(account, inputTokens, outputTokens);
      emit(ctx, {
        task,
        key,
        source: 'invalid',
        invalid: true,
        reason: 'invalid-verdict',
        inputTokens,
        outputTokens,
        elapsedMs,
      });
      return null;
    }

    const judgement = {
      key,
      task,
      verdict: verdict.verdict,
      evidence: verdict.evidence,
      modelDigest: model.digest,
      promptHash,
      inputTokens,
      outputTokens,
      elapsedMs,
      apiUsd: 0,
    };
    validate('Judgement', judgement);

    account.freshCalls += 1;
    addUsage(account, inputTokens, outputTokens);
    emit(ctx, {
      task,
      key,
      source: 'fresh',
      invalid: false,
      verdict: verdict.verdict,
      inputTokens,
      outputTokens,
      elapsedMs,
    });

    try {
      put(ctx.root, 'judgements', key, judgement);
    } catch (cause) {
      if (cause?.code !== 'E_COLLISION') throw cause;
      const existing = readCache(ctx, key, task, model, promptHash, snap);
      if (!existing.judgement || existing.judgement.verdict !== judgement.verdict) return null;
      return existing.judgement;
    }
    return judgement;
  });
}
