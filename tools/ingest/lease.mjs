#!/usr/bin/env node
/**
 * lease.mjs — real-data sweep leases with crash-surviving group supervision.
 *
 * A lease is a nonblocking flock on the real lock file:
 *   kind `ats`     -> <realData>/.scan-ats.lock
 *   kind `curated` -> explicit curatedLock ending in .scan.lock
 * The curated path is mandatory and must resolve distinctly from the ATS lock.
 * Acquisition is canonical (realpath directory, O_NOFOLLOW, regular file only).
 * Busy yields E_BUSY_ATS/E_BUSY_CURATED; unprovable state yields E_ORPHAN.
 *
 * SUPERVISOR AND MANDATORY FD FORWARDING
 *   `runGroup` starts a detached supervisor that deliberately holds copies of
 *   every active lease descriptor plus an independent per-runGroup fence
 *   (<realData>/ingest-v1/leases/group.fence). The supervisor is the worker's
 *   parent and survives coordinator or worker death. It passes the same
 *   descriptors to the worker, and every network-active launch inside the
 *   worker MUST call `forwardLeaseFds()` as its spawn stdio (observer->scanner,
 *   Node->Go/sidecar in B6/B7). Default stdio 0-2 does not retain them. A3 does
 *   not edit those external launch sites; wiring them is mandatory integration.
 *   PGID/token audit only assists cancellation. Drain is proved only when a
 *   separate OPEN file description can acquire the group fence after worker
 *   exit; a detached leaf that drops the token but keeps the fence still keeps
 *   the claim and blocks the next group.
 *
 * LAUNCH DEADLINE
 *   The coordinator sends an immutable absolute monotonic deadline with the
 *   spawn request. The supervisor rechecks it immediately after waking and
 *   before launching anything. At the deadline the coordinator revokes the
 *   pending startup, kills only an identity-verified supervisor, drops IPC/pipes
 *   so the CLI cannot hang, and retains the unresolved fence and claim.
 *
 * STARTUP ADMISSION / LINEARIZATION
 *   After its own check the supervisor launches a fresh inert `__launch` helper,
 *   never the user command directly. The helper validates revocation storage
 *   first, reads the durable admission file, rechecks a coordinator-owned kernel
 *   liveness socket (EOF on abort/coordinator death rejects even if the revoke
 *   file cannot be written), and checks the monotonic deadline LAST. The
 *   coordinator writes the revoke file on abort/deadline and closes the liveness
 *   writer; the supervisor latches revoke before spawn. A valid liveness FD is
 *   mandatory: the helper uses a direct nonblocking fs.readSync, where only
 *   EAGAIN/EWOULDBLOCK permits and EOF, unexpected bytes or any other error
 *   deny. Pausing the supervisor or helper between checks therefore cannot start
 *   user/network work.
 *   Linearization point: the helper's final successful check immediately before
 *   spawning the managed worker. Before that point start may be refused; after
 *   it, start is irrevocable and there is no claim that an arbitrary command can
 *   be interrupted. Post-start abort/revoke still runs the bounded group-fence
 *   drain with TERM/KILL; failed proof keeps the unresolved claim. Supported
 *   scope is managed workers launched through runGroup/forwardLeaseFds; they
 *   retain ATS, curated and group-fence descriptors across the helper boundary.
 *
 * DURABLE CLAIM
 *   Claims are separate JSON files under <realData>/ingest-v1/leases, written
 *   with temp-file + fsync + rename + directory fsync. Existing flock files are
 *   never written or truncated. A clean drain removes the claim only after the
 *   fence is proved free. A crash leaves it; admission takes the canonical
 *   flock, validates the claim, and fails closed with E_ORPHAN for any
 *   same-boot non-clean claim, even if processes are gone. Only a boot-ID
 *   change proves a claim stale. A failed/unproved drain never clears or
 *   rewrites its claim.
 *
 * ACTIVATION BLOCKER (legacy workers)
 *   /proc legacy detection is evidence only. No unprivileged userspace check
 *   can prove that no unmanaged launcher can start outside this protocol.
 *   Production activation requires an external gate (timer/user layer) that
 *   forbids such launches; until then, legacy admission remains blocked.
 *
 * STATUS
 *   `inspectLease` is read-only: it canonicalizes, never opens/flocks a lock
 *   file, reads ownership from /proc/locks (or reports unknown), shares claim
 *   validation with admission, never creates/unlinks, and never blocks on a FIFO.
 *
 * SCOPE AND ORDER
 *   Leases live in AsyncLocalStorage. `runGroup` outside a lease is E_ORPHAN.
 *   Curated is admitted only inside ATS. A failed group poisons the scope so
 *   queued work is never re-admitted.
 *
 * CLI
 *   node tools/ingest/lease.mjs status --data <realData> [--kind ...] [--curated-lock <p>]
 *   node tools/ingest/lease.mjs run --kind ats --data <realData> \
 *     --legacy-root <absolute> [--legacy-root ...] -- <cmd...>
 *   Busy exits 75; unprovable/orphan 70; usage 2.
 *
 * C1 OPTIONS API
 *   withLease(realData, kind, fn, options):
 *     options.curatedLock  explicit verified .scan.lock for curated.
 *     options.legacyRoots  explicit nonempty absolute canonical checkout/
 *                          launcher roots. Required unless legacyCheck is
 *                          injected; missing/relative/nonexistent roots fail
 *                          closed. CLI: repeatable --legacy-root <absolute>.
 *     options.legacyCheck  explicit test/integration injection; offline process
 *                          fixtures should pass an isolated check.
 *     options.legacyProc   proc seam for deterministic tests only.
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const E_BUSY_ATS = 'E_BUSY_ATS';
export const E_BUSY_CURATED = 'E_BUSY_CURATED';
export const E_ORPHAN = 'E_ORPHAN';

const LEASE_FILES = Object.freeze({ ats: '.scan-ats.lock', curated: '.scan.lock' });
const KINDS = Object.freeze(['ats', 'curated']);
const LOCK_FDS = [10, 11];
const FENCE_FD = 12;
const LIVENESS_FD = 13;
const STORE = new AsyncLocalStorage();
const SELF = fileURLToPath(import.meta.url);
const TOKEN_ENV = 'CAREER_OPS_LEASE_TOKEN';
const FDS_ENV = 'CAREER_OPS_LEASE_FDS';
const FENCE_ENV = 'CAREER_OPS_LEASE_FENCE_FD';
const LIVENESS_ENV = 'CAREER_OPS_LEASE_LIVENESS_FD';
const MAX_CLAIM = 64 * 1024;
const MAX_CAPTURE = 8 * 1024 * 1024;

function fdStdio(fds, base) {
  const out = base.slice();
  const width = Math.max(out.length, ...fds.map((fd) => fd + 1));
  while (out.length < width) out.push('ignore');
  for (const fd of fds) out[fd] = fd;
  return out;
}

/** Lease descriptor numbers inherited by this process, if any. */
export function leaseFdNumbers(env = process.env) {
  return String(env[FDS_ENV] || '')
    .split(',')
    .map(Number)
    .filter((fd) => Number.isInteger(fd) && fd >= 3);
}

/** Per-runGroup fence descriptor inherited by this process, if any. */
export function leaseFenceFd(env = process.env) {
  const fd = Number(env[FENCE_ENV]);
  return Number.isInteger(fd) && fd >= 3 ? fd : null;
}

/**
 * MANDATORY INTEGRATION HOOK for every network-active launch inside a lease
 * (observer->scanner, and Node->Go/sidecar in B6/B7). It returns a spawn stdio
 * array that explicitly forwards the inherited ATS/curated descriptors plus
 * the per-group fence descriptor. Callers must use this result as `stdio` for
 * the child; default stdio 0-2 does not retain them. A3 does not modify the
 * observer or sidecar files themselves.
 */
export function forwardLeaseFds(base = ['ignore', 'pipe', 'pipe'], env = process.env) {
  const fence = leaseFenceFd(env);
  return fdStdio([...leaseFdNumbers(env), ...(fence == null ? [] : [fence])], base);
}

export class LeaseError extends Error {
  constructor(code, message, receipt) {
    super(message);
    this.name = 'LeaseError';
    this.code = code;
    if (receipt) this.receipt = receipt;
  }
}

function bootId() {
  try {
    return fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim();
  } catch {
    return null;
  }
}
const BOOT_ID = bootId();

function assertKind(kind) {
  if (!KINDS.includes(kind)) throw new LeaseError(E_ORPHAN, `unknown lease kind: ${kind}`);
}

function envMs(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) && n >= 0 ? n : fallback;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function procStat(pid) {
  try {
    const text = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    const close = text.lastIndexOf(')');
    if (close < 0) return null;
    const fields = text.slice(close + 2).trim().split(/\s+/);
    return { state: fields[0], start: Number(fields[19]) };
  } catch {
    return null;
  }
}

function pidAlive(pid, start) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  const stat = procStat(pid);
  if (!stat || stat.state === 'Z') return false;
  return start == null || stat.start === start;
}

function groupExists(pgid) {
  if (!Number.isInteger(pgid) || pgid <= 0) return false;
  try {
    process.kill(-pgid, 0);
    return true;
  } catch (error) {
    return error.code === 'EPERM';
  }
}

/** PIDs carrying our random worker token, independent of PGID/session/stdio. */
function tokenPids(token) {
  if (!token) return [];
  const needle = Buffer.from(`${TOKEN_ENV}=${token}\0`);
  let names;
  try {
    names = fs.readdirSync('/proc');
  } catch {
    throw new LeaseError(E_ORPHAN, 'cannot audit /proc for lease descendants');
  }
  const pids = [];
  for (const name of names) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (pid === process.pid) continue;
    try {
      if (fs.readFileSync(`/proc/${pid}/environ`).includes(needle)) pids.push(pid);
    } catch {
      // Permission/exit races are fine; a readable process with the token is
      // enough to keep the fence. Unreadable /proc as a whole throws above.
    }
  }
  return pids;
}

function readClaimFile(file) {
  let stat;
  try {
    stat = fs.statSync(file);
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw new LeaseError(E_ORPHAN, `cannot stat lease claim: ${error.message}`);
  }
  if (!stat.isFile()) throw new LeaseError(E_ORPHAN, 'lease claim is not a regular file');
  if (stat.size > MAX_CLAIM) throw new LeaseError(E_ORPHAN, 'lease claim is oversized');
  const text = fs.readFileSync(file, 'utf8').trim();
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    throw new LeaseError(E_ORPHAN, 'lease claim is not valid JSON');
  }
}

function fsyncDir(dir) {
  try {
    const fd = fs.openSync(dir, fs.constants.O_RDONLY);
    try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  } catch {
    // directory fsync is best effort on filesystems that reject it
  }
}

function atomicWriteClaim(file, claim) {
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const temp = path.join(dir, `.${path.basename(file)}.${process.pid}.${randomBytes(6).toString('hex')}.tmp`);
  let fd = null;
  try {
    fd = fs.openSync(temp, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL, 0o600);
    fs.writeSync(fd, JSON.stringify(claim));
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = null;
    fs.renameSync(temp, file);
    fsyncDir(dir);
  } catch (error) {
    if (fd != null) { try { fs.closeSync(fd); } catch {} }
    try { fs.unlinkSync(temp); } catch {}
    throw new LeaseError(E_ORPHAN, `cannot persist lease claim: ${error.message}`);
  }
}

function removeClaimFile(file) {
  try {
    fs.unlinkSync(file);
    fsyncDir(path.dirname(file));
  } catch (error) {
    if (error.code !== 'ENOENT') throw new LeaseError(E_ORPHAN, `cannot remove lease claim: ${error.message}`);
  }
}

/** Shared validation used by admission, status, and the supervisor. */
function claimVerdict(claim, boot = BOOT_ID) {
  if (!claim) return { state: 'none' };
  if (claim.v !== 1 || typeof claim.bootId !== 'string') {
    return { state: 'unknown', reason: 'malformed lease claim' };
  }
  if (!boot) return { state: 'unknown', reason: 'boot id unavailable' };
  if (claim.bootId !== boot) return { state: 'stale' };
  if (claim.state === 'clean' && !claim.pgid && !claim.token) return { state: 'clean' };
  return { state: 'blocked', claim };
}

function claimDir(realData) {
  return path.join(resolveDir(realData).dir, 'ingest-v1', 'leases');
}

function claimPath(realData, kind) {
  return path.join(claimDir(realData), `${kind}.json`);
}

function fencePath(realData) {
  return path.join(claimDir(realData), 'group.fence');
}

function invocationPaths(realData, id) {
  const dir = path.join(claimDir(realData), 'invocations');
  return {
    admission: path.join(dir, `${id}.admit.json`),
    revoke: path.join(dir, `${id}.revoke.json`),
    status: path.join(dir, `${id}.status.json`),
  };
}

function cleanupInvocation(paths) {
  for (const file of [paths.admission, paths.revoke, paths.status]) {
    try { removeClaimFile(file); } catch {}
  }
}

async function acquireFence(realData) {
  const file = fencePath(realData);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const fd = openLock(file);
  const locked = await flockFd(fd);
  if (locked.state === 'free') return { file, fd };
  fs.closeSync(fd);
  throw new LeaseError(E_ORPHAN, 'previous runGroup fence is still held', {
    v: 1, state: 'orphan', fence: file, reason: locked.reason || 'busy',
  });
}

async function fenceIsFree(file) {
  let fd;
  try {
    fd = openLock(file);
  } catch {
    return false;
  }
  const locked = await flockFd(fd);
  fs.closeSync(fd);
  return locked.state === 'free';
}

function claimLive(claim) {
  const live = [];
  try {
    if (Number.isInteger(claim.pgid) && (groupExists(claim.pgid) || pidAlive(claim.pgid, claim.start))) {
      live.push(`pgid:${claim.pgid}`);
    }
    for (const pid of tokenPids(claim.token)) live.push(`pid:${pid}`);
    return { known: true, live };
  } catch (error) {
    return { known: false, live, reason: error.message };
  }
}
function resolveDir(realData) {
  const given = path.resolve(realData);
  try {
    const dir = fs.realpathSync(given);
    return { ok: fs.statSync(dir).isDirectory(), dir };
  } catch {
    return { ok: false, dir: given };
  }
}

/** Canonical lock path when the data directory exists; resolved path otherwise. */
export function leasePath(realData, kind, options = {}) {
  assertKind(kind);
  if (kind === 'curated') {
    if (!options.curatedLock) {
      throw new LeaseError(E_ORPHAN, 'curated lease requires an explicit curatedLock path');
    }
    const given = path.resolve(options.curatedLock);
    const parent = resolveDir(path.dirname(given));
    if (!parent.ok || path.basename(given) !== LEASE_FILES.curated) {
      throw new LeaseError(E_ORPHAN, `invalid curated lock path: ${options.curatedLock}`);
    }
    const curated = path.join(parent.dir, LEASE_FILES.curated);
    const ats = path.join(resolveDir(realData).dir, LEASE_FILES.ats);
    if (curated === ats) {
      throw new LeaseError(E_ORPHAN, 'curated lock must resolve distinctly from the ATS lock');
    }
    return curated;
  }
  return path.join(resolveDir(realData).dir, LEASE_FILES[kind]);
}

export function leaseClaimPath(realData, kind) {
  assertKind(kind);
  return claimPath(realData, kind);
}

const LEGACY_MARKERS = ['scan-ats-full.mjs', 'scan-ats-run.sh', 'join-canary.mjs'];

/**
 * Fail closed on a live legacy sweep that does not carry our lease token.
 * Explicit injection is available for offline tests; the default uses actual
 * /proc cmdline, environment and cwd identity. An unreadable candidate is a
 * finding, never an assumption of safety.
 */
const DEFAULT_PROC = Object.freeze({
  readdirSync: fs.readdirSync,
  readFileSync: fs.readFileSync,
  realpathSync: fs.realpathSync,
  kill: process.kill,
});

function provedGone(pid, proc) {
  try {
    proc.kill(pid, 0);
    return false;
  } catch (error) {
    // /proc ENOENT alone is not proof. Only ESRCH proves the PID is gone;
    // EPERM and every other result stay a live/unknown finding.
    return error.code === 'ESRCH';
  }
}

function canonicalLegacyRoots(scopedRoots) {
  if (!Array.isArray(scopedRoots) || scopedRoots.length === 0) {
    throw new LeaseError(E_ORPHAN, 'explicit nonempty legacyRoots are required');
  }
  const roots = [];
  for (const candidate of scopedRoots) {
    if (typeof candidate !== 'string' || !path.isAbsolute(candidate)) {
      throw new LeaseError(E_ORPHAN, `legacy root must be an absolute path: ${candidate}`);
    }
    let root;
    try {
      root = fs.realpathSync(candidate);
    } catch {
      throw new LeaseError(E_ORPHAN, `legacy root is not resolvable: ${candidate}`);
    }
    if (!fs.statSync(root).isDirectory()) {
      throw new LeaseError(E_ORPHAN, `legacy root is not a directory: ${candidate}`);
    }
    if (!roots.includes(root)) roots.push(root);
  }
  return roots;
}

function defaultLegacyCheck({ roots: scopedRoots, proc = DEFAULT_PROC }) {
  const roots = canonicalLegacyRoots(scopedRoots);
  let names;
  try {
    names = proc.readdirSync('/proc');
  } catch {
    throw new LeaseError(E_ORPHAN, 'cannot scan /proc for legacy workers');
  }
  const findings = [];
  for (const name of names) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (pid === process.pid) continue;
    let args;
    try {
      args = proc.readFileSync(`/proc/${pid}/cmdline`, 'utf8').split('\0').filter(Boolean);
    } catch {
      if (provedGone(pid, proc)) continue;
      findings.push({ pid, reason: 'process cmdline unreadable; legacy status ambiguous' });
      continue;
    }
    if (!args.some((arg) => LEGACY_MARKERS.some((marker) => arg.endsWith(marker)))) continue;
    let cwd;
    try {
      cwd = proc.realpathSync(`/proc/${pid}/cwd`);
    } catch {
      if (provedGone(pid, proc)) continue;
      findings.push({ pid, reason: 'legacy candidate cwd unreadable' });
      continue;
    }
    if (!roots.some((root) => cwd === root || cwd.startsWith(`${root}${path.sep}`))) {
      const script = args.find((arg) => LEGACY_MARKERS.some((marker) => arg.endsWith(marker)));
      const resolved = path.resolve(cwd, script);
      if (!roots.some((root) => resolved === root || resolved.startsWith(`${root}${path.sep}`))) continue;
    }
    let environ = '';
    try {
      environ = proc.readFileSync(`/proc/${pid}/environ`, 'utf8');
    } catch {
      if (provedGone(pid, proc)) continue;
      findings.push({ pid, cwd, reason: 'legacy candidate environment unreadable' });
      continue;
    }
    if (environ.includes(`${TOKEN_ENV}=`)) continue; // already under a lease
    findings.push({ pid, cwd, argv: args.slice(0, 3), reason: 'unleased legacy scanner' });
  }
  return findings;
}

function openLock(file) {
  let stat;
  try {
    stat = fs.lstatSync(file);
  } catch (error) {
    if (error.code !== 'ENOENT') throw new LeaseError(E_ORPHAN, `cannot stat ${file}: ${error.message}`);
    stat = null;
  }
  if (stat && !stat.isFile()) throw new LeaseError(E_ORPHAN, `lock is not a regular file: ${file}`);
  let fd;
  try {
    fd = fs.openSync(
      file,
      fs.constants.O_RDWR | fs.constants.O_CREAT | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK,
      0o600,
    );
  } catch (error) {
    throw new LeaseError(E_ORPHAN, `cannot open ${file}: ${error.message}`);
  }
  try {
    if (!fs.fstatSync(fd).isFile()) throw new LeaseError(E_ORPHAN, `lock is not a regular file: ${file}`);
  } catch (error) {
    fs.closeSync(fd);
    if (error instanceof LeaseError) throw error;
    throw new LeaseError(E_ORPHAN, `cannot stat ${file}: ${error.message}`);
  }
  return fd;
}

/** Lock an inherited descriptor through flock(1); lock lives on the open file. */
function flockFd(fd) {
  return new Promise((resolve) => {
    const stdio = new Array(fd + 1).fill('ignore');
    stdio[1] = 'ignore';
    stdio[2] = 'pipe';
    stdio[fd] = fd;
    let stderr = '';
    let child;
    try {
      child = spawn('flock', ['-n', String(fd)], { stdio });
    } catch {
      resolve({ state: 'unprovable', reason: 'flock could not start' });
      return;
    }
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    child.once('error', () => resolve({ state: 'unprovable', reason: 'flock unavailable' }));
    child.once('close', (code) => {
      if (code === 0) resolve({ state: 'free' });
      else if (code === 1) resolve({ state: 'busy' });
      else resolve({ state: 'unprovable', reason: stderr.trim() || `flock exit ${code}` });
    });
  });
}

function busyCode(kind) {
  return kind === 'ats' ? E_BUSY_ATS : E_BUSY_CURATED;
}

function receipt(kind, file, state, extra = {}) {
  return { v: 1, kind, state, lock: file, pid: process.pid, ...extra };
}

async function acquire(realData, kind, options = {}) {
  assertKind(kind);
  const info = resolveDir(realData);
  if (!info.ok) throw new LeaseError(E_ORPHAN, `invalid real data directory: ${realData}`);
  if (!options.legacyCheck && (!Array.isArray(options.legacyRoots) || options.legacyRoots.length === 0)) {
    throw new LeaseError(E_ORPHAN, 'legacyRoots are required when legacyCheck is not injected');
  }
  const file = leasePath(info.dir, kind, options);
  const fd = openLock(file);
  const locked = await flockFd(fd);
  if (locked.state === 'busy') {
    fs.closeSync(fd);
    throw new LeaseError(busyCode(kind), `${kind} lease is busy`, receipt(kind, file, 'busy'));
  }
  if (locked.state !== 'free') {
    fs.closeSync(fd);
    throw new LeaseError(
      E_ORPHAN,
      `cannot prove ${kind} lease: ${locked.reason || 'unknown'}`,
      receipt(kind, file, 'orphan'),
    );
  }
  try {
    if (!BOOT_ID) throw new LeaseError(E_ORPHAN, 'boot id is unavailable; lease claim cannot be validated');
    const claimFile = claimPath(info.dir, kind);
    const claim = readClaimFile(claimFile);
    const verdict = claimVerdict(claim);
    if (verdict.state === 'blocked' || verdict.state === 'unknown') {
      const live = claim ? claimLive(claim) : null;
      throw new LeaseError(
        E_ORPHAN,
        'unresolved lease claim; refusing admission',
        receipt(kind, file, 'orphan', { claim, verdict, live }),
      );
    }
    if (verdict.state === 'stale' || verdict.state === 'clean') removeClaimFile(claimFile);
    const legacy = await (options.legacyCheck || defaultLegacyCheck)({
      kind,
      data: info.dir,
      root: path.dirname(info.dir),
      roots: options.legacyRoots,
      proc: options.legacyProc,
    });
    if (Array.isArray(legacy) && legacy.length > 0) {
      throw new LeaseError(
        E_ORPHAN,
        'live legacy sweep is not under this lease',
        receipt(kind, file, 'legacy', { findings: legacy }),
      );
    }
  } catch (error) {
    fs.closeSync(fd);
    throw error;
  }
  return { kind, file, realData: info.dir, fd, pending: new Set(), released: false };
}

/** Read-only status. Never creates, truncates, unlinks, or blocks on a FIFO. */
/**
 * Read-only lock ownership from /proc/locks. It never opens or flocks the lock
 * file. `unknown` is returned when /proc/locks is unavailable, not "free".
 */
function lockHeldFromProc(stat) {
  let text;
  try {
    text = fs.readFileSync('/proc/locks', 'utf8');
  } catch {
    return { known: false };
  }
  const dev = BigInt(stat.dev);
  const major = Number((dev >> 8n) & 0xfffn);
  const minor = Number((dev & 0xffn) | ((dev >> 12n) & ~0xffn));
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    const fields = line.trim().split(/\s+/);
    const id = fields.find((field) => /^[0-9a-fA-F]+:[0-9a-fA-F]+:\d+$/.test(field));
    if (!id) continue;
    const [majorHex, minorHex, inode] = id.split(':');
    if (
      Number(inode) === stat.ino &&
      Number.parseInt(majorHex, 16) === major &&
      Number.parseInt(minorHex, 16) === minor
    ) {
      return { known: true, held: true };
    }
  }
  return { known: true, held: false };
}

export async function inspectLease(realData, kind, options = {}) {
  assertKind(kind);
  const info = resolveDir(realData);
  if (!info.ok) {
    return receipt(kind, path.join(info.dir, LEASE_FILES[kind]), 'orphan', {
      exists: null, held: null, reason: 'invalid data directory',
    });
  }
  let file;
  let claim = null;
  try {
    file = leasePath(info.dir, kind, options);
    claim = readClaimFile(claimPath(info.dir, kind));
  } catch (error) {
    return receipt(kind, options.curatedLock || path.join(info.dir, LEASE_FILES[kind]), 'orphan', {
      exists: null, held: null, reason: error.message,
    });
  }

  let stat;
  try {
    stat = fs.lstatSync(file);
  } catch (error) {
    if (error.code !== 'ENOENT') {
      return receipt(kind, file, 'orphan', { exists: null, held: null, reason: error.message });
    }
    const verdict = claimVerdict(claim);
    if (verdict.state === 'blocked' || verdict.state === 'unknown') {
      return receipt(kind, file, 'orphan', { exists: false, held: false, claim, verdict });
    }
    return receipt(kind, file, 'free', { exists: false, held: false });
  }
  if (!stat.isFile()) {
    return receipt(kind, file, 'orphan', { exists: true, held: null, reason: 'not a regular file' });
  }

  const held = lockHeldFromProc(stat);
  if (!held.known) {
    return receipt(kind, file, 'unknown', { exists: true, held: null, reason: '/proc/locks unavailable' });
  }
  if (held.held) return receipt(kind, file, 'busy', { exists: true, held: true });

  if (!BOOT_ID) {
    return receipt(kind, file, 'unknown', { exists: true, held: null, reason: 'boot id unavailable', claim });
  }
  const verdict = claimVerdict(claim);
  if (verdict.state === 'blocked') {
    return receipt(kind, file, 'orphan', { exists: true, held: false, reason: 'unresolved lease claim', claim, verdict });
  }
  if (verdict.state === 'unknown') {
    return receipt(kind, file, 'unknown', { exists: true, held: false, reason: verdict.reason, claim, verdict });
  }
  return receipt(kind, file, 'free', { exists: true, held: false });
}

export async function inspectLeases(realData, options = {}) {
  const out = { v: 1 };
  out.ats = await inspectLease(realData, 'ats');
  out.curated = await inspectLease(realData, 'curated', options);
  return out;
}
async function waitGone(pgid, start, token, fence, ms) {
  const deadline = Date.now() + ms;
  for (;;) {
    let alive;
    try {
      alive = groupExists(pgid) || pidAlive(pgid, start) || tokenPids(token).length > 0;
    } catch {
      return false; // cannot prove absence: fail closed
    }
    if (!alive) alive = !(await fenceIsFree(fence));
    if (!alive) return true;
    if (Date.now() >= deadline) return false;
    await sleep(Math.min(100, Math.max(1, deadline - Date.now())));
  }
}

function signalWork(pgid, start, token, signal) {
  if (Number.isInteger(pgid) && pgid > 0 && Number.isInteger(start) && pidAlive(pgid, start)) {
    try {
      process.kill(-pgid, signal);
    } catch {
      // identity checked, group already gone
    }
  }
  let pids = [];
  try {
    pids = tokenPids(token);
  } catch {
    return;
  }
  for (const pid of pids) {
    if (pid === process.pid) continue;
    try {
      process.kill(pid, signal);
    } catch {
      // exited between token scan and signal
    }
  }
}

async function drainWork(pgid, start, token, fence) {
  const grace = envMs('CAREER_OPS_LEASE_DRAIN_MS', 4000);
  if (await waitGone(pgid, start, token, fence, grace)) return true;
  signalWork(pgid, start, token, 'SIGTERM');
  const killGrace = envMs('CAREER_OPS_LEASE_KILL_MS', 2000);
  if (await waitGone(pgid, start, token, fence, killGrace)) return true;
  signalWork(pgid, start, token, 'SIGKILL');
  return waitGone(pgid, start, token, fence, killGrace);
}

function supervisorClaim(token, extra = {}) {
  const stat = procStat(process.pid);
  return {
    v: 1,
    bootId: BOOT_ID,
    state: 'active',
    token,
    supervisor: { pid: process.pid, start: stat?.start ?? null },
    pgid: null,
    start: null,
    updatedAt: new Date().toISOString(),
    ...extra,
  };
}

function writeRevoke(file, reason, forceFail = false) {
  if (forceFail || process.env.CAREER_OPS_LEASE_FAIL_REVOKE === '1') return false;
  try {
    atomicWriteClaim(file, {
      v: 1,
      state: 'revoked',
      reason,
      at: new Date().toISOString(),
    });
    return true;
  } catch {
    // an unwritable revoke path fails closed at the helper's liveness check
    return false;
  }
}

function writeAllClaims(opts, claim) {
  for (let i = 0; i < opts.claims.length; i++) {
    atomicWriteClaim(opts.claims[i], { ...claim, lock: opts.files[i] });
  }
}

function clearAllClaims(opts) {
  for (const claim of opts.claims) removeClaimFile(claim);
}

function sendSupervisor(message) {
  if (typeof process.send !== 'function' || !process.connected) return;
  try {
    process.send(message);
  } catch {
    // coordinator died; the supervisor still drains and fences via the claim
  }
}

function finishSupervisor(message, code) {
  let done = false;
  const end = () => {
    if (!done) {
      done = true;
      process.exit(code);
    }
  };
  if (typeof process.send === 'function' && process.connected) {
    try {
      process.send(message, end);
    } catch {
      end();
    }
    setTimeout(end, 250);
  } else {
    end();
  }
}

async function supervise(opts) {
  const base = supervisorClaim(opts.token);
  try {
    writeAllClaims(opts, base);
  } catch {
    process.exit(70);
  }
  const bootDelay = envMs('CAREER_OPS_LEASE_SUPERVISOR_BOOT_DELAY_MS', 0);
  if (bootDelay) await sleep(bootDelay);

  const timers = new Set();
  const later = (fn, ms) => {
    const timer = setTimeout(() => {
      timers.delete(timer);
      fn();
    }, ms);
    timers.add(timer);
    return timer;
  };
  const cancelTimers = () => {
    for (const timer of timers) clearTimeout(timer);
    timers.clear();
  };
  const finish = (message, code) => {
    cancelTimers();
    finishSupervisor(message, code);
  };

  let spawnMsg = null;
  let worker = null;
  let workerStart = null;
  let workerExited = false;
  let abortRequested = false;
  let revoked = false;
  let resolveSpawn;
  const spawnReady = new Promise((resolve) => { resolveSpawn = resolve; });

  const requestAbort = () => {
    if (!worker || workerExited) return;
    signalWork(worker.pid, workerStart, opts.token, 'SIGTERM');
    later(
      () => signalWork(worker.pid, workerStart, opts.token, 'SIGKILL'),
      envMs('CAREER_OPS_LEASE_KILL_MS', 2000),
    );
  };

  process.on('message', (message) => {
    if (!spawnMsg && message.type === 'spawn') {
      spawnMsg = message;
      resolveSpawn(message);
    } else if (message.type === 'revoke') {
      revoked = true;
      abortRequested = true;
      writeRevoke(opts.revoke, message.reason || 'revoked');
      if (worker) requestAbort();
      else finish({ type: 'fatal', code: E_ORPHAN, message: 'revoked before workload launch' }, 70);
    }
  });
  process.on('disconnect', () => {
    if (!spawnMsg) resolveSpawn(null);
    else if (worker) later(() => requestAbort(), envMs('CAREER_OPS_LEASE_ORPHAN_MS', 30000));
  });

  const message = await spawnReady;
  if (!message) {
    try { clearAllClaims(opts); } catch {}
    process.exit(0);
  }
  if (!Array.isArray(message.argv) || message.argv.length === 0) {
    try { clearAllClaims(opts); } catch {}
    finish({ type: 'fatal', code: E_ORPHAN, message: 'invalid spawn command' }, 70);
    return;
  }
  const deadlineNs = message.deadlineNs ? BigInt(message.deadlineNs) : 0n;
  const checkAdmission = () => {
    if (revoked || fs.existsSync(opts.revoke)) {
      revoked = true;
      return 'revoked before workload launch';
    }
    if (deadlineNs && process.hrtime.bigint() > deadlineNs) return 'launch deadline exceeded';
    return null;
  };
  let denied = checkAdmission();
  const pause = envMs('CAREER_OPS_LEASE_PAUSE_AFTER_CHECK_MS', 0);
  if (!denied && pause) {
    if (process.env.CAREER_OPS_LEASE_PAUSE_MARKER) {
      try { fs.writeFileSync(process.env.CAREER_OPS_LEASE_PAUSE_MARKER, 'paused'); } catch {}
    }
    await sleep(pause);
    denied = checkAdmission(); // re-check after any pause, immediately before helper launch
  }
  if (denied) {
    // No user/network workload was started; leave the claim fenced.
    finish({ type: 'fatal', code: E_ORPHAN, message: denied }, 70);
    return;
  }

  try {
    atomicWriteClaim(opts.admission, {
      v: 1,
      invocation: opts.invocation,
      deadlineNs: String(deadlineNs),
      token: opts.token,
      createdAt: new Date().toISOString(),
    });
    worker = spawn(process.execPath, [
      SELF,
      '__launch',
      '--deadline', String(deadlineNs),
      '--admission', opts.admission,
      '--revoke', opts.revoke,
      '--status', opts.status,
      '--invocation', opts.invocation,
      '--',
      ...message.argv,
    ], {
      env: {
        ...(message.env || {}),
        [TOKEN_ENV]: opts.token,
        [FDS_ENV]: opts.fds.join(','),
        [FENCE_ENV]: String(opts.fenceFd),
        [LIVENESS_ENV]: String(opts.livenessFd),
      },
      stdio: fdStdio([...opts.fds, opts.fenceFd, opts.livenessFd], ['ignore', 'inherit', 'inherit']),
      detached: true,
    });
  } catch (error) {
    try { clearAllClaims(opts); } catch {}
    finish({ type: 'fatal', code: E_ORPHAN, message: error.message }, 70);
    return;
  }
  try { fs.closeSync(opts.fenceFd); } catch {}
  try { fs.closeSync(opts.livenessFd); } catch {}

  const exitPromise = new Promise((resolve) => {
    worker.once('exit', (code, signal) => resolve({ code, signal }));
    worker.once('error', (error) => resolve({ code: null, signal: null, error }));
  });
  workerStart = worker.pid ? procStat(worker.pid)?.start ?? null : null;

  if (!worker.pid) {
    await exitPromise;
    workerExited = true;
    try { clearAllClaims(opts); } catch {}
    finish({ type: 'fatal', code: E_ORPHAN, message: 'worker did not start' }, 70);
    return;
  }

  try {
    writeAllClaims(opts, { ...base, pgid: worker.pid, start: workerStart });
  } catch (error) {
    // The worker may already be running; leave the active claim as the fence.
    signalWork(worker.pid, workerStart, opts.token, 'SIGKILL');
    finish({ type: 'fatal', code: E_ORPHAN, message: `cannot record claim: ${error.message}` }, 70);
    return;
  }

  later(() => {
    requestAbort();
    later(() => {
      if (!workerExited) {
        // Cannot prove completion: leave the active claim in place.
        finish({ type: 'fatal', code: E_ORPHAN, message: 'group completion deadline exceeded' }, 70);
      }
    }, envMs('CAREER_OPS_LEASE_KILL_MS', 2000) + 100);
  }, envMs('CAREER_OPS_LEASE_MAX_MS', 6 * 3600 * 1000));

  sendSupervisor({ type: 'ready', pgid: worker.pid });
  if (abortRequested) requestAbort();

  const exit = await exitPromise;
  workerExited = true;
  cancelTimers();
  const drained = await drainWork(worker.pid, workerStart, opts.token, opts.fenceFile);
  if (!drained) {
    // Never clear or rewrite an unresolved claim.
    finish({ type: 'fatal', code: E_ORPHAN, message: 'group drain could not be proved' }, 70);
    return;
  }
  if (revoked) {
    finish({ type: 'fatal', code: E_ORPHAN, message: 'revoked before workload completion' }, 70);
    return;
  }
  if (fs.existsSync(opts.status)) {
    // The inert helper refused admission before starting user/network work.
    finish({ type: 'fatal', code: E_ORPHAN, message: 'workload admission refused' }, 70);
    return;
  }

  try {
    clearAllClaims(opts);
  } catch (error) {
    finish({ type: 'fatal', code: E_ORPHAN, message: `cannot clear claim: ${error.message}` }, 70);
    return;
  }
  cleanupInvocation(opts);
  finish({
    type: 'exit',
    code: exit.error ? null : exit.code,
    signal: exit.error ? null : exit.signal,
    pgid: worker.pid,
    drained: true,
  }, exit.error ? 1 : 0);
}
async function launchSupervisor(leases, argv, env, signal) {
  if (leases.length > LOCK_FDS.length) {
    throw new LeaseError(E_ORPHAN, 'too many active leases for one supervisor');
  }
  const token = randomBytes(16).toString('hex');
  const fence = await acquireFence(leases[0].realData);
  const invocation = randomBytes(8).toString('hex');
  const invocations = invocationPaths(leases[0].realData, invocation);
  const stdio = new Array(14).fill('ignore');
  stdio[0] = 'ignore';
  stdio[1] = 'pipe';
  stdio[2] = 'pipe';
  stdio[3] = 'ipc';
  stdio[FENCE_FD] = fence.fd;
  stdio[LIVENESS_FD] = 'pipe';
  const args = [SELF, '__supervise', '--token', token];
  leases.forEach((lease, index) => {
    stdio[LOCK_FDS[index]] = lease.fd;
    args.push('--lock', String(LOCK_FDS[index]), lease.file);
    args.push('--claim', claimPath(lease.realData, lease.kind));
  });
  args.push(
    '--fence-fd', String(FENCE_FD), '--fence-file', fence.file,
    '--invocation', invocation,
    '--admission', invocations.admission,
    '--revoke', invocations.revoke,
    '--status', invocations.status,
    '--liveness-fd', String(LIVENESS_FD),
  );

  const failRevoke = String(env?.CAREER_OPS_LEASE_FAIL_REVOKE) === '1';
  const startMs = envMs('CAREER_OPS_LEASE_START_DEADLINE_MS', 30000);
  const deadlineNs = (process.hrtime.bigint() + BigInt(startMs) * 1000000n).toString();
  const supervisor = spawn(process.execPath, args, {
    env: { ...process.env, ...env },
    stdio,
    detached: true,
  });
  const supervisorStart = supervisor.pid ? procStat(supervisor.pid)?.start ?? null : null;
  const liveness = supervisor.stdio[LIVENESS_FD];
  liveness?.on('error', () => {});
  let livenessClosed = false;
  const closeLiveness = () => {
    if (livenessClosed) return;
    livenessClosed = true;
    try { liveness?.end(); } catch {}
    try { liveness?.destroy(); } catch {}
  };

  let stdout = '';
  let stderr = '';
  let truncated = false;
  const collect = (key) => (chunk) => {
    if (stdout.length + stderr.length >= MAX_CAPTURE) {
      truncated = true;
      return;
    }
    if (key === 'stdout') stdout += chunk.toString().slice(0, MAX_CAPTURE);
    else stderr += chunk.toString().slice(0, MAX_CAPTURE);
  };
  supervisor.stdout.on('data', collect('stdout'));
  supervisor.stderr.on('data', collect('stderr'));

  let result = null;
  let fatal = null;
  let ready = false;
  let fenceClosed = false;
  let fenceRetained = false;
  let settled = false;
  let startupTimer = null;
  let completionTimer = null;

  const closeFence = () => {
    if (fenceClosed) return;
    fenceClosed = true;
    try { fs.closeSync(fence.fd); } catch {}
  };

  return new Promise((resolve, reject) => {
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(startupTimer);
      clearTimeout(completionTimer);
      signal?.removeEventListener?.('abort', abort);
      closeLiveness();
      if (!fenceRetained) closeFence();
      fn(value);
    };
    const revokeStartup = () => {
      if (settled || ready) return;
      closeLiveness();
      writeRevoke(invocations.revoke, 'startup deadline exceeded', failRevoke);
      try { supervisor.send({ type: 'revoke', reason: 'startup deadline exceeded' }); } catch {}
      if (Number.isInteger(supervisorStart) && pidAlive(supervisor.pid, supervisorStart)) {
        try { supervisor.kill('SIGKILL'); } catch {}
        try { process.kill(supervisor.pid, 'SIGKILL'); } catch {}
      }
      // Keep this process's fence descriptor: unresolved and fail closed.
      fenceRetained = true;
      try { supervisor.channel?.close?.(); } catch {}
      try { supervisor.channel?.unref?.(); } catch {}
      try { supervisor.disconnect?.(); } catch {}
      try { supervisor.unref?.(); } catch {}
      try { supervisor.stdout?.unref?.(); } catch {}
      try { supervisor.stderr?.unref?.(); } catch {}
      try { supervisor.stdout?.destroy(); } catch {}
      try { supervisor.stderr?.destroy(); } catch {}
      finish(reject, new LeaseError(E_ORPHAN, 'supervisor launch deadline exceeded', {
        v: 1, state: 'orphan', pid: process.pid, supervisor: supervisor.pid, fence: fence.file,
      }));
    };

    const abort = () => {
      closeLiveness();
      writeRevoke(invocations.revoke, 'aborted by coordinator', failRevoke);
      try { supervisor.send({ type: 'revoke', reason: 'aborted by coordinator' }); } catch {}
    };
    if (signal) {
      if (signal.aborted) abort();
      else signal.addEventListener('abort', abort, { once: true });
    }

    supervisor.on('message', (message) => {
      if (settled) return;
      if (message.type === 'ready') {
        ready = true;
        clearTimeout(startupTimer);
        closeFence();
        const budget =
          envMs('CAREER_OPS_LEASE_MAX_MS', 6 * 3600 * 1000) +
          envMs('CAREER_OPS_LEASE_DRAIN_MS', 4000) +
          2 * envMs('CAREER_OPS_LEASE_KILL_MS', 2000) +
          10000;
        completionTimer = setTimeout(() => {
          finish(reject, new LeaseError(E_ORPHAN, 'supervisor completion deadline exceeded', {
            v: 1, state: 'orphan', pid: process.pid, supervisor: supervisor.pid,
          }));
        }, envMs('CAREER_OPS_LEASE_COMPLETION_MS', budget));
      } else if (message.type === 'exit') {
        result = message;
      } else if (message.type === 'fatal') {
        fatal = message;
      }
    });

    supervisor.once('error', (error) => finish(reject, error));
    supervisor.once('exit', async (code, exitSignal) => {
      if (fatal) {
        finish(reject, new LeaseError(E_ORPHAN, fatal.message || 'supervisor fence', {
          v: 1, state: 'orphan', pid: process.pid, supervisor: supervisor.pid,
        }));
        return;
      }
      if (!result) {
        finish(reject, new LeaseError(E_ORPHAN, `supervisor exited without proof (${code ?? exitSignal})`, {
          v: 1, state: 'orphan', pid: process.pid, supervisor: supervisor.pid,
        }));
        return;
      }
      if (!(await fenceIsFree(fence.file))) {
        finish(reject, new LeaseError(E_ORPHAN, 'runGroup fence is still held after supervisor exit', {
          v: 1, state: 'orphan', pid: process.pid, supervisor: supervisor.pid, fence: fence.file,
        }));
        return;
      }
      finish(resolve, { ...result, stdout, stderr, truncated });
    });

    startupTimer = setTimeout(revokeStartup, startMs);
    try {
      supervisor.send({ type: 'spawn', argv, env, deadlineNs });
    } catch {
      revokeStartup();
    }
  });
}

/**
 * Run one command as a supervised process group under the current ALS scope.
 * Supervisor startup is serialized per scope so exactly one durable claim is
 * written at a time. Resolves only after the supervisor proves the token group
 * drained; it never depends on stdio pipe closure.
 */
export async function runGroup(argv, env = process.env, signal) {
  if (!Array.isArray(argv) || argv.length === 0 || argv.some((part) => typeof part !== 'string')) {
    throw new LeaseError(E_ORPHAN, 'runGroup requires a non-empty argv array');
  }
  const scope = STORE.getStore();
  if (!scope || !Array.isArray(scope.leases) || scope.leases.length === 0) {
    throw new LeaseError(E_ORPHAN, 'runGroup called outside a lease scope');
  }
  if (scope.leases.some((lease) => lease.released)) {
    throw new LeaseError(E_ORPHAN, 'runGroup used after its lease scope was released');
  }
  if (signal?.aborted) {
    throw new LeaseError(E_ORPHAN, 'runGroup aborted before launch', { v: 1, state: 'orphan' });
  }

  const state = scope.state;
  if (state.failed) {
    throw new LeaseError(E_ORPHAN, 'lease scope already failed; queued work is not re-admitted', {
      v: 1, state: 'orphan', cause: state.failed.message,
    });
  }
  const run = (async () => {
    await state.tail.catch(() => {});
    if (state.failed) {
      throw new LeaseError(E_ORPHAN, 'lease scope already failed; queued work is not re-admitted', {
        v: 1, state: 'orphan', cause: state.failed.message,
      });
    }
    if (signal?.aborted) {
      throw new LeaseError(E_ORPHAN, 'runGroup aborted before launch', { v: 1, state: 'orphan' });
    }
    if (scope.leases.some((lease) => lease.released)) {
      throw new LeaseError(E_ORPHAN, 'runGroup used after its lease scope was released');
    }
    return launchSupervisor(scope.leases, argv, env, signal);
  })();
  state.tail = run.catch((error) => { state.failed = error; });
  for (const lease of scope.leases) lease.pending.add(run);
  try {
    return await run;
  } catch (error) {
    state.failed = error;
    throw error;
  } finally {
    for (const lease of scope.leases) lease.pending.delete(run);
  }
}

/**
 * Hold a real lock and run `fn` in an AsyncLocalStorage scope. Duplicate kinds,
 * curated-before-ATS, and released scopes fail closed. Pending groups started
 * by fn are awaited before the coordinator's descriptor is closed.
 */
export async function withLease(realData, kind, fn, options = {}) {
  assertKind(kind);
  if (typeof fn !== 'function') throw new LeaseError(E_ORPHAN, 'withLease requires a function');
  const parent = STORE.getStore();
  const leases = parent?.leases || [];
  if (leases.some((lease) => lease.kind === kind)) {
    throw new LeaseError(
      busyCode(kind),
      `${kind} lease already active in this scope`,
      receipt(kind, leasePath(realData, kind, options), 'busy'),
    );
  }
  if (kind === 'curated' && !leases.some((lease) => lease.kind === 'ats')) {
    throw new LeaseError(E_ORPHAN, 'curated lease requires an active ATS lease');
  }
  if (kind === 'ats' && leases.some((lease) => lease.kind === 'curated')) {
    throw new LeaseError(E_ORPHAN, 'lease order must be ATS then curated');
  }

  const lease = await acquire(realData, kind, options);
  const state = parent?.state || { tail: Promise.resolve() };
  const scope = { leases: [...leases, lease], state };
  let result;
  let failure = null;
  try {
    result = await STORE.run(scope, () => fn(lease));
  } catch (error) {
    failure = error;
  }

  const settled = await Promise.allSettled([...lease.pending]);
  let pendingFailure = null;
  for (const item of settled) {
    if (item.status === 'rejected' && !pendingFailure) pendingFailure = item.reason;
  }
  lease.released = true;
  try { fs.closeSync(lease.fd); } catch {}
  if (!failure && pendingFailure) failure = pendingFailure;
  if (failure) throw failure;
  return result;
}

function usage(message) {
  const error = new LeaseError(E_ORPHAN, message);
  error.usage = true;
  return error;
}

function parseOptions(argv) {
  const opts = { kind: null, data: null, curatedLock: null, legacyRoots: [], child: [] };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--') {
      opts.child = argv.slice(i + 1);
      break;
    }
    if (arg === '--kind') opts.kind = argv[++i];
    else if (arg === '--data') opts.data = argv[++i];
    else if (arg === '--curated-lock') opts.curatedLock = argv[++i];
    else if (arg === '--legacy-root') opts.legacyRoots.push(argv[++i]);
    else throw usage(`unknown option: ${arg}`);
  }
  if (!opts.data) throw usage('--data is required');
  return opts;
}

function strictExists(file) {
  try {
    fs.lstatSync(file);
    return true;
  } catch (error) {
    if (error.code === 'ENOENT') return false;
    throw new LeaseError(E_ORPHAN, `cannot validate storage ${file}: ${error.message}`);
  }
}

function prepareLiveness(fd) {
  const socket = new net.Socket({ fd, readable: true, writable: false, pauseOnCreate: true });
  socket.pause();
  return socket;
}

function readLiveness(fd) {
  const byte = Buffer.alloc(1);
  try {
    const n = fs.readSync(fd, byte, 0, 1, null);
    if (n === 0) return { ok: false, reason: 'liveness EOF' };
    return { ok: false, reason: 'unexpected liveness bytes' };
  } catch (error) {
    if (error.code === 'EAGAIN' || error.code === 'EWOULDBLOCK') return { ok: true };
    return { ok: false, reason: `liveness read failed: ${error.code || error.message}` };
  }
}

async function launchHelper(opts) {
  const livenessFd = Number(process.env[LIVENESS_ENV]);
  let liveness = null;
  const fail = (reason) => {
    try { liveness?.destroy(); } catch {}
    try {
      atomicWriteClaim(opts.status, {
        v: 1,
        code: E_ORPHAN,
        reason,
        at: new Date().toISOString(),
      });
    } catch {}
    process.exit(70);
  };
  if (!Number.isInteger(livenessFd) || livenessFd < 3) fail('invalid liveness fd');
  try {
    liveness = prepareLiveness(livenessFd);
  } catch (error) {
    fail(`liveness fd unusable: ${error.message}`);
  }
  const checkLiveness = () => {
    const result = readLiveness(livenessFd);
    if (!result.ok) fail(result.reason);
  };

  // Revocation storage is validated first; a storage error never permits work.
  let revoked;
  try {
    revoked = strictExists(opts.revoke);
  } catch (error) {
    fail(error.message);
  }
  if (revoked) fail('revoked before workload launch');
  checkLiveness();

  let admission;
  try {
    admission = readClaimFile(opts.admission);
  } catch (error) {
    fail(`admission unreadable: ${error.message}`);
  }
  if (
    !admission || admission.v !== 1 || admission.invocation !== opts.invocation ||
    String(admission.deadlineNs) !== String(opts.deadline)
  ) {
    fail('admission missing or mismatched');
  }

  const pause = envMs('CAREER_OPS_LEASE_HELPER_PAUSE_MS', 0);
  if (pause) {
    if (process.env.CAREER_OPS_LEASE_HELPER_PAUSE_MARKER) {
      try { fs.writeFileSync(process.env.CAREER_OPS_LEASE_HELPER_PAUSE_MARKER, 'paused'); } catch {}
    }
    await sleep(pause);
  }

  try {
    revoked = strictExists(opts.revoke);
  } catch (error) {
    fail(error.message);
  }
  if (revoked) fail('revoked before workload launch');
  checkLiveness();

  // Monotonic expiry is the LAST admission check.
  if (!opts.deadline || !/^\d+$/.test(opts.deadline)) fail('invalid launch deadline');
  if (process.hrtime.bigint() > BigInt(opts.deadline)) fail('launch deadline exceeded');
  try { liveness?.destroy(); } catch {}

  // Linearization point: all admission checks passed; the managed child starts.
  let child;
  try {
    child = spawn(opts.argv[0], opts.argv.slice(1), {
      env: process.env,
      stdio: forwardLeaseFds(['ignore', 'inherit', 'inherit'], process.env),
      detached: false,
    });
  } catch (error) {
    fail(`workload spawn failed: ${error.message}`);
  }
  const exit = await new Promise((resolve) => {
    child.once('exit', (code, signal) => resolve({ code, signal }));
    child.once('error', (error) => resolve({ error }));
  });
  if (exit.error) fail(`workload failed to start: ${exit.error.message}`);
  process.exit(exit.code ?? 1);
}

function parseSupervise(argv) {
  const opts = {
    token: null, fds: [], files: [], claims: [], fenceFd: null, fenceFile: null,
    invocation: null, admission: null, revoke: null, status: null, livenessFd: null,
  };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--token') opts.token = argv[++i];
    else if (argv[i] === '--lock') {
      opts.fds.push(Number(argv[++i]));
      opts.files.push(argv[++i]);
    } else if (argv[i] === '--claim') {
      opts.claims.push(argv[++i]);
    } else if (argv[i] === '--fence-fd') {
      opts.fenceFd = Number(argv[++i]);
    } else if (argv[i] === '--fence-file') {
      opts.fenceFile = argv[++i];
    } else if (argv[i] === '--invocation') {
      opts.invocation = argv[++i];
    } else if (argv[i] === '--admission') {
      opts.admission = argv[++i];
    } else if (argv[i] === '--revoke') {
      opts.revoke = argv[++i];
    } else if (argv[i] === '--status') {
      opts.status = argv[++i];
    } else if (argv[i] === '--liveness-fd') {
      opts.livenessFd = Number(argv[++i]);
    } else {
      throw usage(`unknown supervisor option: ${argv[i]}`);
    }
  }
  if (
    !opts.token || opts.fds.length === 0 || !Number.isInteger(opts.fenceFd) || !opts.fenceFile ||
    !opts.invocation || !opts.admission || !opts.revoke || !opts.status ||
    !Number.isInteger(opts.livenessFd) ||
    opts.fds.length !== opts.files.length || opts.fds.length !== opts.claims.length
  ) {
    throw usage('invalid supervisor arguments');
  }
  return opts;
}

function parseLaunch(argv) {
  const opts = { deadline: null, admission: null, revoke: null, status: null, invocation: null, argv: [] };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--') {
      opts.argv = argv.slice(i + 1);
      break;
    }
    if (argv[i] === '--deadline') opts.deadline = argv[++i];
    else if (argv[i] === '--admission') opts.admission = argv[++i];
    else if (argv[i] === '--revoke') opts.revoke = argv[++i];
    else if (argv[i] === '--status') opts.status = argv[++i];
    else if (argv[i] === '--invocation') opts.invocation = argv[++i];
    else throw usage(`unknown launch option: ${argv[i]}`);
  }
  if (
    !opts.deadline || !opts.admission || !opts.revoke || !opts.status ||
    !opts.invocation || opts.argv.length === 0
  ) {
    throw usage('invalid launch arguments');
  }
  return opts;
}

async function main(argv) {
  const [command, ...rest] = argv;
  if (command === '__supervise') {
    await supervise(parseSupervise(rest));
    return 0;
  }
  if (command === '__launch') {
    await launchHelper(parseLaunch(rest));
    return 0;
  }
  if (command === 'status') {
    const opts = parseOptions(rest);
    const options = { curatedLock: opts.curatedLock };
    const state = opts.kind
      ? await inspectLease(opts.data, opts.kind, options)
      : await inspectLeases(opts.data, options);
    process.stdout.write(`${JSON.stringify(state)}\n`);
    return 0;
  }
  if (command === 'run') {
    const opts = parseOptions(rest);
    opts.kind = opts.kind || 'ats';
    if (opts.child.length === 0) throw usage('run requires a command after --');
    const controller = new AbortController();
    for (const sig of ['SIGINT', 'SIGTERM']) process.once(sig, () => controller.abort());
    const result = await withLease(opts.data, opts.kind, () =>
      runGroup(opts.child, process.env, controller.signal), {
      curatedLock: opts.curatedLock,
      legacyRoots: opts.legacyRoots,
    });
    if (result.signal === 'SIGINT') return 130;
    if (result.signal === 'SIGTERM') return 143;
    return result.code ?? 1;
  }
  throw usage('usage: lease.mjs status|run|__supervise');
}

const invoked = process.argv[1] ? (() => {
  try { return fs.realpathSync(process.argv[1]); } catch { return null; }
})() : null;
if (invoked && invoked === SELF) {
  main(process.argv.slice(2))
    .then((code) => { process.exitCode = code; })
    .catch((error) => {
      if (error?.receipt) process.stderr.write(`${JSON.stringify(error.receipt)}\n`);
      process.stderr.write(`${error?.code ? `${error.code}: ` : ''}${error?.message || error}\n`);
      if (error?.usage || !error?.code) process.exitCode = 2;
      else if (error.code === E_BUSY_ATS || error.code === E_BUSY_CURATED) process.exitCode = 75;
      else process.exitCode = 70;
    });
}
