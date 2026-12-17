/**
 * store.mjs — immutable, content-validated artifact store (Linux).
 *
 * THREAT MODEL: the canonical filesystem root is the trusted anchor. Every
 * component of `root` is created/opened relative to the previous dirfd with
 * O_NOFOLLOW, so a swapped or symlinked root/namespace cannot redirect setup.
 * Store-managed access then uses /proc/self/fd/<fd>/<name> with O_NOFOLLOW.
 * Missing root/namespace directories are created and every created directory
 * and parent fsynced; successful puts fsync the full parent chain to the anchor.
 *
 * LAYOUT: <root>/<namespace>/<key>.json and <runDir>/events/<eventId>.json.
 * Each is compact canonical JSON plus one final LF:
 *   {"digest":"<sha256>","key":"<key>","v":1,"value":<value>}
 * digest covers value. get() checks strict UTF-8, final LF, exact canonical
 * bytes (ordering, whitespace, duplicate keys) and the digest.
 *
 * digest(value): lowercase SHA-256 over compact JSON with keys recursively
 * sorted by UTF-8 bytes; array order retained. Values are null, booleans,
 * finite numbers, well-formed strings, arrays and plain objects. Ill-formed
 * Unicode, undefined, functions, symbols, bigints, non-finite numbers, cycles
 * and class instances raise E_SCHEMA.
 *
 * put -> {key,digest,path,created}; get -> value or null; event -> put result.
 * Identical retry fsyncs the directory and returns created:false. Error codes:
 * E_PATH, E_SCHEMA, E_CORRUPT, E_COLLISION, E_FS. Ordinary FS failures are
 * E_FS; only malformed artifact bytes are E_CORRUPT.
 */

import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { TextDecoder } from 'node:util';

const V = 1;
const SEGMENT = /^[A-Za-z0-9_][A-Za-z0-9._-]*$/;
const O = fs.constants;
const DIR_FLAGS = O.O_RDONLY | O.O_DIRECTORY | O.O_NOFOLLOW;
const FILE_FLAGS = O.O_RDONLY | O.O_NOFOLLOW | (O.O_NONBLOCK || 0);
const CREATE_FLAGS = O.O_WRONLY | O.O_CREAT | O.O_EXCL | O.O_NOFOLLOW;
const DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

class StoreError extends Error {
  constructor(code, message, cause) {
    super(message);
    this.name = 'StoreError';
    this.code = code;
    if (cause !== undefined) this.cause = cause;
  }
}

function wellFormed(text) {
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c >= 0xdc00 && c <= 0xdfff) return false;
    if (c >= 0xd800 && c <= 0xdbff) {
      const d = text.charCodeAt(i + 1);
      if (!(d >= 0xdc00 && d <= 0xdfff)) return false;
      i++;
    }
  }
  return true;
}

function canonical(value, stack = new Set()) {
  if (value === null) return 'null';
  const type = typeof value;
  if (type === 'string') {
    if (!wellFormed(value)) throw new StoreError('E_SCHEMA', 'ill-formed Unicode string');
    return JSON.stringify(value);
  }
  if (type === 'boolean') return value ? 'true' : 'false';
  if (type === 'number') {
    if (!Number.isFinite(value)) throw new StoreError('E_SCHEMA', 'non-finite number');
    return JSON.stringify(value);
  }
  if (type !== 'object') throw new StoreError('E_SCHEMA', `${type} is not JSON`);
  if (stack.has(value)) throw new StoreError('E_SCHEMA', 'cyclic value');
  stack.add(value);
  try {
    if (Array.isArray(value)) {
      const out = [];
      for (let i = 0; i < value.length; i++) {
        if (!(i in value)) throw new StoreError('E_SCHEMA', 'sparse array');
        out.push(canonical(value[i], stack));
      }
      return `[${out.join(',')}]`;
    }
    if (Object.getPrototypeOf(value) !== Object.prototype && Object.getPrototypeOf(value) !== null) {
      throw new StoreError('E_SCHEMA', 'only plain objects are JSON');
    }
    const keys = Object.keys(value);
    for (const key of keys) {
      if (!wellFormed(key)) throw new StoreError('E_SCHEMA', 'ill-formed Unicode key');
    }
    keys.sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    return `{${keys.map((key) => `${JSON.stringify(key)}:${canonical(value[key], stack)}`).join(',')}}`;
  } finally {
    stack.delete(value);
  }
}

function hashText(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

export function digest(value) {
  return hashText(canonical(value));
}

function segment(value, label) {
  if (typeof value !== 'string' || !SEGMENT.test(value)) {
    throw new StoreError('E_PATH', `${label} is not a safe path segment`);
  }
  return value;
}

const fdPath = (fd, name) => `/proc/self/fd/${fd}/${name}`;

function close(fd) {
  if (fd === undefined || fd === null) return;
  try { fs.closeSync(fd); } catch { /* best effort */ }
}

function closeAll(fds) {
  for (const fd of fds) close(fd);
}

function fsFail(operation, error) {
  if (error instanceof StoreError) return error;
  const code = error && typeof error.code === 'string' ? error.code : 'UNKNOWN';
  return new StoreError(code === 'ELOOP' || code === 'ENOTDIR' ? 'E_PATH' : 'E_FS',
    `${operation} failed (${code})`, error);
}

function fsyncFd(fd) {
  try { fs.fsyncSync(fd); } catch (error) { throw fsFail('fsync', error); }
}

// Open/create `abs` from the canonical filesystem-root anchor. Each component
// is opened with O_NOFOLLOW relative to the previous dirfd, so a swapped root
// cannot redirect setup. With create=false nothing is created or fsynced:
// true absence returns null, while a symlink or other error is rejected.
// Returned fds let a successful put fsync every parent entry, including dirs
// another writer created but did not sync before dying.
function openRootChain(abs, create) {
  const anchorInput = path.parse(abs).root;
  let anchor;
  try {
    anchor = fs.realpathSync(anchorInput);
  } catch (error) {
    throw fsFail('resolve root anchor', error);
  }
  const relative = path.relative(anchorInput, abs);
  const parts = relative === '' ? [] : relative.split(path.sep);
  const fds = [];
  try {
    let parentFd;
    try {
      parentFd = fs.openSync(anchor, DIR_FLAGS);
    } catch (error) {
      throw fsFail('open root anchor', error);
    }
    fds.push(parentFd);

    for (const part of parts) {
      const target = fdPath(parentFd, part);
      let created = false;
      if (create) {
        let exists = true;
        try {
          fs.lstatSync(target);
        } catch (error) {
          if (!error || error.code !== 'ENOENT') throw fsFail('inspect root component', error);
          exists = false;
        }
        if (!exists) {
          try {
            fs.mkdirSync(target, { mode: 0o755 });
          } catch (error) {
            if (!error || error.code !== 'EEXIST') throw fsFail('create root', error);
          }
          created = true;
        }
      }
      let next;
      try {
        next = fs.openSync(target, DIR_FLAGS);
      } catch (error) {
        if (!create && error && error.code === 'ENOENT') {
          closeAll(fds);
          return null;
        }
        throw fsFail('open root component', error);
      }
      fds.push(next);
      if (created) {
        fsyncFd(next);
        fsyncFd(parentFd);
      }
      parentFd = next;
    }
    return { rootFd: parentFd, fds };
  } catch (error) {
    closeAll(fds);
    throw error;
  }
}


function openNamespace(rootFd, namespace, create) {
  const target = fdPath(rootFd, namespace);
  let created = false;
  for (;;) {
    try {
      const fd = fs.openSync(target, DIR_FLAGS);
      if (created) {
        fsyncFd(fd);
        fsyncFd(rootFd);
      }
      return fd;
    } catch (error) {
      if (!error || error.code !== 'ENOENT') throw fsFail('open namespace', error);
      if (!create) return null;
      if (created) throw new StoreError('E_FS', 'namespace disappeared during create');
      try {
        fs.mkdirSync(target, { mode: 0o755 });
      } catch (mkdirError) {
        if (!mkdirError || mkdirError.code !== 'EEXIST') throw fsFail('create namespace', mkdirError);
      }
      created = true;
    }
  }
}

function withDirs(root, namespace, create, fn) {
  if (typeof root !== 'string' || root.length === 0) {
    throw new StoreError('E_PATH', 'root must be a non-empty path');
  }
  const abs = path.resolve(root);
  const chain = openRootChain(abs, create);
  if (chain === null) return null;
  const rootFd = chain.rootFd;
  let namespaceFd = null;
  try {
    namespaceFd = openNamespace(rootFd, namespace, create);
    if (namespaceFd === null) return null;
    const result = fn(namespaceFd, abs);
    if (create) {
      // Success fsyncs the namespace and every parent entry to the anchor,
      // even when another publisher created those dirs and stopped.
      fsyncFd(namespaceFd);
      for (let i = chain.fds.length - 1; i >= 0; i--) fsyncFd(chain.fds[i]);
    }
    return result;
  } finally {
    close(namespaceFd);
    closeAll(chain.fds);
  }
}

function decodeArtifact(buf, key) {
  let text;
  try {
    text = DECODER.decode(buf);
  } catch (error) {
    throw new StoreError('E_CORRUPT', 'artifact is not valid UTF-8', error);
  }
  if (!text.endsWith('\n')) throw new StoreError('E_CORRUPT', 'artifact is missing final newline');
  const body = text.slice(0, -1);

  let envelope;
  try {
    envelope = JSON.parse(body);
  } catch (error) {
    throw new StoreError('E_CORRUPT', 'artifact is not valid JSON', error);
  }
  const fields = ['digest', 'key', 'v', 'value'];
  if (envelope === null || typeof envelope !== 'object' || Array.isArray(envelope)
      || Object.keys(envelope).length !== fields.length
      || !fields.every((field) => Object.hasOwn(envelope, field))
      || envelope.v !== V || envelope.key !== key || typeof envelope.digest !== 'string') {
    throw new StoreError('E_CORRUPT', 'artifact envelope is malformed');
  }
  let encoded;
  try {
    encoded = canonical(envelope);
  } catch (error) {
    throw new StoreError('E_CORRUPT', 'artifact envelope is not canonical JSON', error);
  }
  if (encoded !== body) {
    throw new StoreError('E_CORRUPT',
      'artifact bytes are not canonical (ordering, whitespace, newline, or duplicate keys)');
  }
  const actual = digest(envelope.value);
  if (actual !== envelope.digest) {
    throw new StoreError('E_CORRUPT', 'artifact content digest does not match envelope');
  }
  return { digest: actual, value: envelope.value };
}

function readArtifact(namespaceFd, key) {
  let fd;
  try {
    fd = fs.openSync(fdPath(namespaceFd, `${key}.json`), FILE_FLAGS);
  } catch (error) {
    if (error && error.code === 'ENOENT') return null;
    throw fsFail('open artifact', error);
  }
  try {
    if (!fs.fstatSync(fd).isFile()) {
      throw new StoreError('E_CORRUPT', 'artifact is not a regular file');
    }
    return decodeArtifact(fs.readFileSync(fd), key);
  } catch (error) {
    throw fsFail('read artifact', error);
  } finally {
    close(fd);
  }
}

function writeTemp(namespaceFd, text) {
  const name = `.tmp-${process.pid}-${randomBytes(12).toString('hex')}`;
  const target = fdPath(namespaceFd, name);
  let fd;
  try {
    fd = fs.openSync(target, CREATE_FLAGS, 0o644);
    fs.writeFileSync(fd, text, 'utf8');
    fsyncFd(fd);
    fs.closeSync(fd);
    fd = null;
    return name;
  } catch (error) {
    close(fd);
    try { fs.unlinkSync(target); } catch { /* best effort */ }
    throw fsFail('write temporary artifact', error);
  }
}

function linkTemp(namespaceFd, tempName, key) {
  try {
    fs.linkSync(fdPath(namespaceFd, tempName), fdPath(namespaceFd, `${key}.json`));
    return true;
  } catch (error) {
    if (error && error.code === 'EEXIST') return false;
    throw fsFail('publish artifact', error);
  }
}

export function put(root, namespace, key, value) {
  const ns = segment(namespace, 'namespace');
  const name = segment(key, 'key');
  // Encode once: the digest and embedded payload must describe one read.
  const valueText = canonical(value);
  const contentDigest = hashText(valueText);
  const text = `{"digest":${JSON.stringify(contentDigest)},"key":${JSON.stringify(name)},`
    + `"v":${V},"value":${valueText}}\n`;

  return withDirs(root, ns, true, (namespaceFd, rootAbs) => {
    const result = (created) => ({
      key: name,
      digest: contentDigest,
      path: path.join(rootAbs, ns, `${name}.json`),
      created,
    });
    const duplicate = (found) => {
      if (found.digest !== contentDigest) {
        throw new StoreError('E_COLLISION', `artifact ${ns}/${name} already has a different digest`);
      }
      return result(false);
    };
    const existing = readArtifact(namespaceFd, name);
    if (existing) return duplicate(existing);
    const temp = writeTemp(namespaceFd, text);
    try {
      if (!linkTemp(namespaceFd, temp, name)) {
        const raced = readArtifact(namespaceFd, name);
        if (!raced) throw new StoreError('E_COLLISION', `artifact ${ns}/${name} vanished during publish`);
        return duplicate(raced);
      }
      return result(true);
    } finally {
      try { fs.unlinkSync(fdPath(namespaceFd, temp)); } catch { /* best effort */ }
    }
  });
}

export function get(root, namespace, key) {
  const ns = segment(namespace, 'namespace');
  const name = segment(key, 'key');
  return withDirs(root, ns, false, (namespaceFd) => {
    const found = readArtifact(namespaceFd, name);
    return found === null ? null : found.value;
  });
}

export function event(runDir, eventId, value) {
  return put(runDir, 'events', eventId, value);
}
