'use strict';

/*
 * Shared core for the GSB hot-bucket migration system.
 * Zero external dependencies — Node built-ins only.
 *
 * Invariants implemented here:
 *  - Every effective change is an immutable event carrying a globally unique,
 *    monotonic integer `version` (allocated by the old-DB sequence authority).
 *  - Block live-reference counts are maintained PER BUCKET (a digest may be
 *    shared by several buckets and by several objects inside one bucket).
 *  - Materialized state is always derivable by replaying the bucket's events
 *    in ascending version order.
 */

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

// ---------------------------------------------------------------------------
// Misc
// ---------------------------------------------------------------------------

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function nowIso() {
  return new Date().toISOString();
}

function rid(prefix = 'req') {
  return `${prefix}_${Date.now().toString(36)}_${crypto.randomBytes(8).toString('hex')}`;
}

function fnv1a32(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i += 1) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

function shardForBucket(bucket, shardCount) {
  return fnv1a32(String(bucket)) % shardCount;
}

function stableJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableJson(value[k])}`).join(',')}}`;
}

function sha256Hex(text) {
  return crypto.createHash('sha256').update(text).digest('hex');
}

function stateFingerprint(state) {
  return sha256Hex(stableJson({ objects: state.objects, refs: state.refs, sizes: state.sizes }));
}

// ---------------------------------------------------------------------------
// Durable append-only JSONL log
// ---------------------------------------------------------------------------

/**
 * Append-only record log. Every committed mutation is one JSON line.
 * Replaying the lines reconstructs the in-memory state. Appends are
 * serialized through a promise chain so concurrent handlers never interleave
 * writes and each append is fsync-flushed before the operation is acknowledged.
 */
class DurableLog {
  constructor(file) {
    this.file = file;
    this.lines = [];
    this._chain = Promise.resolve();
    fs.mkdirSync(path.dirname(file), { recursive: true });
    if (fs.existsSync(file)) {
      const text = fs.readFileSync(file, 'utf8');
      for (const line of text.split('\n')) {
        const t = line.trim();
        if (!t) continue;
        try {
          this.lines.push(JSON.parse(t));
        } catch (err) {
          throw new Error(`Corrupt log ${file}: ${err.message}`);
        }
      }
    }
    // Open append handle for durable writes.
    this._fd = fs.openSync(file, 'a');
  }

  append(record) {
    return this.appendBatch([record]).then((recs) => recs[0]);
  }

  /**
   * Append many records as a single framed write + one fsync. Bulk migration
   * ingest uses this so a 25k-event backfill does not pay 25k fsyncs. Records
   * become visible in `lines` only after the flush is durable.
   */
  appendBatch(records) {
    if (!records || records.length === 0) return Promise.resolve([]);
    const line = records.map((r) => JSON.stringify(r)).join('\n') + '\n';
    const buf = Buffer.from(line, 'utf8');
    const job = this._chain.then(
      () =>
        new Promise((resolve, reject) => {
          fs.write(this._fd, buf, 0, buf.length, null, (err) => {
            if (err) return reject(err);
            fs.fsync(this._fd, (ferr) => {
              if (ferr) return reject(ferr);
              for (const r of records) this.lines.push(r);
              resolve(records);
            });
          });
        })
    );
    // Keep the chain alive even if a batch fails.
    this._chain = job.catch(() => {});
    return job;
  }

  records() {
    return this.lines;
  }

  close() {
    try {
      fs.closeSync(this._fd);
    } catch {
      /* ignore */
    }
  }
}

// ---------------------------------------------------------------------------
// Bucket state machine
// ---------------------------------------------------------------------------

/**
 * Bucket materialized state:
 *   objects: path -> { path, digest, bytes, version }  (current live object)
 *   refs:    digest -> live object count in THIS bucket
 *   sizes:   digest -> block byte size reported by writes (content-addressed)
 *   events:  [ effective events ] sorted by version (also kept in the log)
 *   idem:    request_id -> { status:'applied'|'rejected', version, error, at }
 *
 * The same reducer is used by the live write path and by reconciliation
 * replay, so "state == version-ordered replay" is a structural guarantee.
 */
function createBucketState() {
  return {
    objects: {},
    refs: {},
    // digest -> block byte size. An entry exists ONLY while the digest has at
    // least one live reference in this bucket: releasing the last reference
    // recycles the block and drops the size, so a later rewrite may report a
    // new byte length for the same digest.
    sizes: {},
    events: [],
    idem: {},
    // Fast duplicate-version index maintained by applyEvent (not serialized;
    // state is always rebuilt by replaying the durable log).
    versionIndex: new Set(),
  };
}

function normalizeBytes(bytes) {
  const n = Number(bytes);
  if (!Number.isFinite(n) || n < 0 || !Number.isInteger(n)) throw new Error('BAD_BYTES');
  return n;
}

/**
 * Write-path guard for content-addressed blocks inside ONE bucket.
 *
 * A digest that is currently in use (refcount > 0) must always report the same
 * block byte length: a conflicting length is rejected with 409 BEFORE a
 * version is allocated or a queue notification is published. Once the last
 * reference is released the block is recycled (its size forgotten), and a
 * later rewrite of the same digest is measured with the new value.
 */
function checkBlockBytes(state, digest, bytes) {
  const n = normalizeBytes(bytes);
  const inUse = (state.refs[digest] || 0) > 0;
  const known = state.sizes[digest];
  if (inUse && known !== undefined && Number(known) !== n) {
    const err = httpError(409, 'BLOCK_BYTES_CONFLICT',
      `block digest ${digest} is in use with ${known} bytes; cannot rewrite it with ${n} bytes ` +
      '(wait until all references are released or use the same byte length)');
    err.details = { digest, expected_bytes: known, actual_bytes: n, refs: state.refs[digest] || 0 };
    throw err;
  }
  return n;
}

function blockSizeOf(state, digest, bytes) {
  if (bytes === undefined || bytes === null) return state.sizes[digest] || 0;
  const n = normalizeBytes(bytes);
  if (state.sizes[digest] !== undefined && state.sizes[digest] !== n) {
    // Replay of a committed history must never hit this: the live write path
    // rejects conflicting in-use lengths before allocating a version.
    throw httpError(409, 'BLOCK_BYTES_CONFLICT',
      `replay byte split for digest ${digest}: stored ${state.sizes[digest]} vs event ${n}`);
  }
  state.sizes[digest] = n;
  return n;
}

/** Release one same-bucket reference; recycle the block size at zero. */
function releaseBlockRef(state, digest) {
  const next = Math.max(0, (state.refs[digest] || 0) - 1);
  if (next === 0) {
    delete state.refs[digest];
    delete state.sizes[digest];
  } else {
    state.refs[digest] = next;
  }
}

/**
 * Apply one effective event to materialized state.
 * Event: { version, bucket, request_id, op:'put'|'delete', path, digest, bytes }
 *
 * Events are fed in ascending version order on every path (live allocation is
 * monotonic; ingest/replay sort first), so the common case is an amortized
 * O(1) ordered append. A binary-search splice keeps arbitrary-order replay
 * correct without the old per-event full sort (which made 25k-event buckets
 * O(n^2) and timed out cutover/reconcile).
 */
function applyEvent(state, ev) {
  if (!ev || !Number.isInteger(ev.version)) throw new Error('BAD_EVENT_VERSION');
  if (!state.versionIndex) state.versionIndex = new Set();
  if (state.versionIndex.has(ev.version)) {
    throw new Error(`DUPLICATE_VERSION ${ev.version}`);
  }
  state.versionIndex.add(ev.version);

  const evs = state.events;
  if (evs.length === 0 || evs[evs.length - 1].version < ev.version) {
    evs.push(ev);
  } else {
    let lo = 0;
    let hi = evs.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (evs[mid].version < ev.version) lo = mid + 1;
      else hi = mid;
    }
    evs.splice(lo, 0, ev);
  }

  if (ev.op === 'put') {
    if (!ev.path || !ev.digest) throw new Error('BAD_PUT');
    const bytes = blockSizeOf(state, ev.digest, ev.bytes);
    const existing = state.objects[ev.path];
    if (existing) {
      // Overwrite: release the old block reference first (covers the
      // concurrent-overwrite shared-block accounting hazard). If the old
      // block reaches zero refs its size is recycled.
      releaseBlockRef(state, existing.digest);
    }
    state.objects[ev.path] = {
      path: ev.path,
      digest: ev.digest,
      bytes: bytes,
      version: ev.version,
      request_id: ev.request_id,
    };
    state.refs[ev.digest] = (state.refs[ev.digest] || 0) + 1;
  } else if (ev.op === 'delete') {
    const existing = state.objects[ev.path];
    if (!existing) {
      // Deleting a missing object is a rejection, never an event; the write
      // path must validate before calling applyEvent. Defensive here.
      throw new Error('OBJECT_NOT_FOUND');
    }
    delete state.objects[ev.path];
    releaseBlockRef(state, existing.digest);
  } else {
    throw new Error(`BAD_OP ${ev.op}`);
  }
  return state;
}

/** Replay an event list (any order) into a fresh state. */
function replayEvents(events) {
  const state = createBucketState();
  const sorted = [...events].sort((a, b) => a.version - b.version);
  for (const ev of sorted) applyEvent(state, ev);
  return state;
}

/** Aggregate dashboard stats for a bucket state. */
function bucketStats(state) {
  const objectCount = Object.keys(state.objects).length;
  let dedupBytes = 0;
  const blocks = [];
  for (const [digest, refCount] of Object.entries(state.refs)) {
    if (refCount <= 0) continue;
    const size = state.sizes[digest] || 0;
    dedupBytes += size;
    blocks.push({ digest, refs: refCount, bytes: size });
  }
  blocks.sort((a, b) => (a.digest < b.digest ? -1 : 1));
  return { objectCount, dedupBytes, blockCount: blocks.length, blocks };
}

/**
 * Validate a write request payload. Returns normalized fields or throws
 * {code, message}.
 */
function normalizeWrite(body) {
  if (!body || typeof body !== 'object') throw httpError(400, 'BAD_REQUEST', 'body must be JSON object');
  const requestId = String(body.request_id || '').trim();
  if (!requestId) throw httpError(400, 'MISSING_REQUEST_ID', 'request_id is required');
  const op = String(body.op || 'put').toLowerCase();
  if (op !== 'put' && op !== 'delete') throw httpError(400, 'BAD_OP', `unsupported op ${op}`);
  const bucket = String(body.bucket || '').trim();
  if (!bucket || !/^[a-z0-9][a-z0-9_-]{0,63}$/i.test(bucket)) {
    throw httpError(400, 'BAD_BUCKET', 'bucket must match [A-Za-z0-9_-]');
  }
  const p = String(body.path || '').trim();
  if (!p || p.length > 512 || p.includes('\0')) throw httpError(400, 'BAD_PATH', 'path is required');
  const out = { requestId, op, bucket, path: p };
  if (op === 'put') {
    const digest = String(body.digest || '').trim();
    if (!/^[a-f0-9]{8,128}$/i.test(digest) && !/^blk-[a-z0-9][a-z0-9_-]{0,63}$/i.test(digest)) {
      throw httpError(400, 'BAD_DIGEST', 'digest must be a content digest (hex) or blk-* id');
    }
    const bytes = Number(body.bytes);
    if (!Number.isFinite(bytes) || bytes < 0 || !Number.isInteger(bytes)) {
      throw httpError(400, 'BAD_BYTES', 'bytes must be a non-negative integer');
    }
    out.digest = digest.toLowerCase();
    out.bytes = bytes;
  }
  return out;
}

function httpError(status, code, message) {
  const err = new Error(message || code);
  err.status = status;
  err.code = code;
  return err;
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
    'access-control-allow-origin': '*',
    'access-control-allow-methods': 'GET,POST,PUT,DELETE,OPTIONS',
    'access-control-allow-headers': 'content-type,x-request-id',
  });
  res.end(body);
}

function readJson(req, limitBytes = 4 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > limitBytes) {
        reject(httpError(413, 'PAYLOAD_TOO_LARGE', 'body too large'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (err) {
        reject(httpError(400, 'BAD_JSON', err.message));
      }
    });
    req.on('error', reject);
  });
}

async function httpJson(url, options = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), options.timeoutMs || 15000);
  try {
    const res = await fetch(url, {
      method: options.method || 'GET',
      headers: options.body ? { 'content-type': 'application/json' } : undefined,
      body: options.body ? JSON.stringify(options.body) : undefined,
      signal: ctrl.signal,
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = { raw: text };
    }
    return { status: res.status, ok: res.ok, json, headers: res.headers };
  } finally {
    clearTimeout(timer);
  }
}

async function waitFor(check, { intervalMs = 50, timeoutMs = 30000, label = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const v = await check();
      if (v) return v;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timeout: ${label}${lastErr ? ` (${lastErr.message})` : ''}`);
}

// ---------------------------------------------------------------------------
// Tiny structured logger
// ---------------------------------------------------------------------------

function makeLogger(name) {
  return {
    info: (msg, extra) => console.log(JSON.stringify({ ts: nowIso(), level: 'INFO', svc: name, msg, ...(extra || {}) })),
    warn: (msg, extra) => console.warn(JSON.stringify({ ts: nowIso(), level: 'WARN', svc: name, msg, ...(extra || {}) })),
    error: (msg, extra) => console.error(JSON.stringify({ ts: nowIso(), level: 'ERROR', svc: name, msg, ...(extra || {}) })),
  };
}

module.exports = {
  sleep,
  nowIso,
  rid,
  fnv1a32,
  shardForBucket,
  stableJson,
  sha256Hex,
  stateFingerprint,
  DurableLog,
  createBucketState,
  checkBlockBytes,
  applyEvent,
  replayEvents,
  bucketStats,
  normalizeWrite,
  httpError,
  sendJson,
  readJson,
  httpJson,
  waitFor,
  makeLogger,
};
