#!/usr/bin/env node
'use strict';
/*
 * GSB scale + hardening contract checker.
 *
 * Validates the fixes for the hot-bucket migration incident:
 *   1. Same-bucket in-use digest byte conflict -> 409 BLOCK_BYTES_CONFLICT,
 *      no version allocated, no MQ notification; same request id replays the
 *      rejection; ref-zero rewrite accepts the new byte length.
 *   2. Request ids are isolated per bucket: the same request_id in two
 *      buckets gets distinct globally-increasing versions (bucket-scoped
 *      alloc keys), and both notifications reach the queue.
 *   3. A single bucket with 25,000+ changes can be migrated and cut over with
 *      zero request errors under concurrent switch-window writes; per-bucket
 *      and global reconciliation report diffCount 0 (this exercises full
 *      MQ/event pagination beyond the old 10k/20k truncation caps and the
 *      O(n) version-order replay).
 *   4. A late write hitting old-db after the fence/purge is rejected with
 *      BUCKET_MOVED and does not resurrect old records; the same request id
 *      retried through the gateway is confirmed on new-db and not lost.
 *   5. Expired backfill progress cannot overwrite a cut/rolled-back routing.
 *   6. A routed bucket missing on its target DB is reported as a diff
 *      (never a false 0); a same-DB cross-bucket version collision is detected
 *      by global reconciliation; MQ rejects same-version/different-content.
 *
 * Usage:
 *   node scripts/scale-check.js [gatewayBaseUrl]
 * Env:
 *   SCALE_GW2   second gateway base (default derived from BASE port)
 *   OLDDB_URL   default http://127.0.0.1:9101
 *   NEWDB_URL   default http://127.0.0.1:9102
 *   SCALE_EVENTS  bulk event count (default 25000)
 *
 * Exit 0 only when every behavioral assertion passes. The fault-injection
 * sections intentionally leave the stack in a red state; run against a
 * disposable/local stack (scripts/local-up.sh) or a fresh compose project.
 */

const BASE = process.argv[2] || process.env.SCALE_BASE || 'http://127.0.0.1:8081';
const GW2 = process.env.SCALE_GW2 || BASE.replace('8081', '8082');
const OLD_URL = process.env.OLDDB_URL || 'http://127.0.0.1:9101';
const NEW_URL = process.env.NEWDB_URL || 'http://127.0.0.1:9102';
const MQ_URL = process.env.MQ_URL || 'http://127.0.0.1:9200';
const N = Number(process.env.SCALE_EVENTS || 25000);

const DIGESTS = ['blk-bulk-0', 'blk-bulk-1', 'blk-bulk-2', 'blk-bulk-3'];
const DIGEST_BYTES = { 'blk-bulk-0': 1024, 'blk-bulk-1': 2048, 'blk-bulk-2': 512, 'blk-bulk-3': 4096 };
const EXPECTED_DEDUP = Object.values(DIGEST_BYTES).reduce((a, b) => a + b, 0); // 7680

let failures = 0;
let passes = 0;
function assert(name, cond, detail) {
  if (cond) { passes += 1; console.log(`  PASS  ${name}`); }
  else { failures += 1; console.error(`  FAIL  ${name}`, detail === undefined ? '' : JSON.stringify(detail)); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const ts = () => Date.now().toString(36);
const rid = (p) => `${p}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 9)}`;

async function rawFetch(url, options = {}, timeoutMs = 120000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const r = await fetch(url, { ...options, signal: ctrl.signal });
    const text = await r.text();
    let json = null;
    try { json = text ? JSON.parse(text) : null; } catch { json = { raw: text.slice(0, 500) }; }
    return { status: r.status, ok: r.ok, json };
  } finally {
    clearTimeout(timer);
  }
}
const api = (method, path, body, base = BASE, timeoutMs = 120000) =>
  rawFetch(base + path, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  }, timeoutMs);
const direct = (svc, method, path, body, timeoutMs = 60000) =>
  rawFetch(`${svc}${path}`, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  }, timeoutMs);

async function waitFor(fn, label, ms = 180000, interval = 500) {
  const t0 = Date.now();
  let last;
  while (Date.now() - t0 < ms) {
    try { const v = await fn(); if (v) return v; } catch (e) { last = e; }
    await sleep(interval);
  }
  throw new Error(`waitFor timeout: ${label}${last ? ` (${last.message})` : ''}`);
}

/**
 * Gateway write with same-request-id retry on transport / 5xx failures.
 * Returns {ok, status, json, kind}. 409 business rejections are returned.
 */
async function gwWrite(bucket, payload, gw = BASE, { attempts = 4 } = {}) {
  let last = null;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    try {
      const r = await api('POST', `/api/buckets/${encodeURIComponent(bucket)}/write`, payload, gw, 60000);
      last = r;
      if (r.status === 200 && r.json?.ok) {
        return { ok: true, status: 200, json: r.json, kind: r.json.replayed ? 'replayed' : 'applied' };
      }
      if (r.status === 409) return { ok: false, status: 409, json: r.json, kind: 'rejected' };
      if (r.status < 500) return { ok: false, status: r.status, json: r.json, kind: 'protocol' };
    } catch (e) {
      last = { status: 0, json: { message: e.message } };
    }
    await sleep(80 * (attempt + 1) + Math.random() * 80);
  }
  return { ok: false, status: last?.status || 0, json: last?.json || {}, kind: 'error' };
}

async function runPool(items, concurrency, worker) {
  const results = new Array(items.length);
  let next = 0;
  const runners = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    for (;;) {
      const i = next++;
      if (i >= items.length) break;
      results[i] = await worker(items[i], i);
    }
  });
  await Promise.all(runners);
  return results;
}

async function routingOf(bucket) {
  const r = await api('GET', `/api/buckets/${encodeURIComponent(bucket)}`);
  return r.json?.routing || null;
}
async function waitCaughtUp(bucket, label) {
  return waitFor(async () => {
    const rt = await routingOf(bucket);
    return rt && rt.state === 'migrating' && rt.migration?.caught_up === true ? rt : null;
  }, label || `catch-up ${bucket}`, 240000, 400);
}
async function reconcile(bucket) {
  const r = await api('GET', `/api/buckets/${encodeURIComponent(bucket)}/reconcile`, undefined, BASE, 180000);
  return r.json;
}
// quick=true asks the gateway for a single pass (used after deliberate fault
// injection where the report is expected red); the green phase retries from the
// client until the gateway's own settling retries converge.
async function globalReconcile(quick = false) {
  const q = quick ? '?attempts=1' : '';
  const r = await api('GET', `/api/reconcile${q}`, undefined, BASE, 300000);
  return r.json;
}
async function globalReconcileUntilGreen(label, tries = 5) {
  let rep = null;
  for (let i = 0; i < tries; i += 1) {
    rep = await globalReconcile(false);
    if (rep && rep.ok) return rep;
    await sleep(1000);
  }
  console.log(`  (global reconcile still red after ${tries} client tries: ${label})`);
  return rep;
}

async function main() {
  console.log(`scale-check base=${BASE} peer=${GW2} old=${OLD_URL} new=${NEW_URL} events=${N}`);

  await waitFor(async () => (await api('GET', '/health')).ok, 'gateway health', 60000, 500);
  const ov0 = await api('GET', '/api/overview');
  assert('overview healthy with all upstreams',
    ov0.ok && ov0.json.upstreams.old_db.ok && ov0.json.upstreams.new_db.ok && ov0.json.upstreams.mq.ok,
    ov0.json?.upstreams);

  // -------------------------------------------------------------------------
  // Section 1: in-use byte conflict (409, no seq, no MQ) + zero-ref rewrite
  // -------------------------------------------------------------------------
  console.log('\n[1] block byte-conflict / zero-ref rewrite');
  const bb = `guard-byte-${ts()}`;
  const seqBefore = (await api('GET', '/api/overview')).json.upstreams.old_db.seq;

  const w1 = await gwWrite(bb, { request_id: rid('byte-ok'), op: 'put', bucket: bb, path: '/blk/a.bin', digest: 'blk-guard', bytes: 1000 }, BASE);
  assert('first put with bytes=1000 applied', w1.ok && Number.isInteger(w1.json.version), w1.json);
  const vByte1 = w1.json.version;

  const conflictId = rid('byte-conf');
  const wConflict = await gwWrite(bb, { request_id: conflictId, op: 'put', bucket: bb, path: '/blk/b.bin', digest: 'blk-guard', bytes: 2000 }, GW2);
  assert('in-use digest different bytes -> 409 BLOCK_BYTES_CONFLICT',
    wConflict.status === 409 && wConflict.json?.code === 'BLOCK_BYTES_CONFLICT' && wConflict.kind === 'rejected',
    { status: wConflict.status, json: wConflict.json });
  assert('conflict response allocates no version',
    wConflict.json?.version === undefined && wConflict.json?.event === undefined, wConflict.json);

  const seqAfterConflict = (await api('GET', '/api/overview')).json.upstreams.old_db.seq;
  assert('conflict allocates no global sequence number', seqAfterConflict === seqBefore + 1,
    { seqBefore, seqAfterConflict, note: 'the one successful put consumed exactly one version' });

  const wConflictRetry = await gwWrite(bb, { request_id: conflictId, op: 'put', bucket: bb, path: '/blk/b.bin', digest: 'blk-guard', bytes: 2000 }, BASE);
  assert('same request id replays the 409 rejection',
    wConflictRetry.status === 409 && wConflictRetry.json?.code === 'BLOCK_BYTES_CONFLICT', wConflictRetry.json);

  const mqBb = await api('GET', `/api/mq/messages?bucket=${encodeURIComponent(bb)}&limit=100000`);
  const mqIds = (mqBb.json?.messages || []).map((m) => m.request_id);
  assert('no MQ notification for the conflicted request', !mqIds.includes(conflictId), { mqIds });
  assert('MQ carries the successful put with its bytes',
    (mqBb.json?.messages || []).some((m) => m.request_id === w1.json.request_id && m.bytes === 1000),
    mqBb.json?.messages);

  const blocks1 = await api('GET', `/api/buckets/${encodeURIComponent(bb)}/blocks`);
  const g1 = (blocks1.json?.blocks || []).find((x) => x.digest === 'blk-guard');
  assert('in-use block keeps original size 1000 / refs 1', g1 && g1.bytes === 1000 && g1.refs === 1, blocks1.json);

  const delA = await gwWrite(bb, { request_id: rid('byte-del-a'), op: 'delete', bucket: bb, path: '/blk/a.bin' }, BASE);
  assert('delete sole referencing object ok', delA.ok, delA.json);
  const blocksZero = await api('GET', `/api/buckets/${encodeURIComponent(bb)}/blocks`);
  assert('ref-zero block is recycled (no block row, dedup 0)',
    !(blocksZero.json?.blocks || []).some((x) => x.digest === 'blk-guard') && blocksZero.json?.dedup_bytes === 0,
    blocksZero.json);

  const rewrite = await gwWrite(bb, { request_id: rid('byte-rewrite'), op: 'put', bucket: bb, path: '/blk/c.bin', digest: 'blk-guard', bytes: 3000 }, GW2);
  assert('rewrite after ref-zero accepts new bytes 3000', rewrite.ok && Number.isInteger(rewrite.json.version) && rewrite.json.version > vByte1, rewrite.json);
  const blocks2 = await api('GET', `/api/buckets/${encodeURIComponent(bb)}/blocks`);
  const g2 = (blocks2.json?.blocks || []).find((x) => x.digest === 'blk-guard');
  assert('rewritten block counted at NEW size 3000', g2 && g2.bytes === 3000 && g2.refs === 1 && blocks2.json?.dedup_bytes === 3000, blocks2.json);
  const rcByte = await reconcile(bb);
  assert('byte-guard bucket reconcile diffCount 0', rcByte?.ok === true && rcByte.diffCount === 0, rcByte?.differences);

  // -------------------------------------------------------------------------
  // Section 2: same request_id across buckets -> distinct global versions
  // -------------------------------------------------------------------------
  console.log('\n[2] request_id isolated per bucket');
  const isoA = `iso-a-${ts()}`;
  const isoB = `iso-b-${ts()}`;
  const sharedReq = `iso-shared-${ts()}`;
  const ia = await gwWrite(isoA, { request_id: sharedReq, op: 'put', bucket: isoA, path: '/iso/x.dat', digest: 'blk-iso-a', bytes: 111 }, BASE);
  const ib = await gwWrite(isoB, { request_id: sharedReq, op: 'put', bucket: isoB, path: '/iso/y.dat', digest: 'blk-iso-b', bytes: 222 }, GW2);
  assert('same request_id in bucket A applied', ia.ok, ia.json);
  assert('same request_id in bucket B applied', ib.ok, ib.json);
  assert('cross-bucket same request_id gets DISTINCT versions',
    Number.isInteger(ia.json?.version) && Number.isInteger(ib.json?.version) && ia.json.version !== ib.json.version && ib.json.version > ia.json.version,
    { a: ia.json?.version, b: ib.json?.version });
  const iaRetry = await gwWrite(isoA, { request_id: sharedReq, op: 'put', bucket: isoA, path: '/iso/x.dat', digest: 'blk-iso-a', bytes: 111 }, GW2);
  assert('bucket A same-request retry returns its original version + replay',
    iaRetry.kind === 'replayed' && iaRetry.json?.version === ia.json.version, iaRetry.json);
  const mqA = await api('GET', `/api/mq/messages?bucket=${encodeURIComponent(isoA)}&limit=1000`);
  const mqB = await api('GET', `/api/mq/messages?bucket=${encodeURIComponent(isoB)}&limit=1000`);
  assert('MQ has bucket A notification at its version', (mqA.json?.messages || []).some((m) => m.version === ia.json.version && m.request_id === sharedReq));
  assert('MQ has bucket B notification at its distinct version', (mqB.json?.messages || []).some((m) => m.version === ib.json.version && m.request_id === sharedReq));

  // -------------------------------------------------------------------------
  // Section 3: 25k changes -> migrate + concurrent switch + cutover -> 0 diff
  // -------------------------------------------------------------------------
  console.log(`\n[3] hot bucket with ${N} baseline changes; migrate/cutover under switch writes`);
  const hot = `hot25k-${ts()}`;
  const bulkItems = Array.from({ length: N }, (_, i) => i);
  const t0 = Date.now();
  const bulkResults = await runPool(bulkItems, 16, async (i) => {
    const digest = DIGESTS[i % DIGESTS.length];
    const payload = {
      request_id: `hot-${ts()}-${i}-${Math.random().toString(36).slice(2, 7)}`,
      op: 'put', bucket: hot, path: `/bulk/obj-${i}.dat`,
      digest, bytes: DIGEST_BYTES[digest],
    };
    const gw = i % 2 === 0 ? BASE : GW2;
    const res = await gwWrite(hot, payload, gw);
    return { i, ...res, request_id: payload.request_id, version: res.json?.version };
  });
  const bulkMs = Date.now() - t0;
  const bulkBad = bulkResults.filter((r) => !r.ok || (r.kind !== 'applied' && r.kind !== 'replayed'));
  const bulkVersions = bulkResults.map((r) => r.version).filter(Number.isInteger);
  assert(`all ${N} bulk writes succeeded (${(N / (bulkMs / 1000)).toFixed(0)} ops/s, ${bulkMs}ms)`,
    bulkBad.length === 0 && bulkVersions.length === N,
    { bad: bulkBad.slice(0, 5), gotVersions: bulkVersions.length, ms: bulkMs });
  assert('bulk versions globally unique', new Set(bulkVersions).size === bulkVersions.length,
    { unique: new Set(bulkVersions).size });

  const hotDetail0 = await api('GET', `/api/buckets/${encodeURIComponent(hot)}`);
  assert('hot bucket shows exactly N baseline events on old before migration',
    hotDetail0.json?.state?.event_count === N, { event_count: hotDetail0.json?.state?.event_count });

  // Bounded stream of writes while the backfill runs (finite so the catch-up
  // loop can observe an empty page and reach caught_up).
  const streamCount = 64;
  const streamItems = Array.from({ length: streamCount }, (_, i) => i);
  const migrationStream = runPool(streamItems, 8, async (i) => {
    const digest = DIGESTS[(i + 2) % DIGESTS.length];
    const payload = {
      request_id: `stream-${ts()}-${i}-${Math.random().toString(36).slice(2, 8)}`,
      op: 'put', bucket: hot, path: `/stream/obj-${i}-${Math.random().toString(36).slice(2, 6)}.dat`,
      digest, bytes: DIGEST_BYTES[digest],
    };
    const res = await gwWrite(hot, payload, i % 2 ? GW2 : BASE);
    return { ok: res.ok, request_id: payload.request_id, version: res.json?.version, status: res.status, code: res.json?.code };
  });

  const mig = await api('POST', `/api/buckets/${encodeURIComponent(hot)}/migrate`, { fault: null }, BASE, 60000);
  assert('N-event bucket migrate accepted 202', mig.status === 202 && (mig.json?.ok || mig.status === 202), mig.status);
  await waitCaughtUp(hot, 'N-event backfill caught up');
  const rtMigrating = await routingOf(hot);
  assert('backfill progress reports total >= N', (rtMigrating.migration?.total || 0) >= N, rtMigrating.migration);

  // Fire a burst exactly around the barrier + cutover.
  const burstCount = 64;
  const burstItems = Array.from({ length: burstCount }, (_, i) => i);
  const cutoverPromise = api('POST', `/api/buckets/${encodeURIComponent(hot)}/cutover`, undefined, BASE, 300000);
  await sleep(150); // let the CAS land first
  const burstResults = await runPool(burstItems, 16, async (i) => {
    const digest = DIGESTS[(i + 1) % DIGESTS.length];
    const payload = {
      request_id: `burst-${ts()}-${i}-${Math.random().toString(36).slice(2, 8)}`,
      op: 'put', bucket: hot, path: `/burst/obj-${i}-${Math.random().toString(36).slice(2, 6)}.dat`,
      digest, bytes: DIGEST_BYTES[digest],
    };
    const res = await gwWrite(hot, payload, i % 2 ? GW2 : BASE);
    return { ...res, request_id: payload.request_id, version: res.json?.version };
  });
  const cut = await cutoverPromise;
  const streamResults = await migrationStream;

  const burstBad = burstResults.filter((r) => !r.ok || (r.kind !== 'applied' && r.kind !== 'replayed'));
  const streamOk = streamResults.filter((r) => r.ok).length;
  const streamBad = streamResults.filter((r) => !r.ok);
  assert('cutover of N-event bucket ok with old purged',
    cut.ok && cut.json?.ok && cut.json?.old_purged === true, { status: cut.status, message: cut.json?.message, code: cut.json?.code });
  assert(`switch-window burst ${burstCount} writes all confirmed (gateway re-routes fenced writes)`,
    burstBad.length === 0, { bad: burstBad.slice(0, 5) });
  assert(`migration stream ${streamCount} writes all confirmed during backfill`,
    streamBad.length === 0 && streamOk === streamCount, { streamOk, bad: streamBad.slice(0, 3) });

  const postCount = 16;
  const postWrites = [];
  for (let i = 0; i < postCount; i += 1) {
    const digest = DIGESTS[i % DIGESTS.length];
    const res = await gwWrite(hot, {
      request_id: `post-${ts()}-${i}-${Math.random().toString(36).slice(2, 8)}`,
      op: 'put', bucket: hot, path: `/post/obj-${i}.dat`, digest, bytes: DIGEST_BYTES[digest],
    }, i % 2 ? GW2 : BASE);
    postWrites.push(res);
  }
  assert('post-cut writes via both gateways ok on new', postWrites.every((r) => r.ok && r.json?.location === 'new'),
    postWrites.map((r) => ({ status: r.status, location: r.json?.location, code: r.json?.code })));

  const totalLogicalEvents = N + streamOk + burstResults.filter((r) => r.ok).length + postWrites.length;
  const doneRt = await waitFor(async () => {
    const rt = await routingOf(hot);
    return rt && rt.state === 'serving-new' ? rt : null;
  }, 'hot serving-new', 60000);
  assert('hot routing serving-new', doneRt.state === 'serving-new', doneRt);

  const rcHot = await reconcile(hot);
  assert('25k+ hot bucket per-bucket reconcile diffCount 0 (full MQ pagination)',
    rcHot?.ok === true && rcHot.diffCount === 0,
    { diffCount: rcHot?.diffCount, differences: (rcHot?.differences || []).slice(0, 5), checks: rcHot?.checks });
  assert('reconcile saw every event', rcHot?.checks?.events === totalLogicalEvents,
    { reconcileEvents: rcHot?.checks?.events, expected: totalLogicalEvents });
  assert('reconcile saw every MQ message with no missing',
    rcHot?.checks?.mq_messages === totalLogicalEvents && (rcHot?.checks?.mq_missing || []).length === 0,
    rcHot?.checks);
  assert('dedup bytes stay 7680 (four shared digests counted once each)',
    rcHot?.checks?.dedup_bytes_actual === EXPECTED_DEDUP && rcHot?.checks?.dedup_bytes_expected === EXPECTED_DEDUP,
    rcHot?.checks);

  const mqHot = await api('GET', `/api/mq/messages?bucket=${encodeURIComponent(hot)}&limit=100000`);
  assert('MQ bucket page returns all >10k messages (no truncation)',
    mqHot.ok && mqHot.json?.total === totalLogicalEvents && (mqHot.json?.messages || []).length === totalLogicalEvents,
    { total: mqHot.json?.total, returned: mqHot.json?.messages?.length, expected: totalLogicalEvents });

  const newHot = await direct(NEW_URL, 'GET', `/internal/buckets/${encodeURIComponent(hot)}/state`);
  assert('new-db hot state event_count matches', newHot.ok && newHot.json?.event_count === totalLogicalEvents,
    { event_count: newHot.json?.event_count, expected: totalLogicalEvents });
  const oldHot = await direct(OLD_URL, 'GET', `/internal/buckets/${encodeURIComponent(hot)}/state`);
  assert('old-db hot records purged (404/absent)', oldHot.status === 404 || oldHot.json?.present === false,
    { status: oldHot.status, present: oldHot.json?.present });

  const grHot = await globalReconcileUntilGreen('after-25k-cutover');
  assert('global reconcile green after 25k cutover', grHot?.ok === true && grHot.diffCount === 0,
    { diffCount: grHot?.diffCount, cross: grHot?.crossDbDuplicates, gaps: grHot?.gapCount,
      missing: grHot?.missingRoutedBuckets,
      badBuckets: (grHot?.buckets || []).filter((b) => !b.ok).map((b) => ({ b: b.bucket, d: b.diffCount, k: (b.differences || []).map((x) => x.kind).slice(0, 3) })) });

  // -------------------------------------------------------------------------
  // Section 4: late in-flight write fence + stale progress guard
  // -------------------------------------------------------------------------
  console.log('\n[4] old-db routing fence and stale progress guard');
  const fence = `fence-${ts()}`;
  const f0 = await gwWrite(fence, { request_id: rid('fence-init'), op: 'put', bucket: fence, path: '/f/init.dat', digest: 'blk-fence', bytes: 12 }, BASE);
  assert('fence bucket initial write ok', f0.ok, f0.json);
  await api('POST', `/api/buckets/${encodeURIComponent(fence)}/migrate`, {}, BASE);
  await waitCaughtUp(fence, 'fence catch-up');
  const fcut = await api('POST', `/api/buckets/${encodeURIComponent(fence)}/cutover`, undefined, BASE, 120000);
  assert('fence bucket cutover ok', fcut.ok && fcut.json?.old_purged === true, fcut.json);
  await waitFor(async () => (await routingOf(fence))?.state === 'serving-new', 'fence serving-new', 30000);

  const lateReq = `late-${ts()}`;
  const lateDirect = await direct(OLD_URL, 'POST', `/internal/buckets/${encodeURIComponent(fence)}/apply`, {
    request_id: lateReq, op: 'put', bucket: fence, path: '/f/late-inflight.dat', digest: 'blk-fence-late', bytes: 333,
  });
  assert('late write directly to old-db after cutover -> 409 BUCKET_MOVED',
    lateDirect.status === 409 && lateDirect.json?.code === 'BUCKET_MOVED', { status: lateDirect.status, json: lateDirect.json });
  const oldFenceState = await direct(OLD_URL, 'GET', `/internal/buckets/${encodeURIComponent(fence)}/state`);
  assert('fenced write did not resurrect old-db bucket records',
    oldFenceState.status === 404 || oldFenceState.json?.present === false, { status: oldFenceState.status });

  const lateViaGw = await gwWrite(fence, {
    request_id: lateReq, op: 'put', bucket: fence, path: '/f/late-inflight.dat', digest: 'blk-fence-late', bytes: 333,
  }, GW2);
  assert('same late request id retried via gateway is confirmed on new-db',
    lateViaGw.ok && lateViaGw.json?.location === 'new' && Number.isInteger(lateViaGw.json.version), lateViaGw.json);
  const newFenceState = await direct(NEW_URL, 'GET', `/internal/buckets/${encodeURIComponent(fence)}/state`);
  assert('new-db contains the formerly-late object',
    (newFenceState.json?.objects || []).some((o) => o.path === '/f/late-inflight.dat' && o.digest === 'blk-fence-late' && o.bytes === 333),
    newFenceState.json?.objects);
  const rcFence = await reconcile(fence);
  assert('fence bucket reconcile green after late-write reroute', rcFence?.ok === true && rcFence.diffCount === 0, rcFence?.differences);

  const rtFenceNow = await routingOf(fence);
  const staleProgress = await direct(OLD_URL, 'POST', `/internal/routing/${encodeURIComponent(fence)}`, {
    action: 'progress',
    migration: { run_id: 'expired-run-id', phase: 'ready', caught_up: true, progress: 1, copied: 999999, updated_at: new Date().toISOString() },
  });
  assert('stale progress from expired run is ignored by old-db',
    staleProgress.ok && staleProgress.json?.applied === false && staleProgress.json?.reason === 'stale_routing', staleProgress.json);
  const rtFenceAfter = await routingOf(fence);
  assert('cut routing record not corrupted by stale backfill status',
    rtFenceAfter.state === 'serving-new' && rtFenceAfter.migration?.phase === 'done' && rtFenceAfter.migration?.copied !== 999999,
    { state: rtFenceAfter.state, phase: rtFenceAfter.migration?.phase, copied: rtFenceAfter.migration?.copied, run: rtFenceAfter.migration?.run_id });

  // Also: a stale progress with the REAL run id but state already serving-new
  // must be rejected by the state guard.
  const realRun = rtFenceNow.migration?.run_id;
  const staleStateProgress = await direct(OLD_URL, 'POST', `/internal/routing/${encodeURIComponent(fence)}`, {
    action: 'progress',
    migration: { run_id: realRun, phase: 'ready', caught_up: true, progress: 1 },
  });
  assert('progress after cutover rejected even with matching old run id',
    staleStateProgress.ok && staleStateProgress.json?.applied === false, staleStateProgress.json);

  // -------------------------------------------------------------------------
  // Section 5: missing routed target MUST be reported (false-0 regression)
  // -------------------------------------------------------------------------
  console.log('\n[5] missing routed bucket reported as diff');
  const missing = `missing-${ts()}`;
  const mInit = await gwWrite(missing, { request_id: rid('miss-init'), op: 'put', bucket: missing, path: '/m/x.dat', digest: 'blk-miss', bytes: 9 }, BASE);
  assert('missing-test bucket init ok', mInit.ok, mInit.json);
  await api('POST', `/api/buckets/${encodeURIComponent(missing)}/migrate`, {}, BASE);
  await waitCaughtUp(missing, 'missing catch-up');
  const mCut = await api('POST', `/api/buckets/${encodeURIComponent(missing)}/cutover`, undefined, BASE, 120000);
  assert('missing-test cutover ok', mCut.ok, mCut.json);
  await waitFor(async () => (await routingOf(missing))?.state === 'serving-new', 'missing serving-new', 30000);
  const resetRes = await direct(NEW_URL, 'POST', `/internal/buckets/${encodeURIComponent(missing)}/reset`);
  assert('new-db shard store reset (simulate lost shard)', resetRes.ok && resetRes.json?.reset === true, resetRes.json);

  const rcMissing = await reconcile(missing);
  assert('reconcile of bucket absent on its routed target is NOT ok',
    rcMissing?.ok === false && (rcMissing?.diffCount || 0) > 0 &&
    (rcMissing.differences || []).some((d) => d.kind === 'bucket_target_missing'),
    { ok: rcMissing?.ok, diffCount: rcMissing?.diffCount, differences: rcMissing?.differences });

  const grMissing = await globalReconcile(true);
  assert('global reconcile reports the missing routed bucket',
    grMissing?.ok === false && (grMissing?.diffCount || 0) > 0 &&
    (grMissing.missingRoutedBuckets || []).some((b) => b.bucket === missing),
    { ok: grMissing?.ok, diffCount: grMissing?.diffCount, missing: grMissing?.missingRoutedBuckets });
  assert('global bucket report flags bucket_target_missing',
    (grMissing?.buckets || []).some((b) => b.bucket === missing && (b.differences || []).some((d) => d.kind === 'bucket_target_missing')),
    (grMissing?.buckets || []).filter((b) => b.bucket === missing));

  // -------------------------------------------------------------------------
  // Section 6: same-DB cross-bucket version collision detection + MQ guard
  // -------------------------------------------------------------------------
  console.log('\n[6] cross-bucket version collision detection and MQ content guard');
  const colA = `collide-a-${ts()}`;
  const colB = `collide-b-${ts()}`;
  const metaNow = await direct(OLD_URL, 'GET', '/internal/meta');
  const horizon = Number(metaNow.json?.seq || 0);
  const COLLIDE_V = horizon + 1000; // just above the real horizon (no huge gap scan)
  const evA = { version: COLLIDE_V, bucket: colA, request_id: `col-req-${ts()}`, op: 'put', path: '/c/a.dat', digest: 'blk-col-a', bytes: 1 };
  const evB = { version: COLLIDE_V, bucket: colB, request_id: `col-req-${ts()}`, op: 'put', path: '/c/b.dat', digest: 'blk-col-b', bytes: 2 };
  const ingA = await direct(NEW_URL, 'POST', `/internal/shards/${encodeURIComponent(colA)}/ingest`, { events: [evA], idem: [] });
  const ingB = await direct(NEW_URL, 'POST', `/internal/shards/${encodeURIComponent(colB)}/ingest`, { events: [evB], idem: [] });
  assert('collision events ingested into two new-db bucket stores', ingA.ok && ingB.ok, { a: ingA.json, b: ingB.json });
  const grCol = await globalReconcile(true);
  const collisionHit = (grCol?.versionCollisions || grCol?.crossDbDuplicates || []).find(
    (c) => c.version === COLLIDE_V && (c.buckets || []).includes(colA) && (c.buckets || []).includes(colB));
  assert('global reconcile detects same-DB cross-bucket duplicate version',
    !!collisionHit && grCol?.ok === false, { collisionHit, diffCount: grCol?.diffCount });

  const mqV = horizon + 2000;
  const pub1 = await direct(MQ_URL, 'POST', '/publish', { version: mqV, bucket: `mq-col-${ts()}`, op: 'put', path: '/m/1', digest: 'blk-mq1', bytes: 10 });
  const pub2 = await direct(MQ_URL, 'POST', '/publish', { version: mqV, bucket: `mq-col-other-${ts()}`, op: 'put', path: '/m/2', digest: 'blk-mq2', bytes: 20 });
  const pubRetry = await direct(MQ_URL, 'POST', '/publish', { version: mqV, bucket: pub1.json?.message?.bucket || 'mq-col', op: 'put', path: '/m/1', digest: 'blk-mq1', bytes: 10 });
  assert('MQ stores first version message', pub1.ok && pub1.json?.duplicate === false, pub1.json);
  assert('MQ rejects same version with different content (no silent drop)',
    pub2.status === 409 && pub2.json?.code === 'VERSION_CONTENT_CONFLICT', { status: pub2.status, json: pub2.json });
  assert('MQ idempotent retry of identical message returns duplicate',
    pubRetry.ok && pubRetry.json?.duplicate === true, pubRetry.json);

  // -------------------------------------------------------------------------
  console.log(`\n===== scale-check result: ${passes} passed, ${failures} failed =====`);
  if (failures > 0) {
    console.log('SCALE_CHECK_FAILED');
    process.exit(1);
  }
  console.log('SCALE_CHECK_PASS');
  console.log('NOTE: fault-injection buckets (missing-*/collide-*) leave deliberate red state.');
  process.exit(0);
}

main().catch((e) => {
  console.error('scale-check crashed:', e.stack || e.message);
  process.exit(2);
});
