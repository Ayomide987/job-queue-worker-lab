'use strict';
/** Tests for the Job Queue & Worker Lab. Synthetic data only. */
const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { JobQueue, sleep } = require('../src/queue');
const { registerExampleHandlers } = require('../src/handlers');

let passed = 0, failed = 0;
async function check(name, fn) {
  try { await fn(); passed++; console.log(`ok - ${name}`); }
  catch (err) { failed++; console.log(`FAIL - ${name}: ${err.message}`); }
}
async function waitFor(cond, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) { if (cond()) return true; await sleep(5); }
  return cond();
}
const fast = { pollMs: 2, backoffBaseMs: 10, random: () => 0 };

(async () => {
  await check('priority order: higher priority runs first after the active job', async () => {
    const q = new JobQueue({ ...fast, concurrency: 1 });
    const order = [];
    let release;
    const gate = new Promise((r) => { release = r; });
    q.register('t', async (p) => { if (p.block) await gate; order.push(p.name); });
    q.start();
    q.enqueue('t', { name: 'blocker', block: true });
    await waitFor(() => q.active.size === 1);
    q.enqueue('t', { name: 'low' }, { priority: 1 });
    q.enqueue('t', { name: 'high' }, { priority: 9 });
    q.enqueue('t', { name: 'mid' }, { priority: 5 });
    release();
    assert.ok(await waitFor(() => order.length === 4));
    assert.deepStrictEqual(order, ['blocker', 'high', 'mid', 'low']);
    await q.shutdown();
  });

  await check('delayed job does not run before its delay', async () => {
    const q = new JobQueue({ ...fast, concurrency: 1 });
    let ranAt = null;
    q.register('t', async () => { ranAt = Date.now(); });
    q.start();
    const t0 = Date.now();
    q.enqueue('t', {}, { delayMs: 120 });
    await sleep(50);
    assert.strictEqual(ranAt, null);
    assert.ok(await waitFor(() => ranAt !== null));
    assert.ok(ranAt - t0 >= 110, `ran too early: ${ranAt - t0}ms`);
    await q.shutdown();
  });

  await check('retries with backoff, then dead-letters; DLQ replay can succeed', async () => {
    const q = new JobQueue({ ...fast, concurrency: 1 });
    let shouldFail = true, calls = 0;
    q.register('t', async () => { calls++; if (shouldFail) throw new Error('boom'); return 'ok'; });
    q.start();
    const { job } = q.enqueue('t', {}, { maxAttempts: 3 });
    assert.ok(await waitFor(() => job.status === 'dead'));
    assert.strictEqual(calls, 3);
    assert.strictEqual(job.attempts, 3);
    assert.strictEqual(q.deadLetters().length, 1);
    assert.ok(job.history.some((h) => h.event === 'dead-lettered'));
    shouldFail = false;
    q.replayDead(job.id);
    assert.ok(await waitFor(() => job.status === 'completed'));
    assert.strictEqual(job.result, 'ok');
    assert.strictEqual(q.deadLetters().length, 0);
    await q.shutdown();
  });

  await check('flaky job succeeds on retry (example email handler)', async () => {
    const q = registerExampleHandlers(new JobQueue({ ...fast, concurrency: 2 }));
    q.start();
    const { job } = q.enqueue('email.send', { to: 'demo@example.invalid', failTimes: 2, simulatedMs: 1 }, { maxAttempts: 5 });
    assert.ok(await waitFor(() => job.status === 'completed'));
    assert.strictEqual(job.attempts, 3);
    assert.strictEqual(job.result.synthetic, true);
    await q.shutdown();
  });

  await check('idempotency key dedupes enqueue and execution', async () => {
    const q = new JobQueue({ ...fast, concurrency: 2 });
    let calls = 0;
    q.register('t', async () => { calls++; await sleep(10); });
    q.start();
    const a = q.enqueue('t', {}, { idempotencyKey: 'order-123' });
    const b = q.enqueue('t', {}, { idempotencyKey: 'order-123' });
    assert.strictEqual(a.job.id, b.job.id);
    assert.strictEqual(b.deduplicated, true);
    assert.ok(await waitFor(() => a.job.status === 'completed'));
    assert.strictEqual(calls, 1);
    await q.shutdown();
  });

  await check('job timeout fails the attempt and dead-letters at maxAttempts', async () => {
    const q = new JobQueue({ ...fast, concurrency: 1 });
    q.register('slow', async () => { await sleep(200); return 'late'; });
    q.start();
    const { job } = q.enqueue('slow', {}, { timeoutMs: 20, maxAttempts: 1 });
    assert.ok(await waitFor(() => job.status === 'dead'));
    assert.match(job.lastError, /timed out/);
    await q.shutdown();
  });

  await check('concurrency cap is never exceeded', async () => {
    const q = new JobQueue({ ...fast, concurrency: 2 });
    let activeNow = 0, maxActive = 0, done = 0;
    q.register('t', async () => {
      activeNow++; maxActive = Math.max(maxActive, activeNow);
      await sleep(30); activeNow--; done++;
    });
    q.start();
    for (let i = 0; i < 6; i++) q.enqueue('t', {});
    assert.ok(await waitFor(() => done === 6));
    assert.strictEqual(maxActive, 2);
    await q.shutdown();
  });

  await check('persistence: queued job survives restart via JSON file', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jq-'));
    const file = path.join(dir, 'jobs.json');
    const q1 = new JobQueue({ ...fast, dataFile: file });
    q1.register('t', async () => 'x');
    const { job } = q1.enqueue('t', { n: 1 }, { delayMs: 60000, idempotencyKey: 'persist-1' });
    // q1 never started: simulates process exit with work queued.
    const q2 = new JobQueue({ ...fast, dataFile: file });
    const restored = q2.jobs.get(job.id);
    assert.ok(restored, 'job restored');
    assert.strictEqual(restored.status, 'queued');
    assert.strictEqual(q2.enqueue('t', {}, { idempotencyKey: 'persist-1', allowUnknownType: true }).deduplicated, true);
    fs.rmSync(dir, { recursive: true, force: true });
  });

  await check('crash recovery: job left running is re-queued and completes', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jq-'));
    const file = path.join(dir, 'jobs.json');
    const q1 = new JobQueue({ ...fast, dataFile: file });
    q1.register('t', async () => 'x');
    const { job } = q1.enqueue('t', {});
    // Forge the state a crash mid-run would leave behind.
    const state = JSON.parse(fs.readFileSync(file, 'utf8'));
    state.jobs[0].status = 'running';
    fs.writeFileSync(file, JSON.stringify(state));
    const q2 = new JobQueue({ ...fast, dataFile: file, concurrency: 1 });
    q2.register('t', async () => 'recovered-ok');
    const restored = q2.jobs.get(job.id);
    assert.strictEqual(restored.status, 'queued');
    assert.strictEqual(restored.recovered, 1);
    q2.start();
    assert.ok(await waitFor(() => restored.status === 'completed'));
    assert.strictEqual(restored.result, 'recovered-ok');
    await q2.shutdown();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  await check('recurring schedule enqueues repeatedly until cancelled', async () => {
    const q = new JobQueue({ ...fast, concurrency: 2 });
    let runs = 0;
    q.register('tick', async () => { runs++; });
    q.start();
    q.schedule('heartbeat', 'tick', {}, 30);
    assert.ok(await waitFor(() => runs >= 2));
    assert.strictEqual(q.unschedule('heartbeat'), true);
    const atCancel = runs;
    await sleep(90);
    assert.ok(runs <= atCancel + 1, 'no new runs after cancel (one in-flight allowed)');
    await q.shutdown();
  });

  await check('metrics: counts, failure rate, percentiles, throughput', async () => {
    const q = new JobQueue({ ...fast, concurrency: 3 });
    q.register('ok', async () => { await sleep(5); return 1; });
    q.register('bad', async () => { throw new Error('nope'); });
    q.start();
    for (let i = 0; i < 4; i++) q.enqueue('ok', {});
    q.enqueue('bad', {}, { maxAttempts: 1 });
    assert.ok(await waitFor(() => q.metrics().counts.completed === 4 && q.metrics().counts.dead === 1));
    const m = q.metrics();
    assert.strictEqual(m.counts.total, 5);
    assert.strictEqual(m.failureRate, 0.2);
    assert.strictEqual(m.throughputPerMinute, 4);
    assert.ok(typeof m.waitMs.p50 === 'number' && typeof m.runMs.p95 === 'number');
    assert.ok(m.runMs.p99 >= m.runMs.p50);
    await q.shutdown();
  });

  await check('graceful shutdown drains active job and rejects new work', async () => {
    const q = new JobQueue({ ...fast, concurrency: 1 });
    let finished = false;
    q.register('t', async () => { await sleep(60); finished = true; });
    q.start();
    q.enqueue('t', {});
    await waitFor(() => q.active.size === 1);
    const resultPromise = q.shutdown(2000);
    assert.throws(() => q.enqueue('t', {}), /shutting down/);
    const result = await resultPromise;
    assert.strictEqual(result.drained, true);
    assert.strictEqual(finished, true);
  });

  await check('unknown job type is rejected at enqueue', async () => {
    const q = new JobQueue({ ...fast });
    assert.throws(() => q.enqueue('nope', {}), /no handler/);
  });

  console.log(`\n${passed} passed, ${failed} failed, ${passed + failed} total`);
  process.exit(failed ? 1 : 0);
})();
