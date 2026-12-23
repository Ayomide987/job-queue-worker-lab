'use strict';
/**
 * Job Queue & Worker Lab — zero-dependency background job system.
 *
 * Delivery guarantee: AT-LEAST-ONCE. A job may run more than once
 * (retry, timeout, crash recovery), so handlers must be idempotent.
 * Idempotency keys dedupe enqueueing; they cannot make a non-idempotent
 * handler safe. See README.md.
 */
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => Date.now();

function percentile(sorted, p) {
  if (!sorted.length) return null;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, idx)];
}

class JobQueue {
  constructor(opts = {}) {
    this.dataFile = opts.dataFile || null; // null = in-memory only
    this.concurrency = opts.concurrency ?? 4;
    this.pollMs = opts.pollMs ?? 10;
    this.backoffBaseMs = opts.backoffBaseMs ?? 200;
    this.backoffCapMs = opts.backoffCapMs ?? 30000;
    this.random = opts.random || Math.random; // injectable for tests
    this.handlers = new Map();
    this.jobs = new Map(); // id -> job
    this.idempotency = new Map(); // key -> jobId
    this.schedules = new Map(); // name -> schedule
    this.active = new Map(); // jobId -> Promise
    this.startedAt = now();
    this.completedTimestamps = []; // for throughput window
    this.running = false;
    this.shuttingDown = false;
    this._timer = null;
    this._seq = 0;
    if (this.dataFile) this._load();
  }

  /* ---------------- persistence ---------------- */
  _load() {
    if (!fs.existsSync(this.dataFile)) return;
    const raw = fs.readFileSync(this.dataFile, 'utf8');
    if (!raw.trim()) return;
    const state = JSON.parse(raw);
    for (const job of state.jobs || []) {
      // Crash recovery: a job left "running" by a dead process is
      // re-queued. This is exactly why delivery is at-least-once.
      if (job.status === 'running') {
        job.status = 'queued';
        job.runAt = now();
        job.recovered = (job.recovered || 0) + 1;
        job.history.push({ at: now(), event: 'recovered-after-crash' });
      }
      this.jobs.set(job.id, job);
      if (job.idempotencyKey) this.idempotency.set(job.idempotencyKey, job.id);
      this._seq = Math.max(this._seq, job.seq || 0);
    }
    for (const s of state.schedules || []) this.schedules.set(s.name, s);
  }

  _persist() {
    if (!this.dataFile) return;
    fs.mkdirSync(path.dirname(this.dataFile), { recursive: true });
    const state = {
      savedAt: new Date().toISOString(),
      jobs: [...this.jobs.values()],
      schedules: [...this.schedules.values()],
    };
    const tmp = `${this.dataFile}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(state, null, 2));
    fs.renameSync(tmp, this.dataFile); // atomic replace
  }

  /* ---------------- handlers & enqueue ---------------- */
  register(type, handler) {
    this.handlers.set(type, handler);
    return this;
  }

  enqueue(type, payload = {}, opts = {}) {
    if (this.shuttingDown) throw new Error('queue is shutting down; not accepting jobs');
    if (!this.handlers.has(type) && !opts.allowUnknownType) {
      throw new Error(`no handler registered for job type "${type}"`);
    }
    if (opts.idempotencyKey && this.idempotency.has(opts.idempotencyKey)) {
      return { job: this.jobs.get(this.idempotency.get(opts.idempotencyKey)), deduplicated: true };
    }
    const job = {
      id: crypto.randomUUID(),
      seq: ++this._seq,
      type,
      payload,
      priority: opts.priority ?? 0, // higher runs first
      status: 'queued', // queued | running | completed | dead
      attempts: 0,
      maxAttempts: opts.maxAttempts ?? 3,
      timeoutMs: opts.timeoutMs ?? 30000,
      idempotencyKey: opts.idempotencyKey || null,
      createdAt: now(),
      runAt: now() + (opts.delayMs ?? 0),
      startedAt: null,
      finishedAt: null,
      waitMs: null,
      runMs: null,
      result: null,
      lastError: null,
      recovered: 0,
      history: [{ at: now(), event: 'enqueued' }],
    };
    this.jobs.set(job.id, job);
    if (job.idempotencyKey) this.idempotency.set(job.idempotencyKey, job.id);
    this._persist();
    this._wake();
    return { job, deduplicated: false };
  }

  /** Recurring job: enqueue `type` every intervalMs until cancelled. */
  schedule(name, type, payload = {}, intervalMs, opts = {}) {
    if (!(intervalMs > 0)) throw new Error('intervalMs must be positive');
    const entry = { name, type, payload, intervalMs, opts, nextRunAt: now() + intervalMs, runs: 0 };
    this.schedules.set(name, entry);
    this._persist();
    return entry;
  }

  unschedule(name) {
    const existed = this.schedules.delete(name);
    if (existed) this._persist();
    return existed;
  }

  _tickSchedules() {
    const t = now();
    for (const s of this.schedules.values()) {
      if (t >= s.nextRunAt) {
        s.nextRunAt = t + s.intervalMs;
        s.runs += 1;
        try {
          this.enqueue(s.type, s.payload, { ...s.opts, idempotencyKey: undefined });
        } catch { /* handler removed / shutting down: skip this tick */ }
      }
    }
  }

  /* ---------------- worker pool ---------------- */
  start() {
    if (this.running) return this;
    this.running = true;
    this.shuttingDown = false;
    this._timer = setInterval(() => this._pump(), this.pollMs);
    if (this._timer.unref) this._timer.unref();
    this._pump();
    return this;
  }

  _wake() { if (this.running) this._pump(); }

  _nextDue() {
    const t = now();
    let best = null;
    for (const job of this.jobs.values()) {
      if (job.status !== 'queued' || job.runAt > t) continue;
      if (!best || job.priority > best.priority ||
          (job.priority === best.priority && job.seq < best.seq)) best = job;
    }
    return best;
  }

  _pump() {
    if (!this.running || this.shuttingDown) return;
    this._tickSchedules();
    while (this.active.size < this.concurrency) {
      const job = this._nextDue();
      if (!job) break;
      const p = this._run(job).finally(() => {
        this.active.delete(job.id);
        this._pump();
      });
      this.active.set(job.id, p);
    }
  }

  _backoffMs(attempt) {
    const exp = Math.min(this.backoffCapMs, this.backoffBaseMs * 2 ** (attempt - 1));
    return Math.round(exp / 2 + this.random() * (exp / 2)); // equal jitter
  }

  async _run(job) {
    const handler = this.handlers.get(job.type);
    job.status = 'running';
    job.attempts += 1;
    job.startedAt = now();
    job.waitMs = job.startedAt - job.createdAt;
    job.history.push({ at: job.startedAt, event: `attempt-${job.attempts}-started` });
    this._persist();
    const t0 = now();
    try {
      if (!handler) throw new Error(`no handler registered for job type "${job.type}"`);
      let timer;
      const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`job timed out after ${job.timeoutMs}ms`)), job.timeoutMs);
      });
      // Note: on timeout the handler itself is not killed (JS cannot kill
      // a promise); the job is failed/retried and the handler's eventual
      // result is ignored. Handlers must tolerate this.
      const result = await Promise.race([
        Promise.resolve().then(() => handler(job.payload, job)),
        timeout,
      ]).finally(() => clearTimeout(timer));
      job.status = 'completed';
      job.result = result ?? null;
      job.lastError = null;
      job.finishedAt = now();
      job.runMs = job.finishedAt - t0;
      job.history.push({ at: job.finishedAt, event: 'completed' });
      this.completedTimestamps.push(job.finishedAt);
    } catch (err) {
      job.runMs = now() - t0;
      job.lastError = String(err && err.message ? err.message : err);
      job.history.push({ at: now(), event: `attempt-${job.attempts}-failed`, error: job.lastError });
      if (job.attempts >= job.maxAttempts) {
        job.status = 'dead'; // dead-letter queue
        job.finishedAt = now();
        job.history.push({ at: job.finishedAt, event: 'dead-lettered' });
      } else {
        job.status = 'queued';
        job.runAt = now() + this._backoffMs(job.attempts);
      }
    }
    this._persist();
  }

  /* ---------------- DLQ ---------------- */
  deadLetters() {
    return [...this.jobs.values()].filter((j) => j.status === 'dead');
  }

  replayDead(id) {
    const job = this.jobs.get(id);
    if (!job) throw new Error(`unknown job ${id}`);
    if (job.status !== 'dead') throw new Error(`job ${id} is ${job.status}, not dead`);
    job.status = 'queued';
    job.attempts = 0;
    job.runAt = now();
    job.finishedAt = null;
    job.history.push({ at: now(), event: 'replayed-from-dlq' });
    this._persist();
    this._wake();
    return job;
  }

  /* ---------------- metrics ---------------- */
  metrics() {
    const jobs = [...this.jobs.values()];
    const by = (s) => jobs.filter((j) => j.status === s).length;
    const completed = jobs.filter((j) => j.status === 'completed');
    const dead = by('dead');
    const terminal = completed.length + dead;
    const waits = completed.map((j) => j.waitMs).filter((v) => v != null).sort((a, b) => a - b);
    const runs = completed.map((j) => j.runMs).filter((v) => v != null).sort((a, b) => a - b);
    const windowMs = 60000;
    const recent = this.completedTimestamps.filter((t) => now() - t <= windowMs).length;
    return {
      syntheticDemoData: true,
      uptimeMs: now() - this.startedAt,
      concurrency: this.concurrency,
      active: this.active.size,
      counts: { queued: by('queued'), running: by('running'), completed: completed.length, dead, total: jobs.length },
      failureRate: terminal ? +(dead / terminal).toFixed(4) : 0,
      throughputPerMinute: recent, // completions in the last 60s
      waitMs: { p50: percentile(waits, 50), p95: percentile(waits, 95), p99: percentile(waits, 99) },
      runMs: { p50: percentile(runs, 50), p95: percentile(runs, 95), p99: percentile(runs, 99) },
      schedules: [...this.schedules.values()].map((s) => ({ name: s.name, type: s.type, intervalMs: s.intervalMs, runs: s.runs })),
    };
  }

  list(filter = {}) {
    return [...this.jobs.values()]
      .filter((j) => !filter.status || j.status === filter.status)
      .sort((a, b) => b.seq - a.seq)
      .slice(0, filter.limit ?? 100);
  }

  /* ---------------- shutdown ---------------- */
  /** Stop taking new work; wait for active jobs (up to timeoutMs). */
  async shutdown(timeoutMs = 5000) {
    this.shuttingDown = true;
    const deadline = now() + timeoutMs;
    while (this.active.size && now() < deadline) await sleep(5);
    const drained = this.active.size === 0;
    this.running = false;
    if (this._timer) clearInterval(this._timer);
    this._persist();
    return { drained, stillActive: this.active.size };
  }
}

module.exports = { JobQueue, sleep, percentile };
