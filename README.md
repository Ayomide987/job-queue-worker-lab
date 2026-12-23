# Job Queue & Worker Lab

**Lab project** by **Ayomide Titus Alonge** (Ibadan, Nigeria) — backend track, portfolio phase 2.
Zero dependencies, Node.js built-ins only. All demo data is **synthetic and labelled**; nothing is really emailed, rendered or resized.

## Problem

Every product eventually needs work done *outside* the request: send the email, generate the report, resize the image, retry the webhook. Doing it inline makes requests slow and failures invisible. A job queue decouples "accept the work" from "do the work", and gives failures somewhere honest to go: retries, then a dead-letter queue a human can inspect and replay.

This lab builds that system from first principles — no Redis, no library — so every guarantee and every limitation is visible in the code.

## Architecture

```
enqueue ──► queued ──► running ──► completed
              ▲            │
              │            ├─ fail, attempts left ─► backoff (exp + jitter) ─► queued
              │            └─ fail, attempts spent ─► dead (DLQ) ─► replay ─► queued
              └─ crash recovery: "running" on reload is re-queued
```

- **`src/queue.js`** — the engine: priority + delayed enqueue, worker pool with a concurrency cap, exponential backoff with equal jitter, per-job timeouts, idempotency keys, recurring schedules, dead-letter queue with replay, graceful shutdown, metrics, and JSON-file persistence with atomic replace (write temp file, rename).
- **`src/handlers.js`** — example job types on synthetic data: `email.send` (mock, with a simulated flaky provider), `report.generate`, `image.resize` (geometry only).
- **`src/server.js`** — dashboard + JSON API (`/api/metrics`, `/api/jobs`, `/api/dead`, `POST /api/jobs`, `POST /api/jobs/:id/replay`, `POST /api/demo`).

## Delivery guarantees — stated precisely

- **At-least-once, not exactly-once.** Retries, timeouts and crash recovery can all run a handler more than once. Handlers must be idempotent; the queue cannot make a non-idempotent handler safe.
- **Idempotency keys dedupe enqueueing** (same key → same job, one execution), which is the correct place to stop duplicate *submissions* — e.g. a double-clicked "send" or a retried HTTP request.
- **Priority is best-effort ordering among due jobs**, not a fairness guarantee; a steady stream of high-priority work can starve low-priority jobs. No ordering guarantee across priorities or retries.
- **Timeouts fail the attempt, they do not kill the handler** — JavaScript cannot kill a promise. The late result is ignored; the handler must tolerate finishing after being abandoned.
- **Crash recovery re-queues `running` jobs** on reload and counts them (`recovered`), because a job interrupted mid-run may or may not have done its side effect. That uncertainty is exactly why the guarantee is at-least-once.

## Features

Priorities · delays · worker pool with concurrency limits · retries with exponential backoff + jitter · dead-letter queue + replay · idempotency keys · job timeouts · scheduled/recurring jobs · graceful shutdown (drains active work, rejects new) · persistence with crash-recovery reload · metrics: counts by status, throughput/minute, wait & run latency p50/p95/p99, failure rate · dashboard + API.

## How to run

```bash
npm test        # 13 tests
npm start       # dashboard + API on http://127.0.0.1:4182
```

Then click **Seed synthetic demo jobs** — one email succeeds after a retry, a report and an image job complete, and one doomed email dead-letters so you can see the DLQ. State persists to `data/jobs.json` (gitignored); delete it to reset.

Enqueue via API:

```bash
curl -X POST localhost:4182/api/jobs -H 'content-type: application/json' \
  -d '{"type":"email.send","payload":{"to":"demo@example.invalid","failTimes":1},"options":{"priority":5,"idempotencyKey":"demo-1"}}'
```

## Tests — actually run

`npm test` → **13 passed, 0 failed**, covering: priority order, delay enforcement, retry → DLQ → replay, flaky-handler recovery, idempotency dedupe, timeout dead-lettering, concurrency cap never exceeded, persistence across restart, crash-recovery re-queue, recurring schedules, metrics math (failure rate, percentiles, throughput), graceful shutdown drain, unknown-type rejection.

Smoke-verified live: seeded 4 synthetic jobs → 3 completed, 1 dead, failure rate 0.25, dashboard HTTP 200, then stopped.

## Limitations (honest)

- **Single process, single node.** The JSON file is not safe for concurrent writers; there is no distributed locking, leader election or cross-machine worker fleet.
- **Polling, not push** (10 ms tick): fine for a lab, wasteful at scale.
- **No auth** on the API/dashboard; binds localhost only. Payloads are stored as-is — no encryption, no PII policy.
- **Metrics are in-memory windows**, lost on restart except job history; percentiles cover completed jobs held in memory.
- **Schedules are interval-based**, not cron expressions, and missed ticks during downtime are not caught up.

## Production next steps

Move the broker to **Redis + BullMQ** (or SQS / Cloud Tasks) for multi-worker durability, keep this lab's semantics (idempotency keys, DLQ + replay, backoff policy, timeout discipline), add: authenticated API, per-tenant rate limits, structured logging + tracing per job, alerting on DLQ depth and oldest-queued age, and a retention/archival policy for completed jobs.

## Interview talking points

- Why at-least-once + idempotent handlers beats pretending exactly-once exists.
- Where idempotency belongs (enqueue boundary) vs where it cannot help (side effects already performed).
- Backoff with jitter: why equal jitter, and what thundering-herd problem it prevents.
- Timeout semantics in a single-threaded runtime — abandoning vs killing work.
- Crash recovery design: what "running" on disk really means, and why re-queue is the only honest choice.
- DLQ as an operational tool: replay after fixing the cause, never blind auto-replay.
