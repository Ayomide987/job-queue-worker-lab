'use strict';
/** Dashboard + JSON API for the Job Queue & Worker Lab. Zero dependencies. */
const http = require('node:http');
const path = require('node:path');
const { JobQueue } = require('./queue');
const { registerExampleHandlers } = require('./handlers');

const PORT = Number(process.env.PORT || 4182);
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, '..', 'data', 'jobs.json');

const queue = registerExampleHandlers(new JobQueue({ dataFile: DATA_FILE, concurrency: 4 }));
queue.start();

const DASHBOARD = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Job Queue & Worker Lab — Ayomide Titus Alonge</title>
<style>body{font-family:system-ui,sans-serif;margin:2rem;background:#0f172a;color:#e2e8f0}h1{font-size:1.4rem}
.card{background:#1e293b;border-radius:12px;padding:1rem;margin:1rem 0}button{background:#2563eb;color:#fff;border:0;padding:.6rem 1rem;border-radius:8px;cursor:pointer}
table{width:100%;border-collapse:collapse;font-size:.85rem}td,th{padding:.4rem;border-bottom:1px solid #334155;text-align:left}
.badge{padding:.1rem .5rem;border-radius:99px;background:#334155}.dead{background:#991b1b}.completed{background:#166534}.running{background:#854d0e}
small{color:#94a3b8}</style></head><body>
<h1>Job Queue &amp; Worker Lab</h1>
<p><small>Lab project by Ayomide Titus Alonge · synthetic demo data only · at-least-once delivery</small></p>
<div class="card"><button onclick="seed()">Seed synthetic demo jobs</button> <span id="metrics"></span></div>
<div class="card"><table><thead><tr><th>Type</th><th>Status</th><th>Priority</th><th>Attempts</th><th>Wait</th><th>Run</th><th>Last error / result</th></tr></thead>
<tbody id="jobs"></tbody></table></div>
<script>
async function seed(){await fetch('/api/demo',{method:'POST'});refresh()}
async function refresh(){
  const m=await (await fetch('/api/metrics')).json();
  document.getElementById('metrics').textContent=
    ' queued '+m.counts.queued+' · running '+m.counts.running+' · completed '+m.counts.completed+
    ' · dead '+m.counts.dead+' · failure rate '+(m.failureRate*100)+'% · throughput/min '+m.throughputPerMinute+
    ' · wait p95 '+(m.waitMs.p95??'–')+'ms · run p95 '+(m.runMs.p95??'–')+'ms';
  const jobs=await (await fetch('/api/jobs?limit=30')).json();
  document.getElementById('jobs').innerHTML=jobs.map(j=>'<tr><td>'+j.type+'</td><td><span class="badge '+j.status+'">'+j.status+
    '</span></td><td>'+j.priority+'</td><td>'+j.attempts+'/'+j.maxAttempts+'</td><td>'+(j.waitMs??'–')+'ms</td><td>'+(j.runMs??'–')+
    'ms</td><td>'+(j.lastError||JSON.stringify(j.result||''))+'</td></tr>').join('');
}
refresh();setInterval(refresh,1500);
</script></body></html>`;

function send(res, code, body, type = 'application/json') {
  const data = type === 'application/json' ? JSON.stringify(body) : body;
  res.writeHead(code, { 'content-type': type });
  res.end(data);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (c) => { raw += c; if (raw.length > 1e6) reject(new Error('body too large')); });
    req.on('end', () => {
      if (!raw) return resolve({});
      try { resolve(JSON.parse(raw)); } catch { reject(new Error('invalid JSON')); }
    });
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost');
  try {
    if (req.method === 'GET' && url.pathname === '/') return send(res, 200, DASHBOARD, 'text/html; charset=utf-8');
    if (req.method === 'GET' && url.pathname === '/api/health') return send(res, 200, { ok: true, synthetic: true });
    if (req.method === 'GET' && url.pathname === '/api/metrics') return send(res, 200, queue.metrics());
    if (req.method === 'GET' && url.pathname === '/api/jobs') {
      return send(res, 200, queue.list({ status: url.searchParams.get('status') || undefined, limit: Number(url.searchParams.get('limit') || 100) }));
    }
    if (req.method === 'GET' && url.pathname === '/api/dead') return send(res, 200, queue.deadLetters());
    if (req.method === 'POST' && url.pathname === '/api/jobs') {
      const body = await readBody(req);
      const { job, deduplicated } = queue.enqueue(body.type, body.payload || {}, body.options || {});
      return send(res, deduplicated ? 200 : 201, { id: job.id, status: job.status, deduplicated });
    }
    const replay = url.pathname.match(/^\/api\/jobs\/([\w-]+)\/replay$/);
    if (req.method === 'POST' && replay) {
      const job = queue.replayDead(replay[1]);
      return send(res, 200, { id: job.id, status: job.status });
    }
    if (req.method === 'POST' && url.pathname === '/api/demo') {
      const seeded = [];
      seeded.push(queue.enqueue('email.send', { to: 'demo@example.invalid', failTimes: 1 }, { priority: 5 }).job.id);
      seeded.push(queue.enqueue('report.generate', { rows: 2000 }, { priority: 1 }).job.id);
      seeded.push(queue.enqueue('image.resize', { width: 3840, height: 2160, maxWidth: 1200 }).job.id);
      seeded.push(queue.enqueue('email.send', { to: 'demo@example.invalid', failTimes: 99 }, { maxAttempts: 2 }).job.id); // -> DLQ
      return send(res, 201, { synthetic: true, seeded });
    }
    return send(res, 404, { error: 'not found' });
  } catch (err) {
    return send(res, 400, { error: String(err.message || err) });
  }
});

if (require.main === module) {
  server.listen(PORT, '127.0.0.1', () => {
    console.log(`Job Queue & Worker Lab: http://127.0.0.1:${PORT} (synthetic demo data)`);
  });
  const stop = async () => { await queue.shutdown(5000); server.close(() => process.exit(0)); };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
}

module.exports = { server, queue };
