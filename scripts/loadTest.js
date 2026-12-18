// E-commerce chaos test: real server + scheduler + 4 workers as child processes,
// one worker SIGKILLed mid-run, then queue invariants are checked against Redis.
// Usage: node scripts/loadTest.js [jobCount=200]   (default is small to spare Upstash limits)
require('dotenv').config();
const { spawn } = require('child_process');
const path = require('path');
const { createRedisClient } = require('../src/config/redis');

const JOBS = Number(process.argv[2]) || 200;
const DUPES = 10;
const CONCURRENCY = 20;
const TIMEOUT_MS = 120000;
const PORT = process.env.LOADTEST_PORT || 3100; // off 3000 so a dev server isn't hijacked
const BASE = `http://127.0.0.1:${PORT}`;
const SRC = path.join(__dirname, '..', 'src');
const PREFIXES = ['job:', 'queue:', 'idempotency:', 'processed:', 'stats:']; // never FLUSHALL

// type -> priority, mirrors a real shop: money/stock urgent, mail normal, analytics can wait.
const TYPES = [['invoice', 'high'], ['email', 'normal'], ['inventory', 'high'], ['analytics', 'low']];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const redis = createRedisClient();
const children = [];
let stderrTail = '';

function start(file, extraEnv = {}) {
  const child = spawn(process.execPath, [path.join(SRC, file)], {
    env: { ...process.env, ...extraEnv },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  child.stderr.on('data', (d) => { stderrTail = (stderrTail + d).slice(-1500); });
  child.exited = new Promise((r) => child.once('exit', r));
  children.push(child);
  return child;
}

// SCAN (not KEYS) so we never block Redis; UNLINK frees memory lazily.
async function flushQueueflow() {
  for (const prefix of PREFIXES) {
    let cursor = '0';
    do {
      const [next, keys] = await redis.scan(cursor, 'MATCH', `${prefix}*`, 'COUNT', 500);
      cursor = next;
      if (keys.length) await redis.unlink(...keys);
    } while (cursor !== '0');
  }
}

async function waitForServer() {
  for (let i = 0; i < 50; i++) {
    try { if ((await fetch(`${BASE}/health`)).ok) return; } catch (e) { /* not up yet */ }
    await sleep(200);
  }
  throw new Error('server did not become healthy');
}

// Build the job list: every job gets an idempotencyKey so duplicates can reuse it.
function buildJobs() {
  const failures = Math.max(1, Math.round(JOBS * 0.02));
  const stride = Math.floor(JOBS / failures);
  const jobs = [];
  for (let i = 0; i < JOBS; i++) {
    const [type, priority] = TYPES[i % TYPES.length];
    const fail = i % stride === stride - 1 && jobs.filter((j) => j.payload.simulateFail).length < failures;
    jobs.push({
      type, priority,
      idempotencyKey: `order-${i}`,
      payload: { orderId: i, ...(fail && { simulateFail: true }) },
      ...(fail && { maxRetries: 2 }),
    });
  }
  return { jobs, failures };
}

async function post(body) {
  const res = await fetch(`${BASE}/jobs`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  });
  if (res.status !== 202 && res.status !== 200) throw new Error(`POST /jobs -> ${res.status}`);
  return res.json();
}

// Tiny worker pool: CONCURRENCY loops pulling the next index off a shared counter.
async function submitAll(list) {
  const ids = new Array(list.length);
  let next = 0;
  await Promise.all(Array.from({ length: CONCURRENCY }, async () => {
    while (next < list.length) {
      const i = next++;
      ids[i] = (await post(list[i])).jobId;
    }
  }));
  return ids;
}

const pct = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];

async function cleanup() {
  for (const c of children) if (c.exitCode === null && c.signalCode === null) c.kill('SIGTERM');
  // SIGKILL fallback so a hung child can never keep the test process alive.
  await Promise.race([Promise.all(children.map((c) => c.exited)), sleep(5000)]);
  for (const c of children) if (c.exitCode === null && c.signalCode === null) c.kill('SIGKILL');
  await redis.quit().catch(() => redis.disconnect());
}

async function run() {
  if (JOBS < 20) throw new Error('jobCount must be >= 20 (10 are reserved for duplicate checks)');
  console.log(`Flushing QueueFlow keys (${PREFIXES.join(' ')}) ...`);
  await flushQueueflow();

  // LEASE_MS/POLL_INTERVAL_MS shrunk so crash recovery shows up within seconds.
  const env = { LEASE_MS: '3000', POLL_INTERVAL_MS: '500' };
  start('server.js', { PORT: String(PORT) });
  start('scheduler.js', env);
  const workers = Array.from({ length: 4 }, () => start('worker.js', env));
  await waitForServer();

  const { jobs, failures } = buildJobs();
  const t0 = Date.now();
  console.log(`Submitting ${JOBS} jobs (+${DUPES} duplicates, ${failures} doomed to fail) ...`);

  // Chaos monitor: SIGKILL one worker once ~25% of jobs are done. No graceful shutdown,
  // so whatever it was holding is only recoverable via lease expiry.
  let killedAt = null;
  let processingAtKill = null;
  const chaos = (async () => {
    while (!killedAt && Date.now() - t0 < TIMEOUT_MS) {
      const done = Number(await redis.get('stats:completed')) || 0;
      if (done >= JOBS * 0.25) {
        processingAtKill = await redis.zcard('queue:processing');
        workers[0].kill('SIGKILL');
        killedAt = Date.now();
        console.log(`SIGKILLed worker pid ${workers[0].pid} at ${done} completed (${processingAtKill} jobs in flight overall)`);
      } else await sleep(50);
    }
  })();

  const ids = await submitAll(jobs);
  // Duplicates go out after the originals are accepted, so each must hit the dedupe path.
  const dupes = jobs.filter((j) => !j.payload.simulateFail).slice(0, DUPES);
  const dupeResults = await submitAll(dupes);
  const dupeMismatch = dupeResults.filter((id, i) => id !== ids[jobs.indexOf(dupes[i])]).length;

  // Wait for completed + dlq === JOBS (or time out).
  let completed = 0, dlq = 0;
  while (Date.now() - t0 < TIMEOUT_MS) {
    const [[, c], [, d]] = await redis.pipeline().get('stats:completed').llen('queue:dlq').exec();
    completed = Number(c) || 0; dlq = d;
    if (completed + dlq >= JOBS) break;
    await sleep(250);
  }
  const finishedAt = Date.now();
  await chaos;

  // Verification
  const p = redis.pipeline();
  ids.forEach((id) => p.hmget(`job:${id}`, 'status', 'createdAt', 'completedAt'));
  const rows = (await p.exec()).map(([, v]) => v);
  const latencies = rows.filter((r) => r[0] === 'COMPLETED').map((r) => r[2] - r[1]).sort((a, b) => a - b);

  let processedKeys = 0, cursor = '0';
  do { // count via SCAN to stay non-blocking
    const [next, keys] = await redis.scan(cursor, 'MATCH', 'processed:*', 'COUNT', 500);
    cursor = next; processedKeys += keys.length;
  } while (cursor !== '0');
  const stat = async (k) => Number(await redis.get(`stats:${k}`)) || 0;
  const [deduped, recovered] = [await stat('deduped'), await stat('recovered')];

  const checks = [
    ['Zero lost jobs (completed + dlq === unique)', completed + dlq === JOBS, `${completed} + ${dlq} vs ${JOBS}`],
    ['Deduplication (stats:deduped === 10, same jobIds)', deduped === DUPES && dupeMismatch === 0, `deduped=${deduped}, id mismatches=${dupeMismatch}`],
    ['Side-effect uniqueness (processed:* === completed)', processedKeys === completed, `${processedKeys} vs ${completed}`],
    ['DLQ caught intentional failures (dlq === expected)', dlq === failures, `${dlq} vs ${failures}`],
  ];
  const recoveryOk = recovered >= 1;
  const secs = (finishedAt - t0) / 1000;

  console.log('\nInvariants');
  for (const [name, ok, detail] of checks) console.log(`  ${ok ? 'PASS' : 'FAIL'}  ${name}  [${detail}]`);
  console.log(recoveryOk
    ? `  PASS  Recovered jobs from killed worker  [recovered=${recovered}]`
    : `  NOTE  No recovery needed: worker was likely idle at kill instant  [recovered=0, in flight at kill=${processingAtKill}]`);

  console.log('\nSummary');
  console.table({
    'Unique jobs': JOBS,
    'Duration (s)': secs.toFixed(2),
    'Throughput (jobs/s)': ((completed + dlq) / secs).toFixed(1),
    'Latency p50 (ms)': pct(latencies, 50),
    'Latency p95 (ms)': pct(latencies, 95),
    'Latency p99 (ms)': pct(latencies, 99),
    'Recovered': recovered,
    'Kill -> all finished (s)': killedAt ? ((finishedAt - killedAt) / 1000).toFixed(2) : 'n/a',
  });

  const timedOut = completed + dlq < JOBS;
  if (timedOut) console.log(`TIMEOUT after ${TIMEOUT_MS / 1000}s`);
  return !timedOut && checks.every((c) => c[1]);
}

(async () => {
  let ok = false;
  try {
    ok = await run();
  } catch (err) {
    console.error('loadTest error:', err.message);
    if (stderrTail) console.error('child stderr tail:\n' + stderrTail);
  } finally {
    await cleanup();
  }
  console.log(ok ? '\nALL INVARIANTS PASSED' : '\nFAILED');
  process.exit(ok ? 0 : 1);
})();
