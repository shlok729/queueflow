require('dotenv').config();
const crypto = require('crypto');
const { createRedisClient } = require('./config/redis');
const { createQueue } = require('./queue/service');

const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS) || 1000; // idle sleep; keeps Upstash usage low
const LEASE_MS = Number(process.env.LEASE_MS) || 10000;
const WORKER_ID = `${process.pid}-${crypto.randomBytes(3).toString('hex')}`;

const redis = createRedisClient();
const queue = createQueue(redis);

const sleepMs = (ms) => new Promise((r) => setTimeout(r, ms));
const simulate = (min, max) => sleepMs(min + Math.random() * (max - min));

// Fake e-commerce side effects. simulateFail lets tests exercise retry/DLQ paths.
const handlers = {
  invoice: (p) => simulate(20, 80),
  email: (p) => simulate(20, 80),
  inventory: (p) => simulate(20, 80),
  analytics: (p) => simulate(20, 80),
};

async function runHandler(job) {
  const handler = handlers[job.type];
  if (!handler) throw new Error(`unknown job type: ${job.type}`);
  if (job.payload.simulateFail === true) {
    await simulate(20, 80);
    throw new Error('simulated failure');
  }
  await handler(job.payload);
}

async function processJob(id, attempt) {
  const job = await queue.getJob(id);
  if (!job) return; // hash vanished; nothing to run (lease will expire harmlessly)

  // Heartbeat: push the lease forward while we work so a long job isn't mistaken for a
  // crashed one. Fenced by `attempt`: if we lost the job we can't extend (or resurrect)
  // the new owner's lease, and we stop beating.
  const heartbeat = setInterval(async () => {
    try {
      if (!(await queue.heartbeat(id, attempt, LEASE_MS))) clearInterval(heartbeat);
    } catch (e) { /* transient Redis error: next tick retries */ }
  }, LEASE_MS / 3);

  const processedKey = `processed:${job.idempotencyKey || job.id}`;
  try {
    // At-most-once: only the first delivery wins this SET NX; a re-delivery (e.g. after
    // a lease expiry or a crash post-side-effect) skips the side effect and just completes.
    const first = await redis.set(processedKey, WORKER_ID, 'EX', 86400, 'NX');
    if (first) {
      try {
        await runHandler(job);
      } catch (err) {
        // The effect did NOT happen, so release the marker or the retry would be skipped.
        await redis.del(processedKey);
        throw err;
      }
    } else {
      console.log(`[${WORKER_ID}] ${id} already processed, skipping side effect`);
    }
    // 0 here means our lease was lost (fenced out by the attempt token); the new owner's
    // delivery is untouched, and processed:{key} already guarantees the effect ran once.
    await queue.completeJob(id, attempt);
  } catch (err) {
    // Exponential backoff 1s, 2s, 4s ... capped at 15s, plus 0-500ms jitter so jobs that
    // failed together don't all retry in the same instant (thundering herd).
    const delay = Math.min(1000 * 2 ** (attempt - 1), 15000) + Math.floor(Math.random() * 500);
    const outcome = await queue.failJob(id, attempt, Date.now() + delay, err.message);
    console.log(`[${WORKER_ID}] ${id} failed (${err.message}) -> ${outcome}`);
  } finally {
    clearInterval(heartbeat);
  }
}

let stopping = false;
let wake = null; // lets a signal cut the idle sleep short

async function main() {
  console.log(`[${WORKER_ID}] started (poll=${POLL_INTERVAL_MS}ms lease=${LEASE_MS}ms)`);
  while (!stopping) {
    const claim = await queue.claimJob(LEASE_MS);
    if (!claim) {
      await new Promise((resolve) => {
        wake = resolve;
        setTimeout(resolve, POLL_INTERVAL_MS);
      });
      continue;
    }
    await processJob(claim.id, claim.attempt);
  }
  await redis.quit();
  console.log(`[${WORKER_ID}] stopped`);
  process.exit(0);
}

// Graceful shutdown: flag the loop; the active job (if any) finishes first.
function shutdown(signal) {
  if (stopping) return;
  console.log(`[${WORKER_ID}] ${signal} received, finishing current job...`);
  stopping = true;
  if (wake) wake();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((err) => {
  console.error(`[${WORKER_ID}] fatal`, err);
  process.exit(1);
});
