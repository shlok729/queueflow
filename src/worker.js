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

async function processJob(id) {
  const job = await queue.getJob(id);
  if (!job) return; // hash vanished; nothing to run (lease will expire harmlessly)

  // Heartbeat: push the lease forward while we work so a long job isn't mistaken for a
  // crashed one. XX = only update if still present, so we never resurrect a job the
  // scheduler already took back.
  const heartbeat = setInterval(() => {
    redis.zadd('queue:processing', 'XX', Date.now() + LEASE_MS, id).catch(() => {});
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
    // 0 here means our lease was lost and someone else owns the job now; nothing to do.
    await queue.completeJob(id);
  } catch (err) {
    // Exponential backoff: 1s, 2s, 4s ... capped at 30s.
    const delay = Math.min(1000 * 2 ** (job.attempts - 1), 30000);
    const outcome = await queue.failJob(id, Date.now() + delay, err.message);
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
    const id = await queue.claimJob(LEASE_MS);
    if (!id) {
      await new Promise((resolve) => {
        wake = resolve;
        setTimeout(resolve, POLL_INTERVAL_MS);
      });
      continue;
    }
    await processJob(id);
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
