require('dotenv').config();
const { createRedisClient } = require('./config/redis');
const { createQueue } = require('./queue/service');

const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS) || 1000; // keeps Upstash usage low
const BATCH_LIMIT = 100; // bounds how long one Lua call blocks Redis

const redis = createRedisClient();
const queue = createQueue(redis);

let stopping = false;
let wake = null; // lets a signal cut the sleep short

// Each tick does two independent sweeps; both are atomic Lua, so running several
// schedulers at once is safe (a job can only be moved by whoever ZREMs it first).
async function tick() {
  // Expired lease => the worker crashed (or stalled past its heartbeat): re-queue its job.
  const recovered = await queue.moveDue('queue:processing', 'stats:recovered', BATCH_LIMIT);
  // Retry backoff elapsed => put the failed job back on its ready queue.
  const retried = await queue.moveDue('queue:delayed', 'stats:retried', BATCH_LIMIT);
  if (recovered || retried) console.log(`[scheduler] recovered=${recovered} promoted=${retried}`);
}

async function main() {
  console.log(`[scheduler] started (poll=${POLL_INTERVAL_MS}ms)`);
  while (!stopping) {
    try {
      await tick();
    } catch (err) {
      // Don't die on a transient Redis error; ioredis reconnects and the next tick retries.
      console.error('[scheduler] tick failed:', err.message);
    }
    if (stopping) break;
    await new Promise((resolve) => {
      wake = resolve;
      setTimeout(resolve, POLL_INTERVAL_MS);
    });
  }
  await redis.quit();
  console.log('[scheduler] stopped');
  process.exit(0);
}

// Graceful shutdown: finish the current tick (it's atomic Redis calls), then exit.
function shutdown(signal) {
  if (stopping) return;
  console.log(`[scheduler] ${signal} received, stopping...`);
  stopping = true;
  if (wake) wake();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((err) => {
  console.error('[scheduler] fatal', err);
  process.exit(1);
});
