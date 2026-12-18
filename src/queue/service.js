const crypto = require('crypto');
const lua = require('./lua');

const PRIORITIES = ['high', 'normal', 'low'];
const STATS = ['completed', 'failed', 'recovered', 'retried', 'deduped'];
const DAY_SECONDS = 86400;

function validationError(message) {
  const err = new Error(message);
  err.status = 400;
  return err;
}

// Binds the Lua scripts + helpers to one Redis connection.
function createQueue(redis) {
  // defineCommand uses EVALSHA under the hood (script sent once, then cached by hash).
  redis.defineCommand('claimJob', { numberOfKeys: 4, lua: lua.CLAIM_JOB_SCRIPT });
  redis.defineCommand('completeJob', { numberOfKeys: 2, lua: lua.COMPLETE_JOB_SCRIPT });
  redis.defineCommand('failJob', { numberOfKeys: 4, lua: lua.FAIL_JOB_SCRIPT });
  redis.defineCommand('heartbeat', { numberOfKeys: 1, lua: lua.HEARTBEAT_SCRIPT });
  redis.defineCommand('moveDue', { numberOfKeys: 2, lua: lua.MOVE_DUE_SCRIPT });
  redis.defineCommand('requeueDlq', { numberOfKeys: 1, lua: lua.REQUEUE_DLQ_SCRIPT });

  async function enqueueJob({ type, payload = {}, priority = 'normal', maxRetries = 3, idempotencyKey } = {}) {
    if (typeof type !== 'string' || !type) throw validationError('type is required');
    if (!PRIORITIES.includes(priority)) throw validationError('priority must be high, normal or low');
    if (!Number.isInteger(maxRetries) || maxRetries < 0) throw validationError('maxRetries must be an integer >= 0');
    if (idempotencyKey !== undefined && (typeof idempotencyKey !== 'string' || !idempotencyKey)) {
      throw validationError('idempotencyKey must be a non-empty string');
    }

    const jobId = crypto.randomUUID();

    if (idempotencyKey) {
      // SET NX is the atomic "first writer wins" check: concurrent duplicate
      // requests can't both create a job. Loop because the winner's key could
      // expire between our failed SET and our GET (then we just try again).
      for (;;) {
        const won = await redis.set(`idempotency:${idempotencyKey}`, jobId, 'EX', DAY_SECONDS, 'NX');
        if (won) break;
        const existingId = await redis.get(`idempotency:${idempotencyKey}`);
        if (existingId) {
          await redis.incr('stats:deduped');
          return { jobId: existingId, deduplicated: true };
        }
      }
    }

    // Hash + list push in one MULTI so a job is never in the queue without its data.
    // (A crash between the SET above and this exec leaves a dangling idempotency key
    // for up to 24h — accepted trade-off to keep this a simple pipeline.)
    const now = Date.now();
    await redis
      .multi()
      .hset(`job:${jobId}`, {
        id: jobId,
        type,
        payload: JSON.stringify(payload),
        status: 'PENDING',
        priority,
        attempts: 0,
        maxRetries,
        idempotencyKey: idempotencyKey || '',
        createdAt: now,
        updatedAt: now,
      })
      .lpush(`queue:${priority}`, jobId)
      .exec();

    return { jobId, deduplicated: false };
  }

  async function getJob(id) {
    const raw = await redis.hgetall(`job:${id}`);
    if (!raw.id) return null; // HGETALL on a missing key returns {}
    const num = (v) => (v === undefined || v === '' ? null : Number(v));
    return {
      ...raw,
      payload: JSON.parse(raw.payload || '{}'),
      attempts: num(raw.attempts),
      maxRetries: num(raw.maxRetries),
      createdAt: num(raw.createdAt),
      startedAt: num(raw.startedAt),
      completedAt: num(raw.completedAt),
      updatedAt: num(raw.updatedAt),
    };
  }

  // Returns true if requeued, false if the job wasn't in the DLQ.
  async function requeueDlqJob(id) {
    return (await redis.requeueDlq('queue:dlq', id, Date.now())) === 1;
  }

  async function getMetrics() {
    const p = redis.pipeline();
    PRIORITIES.forEach((q) => p.llen(`queue:${q}`));
    p.zcard('queue:processing').zcard('queue:delayed').llen('queue:dlq');
    STATS.forEach((s) => p.get(`stats:${s}`));
    const res = (await p.exec()).map(([err, v]) => {
      if (err) throw err;
      return v;
    });
    const names = [...PRIORITIES, 'processing', 'delayed', 'dlq'];
    const queues = Object.fromEntries(names.map((n, i) => [n, res[i]]));
    const stats = Object.fromEntries(STATS.map((s, i) => [s, Number(res[names.length + i] || 0)]));
    return { queues, stats };
  }

  // Thin wrappers so callers don't need to remember key order.
  // claimJob resolves to { id, attempt } or null; `attempt` is the fencing token that
  // complete/fail/heartbeat must present to prove they still own this delivery.
  const claimJob = async (leaseMs) => {
    const r = await redis.claimJob('queue:high', 'queue:normal', 'queue:low', 'queue:processing', Date.now(), leaseMs);
    return r ? { id: r[0], attempt: Number(r[1]) } : null;
  };
  const completeJob = (id, attempt) =>
    redis.completeJob('queue:processing', 'stats:completed', id, Date.now(), attempt);
  const failJob = (id, attempt, nextRunAt, errorMessage) =>
    redis.failJob('queue:processing', 'queue:delayed', 'queue:dlq', 'stats:failed',
      id, nextRunAt, errorMessage, Date.now(), attempt);
  const heartbeat = async (id, attempt, leaseMs) =>
    (await redis.heartbeat('queue:processing', id, Date.now() + leaseMs, attempt)) === 1;
  // source = 'queue:processing' (expired leases) or 'queue:delayed' (due retries)
  const moveDue = (source, counterKey, limit = 100) => redis.moveDue(source, counterKey, Date.now(), limit);

  return { enqueueJob, getJob, requeueDlqJob, getMetrics, claimJob, completeJob, failJob, heartbeat, moveDue };
}

module.exports = { createQueue };
