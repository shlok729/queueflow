// Atomic Lua scripts. Redis runs a script start-to-finish with no other command
// interleaved, so each one is a tiny "transaction" that can't race with other
// workers, the scheduler, or the API.
//
// Lua KEYS/ARGV are 1-indexed. Job hashes (`job:{id}`) and priority lists are
// built inside the script because their names depend on data read mid-script;
// that's fine on a single Redis (incl. Upstash) but would need hash tags on a cluster.

// KEYS: 1 queue:high, 2 queue:normal, 3 queue:low, 4 queue:processing
// ARGV: 1 now(ms), 2 leaseMs
// Pop + lease + status change in ONE step: if we popped in one command and
// leased in another, a crash between them would lose the job forever.
const CLAIM_JOB_SCRIPT = `
for i = 1, 3 do
  local id = redis.call('RPOP', KEYS[i])
  if id then
    local jobKey = 'job:' .. id
    redis.call('ZADD', KEYS[4], tonumber(ARGV[1]) + tonumber(ARGV[2]), id)
    redis.call('HSET', jobKey, 'status', 'PROCESSING', 'startedAt', ARGV[1], 'updatedAt', ARGV[1])
    redis.call('HINCRBY', jobKey, 'attempts', 1)
    return id
  end
end
return false
`;

// KEYS: 1 queue:processing, 2 stats:completed
// ARGV: 1 jobId, 2 now(ms)
// ZREM doubles as an ownership check: if the lease already expired and the
// scheduler re-queued the job, it's no longer here, so a slow "zombie" worker
// can't overwrite state that now belongs to the new delivery. Returns 1 / 0.
const COMPLETE_JOB_SCRIPT = `
if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call('HSET', 'job:' .. ARGV[1], 'status', 'COMPLETED', 'completedAt', ARGV[2], 'updatedAt', ARGV[2])
redis.call('INCR', KEYS[2])
return 1
`;

// KEYS: 1 queue:processing, 2 queue:delayed, 3 queue:dlq, 4 stats:retried, 5 stats:failed
// ARGV: 1 jobId, 2 nextRunAt(ms), 3 error message, 4 now(ms)
// Same ownership check as COMPLETE. The retry-vs-DLQ decision reads attempts
// inside the script so it can't use a stale value. Returns 'DELAYED' | 'DEAD_LETTER' | nil.
const FAIL_JOB_SCRIPT = `
if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return false end
local jobKey = 'job:' .. ARGV[1]
local attempts = tonumber(redis.call('HGET', jobKey, 'attempts')) or 0
local maxRetries = tonumber(redis.call('HGET', jobKey, 'maxRetries')) or 0
if attempts < maxRetries then
  redis.call('HSET', jobKey, 'status', 'DELAYED', 'lastError', ARGV[3], 'updatedAt', ARGV[4])
  redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), ARGV[1])
  redis.call('INCR', KEYS[4])
  return 'DELAYED'
end
redis.call('HSET', jobKey, 'status', 'DEAD_LETTER', 'lastError', ARGV[3], 'updatedAt', ARGV[4])
redis.call('LPUSH', KEYS[3], ARGV[1])
redis.call('INCR', KEYS[5])
return 'DEAD_LETTER'
`;

// KEYS: 1 source zset (queue:processing for expired leases, queue:delayed for retries), 2 counter key
// ARGV: 1 now(ms), 2 limit
// ZREM before LPUSH, in one script: two schedulers running at once can never
// move the same job twice (the second sees it already gone). Returns count moved.
const MOVE_DUE_SCRIPT = `
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local moved = 0
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local jobKey = 'job:' .. id
  local priority = redis.call('HGET', jobKey, 'priority')
  if priority then
    redis.call('HSET', jobKey, 'status', 'PENDING', 'updatedAt', ARGV[1])
    redis.call('LPUSH', 'queue:' .. priority, id)
    moved = moved + 1
  end
end
if moved > 0 then redis.call('INCRBY', KEYS[2], moved) end
return moved
`;

// KEYS: 1 queue:dlq
// ARGV: 1 jobId, 2 now(ms)
// LREM is the guard: only one concurrent retry request can win, and the job is
// never "in neither place" if we crash, since removal and requeue are one step.
const REQUEUE_DLQ_SCRIPT = `
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then return 0 end
local jobKey = 'job:' .. ARGV[1]
local priority = redis.call('HGET', jobKey, 'priority') or 'normal'
redis.call('HSET', jobKey, 'status', 'PENDING', 'attempts', 0, 'updatedAt', ARGV[2])
redis.call('LPUSH', 'queue:' .. priority, ARGV[1])
return 1
`;

module.exports = {
  CLAIM_JOB_SCRIPT,
  COMPLETE_JOB_SCRIPT,
  FAIL_JOB_SCRIPT,
  MOVE_DUE_SCRIPT,
  REQUEUE_DLQ_SCRIPT,
};
