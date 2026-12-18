# QueueFlow

A distributed background-job system built from scratch on **Node.js, Express and Redis** (via `ioredis`). It uses no queue library, only Redis primitives and Lua scripts. Picture an e-commerce checkout: a single order fans out into four independent background jobs (`invoice`, `email`, `inventory`, `analytics`). Invoice and inventory jobs are high priority, email is normal, and analytics is low. QueueFlow accepts these jobs over HTTP and runs them on a pool of workers. A worker that is `SIGKILL`ed mid-job loses nothing, a failing job is retried with backoff and then dead-lettered, and a duplicate request never runs a side effect twice. The load test proves this by killing a worker mid-run and then checking every invariant against Redis.

Stack: CommonJS, ~700 lines, no build step, no TypeScript, no frontend. It runs on Windows, Linux and macOS.

## Architecture

```
                       POST /jobs, GET /jobs/:id, GET /metrics, POST /jobs/:id/retry
 +--------+  HTTP   +-------------+          +-------------------------------------+
 | Client | ------> | Express API | -------> |               Redis                 |
 +--------+         +-------------+  MULTI   |  job:{id}        Hash (job record)  |
                                      + SET   |  queue:high      List \             |
                                      NX      |  queue:normal    List  > ready FIFO |
                                              |  queue:low       List /             |
                                              |  queue:processing ZSET (lease exp.) |
                                              |  queue:delayed    ZSET (retry time) |
                                              |  queue:dlq        List (dead jobs)  |
                                              |  idempotency:*, processed:*  STRING |
                                              |  stats:*          counters          |
                                              +-----^----------------------^--------+
                                         Lua: claim | complete | fail | heartbeat
                                                    |                      | Lua: moveDue
                                           +--------+---------+     +------+---------+
                                           | Workers (xN)     |     | Scheduler      |
                                           | claim -> run ->  |     | expired leases |
                                           | ack, heartbeat   |     | -> ready queue |
                                           +------------------+     | due retries    |
                                                                    | -> ready queue |
                                                                    +----------------+
```

### Job state machine

```
                  claim (Lua)                  complete (Lua)
   PENDING ------------------> PROCESSING ------------------------> COMPLETED
      ^                          |   |
      |   lease expired          |   | fail, attempts < maxRetries
      +--(scheduler: moveDue)----+   v
      |                           DELAYED  (queue:delayed, backoff + jitter)
      |   backoff elapsed            |
      +--(scheduler: moveDue)--------+
                                 |
                                 | fail, attempts >= maxRetries
                                 v
                            DEAD_LETTER  --POST /jobs/:id/retry--> PENDING
```

## Redis data structures and why

| Key | Type | Why this structure |
|---|---|---|
| `job:{id}` | **Hash** | A job record has many fields (status, attempts, timestamps, lastError). A hash allows O(1) partial updates, such as `HSET status` and `HINCRBY attempts`, without rewriting a JSON blob. |
| `queue:high` / `normal` / `low` | **List** | Ready jobs need cheap FIFO. `LPUSH` plus `RPOP` is O(1), and three separate lists give strict priority by checking them in order. |
| `queue:processing` | **Sorted Set** (score = lease expiry, ms) | The scheduler needs "everything whose lease has expired". `ZRANGEBYSCORE -inf now` is O(log N + K). It works like a min-heap keyed by deadline, and a heartbeat is a `ZADD XX` that moves the key. |
| `queue:delayed` | **Sorted Set** (score = next retry, ms) | The same deadline-heap idea for retry backoff. Due jobs are found with a range query instead of a scan. |
| `queue:dlq` | **List** | Dead jobs only need to be appended to and inspected. `LREM` gives an atomic "only one retry request wins". |
| `idempotency:{key}` | **String**, `SET NX EX 86400` | `NX` is an atomic first-writer-wins check, so concurrent duplicate submissions can't both create a job. The 24 h `EX` bounds memory. The value is the original `jobId`, so duplicates get that id back. |
| `processed:{idempotencyKey or id}` | **String**, `SET NX EX 86400` | The side-effect marker. Only the delivery that wins `SET NX` runs the handler, so a re-delivered job skips the effect. |
| `stats:*` | **Counters** (`INCR`) | O(1) metrics: completed, failed, recovered, retried, deduped. |

## Reliability guarantees

- **At-least-once delivery.** A job is leased in `queue:processing` the moment it is popped, in the same Lua script. If a worker dies, the lease expires and the scheduler re-queues the job, so a crash can't lose it. The `processed:*` marker then keeps the side effect from running twice.
- **Atomic Lua claims.** Claim, complete, fail, heartbeat and the scheduler's `moveDue` are each one Lua script. Redis runs a script without interleaving other commands, so pop-and-lease can't be split by a crash, and two schedulers can't move the same job twice.
- **Lease and heartbeat recovery.** The default lease is 10 s (`LEASE_MS`). A worker extends it every `LEASE_MS / 3` while it works, so long jobs aren't mistaken for dead ones. The scheduler recovers jobs whose lease has really expired.
- **Fenced acknowledgements.** `attempts` is a per-delivery fencing token. A stalled worker that wakes up after losing its lease can't complete, fail or extend someone else's delivery.
- **Exponential backoff with jitter.** Retries wait 1 s, 2 s, 4 s and so on, capped at 15 s, plus 0–500 ms of random jitter to avoid a thundering herd.
- **Dead-letter queue.** A job that exhausts `maxRetries` goes to `queue:dlq` with `lastError` preserved. `POST /jobs/:id/retry` revives it.
- **Idempotency.** Submitting the same `idempotencyKey` twice returns the original `jobId` and increments `stats:deduped`.
- **Priority queues.** Workers drain `high`, then `normal`, then `low`. This is strict priority, so sustained high-priority load can starve `low`.
- **Graceful shutdown.** On `SIGINT` or `SIGTERM`, a worker finishes its current job and exits, and the scheduler finishes its current tick.

## Setup and run

Requires Node 18+ and a Redis instance.

```bash
npm install
cp .env.example .env     # on Windows PowerShell: copy .env.example .env
```

**Local Redis**: set `REDIS_URL=redis://localhost:6379` in `.env`.

**Upstash**: create a free Redis database and set `REDIS_URL=rediss://default:<password>@<host>:6379`. `ioredis` enables TLS automatically for `rediss://`. Idle polling defaults to 1000 ms (`POLL_INTERVAL_MS`) to conserve the free-tier command quota.

Run each in its own terminal:

```bash
npm start            # API on :3000   (GET /health)
npm run scheduler    # lease sweeper + retry promoter
npm run worker       # start as many as you like

curl -X POST localhost:3000/jobs -H "content-type: application/json" \
  -d '{"type":"invoice","priority":"high","payload":{"orderId":42},"idempotencyKey":"order-42"}'
curl localhost:3000/metrics
```

Run the chaos test (the default is 200 jobs, to protect free-tier limits):

```bash
node scripts/loadTest.js 1000
```

It flushes only QueueFlow's key prefixes (never `FLUSHALL`) and spawns the server, 1 scheduler and 4 workers with `LEASE_MS=3000` and `POLL_INTERVAL_MS=500`. It submits the jobs 20 at a time, including 2% intentional failures and 10 duplicate idempotency keys. At about 25% completion it `SIGKILL`s one worker, then verifies the invariants.

## Benchmark & Chaos Test Results

Command: `node scripts/loadTest.js 1000` (4 workers, 1 scheduler, 1 worker hard-killed mid-run, Redis over the network).

```
SIGKILLed worker pid 30192 at 251 completed (3 jobs in flight overall)

Invariants
  PASS  Zero lost jobs (completed + dlq === unique)  [980 + 20 vs 1000]
  PASS  Deduplication (stats:deduped === 10, same jobIds)  [deduped=10, id mismatches=0]
  PASS  Side-effect uniqueness (processed:* === completed)  [980 vs 980]
  PASS  DLQ caught intentional failures (dlq === expected)  [20 vs 20]
  PASS  Recovered jobs from killed worker  [recovered=1]

Summary
  Unique jobs              1000
  Duration (s)             74.68
  Throughput (jobs/s)      13.4
  Latency p50 (ms)         27153
  Latency p95 (ms)         64988
  Latency p99 (ms)         67348
  Recovered                1
  Kill -> all finished (s) 60.27

ALL INVARIANTS PASSED
```

## Known Tradeoffs & Next Steps

- **Network latency dominates the numbers above.** Each job costs several Redis round trips (claim, fetch, marker, ack). The simulated handlers take only 20–80 ms, and the submitted jobs wait in the queue behind the 4 workers, so the latency percentiles mostly measure queueing. A local Redis would be much faster. The point of this test is correctness under a crash, not peak throughput. Throughput scales with more workers.
- **Strict priority can starve `low`.** Weighted fair polling would fix that.
- **Fencing is a counter, not a full protocol.** `attempts` guards QueueFlow's own acknowledgements, but it can't stop an external side effect from a stale worker. The `processed:*` marker is set before the handler runs, so a crash between the marker and the effect would skip that effect on re-delivery. A transactional outbox or an idempotent downstream API would close this gap.
- **Next steps.** Redis Streams with consumer groups (`XREADGROUP`, `XAUTOCLAIM`, a built-in pending-entries list) would replace the hand-rolled lease and sweeper. Other ideas are a per-job timeout, Lua scripts that use hash tags for Redis Cluster, and a small metrics dashboard.
