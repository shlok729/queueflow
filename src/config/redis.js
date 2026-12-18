const Redis = require('ioredis');

// Factory so the API, workers and scheduler can each own a connection
// (blocking/long-running commands shouldn't share a socket with the API).
function createRedisClient() {
  // ioredis picks TLS automatically for rediss:// URLs (e.g. Upstash).
  const client = new Redis(process.env.REDIS_URL, {
    // Back off 50ms per attempt, capped at 2s, and retry forever so a
    // Redis blip doesn't kill the process.
    retryStrategy: (times) => Math.min(times * 50, 2000),
    maxRetriesPerRequest: null,
  });

  client.on('connect', () => console.log('[redis] connected'));
  client.on('reconnecting', () => console.log('[redis] reconnecting...'));
  // Without an 'error' listener, EventEmitter would throw and crash Node.
  client.on('error', (err) => console.error('[redis] error:', err.message));

  return client;
}

module.exports = { createRedisClient };
