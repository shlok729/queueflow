require('dotenv').config();
const express = require('express');
const { createRedisClient } = require('./config/redis');
const { createQueue } = require('./queue/service');
const jobsRouter = require('./routes/jobs');

const app = express();
const redis = createRedisClient();
const queue = createQueue(redis);
app.use(express.json());

app.get('/health', async (req, res) => {
  try {
    res.json({ status: 'ok', redis: await redis.ping() });
  } catch (err) {
    res.status(503).json({ status: 'error' });
  }
});

app.use(jobsRouter(queue));

// Validation errors carry status 400; malformed JSON bodies come with their own status.
app.use((err, req, res, next) => {
  const status = err.status || 500;
  if (status === 500) console.error('[server]', err);
  res.status(status).json({ error: status === 500 ? 'internal error' : err.message });
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`[server] listening on :${PORT}`));
