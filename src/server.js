require('dotenv').config();
const express = require('express');
const { createRedisClient } = require('./config/redis');

const app = express();
const redis = createRedisClient();
app.use(express.json());

app.get('/health', async (req, res) => {
  try {
    res.json({ status: 'ok', redis: await redis.ping() });
  } catch (err) {
    res.status(503).json({ status: 'error' });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`[server] listening on :${PORT}`));
