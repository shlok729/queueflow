const express = require('express');

module.exports = function jobsRouter(queue) {
  const router = express.Router();

  // Express 5 forwards rejected async handlers to the error middleware itself.
  router.post('/jobs', async (req, res) => {
    const { jobId, deduplicated } = await queue.enqueueJob(req.body || {});
    res.status(deduplicated ? 200 : 202).json({ jobId, deduplicated });
  });

  router.get('/jobs/:id', async (req, res) => {
    const job = await queue.getJob(req.params.id);
    if (!job) return res.status(404).json({ error: 'job not found' });
    res.json(job);
  });

  router.post('/jobs/:id/retry', async (req, res) => {
    const job = await queue.getJob(req.params.id);
    if (!job) return res.status(404).json({ error: 'job not found' });
    if (!(await queue.requeueDlqJob(req.params.id))) {
      return res.status(409).json({ error: `job is ${job.status}, only DEAD_LETTER jobs can be retried` });
    }
    res.status(202).json({ jobId: job.id, status: 'PENDING' });
  });

  router.get('/metrics', async (req, res) => res.json(await queue.getMetrics()));

  return router;
};
