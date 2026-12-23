'use strict';
/**
 * Example job handlers. All data is SYNTHETIC and labelled as such;
 * nothing is really emailed, rendered or resized.
 */
const { sleep } = require('./queue');

function registerExampleHandlers(queue) {
  // Mock email send. payload.failTimes simulates a flaky provider:
  // the first N attempts throw, so retries/backoff are visible.
  queue.register('email.send', async (payload, job) => {
    await sleep(payload.simulatedMs ?? 15);
    if ((payload.failTimes ?? 0) >= job.attempts) {
      throw new Error(`synthetic SMTP provider error (attempt ${job.attempts})`);
    }
    return { delivered: true, synthetic: true, to: payload.to || 'demo@example.invalid', messageId: `synthetic-${job.id.slice(0, 8)}` };
  });

  // Mock report generation over synthetic rows.
  queue.register('report.generate', async (payload) => {
    const rows = payload.rows ?? 500;
    await sleep(Math.min(200, rows / 10));
    let total = 0;
    for (let i = 0; i < rows; i++) total += (i * 37) % 100; // deterministic synthetic data
    return { synthetic: true, rows, total, average: +(total / rows).toFixed(2) };
  });

  // Mock image resize: computes target geometry, touches no real image.
  queue.register('image.resize', async (payload) => {
    await sleep(10);
    const { width = 1920, height = 1080, maxWidth = 800 } = payload;
    const scale = Math.min(1, maxWidth / width);
    return { synthetic: true, from: { width, height }, to: { width: Math.round(width * scale), height: Math.round(height * scale) } };
  });

  return queue;
}

module.exports = { registerExampleHandlers };
