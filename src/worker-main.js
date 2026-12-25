import { hostname } from 'node:os';
import { loadConfig } from './config.js';
import { createPool } from './db.js';
import { createBackgroundRedis } from './redis.js';
import { UsageWorker } from './worker.js';

const config = loadConfig();
const pool = createPool(config.databaseUrl);
const redis = createBackgroundRedis(config.redisUrl);
const worker = new UsageWorker({
  redis, pool, name: `${hostname()}-${process.pid}`, batch: config.workerBatch, claimIdleMs: config.workerClaimIdleMs,
});
for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => worker.stop());
console.log(JSON.stringify({ level: 'info', msg: 'usage worker started', name: worker.name }));
await worker.run();
redis.disconnect();
await pool.end();
