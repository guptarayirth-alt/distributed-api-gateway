// What does usage metering cost a request? Compares three set-ups under the same steady load:
// no gateway, usage written to PostgreSQL during the request, and usage batched in the background.
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import autocannon from 'autocannon';
import { createBackgroundRedis } from '../src/redis.js';
import { UsageWorker } from '../src/worker.js';
import { adminClient, createTenant, startDatabase, startRedis, testEnv } from '../test/services.js';

const SECONDS = Number(process.env.SECONDS || 15);
const RATE = Number(process.env.RATE || 800);
const start = async (file, env = {}) => {
  const child = fork(new URL(file, import.meta.url), { env: { ...process.env, ...env } });
  const [ports] = await once(child, 'message');
  return { ...ports, async stop() { child.kill('SIGTERM'); await once(child, 'exit'); } };
};

const [redis, db, upstream] = await Promise.all([startRedis(), startDatabase({ durable: true }), start('./upstream.js')]);
await db.pool.query("INSERT INTO routes(prefix, upstream) VALUES ('/echo', $1)", [`http://127.0.0.1:${upstream.port}`]);
const workerRedis = createBackgroundRedis(redis.url);
const worker = new UsageWorker({ redis: workerRedis, pool: db.pool, name: 'bench' });
const workerDone = worker.run();

const load = (port, keys, seconds) => autocannon({
  url: `http://127.0.0.1:${port}/echo`, connections: 20, duration: seconds, overallRate: RATE,
  requests: keys.map((k) => ({ headers: { 'x-api-key': k } })),
});

const results = [];
async function measure(name, port, keys, tenants) {
  await load(port, keys, 3); // warm up
  await sleep(1000);
  await db.pool.query('DELETE FROM usage_hourly');
  const r = await load(port, keys, SECONDS);
  await sleep(1500);
  const { rows } = await db.pool.query('SELECT COALESCE(sum(requests), 0)::int AS n FROM usage_hourly');
  results.push({
    'set-up': name, requests: r['2xx'], 'errors': r.errors + r.non2xx, 'median ms': r.latency.p50, 'p99 ms': r.latency.p99, 'mean ms': r.latency.average, 'counted in PostgreSQL': tenants ? rows[0].n : '-',
  });
}

await measure('service without gateway', upstream.port, ['none']);
for (const [name, METER] of [['usage written during the request', 'direct'], ['usage batched (this project)', 'batched']]) {
  const app = await start('./app.js', testEnv({ redis, db, METER, METER_FLUSH_MS: '250' }));
  await sleep(500);
  const admin = adminClient(app.adminPort);
  const tenants = [];
  for (let i = 0; i < 20; i += 1) tenants.push(await createTenant(admin, { name: `${METER} ${i}`, ratePerSec: 1e6, burst: 1e6 }));
  await measure(name, app.port, tenants.map((t) => t.key), true);
  await app.stop();
}
console.log(`${RATE} requests per second for ${SECONDS} s, 20 tenants, PostgreSQL with normal disk safety (fsync on)`);
console.table(results);

worker.stop(); await workerDone; workerRedis.disconnect();
await upstream.stop(); await redis.stop(); await db.stop();
