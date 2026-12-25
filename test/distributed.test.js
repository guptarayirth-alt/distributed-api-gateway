// Several gateway processes share one Redis and one PostgreSQL, as in production.
import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { createBackgroundRedis } from '../src/redis.js';
import { UsageWorker } from '../src/worker.js';
import { adminClient, createTenant, startDatabase, startGatewayProcess, startRedis, startUpstream, until } from './services.js';

let redis; let db; let upstream; let gateways; let admin; let worker; let workerRedis; let workerDone;
const send = (gateway, key) => fetch(`http://127.0.0.1:${gateway.port}/echo`, { headers: { 'x-api-key': key } }).then(async (r) => { await r.arrayBuffer(); return r.status; });
const count = (list, value) => list.filter((x) => x === value).length;

before(async () => {
  [redis, db, upstream] = await Promise.all([startRedis(), startDatabase(), startUpstream()]);
  await db.pool.query("INSERT INTO routes(prefix, upstream) VALUES ('/echo', $1)", [upstream.url]);
  gateways = await Promise.all([1, 2, 3].map((i) => startGatewayProcess({ redis, db, INSTANCE_ID: `gw-${i}`, RATE_LIMIT_FAIL_MODE: i === 3 ? 'local' : 'closed' })));
  for (const g of gateways) await until(async () => (await fetch(`http://127.0.0.1:${g.adminPort}/readyz`)).ok, 'gateway ready');
  admin = adminClient(gateways[0].adminPort);
  workerRedis = createBackgroundRedis(redis.url);
  worker = new UsageWorker({ redis: workerRedis, pool: db.pool, name: 'test', blockMs: 50 });
  workerDone = worker.run();
});
after(async () => {
  worker.stop(); await workerDone; workerRedis.disconnect();
  await Promise.all(gateways.map((g) => g.stop('SIGKILL')));
  await upstream.stop(); await redis.stop(); await db.stop();
});

test('50 attempts at once over 3 instances, limit 10: exactly 10 pass', async () => {
  const t = await createTenant(admin, { name: 'fifty', ratePerSec: 0, burst: 10 });
  const statuses = await Promise.all(Array.from({ length: 50 }, (_, i) => send(gateways[i % 3], t.key)));
  assert.equal(count(statuses, 200), 10);
  assert.equal(count(statuses, 429), 40);
});

test('50 rounds of 50 attempts: never one too many, never one too few', async () => {
  for (let round = 0; round < 50; round += 1) {
    const t = await createTenant(admin, { name: `round ${round}`, ratePerSec: 0, burst: 10 });
    const statuses = await Promise.all(Array.from({ length: 50 }, (_, i) => send(gateways[i % 3], t.key)));
    assert.equal(count(statuses, 200), 10, `round ${round}`);
  }
});

test('usage is counted exactly across instances and reported by the API', async () => {
  const t = await createTenant(admin, { name: 'metered', ratePerSec: 1000, burst: 1000 });
  await Promise.all(Array.from({ length: 150 }, (_, i) => send(gateways[i % 3], t.key)));
  const report = await until(async () => {
    const { body } = await admin('GET', `/tenants/${t.id}/usage`);
    return body.totalRequests >= 150 && body;
  }, 'usage to arrive');
  await sleep(300);
  assert.equal((await admin('GET', `/tenants/${t.id}/usage`)).body.totalRequests, 150);
  assert.equal(report.rows[0].route, '/echo');
});

test('a normal shutdown sends the last usage counts', async () => {
  const g = await startGatewayProcess({ redis, db, INSTANCE_ID: 'leaving', METER_FLUSH_MS: '60000' });
  await until(async () => (await fetch(`http://127.0.0.1:${g.adminPort}/readyz`)).ok, 'gateway ready');
  const t = await createTenant(admin, { name: 'leaving', ratePerSec: 100, burst: 100 });
  for (let i = 0; i < 7; i += 1) assert.equal(await send(g, t.key), 200);
  await g.stop('SIGTERM');
  assert.equal(g.child.exitCode, 0);
  await until(async () => (await admin('GET', `/tenants/${t.id}/usage`)).body.totalRequests === 7, 'last counts');
});

test('when one instance dies, the others keep serving with the same limits', async () => {
  const t = await createTenant(admin, { name: 'survivors', ratePerSec: 0, burst: 10 });
  const first = await Promise.all([send(gateways[1], t.key), send(gateways[1], t.key), send(gateways[0], t.key)]);
  assert.equal(count(first, 200), 3);
  await gateways[1].stop('SIGKILL');
  const rest = await Promise.all(Array.from({ length: 20 }, (_, i) => send(gateways[i % 2 ? 0 : 2], t.key)));
  assert.equal(count(rest, 200), 7, 'the 3 already used are remembered in Redis');
});

test('Redis goes down: "closed" refuses, "local" serves its share, and both recover', async () => {
  const t = await createTenant(admin, { name: 'outage', ratePerSec: 0, burst: 30 });
  assert.equal(await send(gateways[0], t.key), 200);
  await redis.stop();
  await sleep(100);

  assert.equal(await send(gateways[0], t.key), 503);
  assert.equal((await fetch(`http://127.0.0.1:${gateways[0].adminPort}/readyz`)).status, 503, 'the load balancer stops sending traffic here');
  const local = await Promise.all(Array.from({ length: 30 }, () => send(gateways[2], t.key)));
  assert.equal(count(local, 200), 10, 'a third of the limit, because 3 instances are expected');

  redis = await startRedis(redis.port);
  await until(async () => (await send(gateways[0], t.key)) === 200, 'recovery');
  // The 10 requests served during the outage are not lost either: 10 + at least 2 others.
  await until(async () => (await admin('GET', `/tenants/${t.id}/usage`)).body.totalRequests >= 12, 'usage after the outage');
});
