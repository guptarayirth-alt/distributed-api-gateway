import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import Redis from 'ioredis';
import { UsageMeter, USAGE_STREAM } from '../src/metering.js';
import { DEAD_STREAM, UsageWorker } from '../src/worker.js';
import { startDatabase, startRedis } from './services.js';

let server; let redis; let db; let tenantId;
const usage = async () => (await db.pool.query('SELECT status_class, requests::int, bytes_out::int, latency_ms FROM usage_hourly WHERE tenant_id = $1 ORDER BY status_class', [tenantId])).rows;
const worker = (name, options) => new UsageWorker({ redis, pool: db.pool, name, blockMs: 10, ...options });
const meter = (r = redis, options) => new UsageMeter({ redis: r, flushMs: 1000, maxRows: 100, ...options });
const one = { route: '/orders', status: 200, bytesOut: 10, latencyMs: 2 };

before(async () => { [server, db] = await Promise.all([startRedis(), startDatabase()]); redis = new Redis(server.url); });
after(async () => { redis.disconnect(); await server.stop(); await db.stop(); });
beforeEach(async () => {
  await redis.flushall();
  tenantId = (await db.pool.query('INSERT INTO tenants(name, rate_per_sec, burst) VALUES ($1, 1, 1) RETURNING id', [randomUUID()])).rows[0].id;
});

test('1000 requests become one batch and the totals are right', async () => {
  const m = meter();
  for (let i = 0; i < 1000; i += 1) m.record({ ...one, tenantId, status: i % 10 ? 200 : 503 });
  await m.flush();
  assert.equal(await redis.xlen(USAGE_STREAM), 1);
  const w = worker('a');
  await w.init();
  assert.equal(await w.runOnce(), 1);
  assert.deepEqual(await usage(), [
    { status_class: 2, requests: 900, bytes_out: 9000, latency_ms: 1800 },
    { status_class: 5, requests: 100, bytes_out: 1000, latency_ms: 200 },
  ]);
  assert.equal(await redis.xlen(USAGE_STREAM), 0, 'finished batches are removed');
});

test('a batch that arrives twice is counted once', async () => {
  const rows = JSON.stringify([{ t: tenantId, h: 0, r: '/a', s: 2, n: 5, b: 0, l: 0 }]);
  const id = randomUUID();
  const w = worker('a');
  await w.init();
  await redis.xadd(USAGE_STREAM, '*', 'id', id, 'rows', rows);
  await redis.xadd(USAGE_STREAM, '*', 'id', id, 'rows', rows); // in the same read
  await w.runOnce();
  await redis.xadd(USAGE_STREAM, '*', 'id', id, 'rows', rows); // and later
  await w.runOnce();
  assert.equal((await usage())[0].requests, 5);
});

test('another worker finishes the batch of a crashed worker, exactly once', async () => {
  const m = meter();
  m.record({ ...one, tenantId });
  await m.flush();
  const a = worker('a');
  await a.init();
  // Worker a writes to PostgreSQL, then "crashes" before it tells Redis.
  a.redis = new Proxy(redis, { get: (t, k) => (k === 'multi' ? () => { throw new Error('crash'); } : typeof t[k] === 'function' ? t[k].bind(t) : t[k]) });
  await assert.rejects(a.runOnce(), /crash/);
  await sleep(30);
  assert.equal(await worker('b', { claimIdleMs: 20 }).runOnce(), 1);
  assert.equal((await usage())[0].requests, 1);
});

test('nothing is lost when PostgreSQL refuses for a while', async () => {
  const m = meter();
  m.record({ ...one, tenantId });
  await m.flush();
  const w = worker('a', { claimIdleMs: 0 });
  await w.init();
  w.pool = { connect: async () => { throw new Error('database is down'); } };
  await assert.rejects(w.runOnce(), /database is down/);
  w.pool = db.pool;
  await sleep(5);
  await w.runOnce();
  assert.equal((await usage())[0].requests, 1);
});

test('an unreadable batch is put aside and does not block the queue', async () => {
  const w = worker('a');
  await w.init();
  await redis.xadd(USAGE_STREAM, '*', 'id', 'nonsense', 'rows', '{');
  const m = meter();
  m.record({ ...one, tenantId });
  await m.flush();
  await w.runOnce();
  assert.equal(await redis.xlen(DEAD_STREAM), 1);
  assert.equal((await usage())[0].requests, 1);
});

test('counts wait in memory while Redis is away, and a retry keeps its batch id', async () => {
  const sent = [];
  let down = true;
  const flaky = { xlen: async () => 0, xadd: async (...args) => { sent.push(args[3]); if (down) throw new Error('away'); return redis.xadd(...args); } };
  const m = meter(flaky);
  m.record({ ...one, tenantId });
  await assert.rejects(m.flush());
  for (let i = 0; i < 99; i += 1) m.record({ ...one, tenantId });
  await assert.rejects(m.flush());
  assert.equal(sent[0], sent[1]);
  down = false;
  await m.flush();
  const w = worker('a');
  await w.init();
  await w.runOnce();
  assert.equal((await usage())[0].requests, 100);
});

test('counts for a deleted tenant do not block others', async () => {
  const m = meter();
  m.record({ ...one, tenantId: randomUUID() });
  m.record({ ...one, tenantId });
  await m.flush();
  const w = worker('a');
  await w.init();
  await w.runOnce();
  assert.equal((await usage())[0].requests, 1);
});

test('four workers together still give the exact total', async () => {
  const m = meter();
  for (let batch = 0; batch < 60; batch += 1) {
    for (let i = 0; i < 10; i += 1) m.record({ ...one, tenantId, route: `/r${i % 5}`, status: i % 2 ? 200 : 404 });
    await m.flush();
  }
  const connections = Array.from({ length: 4 }, () => new Redis(server.url));
  await worker('x').init();
  await Promise.all(connections.map(async (r, i) => {
    const w = new UsageWorker({ redis: r, pool: db.pool, name: `w${i}`, batch: 3, blockMs: 10 });
    while (await w.runOnce());
  }));
  connections.forEach((r) => r.disconnect());
  assert.equal((await usage()).reduce((n, r) => n + r.requests, 0), 600);
});
