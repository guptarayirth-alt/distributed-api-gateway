import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import Redis from 'ioredis';
import { LocalRateLimiter, RedisRateLimiter } from '../src/rateLimiter.js';
import { startRedis } from './services.js';

let server; let redis; let limiter;
let n = 0;
const tenant = (limits) => ({ id: `t${n += 1}`, ratePerSec: 0, burst: 10, dailyQuota: 0, ...limits });

before(async () => {
  server = await startRedis();
  redis = new Redis(server.url);
  limiter = new RedisRateLimiter(redis);
});
after(async () => { redis.disconnect(); await server.stop(); });

test('allows the burst, then refuses', async () => {
  const t = tenant({ burst: 3 });
  const results = [];
  for (let i = 0; i < 5; i += 1) results.push(await limiter.take(t));
  assert.deepEqual(results.map((r) => r.allowed), [true, true, true, false, false]);
  assert.deepEqual(results.map((r) => r.remaining), [2, 1, 0, 0, 0]);
  assert.equal(results[3].reason, 'rate');
  assert.equal(results[3].retryAfterMs, -1, 'with a rate of 0, waiting never helps');
});

test('refills at the set rate and says how long to wait', async () => {
  const t = tenant({ burst: 1, ratePerSec: 20 });
  assert.equal((await limiter.take(t)).allowed, true);
  const refused = await limiter.take(t);
  assert.equal(refused.allowed, false);
  assert.ok(refused.retryAfterMs > 0 && refused.retryAfterMs <= 50, `${refused.retryAfterMs}`);
  await sleep(refused.retryAfterMs + 5);
  assert.equal((await limiter.take(t)).allowed, true);
});

test('never saves up more than the burst', async () => {
  const t = tenant({ burst: 2, ratePerSec: 1000 });
  await limiter.take(t);
  await sleep(50);
  assert.equal((await limiter.take(t)).remaining, 1);
});

test('a request refused by the rate does not use up the quota', async () => {
  const t = tenant({ burst: 2, dailyQuota: 100 });
  for (let i = 0; i < 10; i += 1) await limiter.take(t);
  assert.equal((await limiter.take(t)).quotaUsed, 2);
});

test('a request refused by the quota does not use up the burst', async () => {
  const t = tenant({ burst: 10, dailyQuota: 3 });
  let last;
  for (let i = 0; i < 6; i += 1) last = await limiter.take(t);
  assert.equal(last.reason, 'quota');
  assert.equal(last.remaining, 7);
  assert.ok(last.retryAfterMs > 0 && last.retryAfterMs <= 86400000);
});

test('the quota starts again on a new day', async () => {
  const t = tenant({ dailyQuota: 1 });
  await limiter.take(t);
  assert.equal((await limiter.take(t)).allowed, false);
  await redis.hincrby(`gw:rl:{${t.id}}`, 'day', -1); // pretend the use was yesterday
  assert.equal((await limiter.take(t)).allowed, true);
});

test('a clock that jumps backwards gives no free tokens', async () => {
  const t = tenant({ burst: 1, ratePerSec: 1 });
  await limiter.take(t);
  await redis.hset(`gw:rl:{${t.id}}`, 'ts', Date.now() + 3600000);
  assert.equal((await limiter.take(t)).allowed, false);
});

test('a lowered burst applies at once', async () => {
  const t = tenant({ burst: 100 });
  await limiter.take(t);
  assert.equal((await limiter.take({ ...t, burst: 5 })).remaining, 4);
});

test('state expires for normal tenants, but not where that would hand out a new burst', async () => {
  const normal = tenant({ ratePerSec: 10 });
  await limiter.take(normal);
  assert.ok(await redis.pttl(`gw:rl:{${normal.id}}`) > 0);
  const neverRefills = tenant({ ratePerSec: 0 });
  await limiter.take(neverRefills);
  assert.equal(await redis.pttl(`gw:rl:{${neverRefills.id}}`), -1);
});

test('still works after Redis forgets the script', async () => {
  await redis.script('FLUSH');
  assert.equal((await limiter.take(tenant())).allowed, true);
});

test('local fallback gives each instance its share', () => {
  let now = 0;
  const local = new LocalRateLimiter(3, () => now);
  const t = tenant({ burst: 30, ratePerSec: 30 });
  let allowed = 0;
  for (let i = 0; i < 50; i += 1) if (local.take(t).allowed) allowed += 1;
  assert.equal(allowed, 10);
  now = 500; // half a second at 10 per second
  allowed = 0;
  for (let i = 0; i < 50; i += 1) if (local.take(t).allowed) allowed += 1;
  assert.equal(allowed, 5);
});
