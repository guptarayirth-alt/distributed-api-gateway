// Checks the Lua script against a second, independent version of the same rules, with thousands of random steps.
import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import Redis from 'ioredis';
import { RedisRateLimiter } from '../src/rateLimiter.js';
import { startRedis } from './services.js';

let server; let redis; let limiter;
before(async () => { server = await startRedis(); redis = new Redis(server.url); limiter = new RedisRateLimiter(redis); });
after(async () => { redis.disconnect(); await server.stop(); });

/** Random numbers that can be repeated. */
function dice(seed) {
  let x = seed;
  return () => { x = (x * 1103515245 + 12345) % 2147483648; return x / 2147483648; };
}

class Model {
  constructor() { this.tokens = null; this.ts = null; this.used = 0; }

  take({ ratePerSec, burst, dailyQuota }, cost, now) {
    if (this.ts === null) this.tokens = burst; // a new tenant starts with a full bucket
    else this.tokens += ((now - this.ts) * ratePerSec) / 1000;
    this.tokens = Math.min(burst, this.tokens);
    this.ts = now;
    if (dailyQuota > 0 && this.used + cost > dailyQuota) return 'quota';
    if (this.tokens < cost) return 'rate';
    this.tokens -= cost;
    this.used += cost;
    return 'ok';
  }
}

test('6000 random requests: the script and the model always agree', async () => {
  const seen = { ok: 0, rate: 0, quota: 0 };
  for (let seed = 1; seed <= 60; seed += 1) {
    const roll = dice(seed);
    const pick = (list) => list[Math.floor(roll() * list.length)];
    const tenant = { id: `m${seed}`, ratePerSec: pick([0, 0.5, 7, 100, 3333.3]), burst: pick([1, 5, 50]), dailyQuota: pick([0, 0, 20, 60]) };
    const model = new Model();
    for (let step = 0; step < 100; step += 1) {
      if (roll() < 0.03) tenant.burst = pick([1, 3, 10, 80]); // the limit is changed while in use
      if (roll() < 0.03) tenant.ratePerSec = pick([0, 1, 50, 900]);
      if (roll() < 0.1) await sleep(Math.floor(roll() * 15));
      const cost = pick([1, 1, 1, 2, 5]);
      const got = await limiter.take(tenant, cost);
      const now = Number(await redis.hget(`gw:rl:{${tenant.id}}`, 'ts')); // the time that Redis used
      const expected = model.take(tenant, cost, now);
      assert.equal(got.reason, expected, `seed ${seed}, step ${step}, ${JSON.stringify(tenant)}`);
      assert.equal(got.remaining, Math.floor(model.tokens), `tokens at seed ${seed}, step ${step}`);
      assert.equal(got.quotaUsed, model.used);
      seen[expected] += 1;
    }
  }
  assert.ok(seen.ok > 500 && seen.rate > 500 && seen.quota > 200, JSON.stringify(seen)); // all three really happened
});

test('waiting exactly as long as "retry" says is always enough', async () => {
  for (const ratePerSec of [3, 17, 60, 250, 999]) {
    const tenant = { id: `r${ratePerSec}`, ratePerSec, burst: 4, dailyQuota: 0 };
    for (let i = 0; i < 30; i += 1) {
      const d = await limiter.take(tenant);
      if (d.allowed) continue;
      await sleep(d.retryAfterMs + 1);
      assert.equal((await limiter.take(tenant)).allowed, true, `rate ${ratePerSec}, waited ${d.retryAfterMs} ms`);
    }
  }
});

test('8 connections at full speed for 3 seconds never get more than burst + rate x time', async () => {
  const tenant = { id: 'flood', ratePerSec: 500, burst: 100, dailyQuota: 0 };
  const connections = Array.from({ length: 8 }, () => new Redis(server.url));
  const limiters = connections.map((c) => new RedisRateLimiter(c));
  let allowed = 0; let total = 0;
  const redisNow = async () => { const [s, us] = await redis.time(); return Number(s) * 1000 + Number(us) / 1000; };
  const started = await redisNow();
  const end = Date.now() + 3000;
  await Promise.all(limiters.map(async (l) => {
    while (Date.now() < end) {
      const results = await Promise.all(Array.from({ length: 20 }, () => l.take(tenant)));
      total += results.length;
      allowed += results.filter((r) => r.allowed).length;
    }
  }));
  const most = 100 + 500 * ((await redisNow()) - started) / 1000;
  connections.forEach((c) => c.disconnect());
  assert.ok(allowed <= most, `${allowed} of ${total} allowed, at most ${most.toFixed(1)}`);
  assert.ok(allowed >= most * 0.97, `${allowed} is too few, ${most.toFixed(1)} were possible`);
  assert.ok(total > 10 * allowed, `${total} attempts`);
});
