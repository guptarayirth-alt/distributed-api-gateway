// Why the limit is a Lua script: the same test with a "read, decide, write" limiter and with the script.
// 50 rounds. In each, 50 requests arrive together over 3 connections and the limit is 10.
import Redis from 'ioredis';
import { RedisRateLimiter } from '../src/rateLimiter.js';
import { startRedis } from '../test/services.js';

const ROUNDS = 50; const ATTEMPTS = 50; const LIMIT = 10;

class NaiveLimiter {
  constructor(redis) { this.redis = redis; }

  async take(tenant) {
    const used = Number(await this.redis.get(`naive:${tenant.id}`)) || 0;
    if (used >= tenant.burst) return { allowed: false };
    await this.redis.set(`naive:${tenant.id}`, used + 1); // another request may have done the same meanwhile
    return { allowed: true };
  }
}

const server = await startRedis();
const connections = [1, 2, 3].map(() => new Redis(server.url));

async function run(name, Limiter) {
  const limiters = connections.map((c) => new Limiter(c));
  let extra = 0; let worst = 0; let missing = 0;
  for (let round = 0; round < ROUNDS; round += 1) {
    const tenant = { id: `${name}-${round}`, burst: LIMIT, ratePerSec: 0, dailyQuota: 0 };
    const results = await Promise.all(Array.from({ length: ATTEMPTS }, (_, i) => limiters[i % 3].take(tenant)));
    const over = results.filter((r) => r.allowed).length - LIMIT;
    extra += Math.max(0, over);
    missing += Math.max(0, -over);
    worst = Math.max(worst, over);
  }
  return { limiter: name, attempts: ROUNDS * ATTEMPTS, 'should pass': ROUNDS * LIMIT, 'let through by mistake': extra, 'refused by mistake': missing, 'worst round': `${worst} too many` };
}

console.table([await run('read, decide, write', NaiveLimiter), await run('Lua script', RedisRateLimiter)]);
connections.forEach((c) => c.disconnect());
await server.stop();
