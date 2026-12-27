import { readFileSync } from 'node:fs';

const SCRIPT = readFileSync(new URL('./lua/rate_limit.lua', import.meta.url), 'utf8');

/** Shared limiter: the state lives in Redis, so every gateway instance enforces the same limit. */
export class RedisRateLimiter {
  constructor(redis) {
    this.redis = redis;
    // ioredis sends EVALSHA and falls back to EVAL if Redis has forgotten the script.
    redis.defineCommand('gwRateLimit', { numberOfKeys: 1, lua: SCRIPT });
  }

  async take(tenant, cost = 1) {
    const [allowed, reason, remaining, quotaUsed, retryAfterMs] = await this.redis.gwRateLimit(
      `gw:rl:{${tenant.id}}`, tenant.ratePerSec, tenant.burst, tenant.dailyQuota, cost,
    );
    return { allowed: allowed === 1, reason, remaining, quotaUsed, retryAfterMs, source: 'redis' };
  }
}

/**
 * Used only while Redis is down and RATE_LIMIT_FAIL_MODE=local. Each instance enforces its share of the
 * tenant's rate from memory. The daily quota cannot be checked without Redis, so it is not enforced here.
 */
export class LocalRateLimiter {
  constructor(instances, now = Date.now) {
    this.instances = instances;
    this.now = now;
    this.buckets = new Map();
  }

  take(tenant, cost = 1) {
    const now = this.now();
    const rate = tenant.ratePerSec / this.instances;
    const burst = Math.max(1, Math.floor(tenant.burst / this.instances)); // a tiny limit must not become zero
    const bucket = this.buckets.get(tenant.id) || { tokens: burst, ts: now };
    bucket.tokens = Math.min(burst, bucket.tokens + Math.max(0, now - bucket.ts) * rate / 1000);
    bucket.ts = now;
    this.buckets.set(tenant.id, bucket);
    const allowed = bucket.tokens >= cost;
    if (allowed) bucket.tokens -= cost;
    const retryAfterMs = allowed ? 0 : rate > 0 && cost <= burst ? Math.ceil((cost - bucket.tokens) * 1000 / rate) : -1;
    return {
      allowed, reason: allowed ? 'ok' : 'rate', remaining: Math.floor(bucket.tokens), quotaUsed: 0, retryAfterMs, source: 'local',
    };
  }

  reset() { this.buckets.clear(); }
}
