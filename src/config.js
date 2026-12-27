import { hostname } from 'node:os';

// Every setting comes from an environment variable, so all gateway instances can run the same image.

function number(env, name, fallback, { min = 0 } = {}) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value < min) {
    throw new Error(`${name} must be a number of at least ${min}, got "${raw}"`);
  }
  return value;
}

function choice(env, name, fallback, allowed) {
  const value = env[name] || fallback;
  if (!allowed.includes(value)) throw new Error(`${name} must be one of: ${allowed.join(', ')}`);
  return value;
}

export function loadConfig(env = process.env) {
  return {
    port: number(env, 'PORT', 8080),
    adminPort: number(env, 'ADMIN_PORT', 9000),
    adminToken: env.ADMIN_TOKEN || '',
    redisUrl: env.REDIS_URL || 'redis://127.0.0.1:6379',
    databaseUrl: env.DATABASE_URL || 'postgres://gateway:gateway@127.0.0.1:5432/gateway',
    instanceId: env.INSTANCE_ID || `${hostname()}-${process.pid}`,

    // What to do when Redis cannot be reached:
    //   closed = refuse requests (limits are never exceeded)
    //   local  = keep serving, each instance enforcing its share of the limit from memory
    rateLimitFailMode: choice(env, 'RATE_LIMIT_FAIL_MODE', 'closed', ['closed', 'local']),
    expectedInstances: number(env, 'EXPECTED_INSTANCES', 3, { min: 1 }),
    redisTimeoutMs: number(env, 'REDIS_TIMEOUT_MS', 250, { min: 1 }),

    keyCacheTtlSec: number(env, 'KEY_CACHE_TTL_SEC', 30, { min: 1 }),
    routeRefreshMs: number(env, 'ROUTE_REFRESH_MS', 5000, { min: 50 }),
    maxBodyBytes: number(env, 'MAX_BODY_BYTES', 10 * 1024 * 1024),
    trustProxy: env.TRUST_PROXY === 'true',

    meterFlushMs: number(env, 'METER_FLUSH_MS', 250, { min: 1 }),
    meterMaxRows: number(env, 'METER_MAX_ROWS', 10000, { min: 1 }),
    meterMaxBacklog: number(env, 'METER_MAX_BACKLOG', 50000, { min: 1 }),

    workerBatch: number(env, 'WORKER_BATCH', 100, { min: 1 }),
    workerClaimIdleMs: number(env, 'WORKER_CLAIM_IDLE_MS', 30000, { min: 1 }),
  };
}
