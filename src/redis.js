import Redis from 'ioredis';

/** For the request path: fail fast instead of queueing while Redis is away. */
export function createRequestRedis(url, timeoutMs) {
  return withErrorLog(new Redis(url, {
    commandTimeout: timeoutMs,
    connectTimeout: 1000,
    maxRetriesPerRequest: 0,
    enableOfflineQueue: false,
    autoResendUnfulfilledCommands: false,
    retryStrategy: (attempt) => Math.min(attempt * 100, 1000),
  }));
}

/** For background work, which can wait for Redis to come back. */
export function createBackgroundRedis(url) {
  return withErrorLog(new Redis(url, {
    maxRetriesPerRequest: null,
    retryStrategy: (attempt) => Math.min(attempt * 100, 1000),
  }));
}

function withErrorLog(redis) {
  let last = 0;
  redis.on('error', (error) => { // at most one line every 5 seconds
    if (Date.now() - last < 5000) return;
    last = Date.now();
    console.error(JSON.stringify({ level: 'error', msg: 'redis', error: error.message || error.code }));
  });
  return redis;
}

export async function waitReady(redis) {
  if (redis.status === 'ready') return;
  await new Promise((resolve) => redis.once('ready', resolve));
}
