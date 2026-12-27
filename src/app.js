import { once } from 'node:events';
import { createAdmin } from './admin.js';
import { createPool } from './db.js';
import { createGateway } from './gateway.js';
import { UsageMeter } from './metering.js';
import { Metrics } from './metrics.js';
import { Proxy } from './proxy.js';
import { LocalRateLimiter, RedisRateLimiter } from './rateLimiter.js';
import { createRequestRedis } from './redis.js';
import { RouteTable } from './routes.js';
import { TenantStore } from './tenants.js';

/** Connects all the parts and starts one gateway instance. Tests can replace a part through "overrides". */
export async function startApp(config, overrides = {}) {
  const pool = createPool(config.databaseUrl);
  const redis = createRequestRedis(config.redisUrl, config.redisTimeoutMs);
  const metrics = new Metrics();
  const tenants = new TenantStore({ redis, pool, ttlSec: config.keyCacheTtlSec, metrics });
  const limiter = overrides.limiter?.(redis) || new RedisRateLimiter(redis);
  const localLimiter = new LocalRateLimiter(config.expectedInstances);
  const routes = new RouteTable({ pool, refreshMs: config.routeRefreshMs });
  const proxy = new Proxy({ maxBodyBytes: config.maxBodyBytes });
  const meter = overrides.meter?.({ redis, pool, metrics })
    || new UsageMeter({ redis, flushMs: config.meterFlushMs, maxRows: config.meterMaxRows, maxBacklog: config.meterMaxBacklog, metrics });

  await routes.load();
  routes.start();
  meter.start();
  metrics.gauge('gateway_usage_rows_waiting', () => meter.rows?.size || 0);
  redis.on('ready', () => localLimiter.reset());

  const gateway = createGateway({ config, tenants, limiter, localLimiter, routes, proxy, meter, metrics });
  const admin = createAdmin({ config, pool, redis, tenants, routes, metrics });
  gateway.listen(config.port);
  admin.listen(config.adminPort);
  await Promise.all([once(gateway, 'listening'), once(admin, 'listening')]);

  async function stop() {
    // Finish what is running, then send the last usage counts, then disconnect.
    await Promise.all([gateway, admin].map((server) => new Promise((resolve) => {
      server.close(resolve);
      server.closeIdleConnections();
    })));
    routes.stop();
    await meter.stop().catch((error) => console.error(JSON.stringify({ level: 'error', msg: 'last usage batch lost', error: error.message })));
    proxy.close();
    redis.disconnect();
    await pool.end();
  }

  return { config, pool, redis, metrics, meter, routes, port: gateway.address().port, adminPort: admin.address().port, stop };
}
