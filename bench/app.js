// One gateway for bench/metering.js. METER=direct writes usage to PostgreSQL before forwarding each request.
import { startApp } from '../src/app.js';
import { loadConfig } from '../src/config.js';
import { RedisRateLimiter } from '../src/rateLimiter.js';

const direct = process.env.METER === 'direct';
const holder = {};
const app = await startApp(loadConfig(), direct ? {
  limiter: (redis) => {
    const real = new RedisRateLimiter(redis);
    return {
      async take(tenant) {
        const decision = await real.take(tenant);
        await holder.pool.query(
          `INSERT INTO usage_hourly VALUES ($1, date_trunc('hour', now()), '/echo', 2, 1, 0, 0)
           ON CONFLICT (tenant_id, hour, route, status_class) DO UPDATE SET requests = usage_hourly.requests + 1`, [tenant.id],
        );
        return decision;
      },
    };
  },
  meter: ({ pool }) => { holder.pool = pool; return { start() {}, record() {}, async stop() {} }; },
} : {});
process.send({ port: app.port, adminPort: app.adminPort });
process.on('SIGTERM', async () => { await app.stop(); process.exit(0); });
