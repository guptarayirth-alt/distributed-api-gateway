import { inTransaction } from './db.js';
import { USAGE_STREAM } from './metering.js';

const GROUP = 'usage-writers';
export const DEAD_STREAM = 'gw:usage:dead';
const MAX_TIME = Date.UTC(3000, 0, 1);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function parse([entryId, fields]) {
  try {
    const f = {};
    for (let i = 0; i < fields.length; i += 2) f[fields[i]] = fields[i + 1];
    const rows = JSON.parse(f.rows);
    const ok = UUID.test(f.id) && Array.isArray(rows) && rows.every((r) => UUID.test(r.t)
      && typeof r.r === 'string' && !r.r.includes('\0') && Number.isInteger(r.s) && r.s >= 1 && r.s <= 9
      && Number.isInteger(r.h) && r.h >= 0 && r.h < MAX_TIME && [r.n, r.b].every((n) => Number.isSafeInteger(n) && n >= 0)
      && Number.isFinite(r.l) && r.l >= 0);
    return ok ? { entryId, id: f.id, rows } : { entryId, bad: true, fields };
  } catch {
    return { entryId, bad: true, fields: fields || [] };
  }
}

/** Moves usage batches from the Redis stream into PostgreSQL. Several workers can run side by side. */
export class UsageWorker {
  constructor({ redis, pool, name, batch = 100, claimIdleMs = 30000, blockMs = 1000 }) {
    Object.assign(this, { redis, pool, name, batch, claimIdleMs, blockMs });
    this.running = false;
  }

  async init() {
    try {
      await this.redis.xgroup('CREATE', USAGE_STREAM, GROUP, '0', 'MKSTREAM');
    } catch (error) {
      if (!String(error.message).includes('BUSYGROUP')) throw error;
    }
  }

  /** Writes the batches in one transaction. A batch id that was seen before is skipped. */
  async store(batches) {
    return inTransaction(this.pool, async (client) => {
      const { rows: fresh } = await client.query(
        `INSERT INTO usage_batches(batch_id) SELECT DISTINCT unnest($1::uuid[]) ORDER BY 1
         ON CONFLICT DO NOTHING RETURNING batch_id`, [batches.map((b) => b.id)],
      );
      const wanted = new Set(fresh.map((r) => r.batch_id));

      const totals = new Map();
      for (const batch of batches) {
        if (!wanted.delete(batch.id.toLowerCase())) continue; // also skips a repeat inside this read
        for (const r of batch.rows) {
          const key = `${r.t}|${r.h}|${r.s}|${r.r}`;
          const total = totals.get(key) || { ...r, n: 0, b: 0, l: 0 };
          total.n += r.n;
          total.b += r.b;
          total.l += r.l;
          totals.set(key, total);
        }
      }
      if (!totals.size) return 0;

      // Sorted, so two workers lock rows in the same order and cannot deadlock.
      const rows = [...totals.entries()].sort(([a], [b]) => (a < b ? -1 : 1)).map(([, r]) => r);
      await client.query(
        `INSERT INTO usage_hourly(tenant_id, hour, route, status_class, requests, bytes_out, latency_ms)
         SELECT u.t, to_timestamp(u.h / 1000.0), u.r, u.s, u.n, u.b, u.l
         FROM unnest($1::uuid[], $2::bigint[], $3::text[], $4::smallint[], $5::bigint[], $6::bigint[], $7::float8[])
              WITH ORDINALITY AS u(t, h, r, s, n, b, l, ord)
         JOIN tenants ON tenants.id = u.t -- a tenant deleted since then is skipped
         ORDER BY u.ord
         ON CONFLICT (tenant_id, hour, route, status_class) DO UPDATE SET
           requests   = usage_hourly.requests   + EXCLUDED.requests,
           bytes_out  = usage_hourly.bytes_out  + EXCLUDED.bytes_out,
           latency_ms = usage_hourly.latency_ms + EXCLUDED.latency_ms`,
        ['t', 'h', 'r', 's', 'n', 'b', 'l'].map((k) => rows.map((r) => r[k])),
      );
      return rows.reduce((n, r) => n + r.n, 0);
    });
  }

  /** Reads once and stores what it finds. Returns how many stream entries were handled. */
  async runOnce(blockMs = this.blockMs) {
    // First, batches that another worker read but never finished (it probably crashed).
    const [, claimed] = await this.redis.xautoclaim(USAGE_STREAM, GROUP, this.name, this.claimIdleMs, '0', 'COUNT', this.batch);
    let entries = claimed.filter((e) => e && e[1]);
    if (!entries.length) {
      const reply = await this.redis.xreadgroup(
        'GROUP', GROUP, this.name, 'COUNT', this.batch, 'BLOCK', blockMs, 'STREAMS', USAGE_STREAM, '>',
      );
      entries = reply ? reply[0][1] : [];
    }
    if (!entries.length) return 0;

    const parsed = entries.map(parse);
    const good = parsed.filter((p) => !p.bad);
    if (good.length) await this.store(good);
    // Keep unreadable entries aside, so one bad batch cannot block the queue.
    for (const p of parsed.filter((x) => x.bad)) {
      await this.redis.xadd(DEAD_STREAM, 'MAXLEN', '~', 1000, '*', 'entry', p.entryId, 'fields', JSON.stringify(p.fields));
    }
    // Acknowledge only after the commit. A crash in between means a repeat, which store() ignores.
    const ids = parsed.map((p) => p.entryId);
    await this.redis.multi().xack(USAGE_STREAM, GROUP, ...ids).xdel(USAGE_STREAM, ...ids).exec();
    return ids.length;
  }

  async cleanUp() {
    await this.pool.query("DELETE FROM usage_batches WHERE processed_at < now() - interval '7 days'");
  }

  async run() {
    this.running = true;
    let nextCleanUp = 0;
    while (this.running) {
      try {
        await this.init(); // also recreates the group if Redis lost its data
        while (this.running) {
          await this.runOnce();
          if (Date.now() > nextCleanUp) {
            nextCleanUp = Date.now() + 3600000;
            await this.cleanUp();
          }
        }
      } catch (error) {
        console.error(JSON.stringify({ level: 'error', msg: 'usage worker', error: error.message }));
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
  }

  stop() { this.running = false; }
}
