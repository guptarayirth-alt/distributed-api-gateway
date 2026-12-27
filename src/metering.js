import { randomUUID } from 'node:crypto';

export const USAGE_STREAM = 'gw:usage';
const HOUR = 3600000;

/**
 * Counts usage without making the request wait.
 *
 * record() only adds to a map in memory. Every flush interval the map becomes one batch on a Redis stream,
 * and a separate worker moves batches into PostgreSQL.
 *
 * If a send fails it is retried with the same batch id. Redis may then hold the batch twice, and the worker
 * counts it once. While Redis is away, counts keep adding up in the map, so an outage costs little memory.
 * If this process is killed, the counts it has not sent yet are lost: normally one flush interval.
 */
export class UsageMeter {
  constructor({ redis, flushMs, maxRows, maxBacklog = 50000, metrics }) {
    Object.assign(this, { redis, flushMs, maxRows, maxBacklog, metrics });
    this.rows = new Map();
    this.batch = null; // the batch being sent, kept until Redis accepts it
    this.sending = null;
  }

  start() {
    this.timer = setInterval(() => this.flush().catch(() => {}), this.flushMs);
    this.timer.unref();
  }

  record({ tenantId, route, status, bytesOut, latencyMs, at = Date.now() }) {
    const hour = Math.floor(at / HOUR) * HOUR;
    const statusClass = Math.floor(status / 100);
    const key = `${tenantId}|${hour}|${statusClass}|${route}`;
    const row = this.rows.get(key);
    if (row) {
      row.n += 1;
      row.b += bytesOut;
      row.l += latencyMs;
    } else if (this.rows.size < this.maxRows) {
      this.rows.set(key, { t: tenantId, h: hour, r: route, s: statusClass, n: 1, b: bytesOut, l: latencyMs });
    } else {
      this.metrics?.inc('gateway_usage_dropped_requests_total'); // protects memory, and is visible in /metrics
    }
  }

  /** Sends everything recorded so far. Rejects if Redis refuses, and keeps the counts for the next try. */
  async flush() {
    while (this.sending || this.batch || this.rows.size) {
      if (!this.sending) this.sending = this.sendOne().finally(() => { this.sending = null; });
      await this.sending;
    }
  }

  async sendOne() {
    // If no worker is running, batches would pile up until Redis is full, and then the limits stop working too.
    // So past a certain length the counts wait here instead, where a thousand requests take no more room than one.
    if (await this.redis.xlen(USAGE_STREAM) >= this.maxBacklog) {
      this.metrics?.inc('gateway_usage_backlog_full_total');
      throw new Error('too many usage batches are waiting: is the worker running?');
    }
    if (!this.batch) {
      this.batch = { id: randomUUID(), rows: JSON.stringify([...this.rows.values()]) };
      this.rows = new Map();
    }
    await this.redis.xadd(USAGE_STREAM, '*', 'id', this.batch.id, 'rows', this.batch.rows);
    this.batch = null;
    this.metrics?.inc('gateway_usage_batches_total');
  }

  async stop() {
    clearInterval(this.timer);
    await this.flush();
  }
}
