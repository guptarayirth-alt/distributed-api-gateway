import { createHash, timingSafeEqual } from 'node:crypto';
import http from 'node:http';
import { sendJson } from './gateway.js';
import { generateKey, hashKey, toTenant } from './tenants.js';

const UUID = '([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})';
const digest = (text) => createHash('sha256').update(text).digest();

class HttpError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}
const need = (ok, message) => { if (!ok) throw new HttpError(400, message); };

async function readJson(req) {
  let text = '';
  for await (const chunk of req) {
    text += chunk;
    if (text.length > 100000) throw new HttpError(413, 'body too large');
  }
  try {
    const body = JSON.parse(text || '{}');
    if (body && typeof body === 'object' && !Array.isArray(body)) return body;
  } catch { /* answered below */ }
  throw new HttpError(400, 'body must be a JSON object');
}

function checkLimits({ ratePerSec, burst, dailyQuota, active }) {
  need(ratePerSec === undefined || (Number.isFinite(ratePerSec) && ratePerSec >= 0), 'ratePerSec must be 0 or more');
  need(burst === undefined || (Number.isInteger(burst) && burst >= 1 && burst <= 1e6), 'burst must be a whole number from 1 to 1000000');
  need(dailyQuota === undefined || (Number.isSafeInteger(dailyQuota) && dailyQuota >= 0), 'dailyQuota must be a whole number, 0 for none');
  need(active === undefined || typeof active === 'boolean', 'active must be true or false');
}

/** Private server for operators: tenants, keys, routes, usage, health and metrics. Do not expose it publicly. */
export function createAdmin({ config, pool, redis, tenants, routes, metrics }) {
  const token = digest(config.adminToken);

  const keyHashes = async (tenantId) => (await pool.query('SELECT key_hash FROM api_keys WHERE tenant_id = $1 AND revoked_at IS NULL', [tenantId])).rows.map((r) => r.key_hash);

  const endpoints = [
    ['POST', /^\/tenants$/, async (_, body) => {
      const { name, ratePerSec = 10, burst = 20, dailyQuota = 0 } = body;
      need(typeof name === 'string' && name.trim() && name.length <= 200, 'name is required');
      checkLimits({ ratePerSec, burst, dailyQuota });
      const { rows } = await pool.query(
        'INSERT INTO tenants(name, rate_per_sec, burst, daily_quota) VALUES ($1,$2,$3,$4) RETURNING *',
        [name.trim(), ratePerSec, burst, dailyQuota],
      );
      return [201, toTenant(rows[0])];
    }],
    ['GET', /^\/tenants$/, async () => [200, (await pool.query('SELECT * FROM tenants ORDER BY created_at')).rows.map(toTenant)]],
    ['PATCH', new RegExp(`^/tenants/${UUID}$`), async ([id], body) => {
      checkLimits(body);
      const { rows } = await pool.query(
        `UPDATE tenants SET rate_per_sec = COALESCE($2, rate_per_sec), burst = COALESCE($3, burst),
         daily_quota = COALESCE($4, daily_quota), active = COALESCE($5, active) WHERE id = $1 RETURNING *`,
        [id, body.ratePerSec, body.burst, body.dailyQuota, body.active],
      );
      if (!rows[0]) throw new HttpError(404, 'tenant not found');
      const hashes = await keyHashes(id);
      if (rows[0].active) await tenants.update(hashes, toTenant(rows[0]));
      else await tenants.markRevoked(hashes);
      return [200, toTenant(rows[0])];
    }],
    ['POST', new RegExp(`^/tenants/${UUID}/keys$`), async ([id], body) => {
      const key = generateKey();
      const { rows } = await pool.query(
        'INSERT INTO api_keys(tenant_id, key_hash, label) SELECT id, $2, $3 FROM tenants WHERE id = $1 RETURNING id',
        [id, hashKey(key), String(body.label || '').slice(0, 200)],
      );
      if (!rows[0]) throw new HttpError(404, 'tenant not found');
      return [201, { id: rows[0].id, key, note: 'Store this key now. It is not shown again.' }];
    }],
    ['DELETE', new RegExp(`^/keys/${UUID}$`), async ([id]) => {
      const { rows } = await pool.query('UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE id = $1 RETURNING key_hash', [id]);
      if (!rows[0]) throw new HttpError(404, 'key not found');
      await tenants.markRevoked([rows[0].key_hash]);
      return [200, { revoked: true }];
    }],
    ['GET', /^\/routes$/, async () => [200, (await pool.query('SELECT * FROM routes ORDER BY prefix')).rows]],
    ['PUT', /^\/routes$/, async (_, body) => {
      const { prefix, upstream, stripPrefix = true, timeoutMs = 10000 } = body;
      need(typeof prefix === 'string' && /^\/([\w.~-]+(\/[\w.~-]+)*)?$/.test(prefix)
        && !prefix.split('/').some((part) => part === '.' || part === '..'), 'prefix must look like /orders');
      let url;
      try { url = new URL(upstream); } catch { /* checked next */ }
      need(url && ['http:', 'https:'].includes(url.protocol), 'upstream must be an http or https URL');
      need(typeof stripPrefix === 'boolean', 'stripPrefix must be true or false');
      need(Number.isInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 600000, 'timeoutMs must be from 1 to 600000');
      await pool.query(
        `INSERT INTO routes(prefix, upstream, strip_prefix, timeout_ms) VALUES ($1,$2,$3,$4)
         ON CONFLICT (prefix) DO UPDATE SET upstream = $2, strip_prefix = $3, timeout_ms = $4`,
        [prefix, url.href, stripPrefix, timeoutMs],
      );
      await routes.load(); // other instances pick it up at their next refresh
      return [200, { prefix, upstream: url.href, stripPrefix, timeoutMs }];
    }],
    ['GET', new RegExp(`^/tenants/${UUID}/usage$`), async ([id], _, query) => {
      const to = new Date(query.get('to') || Date.now());
      const from = new Date(query.get('from') || to.getTime() - 86400000);
      need([from, to].every((d) => d.getUTCFullYear() >= 2000 && d.getUTCFullYear() < 3000), 'from and to must be dates');
      const { rows } = await pool.query(
        `SELECT hour, route, status_class, requests, bytes_out, latency_ms FROM usage_hourly
         WHERE tenant_id = $1 AND hour >= date_trunc('hour', $2::timestamptz) AND hour <= $3 ORDER BY hour, route, status_class`, [id, from, to],
      );
      const list = rows.map((r) => ({
        hour: r.hour, route: r.route, status: `${r.status_class}xx`, requests: Number(r.requests), bytesOut: Number(r.bytes_out),
        averageLatencyMs: Math.round((r.latency_ms / Number(r.requests)) * 100) / 100,
      }));
      return [200, { from, to, totalRequests: list.reduce((n, r) => n + r.requests, 0), rows: list }];
    }],
  ];

  async function ready() {
    const check = async (work) => {
      let timer;
      try {
        await Promise.race([work(), new Promise((_, no) => { timer = setTimeout(() => no(new Error('timeout')), 1000); })]);
        return true;
      } catch { return false; } finally { clearTimeout(timer); }
    };
    const [redisOk, postgresOk] = await Promise.all([check(() => redis.ping()), check(() => pool.query('SELECT 1'))]);
    // In local mode the gateway can still serve without Redis.
    return { ok: postgresOk && (redisOk || config.rateLimitFailMode === 'local'), redis: redisOk, postgres: postgresOk };
  }

  async function handle(req, res) {
    const url = new URL(req.url, 'http://admin');
    if (req.method === 'GET' && url.pathname === '/healthz') return sendJson(res, 200, { ok: true, instance: config.instanceId });
    if (req.method === 'GET' && url.pathname === '/readyz') {
      const state = await ready();
      return sendJson(res, state.ok ? 200 : 503, state);
    }
    if (req.method === 'GET' && url.pathname === '/metrics') {
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
      return res.end(metrics.render());
    }

    const given = /^Bearer (.+)$/.exec(req.headers.authorization || '')?.[1] || '';
    if (!config.adminToken || !timingSafeEqual(digest(given), token)) throw new HttpError(401, 'admin token required');
    for (const [method, pattern, run] of endpoints) {
      const match = pattern.exec(url.pathname);
      if (match && method === req.method) {
        const body = ['POST', 'PUT', 'PATCH'].includes(method) ? await readJson(req) : {};
        return sendJson(res, ...await run(match.slice(1), body, url.searchParams));
      }
    }
    throw new HttpError(404, 'not found');
  }

  return http.createServer((req, res) => {
    handle(req, res).catch((error) => {
      // PostgreSQL error codes: 23505 = already exists, 22xxx = a value it cannot store, such as a zero character
      const code = String(error.code);
      const status = error.status || (code === '23505' ? 409 : /^22...$/.test(code) ? 400 : 500);
      const message = error.status ? error.message : { 409: 'already exists', 400: 'a value is not valid', 500: 'internal error' }[status];
      if (status === 500) console.error(JSON.stringify({ level: 'error', msg: 'admin', error: error.message }));
      if (res.headersSent) return res.destroy();
      return sendJson(res, status, { error: message });
    });
  });
}
