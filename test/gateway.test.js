import assert from 'node:assert/strict';
import http from 'node:http';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { startApp } from '../src/app.js';
import { adminClient, createTenant, startDatabase, startRedis, startUpstream, testConfig } from './services.js';

let redis; let db; let upstream; let app; let admin; let base;
const call = (path, key, options = {}) => fetch(base + path, { ...options, headers: { ...(key && { 'x-api-key': key }), ...options.headers } });

before(async () => {
  [redis, db] = await Promise.all([startRedis(), startDatabase()]);
  upstream = await startUpstream((req, res) => {
    if (req.url.includes('/slow')) { setTimeout(() => res.end('late'), 1500); return true; }
    if (req.url.includes('/fail')) { res.writeHead(500); res.end('broken'); return true; }
    if (req.url.includes('/cut')) { res.writeHead(200, { 'content-length': 100 }); res.write('part'); setTimeout(() => res.destroy(), 20); return true; }
    return false;
  });
  app = await startApp(testConfig({ redis, db, MAX_BODY_BYTES: '1000' }));
  admin = adminClient(app.adminPort);
  base = `http://127.0.0.1:${app.port}`;
  await admin('PUT', '/routes', { prefix: '/orders', upstream: `${upstream.url}/v1`, timeoutMs: 400 });
  await admin('PUT', '/routes', { prefix: '/orders/special', upstream: upstream.url, stripPrefix: false });
  await admin('PUT', '/routes', { prefix: '/dead', upstream: 'http://127.0.0.1:1' });
});
after(async () => { await app.stop(); await upstream.stop(); await redis.stop(); await db.stop(); });

test('forwards a request and its answer', async () => {
  const t = await createTenant(admin, { name: 'basic', ratePerSec: 100, burst: 100 });
  const res = await call('/orders/7?x=1&y=a%20b', t.key, { method: 'POST', body: 'hello' });
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { method: 'POST', url: '/v1/7?x=1&y=a%20b', body: 'hello' });
  assert.equal(res.headers.get('x-ratelimit-limit'), '100');
  assert.equal(res.headers.get('x-ratelimit-remaining'), '99');
});

test('hides the key from the service and sets the tenant itself', async () => {
  const t = await createTenant(admin, { name: 'headers' });
  await call('/orders/h', t.key, { headers: { 'x-tenant-id': 'somebody-else', 'x-forwarded-for': '1.2.3.4', authorization: 'Basic for-the-service' } });
  const { headers } = upstream.seen.at(-1);
  assert.equal(headers['x-api-key'], undefined);
  assert.equal(headers['x-tenant-id'], t.id);
  assert.equal(headers.authorization, 'Basic for-the-service');
  assert.ok(!headers['x-forwarded-for'].includes('1.2.3.4'), 'a caller cannot fake its address');
  await call('/orders/h', null, { headers: { authorization: `Bearer ${t.key}` } });
  assert.equal(upstream.seen.at(-1).headers.authorization, undefined);
});

test('refuses missing, malformed and unknown keys without calling the service', async () => {
  const before = upstream.seen.length;
  assert.equal((await call('/orders')).status, 401);
  assert.equal((await call('/orders', 'junk')).status, 401);
  assert.equal((await call('/orders', `gw_${'A'.repeat(43)}`)).status, 401);
  assert.equal(upstream.seen.length, before);
});

test('stores only a hash of the key', async () => {
  const t = await createTenant(admin, { name: 'hash' });
  const { rows } = await db.pool.query('SELECT * FROM api_keys WHERE tenant_id = $1', [t.id]);
  assert.ok(!JSON.stringify(rows).includes(t.key));
});

test('a revoked key and a switched-off tenant stop at once', async () => {
  const a = await createTenant(admin, { name: 'revoked' });
  assert.equal((await call('/orders', a.key)).status, 200);
  await admin('DELETE', `/keys/${a.keyId}`);
  assert.equal((await call('/orders', a.key)).status, 401);
  const b = await createTenant(admin, { name: 'off' });
  assert.equal((await call('/orders', b.key)).status, 200);
  await admin('PATCH', `/tenants/${b.id}`, { active: false });
  assert.equal((await call('/orders', b.key)).status, 401);
  await admin('PATCH', `/tenants/${b.id}`, { active: true });
  assert.equal((await call('/orders', b.key)).status, 200);
});

test('answers 429 with a wait time, and a new limit applies at once', async () => {
  const t = await createTenant(admin, { name: 'limited', ratePerSec: 0.5, burst: 1 });
  await call('/orders', t.key);
  const res = await call('/orders', t.key);
  assert.equal(res.status, 429);
  assert.equal(res.headers.get('retry-after'), '2');
  assert.equal((await res.json()).error.code, 'rate_limited');
  await admin('PATCH', `/tenants/${t.id}`, { ratePerSec: 1000, burst: 50 });
  await sleep(10);
  assert.equal((await call('/orders', t.key)).status, 200);
});

test('a second key does not give a tenant a second limit', async () => {
  const t = await createTenant(admin, { name: 'two keys', ratePerSec: 0, burst: 2 });
  const second = (await admin('POST', `/tenants/${t.id}/keys`, {})).body.key;
  const statuses = [];
  for (const key of [t.key, second, t.key, second]) statuses.push((await call('/orders', key)).status);
  assert.deepEqual(statuses, [200, 200, 429, 429]);
});

test('reports the daily quota', async () => {
  const t = await createTenant(admin, { name: 'quota', dailyQuota: 1 });
  assert.equal((await call('/orders', t.key)).headers.get('x-quota-remaining'), '0');
  const res = await call('/orders', t.key);
  assert.equal((await res.json()).error.code, 'quota_exceeded');
});

test('picks the longest matching route, on whole path parts', async () => {
  const t = await createTenant(admin, { name: 'routes', ratePerSec: 100, burst: 100 });
  assert.equal((await (await call('/orders/special/1', t.key)).json()).url, '/orders/special/1');
  assert.equal((await call('/orders-old', t.key)).status, 404);
});

test('odd paths cannot escape a route', async () => {
  const t = await createTenant(admin, { name: 'paths', ratePerSec: 100, burst: 100 });
  const raw = (path) => new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port: app.port, path, headers: { 'x-api-key': t.key } }, (r) => { r.resume(); resolve(r.statusCode); }).on('error', reject);
  });
  const before = upstream.seen.length;
  assert.equal(await raw('/orders/../../admin'), 404);
  assert.equal(await raw('/orders/%2e%2e/admin'), 404);
  assert.equal(await raw('//evil.example/orders'), 404);
  assert.equal(await raw('http://evil.example/orders'), 400);
  assert.equal(upstream.seen.length, before);
});

test('turns service failures into clear answers', async () => {
  const t = await createTenant(admin, { name: 'failures', ratePerSec: 100, burst: 100 });
  assert.equal((await call('/dead', t.key)).status, 502);
  assert.equal((await call('/orders/slow', t.key)).status, 504);
  assert.equal((await call('/orders/fail', t.key)).status, 500);
  const before = app.metrics.get('gateway_requests_total', { status: 502 });
  await assert.rejects(call('/orders/cut', t.key).then((r) => r.text()), 'a half answer must not look complete');
  assert.equal(app.metrics.get('gateway_requests_total', { status: 502 }), before + 1);
  assert.equal((await call('/orders', t.key)).status, 200, 'still healthy afterwards');
});

test('limits the body size, also when the size is not announced', async () => {
  const t = await createTenant(admin, { name: 'bodies', ratePerSec: 100, burst: 100 });
  assert.equal((await call('/orders', t.key, { method: 'POST', body: 'x'.repeat(1001) })).status, 413);
  const chunked = await new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port: app.port, path: '/orders', method: 'POST', headers: { 'x-api-key': t.key } }, (r) => { r.resume(); resolve(r.statusCode); });
    req.on('error', reject);
    req.write('x'.repeat(600));
    setTimeout(() => req.end('x'.repeat(600)), 30);
  });
  assert.equal(chunked, 413);
});

test('a client that hangs up is recorded as 499', async () => {
  const t = await createTenant(admin, { name: 'hangup' });
  await assert.rejects(call('/orders/slow', t.key, { signal: AbortSignal.timeout(100) }));
  await sleep(100);
  assert.equal(app.metrics.get('gateway_requests_total', { status: 499 }), 1);
});

test('the admin API needs its token and checks input', async () => {
  const open = await fetch(`http://127.0.0.1:${app.adminPort}/tenants`);
  assert.equal(open.status, 401);
  assert.equal((await admin('POST', '/tenants', { name: 'x', burst: 0 })).status, 400);
  assert.equal((await admin('POST', '/tenants', { name: 'basic' })).status, 409);
  assert.equal((await admin('PUT', '/routes', { prefix: '/a', upstream: 'file:///etc/passwd' })).status, 400);
  assert.equal((await fetch(`http://127.0.0.1:${app.adminPort}/readyz`)).status, 200);
  assert.match(await (await fetch(`http://127.0.0.1:${app.adminPort}/metrics`)).text(), /gateway_requests_total\{status="200"\} \d+/);
});
