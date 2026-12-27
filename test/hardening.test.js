// Tries to break the gateway: odd HTTP, misbehaving services, hostile callers and unlucky timing.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import http from 'node:http';
import net from 'node:net';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import Redis from 'ioredis';
import { startApp } from '../src/app.js';
import { USAGE_STREAM } from '../src/metering.js';
import { LocalRateLimiter } from '../src/rateLimiter.js';
import { UsageWorker } from '../src/worker.js';
import { adminClient, createTenant, startDatabase, startRedis, startUpstream, testConfig, until } from './services.js';

let redis; let db; let upstream; let app; let admin; let t; let raw; let rawAnswer; const rawSockets = new Set();

/** Sends exact bytes and returns everything that comes back until the connection closes or goes quiet. */
function sendRaw(port, text, quietMs = 300) {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, '127.0.0.1', () => socket.write(text));
    let out = '';
    socket.setTimeout(quietMs, () => { socket.destroy(); resolve(out); });
    socket.on('data', (d) => { out += d.toString('latin1'); });
    socket.on('end', () => resolve(out));
    socket.on('error', (e) => (out ? resolve(out) : reject(e)));
  });
}
const call = (path, options = {}) => fetch(`http://127.0.0.1:${app.port}${path}`, { ...options, headers: { 'x-api-key': t.key, ...options.headers } });

before(async () => {
  [redis, db] = await Promise.all([startRedis(), startDatabase()]);
  upstream = await startUpstream((req, res) => {
    if (req.url === '/reserved') {
      res.writeHead(200, { 'x-request-id': 'from-service', 'x-ratelimit-remaining': '999', 'set-cookie': ['a=1', 'b=2'] });
      res.end('x');
      return true;
    }
    if (req.url === '/stream') {
      res.write('0');
      let n = 0;
      const timer = setInterval(() => { n += 1; res.write(String(n)); if (n === 6) { clearInterval(timer); res.end(); } }, 100);
      return true;
    }
    if (req.url === '/stall') { res.write('start'); return true; }
    return false;
  });
  // A service written with plain sockets, so that it can misbehave in ways a normal server cannot
  raw = net.createServer((socket) => {
    rawSockets.add(socket);
    socket.on('close', () => rawSockets.delete(socket));
    socket.on('error', () => {});
    let text = '';
    socket.on('data', (d) => { text += d.toString('latin1'); if (/\r\n\r\n/.test(text) && rawAnswer) { const a = rawAnswer; text = ''; a(socket); } });
  }).listen(0, '127.0.0.1');
  await once(raw, 'listening');
  app = await startApp(testConfig({ redis, db }));
  admin = adminClient(app.adminPort);
  await admin('PUT', '/routes', { prefix: '/s', upstream: upstream.url, timeoutMs: 400 });
  await admin('PUT', '/routes', { prefix: '/big', upstream: upstream.url, timeoutMs: 10000 });
  await admin('PUT', '/routes', { prefix: '/raw', upstream: `http://127.0.0.1:${raw.address().port}`, timeoutMs: 800 });
  t = await createTenant(admin, { name: 'attacker', ratePerSec: 100000, burst: 100000 });
});
after(async () => {
  rawSockets.forEach((s) => s.destroy());
  await app.stop(); raw.close(); await upstream.stop(); await redis.stop(); await db.stop();
});

test('a caller cannot hide a second request inside the first (request smuggling)', async () => {
  const hidden = 'GET /secret HTTP/1.1\r\nhost: x\r\nx-tenant-id: victim\r\n\r\n';
  const before = upstream.seen.length;
  await sendRaw(app.port, `GET /s/a HTTP/1.1\r\nhost: x\r\nx-api-key: ${t.key}\r\nconnection: content-length\r\ncontent-length: ${hidden.length}\r\n\r\n${hidden}`);
  await sleep(100);
  const seen = upstream.seen.slice(before);
  assert.ok(!seen.some((r) => r.url === '/secret'), 'the hidden request reached the service as a request of its own');
  assert.equal(seen.length, 1);
  assert.equal(seen[0].body, hidden, 'it must arrive as the body, nothing else');
});

test('contradictory lengths are refused', async () => {
  const before = upstream.seen.length;
  const both = await sendRaw(app.port, `POST /s/a HTTP/1.1\r\nhost: x\r\nx-api-key: ${t.key}\r\ncontent-length: 5\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n`);
  const twice = await sendRaw(app.port, `POST /s/a HTTP/1.1\r\nhost: x\r\nx-api-key: ${t.key}\r\ncontent-length: 5\r\ncontent-length: 6\r\n\r\nhello!`);
  assert.match(both, /^HTTP\/1.1 400/);
  assert.match(twice, /^HTTP\/1.1 400/);
  assert.equal(upstream.seen.length, before);
});

test('a caller cannot pretend to be another tenant with look-alike headers', async () => {
  await call('/s/a', { headers: { 'X-Tenant-Id': 'victim', X_Tenant_Id: 'victim', 'x-real-ip': '6.6.6.6', forwarded: 'for=6.6.6.6', connection: 'x-tenant-id' } }).catch(() => {});
  await sendRaw(app.port, `GET /s/look HTTP/1.1\r\nhost: x\r\nx-api-key: ${t.key}\r\nconnection: x-tenant-id, close\r\nx_tenant_id: victim\r\nx-real-ip: 6.6.6.6\r\nforwarded: for=6.6.6.6\r\n\r\n`);
  const { headers } = upstream.seen.findLast((r) => r.url === '/look');
  assert.equal(headers['x-tenant-id'], t.id);
  assert.ok(!JSON.stringify(headers).includes('victim'), JSON.stringify(headers));
  assert.ok(!JSON.stringify(headers).includes('6.6.6.6'), JSON.stringify(headers));
});

test('a gateway key sent twice never reaches the service', async () => {
  await call('/s/twice', { headers: { authorization: `Bearer ${t.key}` } });
  assert.ok(!JSON.stringify(upstream.seen.at(-1).headers).includes('gw_'));
});

test('encoded ".." cannot climb out of a route', async () => {
  const before = upstream.seen.length;
  for (const path of ['/s/%2e%2e%2fadmin', '/s/..%2fadmin', '/s/%2e%2e%5cadmin', '/s/a/..%2f..%2fadmin', '/s/%00']) {
    const answer = await sendRaw(app.port, `GET ${path} HTTP/1.1\r\nhost: x\r\nx-api-key: ${t.key}\r\nconnection: close\r\n\r\n`);
    assert.match(answer, /^HTTP\/1.1 400/, path);
  }
  assert.equal(upstream.seen.length, before);
  assert.equal((await call('/s/a%2Fb/v1..2/%E2%82%AC')).status, 200, 'harmless paths still work');
});

test('a service cannot overwrite the gateway\'s own headers, and cookies survive', async () => {
  const res = await call('/s/reserved');
  assert.notEqual(res.headers.get('x-request-id'), 'from-service');
  assert.notEqual(res.headers.get('x-ratelimit-remaining'), '999');
  assert.deepEqual(res.headers.getSetCookie(), ['a=1', 'b=2']);
});

test('a long download that keeps moving is not cut off, but one that stalls is', async () => {
  assert.equal(await (await call('/s/stream')).text(), '0123456', '600 ms of data with a 400 ms time limit');
  const started = Date.now();
  await assert.rejects(call('/s/stall').then((r) => r.text()));
  assert.ok(Date.now() - started < 1500);
});

test('nonsense from a service gives 502 and does not crash the gateway', async () => {
  const nonsense = [
    'hello\r\n\r\n',
    'HTTP/1.1 099 Odd\r\ncontent-length: 0\r\n\r\n',
    'HTTP/1.1 0 Zero\r\ncontent-length: 0\r\n\r\n',
    'HTTP/1.1 200 OK\r\nbad header\u0001: x\r\ncontent-length: 0\r\n\r\n',
    'HTTP/1.1 200 OK\r\ncontent-length: abc\r\n\r\n',
    'HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: foo\r\n\r\n',
    '',
  ];
  for (const text of nonsense) {
    rawAnswer = (s) => { if (text) s.write(text, 'latin1'); s.end(); };
    assert.equal((await call('/raw/x')).status, 502, JSON.stringify(text));
  }
  assert.equal((await call('/s/ok')).status, 200);
});

test('a service that closes an idle connection does not cause an error', async () => {
  let first = true;
  rawAnswer = (s) => {
    if (s.used) { s.destroy(); return; } // the second request on a connection finds it closed
    s.used = true;
    s.write(`HTTP/1.1 200 OK\r\nconnection: keep-alive\r\ncontent-length: 2\r\n\r\n${first ? 'ok' : 'ok'}`);
    first = false;
  };
  const statuses = [];
  for (let i = 0; i < 10; i += 1) { const r = await call('/raw/idle'); await r.text(); statuses.push(r.status); }
  assert.deepEqual(statuses, Array(10).fill(200));
});

test('but a POST is never sent twice', async () => {
  let posts = 0;
  rawAnswer = (s) => { if (s.used) { posts += 1; s.destroy(); return; } s.used = true; s.write('HTTP/1.1 200 OK\r\nconnection: keep-alive\r\ncontent-length: 2\r\n\r\nok'); };
  rawSockets.forEach((s) => s.destroy());
  await sleep(50);
  await (await call('/raw/warm')).text();
  assert.equal((await call('/raw/pay', { method: 'POST', body: 'money' })).status, 502);
  assert.equal(posts, 1);
});

test('a service that refuses a large upload early can still answer', async () => {
  rawAnswer = (s) => { s.write('HTTP/1.1 403 Forbidden\r\ncontent-length: 2\r\nconnection: close\r\n\r\nno'); setTimeout(() => s.destroy(), 30); };
  for (let i = 0; i < 5; i += 1) {
    const status = await new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port: app.port, path: '/raw/up', method: 'POST', headers: { 'x-api-key': t.key } }, (r) => { let b = ''; r.on('data', (d) => { b += d; }); r.on('end', () => resolve(`${r.statusCode} ${b}`)); r.on('error', reject); });
      req.on('error', reject);
      const chunk = Buffer.alloc(65536);
      let n = 0;
      const more = () => { n += 1; if (n < 60 && !req.destroyed) { req.write(chunk); setTimeout(more, 2); } else req.end(); };
      more();
    });
    assert.equal(status, '403 no');
  }
});

test('HEAD, empty answers and unusual methods pass through', async () => {
  const head = await call('/s/h', { method: 'HEAD' });
  assert.equal(head.status, 200);
  for (const method of ['PUT', 'PATCH', 'DELETE', 'OPTIONS']) assert.equal((await (await call('/s/m', { method, body: 'b' })).json()).method, method);
  rawAnswer = (s) => s.end('HTTP/1.1 304 Not Modified\r\netag: "x"\r\n\r\n');
  assert.equal((await call('/raw/304')).status, 304);
});

test('5 MB in both directions arrives unchanged, 20 at a time', async () => {
  const body = Buffer.alloc(5e6, 'abcdefghij');
  await Promise.all(Array.from({ length: 20 }, async () => {
    const res = await call('/big/x', { method: 'POST', body });
    const back = await res.json();
    assert.equal(res.status, 200, JSON.stringify(back).slice(0, 200));
    assert.equal(back.body.length, 5e6);
    assert.ok(back.body === body.toString());
  }));
});

test('a changed limit is not undone by a lookup that was already running', async () => {
  const x = await createTenant(admin, { name: 'racer', ratePerSec: 0, burst: 100 });
  // Hold a lookup exactly between reading PostgreSQL and writing to Redis
  const { TenantStore } = await import('../src/tenants.js');
  let release;
  const gate = new Promise((r) => { release = r; });
  const slowPool = { query: async (...a) => { const rows = await db.pool.query(...a); await gate; return rows; } };
  const store = new TenantStore({ redis: app.redis, pool: slowPool, ttlSec: 30 });
  const lookup = store.findByKey(x.key);
  await sleep(100);
  await admin('PATCH', `/tenants/${x.id}`, { burst: 1 });
  release();
  await lookup;
  await sleep(50);
  const statuses = [];
  for (let i = 0; i < 4; i += 1) statuses.push((await fetch(`http://127.0.0.1:${app.port}/s/a`, { headers: { 'x-api-key': x.key } })).status);
  assert.deepEqual(statuses, [200, 429, 429, 429]);
});

test('local mode still lets a tenant with a tiny limit through', () => {
  const local = new LocalRateLimiter(3, () => 0);
  assert.equal(local.take({ id: 'tiny', burst: 2, ratePerSec: 1 }).allowed, true);
});

test('one impossible usage row cannot block all later usage', async () => {
  const r = new Redis(redis.url);
  const worker = new UsageWorker({ redis: r, pool: db.pool, name: 'w', blockMs: 10, claimIdleMs: 0 });
  await worker.init();
  const good = (n) => ({ t: t.id, h: 0, r: '/fine', s: 2, n, b: 0, l: 0 });
  for (const bad of [{ ...good(1), n: 1.5 }, { ...good(1), h: 1e18 }, { ...good(1), r: 'a\u0000b' }, { ...good(1), s: 99999 }]) {
    await r.xadd(USAGE_STREAM, '*', 'id', randomUUID(), 'rows', JSON.stringify([bad]));
  }
  await r.xadd(USAGE_STREAM, '*', 'id', randomUUID(), 'rows', JSON.stringify([good(5)]));
  for (let i = 0; i < 10; i += 1) await worker.runOnce().catch(() => {});
  const { rows } = await db.pool.query("SELECT requests::int AS n FROM usage_hourly WHERE route = '/fine'");
  r.disconnect();
  assert.deepEqual(rows, [{ n: 5 }]);
});

test('a worker that is down for days cannot fill up Redis', async () => {
  const small = await startApp(testConfig({ redis, db, METER_MAX_BACKLOG: '20', METER_FLUSH_MS: '5' }));
  const r = new Redis(redis.url);
  await r.del(USAGE_STREAM);
  const x = await createTenant(adminClient(small.adminPort), { name: 'backlog', ratePerSec: 1e6, burst: 1e6 });
  let sent = 0;
  for (let i = 0; i < 150; i += 1) { await (await fetch(`http://127.0.0.1:${small.port}/s/a`, { headers: { 'x-api-key': x.key } })).text(); sent += 1; await sleep(4); }
  assert.ok(await r.xlen(USAGE_STREAM) <= 21, `${await r.xlen(USAGE_STREAM)} batches are waiting`);
  // The worker returns: nothing was lost, it only waited in the gateway's memory
  const worker = new UsageWorker({ redis: r, pool: db.pool, name: 'back', blockMs: 10 });
  await until(async () => {
    await worker.init();
    await worker.runOnce();
    return (await db.pool.query('SELECT COALESCE(sum(requests), 0)::int AS n FROM usage_hourly WHERE tenant_id = $1', [x.id])).rows[0].n === sent;
  }, 'all usage');
  await small.stop();
  r.disconnect();
});

test('the admin API answers bad input with 400, not 500', async () => {
  const statuses = [];
  for (const [method, url, body] of [
    ['POST', '/tenants', { name: 'nul\u0000' }], ['POST', '/tenants', { name: 5 }], ['PATCH', `/tenants/${t.id}`, { burst: null }],
    ['PATCH', `/tenants/${t.id}`, { ratePerSec: -1 }], ['GET', `/tenants/${t.id}/usage?from=-271821-04-20`], ['GET', `/tenants/${t.id}/usage?from=x`],
    ['PUT', '/routes', { prefix: '/a/../b', upstream: upstream.url }], ['POST', `/tenants/${t.id}/keys`, { label: 'nul\u0000' }],
  ]) statuses.push([url, (await admin(method, url, body)).status]);
  assert.deepEqual(statuses.filter(([, s]) => s !== 400), []);
});

test('PostgreSQL goes away: known customers are still served, others get a clear 503, and it recovers', async () => {
  // a plug between the gateway and PostgreSQL that can be pulled
  const real = new URL(db.url);
  const wires = new Set();
  let plugged = true;
  const plug = net.createServer((near) => {
    if (!plugged) { near.destroy(); return; }
    const far = net.connect(Number(real.port), real.hostname);
    for (const [a, b] of [[near, far], [far, near]]) { wires.add(a); a.on('error', () => {}); a.on('close', () => { wires.delete(a); b.destroy(); }); a.pipe(b); }
  }).listen(0, '127.0.0.1');
  await once(plug, 'listening');
  const url = new URL(db.url);
  url.port = plug.address().port;
  url.hostname = '127.0.0.1';
  const other = await startApp(testConfig({ redis, db: { url: url.href } }));
  const get = (key) => fetch(`http://127.0.0.1:${other.port}/s/a`, { headers: { 'x-api-key': key } }).then((r) => r.status);
  const known = await createTenant(admin, { name: 'known', ratePerSec: 1000, burst: 1000 });
  const unknown = await createTenant(admin, { name: 'not seen yet', ratePerSec: 1000, burst: 1000 });
  assert.equal(await get(known.key), 200);

  plugged = false;
  wires.forEach((w) => w.destroy());
  await sleep(300); // several route refreshes fail meanwhile
  assert.equal(await get(known.key), 200, 'the key is in Redis and the routes are in memory');
  assert.equal(await get(unknown.key), 503);
  assert.equal((await fetch(`http://127.0.0.1:${other.adminPort}/readyz`)).status, 503);

  plugged = true;
  assert.equal(await until(() => get(unknown.key).then((s) => s === 200), 'recovery'), true);
  await other.stop();
  plug.close();
});

test('a frozen Redis does not freeze the gateway', async () => {
  redis.freeze();
  try {
    const started = Date.now();
    const statuses = await Promise.all(Array.from({ length: 50 }, () => call('/s/a').then((r) => r.status)));
    assert.ok(statuses.every((s) => s === 503), statuses.join());
    assert.ok(Date.now() - started < 1500, `${Date.now() - started} ms`);
  } finally {
    redis.unfreeze();
  }
  await until(async () => (await call('/s/a')).status === 200, 'recovery');
});
