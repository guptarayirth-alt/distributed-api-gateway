// Kills parts of the system while customers keep calling, then checks that the numbers still add up.
//   node bench/chaos.js [seconds]
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import Redis from 'ioredis';
import { adminClient, createTenant, startDatabase, startGatewayProcess, startRedis, startUpstream, testEnv, until } from '../test/services.js';

const SECONDS = Number(process.argv[2] || 60);
const dir = mkdtempSync(path.join(tmpdir(), 'chaos-'));
let redis = await startRedis(undefined, { dir }); // saves every change, like a careful production set-up
const [db, upstream] = await Promise.all([startDatabase(), startUpstream()]);
await db.pool.query("INSERT INTO routes(prefix, upstream) VALUES ('/echo', $1)", [upstream.url]);

const startGateway = async (i) => {
  const g = await startGatewayProcess({ redis, db, INSTANCE_ID: `gw-${i}` });
  await until(async () => (await fetch(`http://127.0.0.1:${g.adminPort}/healthz`)).ok, 'gateway');
  return g;
};
const startWorker = () => fork(new URL('../src/worker-main.js', import.meta.url), { env: { ...process.env, ...testEnv({ redis, db, WORKER_CLAIM_IDLE_MS: '1000' }) }, stdio: 'ignore' });

const gateways = await Promise.all([0, 1, 2].map(startGateway));
const workers = [startWorker(), startWorker()];
await until(async () => (await fetch(`http://127.0.0.1:${gateways[0].adminPort}/readyz`)).ok, 'ready');
const admin = adminClient(gateways[0].adminPort);
const open = await createTenant(admin, { name: 'open', ratePerSec: 1e6, burst: 1e6 });
const limited = await createTenant(admin, { name: 'limited', ratePerSec: 40, burst: 60 });

const counts = { open: {}, limited: {} };
const agent = new http.Agent({ keepAlive: true, maxSockets: 64 });
let running = true;
const call = (port, key) => new Promise((resolve) => {
  const req = http.get({ host: '127.0.0.1', port, path: '/echo', agent, headers: { 'x-api-key': key } }, (res) => {
    res.resume();
    res.on('end', () => resolve(res.statusCode));
    res.on('error', () => resolve('cut off'));
  });
  req.on('error', () => resolve('no connection'));
});
async function customer(name, key, pause) {
  for (let i = 0; running; i += 1) {
    const g = gateways[i % 3];
    const result = g.leaving ? 'skipped' : await call(g.port, key);
    if (result !== 'skipped') counts[name][result] = (counts[name][result] || 0) + 1;
    await sleep(pause);
  }
}
const clock = new Redis(redis.url);
clock.on('error', () => {});
const [s0] = await clock.time();
const customers = [...Array.from({ length: 12 }, () => customer('open', open.key, 3)), ...Array.from({ length: 8 }, () => customer('limited', limited.key, 5))];

const events = [];
const note = (text) => events.push(text);
const end = Date.now() + SECONDS * 1000;
for (let round = 0; Date.now() < end; round += 1) {
  await sleep(1500);
  const w = round % 2;
  workers[w].kill('SIGKILL'); // no chance to clean up
  await once(workers[w], 'exit');
  workers[w] = startWorker();
  note('worker killed');
  if (round % 2 === 0) { // a gateway is replaced, as in a normal update
    const i = 1 + (round / 2) % 2;
    gateways[i].leaving = true;
    await gateways[i].stop('SIGTERM');
    gateways[i] = await startGateway(i);
    note('gateway replaced');
  }
  if (round % 5 === 3) {
    await redis.stop('SIGTERM');
    await sleep(1200);
    redis = await startRedis(redis.port, { dir });
    note('Redis restarted');
  }
}
running = false;
await Promise.all(customers);
await until(async () => (await clock.ping()) === 'PONG', 'redis');
const [s1] = await clock.time();

const answered = (c) => Object.entries(c).filter(([k]) => k === '200').reduce((n, [, v]) => n + v, 0);
const counted = async (t) => (await db.pool.query('SELECT COALESCE(sum(requests), 0)::int AS n FROM usage_hourly WHERE tenant_id = $1', [t.id])).rows[0].n;
await until(async () => (await counted(open)) >= answered(counts.open) && (await counted(limited)) >= answered(counts.limited), 'usage', 30000).catch(() => {});
await sleep(2500); // would show anything that is counted twice

const seconds = Number(s1) - Number(s0) + 1;
const most = 60 + 40 * seconds;
const summary = {};
for (const e of events) summary[e] = (summary[e] || 0) + 1;
console.log('What was broken:', summary);
console.log('Answers:', counts);
console.table([
  { check: 'usage counted, open customer', expected: answered(counts.open), found: await counted(open) },
  { check: 'usage counted, limited customer', expected: answered(counts.limited), found: await counted(limited) },
  { check: 'passed by the limiter, at most', expected: most, found: answered(counts.limited) },
]);
const ok = answered(counts.open) === await counted(open) && answered(counts.limited) === await counted(limited) && answered(counts.limited) <= most;
console.log(ok ? 'ALL NUMBERS ADD UP' : 'THE NUMBERS DO NOT ADD UP');

clock.disconnect();
agent.destroy();
workers.forEach((w) => w.kill('SIGKILL'));
await Promise.all(gateways.map((g) => g.stop('SIGKILL')));
await upstream.stop(); await redis.stop(); await db.stop();
rmSync(dir, { recursive: true, force: true });
process.exit(ok ? 0 : 1);
