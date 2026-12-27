// Starts what the tests need: a private redis-server, and a PostgreSQL database.
// Set TEST_DATABASE_URL to use a PostgreSQL that is already running (the CI does this).
import { execFileSync, fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { loadConfig } from '../src/config.js';
import { createPool, migrate } from '../src/db.js';

export async function freePort() {
  const server = net.createServer().listen(0);
  await once(server, 'listening');
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

export async function until(check, what = 'condition', ms = 15000) {
  const end = Date.now() + ms;
  for (;;) {
    try { const value = await check(); if (value) return value; } catch { /* try again */ }
    if (Date.now() > end) throw new Error(`Timed out waiting for ${what}`);
    await sleep(25);
  }
}

export async function startRedis(port, { dir } = {}) {
  const usePort = port || await freePort();
  const child = spawn('redis-server', ['--port', String(usePort), '--save', '', '--bind', '127.0.0.1',
    ...(dir ? ['--dir', dir, '--appendonly', 'yes', '--appendfsync', 'always'] : ['--appendonly', 'no'])], { stdio: 'ignore' });
  await until(async () => {
    const socket = net.connect(usePort, '127.0.0.1');
    socket.write('PING\r\n');
    const [data] = await once(socket, 'data');
    socket.destroy();
    return String(data).startsWith('+PONG');
  }, 'redis');
  return {
    port: usePort, url: `redis://127.0.0.1:${usePort}`,
    freeze() { child.kill('SIGSTOP'); }, // still connected, but it does not answer
    unfreeze() { child.kill('SIGCONT'); },
    async stop(signal = 'SIGKILL') { if (child.exitCode === null) { child.kill(signal); await once(child, 'exit'); } },
  };
}

async function startPostgres(durable) {
  if (process.env.TEST_DATABASE_URL) return { url: process.env.TEST_DATABASE_URL, stop() {} };
  const root = '/usr/lib/postgresql';
  const bin = existsSync(root) ? path.join(root, readdirSync(root).sort((a, b) => b - a)[0], 'bin') : '';
  const dir = mkdtempSync(path.join(tmpdir(), 'gw-pg-'));
  const port = await freePort();
  const asRoot = process.getuid() === 0; // PostgreSQL refuses to run as root
  if (asRoot) execFileSync('chown', ['postgres', dir]);
  const run = (tool, args) => {
    const command = path.join(bin, tool);
    execFileSync(asRoot ? 'runuser' : command, asRoot ? ['-u', 'postgres', '--', command, ...args] : args, { stdio: 'ignore', cwd: dir });
  };
  run('initdb', ['-D', `${dir}/data`, '-U', 'postgres', '-A', 'trust']);
  run('pg_ctl', ['-D', `${dir}/data`, '-w', '-l', `${dir}/log`, '-o', `-p ${port} -k ${dir} ${durable ? '' : ' -c fsync=off'}`, 'start']);
  return {
    url: `postgres://postgres@127.0.0.1:${port}/postgres`,
    stop() { run('pg_ctl', ['-D', `${dir}/data`, '-m', 'immediate', 'stop']); rmSync(dir, { recursive: true, force: true }); },
  };
}

/** A fresh database for one test file. */
export async function startDatabase({ durable = false } = {}) {
  const server = await startPostgres(durable);
  const name = `gw_test_${process.pid}_${Date.now()}`;
  const admin = new pg.Client(server.url);
  await admin.connect();
  await admin.query(`CREATE DATABASE ${name}`);
  await admin.end();
  const url = new URL(server.url);
  url.pathname = `/${name}`;
  const pool = createPool(url.href);
  await migrate(pool);
  return { url: url.href, pool, async stop() { await pool.end(); await server.stop(); } };
}

/** A stand-in for a real service behind the gateway. It reports what it received. */
export async function startUpstream(handler) {
  const seen = [];
  const server = http.createServer(async (req, res) => {
    let body = '';
    try { for await (const chunk of req) body += chunk; } catch { return; } // the gateway hung up
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });
    if (handler?.(req, res)) return;
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ method: req.method, url: req.url, body }));
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    url: `http://127.0.0.1:${server.address().port}`, seen,
    stop() { server.closeAllConnections(); return new Promise((resolve) => server.close(resolve)); },
  };
}

export const ADMIN_TOKEN = 'test-admin-token';
export function testEnv({ redis, db, ...extra }) {
  return {
    PORT: '0', ADMIN_PORT: '0', ADMIN_TOKEN, REDIS_URL: redis.url, DATABASE_URL: db.url, METER_FLUSH_MS: '50', ROUTE_REFRESH_MS: '100', ...extra,
  };
}
export const testConfig = (options) => loadConfig(testEnv(options));

/** A gateway in its own operating-system process, as in production. */
export async function startGatewayProcess(options) {
  const child = fork(new URL('../src/index.js', import.meta.url), {
    env: { ...process.env, ...testEnv(options) }, stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
  });
  const [ports] = await once(child, 'message');
  return { ...ports, child, async stop(signal = 'SIGTERM') { if (child.exitCode === null && !child.signalCode) { child.kill(signal); await once(child, 'exit'); } } };
}

export function adminClient(port) {
  return async (method, url, body) => {
    const res = await fetch(`http://127.0.0.1:${port}${url}`, {
      method, headers: { authorization: `Bearer ${ADMIN_TOKEN}` }, body: body && JSON.stringify(body),
    });
    return { status: res.status, body: await res.json() };
  };
}

export async function createTenant(admin, limits) {
  const tenant = (await admin('POST', '/tenants', limits)).body;
  const key = (await admin('POST', `/tenants/${tenant.id}/keys`, {})).body;
  return { ...tenant, key: key.key, keyId: key.id };
}
