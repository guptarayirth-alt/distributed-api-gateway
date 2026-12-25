// Shows the whole system working, and fails with exit code 1 if any step gives a wrong answer.
import { setTimeout as sleep } from 'node:timers/promises';

const ADMIN = process.env.ADMIN_URL || 'http://127.0.0.1:9000';
const GATEWAY = process.env.GATEWAY_URL || 'http://127.0.0.1:8080';
const SERVICE = process.env.SERVICE_URL || 'http://127.0.0.1:3000';

async function admin(method, path, body) {
  const res = await fetch(ADMIN + path, {
    method, headers: { authorization: `Bearer ${process.env.ADMIN_TOKEN}` }, body: body && JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${await res.text()}`);
  return res.json();
}
const call = async (key, path = '/orders/42') => {
  const res = await fetch(GATEWAY + path, { headers: { 'x-api-key': key } });
  return { status: res.status, instance: res.headers.get('x-gateway-instance'), left: res.headers.get('x-ratelimit-remaining'), body: await res.json() };
};
const check = (ok, text) => { console.log(`${ok ? 'OK  ' : 'FAIL'} ${text}`); if (!ok) process.exitCode = 1; };

console.log('1. Register a service, a customer with a limit of 10 requests, and an API key');
await admin('PUT', '/routes', { prefix: '/orders', upstream: SERVICE });
await sleep(6000); // the other instances read new routes every 5 seconds
const tenant = await admin('POST', '/tenants', { name: `demo ${Date.now()}`, ratePerSec: 0, burst: 10 });
const { id: keyId, key } = await admin('POST', `/tenants/${tenant.id}/keys`, { label: 'demo' });

console.log('\n2. Send 50 requests at the same moment');
const answers = await Promise.all(Array.from({ length: 50 }, () => call(key)));
const passed = answers.filter((a) => a.status === 200);
const instances = [...new Set(answers.map((a) => a.instance))];
console.log('   Example answer:', JSON.stringify(passed[0]?.body));
check(passed.length === 10, `${passed.length} passed, ${answers.filter((a) => a.status === 429).length} were refused with 429`);
check(instances.length > 1, `the requests were answered by ${instances.length} gateway instances`);

console.log('\n3. Usage reaches PostgreSQL in the background');
let usage;
for (let i = 0; i < 50; i += 1) {
  usage = await admin('GET', `/tenants/${tenant.id}/usage`);
  if (usage.totalRequests >= 10) break;
  await sleep(200);
}
console.table(usage.rows);
check(usage.totalRequests === 10, `${usage.totalRequests} requests counted`);

console.log('4. Revoke the key');
await admin('DELETE', `/keys/${keyId}`);
check((await call(key)).status === 401, 'the key stopped working at once');
