import { startApp } from './app.js';
import { loadConfig } from './config.js';

const config = loadConfig();
if (!config.adminToken) {
  console.error('Set ADMIN_TOKEN before starting the gateway');
  process.exit(1);
}
const app = await startApp(config);
console.log(JSON.stringify({ level: 'info', msg: 'gateway started', instance: config.instanceId, port: app.port, adminPort: app.adminPort }));
if (process.send) process.send({ port: app.port, adminPort: app.adminPort });

let stopping = false;
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    if (stopping) return;
    stopping = true;
    setTimeout(() => process.exit(1), 25000).unref(); // do not hang on a stuck connection
    await app.stop();
    process.exit(0);
  });
}
