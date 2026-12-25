// A tiny service to put behind the gateway. It answers with what it received.
import http from 'node:http';

const port = Number(process.env.PORT || 3000);
const server = http.createServer(async (req, res) => {
  let body = '';
  for await (const chunk of req) body += chunk;
  res.setHeader('content-type', 'application/json');
  res.end(JSON.stringify({ method: req.method, path: req.url, tenant: req.headers['x-tenant-id'], requestId: req.headers['x-request-id'], body }));
});
server.listen(port, () => console.log(`echo service on port ${port}`));
process.on('SIGTERM', () => process.exit(0));
