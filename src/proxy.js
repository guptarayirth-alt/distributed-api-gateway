import http from 'node:http';
import https from 'node:https';
import { pipeline } from 'node:stream';
import { RouteTable } from './routes.js';

// These headers describe one connection, not the message, so a proxy must not pass them on (RFC 9110, 7.6.1).
const HOP_BY_HOP = ['connection', 'keep-alive', 'proxy-connection', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade'];

export function endToEndHeaders(headers) {
  const named = String(headers.connection || '').toLowerCase().split(',').map((h) => h.trim());
  const drop = new Set([...HOP_BY_HOP, ...named]);
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !drop.has(name)));
}

export class Proxy {
  constructor({ maxBodyBytes }) {
    this.maxBodyBytes = maxBodyBytes;
    this.agents = {
      'http:': new http.Agent({ keepAlive: true, maxSockets: 256 }),
      'https:': new https.Agent({ keepAlive: true, maxSockets: 256 }),
    };
  }

  /**
   * Streams the request to the upstream service and the answer back.
   * Resolves when finished, with { status, bytesOut }. Never rejects.
   * fail(status, code, message) sends an error answer to the client.
   */
  forward({ req, res, route, url, headers, fail }) {
    return new Promise((resolve) => {
      let bytesOut = 0;
      let settled = false;
      const done = (status) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ status, bytesOut });
      };
      const giveUp = (status, code, message) => {
        if (settled) return;
        if (res.headersSent) res.destroy(); // too late for an error answer, so cut the connection
        else fail(status, code, message);
        done(status);
        upstreamReq.destroy();
      };

      const { upstream } = route;
      const upstreamReq = (upstream.protocol === 'https:' ? https : http).request({
        protocol: upstream.protocol,
        hostname: upstream.hostname.replace(/^\[|\]$/g, ''),
        port: upstream.port || undefined,
        method: req.method,
        path: RouteTable.targetPath(route, url.pathname) + url.search,
        headers: { ...headers, host: upstream.host },
        agent: this.agents[upstream.protocol],
      });
      const timer = setTimeout(() => giveUp(504, 'upstream_timeout', 'The service took too long to answer'), route.timeoutMs);

      upstreamReq.on('error', () => giveUp(502, 'upstream_unavailable', 'The service could not be reached'));
      upstreamReq.on('response', (upstreamRes) => {
        if (settled) return upstreamRes.resume();
        upstreamRes.on('data', (chunk) => { bytesOut += chunk.length; });
        upstreamRes.on('error', () => done(502)); // the service broke off halfway through its answer
        res.writeHead(upstreamRes.statusCode, endToEndHeaders(upstreamRes.headers));
        return pipeline(upstreamRes, res, () => done(upstreamRes.statusCode));
      });

      // The client went away: stop the work it no longer wants. 499 is the usual code for this.
      res.on('close', () => { if (!res.writableFinished) { done(499); upstreamReq.destroy(); } });

      let received = 0;
      req.on('data', (chunk) => {
        received += chunk.length;
        if (received > this.maxBodyBytes) giveUp(413, 'body_too_large', 'The request body is too large');
      });
      req.pipe(upstreamReq);
    });
  }

  close() { Object.values(this.agents).forEach((a) => a.destroy()); }
}
