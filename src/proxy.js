import http from 'node:http';
import https from 'node:https';
import { pipeline } from 'node:stream';
import { RouteTable } from './routes.js';

// These headers describe one connection, not the message, so a proxy must not pass them on (RFC 9110, 7.6.1).
const HOP_BY_HOP = ['connection', 'keep-alive', 'proxy-connection', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade'];

// A caller may name more headers to drop in "Connection", but never these. Without content-length the service could
// not tell where the body ends, and would read the rest of it as a new request (request smuggling).
const KEEP = new Set(['content-length', 'host']);

export function endToEndHeaders(headers) {
  const named = String(headers.connection || '').toLowerCase().split(',').map((h) => h.trim()).filter((h) => !KEEP.has(h));
  const drop = new Set([...HOP_BY_HOP, ...named]);
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !drop.has(name)));
}

// Headers that the gateway sets on every answer. A service must not replace them.
const RESERVED = /^x-(request-id|gateway-instance|ratelimit-.*|quota-.*)$/;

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
   * Resolves when finished, with { status, bytesOut }.
   * fail(status, code, message) sends an error answer to the client.
   */
  forward({ req, res, route, url, headers, fail }) {
    return new Promise((resolve) => {
      const hasBody = 'content-length' in headers ? headers['content-length'] !== '0' : 'transfer-encoding' in headers;
      const mayRepeat = ['GET', 'HEAD', 'OPTIONS'].includes(req.method) && !hasBody;
      let bytesOut = 0;
      let received = 0;
      let settled = false;
      let answered = false;
      let upstreamReq;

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
        upstreamReq?.destroy();
      };
      // Limits the time without any progress, so a long transfer that keeps moving is not cut off.
      const timer = setTimeout(() => giveUp(504, 'upstream_timeout', 'The service took too long to answer'), route.timeoutMs);
      const unavailable = () => giveUp(502, 'upstream_unavailable', 'The service could not be reached');
      const nonsense = () => giveUp(502, 'upstream_invalid', 'The service sent an invalid answer');

      const onResponse = (upstreamRes) => {
        if (settled) { upstreamRes.resume(); return; }
        answered = true;
        timer.refresh();
        try {
          const answer = Object.entries(endToEndHeaders(upstreamRes.headers)).filter(([name]) => !RESERVED.test(name));
          res.writeHead(upstreamRes.statusCode, Object.fromEntries(answer));
        } catch { // for example status 099, which Node refuses to send on
          nonsense();
          return;
        }
        upstreamRes.on('data', (chunk) => { bytesOut += chunk.length; timer.refresh(); });
        upstreamRes.on('error', () => done(502)); // the service broke off halfway through its answer
        pipeline(upstreamRes, res, () => done(upstreamRes.statusCode));
      };

      const send = (attempt) => {
        const { upstream } = route;
        const current = (upstream.protocol === 'https:' ? https : http).request({
          protocol: upstream.protocol,
          hostname: upstream.hostname.replace(/^\[|\]$/g, ''),
          port: upstream.port || undefined,
          method: req.method,
          path: RouteTable.targetPath(route, url.pathname) + url.search,
          headers: { ...headers, host: upstream.host },
          agent: this.agents[upstream.protocol],
        });
        upstreamReq = current;
        current.on('response', onResponse);
        current.on('upgrade', (_, socket) => { socket.destroy(); nonsense(); }); // we never asked to change protocol
        current.on('error', (error) => {
          if (settled || answered) return; // after an answer has begun, only the answer itself counts
          // A service may close an idle connection just as we use it again. That is nobody's fault, so try once more,
          // on another connection. Only for requests that change nothing: a payment must not be sent twice.
          if (current.reusedSocket && mayRepeat && attempt < 3) send(attempt + 1);
          else if (String(error.code).startsWith('HPE_')) nonsense();
          else unavailable();
        });
        if (hasBody) req.pipe(current);
        else current.end();
      };

      // The client went away: stop the work it no longer wants. 499 is the usual code for this.
      res.on('close', () => { if (!res.writableFinished) { done(499); upstreamReq?.destroy(); } });
      res.on('drain', () => timer.refresh());
      req.on('data', (chunk) => {
        received += chunk.length;
        timer.refresh();
        if (received > this.maxBodyBytes) giveUp(413, 'body_too_large', 'The request body is too large');
      });

      try {
        send(1);
      } catch {
        fail(400, 'bad_request', 'The request could not be passed on');
        done(400);
      }
    });
  }

  close() { Object.values(this.agents).forEach((a) => a.destroy()); }
}
