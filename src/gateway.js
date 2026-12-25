import { randomUUID } from 'node:crypto';
import http from 'node:http';
import { endToEndHeaders } from './proxy.js';

const BEARER_GATEWAY_KEY = /^Bearer (gw_\S+)$/i;

export function sendJson(res, status, body, headers = {}) {
  const text = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(text), ...headers });
  res.end(text);
}

function readApiKey(req) {
  if (req.headers['x-api-key']) return { key: req.headers['x-api-key'], from: 'x-api-key' };
  const match = BEARER_GATEWAY_KEY.exec(req.headers.authorization || '');
  return match ? { key: match[1], from: 'authorization' } : null;
}

function parseUrl(raw) {
  if (!raw.startsWith('/')) return null;
  try { // the fixed host keeps "//evil.example/x" a path. URL also resolves "/../" and "/%2e%2e/".
    return new URL(`http://gateway${raw}`);
  } catch {
    return null;
  }
}

function limitHeaders(tenant, d) {
  const headers = { 'x-ratelimit-limit': tenant.burst, 'x-ratelimit-remaining': Math.max(0, d.remaining) };
  if (tenant.dailyQuota > 0 && d.source === 'redis') {
    headers['x-quota-limit'] = tenant.dailyQuota;
    headers['x-quota-remaining'] = Math.max(0, tenant.dailyQuota - d.quotaUsed);
  }
  if (!d.allowed && d.retryAfterMs > 0) headers['retry-after'] = Math.ceil(d.retryAfterMs / 1000);
  return headers;
}

/** The public server. It keeps no tenant state of its own, so any instance can answer any request. */
export function createGateway({ config, tenants, limiter, localLimiter, routes, proxy, meter, metrics }) {
  async function decide(tenant) {
    try {
      const decision = await limiter.take(tenant);
      return decision;
    } catch {
      metrics.inc('gateway_limiter_errors_total');
      return config.rateLimitFailMode === 'local' ? localLimiter.take(tenant) : null;
    }
  }

  async function handle(req, res) {
    const started = performance.now();
    const requestId = randomUUID();
    res.setHeader('x-request-id', requestId);
    res.setHeader('x-gateway-instance', config.instanceId);

    const fail = (status, code, message, headers) => {
      if (!req.complete) res.setHeader('connection', 'close'); // do not read the rest of an unwanted body
      sendJson(res, status, { error: { code, message, requestId } }, headers);
    };
    const count = (status) => {
      metrics.inc('gateway_requests_total', { status });
      metrics.observe('gateway_request_ms', performance.now() - started);
    };
    const reject = (status, code, message, headers) => { fail(status, code, message, headers); count(status); };

    const url = parseUrl(req.url);
    if (!url) return reject(400, 'bad_path', 'The request path is not valid');

    const credentials = readApiKey(req);
    if (!credentials) return reject(401, 'missing_key', 'Send your API key in the x-api-key header');
    let tenant;
    try {
      tenant = await tenants.findByKey(credentials.key);
    } catch {
      return reject(503, 'auth_unavailable', 'Keys cannot be checked right now', { 'retry-after': 1 });
    }
    if (!tenant) return reject(401, 'invalid_key', 'This API key is not valid');

    const route = routes.match(url.pathname);
    if (!route) return reject(404, 'no_route', 'No service is registered for this path');
    if (Number(req.headers['content-length']) > config.maxBodyBytes) {
      return reject(413, 'body_too_large', 'The request body is too large');
    }

    const decision = await decide(tenant);
    if (!decision) return reject(503, 'limiter_unavailable', 'Rate limits cannot be checked right now', { 'retry-after': 1 });
    const headers = limitHeaders(tenant, decision);
    if (!decision.allowed) {
      metrics.inc('gateway_rejected_total', { reason: decision.reason });
      const message = decision.reason === 'quota' ? 'The daily quota is used up' : 'Too many requests, slow down';
      return reject(429, decision.reason === 'quota' ? 'quota_exceeded' : 'rate_limited', message, headers);
    }
    for (const [name, value] of Object.entries(headers)) res.setHeader(name, value);

    const forwarded = endToEndHeaders(req.headers);
    delete forwarded[credentials.from]; // the service never sees the caller's key
    delete forwarded.expect;
    const client = req.socket.remoteAddress || '';
    const earlier = config.trustProxy ? req.headers['x-forwarded-for'] : null;
    forwarded['x-forwarded-for'] = earlier ? `${earlier}, ${client}` : client;
    forwarded['x-request-id'] = requestId;
    forwarded['x-tenant-id'] = tenant.id; // replaces anything the caller sent under this name
    if (req.headers['transfer-encoding']) forwarded['transfer-encoding'] = 'chunked';

    const { status, bytesOut } = await proxy.forward({ req, res, route, url, headers: forwarded, fail });
    count(status);
    meter.record({ tenantId: tenant.id, route: route.prefix, status, bytesOut, latencyMs: performance.now() - started });
    return undefined;
  }

  return http.createServer((req, res) => {
    handle(req, res).catch((error) => {
      console.error(JSON.stringify({ level: 'error', msg: 'request failed', error: error.message }));
      if (res.headersSent) res.destroy();
      else sendJson(res, 500, { error: { code: 'internal', message: 'Something went wrong' } });
    });
  });
}
