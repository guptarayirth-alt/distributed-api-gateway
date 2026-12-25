/** Keeps the route table in memory and refreshes it, so routing needs no database call per request. */
export class RouteTable {
  constructor({ pool, refreshMs }) {
    this.pool = pool;
    this.refreshMs = refreshMs;
    this.routes = [];
  }

  async load() {
    const { rows } = await this.pool.query('SELECT prefix, upstream, strip_prefix, timeout_ms FROM routes');
    this.routes = rows
      .map((r) => ({ prefix: r.prefix, upstream: new URL(r.upstream), stripPrefix: r.strip_prefix, timeoutMs: r.timeout_ms }))
      .sort((a, b) => b.prefix.length - a.prefix.length); // longest prefix wins
  }

  start() {
    this.timer = setInterval(() => {
      this.load().catch((error) => console.error(JSON.stringify({ level: 'error', msg: 'route refresh', error: error.message })));
    }, this.refreshMs);
    this.timer.unref();
  }

  stop() { clearInterval(this.timer); }

  /** "/orders" matches "/orders" and "/orders/7", but not "/orders-old". */
  match(path) {
    return this.routes.find(({ prefix }) => prefix === '/' || path === prefix || path.startsWith(`${prefix}/`)) || null;
  }

  static targetPath(route, path) {
    const rest = route.stripPrefix && route.prefix !== '/' ? path.slice(route.prefix.length) : path;
    const base = route.upstream.pathname.replace(/\/$/, '');
    return `${base}${rest.startsWith('/') ? rest : `/${rest}`}`;
  }
}
