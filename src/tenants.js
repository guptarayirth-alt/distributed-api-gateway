import { createHash, randomBytes } from 'node:crypto';

const KEY_FORMAT = /^gw_[A-Za-z0-9_-]{43}$/;
const REVOKED = 'revoked';
const cacheKey = (hash) => `gw:key:${hash}`;

// Keys are 256 random bits, so a fast hash is enough. Slow password hashes protect guessable secrets.
export const hashKey = (key) => createHash('sha256').update(key).digest('hex');
export const generateKey = () => `gw_${randomBytes(32).toString('base64url')}`;

export function toTenant(row) {
  return {
    id: row.id, name: row.name, ratePerSec: Number(row.rate_per_sec), burst: Number(row.burst),
    dailyQuota: Number(row.daily_quota), active: row.active,
  };
}

/** Finds the tenant for an API key: Redis first, then PostgreSQL. */
export class TenantStore {
  constructor({ redis, pool, ttlSec, metrics }) {
    Object.assign(this, { redis, pool, ttlSec, metrics });
  }

  /** Returns the tenant, or null if the key is unknown, revoked or switched off. */
  async findByKey(key) {
    if (!KEY_FORMAT.test(key)) return null; // never sends junk to Redis or PostgreSQL
    const hash = hashKey(key);

    try {
      const cached = await this.redis.get(cacheKey(hash));
      if (cached) {
        this.metrics?.inc('gateway_key_cache_total', { result: 'hit' });
        return cached === REVOKED ? null : JSON.parse(cached);
      }
      this.metrics?.inc('gateway_key_cache_total', { result: 'miss' });
    } catch {
      this.metrics?.inc('gateway_key_cache_total', { result: 'error' }); // Redis is down: ask PostgreSQL
    }

    const { rows } = await this.pool.query(
      `SELECT t.* FROM api_keys k JOIN tenants t ON t.id = k.tenant_id
       WHERE k.key_hash = $1 AND k.revoked_at IS NULL AND t.active`, [hash],
    );
    if (!rows[0]) return null;
    const tenant = toTenant(rows[0]);
    // NX: if the key was revoked while we were reading PostgreSQL, the "revoked" mark stays.
    this.redis.set(cacheKey(hash), JSON.stringify(tenant), 'EX', this.ttlSec, 'NX').catch(() => {});
    return tenant;
  }

  /** Call after the change is committed in PostgreSQL. */
  async markRevoked(hashes) {
    await Promise.all(hashes.map((h) => this.redis.set(cacheKey(h), REVOKED, 'EX', this.ttlSec * 2)));
  }

  /**
   * Makes a changed limit take effect now instead of when the cache expires. Writing the new value is safer than
   * deleting the old one: a lookup that read the old limit a moment ago would put it back after a delete.
   */
  async update(hashes, tenant) {
    await Promise.all(hashes.map((h) => this.redis.set(cacheKey(h), JSON.stringify(tenant), 'EX', this.ttlSec)));
  }
}
