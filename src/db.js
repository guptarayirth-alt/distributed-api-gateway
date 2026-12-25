import { readFile, readdir } from 'node:fs/promises';
import pg from 'pg';

export function createPool(databaseUrl, options = {}) {
  const pool = new pg.Pool({
    connectionString: databaseUrl, max: 10, connectionTimeoutMillis: 2000, ...options,
  });
  pool.on('error', (error) => console.error(JSON.stringify({ level: 'error', msg: 'postgres idle client', error: error.message })));
  return pool;
}

export async function inTransaction(pool, work) {
  const client = await pool.connect();
  let broken;
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch((e) => { broken = e; });
    throw error;
  } finally {
    client.release(broken);
  }
}

/** Runs each .sql file once, in name order. Safe if several containers start together. */
export async function migrate(pool) {
  const folder = new URL('../migrations/', import.meta.url);
  const files = (await readdir(folder)).filter((f) => f.endsWith('.sql')).sort();
  return inTransaction(pool, async (client) => {
    await client.query('SELECT pg_advisory_xact_lock(727401)');
    await client.query('CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())');
    const { rows } = await client.query('SELECT name FROM schema_migrations');
    const done = new Set(rows.map((r) => r.name));
    const applied = [];
    for (const file of files.filter((f) => !done.has(f))) {
      await client.query(await readFile(new URL(file, folder), 'utf8'));
      await client.query('INSERT INTO schema_migrations(name) VALUES ($1)', [file]);
      applied.push(file);
    }
    return applied;
  });
}
