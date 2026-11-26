import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { SqlDriver } from './sql';

const LOCK_KEY = 727_001; // advisory lock shared by every instance that migrates

export interface MigrationFile {
  version: string; // "0001"
  name: string;
  up: string;
  down: string;
}

export function loadMigrations(dir: string): MigrationFile[] {
  const files = readdirSync(dir);
  const versions = new Map<string, string>();
  for (const f of files) {
    const m = /^(\d{4})_(.+)\.up\.sql$/.exec(f);
    if (m) versions.set(m[1]!, m[2]!);
  }
  return [...versions.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([version, name]) => ({
      version,
      name,
      up: readFileSync(join(dir, `${version}_${name}.up.sql`), 'utf8'),
      down: readFileSync(join(dir, `${version}_${name}.down.sql`), 'utf8'),
    }));
}

const ENSURE_TABLE = `CREATE TABLE IF NOT EXISTS schema_migrations (
  version text PRIMARY KEY, name text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`;

export class Migrator {
  constructor(private readonly driver: SqlDriver, private readonly migrations: MigrationFile[]) {}

  async applied(): Promise<string[]> {
    return this.driver.transaction(async (tx) => {
      await tx.query('SELECT pg_advisory_xact_lock($1)', [LOCK_KEY]);
      await tx.query(ENSURE_TABLE);
      return (await tx.query('SELECT version FROM schema_migrations ORDER BY version')).map((r) => String(r.version));
    });
  }

  /** Applies every pending migration, each in its own transaction, serialized across instances by an advisory lock. */
  async up(): Promise<string[]> {
    const done: string[] = [];
    for (const m of this.migrations) {
      const ran = await this.driver.transaction(async (tx) => {
        await tx.query('SELECT pg_advisory_xact_lock($1)', [LOCK_KEY]);
        await tx.query(ENSURE_TABLE);
        const exists = await tx.query('SELECT 1 AS x FROM schema_migrations WHERE version = $1', [m.version]);
        if (exists.length > 0) return false;
        await tx.query(m.up);
        await tx.query('INSERT INTO schema_migrations (version, name) VALUES ($1, $2)', [m.version, m.name]);
        return true;
      });
      if (ran) done.push(m.version);
    }
    return done;
  }

  /** Reverts the last `steps` applied migrations (newest first). */
  async down(steps = 1): Promise<string[]> {
    const reverted: string[] = [];
    for (let i = 0; i < steps; i++) {
      const version = await this.driver.transaction(async (tx) => {
        await tx.query('SELECT pg_advisory_xact_lock($1)', [LOCK_KEY]);
        await tx.query(ENSURE_TABLE);
        const rows = await tx.query('SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1');
        const last = rows[0] ? String(rows[0].version) : undefined;
        if (!last) return undefined;
        const m = this.migrations.find((x) => x.version === last);
        if (!m) throw new Error(`migration ${last} is applied but its files are missing`);
        await tx.query(m.down);
        await tx.query('DELETE FROM schema_migrations WHERE version = $1', [last]);
        return last;
      });
      if (!version) break;
      reverted.push(version);
    }
    return reverted;
  }
}
