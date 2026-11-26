import type { MikroORM } from '@mikro-orm/postgresql';
import type { Row, SqlDriver, SqlExecutor } from './sql';

/** `$1 ... $n` -> `?` (what Knex/MikroORM raw queries expect), repeating params for reused placeholders. */
export function toPositional(text: string, params: unknown[]): { text: string; params: unknown[] } {
  const out: unknown[] = [];
  const converted = text.replace(/\$(\d+)/g, (_m, n: string) => {
    out.push(params[Number(n) - 1]);
    return '?';
  });
  return { text: converted, params: out };
}

/**
 * Plain-SQL access over the ORM's own pool, for the jobs that are not domain persistence: the readiness ping and
 * closing the pool on shutdown. Domain reads and writes go through the MikroORM repositories
 * (orm/orm-repositories.ts, see ARCHITECTURE.md §4.2), never through this driver. Migrations run in a separate
 * process (migrate-cli.ts) over BunSqlDriver.
 */
export class MikroOrmSqlDriver implements SqlDriver {
  constructor(private readonly orm: MikroORM) {}

  private async exec<T extends Row>(em: MikroORM['em'], text: string, params: unknown[]): Promise<T[]> {
    const q = toPositional(text, params);
    const ctx = em.getTransactionContext();
    return (await em.getConnection().execute(q.text, q.params, 'all', ctx)) as T[];
  }

  query<T extends Row = Row>(text: string, params: unknown[] = []): Promise<T[]> {
    return this.exec<T>(this.orm.em.fork(), text, params);
  }

  transaction<T>(fn: (tx: SqlExecutor) => Promise<T>): Promise<T> {
    return this.orm.em.fork().transactional(async (em) => {
      const executor: SqlExecutor = { query: (text, params = []) => this.exec(em, text, params) };
      return fn(executor);
    });
  }

  async ping(): Promise<void> {
    await this.query('SELECT 1');
  }

  async close(): Promise<void> {
    await this.orm.close();
  }
}
