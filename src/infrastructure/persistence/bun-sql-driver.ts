import type { Row, SqlDriver, SqlExecutor } from './sql';

/**
 * SqlDriver over Bun's built-in PostgreSQL client. Used by the migration CLI and, in the test harness, as an
 * independent observer of what the application wrote (assertions read the database through a different pool).
 */
export class BunSqlDriver implements SqlDriver {
  private readonly sql: InstanceType<typeof Bun.SQL>;

  constructor(url: string, max = 10) {
    this.sql = new Bun.SQL(url, { max, idleTimeout: 30, connectionTimeout: 10 });
  }

  async query<T extends Row = Row>(text: string, params: unknown[] = []): Promise<T[]> {
    const rows = await this.sql.unsafe(text, params as never[]);
    return Array.from(rows as unknown as T[]);
  }

  async transaction<T>(fn: (tx: SqlExecutor) => Promise<T>): Promise<T> {
    return (await this.sql.begin(async (tx) => {
      const executor: SqlExecutor = {
        query: async <R extends Row = Row>(text: string, params: unknown[] = []) =>
          Array.from((await tx.unsafe(text, params as never[])) as unknown as R[]),
      };
      return fn(executor);
    })) as T;
  }

  async ping(): Promise<void> {
    await this.query('SELECT 1');
  }

  async close(): Promise<void> {
    await this.sql.close();
  }
}
