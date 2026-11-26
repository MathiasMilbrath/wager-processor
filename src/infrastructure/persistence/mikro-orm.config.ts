import { MikroORM, type Options } from '@mikro-orm/postgresql';
import type { AppConfig } from '../config/config';
import { ENTITIES } from './orm/entities';

/**
 * MikroORM owns the connection pool, the transaction boundary (`em.transactional`, one connection per unit of work),
 * the entity mapping (EntitySchema, no decorators: see orm/entities.ts), the Money amount type and the identity map.
 * The schema itself is owned by the versioned SQL migrations (constraints and triggers are the core of the design),
 * so the ORM never generates or alters it. See ARCHITECTURE.md §4.2.
 */
export function ormOptions(databaseUrl: string, poolMax: number): Options {
  return {
    clientUrl: databaseUrl,
    entities: ENTITIES,
    pool: { min: 2, max: poolMax },
    allowGlobalContext: false,
    debug: false,
  };
}

export function createOrm(config: AppConfig): Promise<MikroORM> {
  return MikroORM.init(ormOptions(config.databaseUrl, config.dbPoolMax));
}
