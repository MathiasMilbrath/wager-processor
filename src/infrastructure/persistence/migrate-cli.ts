import { join } from 'node:path';
import { loadConfig } from '../config/config';
import { BunSqlDriver } from './bun-sql-driver';
import { Migrator, loadMigrations } from './migrator';

const [command = 'up', arg] = process.argv.slice(2);
const driver = new BunSqlDriver(loadConfig().databaseUrl, 2);
const migrator = new Migrator(driver, loadMigrations(join(import.meta.dir, '..', '..', '..', 'migrations')));

try {
  if (command === 'up') console.log('applied:', await migrator.up());
  else if (command === 'down') console.log('reverted:', await migrator.down(arg ? Number(arg) : 1));
  else if (command === 'status') console.log('applied:', await migrator.applied());
  else throw new Error(`unknown command "${command}" (use up | down [steps] | status)`);
} finally {
  await driver.close();
}
