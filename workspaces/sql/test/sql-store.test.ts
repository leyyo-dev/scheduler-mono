import { afterEach, describe, expect, it } from 'vitest';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing';
import { sqlSchedulerStore } from '@leyyo/scheduler-sql';

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.close();
  }
  sqls.$testReset();
});

let count = 0;
const sqlite = async (): Promise<SqlSqlite> => {
  count++;
  const db = SqlSqlite.create(`scheduler-${String(count)}`)
    .configure({ file: ':memory:' })
    .attach();
  await db.connect();
  return db;
};

// SQLite runs in memory, so the shared suite always runs.
schedulerStoreSuite(2, async () => {
  const store = sqlSchedulerStore(await sqlite(), { shouldCreateTables: true });
  await store.open();
  return store;
});

// PostgreSQL runs when SQL_POSTGRES_HOST is set, with the other SQL_POSTGRES_* keys of the
// driver (dsr.7.1); its tables are dropped before each run.
const env = process.env;
const postgresHost = env['SQL_POSTGRES_HOST'];
if (postgresHost !== undefined) {
  schedulerStoreSuite(3, async () => {
    count++;
    const db = SqlPostgres.create(`scheduler-pg-${String(count)}`)
      .configure({
        host: postgresHost,
        port: Number(env['SQL_POSTGRES_PORT'] ?? 5432),
        database: env['SQL_POSTGRES_DATABASE'] ?? 'leyyo_test',
        user: env['SQL_POSTGRES_USER'] ?? '',
        password: env['SQL_POSTGRES_PASSWORD'],
      })
      .attach();
    await db.connect();
    await db.execute('DROP TABLE IF EXISTS scheduler_runs');
    await db.execute('DROP TABLE IF EXISTS scheduler_controls');
    const store = sqlSchedulerStore(db, { shouldCreateTables: true });
    await store.open();
    return store;
  });
}

describe('[2.2] opening', () => {
  it('[2.2.1] the connection is found by name', async () => {
    await sqlite();
    const store = sqlSchedulerStore('scheduler-' + String(count), { shouldCreateTables: true });
    await store.open();
    expect(store.name).toBe(`sql:scheduler-${String(count)}`);
  });

  it('[2.2.2] missing tables stop the start unless they may be created', async () => {
    const store = sqlSchedulerStore(await sqlite());
    await expect(store.open()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.sql.missing-tables' }),
    );
  });

  it('[2.2.3] an unknown connection name is a developer error', async () => {
    await expect(sqlSchedulerStore('nope').open()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  it('[2.2.4] a store used before open is a developer error', async () => {
    await expect(sqlSchedulerStore('nope').findRun('x')).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.sql.not-open' }),
    );
  });
});
