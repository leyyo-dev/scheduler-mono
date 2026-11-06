import { afterEach, describe, expect, it } from 'vitest';
import { sqls } from '@leyyo/sql';
import { PostgresDatabase } from '@leyyo/sql-postgres';
import { SqliteDatabase } from '@leyyo/sql-sqlite';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing';
import { sqlSchedulerStore } from '@leyyo/scheduler-sql';

afterEach(async () => {
  for (const db of sqls.list()) {
    await db.close();
  }
  sqls.$testReset();
});

let count = 0;
const sqlite = async (): Promise<SqliteDatabase> => {
  count++;
  const db = SqliteDatabase.create(`scheduler-${String(count)}`)
    .sql({ file: ':memory:' })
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

// PostgreSQL runs when POSTGRES_URL is set, in a schema of its own run.
const postgresUrl = process.env['POSTGRES_URL'];
if (postgresUrl !== undefined) {
  const url = new URL(postgresUrl);
  schedulerStoreSuite(3, async () => {
    count++;
    const db = PostgresDatabase.create(`scheduler-pg-${String(count)}`)
      .sql({
        host: url.hostname,
        port: Number(url.port || 5432),
        database: url.pathname.slice(1),
        user: decodeURIComponent(url.username),
        password: decodeURIComponent(url.password),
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
