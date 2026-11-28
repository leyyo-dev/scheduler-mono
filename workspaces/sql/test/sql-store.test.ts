import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { type SqlBase, sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { defineUnit, Fqn } from '@leyyo/core';
import { BaseScheduler, Scheduler, scheduler, type RunRecord } from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing/suite';
import { sqlSchedulerStore } from '@leyyo/scheduler-sql';
import { testMatch, testTool } from '@leyyo/core/testing';

afterEach(async () => {
  schedulerTesting.reset();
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
const env = testTool.envOf('SQL_POSTGRES');
const postgresHost = env['host'];
const postgres = async (host: string): Promise<SqlPostgres> => {
  count++;
  const db = SqlPostgres.create(`scheduler-pg-${String(count)}`)
    .configure({
      host,
      port: Number(env['port'] ?? 35432),
      database: env['database'] ?? 'leyyo_test',
      user: env['user'] ?? '',
      password: env['password'],
    })
    .attach();
  await db.connect();
  return db;
};
if (postgresHost !== undefined) {
  schedulerStoreSuite(3, async () => {
    const db = await postgres(postgresHost);
    await db.execute('DROP TABLE IF EXISTS scheduler_runs');
    await db.execute('DROP TABLE IF EXISTS scheduler_controls');
    const store = sqlSchedulerStore(db, { shouldCreateTables: true });
    await store.open();
    return store;
  });
}

describe('opening', () => {
  test('[scheduler-t204] the connection is found by name', async () => {
    await sqlite();
    const store = sqlSchedulerStore('scheduler-' + String(count), { shouldCreateTables: true });
    await store.open();
    assert.equal(store.name, `sql:scheduler-${String(count)}`);
  });

  test('[scheduler-t205] missing tables stop the start unless they may be created', async () => {
    const store = sqlSchedulerStore(await sqlite());
    await assert.rejects(
      store.open(),
      testMatch.error({ code: 'leyyo.scheduler.sql.missing-tables' }),
    );
  });

  test('[scheduler-t206] an unknown connection name is a developer error', async () => {
    await assert.rejects(
      sqlSchedulerStore('nope').open(),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  test('[scheduler-t207] a store used before open is a developer error', async () => {
    await assert.rejects(
      sqlSchedulerStore('nope').findRun('x'),
      testMatch.error({ code: 'leyyo.scheduler.sql.not-open' }),
    );
  });
});

/** The tables as the first version made them, without the columns of the remote control. */
const oldTables = async (db: SqlBase): Promise<void> => {
  await db.execute(
    'CREATE TABLE scheduler_runs (run_id TEXT PRIMARY KEY, job TEXT NOT NULL, ' +
      'trigger_kind TEXT NOT NULL, scheduled_at TEXT NOT NULL, started_at TEXT NOT NULL, ' +
      'finished_at TEXT, duration_ms BIGINT, pod TEXT NOT NULL, status TEXT NOT NULL, ' +
      'skip_reason TEXT, result TEXT, progress TEXT, error_count INTEGER NOT NULL, error TEXT, ' +
      'heartbeat_at TEXT, correlation_id TEXT NOT NULL, is_dry_run INTEGER NOT NULL, ' +
      'payload TEXT, pattern TEXT, timezone TEXT NOT NULL)',
  );
  await db.execute(
    'CREATE TABLE scheduler_controls (job TEXT PRIMARY KEY, pause TEXT, updated_at TEXT NOT NULL)',
  );
};

describe('tables of an earlier version', () => {
  test('[scheduler-t208] the missing columns are added when tables may be created', async () => {
    const db = await sqlite();
    await oldTables(db);
    const store = sqlSchedulerStore(db, { shouldCreateTables: true });
    await store.open();
    const at = new Date('2026-11-08T01:00:00.000Z');
    await store.setControl('Job', {
      disabled: { at },
      changes: [{ id: 'c-1', action: 'activate', at }],
    });
    testMatch.same(await store.findControl('Job'), {
      disabled: { at },
      changes: [{ id: 'c-1', action: 'activate', at }],
    });
    // A second open finds the columns there.
    await sqlSchedulerStore(db, { shouldCreateTables: true }).open();
  });

  test('[scheduler-t209] without shouldCreateTables, a table that lacks a column stops the start', async () => {
    const db = await sqlite();
    await oldTables(db);
    await assert.rejects(
      sqlSchedulerStore(db).open(),
      testMatch.error({ code: 'leyyo.scheduler.sql.missing-tables' }),
    );
  });
});

describe('a function in place of the connection', () => {
  test('[scheduler-t210] is resolved at every use, so a connection attached after the start serves', async () => {
    let tenant = 'tenant-a';
    const store = sqlSchedulerStore(() => tenant, { shouldCreateTables: true });
    // Nothing is resolved at start: the connections do not exist yet.
    await store.open();
    assert.equal(store.name, 'sql:(function)');
    for (const name of ['tenant-a', 'tenant-b']) {
      await SqlSqlite.create(name).configure({ file: ':memory:' }).attach().connect();
    }
    await store.setControl('Job', { disabled: { at: new Date('2026-11-13T00:00:00.000Z') } });
    assert.notEqual(await store.findControl('Job'), undefined);
    tenant = 'tenant-b';
    // Each connection is checked (here: its tables made) the first time it is given.
    assert.equal(await store.findControl('Job'), undefined);
  });

  test('[scheduler-t211] a name it gives that is not attached fails at that use', async () => {
    const store = sqlSchedulerStore(() => 'nope');
    await store.open();
    await assert.rejects(
      store.findRun('x'),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });
});

describe('claiming a run', () => {
  test('[scheduler-t212] a lock that cannot be taken leaves no running row behind', async () => {
    const db = await sqlite();
    const store = sqlSchedulerStore(db, { shouldCreateTables: true });
    await store.open();
    // The lock statement fails: its table is gone.
    await db.execute('DROP TABLE scheduler_controls');
    const now = new Date();
    await assert.rejects(
      store.claim(
        {
          job: 'LockedJob',
          runId: 'run-1',
          trigger: 'manual',
          scheduledAt: now,
          startedAt: now,
          heartbeatAt: now,
          pod: 'pod-a',
          status: 'running',
          errorCount: 0,
          correlationId: 'run-1',
          isDryRun: false,
          timezone: 'UTC',
        },
        { canOverlap: false, staleBefore: new Date(now.getTime() - 60_000), staleMs: 60_000 },
      ),
    );
    assert.equal(await store.findRun('run-1'), undefined);
  });

  test('[scheduler-t213] heartbeats hold the lease for the whole run; once taken over, a late heartbeat never takes it back', async () => {
    const db = await sqlite();
    const store = sqlSchedulerStore(db, { shouldCreateTables: true });
    await store.open();
    const runOf = (runId: string): RunRecord => {
      const now = new Date();
      return {
        job: 'LeasedJob',
        runId,
        trigger: 'manual',
        scheduledAt: now,
        startedAt: now,
        heartbeatAt: now,
        pod: 'pod-a',
        status: 'running',
        errorCount: 0,
        correlationId: runId,
        isDryRun: false,
        timezone: 'UTC',
      };
    };
    const options = { canOverlap: false, staleBefore: new Date(0), staleMs: 400 };
    const first = runOf('run-1');
    assert.equal(await store.claim(first, options), 'claimed');
    // Four beats over twice the stale time: the run keeps its lease.
    for (let beat = 0; beat < 4; beat++) {
      await testTool.settle(150);
      await store.update({ ...first, heartbeatAt: new Date() });
    }
    assert.equal(await store.claim(runOf('run-2'), options), 'overlap');
    // The beats stop: past the stale time another run takes the job over.
    await testTool.settle(500);
    assert.equal(await store.claim(runOf('run-3'), options), 'claimed');
    // A late beat of the first run refreshes nothing: the lease stays with the new run.
    await store.update({ ...first, heartbeatAt: new Date() });
    const { rows } = await db.execute<{ run_id: string }>(
      "SELECT run_id FROM scheduler_controls WHERE job = 'running:LeasedJob'",
    );
    testMatch.same(
      rows.map((r) => r.run_id),
      ['run-3'],
    );
  });
});

describe('two replicas that open at once', () => {
  /** Two connections to one SQLite file, as two pods share one database. */
  const sqliteFile = async (): Promise<[SqlSqlite, SqlSqlite, () => void]> => {
    const folder = mkdtempSync(join(tmpdir(), 'scheduler-sql-'));
    const file = join(folder, 'scheduler.db');
    const connections: SqlSqlite[] = [];
    for (const side of ['a', 'b']) {
      count++;
      const db = SqlSqlite.create(`scheduler-${side}-${String(count)}`)
        .configure({ file })
        .attach();
      await db.connect();
      connections.push(db);
    }
    const [a, b] = connections as [SqlSqlite, SqlSqlite];
    return [
      a,
      b,
      () => {
        rmSync(folder, { recursive: true, force: true });
      },
    ];
  };

  const openBoth = async (a: SqlBase, b: SqlBase): Promise<void> => {
    await Promise.all([
      sqlSchedulerStore(a, { shouldCreateTables: true }).open(),
      sqlSchedulerStore(b, { shouldCreateTables: true }).open(),
    ]);
  };

  test('[scheduler-t225] on SQLite both create the tables quietly', async () => {
    const [a, b, remove] = await sqliteFile();
    try {
      await openBoth(a, b);
      const store = sqlSchedulerStore(b);
      await store.open();
      assert.equal(await store.findRun('x'), undefined);
    } finally {
      remove();
    }
  });

  test('[scheduler-t226] on SQLite both add the missing columns of older tables quietly', async () => {
    const [a, b, remove] = await sqliteFile();
    try {
      await oldTables(a);
      await openBoth(a, b);
      // Without shouldCreateTables the store checks every column: all of them are there.
      await assert.doesNotReject(sqlSchedulerStore(a).open());
    } finally {
      remove();
    }
  });

  test.skipIf(postgresHost === undefined)(
    '[scheduler-t227] on PostgreSQL both create the tables and add the columns quietly',
    async () => {
      const host = postgresHost ?? '';
      const a = await postgres(host);
      const b = await postgres(host);
      // A race does not happen every time: several rounds, from no tables and from older ones.
      for (let round = 0; round < 6; round++) {
        await a.execute('DROP TABLE IF EXISTS scheduler_runs');
        await a.execute('DROP TABLE IF EXISTS scheduler_controls');
        if (round % 2 === 1) {
          await oldTables(a);
        }
        await openBoth(a, b);
      }
      await assert.doesNotReject(sqlSchedulerStore(a).open());
    },
  );
});

describe('a lazy job on the SQL store', () => {
  let units = 0;
  /** A unit whose entry defines a lazy job when imported; `loads` counts the imports. */
  const lazyUnit = (): { readonly fqn: string; loads: number } => {
    units++;
    const fqn = `test.sql.Report${String(units)}Scheduler`;
    const unit = { fqn, loads: 0 };
    defineUnit(`test.sql.Report${String(units)}Unit`, {
      entries: {
        [fqn]: () => {
          unit.loads++;
          @Fqn(fqn)
          @Scheduler()
          class ReportScheduler extends BaseScheduler<{ ok: boolean }> {
            override run(): Promise<{ ok: boolean }> {
              return Promise.resolve({ ok: true });
            }
          }
          return Promise.resolve(ReportScheduler);
        },
      },
    });
    return unit;
  };

  const databases: [string, () => Promise<SqlBase>][] = [['SQLite', sqlite]];
  if (postgresHost !== undefined) {
    databases.push([
      'PostgreSQL',
      async () => {
        const db = await postgres(postgresHost);
        await db.execute('DROP TABLE IF EXISTS scheduler_runs');
        await db.execute('DROP TABLE IF EXISTS scheduler_controls');
        return db;
      },
    ]);
  }

  for (const [name, connect] of databases) {
    test(`[scheduler-t245] on ${name}: a time due twice runs once, and only its claim imports the job`, async () => {
      const lazy = lazyUnit();
      const store = sqlSchedulerStore(await connect(), { shouldCreateTables: true });
      const fake = ManualSchedulerProvider.create().scheduler({ store }).attach();
      scheduler.lazy(lazy.fqn, { pattern: '0 3 * * *' });
      scheduler.mount({ jobs: [] });
      await scheduler.start();
      assert.equal(lazy.loads, 0);
      await scheduler.pause(lazy.fqn, { reason: 'month end' });
      assert.equal((await scheduler.state(lazy.fqn)).isPaused, true);
      await scheduler.resume(lazy.fqn);
      assert.equal(lazy.loads, 0);

      // The same time twice, as two pods would see it: one claim, one import.
      const at = new Date('2026-11-07T03:00:00Z');
      fake.tick(lazy.fqn, at);
      fake.tick(lazy.fqn, at);
      await testTool.settle(150);
      assert.equal(lazy.loads, 1);
      const { items } = await scheduler.history(lazy.fqn);
      testMatch.same(
        items.map((r) => r.status),
        ['success'],
      );
      await scheduler.drain();
    });
  }
});
