import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { DocumentCouchbase } from '@leyyo/document-couchbase';
import { DocumentMongodb } from '@leyyo/document-mongodb';
import { recordStores, type RecordStore } from '@leyyo/record';
import { CouchbaseRecordStore } from '@leyyo/record-couchbase';
import { MongoRecordStore } from '@leyyo/record-mongodb';
import { MssqlRecordStore } from '@leyyo/record-mssql';
import { MysqlRecordStore } from '@leyyo/record-mysql';
import { OracleRecordStore } from '@leyyo/record-oracle';
import { PostgresRecordStore } from '@leyyo/record-postgres';
import type { SqlServerOptions } from '@leyyo/sql';
import { SqlMssql } from '@leyyo/sql-mssql';
import { SqlMysql } from '@leyyo/sql-mysql';
import { SqlOracle } from '@leyyo/sql-oracle';
import { SqlPostgres } from '@leyyo/sql-postgres';
import type { RunRecord } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler-testing';
import type { RecordsSchedulerStore } from '@leyyo/scheduler-records';
import { recordsStoreOf } from './records-store.ts';
import { schemaRaceTest, sharedStoreScenarios } from './scenarios.ts';
import { vitestKit } from '@leyyo/test/vitest';

// The records store on real servers, each when its keys are set (the keys of the drivers'
// configs); skipped otherwise. Each run makes a place of its own (a schema, a database, a scope)
// and removes it at the end; each test starts on emptied collections.
const SERVER_MS = 240_000;

/** The databases with transactions a record store joins. */
const SQL_SERVERS = ['postgres', 'mysql', 'mssql', 'oracle'];

/** The record store of a run and how to remove its place. */
interface ServerTarget {
  readonly store: RecordStore;
  /** The SQL database under the store; none on a document database. */
  readonly database?: { transaction(work: () => Promise<void>): Promise<void> };
  readonly dispose: () => Promise<void>;
}

const sql = (prefix: string): SqlServerOptions => {
  const env = testTool.envOf(prefix);
  return {
    host: env['host'] ?? '',
    port: env['port'] === undefined ? undefined : Number(env['port']),
    database: env['database'] ?? '',
    user: env['user'] ?? '',
    password: env['password'],
  };
};

/** Removes every record of the two collections, so a test starts on an empty store. */
async function empty(store: RecordsSchedulerStore): Promise<void> {
  for (const records of [store.runs, store.controls]) {
    for (const found of await records.collection.find({ isConsistent: true })) {
      await records.collection.remove(found.key);
    }
  }
}

/** The shared suite on the record store `create` makes, under `name`. */
function serverSuite(name: string, create: (place: string) => Promise<ServerTarget>): void {
  let target: ServerTarget | undefined;
  let schemaRace: PromiseSettledResult<void>[] = [];

  beforeAll(async () => {
    if (!config.isLoaded) {
      config.load({ sources: [testTool.source({})] });
    }
    target = await create(`scheduler_${String(process.pid)}_${String(Date.now() % 1_000_000)}`);
    // Two pods that open at once on a new place, both creating the collections and indexes.
    const name = target.store.name;
    schemaRace = await Promise.allSettled(
      [1, 2].map((): Promise<void> =>
        recordsStoreOf({ store: name, shouldCreateCollections: true }).open(),
      ),
    );
  }, SERVER_MS);

  afterAll(async () => {
    try {
      await target?.dispose();
    } finally {
      await target?.store.close();
      recordStores.$testReset();
    }
  }, SERVER_MS);

  const opened = async (): Promise<RecordsSchedulerStore> => {
    const store = recordsStoreOf({ store: target?.store.name ?? '' });
    await store.open();
    await empty(store);
    return store;
  };
  schemaRaceTest(name, () => Promise.resolve(schemaRace));

  describe(`records on ${name}`, () => {
    schedulerStoreSuite(3, opened);
    sharedStoreScenarios(name, opened);
  });

  test.runIf(SQL_SERVERS.includes(name))(
    `[scheduler-t397] records on ${name}: a rollback of the caller's transaction keeps the run and the control written in it`,
    async () => {
      const database = target?.database;
      assert.ok(database !== undefined);
      const store = await opened();
      const run: RunRecord = {
        runId: 'kept',
        job: 'test.RecordsJob',
        trigger: 'manual',
        scheduledAt: new Date('2026-11-07T03:00:00.000Z'),
        startedAt: new Date('2026-11-07T03:00:00.120Z'),
        pod: 'pod-a',
        status: 'running',
        errorCount: 0,
        correlationId: 'kept',
        isDryRun: false,
        timezone: 'UTC',
      };
      const options = { canOverlap: true, staleBefore: new Date(0), staleMs: 30_000 };
      const undone = new Error('the caller rolls back');
      const rejection = await testTool.rejectionOf(
        database.transaction(async () => {
          assert.equal(await store.claim(run, options), 'claimed');
          await store.setControl(run.job, { stopped: { reason: 'kept', at: new Date() } });
          throw undone;
        }),
      );
      assert.equal(rejection, undone);
      assert.equal((await store.findRun('kept'))?.status, 'running');
      assert.equal((await store.findControl(run.job))?.stopped?.reason, 'kept');
    },
  );
}

describe.skipIf(testTool.envOf('SQL_POSTGRES')['host'] === undefined)(
  'postgres',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'PostgreSQL 16 (postgres:16-alpine)',
      kind: 'container',
    });
    serverSuite('postgres', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlPostgres.create(`${prefix}-db`).configure(sql('SQL_POSTGRES')).attach();
      await database.connect();
      await database.execute(`CREATE SCHEMA ${place}`);
      const store = PostgresRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        database,
        dispose: async () => {
          await database.execute(`DROP SCHEMA IF EXISTS ${place} CASCADE`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);

describe.skipIf(testTool.envOf('SQL_MYSQL')['host'] === undefined)(
  'mysql',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'MySQL 8.4 (mysql:8.4)',
      kind: 'container',
    });
    serverSuite('mysql', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlMysql.create(`${prefix}-db`).configure(sql('SQL_MYSQL')).attach();
      await database.connect();
      await database.execute(`CREATE SCHEMA ${place}`);
      const store = MysqlRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        database,
        dispose: async () => {
          await database.execute(`DROP DATABASE IF EXISTS ${place}`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);

describe.skipIf(testTool.envOf('SQL_MSSQL')['host'] === undefined)(
  'mssql',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'SQL Server 2025 (mcr.microsoft.com/mssql/server:2025-latest)',
      kind: 'container',
    });
    serverSuite('mssql', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlMssql.create(`${prefix}-db`)
        .configure(sql('SQL_MSSQL'))
        .native({ options: { trustServerCertificate: true } })
        .attach();
      await database.connect();
      await database.execute(`CREATE SCHEMA ${place}`);
      const store = MssqlRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        database,
        dispose: async () => {
          const { rows } = await database.execute<{ name: string }>(
            `SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('${place}')`,
          );
          for (const row of rows) {
            await database.execute(`DROP TABLE [${place}].[${row.name}]`);
          }
          await database.execute(`DROP SCHEMA [${place}]`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);

// SQL_ORACLE_USER may create and drop users (system): each run is a user of its own.
describe.skipIf(testTool.envOf('SQL_ORACLE')['host'] === undefined)(
  'oracle',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'Oracle Database 23ai Free (gvenzl/oracle-free:23-slim)',
      kind: 'container',
    });
    serverSuite('oracle', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const database = SqlOracle.create(`${prefix}-db`).configure(sql('SQL_ORACLE')).attach();
      await database.connect();
      await database.execute(`CREATE USER "${place}" NO AUTHENTICATION`);
      await database.execute(`ALTER USER "${place}" QUOTA UNLIMITED ON USERS`);
      const store = OracleRecordStore.create(prefix).database(database).schema(place).attach();
      await store.connect();
      return {
        store,
        database,
        dispose: async () => {
          await database.execute(`DROP USER "${place}" CASCADE`);
          await database.close();
        },
      };
    });
  },
  SERVER_MS,
);

const mongo = testTool.envOf('DOCUMENT_MONGODB');
describe.skipIf(mongo['url'] === undefined)(
  'mongodb',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'MongoDB 8 (mongo:8)',
      kind: 'container',
    });
    serverSuite('mongodb', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const document = DocumentMongodb.create(`${prefix}-doc`)
        .configure({
          url: mongo['url'] ?? '',
          database: `${mongo['database'] ?? 'leyyo_test'}_${place}`,
        })
        .attach();
      await document.connect();
      const store = MongoRecordStore.create(prefix).store(document).attach();
      await store.connect();
      return {
        store,
        dispose: async () => {
          await document.connected.db.dropDatabase();
          await document.close();
        },
      };
    });
  },
  SERVER_MS,
);

const couchbase = testTool.envOf('DOCUMENT_COUCHBASE');
describe.skipIf(couchbase['url'] === undefined)(
  'couchbase',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/scheduler-records',
      target: 'Couchbase Server 8.0.3 (couchbase/server:8.0.3)',
      kind: 'container',
    });
    serverSuite('couchbase', async (place) => {
      const prefix = place.replaceAll('_', '-');
      const document = DocumentCouchbase.create(`${prefix}-doc`)
        .configure({
          url: couchbase['url'] ?? '',
          username: couchbase['username'] ?? '',
          password: couchbase['password'] ?? '',
          bucket: couchbase['bucket'] ?? 'leyyo_test',
          scope: place,
        })
        .attach();
      await document.connect();
      const manager = document.connected.bucket.collections();
      await manager.createScope(place);
      const store = CouchbaseRecordStore.create(prefix).store(document).attach();
      await store.connect();
      return {
        store,
        dispose: async () => {
          await manager.dropScope(place);
          await document.close();
        },
      };
    });
  },
  SERVER_MS,
);
