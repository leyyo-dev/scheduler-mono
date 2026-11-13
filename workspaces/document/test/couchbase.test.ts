import { afterAll, beforeAll, describe } from 'vitest';
import { DocumentCouchbase } from '@leyyo/document-couchbase';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing';
import { documentSchedulerStore } from '@leyyo/scheduler-document';

// Runs when DOCUMENT_COUCHBASE_URL is set, with the other DOCUMENT_COUCHBASE_* keys of the driver
// (dsr.7.1; the values of my-couchbase in the Docker catalog). One connection for the file; the run
// makes two collections of its own (the store adds their indexes), empties them before each test
// and drops them at the end.
const env = process.env;
const url = env['DOCUMENT_COUCHBASE_URL'];
const suffix = Date.now().toString(36);
const runs = `sched_runs_${suffix}`;
const controls = `sched_controls_${suffix}`;

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

describe.skipIf(url === undefined)('[3] couchbase', () => {
  let store: DocumentCouchbase | undefined;

  beforeAll(async () => {
    store = DocumentCouchbase.create('scheduler-couchbase')
      .configure({
        url: url ?? '',
        bucket: env['DOCUMENT_COUCHBASE_BUCKET'] ?? 'leyyo_test',
        scope: '_default',
        username: env['DOCUMENT_COUCHBASE_USERNAME'] ?? '',
        password: env['DOCUMENT_COUCHBASE_PASSWORD'] ?? '',
      })
      // Generous: the tests share a busy machine.
      .native({
        timeouts: {
          connectTimeout: 120_000,
          bootstrapTimeout: 120_000,
          kvTimeout: 60_000,
          queryTimeout: 120_000,
          managementTimeout: 120_000,
        },
      })
      .attach();
    await store.connect();
    for (const name of [runs, controls]) {
      const collection = store.collection(name);
      await collection.ensureCollection();
      // A new collection takes a moment before it accepts writes.
      for (let attempt = 0; ; attempt++) {
        try {
          await collection.native.upsert('probe', {});
          await collection.native.remove('probe');
          break;
        } catch (e) {
          if (attempt > 40) {
            throw e;
          }
          await wait(250);
        }
      }
    }
  }, 300_000);

  afterAll(async () => {
    if (store?.isConnected !== true) {
      return;
    }
    for (const name of [runs, controls]) {
      await store.connected.bucket.collections().dropCollection(name, '_default');
    }
    await store.close();
  }, 300_000);

  schedulerStoreSuite(3, async () => {
    if (store === undefined) {
      throw new TypeError('the Couchbase store did not open');
    }
    const scheduler = documentSchedulerStore(store, {
      runs,
      controls,
      shouldCreateCollections: true,
    });
    await scheduler.open();
    // Empty for each test: the runs and the claims by purge, the controls by their kind.
    await scheduler.purge(new Date('2100-01-01T00:00:00.000Z'));
    const kept = store.collection(controls);
    for (const { key } of await kept.find({
      where: [{ path: 'kind', op: 'eq', values: ['control'] }],
      isConsistent: true,
    })) {
      await kept.remove(key);
    }
    return scheduler;
  });
});
