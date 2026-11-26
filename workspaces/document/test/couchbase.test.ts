import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { DocumentCouchbase } from '@leyyo/document-couchbase';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing/suite';
import { documentSchedulerStore } from '@leyyo/scheduler-document';
import { testTool } from '@leyyo/core/testing';

// Runs when DOCUMENT_COUCHBASE_URL is set, with the other DOCUMENT_COUCHBASE_* keys of the driver
// (dsr.7.1; the values of my-couchbase in the Docker catalog). One connection for the file; the run
// makes two collections of its own (the store adds their indexes), empties them before each test
// and drops them at the end.
const env = testTool.envOf('DOCUMENT_COUCHBASE');
const url = env['url'];
const suffix = Date.now().toString(36);
const runs = `sched_runs_${suffix}`;
const controls = `sched_controls_${suffix}`;
const raceRuns = `sched_race_runs_${suffix}`;
const raceControls = `sched_race_controls_${suffix}`;

describe.skipIf(url === undefined)('couchbase', () => {
  let store: DocumentCouchbase | undefined;

  beforeAll(async () => {
    store = DocumentCouchbase.create('scheduler-couchbase')
      .configure({
        url: url ?? '',
        bucket: env['bucket'] ?? 'leyyo_test',
        scope: '_default',
        username: env['username'] ?? '',
        password: env['password'] ?? '',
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
          await testTool.settle(250);
        }
      }
    }
  }, 300_000);

  afterAll(async () => {
    if (store?.isConnected !== true) {
      return;
    }
    const made = new Set(
      (await store.connected.bucket.collections().getAllScopes())
        .find((s) => s.name === '_default')
        ?.collections.map((c) => c.name) ?? [],
    );
    for (const name of [runs, controls, raceRuns, raceControls]) {
      if (made.has(name)) {
        await store.connected.bucket.collections().dropCollection(name, '_default');
      }
    }
    await store.close();
  }, 300_000);

  test('[scheduler-t229] two pods that open at once create the collections and indexes quietly', async () => {
    if (store === undefined) {
      throw new TypeError('the Couchbase store did not open');
    }
    const options = { runs: raceRuns, controls: raceControls, shouldCreateCollections: true };
    await assert.doesNotReject(
      Promise.all([
        documentSchedulerStore(store, options).open(),
        documentSchedulerStore(store, options).open(),
      ]),
    );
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
