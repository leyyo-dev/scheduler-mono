import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { documents } from '@leyyo/document';
import { DocumentMemory } from '@leyyo/document/testing';
import type { RunRecord } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing';
import { documentSchedulerStore } from '@leyyo/scheduler-document';

afterEach(async () => {
  for (const store of documents.list()) {
    await store.close();
  }
  documents.$testReset();
});

let count = 0;
const memory = async (name?: string): Promise<DocumentMemory> => {
  count++;
  const store = DocumentMemory.create(name ?? `scheduler-${String(count)}`)
    .configure({})
    .attach();
  await store.connect();
  return store;
};

// The memory store of @leyyo/document answers every query, so the shared suite always runs.
schedulerStoreSuite(2, async () => {
  const store = documentSchedulerStore(await memory(), { shouldCreateCollections: true });
  await store.open();
  return store;
});

describe('[4.1] opening', () => {
  test('[4.1.1] the store is found by name', async () => {
    await memory('billing');
    const store = documentSchedulerStore('billing');
    await store.open();
    assert.equal(store.name, 'document:billing');
  });

  test('[4.1.2] an unknown store name is a developer error', async () => {
    await assert.rejects(
      documentSchedulerStore('nope').open(),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  test('[4.1.3] a function in place of the store is resolved at every use', async () => {
    let tenant = 'tenant-a';
    const store = documentSchedulerStore(() => tenant);
    // Nothing is resolved at start: the stores do not exist yet.
    await store.open();
    assert.equal(store.name, 'document:(function)');
    await memory('tenant-a');
    await memory('tenant-b');
    await store.setControl('Job', { disabled: { at: new Date('2026-11-13T00:00:00.000Z') } });
    assert.notEqual(await store.findControl('Job'), undefined);
    tenant = 'tenant-b';
    assert.equal(await store.findControl('Job'), undefined);
  });
});

/** A running run of a job that cannot overlap. */
const runOf = (runId: string): RunRecord => ({
  job: 'LockedJob',
  runId,
  trigger: 'manual',
  scheduledAt: new Date(),
  startedAt: new Date(),
  heartbeatAt: new Date(),
  pod: 'pod-a',
  status: 'running',
  errorCount: 0,
  correlationId: runId,
  isDryRun: false,
  timezone: 'UTC',
});

describe('[4.2] closing a run', () => {
  test('[4.2.1] the lock is freed also when a heartbeat changed it between the read and the remove', async () => {
    const db = await memory();
    let shouldInterfere = false;
    const original = db.collection.bind(db);
    // A heartbeat of the same run lands right after the end reads the lock: its CAS changes.
    db.collection = (name: string) => {
      const collection = original(name);
      return new Proxy(collection, {
        get(target, prop) {
          if (prop === 'get' && name === 'scheduler_controls') {
            return async (key: string) => {
              const found = await target.get(key);
              if (shouldInterfere && found !== undefined) {
                shouldInterfere = false;
                await target.replace(key, found.value);
              }
              return found;
            };
          }
          const value: unknown = Reflect.get(target, prop, target);
          return typeof value === 'function'
            ? (value as (...args: unknown[]) => unknown).bind(target)
            : value;
        },
      });
    };
    const store = documentSchedulerStore(db, { shouldCreateCollections: true });
    await store.open();
    const staleBefore = new Date(Date.now() - 60_000);
    const options = { canOverlap: false, staleBefore, staleMs: 60_000 };
    const first = runOf('run-1');
    assert.equal(await store.claim(first, options), 'claimed');
    shouldInterfere = true;
    await store.update({ ...first, status: 'success', finishedAt: new Date(), durationMs: 1 });
    // The lock went with the run: the next run of the job is no overlap.
    assert.equal(await store.claim(runOf('run-2'), options), 'claimed');
  });
});
