import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger } from '@leyyo/core';
import { testMatch } from '@leyyo/core/testing';
import { DocumentChangedError, documents } from '@leyyo/document';
import { DocumentMemory } from '@leyyo/document/testing';
import type { RunRecord } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing/suite';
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

describe('opening', () => {
  test('[scheduler-t165] the store is found by name', async () => {
    await memory('billing');
    const store = documentSchedulerStore('billing');
    await store.open();
    assert.equal(store.name, 'document:billing');
  });

  test('[scheduler-t166] an unknown store name is a developer error', async () => {
    await assert.rejects(
      documentSchedulerStore('nope').open(),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  test('[scheduler-t167] a function in place of the store is resolved at every use', async () => {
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

describe('closing a run', () => {
  test('[scheduler-t168] the lock is freed also when a heartbeat changed it between the read and the remove', async () => {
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

  test('[scheduler-t169] a write that keeps meeting other writes fails with the conflict and a warning, never lost silently', async () => {
    const db = await memory();
    let shouldConflict = false;
    let replaces = 0;
    const original = db.collection.bind(db);
    // Another writer changes the run between every read and write of this one.
    db.collection = (name: string) => {
      const collection = original(name);
      return new Proxy(collection, {
        get(target, prop) {
          if (prop === 'replace' && name === 'scheduler_runs' && shouldConflict) {
            return () => {
              replaces++;
              return Promise.reject(new DocumentChangedError('The document changed'));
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
    const options = { canOverlap: true, staleBefore: new Date(0), staleMs: 60_000 };
    const run = runOf('run-busy');
    assert.equal(await store.claim(run, options), 'claimed');
    const lines = logger.$testCapture();
    onTestFinished(() => {
      logger.$testReset();
    });
    shouldConflict = true;
    await assert.rejects(
      store.update({ ...run, status: 'success', finishedAt: new Date(), durationMs: 1 }),
      DocumentChangedError,
    );
    assert.equal(replaces, 5);
    testMatch.like(
      lines.find((l) => l.message === 'a run record kept meeting other writes and was not written')
        ?.fields,
      { runId: 'run-busy', tries: 5 },
    );
  });
});
