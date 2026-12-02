import { beforeAll, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { entityStores, type EntityStore } from '@leyyo/entity';
import { MemoryEntityStore } from '@leyyo/entity/testing';
import type { RunRecord } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler-testing';
import {
  recordsSchedulerStore,
  type RecordsSchedulerStore,
  type RecordsSchedulerStoreOptions,
} from '@leyyo/scheduler-records';
import { schemaRaceTest, sharedStoreScenarios } from './scenarios.ts';

let count = 0;

/** A connected memory entity store of its own, on `clock` when given. */
async function memoryEntityStore(clock?: () => number): Promise<EntityStore> {
  count++;
  const setup = MemoryEntityStore.create(`scheduler-${String(count)}`);
  const entity = (clock === undefined ? setup : setup.clock(clock)).attach();
  await entity.connect();
  return entity;
}

/** A records store, its schema made and opened, on a new memory entity store. */
async function memoryStore(
  options: RecordsSchedulerStoreOptions = {},
  clock?: () => number,
): Promise<{ readonly store: RecordsSchedulerStore; readonly entity: EntityStore }> {
  const entity = await memoryEntityStore(clock);
  const store = recordsSchedulerStore({ store: entity.name, ...options });
  await store.applySchema();
  await store.open();
  return { store, entity };
}

const record = (overrides: Partial<RunRecord> & { runId: string }): RunRecord => ({
  job: 'test.RecordsJob',
  trigger: 'schedule',
  scheduledAt: new Date('2026-11-07T03:00:00.000Z'),
  startedAt: new Date('2026-11-07T03:00:00.120Z'),
  pod: 'pod-a',
  status: 'running',
  errorCount: 0,
  correlationId: overrides.runId,
  isDryRun: false,
  timezone: 'UTC',
  ...overrides,
});

beforeAll(() => {
  // The table prefix is read from the config; outside a lifecycle the tests load it.
  if (!config.isLoaded) {
    config.load({ sources: [testTool.source({})] });
  }
});

beforeEach(() => {
  entityStores.$testReset();
});

schedulerStoreSuite(2, async () => (await memoryStore()).store);

sharedStoreScenarios('memory', async () => (await memoryStore()).store);

schemaRaceTest('memory', async () => {
  const name = (await memoryEntityStore()).name;
  return Promise.allSettled(
    [1, 2].map((): Promise<void> =>
      recordsSchedulerStore({ store: name, shouldCreateCollections: true }).open(),
    ),
  );
});

describe('the records scheduler store', () => {
  test('[scheduler-t284] keeps two collections in the namespace scheduler, plans them with their indexes and is shared', async () => {
    const { store, entity } = await memoryStore();
    assert.equal(store.name, `records:${entity.name}`);
    assert.equal(recordsSchedulerStore().name, 'records:main');
    assert.equal(store.isShared, true);
    testMatch.same(
      [store.runs.table, store.controls.table],
      ['leyyo_scheduler_runs', 'leyyo_scheduler_controls'],
    );
    testMatch.same(await store.planSchema(), [
      'collection leyyo_scheduler_runs, index ix_leyyo_scheduler_runs_job (job, startedMs, runId), ' +
        'index ix_leyyo_scheduler_runs_planned (job, trigger, scheduledMs), ' +
        'index ix_leyyo_scheduler_runs_started (startedMs)',
      'collection leyyo_scheduler_controls, index ix_leyyo_scheduler_controls_kept (keptMs)',
    ]);
    // The schema step may run again, and shouldCreateCollections runs it at open.
    await store.applySchema();
    const created = recordsSchedulerStore({
      store: (await memoryEntityStore()).name,
      shouldCreateCollections: true,
    });
    await created.open();
    assert.equal(await created.claim(record({ runId: 'r-1' }), stale(30_000)), 'claimed');
  });

  test('[scheduler-t285] opening it without the entity store, or on a store without a clock or expiry, is a developer error', async () => {
    assert.equal(
      await testTool.rejectionCodeOf(recordsSchedulerStore({ store: 'missing' }).open()),
      'leyyo.entity.store.not-found',
    );
    for (const capabilities of [
      { claimDue: 'fallback', expire: 'fallback', clock: 'none' },
      { claimDue: 'fallback', expire: 'none', clock: 'native' },
    ]) {
      const entity = await memoryEntityStore();
      // A store that lacks one, as ClickHouse lacks both.
      Object.defineProperty(entity, 'recordCapabilities', { get: () => capabilities });
      assert.equal(
        await testTool.rejectionCodeOf(recordsSchedulerStore({ store: entity.name }).open()),
        'leyyo.entity.store.no-capability',
      );
    }
  });

  test('[scheduler-t286] a run keeps its start and planned time in milliseconds for its queries, and comes back without them', async () => {
    const { store } = await memoryStore();
    const run = record({ runId: 'r-1', status: 'success' });
    await store.update(run);
    const stored = (await store.runs.get('r-1'))?.value;
    assert.equal(stored?.['startedMs'], run.startedAt.getTime());
    assert.equal(stored['scheduledMs'], run.scheduledAt.getTime());
    assert.equal(stored['startedAt'], run.startedAt.toISOString());
    testMatch.same(await store.findRun('r-1'), run);
  });

  test("[scheduler-t287] a job's running run is judged by the store's clock; heartbeats hold it, and a late one never takes it back", async () => {
    let storeAt = Date.parse('2026-11-07T03:00:00.000Z');
    const { store } = await memoryStore({ clockRefreshMs: 0 }, () => storeAt);
    assert.equal(await store.claim(record({ runId: 'r-1' }), stale(30_000)), 'claimed');
    // The pods' clocks call it stale (staleBefore), the store's clock does not.
    storeAt += 20_000;
    assert.equal(
      await store.claim(record({ runId: 'r-2' }), {
        canOverlap: false,
        staleBefore: new Date('2027-01-01T00:00:00.000Z'),
        staleMs: 30_000,
      }),
      'overlap',
    );
    // A heartbeat at +20 s holds it past +30 s.
    await store.update(record({ runId: 'r-1', heartbeatAt: new Date(storeAt) }));
    storeAt += 20_000;
    assert.equal(await store.claim(record({ runId: 'r-3' }), stale(30_000)), 'overlap');
    // Without a heartbeat for longer than staleMs by the store's clock, another run takes it.
    storeAt += 31_000;
    assert.equal(await store.claim(record({ runId: 'r-4' }), stale(30_000)), 'claimed');
    // r-1's late heartbeat and end touch neither r-4's mark nor the job.
    await store.update(record({ runId: 'r-1', heartbeatAt: new Date(storeAt) }));
    await store.update(record({ runId: 'r-1', status: 'failed' }));
    assert.equal(await store.claim(record({ runId: 'r-5' }), stale(30_000)), 'overlap');
    testMatch.like((await store.controls.get('running:test.RecordsJob'))?.value, {
      runId: 'r-4',
    });
  });

  test("[scheduler-t288] purge removes old runs, old claims and the marks of dead runs, and keeps the jobs' controls", async () => {
    let storeAt = Date.parse('2026-11-07T03:00:00.000Z');
    const { store } = await memoryStore({ clockRefreshMs: 0 }, () => storeAt);
    await store.claim(
      record({ runId: 'old', startedAt: new Date('2026-09-01T00:00:00.000Z') }),
      stale(30_000),
    );
    await store.update(record({ runId: 'new' }));
    await store.claimChange({
      claimId: 'c-old',
      job: 'test.RecordsJob',
      changeId: 'night',
      at: new Date('2026-09-01T00:00:00.000Z'),
    });
    await store.claimChange({
      claimId: 'c-new',
      job: 'test.RecordsJob',
      changeId: 'day',
      at: new Date('2026-11-08T00:00:00.000Z'),
    });
    await store.setControl('test.RecordsJob', { stopped: { at: new Date(0) } });
    // The mark of `old` holds its heartbeat of the store's time: still fresh at the purge's time.
    assert.equal(await store.purge(new Date('2026-10-01T00:00:00.000Z')), 1);
    assert.equal(await store.findRun('old'), undefined);
    assert.ok((await store.findRun('new')) !== undefined);
    assert.equal(await store.controls.get('change:c-old'), undefined);
    assert.ok((await store.controls.get('change:c-new')) !== undefined);
    assert.ok((await store.controls.get('running:test.RecordsJob')) !== undefined);
    // Later, its heartbeat is older than the purge's time: the pod died, the mark goes.
    storeAt = Date.parse('2026-12-01T00:00:00.000Z');
    await store.purge(new Date('2026-11-30T00:00:00.000Z'));
    assert.equal(await store.controls.get('running:test.RecordsJob'), undefined);
    testMatch.same(await store.findControl('test.RecordsJob'), { stopped: { at: new Date(0) } });
  });
});

/** Claim options of a job that cannot overlap, stale after `staleMs`. */
function stale(staleMs: number): {
  canOverlap: false;
  staleBefore: Date;
  staleMs: number;
} {
  return { canOverlap: false, staleBefore: new Date(0), staleMs };
}
