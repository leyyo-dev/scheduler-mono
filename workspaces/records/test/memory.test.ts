import { beforeAll, beforeEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { recordStores, type RecordStore } from '@leyyo/record';
import { MemoryRecordStore } from '@leyyo/record/testing';
import { schedulers, type RunRecord } from '@leyyo/scheduler';
import { schedulerStoreSuite } from '@leyyo/scheduler-testing';
import {
  SchedulerRecords,
  type RecordsSchedulerStore,
  type RecordsSchedulerStoreOptions,
} from '@leyyo/scheduler-records';
import { recordsStoreOf } from './records-store.ts';
import { schemaRaceTest, sharedStoreScenarios } from './scenarios.ts';

// Tests of internal modules (`../src/...`) run on the sources only; see CONTRIBUTING.md.
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';

let count = 0;

/** A connected memory record store of its own, on `clock` when given. */
async function memoryRecordStore(clock?: () => number): Promise<RecordStore> {
  count++;
  const setup = MemoryRecordStore.create(`scheduler-${String(count)}`);
  const entity = (clock === undefined ? setup : setup.clock(clock)).attach();
  await entity.connect();
  return entity;
}

/** A records store, its schema made and opened, on a new memory record store. */
async function memoryStore(
  options: RecordsSchedulerStoreOptions = {},
  clock?: () => number,
): Promise<{ readonly store: RecordsSchedulerStore; readonly entity: RecordStore }> {
  const entity = await memoryRecordStore(clock);
  const store = recordsStoreOf({ store: entity.name, ...options });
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
  recordStores.$testReset();
});

schedulerStoreSuite(2, async () => (await memoryStore()).store);

sharedStoreScenarios('memory', async () => (await memoryStore()).store);

schemaRaceTest('memory', async () => {
  const name = (await memoryRecordStore()).name;
  return Promise.allSettled(
    [1, 2].map((): Promise<void> =>
      recordsStoreOf({ store: name, shouldCreateCollections: true }).open(),
    ),
  );
});

describe('the records scheduler store', () => {
  test('[scheduler-t284] keeps two collections in the namespace scheduler, plans them with their indexes and is shared', async () => {
    const { store, entity } = await memoryStore();
    assert.equal(store.name, `records:${entity.name}`);
    if (!IS_DIST) {
      // The factory is internal: its default record store is checked on the sources only.
      const { recordsSchedulerStore } = await import('../src/records-scheduler-store.ts');
      assert.equal(recordsSchedulerStore().name, 'records:main');
    }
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
    const created = recordsStoreOf({
      store: (await memoryRecordStore()).name,
      shouldCreateCollections: true,
    });
    await created.open();
    assert.equal(await created.claim(record({ runId: 'r-1' }), stale(30_000)), 'claimed');
  });

  test('[scheduler-t285] opening it without the record store, or on a store without a clock or expiry, is a developer error', async () => {
    assert.equal(
      await testTool.rejectionCodeOf(recordsStoreOf({ store: 'missing' }).open()),
      'leyyo.record.store.not-found',
    );
    for (const capabilities of [
      { claimDue: 'fallback', expire: 'fallback', clock: 'none' },
      { claimDue: 'fallback', expire: 'none', clock: 'native' },
    ]) {
      const entity = await memoryRecordStore();
      // A store that lacks one, as ClickHouse lacks both.
      Object.defineProperty(entity, 'recordCapabilities', { get: () => capabilities });
      assert.equal(
        await testTool.rejectionCodeOf(recordsStoreOf({ store: entity.name }).open()),
        'leyyo.record.store.no-capability',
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

  test('[scheduler-t308] the claims of timed changes never meet the control of a job in the controls collection', async () => {
    const { store } = await memoryStore();
    const job = 'test.RecordsJob';
    const at = new Date('2026-11-07T03:00:00.000Z');
    await store.setControl(job, { stopped: { at, reason: 'kept' } });
    const claim = { claimId: job, job, changeId: 'c-1', at };
    // A claim whose id equals the job's FQN is kept under `change:<id>`: the control stays.
    assert.equal(await store.claimChange(claim), true);
    assert.equal(await store.claimChange(claim), false);
    testMatch.like(await store.findControl(job), { stopped: { reason: 'kept' } });
    assert.ok((await store.controls.get(`change:${job}`)) !== undefined);
  });

  test('[scheduler-t309] the history and the purge go through the record layer (find, count, expire)', async () => {
    const { store } = await memoryStore();
    await store.update(record({ runId: 'r-1', status: 'success' }));
    await store.update(
      record({ runId: 'r-2', status: 'success', startedAt: new Date('2026-11-08T03:00:00.000Z') }),
    );
    const find = vi.spyOn(store.runs, 'find');
    const count = vi.spyOn(store.runs, 'count');
    const runsExpire = vi.spyOn(store.runs, 'expire');
    const controlsExpire = vi.spyOn(store.controls, 'expire');
    const page = await store.listRuns('test.RecordsJob', { limit: 1, offset: 1 });
    testMatch.same(
      page.items.map((r) => r.runId),
      ['r-1'],
    );
    assert.equal(page.total, 2);
    testMatch.like(find.mock.calls[0]?.[0], { limit: 1, offset: 1 });
    assert.equal(count.mock.calls.length, 1);
    assert.equal(await store.purge(new Date('2026-11-08T00:00:00.000Z')), 1);
    testMatch.like(runsExpire.mock.calls[0]?.[0], { field: 'startedMs' });
    assert.equal(controlsExpire.mock.calls.length, 1);
    assert.equal(await store.findRun('r-1'), undefined);
  });

  test('[scheduler-t299] the claim only inserts: no overlap check of its own and no mark of the running run', async () => {
    const { store } = await memoryStore();
    assert.equal(store.hasOverlapCheck, false);
    assert.equal(await store.claim(record({ runId: 'r-1' }), stale(30_000)), 'claimed');
    // A second run of the job while the first runs: the lock of the scheduler keeps them apart.
    assert.equal(await store.claim(record({ runId: 'r-2' }), stale(30_000)), 'claimed');
    assert.equal(await store.claim(record({ runId: 'r-1', pod: 'pod-b' }), stale(30_000)), 'taken');
    await store.update(record({ runId: 'r-1', heartbeatAt: new Date('2026-11-07T03:00:10.000Z') }));
    await store.update(record({ runId: 'r-1', status: 'success' }));
    // A late heartbeat never turns the ended run back to running.
    await store.update(record({ runId: 'r-1', heartbeatAt: new Date('2026-11-07T03:00:20.000Z') }));
    assert.equal((await store.findRun('r-1'))?.status, 'success');
    assert.equal(await store.controls.get('running:test.RecordsJob'), undefined);
  });

  test("[scheduler-t288] purge removes old runs, old claims and the marks of dead runs, and keeps the jobs' controls", async () => {
    const { store } = await memoryStore();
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
    // The marks of the running runs that the releases before the lock of @leyyo/lock wrote, by
    // their last heartbeat: an old one goes with the purge, a fresh one stays until it is old.
    await store.controls.insertIfAbsent('running:test.OldJob', {
      kind: 'run-lock',
      job: 'test.OldJob',
      runId: 'gone',
      keptMs: Date.parse('2026-09-01T00:00:00.000Z'),
    });
    await store.controls.insertIfAbsent('running:test.RecordsJob', {
      kind: 'run-lock',
      job: 'test.RecordsJob',
      runId: 'late',
      keptMs: Date.parse('2026-11-07T03:00:00.000Z'),
    });
    assert.equal(await store.purge(new Date('2026-10-01T00:00:00.000Z')), 1);
    assert.equal(await store.findRun('old'), undefined);
    assert.ok((await store.findRun('new')) !== undefined);
    assert.equal(await store.controls.get('change:c-old'), undefined);
    assert.ok((await store.controls.get('change:c-new')) !== undefined);
    assert.equal(await store.controls.get('running:test.OldJob'), undefined);
    assert.ok((await store.controls.get('running:test.RecordsJob')) !== undefined);
    await store.purge(new Date('2026-11-30T00:00:00.000Z'));
    assert.equal(await store.controls.get('running:test.RecordsJob'), undefined);
    testMatch.same(await store.findControl('test.RecordsJob'), { stopped: { at: new Date(0) } });
  });

  test('[scheduler-t398] a write of a run and of a control runs outside the transaction of the caller', async () => {
    const { store, entity } = await memoryStore();
    const outside = vi.spyOn(entity, 'outsideTransaction');
    assert.equal(await store.claim(record({ runId: 'outside' }), stale(30_000)), 'claimed');
    assert.ok(outside.mock.calls.length > 0);
    outside.mockClear();
    await store.setControl('test.RecordsJob', {});
    assert.ok(outside.mock.calls.length > 0);
  });
});

describe('the records scheduler store, closing a dead run', () => {
  test('[scheduler-t325] a heartbeat written between the read and the write keeps the run running', async () => {
    const { store } = await memoryStore();
    await store.claim(record({ runId: 'r-1' }), stale(30_000));
    const update = store.runs.update.bind(store.runs);
    let isFirst = true;
    vi.spyOn(store.runs, 'update').mockImplementation(async (key, body, revision) => {
      if (isFirst) {
        isFirst = false;
        // The pod of the run is alive: its heartbeat lands first and moves the revision.
        await store.update(
          record({ runId: 'r-1', heartbeatAt: new Date('2026-11-07T03:00:10.000Z') }),
        );
      }
      return update(key, body, revision);
    });
    const closed = await store.abandon(
      record({ runId: 'r-1', status: 'abandoned', finishedAt: new Date('2026-11-07T03:05:00Z') }),
    );
    assert.equal(closed, false);
    testMatch.like(await store.findRun('r-1'), {
      status: 'running',
      heartbeatAt: new Date('2026-11-07T03:00:10.000Z'),
    });
  });
});

describe('SchedulerRecords', () => {
  test('[scheduler-t348] attaches the records store as main of schedulers, once per name', async () => {
    onTestFinished(() => {
      schedulers.$testReset();
    });
    const entity = await memoryRecordStore();
    const store = SchedulerRecords.create().configure({ store: entity.name }).attach();
    assert.equal(schedulers.get(), store);
    assert.equal(store.name, `records:${entity.name}`);
    assert.equal(store.isShared, true);
    assert.throws(
      () => SchedulerRecords.create().configure({ store: entity.name }).attach(),
      testMatch.error({ code: 'leyyo.scheduler.name-taken' }),
    );
  });

  test('[scheduler-t349] configure twice and attach without configure are developer errors', () => {
    assert.throws(
      () =>
        SchedulerRecords.create('twice').configure({ store: 'main' }).configure({ store: 'main' }),
      testMatch.error({ code: 'leyyo.scheduler.records.configured' }),
    );
    assert.throws(
      () => SchedulerRecords.create('none').attach(),
      testMatch.error({ code: 'leyyo.scheduler.records.not-configured' }),
    );
    assert.equal(schedulers.find('none'), undefined);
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
