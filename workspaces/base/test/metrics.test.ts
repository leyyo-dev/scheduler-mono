import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import fs from 'node:fs';
import { BadRequestError, config, testResets } from '@leyyo/core';
import { testTool, type RecordingInfra } from '@leyyo/core/testing';
import {
  BaseScheduler,
  Scheduler,
  scheduler,
  SchedulerHost,
  schedulerMetrics,
  type SchedulerContext,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

@Scheduler({ onError: 'continue' })
class MeteredScheduler extends BaseScheduler<{ sent: number }, { isBroken?: boolean }> {
  override run(ctx: SchedulerContext<{ isBroken?: boolean }>): Promise<{ sent: number }> {
    if (ctx.payload?.isBroken === true) {
      ctx.addError(new BadRequestError('Bad item'), { ref: 'a' });
      return Promise.reject(new BadRequestError('Nothing to send'));
    }
    return Promise.resolve({ sent: 1 });
  }
}

/** The stock of the Velo branches, synced one item at a time (site card drain-time). */
const stock = {
  async syncNext(): Promise<number> {
    await testTool.settle(5);
    return 1;
  },
};

// leyyo-sample-start: scheduler#1
@Scheduler({ pattern: '*/15 * * * *' })
export class StockSyncScheduler extends BaseScheduler<{ synced: number }> {
  override async run(ctx: SchedulerContext): Promise<{ synced: number }> {
    // stops when ctx.signal is aborted at shutdown
    let synced = 0;
    while (!ctx.signal.aborted) {
      synced += await stock.syncNext();
    }
    return { synced };
  }
}
// leyyo-sample-end

afterEach(async () => {
  schedulerMetrics.$testReset();
  schedulerTesting.reset();
  config.$testReset();
  // Unplugs the recorder of the core contracts (healthChecks, metricFactory, drainNeeds).
  await testResets.$testRun();
});

/** The value each measurement of a recorded metric took, by its labels as `k="v",...`. */
function totals(infra: RecordingInfra, name: string): Map<string, number> {
  const found = new Map<string, number>();
  for (const call of infra.metrics.get(name)?.calls ?? []) {
    const key = Object.entries(call.labels)
      .map(([k, v]) => `${k}="${v}"`)
      .join(',');
    found.set(key, (found.get(key) ?? 0) + (call.op === 'observe' ? 1 : call.value));
  }
  return found;
}

describe('metrics', () => {
  test('[scheduler-t94] runs are counted by status, executed runs measured, errors counted by name', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    assert.equal((await schedulerTesting.run(MeteredScheduler)).status, 'success');
    const broken = await schedulerTesting.run(MeteredScheduler, { payload: { isBroken: true } });
    assert.equal(broken.status, 'failed');
    assert.equal(broken.errorCount, 2);
    const job = 'job="MeteredScheduler"';
    const runs = totals(infra, 'scheduler_runs_total');
    assert.equal(runs.get(`${job},status="success"`), 1);
    assert.equal(runs.get(`${job},status="failed"`), 1);
    assert.equal(totals(infra, 'scheduler_run_duration_seconds').get(job), 2);
    assert.equal(
      totals(infra, 'scheduler_run_errors_total').get(`${job},name="BadRequestError"`),
      2,
    );
  });
});

describe('drain needs', () => {
  test('[scheduler-t95] the host tells drainNeeds the drain budget of the scheduler at start', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    ManualSchedulerProvider.create().attach();
    const host = new SchedulerHost();
    await host.start();
    try {
      assert.equal(infra.needs.get('scheduler'), 80_000);
    } finally {
      await host.stop();
    }
  });

  test('[scheduler-t96] a job that listens to its signal ends at the drain; the drain need is told at start (site card drain-time)', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    ManualSchedulerProvider.create().scheduler({ shutdownWaitMs: 1_000 }).attach();
    const host = new SchedulerHost();
    await host.start();
    assert.equal(infra.needs.get('scheduler'), scheduler.drainBudgetMs);
    assert.ok(scheduler.drainBudgetMs >= 1_000);
    const run = scheduler.trigger(StockSyncScheduler);
    await testTool.settle(30);
    await host.stop();
    const record = await run.finished;
    // Its loop stopped at the signal: cut short, with what it did in its result.
    assert.equal(record.status, 'interrupted');
    assert.ok(Number(record.result?.['synced']) > 0);
  });
});

describe('without @leyyo/app-infra', () => {
  test('[scheduler-t306] the package never depends on @leyyo/app-infra nor imports it', () => {
    const pkg = JSON.parse(
      fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
    ) as Record<string, Record<string, string> | undefined>;
    for (const section of ['dependencies', 'peerDependencies', 'optionalDependencies']) {
      assert.equal(pkg[section]?.['@leyyo/app-infra'], undefined, section);
    }
    const src = new URL('../src/', import.meta.url);
    const importers = fs
      .readdirSync(src, { recursive: true, encoding: 'utf8' })
      .filter((f) => f.endsWith('.ts'))
      .filter((f) => fs.readFileSync(new URL(f, src), 'utf8').includes("from '@leyyo/app-infra"));
    assert.deepEqual(importers, []);
  });
});
