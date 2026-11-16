import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { BadRequestError, config, testResets } from '@leyyo/core';
import { testTool, type RecordingInfra } from '@leyyo/core/testing';
import {
  BaseScheduler,
  Scheduler,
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

describe('[6.1] metrics', () => {
  test('[6.1.1] runs are counted by status, executed runs measured, errors counted by name', async () => {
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

describe('[6.2] drain needs', () => {
  test('[6.2.1] the host tells drainNeeds the drain budget of the scheduler at start', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    ManualSchedulerProvider.create().attach();
    const host = new SchedulerHost();
    await host.start();
    try {
      assert.equal(infra.needs.get('scheduler'), 60_000);
    } finally {
      await host.stop();
    }
  });
});
