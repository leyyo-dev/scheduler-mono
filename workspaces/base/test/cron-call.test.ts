import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { asl, callHandler } from '@leyyo/core';
import { BaseScheduler, cronCall, Scheduler, scheduler } from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';

interface Seen {
  kind: string | undefined;
  job: string | undefined;
  runId: string | undefined;
  attempt: number | undefined;
  scheduledAt: string | undefined;
  handler: string | undefined;
}

@Scheduler()
class FieldsScheduler extends BaseScheduler<{ seen: Seen }> {
  override run(): Promise<{ seen: Seen }> {
    return Promise.resolve({
      seen: {
        kind: asl.kind,
        job: cronCall.job,
        runId: cronCall.runId,
        attempt: cronCall.attempt,
        scheduledAt: cronCall.scheduledAt,
        handler: callHandler.name,
        source: callHandler.source,
      },
    });
  }
}

describe('call fields (ctx.9)', () => {
  test('[scheduler-t70] a run writes job, runId, attempt and scheduledAt in its cron context', async () => {
    const record = await schedulerTesting.run(FieldsScheduler);
    const seen = record.result?.['seen'] as Seen;
    testMatch.same(seen, {
      kind: 'cron',
      job: 'FieldsScheduler',
      runId: record.runId,
      attempt: 1,
      scheduledAt: record.scheduledAt.toISOString(),
      handler: 'FieldsScheduler.run',
      source: 'FieldsScheduler',
    });
    schedulerTesting.reset();
  });

  test('[scheduler-t71] the fields are cron only and never propagated', () => {
    testMatch.same(
      cronCall.fields.map((f) => [f.name, f.rule.kinds, f.rule.propagate ?? false]),
      [
        ['job', ['cron'], false],
        ['runId', ['cron'], false],
        ['attempt', ['cron'], false],
        ['scheduledAt', ['cron'], false],
      ],
    );
    assert.equal(cronCall.job, undefined);
    testMatch.same(scheduler.jobs, []);
  });
});
