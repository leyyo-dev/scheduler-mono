import { describe, expect, it } from 'vitest';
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
      },
    });
  }
}

describe('[5.1] call fields (ctx.9)', () => {
  it('[5.1.1] a run writes job, runId, attempt and scheduledAt in its cron context', async () => {
    const record = await schedulerTesting.run(FieldsScheduler);
    const seen = record.result?.['seen'] as Seen;
    expect(seen).toEqual({
      kind: 'cron',
      job: 'FieldsScheduler',
      runId: record.runId,
      attempt: 1,
      scheduledAt: record.scheduledAt.toISOString(),
      handler: 'FieldsScheduler.run',
    });
    schedulerTesting.reset();
  });

  it('[5.1.2] the fields are cron only and never propagated', () => {
    expect(cronCall.fields.map((f) => [f.name, f.rule.kinds, f.rule.propagate ?? false])).toEqual([
      ['job', ['cron'], false],
      ['runId', ['cron'], false],
      ['attempt', ['cron'], false],
      ['scheduledAt', ['cron'], false],
    ]);
    expect(cronCall.job).toBeUndefined();
    expect(scheduler.jobs).toEqual([]);
  });
});
