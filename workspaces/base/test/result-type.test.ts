import { describe, test } from 'vitest';
import { testMatch } from '@leyyo/core/testing';
import { BaseScheduler, Scheduler } from '@leyyo/scheduler';
import { schedulerTesting } from '@leyyo/scheduler/testing';

/** A result written as an interface: no index signature. */
interface SentMails {
  readonly sent: number;
}

@Scheduler()
class MailScheduler extends BaseScheduler<SentMails> {
  override run(): Promise<SentMails> {
    return Promise.resolve({ sent: 3 });
  }
}

describe('result type', () => {
  test('[scheduler-t354] the result of a job may be an interface (scheduler-312)', async () => {
    const record = await schedulerTesting.run(MailScheduler);
    testMatch.like(record, { status: 'success', result: { sent: 3 } });
  });
});
