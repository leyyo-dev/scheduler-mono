import {
  asl,
  Fqn,
  Isolated,
  isolated,
  Lazy,
  logger,
  NotFoundError,
  ServiceUnavailableError,
} from '@leyyo/core';
import { BaseScheduler, cronCall, Scheduler, type SchedulerContext } from '@leyyo/scheduler';

const log = logger.named('scheduler-test.IsolatedReportScheduler');

/** What a run of the isolated job saw in its worker. */
export interface IsolatedReportResult extends Record<string, unknown> {
  readonly isWorker: boolean;
  readonly kind: string;
  readonly correlationId: string;
  readonly job: string;
  readonly runId: string;
  readonly scheduledAt: string;
  readonly payloadMode: string;
  readonly isDryRun: boolean;
}

/** A job the tests run in isolated workers: its payload says how the run goes. */
@Fqn('scheduler-test.IsolatedReportScheduler')
@Lazy()
@Isolated()
@Scheduler({ pattern: '0 3 * * *', onError: 'continue' })
export class IsolatedReportScheduler extends BaseScheduler<
  IsolatedReportResult,
  { readonly mode: string } | undefined
> {
  override async run(
    ctx: SchedulerContext<{ readonly mode: string } | undefined>,
  ): Promise<IsolatedReportResult> {
    const mode = ctx.payload?.mode ?? 'scheduled';
    ctx.setProgress({ current: 1, total: 2, key: 'a' });
    if (mode === 'fail') {
      throw new ServiceUnavailableError('The report store is down', { store: 'reports' });
    }
    if (mode === 'stubborn') {
      // Ignores its signal; a timer keeps the worker alive until it is terminated.
      await new Promise<void>(() => {
        setInterval(() => {
          log.debug('still working');
        }, 1_000);
      });
    }
    if (mode === 'done') {
      ctx.markDone();
    }
    if (mode === 'hang' || mode === 'done') {
      await new Promise<void>((resolve) => {
        ctx.signal.addEventListener('abort', () => {
          resolve();
        });
      });
      log.info('hang aborted');
    }
    ctx.addError(new NotFoundError({ entity: 'invoice', id: 'b' }), { ref: 'b' });
    ctx.setProgress({ current: 2, total: 2, key: 'b' });
    log.info('report built', { mode });
    return {
      isWorker: isolated.isWorker,
      kind: asl.kind ?? '',
      correlationId: asl.correlationId ?? '',
      job: cronCall.job ?? '',
      runId: cronCall.runId ?? '',
      scheduledAt: cronCall.scheduledAt ?? '',
      payloadMode: mode,
      isDryRun: ctx.isDryRun,
    };
  }
}
