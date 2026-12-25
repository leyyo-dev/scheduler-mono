import { DeveloperError, logger, tasks } from '@leyyo/core';
import { scheduler, schedulers, type RunRecord, type RunStatus } from '@leyyo/scheduler';
import { RunFailedError } from './run-failed.error.ts';

const TASK = 'scheduler.run-job';

/** The statuses of a run that did not finish its work: the task fails. */
const FAILED: ReadonlySet<RunStatus> = new Set(['failed', 'timeout', 'interrupted', 'cancelled']);

/** The same for the run found behind a time that is claimed: also one whose pod died. */
const UNDONE: ReadonlySet<RunStatus> = new Set([...FAILED, 'abandoned']);

const log = logger.named('leyyo.scheduler.RunJobTask');

/**
 * The task of the one job mode, `scheduler.run-job <job FQN> [<scheduled time>]`: what a
 * Kubernetes CronJob starts the service's image with (`LEYYO_TASK=scheduler.run-job`,
 * `LEYYO_TASK_ARGS='["billing.InvoiceScheduler"]'`). The application starts without serving (the
 * bootstrap stage of a task), the task runs the job as the run of its pattern at that time
 * (`scheduler.runDue`: claimed, so a time Kubernetes starts twice runs once, and recorded in the
 * store), then the application stops and the process exits.
 */
export interface RunJobTask {
  /**
   * Runs the job named by the first argument, at the time of the second (ISO 8601), or at the
   * minute the pod started without one. A pod cannot read the time its CronJob scheduled (it is
   * an annotation of the Job, not of the pod), so without the argument a pod that starts late (a
   * pending pod, a slow image pull) runs the minute it started: a time Kubernetes starts twice
   * in different minutes is claimed twice. `concurrencyPolicy: Forbid` keeps two pods of a
   * CronJob apart.
   * @returns Its record; `undefined` when another pod has the time, or ran it well.
   * @throws {DeveloperError} `leyyo.scheduler.k8s.invalid-argument`.
   * @throws {JobNotFoundError} for a name that is no job.
   * @throws {RunFailedError} for a run that did not finish its work, also when another pod ran it
   * (the job is not run again: a time runs at most once), and for a run skipped because
   * the store could not be reached (`store-down`).
   * @see ISO 8601
   */
  run(args: readonly string[]): Promise<RunRecord | undefined>;
}

class RunJobTaskImpl implements RunJobTask {
  async run(args: readonly string[]): Promise<RunRecord | undefined> {
    const [job = '', at, ...rest] = args;
    if (job === '' || job.startsWith('--') || rest.length > 0) {
      throw this._invalid(args.join(' '));
    }
    const scheduledAt = at === undefined ? this._minuteOf(new Date()) : this._timeOf(at);
    scheduler.mount();
    const record = await scheduler.runDue(job, scheduledAt);
    if (record === undefined) {
      const known = await this._runOf(job, scheduledAt);
      if (known !== undefined && UNDONE.has(known.status)) {
        // A pod Kubernetes started again within the minute: the time ran, its work is not done.
        throw new RunFailedError({ job, runId: known.runId, status: known.status });
      }
      log.info('the time is run by another pod', { job, scheduledAt: scheduledAt.toISOString() });
      return undefined;
    }
    // A store that cannot be reached skips the run without a record: the time is lost unless the
    // Job fails, so Kubernetes retries it (backoffLimit) and the failure is seen.
    if (FAILED.has(record.status) || record.skipReason === 'store-down') {
      throw new RunFailedError({ job, runId: record.runId, status: record.status });
    }
    return record;
  }

  /** The run that claimed the time, among the newest ones; read from the store only. */
  private async _runOf(job: string, scheduledAt: Date): Promise<RunRecord | undefined> {
    const { items } = await schedulers.get().listRuns(job, { limit: 100, offset: 0 });
    const at = Math.floor(scheduledAt.getTime() / 1000);
    return items.find(
      (r) => r.trigger === 'schedule' && Math.floor(r.scheduledAt.getTime() / 1000) === at,
    );
  }

  /** The start of the minute: Kubernetes schedules have no seconds. */
  private _minuteOf(date: Date): Date {
    return new Date(Math.floor(date.getTime() / 60_000) * 60_000);
  }

  private _timeOf(value: string): Date {
    const date = new Date(value);
    if (!/^\d{4}-\d{2}-\d{2}T/.test(value) || Number.isNaN(date.getTime())) {
      throw this._invalid(value);
    }
    return date;
  }

  private _invalid(arg: string): DeveloperError {
    return new DeveloperError(
      'leyyo.scheduler.k8s.invalid-argument',
      arg === ''
        ? 'scheduler.run-job needs the FQN of the job to run'
        : `scheduler.run-job does not take ${arg}`,
      {
        argument: arg,
        hint: 'scheduler.run-job takes the FQN of a job and, optionally, its scheduled time in ISO 8601; without a time the run is the one of the minute the pod started.',
        fix: 'Start the pod with LEYYO_TASK=scheduler.run-job and LEYYO_TASK_ARGS=\'["billing.InvoiceScheduler"]\', or run leyyo run scheduler.run-job billing.InvoiceScheduler 2026-11-13T03:00:00Z.',
      },
    );
  }
}

/** The task `scheduler.run-job` of the one job mode. */
export const runJobTask: RunJobTask = new RunJobTaskImpl();

// Defined once, when the package loads.
if (tasks.find(TASK) === undefined) {
  tasks.define({
    name: TASK,
    description: 'Runs one scheduled job as the run of its time, records it and exits',
    run: async (args) => {
      await runJobTask.run(args);
    },
  });
}
