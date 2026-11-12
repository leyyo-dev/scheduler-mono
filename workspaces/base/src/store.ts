import type { JobControl, RunRecord } from './run.ts';

/** How a claim treats a run of the same job that is still going. */
export interface ClaimOptions {
  /** Whether a run may start while another run of the job is `running`. */
  readonly canOverlap: boolean;
  /** A `running` record whose heartbeat is older than this is stuck and does not count. */
  readonly staleBefore: Date;
}

/** What a claim found: the run is this pod's, another pod's, or skipped for an overlap. */
export type ClaimOutcome = 'claimed' | 'taken' | 'overlap';

/** A page of runs, newest first. */
export interface RunPage {
  readonly items: readonly RunRecord[];
  readonly total: number;
}

/**
 * Where the runs and the controls of the jobs are kept. Without a plugged-in store the scheduler
 * keeps them in memory (`memorySchedulerStore()`); a shared store (`@leyyo/scheduler-sql`) gives
 * one run per scheduled time across pods and a shared history.
 */
export interface SchedulerStore {
  /** For logs: `memory`, `sql:billing`. */
  readonly name: string;
  /**
   * Whether the pods of the service share it: a run of a dead pod is seen by the others, which
   * `delivery: 'at-least-once'` needs. `false` for the memory store; a store that leaves it out
   * is taken as shared.
   */
  readonly isShared?: boolean;
  /** Resolves what the store is plugged into and checks it; called once at start. */
  open(): Promise<void>;
  /**
   * Inserts the run's record (`running`) unless its `runId` is taken (`taken`). With
   * `canOverlap: false` and another `running` record of the job with a fresh heartbeat, it
   * inserts the record as `skipped` (`overlap`) instead. Atomic: of two pods, one wins.
   */
  claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome>;
  /** Writes the record again: the heartbeat, the progress, the end. */
  update(record: RunRecord): Promise<void>;
  /** The run, or `undefined`. */
  findRun(runId: string): Promise<RunRecord | undefined>;
  /** The runs of a job, newest first. */
  listRuns(
    job: string,
    page: { readonly limit: number; readonly offset: number },
  ): Promise<RunPage>;
  /** The control of a job, or `undefined`. */
  findControl(job: string): Promise<JobControl | undefined>;
  /** Replaces the control of a job. */
  setControl(job: string, control: JobControl): Promise<void>;
  /** Removes the runs that started before the time; gives how many. */
  purge(before: Date): Promise<number>;
}

/**
 * The store of a single process, in memory: the default. Every pod keeps its own runs, and
 * loses them on restart.
 */
class MemorySchedulerStore implements SchedulerStore {
  readonly name = 'memory';
  readonly isShared = false;
  private readonly _runs = new Map<string, RunRecord>();
  private readonly _controls = new Map<string, JobControl>();

  open(): Promise<void> {
    return Promise.resolve();
  }

  claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    if (this._runs.has(record.runId)) {
      return Promise.resolve('taken');
    }
    if (!options.canOverlap && this._isRunning(record.job, options.staleBefore)) {
      this._runs.set(record.runId, {
        ...record,
        status: 'skipped',
        skipReason: 'overlap',
        finishedAt: record.startedAt,
        durationMs: 0,
      });
      return Promise.resolve('overlap');
    }
    this._runs.set(record.runId, record);
    return Promise.resolve('claimed');
  }

  update(record: RunRecord): Promise<void> {
    this._runs.set(record.runId, record);
    return Promise.resolve();
  }

  findRun(runId: string): Promise<RunRecord | undefined> {
    return Promise.resolve(this._runs.get(runId));
  }

  listRuns(
    job: string,
    page: { readonly limit: number; readonly offset: number },
  ): Promise<RunPage> {
    // Newest first; of two started in the same millisecond, the one added later (the sort is
    // stable, so the reversed order of adding decides).
    const all = [...this._runs.values()]
      .filter((r) => r.job === job)
      .reverse()
      .sort((a, b) => b.startedAt.getTime() - a.startedAt.getTime());
    return Promise.resolve({
      items: all.slice(page.offset, page.offset + page.limit),
      total: all.length,
    });
  }

  findControl(job: string): Promise<JobControl | undefined> {
    return Promise.resolve(this._controls.get(job));
  }

  setControl(job: string, control: JobControl): Promise<void> {
    this._controls.set(job, control);
    return Promise.resolve();
  }

  purge(before: Date): Promise<number> {
    let count = 0;
    for (const [runId, record] of this._runs) {
      if (record.startedAt < before) {
        this._runs.delete(runId);
        count++;
      }
    }
    return Promise.resolve(count);
  }

  private _isRunning(job: string, staleBefore: Date): boolean {
    for (const r of this._runs.values()) {
      if (
        r.job === job &&
        r.status === 'running' &&
        (r.heartbeatAt ?? r.startedAt) >= staleBefore
      ) {
        return true;
      }
    }
    return false;
  }
}

/** A new store in memory: runs and controls of this process only. */
export function memorySchedulerStore(): SchedulerStore {
  return new MemorySchedulerStore();
}
