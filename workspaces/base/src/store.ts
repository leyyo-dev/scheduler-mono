import { DeveloperError } from '@leyyo/core';
import type { JobControl, RunRecord } from './run.ts';

/** How a claim treats a run of the same job that is still going. */
export interface ClaimOptions {
  /** Whether a run may start while another run of the job is `running`. */
  readonly canOverlap: boolean;
  /** A `running` record whose heartbeat is older than this is stuck and does not count. */
  readonly staleBefore: Date;
  /**
   * The same as an age: a store with a clock of its own (a SQL database) takes a run as stuck when
   * its heartbeat is older than this many milliseconds by that clock, so the clocks of the pods
   * do not matter.
   */
  readonly staleMs: number;
}

/** What a claim found: the run is this pod's, another pod's, or skipped for an overlap. */
export type ClaimOutcome = 'claimed' | 'taken' | 'overlap';

/** A due timed change of a job, claimed by the pod that applies it. */
export interface ChangeClaim {
  /** The id of the claim: the same on every pod (a UUID v5 of the job, the change and its time). */
  readonly claimId: string;
  readonly job: string;
  /** The `id` of the `JobChange`. */
  readonly changeId: string;
  /** The time of the change; `purge` removes claims older than its time. */
  readonly at: Date;
}

/** A page of runs, newest first. */
export interface RunPage {
  readonly items: readonly RunRecord[];
  readonly total: number;
}

/**
 * Where the runs and the controls of the jobs are kept. The scheduler reads the store `main` of
 * `schedulers`; without one it keeps them in memory (`schedulers.attachMemory()`). A shared store
 * (`SchedulerRecords` of `@leyyo/scheduler-records`) gives one run per scheduled time across pods
 * and a shared history.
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
  /**
   * Whether `claim` keeps a job that cannot overlap from running twice itself (`canOverlap` of
   * `ClaimOptions`); a store that leaves it out does, as the contract always asked. `false`: the
   * scheduler holds the lock `scheduler:running:<job>` of `@leyyo/lock` for such a run instead
   * (the lock store the application attaches, `locks.attach(...)` or a setup such as `LockRecords`), and passes `canOverlap: true`.
   * `true` for the memory store; `false` for `@leyyo/scheduler-records`.
   */
  readonly hasOverlapCheck?: boolean;
  /** Resolves what the store is plugged into and checks it; called once at start. */
  open(): Promise<void>;
  /**
   * Inserts the run's record (`running`) unless its `runId` is taken (`taken`). With
   * `canOverlap: false` and another `running` run of the job with a fresh heartbeat, the record
   * is `skipped` (`overlap`) instead. Atomic also across run ids: of two pods that claim two runs
   * of a job that cannot overlap at the same time, exactly one gets `claimed`. A store with
   * `hasOverlapCheck: false` only inserts: the scheduler passes it `canOverlap: true` and keeps
   * the overlap with a lock of `@leyyo/lock`.
   */
  claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome>;
  /**
   * Writes the record again: the heartbeat, the progress, the end. A record the store holds as
   * ended already (not `running`) stays as it is, so a late heartbeat never turns a finished run
   * back to `running`.
   */
  update(record: RunRecord): Promise<void>;
  /**
   * Closes the run of a dead pod: writes `record` (ended: `abandoned`, or `taken-over`) only while the stored run is
   * still `running` with the heartbeat `record` carries (its `startedAt` without one), as one
   * compare-and-set; `true` when this call wrote it. A heartbeat written since (the pod is alive
   * after all) or another pod that closed it first keeps the stored record, and the call answers
   * `false`, so of the pods that read a dead run one closes it and logs it. A store without it gets
   * `findRun` and `update`, where two pods that read the run at once may both close it.
   */
  abandon?(record: RunRecord): Promise<boolean>;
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
  /**
   * Changes the control of a job by compare-and-set: reads it (`{}` when there is none), applies
   * `change` and writes the result only while the stored control is still the one read (its
   * revision or CAS); after a write between, it reads again and applies `change` to that, a few
   * times, then fails with `JobControlConflictError`. Answers the control written. The scheduler
   * writes every control through it; a store without it gets `findControl` and `setControl`, where
   * two pods that change one job at once may lose one of the changes.
   * @throws {JobControlConflictError} when the control kept changing between the read and the write.
   */
  changeControl?(job: string, change: (control: JobControl) => JobControl): Promise<JobControl>;
  /**
   * Claims a due timed change (`JobChange`) for this pod: `true` for the first claim of its id,
   * `false` when another pod has it. Atomic like `claim`: of the pods that read the change, one
   * applies it and the hooks hear `applied` once. A store without it lets every pod that reads a
   * due change apply it (the same result).
   */
  claimChange?(claim: ChangeClaim): Promise<boolean>;
  /**
   * The latest `scheduledAt` of the runs of a job its pattern started (trigger `schedule` or
   * `misfire`), skipped ones too, or `undefined`: where `misfirePolicy: 'run-once'` looks for a
   * missed time. A store without it cannot serve such a job.
   */
  lastScheduled?(job: string): Promise<Date | undefined>;
  /**
   * Removes the runs that started before the time, the claims of changes planned before it and
   * the marks of running runs whose last heartbeat is older (their pod died);
   * gives how many runs.
   */
  purge(before: Date): Promise<number>;
}

/** Options of `memorySchedulerStore(...)`. */
export interface MemorySchedulerStoreOptions {
  /**
   * The most runs kept per job, besides the age of `purge`; 100 by default. Past it the oldest
   * ended runs (by `startedAt`) are dropped when a run is claimed or ends; a `running` run is
   * never dropped, so a job with more runs going at once keeps them all until they end.
   */
  readonly maxRunsPerJob?: number;
}

/** How many runs per job the memory store keeps by default. */
export const DEFAULT_MAX_RUNS_PER_JOB = 100;

/**
 * The store of a single process, in memory: the default, for one pod and for tests. Every pod
 * keeps its own runs, and loses them on restart. It keeps at most `maxRunsPerJob` runs per job,
 * also while a hook keeps the history (that receiver has its own copy): the cap protects the
 * memory of the pod.
 */
class MemorySchedulerStore implements SchedulerStore {
  readonly name = 'memory';
  readonly isShared = false;
  /** One process: the claim sees every run of the job, no lock is needed. */
  readonly hasOverlapCheck = true;
  private readonly _runs = new Map<string, RunRecord>();
  /** The run ids of each job, in the order they were added. */
  private readonly _jobRuns = new Map<string, Set<string>>();
  private readonly _maxRunsPerJob: number;

  constructor(maxRunsPerJob: number) {
    this._maxRunsPerJob = maxRunsPerJob;
  }
  private readonly _controls = new Map<string, JobControl>();
  private readonly _claims = new Map<string, Date>();

  open(): Promise<void> {
    return Promise.resolve();
  }

  claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    if (this._runs.has(record.runId)) {
      return Promise.resolve('taken');
    }
    if (!options.canOverlap && this._isRunning(record.job, options.staleBefore)) {
      this._add({
        ...record,
        status: 'skipped',
        skipReason: 'overlap',
        finishedAt: record.startedAt,
        durationMs: 0,
      });
      return Promise.resolve('overlap');
    }
    this._add(record);
    return Promise.resolve('claimed');
  }

  update(record: RunRecord): Promise<void> {
    const stored = this._runs.get(record.runId);
    if (stored === undefined) {
      this._add(record);
    } else if (stored.status === 'running') {
      this._runs.set(record.runId, record);
      if (record.status !== 'running') {
        // An ended run may be dropped now: the job may be over the cap since its runs overlapped.
        this._cap(record.job);
      }
    }
    return Promise.resolve();
  }

  abandon(record: RunRecord): Promise<boolean> {
    // One process, no await between the read and the write: nothing comes between.
    const stored = this._runs.get(record.runId);
    if (
      stored?.status !== 'running' ||
      (stored.heartbeatAt ?? stored.startedAt).getTime() !==
        (record.heartbeatAt ?? record.startedAt).getTime()
    ) {
      return Promise.resolve(false);
    }
    this._runs.set(record.runId, record);
    this._cap(record.job);
    return Promise.resolve(true);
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

  changeControl(job: string, change: (control: JobControl) => JobControl): Promise<JobControl> {
    // One process, no await between the read and the write: nothing comes between.
    const next = change(this._controls.get(job) ?? {});
    this._controls.set(job, next);
    return Promise.resolve(next);
  }

  claimChange(claim: ChangeClaim): Promise<boolean> {
    if (this._claims.has(claim.claimId)) {
      return Promise.resolve(false);
    }
    this._claims.set(claim.claimId, claim.at);
    return Promise.resolve(true);
  }

  lastScheduled(job: string): Promise<Date | undefined> {
    let last: Date | undefined;
    for (const r of this._runs.values()) {
      if (
        r.job === job &&
        (r.trigger === 'schedule' || r.trigger === 'misfire') &&
        (last === undefined || r.scheduledAt > last)
      ) {
        last = r.scheduledAt;
      }
    }
    return Promise.resolve(last);
  }

  purge(before: Date): Promise<number> {
    for (const [claimId, at] of this._claims) {
      if (at < before) {
        this._claims.delete(claimId);
      }
    }
    let count = 0;
    for (const record of this._runs.values()) {
      if (record.startedAt < before) {
        this._remove(record);
        count++;
      }
    }
    return Promise.resolve(count);
  }

  /** Adds a new record and drops the oldest ended runs of its job past the cap. */
  private _add(record: RunRecord): void {
    this._runs.set(record.runId, record);
    let ids = this._jobRuns.get(record.job);
    if (ids === undefined) {
      ids = new Set();
      this._jobRuns.set(record.job, ids);
    }
    ids.add(record.runId);
    this._cap(record.job);
  }

  /**
   * Drops the oldest ended runs of a job (by `startedAt`; of two started in the same millisecond,
   * the one added first) until it has at most `maxRunsPerJob`; `running` runs stay.
   */
  private _cap(job: string): void {
    const ids = this._jobRuns.get(job);
    if (ids === undefined || ids.size <= this._maxRunsPerJob) {
      return;
    }
    const ended: RunRecord[] = [];
    for (const runId of ids) {
      const record = this._runs.get(runId);
      if (record !== undefined && record.status !== 'running') {
        ended.push(record);
      }
    }
    // Stable sort: the order of adding decides between equal times.
    ended.sort((a, b) => a.startedAt.getTime() - b.startedAt.getTime());
    const excess = Math.min(ids.size - this._maxRunsPerJob, ended.length);
    for (const record of ended.slice(0, excess)) {
      this._remove(record);
    }
  }

  private _remove(record: RunRecord): void {
    this._runs.delete(record.runId);
    const ids = this._jobRuns.get(record.job);
    if (ids !== undefined) {
      ids.delete(record.runId);
      if (ids.size === 0) {
        this._jobRuns.delete(record.job);
      }
    }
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

/**
 * A new store in memory: runs and controls of this process only, for one pod and for tests.
 * @throws {DeveloperError} `leyyo.scheduler.invalid-options` when `maxRunsPerJob` is not a
 * positive integer.
 */
export function memorySchedulerStore(options: MemorySchedulerStoreOptions = {}): SchedulerStore {
  const maxRunsPerJob = options.maxRunsPerJob ?? DEFAULT_MAX_RUNS_PER_JOB;
  if (!(Number.isSafeInteger(maxRunsPerJob) && maxRunsPerJob > 0)) {
    throw new DeveloperError(
      'leyyo.scheduler.invalid-options',
      'maxRunsPerJob must be a positive integer',
      {
        option: 'maxRunsPerJob',
        value: maxRunsPerJob,
        hint: 'maxRunsPerJob is the count of runs the memory store keeps per job; zero, negative and fractional values have no meaning.',
        fix: "schedulers.attachMemory('main', { maxRunsPerJob: 100 }), or leave it out for the default.",
      },
    );
  }
  return new MemorySchedulerStore(maxRunsPerJob);
}
