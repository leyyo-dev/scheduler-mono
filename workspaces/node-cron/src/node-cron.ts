import nodeCron, { type NodeCron, type ScheduledTask, type TaskOptions } from 'node-cron';
import { DeveloperError, logger, type ProviderFactory } from '@leyyo/core';
import {
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerProviderJob,
  type SchedulerSetupOptions,
} from '@leyyo/scheduler';

const log = logger.named('leyyo.scheduler.NodeCronProvider');

/** node-cron's options that Leyyo owns; given ones are overridden and warned about. */
const OWNED: readonly (keyof TaskOptions)[] = [
  'timezone',
  'name',
  'noOverlap',
  'distributed',
  'runCoordinator',
  'distributedLease',
  'logger',
];

const MINUTE_MS = 60_000;
/**
 * How far back `lastDue` and ahead `nextDue` look: node-cron has no previous times and tells the
 * next one only from now, so they are walked minute by minute.
 */
const LOOK_SPAN_MS = 31 * 24 * 60 * MINUTE_MS;

/** Options a node-cron setup collects. */
export interface NodeCronSetupOptions extends SchedulerSetupOptions {
  readonly nodeCron?: TaskOptions;
}

/** The setup of `NodeCronProvider`. */
export class NodeCronSetup extends SchedulerSetup<NodeCronProvider, NodeCronSetupOptions> {
  /**
   * node-cron's own options, for every task (`maxRandomDelay`, `missedExecutionTolerance`...).
   * `timezone`, `name`, `noOverlap`, the distributed ones and `logger` are Leyyo's and are
   * overridden: overlap and the one run across pods are the scheduler's, logs go to Leyyo's logger.
   */
  nodeCron(options: TaskOptions): this {
    return this.set('nodeCron', options);
  }
}

/**
 * Times the jobs of `@leyyo/scheduler` in the process with node-cron:
 * `NodeCronProvider.create().nodeCron({ ... }).scheduler({ store }).attach()`. Patterns
 * may have seconds (6 fields). `native` is node-cron itself; `tasks` holds the task of each job.
 */
export class NodeCronProvider extends SchedulerProvider<NodeCron> {
  readonly native: NodeCron = nodeCron;
  private readonly _tasks = new Map<string, ScheduledTask>();
  private readonly _jobs: SchedulerProviderJob[] = [];
  private readonly _options: TaskOptions;

  /** The setup of a node-cron provider: `.nodeCron(...)`, `.scheduler(...)`, `.attach()`. */
  static create(name?: string): NodeCronSetup {
    const factory: ProviderFactory<NodeCronProvider, NodeCronSetupOptions> = (o, n) =>
      new NodeCronProvider(n, o);
    return new NodeCronSetup(name, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<NodeCronSetupOptions>) {
    super('node-cron', name, options.scheduler);
    const given = OWNED.filter((key) => options.nodeCron?.[key] !== undefined);
    if (given.length > 0) {
      log.warn('node-cron options are overridden by the leyyo scheduler', { options: given });
    }
    this._options = {
      ...Object.fromEntries(
        Object.entries(options.nodeCron ?? {}).filter(
          ([key]) => !OWNED.includes(key as keyof TaskOptions),
        ),
      ),
      noOverlap: false,
      logger: {
        info: (message) => {
          log.debug(message);
        },
        warn: (message) => {
          log.warn(message);
        },
        error: (message, e) => {
          log.error(typeof message === 'string' ? message : 'node-cron error', e ?? message);
        },
        debug: (message) => {
          log.debug(typeof message === 'string' ? message : message.message);
        },
      },
    };
  }

  /** The node-cron task of each job, by the job's identity; filled by `start`. */
  get tasks(): ReadonlyMap<string, ScheduledTask> {
    return this._tasks;
  }

  /**
   * Checks a pattern with node-cron.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-pattern`.
   */
  check(pattern: string, timezone: string): void {
    const result = nodeCron.validateDetailed(pattern);
    if (!result.valid) {
      throw new DeveloperError(
        'leyyo.scheduler.invalid-pattern',
        `Invalid cron pattern: ${pattern}`,
        {
          pattern,
          timezone,
          fields: result.errors.map((e) => e.field),
          hint: 'node-cron reads the pattern of @Scheduler at start; a pattern it cannot parse would never be due. The fields param names the parts it refused.',
          fix: "Give a cron pattern of 5 or 6 fields: @Scheduler({ pattern: '0 3 * * *' }) runs at 03:00 every day.",
        },
      );
    }
  }

  /**
   * The latest time of the pattern after `after` and at or before `before`; for
   * `misfirePolicy: 'run-once'`. node-cron gives no previous times, so the minutes are walked back
   * from `before`, at most 31 days: an older missed time is not found.
   */
  override lastDue(pattern: string, timezone: string, after: Date, before: Date): Date | undefined {
    const seconds = [...nodeCron.parse(pattern).second].sort((a, b) => b - a);
    const task = nodeCron.createTask(pattern, () => undefined, { timezone });
    try {
      const end = before.getTime();
      const start = Math.max(after.getTime(), end - LOOK_SPAN_MS);
      for (
        let minute = Math.floor(end / MINUTE_MS) * MINUTE_MS;
        minute > start - MINUTE_MS;
        minute -= MINUTE_MS
      ) {
        // Within a minute whose other fields match, every second of the pattern matches.
        const candidates = seconds
          .map((second) => minute + second * 1000)
          .filter((at) => at <= end && at > after.getTime());
        const first = candidates[0];
        if (first !== undefined && task.match(new Date(first))) {
          return new Date(first);
        }
      }
      return undefined;
    } finally {
      void task.destroy();
    }
  }

  /**
   * The first time of the pattern after `after`; for the preload of a lazy job. node-cron tells the
   * next time only from now, so the minutes are walked forward from `after`, at most 31 days: a
   * later time is not found, and the job is then imported when a run is claimed.
   */
  override nextDue(pattern: string, timezone: string, after: Date): Date | undefined {
    const seconds = [...nodeCron.parse(pattern).second].sort((a, b) => a - b);
    const task = nodeCron.createTask(pattern, () => undefined, { timezone });
    try {
      const start = after.getTime();
      for (
        let minute = Math.floor(start / MINUTE_MS) * MINUTE_MS;
        minute <= start + LOOK_SPAN_MS;
        minute += MINUTE_MS
      ) {
        // Within a minute whose other fields match, every second of the pattern matches.
        const first = seconds.map((second) => minute + second * 1000).find((at) => at > start);
        if (first !== undefined && task.match(new Date(first))) {
          return new Date(first);
        }
      }
      return undefined;
    } finally {
      void task.destroy();
    }
  }

  /** Whether `at`, cut to the second, is a time of the pattern, with node-cron's `match`; for a tick. */
  override matches(pattern: string, timezone: string, at: Date): boolean {
    const task = nodeCron.createTask(pattern, () => undefined, { timezone });
    try {
      return task.match(new Date(Math.floor(at.getTime() / 1000) * 1000));
    } finally {
      void task.destroy();
    }
  }

  /** Adds a job; it is timed from `start`. */
  addJob(job: SchedulerProviderJob): void {
    this._jobs.push(job);
  }

  /** Creates and starts a node-cron task for every job. */
  start(): void {
    for (const job of this._jobs) {
      // node-cron gives the time of the pattern as `date`.
      const task = nodeCron.createTask(
        job.pattern,
        (context) => {
          job.due(context.date);
        },
        { ...this._options, timezone: job.timezone, name: job.id },
      );
      void task.start();
      this._tasks.set(job.id, task);
    }
  }

  /** Destroys every task; none is due after it. */
  stop(): void {
    for (const task of this._tasks.values()) {
      void task.destroy();
    }
    this._tasks.clear();
  }
}
