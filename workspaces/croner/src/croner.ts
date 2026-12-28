import { Cron, type CronOptions } from 'croner';
import { DeveloperError, logger, MultipleError, type ProviderFactory } from '@leyyo/core';
import {
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerProviderJob,
  type SchedulerSetupOptions,
} from '@leyyo/scheduler';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('CronerProvider'));

/** croner's options that Leyyo owns; given ones are overridden and warned about. */
const OWNED: readonly (keyof CronOptions)[] = ['timezone', 'protect', 'paused', 'name', 'catch'];

/** Options a croner setup collects. */
export interface CronerSetupOptions extends SchedulerSetupOptions {
  readonly croner?: CronOptions;
}

/** The setup of `CronerProvider`. */
export class CronerSetup extends SchedulerSetup<CronerProvider, CronerSetupOptions> {
  /**
   * croner's own options, for every job (`startAt`, `stopAt`, `legacyMode`...). `timezone`,
   * `protect`, `paused`, `name` and `catch` are Leyyo's and are overridden.
   */
  croner(options: CronOptions): this {
    return this.set('croner', options);
  }
}

/**
 * Times the jobs of `@leyyo/scheduler` in the process with croner:
 * `CronerProvider.create().croner({ ... }).scheduler({ maxConcurrency: 4 }).attach()`. Patterns
 * may have seconds (6 fields). `native` holds the croner job of each job, by the job's identity.
 */
export class CronerProvider extends SchedulerProvider<ReadonlyMap<string, Cron>> {
  private readonly _crons = new Map<string, Cron>();
  private readonly _jobs: SchedulerProviderJob[] = [];
  private readonly _options: CronOptions;

  /** The setup of a croner provider: `.croner(...)`, `.scheduler(...)`, `.attach()`. */
  static create(name?: string): CronerSetup {
    const factory: ProviderFactory<CronerProvider, CronerSetupOptions> = (o, n) =>
      new CronerProvider(n, o);
    return new CronerSetup(name, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<CronerSetupOptions>) {
    super('croner', name, options.scheduler);
    const given = OWNED.filter((key) => options.croner?.[key] !== undefined);
    if (given.length > 0) {
      log.warn('croner options are overridden by the leyyo scheduler', { options: given });
    }
    this._options = Object.fromEntries(
      Object.entries(options.croner ?? {}).filter(
        ([key]) => !OWNED.includes(key as keyof CronOptions),
      ),
    );
  }

  /** The croner job of each job, by the job's identity; filled by `start`. */
  get native(): ReadonlyMap<string, Cron> {
    return this._crons;
  }

  /**
   * Checks a pattern with croner.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-pattern`.
   */
  check(pattern: string, timezone: string): void {
    try {
      new Cron(pattern, { ...this._options, timezone, paused: true }).stop();
    } catch (e) {
      throw DeveloperError.from(e, `Invalid cron pattern: ${pattern}`, {
        $code: 'leyyo.scheduler.invalid-pattern',
        pattern,
        timezone,
        hint: 'croner reads the pattern of @Scheduler at start; a pattern it cannot parse would never be due.',
        fix: "Give a cron pattern of 5 or 6 fields: @Scheduler({ pattern: '0 3 * * *' }) runs at 03:00 every day.",
      });
    }
  }

  /**
   * The latest time of the pattern after `after` and at or before `before`, with croner's
   * `previousRuns`; for `misfirePolicy: 'run-once'`.
   */
  override lastDue(pattern: string, timezone: string, after: Date, before: Date): Date | undefined {
    const cron = new Cron(pattern, { ...this._options, timezone, paused: true });
    try {
      // croner looks before a time cut to the second, without it: a second later takes it in.
      const reference = new Date(Math.floor(before.getTime() / 1000) * 1000 + 1000);
      const [last] = cron.previousRuns(1, reference);
      return last !== undefined && last > after ? last : undefined;
    } finally {
      cron.stop();
    }
  }

  /** The first time of the pattern after `after`, with croner's `nextRun`; for the preload of a lazy job. */
  override nextDue(pattern: string, timezone: string, after: Date): Date | undefined {
    const cron = new Cron(pattern, { ...this._options, timezone, paused: true });
    try {
      return cron.nextRun(after) ?? undefined;
    } finally {
      cron.stop();
    }
  }

  /** Whether `at`, cut to the second, is a time of the pattern, with croner's `match`; for a tick. */
  override matches(pattern: string, timezone: string, at: Date): boolean {
    const cron = new Cron(pattern, { ...this._options, timezone, paused: true });
    try {
      return cron.match(new Date(Math.floor(at.getTime() / 1000) * 1000));
    } finally {
      cron.stop();
    }
  }

  /** Adds a job; it is timed from `start`. */
  addJob(job: SchedulerProviderJob): void {
    this._jobs.push(job);
  }

  /** Starts a croner job for every job. */
  start(): void {
    for (const job of this._jobs) {
      // croner calls back with the time of the call; the time of the pattern is the run it
      // planned, read before each call.
      let planned: Date | null = null;
      const cron = new Cron(
        job.pattern,
        { ...this._options, timezone: job.timezone, protect: false, catch: false, paused: true },
        (self) => {
          const at = planned ?? new Date();
          planned = self.nextRun();
          job.due(at);
        },
      );
      this._crons.set(job.id, cron);
      planned = cron.nextRun();
      cron.resume();
    }
  }

  /** Stops every croner job; none is due after it. */
  stop(): void {
    const failures: unknown[] = [];
    for (const [id, cron] of this._crons) {
      try {
        cron.stop();
        this._crons.delete(id);
      } catch (e) {
        failures.push(e);
      }
    }
    if (failures.length > 0) {
      throw MultipleError.of(failures, 'Some Croner timers could not be stopped');
    }
  }
}
