import { DeveloperError, logger, type ProviderFactory } from '@leyyo/core';
import {
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerProviderJob,
  type SchedulerSetupOptions,
} from '@leyyo/scheduler';

const log = logger.named('leyyo.scheduler.K8sCronJobProvider');

/** The descriptors Kubernetes takes in place of the five fields. */
const DESCRIPTORS: ReadonlySet<string> = new Set([
  '@yearly',
  '@annually',
  '@monthly',
  '@weekly',
  '@daily',
  '@midnight',
  '@hourly',
]);

/** The five fields of a Kubernetes schedule: their range and the names they take. */
const FIELDS: readonly {
  readonly name: string;
  readonly min: number;
  readonly max: number;
  readonly names?: readonly string[];
}[] = [
  { name: 'minute', min: 0, max: 59 },
  { name: 'hour', min: 0, max: 23 },
  { name: 'day of month', min: 1, max: 31 },
  {
    name: 'month',
    min: 1,
    max: 12,
    names: ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'],
  },
  { name: 'day of week', min: 0, max: 6, names: ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'] },
];

/** The setup of `K8sCronJobProvider`: `.scheduler(...)`, `.attach()`. */
export class K8sCronJobSetup extends SchedulerSetup<K8sCronJobProvider> {}

/** One part of a field's list: `*`, `?`, a value or a range, with an optional step. */
const PART = /^(\*|\?|[0-9A-Za-z]+(?:-[0-9A-Za-z]+)?)(?:\/([0-9]+))?$/;

/**
 * Times nothing: Kubernetes does. Each job with a pattern becomes a CronJob that starts the
 * service's image in the one job mode (the task `scheduler.run-job` of this package), which runs
 * that job, records it and exits; the API pods time no job. `jobs` lists what the CronJobs are made
 * from (the pattern, the time zone), checked at start against the schedule syntax of Kubernetes:
 * five fields or a descriptor (`@daily`), no seconds.
 *
 * ```ts
 * SchedulerRecords.create().configure({ store: 'main' }).attach(); // the shared store of the runs
 * K8sCronJobProvider.create().attach();
 * ```
 */
export class K8sCronJobProvider extends SchedulerProvider<undefined> {
  readonly native = undefined;
  private readonly _jobs = new Map<string, SchedulerProviderJob>();

  /** The setup of the CronJob provider: `.scheduler(...)`, `.attach()`. */
  static create(name?: string): K8sCronJobSetup {
    const factory: ProviderFactory<K8sCronJobProvider, SchedulerSetupOptions> = (o, n) =>
      new K8sCronJobProvider(n, o);
    return new K8sCronJobSetup(name, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<SchedulerSetupOptions>) {
    super('k8s-cron-job', name, options.scheduler);
  }

  /**
   * The jobs with a pattern, as their CronJobs are made: identity (the FQN the one job mode
   * takes), pattern and time zone (the CronJob's `timeZone`). Filled when the scheduler starts.
   */
  get jobs(): readonly SchedulerProviderJob[] {
    return [...this._jobs.values()];
  }

  /**
   * Checks a pattern against the schedule syntax of Kubernetes: five fields (minute, hour, day of
   * month, month, day of week; lists, ranges, steps, `*`, `?`, month and day names) or a
   * descriptor. Seconds and a `TZ=` prefix are refused: the time zone is the CronJob's
   * `timeZone`.
   * @throws {DeveloperError} `leyyo.scheduler.invalid-pattern`.
   */
  check(pattern: string, timezone: string): void {
    const problem = this._problemOf(pattern.trim());
    if (problem !== undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.invalid-pattern',
        `Invalid Kubernetes schedule: ${pattern} (${problem})`,
        {
          pattern,
          timezone,
          problem,
          hint: 'A Kubernetes CronJob runs the job, so its pattern is the CronJob schedule: five fields or a descriptor such as @daily, never seconds; the time zone goes into timeZone, not into the schedule.',
          fix: "Give five fields: @Scheduler({ pattern: '0 3 * * *', timezone: 'Europe/Istanbul' }) runs at 03:00 every day.",
        },
      );
    }
  }

  /** Keeps the job for the CronJobs; nothing is timed in the process. */
  addJob(job: SchedulerProviderJob): void {
    this._jobs.set(job.id, job);
  }

  /** Times nothing: Kubernetes starts a pod per due time. */
  start(): void {
    log.debug('jobs are timed by Kubernetes CronJobs', { jobs: [...this._jobs.keys()] });
  }

  /** Nothing to stop. */
  stop(): void {
    // Kubernetes times the jobs.
  }

  /** What is wrong with a schedule, or `undefined`. */
  private _problemOf(pattern: string): string | undefined {
    if (pattern.startsWith('@')) {
      return DESCRIPTORS.has(pattern.toLowerCase()) ? undefined : `unknown descriptor ${pattern}`;
    }
    if (/^(CRON_)?TZ=/.test(pattern)) {
      return 'a time zone in the schedule';
    }
    const fields = pattern.split(/\s+/);
    if (fields.length !== FIELDS.length) {
      return `${String(fields.length)} fields, not ${String(FIELDS.length)}`;
    }
    for (const [index, field] of fields.entries()) {
      const spec = FIELDS[index];
      if (spec === undefined) {
        continue;
      }
      for (const part of field.split(',')) {
        const match = PART.exec(part);
        if (match === null || match[2] === '0') {
          return `the ${spec.name} ${field}`;
        }
        const [, range = ''] = match;
        if (range === '*' || range === '?') {
          continue;
        }
        for (const value of range.split('-')) {
          const number = /^[0-9]+$/.test(value)
            ? Number(value)
            : (spec.names?.indexOf(value.toUpperCase()) ?? -1) + spec.min;
          if (number < spec.min || number > spec.max) {
            return `the ${spec.name} ${field}`;
          }
        }
      }
    }
    return undefined;
  }
}
