import {
  SchedulerProvider,
  SchedulerSetup,
  type SchedulerOptions,
  type SchedulerSetupOptions,
} from '@leyyo/scheduler';

/** A timing provider that times nothing: the tests trigger the jobs by hand. */
export class FakeTiming extends SchedulerProvider<undefined> {
  readonly native = undefined;

  static create(): SchedulerSetup<FakeTiming> {
    return new SchedulerSetup<FakeTiming, SchedulerSetupOptions>(
      undefined,
      (o) => new FakeTiming(o.scheduler),
    );
  }

  protected constructor(options: SchedulerOptions | undefined) {
    super('fake', undefined, options);
  }

  check(): void {
    // Times nothing.
  }

  addJob(): void {
    // Times nothing.
  }

  start(): void {
    // Times nothing.
  }

  stop(): void {
    // Times nothing.
  }
}
