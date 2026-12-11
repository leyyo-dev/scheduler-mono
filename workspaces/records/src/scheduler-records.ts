import { DeveloperError } from '@leyyo/core';
import { schedulers } from '@leyyo/scheduler';
import {
  recordsSchedulerStore,
  type RecordsSchedulerStore,
  type RecordsSchedulerStoreOptions,
} from './records-scheduler-store.ts';

/** Where the scheduler keeps its runs and controls on the system records of `@leyyo/record`. */
export interface SchedulerRecordsOptions extends Omit<RecordsSchedulerStoreOptions, 'store'> {
  /** The record store the records live in, by name (`recordStores.get(store)`). */
  readonly store: string;
}

/**
 * The setup of the scheduler's store on the system records of `@leyyo/record`:
 * `SchedulerRecords.create().configure({ store: 'main' }).attach()`; the scheduler reads the store
 * `main` of `schedulers`. The collections `scheduler.runs` and `scheduler.controls` are made by the
 * schema step `records.scheduler.{store}` (`leyyo run core.schema`); in development and test the
 * start does.
 */
export class SchedulerRecords {
  private _options: SchedulerRecordsOptions | undefined;

  private constructor(private readonly _name: string) {}

  /** Starts the setup of the scheduler store of a name (`main` by default). */
  static create(name = 'main'): SchedulerRecords {
    return new SchedulerRecords(name);
  }

  /**
   * Names the record store and the tuning of the collections.
   * @throws {DeveloperError} `leyyo.scheduler.records.configured` when called twice.
   */
  configure(options: SchedulerRecordsOptions): this {
    if (this._options !== undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.records.configured',
        `The scheduler store ${this._name} is configured`,
        {
          name: this._name,
          fix: 'Call configure once per setup.',
        },
      );
    }
    this._options = options;
    return this;
  }

  /**
   * Adds the store to `schedulers`; the record store is found when the scheduler opens.
   * @returns The store, with `planSchema()` and the rest of `RecordsSchedulerStore`, no cast.
   * @throws {DeveloperError} `leyyo.scheduler.records.not-configured` without `configure`, and the
   * errors of `schedulers.attach`.
   */
  attach(): RecordsSchedulerStore {
    const options = this._options;
    if (options === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.records.not-configured',
        `The scheduler store ${this._name} names no record store`,
        {
          name: this._name,
          fix: `SchedulerRecords.create('${this._name}').configure({ store: 'main' }).attach()`,
        },
      );
    }
    const store = recordsSchedulerStore(options);
    schedulers.attach(this._name, store);
    return store;
  }
}
