import {
  SchedulerRecords,
  type RecordsSchedulerStore,
  type SchedulerRecordsOptions,
} from '@leyyo/scheduler-records';

let made = 0;

/**
 * A records store made through the setup of the package (its factory is internal, so the tests
 * run on the built package too), attached under a name of its own in `schedulers`: it never takes
 * `main`, which the tests attach themselves.
 */
export function recordsStoreOf(options: SchedulerRecordsOptions): RecordsSchedulerStore {
  made++;
  return SchedulerRecords.create(`records-test-${String(made)}`)
    .configure(options)
    .attach();
}
