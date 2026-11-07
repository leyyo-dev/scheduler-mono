<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                    ░██                        ░██          ░██
                    ░██                        ░██          ░██
 ░███████  ░███████ ░████████  ░███████  ░████████░██    ░██░██ ░███████ ░██░████
░██       ░██    ░██░██    ░██░██    ░██░██    ░██░██    ░██░██░██    ░██░███
 ░███████ ░██       ░██    ░██░█████████░██    ░██░██    ░██░██░█████████░██
       ░██░██    ░██░██    ░██░██       ░██   ░███░██   ░███░██░██       ░██
 ░███████  ░███████ ░██    ░██ ░███████  ░█████░██ ░█████░██░██ ░███████ ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 cron

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/scheduler

The scheduler base of the Leyyo platform for Node.js. A job is a class with `@Scheduler` that
extends `BaseScheduler`; a timing provider (`@leyyo/scheduler-croner`, `@leyyo/scheduler-node-cron`)
says when it is due. Each run is claimed in the store, runs in its own `cron` context, is recorded
and sent to the notifiers. Without a plugged-in store the runs are kept in memory.

```ts
import { BaseScheduler, Scheduler, type SchedulerContext } from '@leyyo/scheduler';

@Scheduler({ pattern: '0 3 * * *', onError: 'continue', description: 'Sends the due invoices' })
export class InvoiceScheduler extends BaseScheduler<{ sent: number }> {
  override async run(ctx: SchedulerContext): Promise<{ sent: number }> {
    let sent = 0;
    for (const [index, invoice] of invoices.entries()) {
      if (ctx.signal.aborted) break;
      ctx.setProgress({ current: index + 1, total: invoices.length, key: invoice.id });
      try {
        await send(invoice);
        sent++;
      } catch (e) {
        ctx.addError(e, { ref: invoice.id });
      }
    }
    return { sent };
  }
}
```

| Member of `scheduler`                           | What it does                                          |
| ----------------------------------------------- | ----------------------------------------------------- |
| `trigger(Job, { payload, isDryRun })`           | runs a job now: `{ runId, finished }`                 |
| `pause(Job, { reason, until? })`, `resume(Job)` | skips its scheduled and start runs, or ends the pause |
| `state(Job)`, `history(Job, { limit, offset })` | its declaration, pause and newest run; its runs       |
| `clear(runId)`                                  | a stuck run (no heartbeat) becomes `abandoned`        |

`SchedulerHost` mounts and starts the jobs when the application is ready and drains them at
shutdown. `@leyyo/scheduler/testing` has `schedulerTesting.run(Job)` and `schedulerSuite`, the tests
every timing provider passes. The design is in `docs/design.md` of the monorepo.

## Metrics

When the application has imported `@leyyo/app-infra`, `SchedulerHost` attaches `schedulerMetrics`,
which measures the runs on the metrics endpoint:

| Metric                           | Labels          |
| -------------------------------- | --------------- |
| `scheduler_runs_total`           | `job`, `status` |
| `scheduler_run_duration_seconds` | `job`           |
| `scheduler_run_errors_total`     | `job`, `name`   |

`job` is the job's id and `status` the final status of a run (`success`, `partial`, `failed`,
`timeout`, `skipped`, `interrupted`, `abandoned`). The duration and the errors (by class name,
those of `errorCount`) are measured for runs that were executed. Without `@leyyo/app-infra`
nothing is measured.
