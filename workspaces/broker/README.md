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

░██                        ░██
░██                        ░██
░████████ ░██░████░███████ ░██    ░██░███████ ░██░████
░██    ░██░███   ░██    ░██░██   ░██░██    ░██░███
░██    ░██░██    ░██    ░██░███████ ░█████████░██
░███   ░██░██    ░██    ░██░██   ░██░██       ░██
░██░█████ ░██     ░███████ ░██    ░██░███████ ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 broker
🟩 events

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/scheduler-broker

The broker plug of `@leyyo/scheduler`, on a broker of `@leyyo/broker` (any driver: Kafka, ...).
It publishes the start and the end of every run (a hook), and takes the commands of the remote
control, which it runs through `scheduler.commands` (`SchedulerCommands`), the same path as the
command channels of a hook transport and the HTTP endpoints.

```ts
import { scheduler } from '@leyyo/scheduler';
import { CronerProvider } from '@leyyo/scheduler-croner';
import { brokerSchedulerCommands, brokerSchedulerNotifier } from '@leyyo/scheduler-broker';

CronerProvider.create()
  .scheduler({ extensions: [brokerSchedulerCommands('events')] }) // a name, a token or the broker
  .attach();
scheduler.hook(brokerSchedulerNotifier('events'));
```

| Topic                         | Data                                                | Who takes it            |
| ----------------------------- | --------------------------------------------------- | ----------------------- |
| `scheduler.run-started`       | the run record and the service                      | your consumers          |
| `scheduler.run-finished`      | the run record and the service                      | your consumers          |
| `scheduler.trigger-job`       | `{ job, payload?, isDryRun?, by? }`                 | one pod of each service |
| `scheduler.clear-run`         | `{ runId }`                                         | one pod of each service |
| `scheduler.pause-job`         | `{ job, reason, from?, until?, by? }` (ISO times)   | every pod (a broadcast) |
| `scheduler.resume-job`        | `{ job, by? }`                                      | every pod (a broadcast) |
| `scheduler.enable-job`        | `{ job, reason?, by? }`                             | every pod (a broadcast) |
| `scheduler.disable-job`       | `{ job, reason?, by? }`                             | every pod (a broadcast) |
| `scheduler.schedule-change`   | `{ job, change: { id, action, at, reason?, by? } }` | every pod (a broadcast) |
| `scheduler.unschedule-change` | `{ job, changeId }`                                 | every pod (a broadcast) |
| `scheduler.cancel-run`        | `{ runId, reason?, by? }`                           | every pod (a broadcast) |
| `scheduler.stop-all`          | `{ reason?, by? }`                                  | every pod (a broadcast) |
| `scheduler.start-all`         | `{ by? }`                                           | every pod (a broadcast) |

Every command may also carry `service`, the service that runs it; a service runs a command only
when `service` is missing or equals its own name (`systemInfo.serviceName`), and skips any other.
Name it for `scheduler.stop-all`, `scheduler.start-all`, `scheduler.cancel-run` and
`scheduler.clear-run`, or every service on the topic runs them.

Events are keyed by the job, so the events of a job keep their order. A command names a job by
its FQN; a service that does not have the job (or a pod the run), skips it, and a malformed
command is dropped with a warning, never retried. A failed notification is only logged. With
`brokerSchedulerNotifier(ref, { keepsHistory: true })` (or `scheduler.hook(h, { keepsHistory: true
})`) the consumers keep the history and the store no longer removes runs older than 30 days.

## Hooks

`brokerSchedulerNotifier` is a `SchedulerHook` (attach it with `scheduler.hook(...)`; the
`.scheduler({ notifiers })` option is gone) and sends only the start and the end of runs, on the
topics above. The broker hook transport of `@leyyo/broker` sends every event of the scheduler on
`leyyo.scheduler.{event}` and takes its commands on `leyyo.scheduler.{command}`:
`scheduler.hook(transport)` (`docs/hooks.md` of leyyo/common-mono).
