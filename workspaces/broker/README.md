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
It publishes the start and the end of every run, and takes the commands of the remote control.

```ts
import { CronerProvider } from '@leyyo/scheduler-croner';
import { brokerSchedulerCommands, brokerSchedulerNotifier } from '@leyyo/scheduler-broker';

CronerProvider.create()
  .scheduler({
    notifiers: [brokerSchedulerNotifier('events')], // a name, a token or the broker itself
    extensions: [brokerSchedulerCommands('events')],
  })
  .attach();
```

| Topic                    | Data                                         | Who takes it            |
| ------------------------ | -------------------------------------------- | ----------------------- |
| `scheduler.run-started`  | the run record and the service               | your consumers          |
| `scheduler.run-finished` | the run record and the service               | your consumers          |
| `scheduler.trigger-job`  | `{ job, payload?, isDryRun? }`               | one pod of each service |
| `scheduler.clear-run`    | `{ runId }`                                  | one pod of each service |
| `scheduler.pause-job`    | `{ job, reason, until?, by? }` (`until` ISO) | every pod (a broadcast) |
| `scheduler.resume-job`   | `{ job }`                                    | every pod (a broadcast) |

Events are keyed by the job, so the events of a job keep their order. A command names a job by
its FQN; a service that does not have the job (or the run) skips it, and a malformed command is
dropped with a warning, never retried. A failed notification is only logged. With
`brokerSchedulerNotifier(ref, { keepsHistory: true })` the consumers keep the history and the
store no longer removes runs older than 30 days.
