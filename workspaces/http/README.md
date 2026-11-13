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

░██         ░██      ░██
░██         ░██      ░██
░████████░████████░████████░████████
░██    ░██  ░██      ░██   ░██    ░██
░██    ░██  ░██      ░██   ░██    ░██
░██    ░██  ░██      ░██   ░███   ░██
░██    ░██   ░████    ░████░██░█████
                           ░██
                           ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 http

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/scheduler-http

The HTTP plug of `@leyyo/scheduler`: the endpoints of the remote control (`SchedulerApi`), opened
only when the setup asks for them, and a hook that sends every run to a service of your own.

```ts
import { HttpClient } from '@leyyo/http';
import { scheduler } from '@leyyo/scheduler';
import { CronerProvider } from '@leyyo/scheduler-croner';
import { httpSchedulerApi, httpSchedulerNotifier } from '@leyyo/scheduler-http';

CronerProvider.create()
  .scheduler({ extensions: [httpSchedulerApi()] }) // opens /{service}/leyyo/scheduler/...
  .attach();
new HttpClient({ name: 'panel', baseUrl: panelUrl, timeoutMs: 3000 }).attach();
scheduler.hook(httpSchedulerNotifier('panel'));
```

Every endpoint runs through `scheduler.commands` (`SchedulerCommands`), the same path as the
command channels of a transport and the broker plug.

| Endpoint (`SchedulerApi`, under the context path)       | Answer                                       |
| ------------------------------------------------------- | -------------------------------------------- |
| `GET /leyyo/scheduler/jobs`                             | every job with its state                     |
| `GET /leyyo/scheduler/jobs/:job`                        | the job's declaration, control, last run     |
| `GET /leyyo/scheduler/jobs/:job/runs?limit&offset`      | its runs, newest first (`pag`)               |
| `POST /leyyo/scheduler/jobs/:job/trigger`               | 202 `{ runId }`; `payload`, `isDryRun`, `by` |
| `POST /leyyo/scheduler/jobs/:job/pause`                 | 204; `reason`, `from?`, `until?`, `by?`      |
| `POST /leyyo/scheduler/jobs/:job/resume`                | 204; `by?`                                   |
| `POST /leyyo/scheduler/jobs/:job/enable`, `.../disable` | 204; `reason?`, `by?`                        |
| `POST /leyyo/scheduler/jobs/:job/changes`               | 204; `id`, `action`, `at`, `reason?`, `by?`  |
| `DELETE /leyyo/scheduler/jobs/:job/changes/:changeId`   | 204                                          |
| `POST /leyyo/scheduler/runs/:runId/cancel`              | 204; 409 when it is not running on this pod  |
| `POST /leyyo/scheduler/runs/:runId/clear`               | the run, now `abandoned`                     |
| `POST /leyyo/scheduler/stop-all`, `.../start-all`       | 204; `reason?`, `by?`                        |
| `GET /leyyo/scheduler/events?job`                       | the runs live, as server-sent events         |

`:job` is the job's identity, its class's FQN. Another service calls these endpoints with
`@Remote`, extending `SchedulerApi`.

`/events` is the live view of a panel (`@EventStream` of `@leyyo/common-http`): first the newest
run of every job (`state`), then each change of the newest runs (`started`, `progressed`,
`finished`), `SchedulerRunEvent { id, type, run }`. The changes are read from the store every
`eventPollMs` while a client listens (`httpSchedulerApi({ eventPollMs: 2000 })`), so the runs of
every pod come, with the progress of their last heartbeat. A client that connects again gets what
it missed when it lands on the same pod (the last 200 events), the state again otherwise; the
remote of `@leyyo/http` does that on its own (`for await (const e of api.events({ job }))`).

**Changed on 2026-11-08:** the endpoints moved from `/scheduler/...` to `/leyyo/scheduler/...`
(every endpoint Leyyo defines is under `/leyyo/`); a caller with `@Remote` gets the new paths by
updating the package. `resume` takes `ResumeJobInput` (with `by`). `httpSchedulerNotifier` is a
hook now: attach it with `scheduler.hook(...)`, the `.scheduler({ notifiers })` option is gone.

## Hooks

`httpSchedulerNotifier(client)` is a `SchedulerHook` that sends only the start and the end of each
run. To send every event of the scheduler (and take its commands), attach the HTTP hook transport
of `@leyyo/http` instead: `scheduler.hook(transport)`; its receiver serves `/leyyo/hooks/{channel}`
(`docs/hooks.md` of leyyo/common-mono).

## A service of your own

A panel or a central manager that receives the runs of other services serves `SchedulerRunsApi`
(`POST /scheduler-runs`, body `{ event: 'started' | 'finished', run }`), and points each service's
`httpSchedulerNotifier` at itself:

```ts
@Controller()
class RunsController extends SchedulerRunsApi {
  override async receive(input: RunEventInput): Promise<void> {
    // store input.run, alert on input.run.status === 'failed', ...
  }
}
```

The HTTP client is given by the name it was attached under (`httpClients` of `@leyyo/http`), as a
token of it or as itself; an unknown name stops the start. A failed
notification is only logged.
