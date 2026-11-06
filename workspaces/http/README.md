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
only when the setup asks for them, and a notifier that sends every run to a service of your own.

```ts
import { HttpClient } from '@leyyo/http';
import { CronerProvider } from '@leyyo/scheduler-croner';
import { httpSchedulerApi, httpSchedulerNotifier } from '@leyyo/scheduler-http';

CronerProvider.create()
  .scheduler({
    extensions: [httpSchedulerApi()], // opens /{service}/scheduler/...
    notifiers: [httpSchedulerNotifier(new HttpClient({ baseUrl: panelUrl, timeoutMs: 3000 }))],
  })
  .attach();
```

| Endpoint (`SchedulerApi`, under the context path) | Answer                                 |
| ------------------------------------------------- | -------------------------------------- |
| `GET /scheduler/jobs`                             | every job with its state               |
| `GET /scheduler/jobs/:job`                        | the job's declaration, pause, last run |
| `GET /scheduler/jobs/:job/runs?limit&offset`      | its runs, newest first (`pag`)         |
| `POST /scheduler/jobs/:job/trigger`               | 202 `{ runId }`; `payload`, `isDryRun` |
| `POST /scheduler/jobs/:job/pause`                 | 204; `reason`, `until?`, `by?`         |
| `POST /scheduler/jobs/:job/resume`                | 204                                    |
| `POST /scheduler/runs/:runId/clear`               | the run, now `abandoned`               |

`:job` is the job's identity, its class's FQN. Another service calls these endpoints with
`@Remote`, extending `SchedulerApi`.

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

The HTTP client is given as itself or a token; HTTP clients have no pool of names. A failed
notification is only logged.
