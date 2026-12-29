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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_Components for scheduling recurring jobs with cron and other scheduling mechanisms._

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/scheduler-mono

Scheduled jobs of the Leyyo platform for Node.js. A job is a class with `@Scheduler`; a timing
provider says when it is due. On its own the scheduler runs the jobs in the process; a plugged-in
store (`@leyyo/scheduler-records`, on any record store) adds one run per scheduled time across pods and a shared history, a broker adds events and
commands, HTTP adds a run hook and the endpoints of the remote control. A hook
(`scheduler.hook(...)`) tells a server of your own what the jobs do and takes its commands back
(`docs/hooks.md` of leyyo/common-mono). Each workspace versions on its own. The design is in
`docs/design.md`.

| Workspace                                                                               | Package                                                                                  | What it is                                                                     |
| --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| [base](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/base)           | [`@leyyo/scheduler`](https://www.npmjs.com/package/@leyyo/scheduler)                     | the scheduler base                                                             |
| [testing](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/testing)     | [`@leyyo/scheduler-testing`](https://www.npmjs.com/package/@leyyo/scheduler-testing)     | the shared provider and store tests, on Vitest; a dev dependency of tests only |
| [croner](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/croner)       | [`@leyyo/scheduler-croner`](https://www.npmjs.com/package/@leyyo/scheduler-croner)       | the timing provider on croner                                                  |
| [node-cron](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/node-cron) | [`@leyyo/scheduler-node-cron`](https://www.npmjs.com/package/@leyyo/scheduler-node-cron) | the timing provider on node-cron                                               |
| [records](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/records)     | [`@leyyo/scheduler-records`](https://www.npmjs.com/package/@leyyo/scheduler-records)     | the store on the system records of `@leyyo/record`                             |
| [broker](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/broker)       | [`@leyyo/scheduler-broker`](https://www.npmjs.com/package/@leyyo/scheduler-broker)       | run events and commands on a broker                                            |
| [http](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/http)           | [`@leyyo/scheduler-http`](https://www.npmjs.com/package/@leyyo/scheduler-http)           | the HTTP run hook and the remote control endpoints                             |
| [k8s](https://github.com/leyyo-dev/scheduler-mono/tree/main/workspaces/k8s)             | [`@leyyo/scheduler-k8s`](https://www.npmjs.com/package/@leyyo/scheduler-k8s)             | the Kubernetes CronJob provider, the one job mode                              |

## Commands

| Command                    | What it does                                                           |
| -------------------------- | ---------------------------------------------------------------------- |
| `npm run check`            | typecheck, lint, format check, knip and the tests                      |
| `npm run build`            | builds every workspace into its `dist/`                                |
| `npm test`                 | runs the tests                                                         |
| `npm run test:dist`        | runs the tests against the built `dist/` output                        |
| `npm run fix`              | formats and fixes lint problems                                        |
| `leyyo commit "<message>"` | commits everything, raising the version of every workspace when needed |
| `leyyo publish`            | pushes, tests, builds and publishes every workspace the registry lacks |
