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

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/scheduler-mono

Scheduled jobs of the Leyyo platform for Node.js. A job is a class with `@Scheduler`; a timing
provider says when it is due. On its own the scheduler runs the jobs in the process; a plugged-in
store (SQL or document) adds one run per scheduled time across pods and a shared history, a broker adds events and
commands, HTTP adds a run hook and the endpoints of the remote control. A hook
(`scheduler.hook(...)`) tells a server of your own what the jobs do and takes its commands back
(`docs/hooks.md` of leyyo/common-mono). Each workspace versions on its own. The design is in
`docs/design.md`.

| Workspace | Folder                 | Package                      | What it is                                                                     |
| --------- | ---------------------- | ---------------------------- | ------------------------------------------------------------------------------ |
| base      | `workspaces/base`      | `@leyyo/scheduler`           | the scheduler base                                                             |
| testing   | `workspaces/testing`   | `@leyyo/scheduler-testing`   | the shared provider and store tests, on Vitest; a dev dependency of tests only |
| croner    | `workspaces/croner`    | `@leyyo/scheduler-croner`    | the timing provider on croner                                                  |
| node-cron | `workspaces/node-cron` | `@leyyo/scheduler-node-cron` | the timing provider on node-cron                                               |
| sql       | `workspaces/sql`       | `@leyyo/scheduler-sql`       | the store on a connection of `@leyyo/sql`                                      |
| broker    | `workspaces/broker`    | `@leyyo/scheduler-broker`    | run events and commands on a broker                                            |
| http      | `workspaces/http`      | `@leyyo/scheduler-http`      | the HTTP run hook and the remote control endpoints                             |
| document  | `workspaces/document`  | `@leyyo/scheduler-document`  | the store on a store of `@leyyo/document`                                      |
| k8s       | `workspaces/k8s`       | `@leyyo/scheduler-k8s`       | the Kubernetes CronJob provider, the one job mode                              |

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
