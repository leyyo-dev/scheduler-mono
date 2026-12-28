# leyyo/scheduler-mono design

Status: built; every package of this design exists (designed 2026-11-06). Open questions are listed
at the end. The later phases are in `docs/todo.md` of leyyo/common-mono.

## 1. Goal and scope

Scheduled jobs for Leyyo services: a job is a class, its schedule a decorator, and the scheduler
runs it in a `cron` context.

The base is abstract and stands on its own. Everything else is plugged in, and each plug adds a
capability:

| Plugged in       | What it adds                                                                                                     | Without it                                                 |
| ---------------- | ---------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| nothing          | jobs run on their pattern in the process; the last state is kept in memory                                       | —                                                          |
| a store (db)     | one run per scheduled time across pods (claim); a shared, durable run history; a durable remote control (pauses) | every pod runs every job; history in the pod's memory only |
| a broker         | events out (a run started, finished); commands in (trigger, pause, resume, clear), spread to every pod           | control only from the process or over HTTP                 |
| a service (HTTP) | calls a service on start and finish; its own endpoints: trigger, pause, status, clear, history                   | —                                                          |

The scheduler never knows a database, a broker library or an HTTP library: it depends on the base
packages of leyyo/entity-mono (its system record layer), leyyo/broker-mono and leyyo/http-mono,
and the application gives it a record store, a broker or a target.

The deterministic run id and the claim by insert, the split of a job into its declaration (code)
and its control (remote), the misfire and overlap policies and the run statuses are this
repository's. A central manager, a panel, a chunk protocol and HMAC signatures are not part of it.

## 2. Packages

| Folder                 | Package                      | Depends on                       | Holds                                                                                                                                                      |
| ---------------------- | ---------------------------- | -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `workspaces/base`      | `@leyyo/scheduler`           | `@leyyo/core`                    | the area, `@Scheduler`, `BaseScheduler`, the runner, `SchedulerHost`, the store, hook and command interfaces, the memory store, `@leyyo/scheduler/testing` |
| `workspaces/croner`    | `@leyyo/scheduler-croner`    | croner                           | `CronerProvider`: timing in the process                                                                                                                    |
| `workspaces/node-cron` | `@leyyo/scheduler-node-cron` | node-cron                        | `NodeCronProvider`: timing in the process                                                                                                                  |
| `workspaces/records`   | `@leyyo/scheduler-records`   | `@leyyo/entity`, `@leyyo/record` | the store on the system records of any record store: claims, runs, controls (section 6.1.5)                                                                |
| `workspaces/broker`    | `@leyyo/scheduler-broker`    | `@leyyo/broker` (the base)       | the hook that publishes run events; the consumer of commands                                                                                               |
| `workspaces/http`      | `@leyyo/scheduler-http`      | `@leyyo/http`, `@leyyo/server`   | the hook that calls a service; the `SchedulerApi` contract and its controller                                                                              |
| `workspaces/k8s`       | `@leyyo/scheduler-k8s`       | `@leyyo/core` (its tasks)        | `K8sCronJobProvider`: timing by Kubernetes CronJobs; the one job mode (section 3.3)                                                                        |

- `@leyyo/core` is a peer dependency of every package; `@leyyo/scheduler` is a peer of the others,
  and the base package of each plug (`@leyyo/record`, `@leyyo/broker`, ...) a peer of its package.
- No `scheduler-types` for now: the HTTP contract lives in `@leyyo/scheduler-http`. ⚠ A front end
  (a panel) needs the DTOs without Node.js code; revisit when a panel is planned.

## 3. The area and its providers

The timing is a provider (`prv`): it says when a job is due, nothing more.

- Area `scheduler` (user's decision, 2026-11-06); classes `SchedulerProvider` and
  `SchedulerSetup`; the area method `.scheduler({ ... })`; package prefix `scheduler-`. Not `cron`:
  that is already the name of the context the jobs run in, and not every provider computes cron
  times. The jobs' stereotype is `scheduler`, already known to `@leyyo/core`.
- One provider per process (the area is not `multiple`).
- `SchedulerProvider` has `addJob(job)`, `start()`, `stop()` and `native`.
- Providers (user's decision, 2026-11-06): croner (`@leyyo/scheduler-croner`, `CronerProvider`)
  and node-cron (`@leyyo/scheduler-node-cron`, `NodeCronProvider`), shipped together (`prv.4.1`).
  A Kubernetes CronJob provider is the third (`@leyyo/scheduler-k8s`, section 3.3; built
  2026-11-13).
- The time a provider gives is the time of the pattern, never the time of the call: croner
  calls back with the time of the call, so `CronerProvider` reads the run croner planned
  (`nextRun()`) before each call; node-cron gives it as `context.date`. The scheduler cuts it to
  the second.
- Overlap, time zone and enabling are Leyyo's (`canOverlap`, `timezone`, `isEnabled`); the
  libraries' own options for them (croner's `protect`, `timezone`, `paused`; node-cron's
  `noOverlap`, `timezone`) are overridden and warned about at start (`prv.2.6`).

```ts
// The store of the runs is attached on its own (scheduler-331, docs/stores.md of leyyo/common-mono):
SchedulerRecords.create().configure({ store: 'billing' }).attach();
CronerProvider.create()
  .croner({ ... }) // croner's own options
  .scheduler({
    maxConcurrency: 4,
    shutdownWaitMs: 30_000,
    closeTimeoutMs: 10_000, // each command channel and extension at a drain
    openTimeoutMs: 30_000, // each command channel and extension at the start; 0: no limit
    openRetry: { times: 5, delayMs: 500, maxDelayMs: 10_000 }, // the store's opening (util-retry)
    heartbeatMs: 10_000, // a run is stuck after three missed heartbeats
  })
  .attach();
scheduler.hook(brokerHookTransport(brokers.get('events'))); // section 7
```

The numbers are settings of the deployment too (audit 3, `y:env.1.2`, 2026-11-16): the section
`SchedulerConfig` (`leyyo.scheduler.SchedulerConfig`, prefix `SCHEDULER`) reads them from the
environment and the config files. What `.scheduler({ ... })` gives wins; what it leaves out comes
from the section, whose defaults are the ones above. Read when the scheduler starts; a change needs
a restart. Without a loaded config (a test, a script without the lifecycle) the defaults apply.

| Key                          | Default | Option                                      |
| ---------------------------- | ------- | ------------------------------------------- |
| `SCHEDULER_MAX_CONCURRENCY`  | none    | `maxConcurrency`                            |
| `SCHEDULER_SHUTDOWN_WAIT_MS` | `30000` | `shutdownWaitMs`                            |
| `SCHEDULER_CLOSE_TIMEOUT_MS` | `10000` | `closeTimeoutMs`                            |
| `SCHEDULER_OPEN_TIMEOUT_MS`  | `30000` | `openTimeoutMs`                             |
| `SCHEDULER_HEARTBEAT_MS`     | `10000` | `heartbeatMs`                               |
| `SCHEDULER_STORE_TIMEOUT_MS` | `15000` | `storeTimeoutMs`                            |
| `SCHEDULER_MAX_RUNS_PER_JOB` | `100`   | `maxRunsPerJob` of the default memory store |

A value that is not a positive integer (a time at most 2 147 483 647; `openTimeoutMs` may also be
`0`, no limit, `dsr.10.3`) fails the load (`ConfigLoadError`). `openRetry`, the store and the extensions are objects and stay in code.

### 3.1 Plugs are given by name, token or object

Everywhere the scheduler takes something it is plugged into (a broker, an HTTP
target, ...), it takes it in any of three forms (user's decision, 2026-11-06; the leyyo rule
`prv.6.3` since):

```ts
type PlugRef<T> = string | Token<T> | T;

brokerSchedulerCommands('events'); // a name: brokers.get('events')
brokerSchedulerCommands(EVENTS); // a token: container.get(EVENTS)
brokerSchedulerCommands(events); // the object `.attach()` returned, as it is
```

- A name is looked up in the pool of its kind (`brokers`, ...): those pools hold their
  connections by kebab-case name, and leyyo/sql-mono decided on no token per name (its design,
  11.1). The scheduler reads the pools; broker-mono changes nothing.
- The records store (section 6.1.5) is the exception: it takes the record store by name only
  (`SchedulerRecords.create().configure({ store: 'main' })`), as the record layer defines its collections once
  on a store of `recordStores`; no token, object or function.
- A token is read from the DI container; its FQN is its identity.
- Every form is resolved at start (`@OnReady`), never at the first run, so the order of setup does
  not matter; one that resolves to nothing, or to an object of another kind, stops the start with
  a `DeveloperError`.
- One small resolver in `@leyyo/scheduler` does it for every kind; each plug package gives it its
  pool and its class.

A fourth form (decided and built 2026-11-13, todo [3]): a function in place of the reference
(`PlugFactory`), for an instance made while the application runs (a connection per tenant,
attached on demand), which a name resolved at start cannot reach:

```ts
brokerSchedulerCommands(() => tenantBrokerName()); // gives a name, a token or the broker
```

- The function is called at every use of the plug (each store call, each event a notifier sends),
  never at start; what it gives is resolved like the other forms, and a wrong kind fails that use.
  A plug that must hold one object for its life (the command consumer of the broker plug, which
  subscribes once) calls it once, when the scheduler opens.
- Each object a function gives is prepared the first time the plug sees it, once, not at start
  (the SQL and document stores made their tables there; the records store takes no function).
- Why not a store per job (`store: (job) => ...`, the other proposal of the to-do): the scheduler
  keeps one store, so a run is found by its id alone (`clear`, `cancel`, the history) and a claim
  has one place; a function behind the plug keeps that, and the application decides in it which
  connection serves (from the context, the tenant, ...). A lookup at each use without a function
  would make every name late, losing the check at start for the common case.

### 3.2 Ready for a provider that does no timing

Both first providers compute their times in the process, so the base could take their shape. The
third one (a CronJob, or any outside trigger) computes none, so the base keeps it possible from the
start:

- A provider only says that a job is due: `runner.due(job, scheduledAt)`. The claim, the overlap
  check, `maxConcurrency`, the context and the record are the runner's, never the provider's.
- No next run times (user's decision, 2026-11-06): neither the base nor a provider computes or
  gives them. Showing when a job runs next is the job of a service (a central scheduler, a panel)
  that knows the patterns; the run record and the events carry the pattern and the time zone.
- The pattern's role depends on the provider: it runs in croner and node-cron, it only describes
  (or generates the CronJob yaml) in the third one.
- The claim stays apart from the provider: an outside trigger may send the same time twice.
- An outside trigger runs a job with `scheduler.runDue(job, scheduledAt)`: the run of its pattern
  at that time, claimed, the control read first, and awaited (its record, or `undefined` when
  another process has the time). It opens the store only, never the extensions.

### 3.3 The Kubernetes CronJob provider (built 2026-11-13)

`@leyyo/scheduler-k8s`, `K8sCronJobProvider`: Kubernetes times the jobs. Each job with a pattern is
a CronJob that starts the service's image in the "one job" mode; the API pods time nothing (they
still take manual triggers and the remote control). Heavy jobs leave the API pods; overlap and
missed times are largely Kubernetes's (`concurrencyPolicy: Forbid`, `startingDeadlineSeconds`).

- The one job mode is a task of `@leyyo/core` (`leyyo run <task>`): the package defines
  `scheduler.run-job <job FQN> [<scheduled time>]`; the CronJob sets `LEYYO_TASK` and
  `LEYYO_TASK_ARGS` (the job's FQN). The lifecycle runs the bootstrap stage only (no server
  listens, no consumer takes messages), the task mounts the jobs and runs the one named with
  `runDue`, then the application stops and the process exits, like the AWS Lambda server provider
  of leyyo/server-mono starts the application on its first call. The package reads no environment
  variable itself.
- The scheduled time is the second argument when given, else the minute the pod started
  (Kubernetes gives the pod no scheduled time); two Jobs of one time that start in the same minute
  are claimed once.
- A run that ends `failed`, `timeout`, `interrupted` or `cancelled` fails the task
  (`RunFailedError`), so the Job is marked failed; skipped and finished runs end it well. A time
  already taken ends as its recorded run did (scheduler-mono-k8s-1, 2026-12-25): a pod restarted in
  the same minute must not turn a failed run into a complete Job. It never runs the time again, at
  most once stays.
- `check` takes the schedule syntax of Kubernetes (five fields or a descriptor, no seconds, no
  `TZ=`); the time zone is the CronJob's `timeZone`. `jobs` lists what the CronJobs are made from.
- `misfirePolicy: 'run-once'` is refused with it (the provider has no `lastDue`).
- Not built here: the CronJob yaml from the patterns (`leyyo generate`, leyyo/cli-mono) and the
  Helm chart, both of the devops topic (`todo.md` [8]).

## 4. Writing a job

```ts
@Scheduler({ pattern: '0 3 * * *', onError: 'continue', description: 'Sends the due invoices' })
export class InvoiceScheduler extends BaseScheduler<InvoiceRunInfo, InvoicePayload> {
  override async run(ctx: SchedulerContext<InvoicePayload>): Promise<InvoiceRunInfo> {
    const invoices = await this.repo.due(ctx.payload?.customerId);
    let sent = 0;
    for (const [index, invoice] of invoices.entries()) {
      if (ctx.signal.aborted) {
        break;
      }
      ctx.setProgress({ current: index + 1, total: invoices.length, key: invoice.id });
      try {
        await this.mailer.send(invoice); // the job honours ctx.isDryRun itself
        sent++;
      } catch (e) {
        ctx.addError(e, { ref: invoice.id });
      }
    }
    return { sent, failed: ctx.errors.length };
  }
}
```

- `@Scheduler` is a host decorator (`defineHost({ context: 'cron', stereotype: 'scheduler' })`);
  the class is injectable without `@Injectable`.
- `BaseScheduler<R extends SchedulerResult = SchedulerResult, P = undefined>`: `R` is what `run`
  returns, `P` the payload of a manual trigger. The class itself has no type parameter.
- `SchedulerResult` is `Record<string, unknown>`: what the run did (records added, deleted, mails
  sent, ...). It is logged, stored in the history and sent with the events.
- A job is known by its class's FQN (`nameOf(cls)`: its `@Fqn`, else the class name). There is no
  `name` option. Two jobs with the same identity fail at start (`leyyo.scheduler.duplicate-job`);
  the fix is an `@Fqn` on one of them. Manual triggers name the class:
  `scheduler.trigger(InvoiceScheduler, { payload })`.

### 4.1 Options of `@Scheduler`

| Option             | Type                                | Default          | Meaning                                                                                                                                       |
| ------------------ | ----------------------------------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `pattern`          | `string \| (() => string)`          | none             | the cron pattern; a function is read at start, after the config is loaded. Without one the job runs only on start or by hand                  |
| `timezone`         | `string`                            | `TZ`, else `UTC` | the time zone of the pattern; `TZ` of `CommonConfig` (`@leyyo/core`) when the job is mounted; UTC when mounted before the config is loaded    |
| `shouldRunOnStart` | `boolean`                           | `false`          | runs once when the application is ready: once per deploy with a store (section 6.1), once per process without                                 |
| `isEnabled`        | `boolean \| (() => boolean)`        | `true`           | the code's switch; a function allows a switch per environment                                                                                 |
| `canOverlap`       | `boolean`                           | `false`          | a run due while the previous one is still going, on any pod when a store is plugged in, is skipped (`overlap`) and logged                     |
| `timeoutMs`        | `number`                            | none             | `ctx.signal` is aborted when it passes; the run ends `timeout` (section 5.3)                                                                  |
| `onError`          | `'stop' \| 'continue'`              | `'stop'`         | what `ctx.addError` does: end the run `failed`, or collect and go on (`partial`)                                                              |
| `misfirePolicy`    | `'skip' \| 'run-once'`              | `'skip'`         | a time missed while every pod was down is skipped, or run once at start (`'run-once'`, section 6.1.4; needs a shared store)                   |
| `delivery`         | `'at-most-once' \| 'at-least-once'` | `'at-most-once'` | `'at-least-once'`: a run whose pod died is taken over by another pod (section 6.1.2); only for an idempotent job, needs a store               |
| `canResume`        | `boolean`                           | `false`          | a run gets the last progress of the previous unfinished run in `ctx.previous` (section 4.4.1); without it every run starts from the beginning |
| `canDryRun`        | `boolean`                           | `false`          | the job honours `ctx.isDryRun`; a dry-run trigger of a job without it is refused                                                              |
| `description`      | `string`                            | none             | for people only (logs, reports, the panel); nothing depends on it                                                                             |

Values given in code are the job's declaration; nothing remote changes them (section 8). A value
that differs per environment comes from config through a function.

### 4.2 The context of a run

`SchedulerContext<P>`:

| Member                | Meaning                                                                                                                                                                                                                                                   |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `job`                 | the job's identity (FQN)                                                                                                                                                                                                                                  |
| `runId`               | the run's id (section 6.1)                                                                                                                                                                                                                                |
| `trigger`             | `schedule`, `start`, `manual` (`misfire` with `'run-once'`; `takeover` with `delivery: 'at-least-once'`)                                                                                                                                                  |
| `scheduledAt`         | the time of the pattern (UTC), without delay; `startedAt` is when it really started                                                                                                                                                                       |
| `payload`, `isDryRun` | given by a manual trigger; the payload is passed as it is (⚠ validation needs a DTO class on `@Scheduler`, not built yet). The scheduler only passes `isDryRun` on: the job itself writes nothing when it is set, and only a job with `canDryRun` gets it |
| `signal`              | aborted at `timeoutMs`, at shutdown and by a cancel                                                                                                                                                                                                       |
| `setProgress(p)`      | section 4.4                                                                                                                                                                                                                                               |
| `addError(e, extra?)` | section 4.3                                                                                                                                                                                                                                               |
| `errors`              | the errors added so far                                                                                                                                                                                                                                   |
| `previous`            | with `canResume` only: the previous unfinished run of the job (`runId`, `status`, `progress`), section 4.4.1; `undefined` otherwise                                                                                                                       |

### 4.3 Errors

- `ctx.addError(e, { ref })` adds an error to the run's list. With `onError: 'stop'` the run ends
  there `failed`; with `'continue'` it goes on and ends `partial`.
- An error thrown out of `run` always ends the run (`failed`), whatever `onError` says.
- Every error is logged where it is added, with the run's correlation id (`ctx.errors` holds them
  all while the run goes on).
- The record keeps them short (user's decision, 2026-11-06): `errorCount` and one error, the first
  one (the one that ended the run, with `'stop'`): its class name (no code, `err.1.1`), `ref` and
  message, cut to 200 characters (messages never carry personal data, `err.5.8`). The rest are found in
  the logs by the record's `correlationId`.

### 4.4 Progress

```ts
interface SchedulerProgress {
  /** Items done or in progress. */
  current: number;
  /** All items, when known. */
  total?: number;
  /** The item being worked on: an id, a date, a file name. Always a string, never required. */
  key?: string;
}
```

- `ctx.setProgress(...)` only sets the value in memory; it is cheap enough to call on every step.
- With a store, the last value is written with the heartbeat, every few seconds, never on every
  call. The status endpoint shows it from any pod.
- No event per `setProgress` call. The hook's `progressed` event (section 7) is sent on the
  heartbeat tick, only when the progress changed since the last one sent; the start and finish
  events carry it too.
- The last progress stays in the history: a failed run shows where it stopped.
- The percentage is never stored; whoever shows it computes it.

### 4.4.1 Resuming (decided and built 2026-11-13)

- Opt-in per job (the user, 2026-11-13): `@Scheduler({ canResume: true })`. By default a run
  starts from the beginning and finds its own place ("the invoices not sent yet"), as today.
- The key is the job's, never the scheduler's: the job writes where it is with
  `ctx.setProgress({ current, total, key })`, `key` an id, a date or a file name in its own sense.
  The scheduler keeps it with the heartbeat (section 4.4) and never reads its meaning.
- With `canResume`, a run gets `ctx.previous`: the last run of the job that did not finish
  (`failed`, `timeout`, `interrupted`, `abandoned`, `taken-over`), with its last progress, and
  goes on from its `key` as it decides. A finished run (`success`, `partial`) or none gives
  `undefined`. It needs a store; without one, only the previous run of the same process is known.
- A job with `canResume` whose run ends without ever writing a `key` is logged once (a warning:
  there is nowhere to go on from); nothing fails.
- With `delivery: 'at-least-once'` (section 6.1.2), the run that takes over a dead pod's run gets
  that run in `ctx.previous` and goes on from its last progress: a dead pod's work continues where
  it stopped only when both are given.

## 5. Running

### 5.1 The host

`SchedulerHost` (`@Injectable`) puts the scheduler into the lifecycle, like `HttpServerHost`:

- `@OnReady`: finds the `@Scheduler` classes of its application's container
  (`scheduler.mount({ container: containerOf(this) })`, common-156; without a container the global
  one), checks them (section 5.2), compiles their `run` once
  (`compileHandler`, with that container, so the instances come from it; a lazy job's unit loads
  into it too), gives them to the provider and starts it; runs the `shouldRunOnStart` jobs.
- A process that imports the package without setting up a scheduler (no `@Scheduler` job and no
  timing provider; e.g. a server that only reads `SCHEDULER_COMMAND_CHANNELS` and the command
  types) starts nothing. The host is `@Injectable` with lifecycle hooks, so the lifecycle creates it
  and runs its `@OnReady` whenever the module is loaded; until 2026-11-08 that opened the memory
  store, started the heartbeat timer and announced an empty job list. Now `@OnReady` mounts, and
  when `scheduler.isConfigured` is false (no job, no timing provider) it attaches no metrics and
  does not start; `scheduler.start()` checks it too, and `drain()` of a scheduler never started,
  opened or run does nothing. A hook alone does not set a scheduler up.
- Startup waits for async timing providers before enabling scheduling work. If a node-cron
  task is still starting when drain begins, its cleanup waits for that start to settle before
  destroying it. Croner tries to stop every timer, retaining any failed timer for a later stop.
- `@OnDrain`: stops new runs, aborts `ctx.signal` of the running ones first, waits for them up to
  `shutdownWaitMs` (setup option, 30 000 by default); a run still going is recorded
  `interrupted`, and so is one whose job took `ctx.signal` and returned after the abort without an
  error, with its result kept (scheduler-mono-F46-Y1, 2026-12-24): the pattern of section 4 breaks
  its loop and returns, which was recorded `success` and hid the rest of the work. A job that never
  took the signal keeps its status. Meanwhile the timing provider, command channels and extensions stop, each within
  `closeTimeoutMs` (setup option, 10 000 by default); one that takes longer (a broker that does
  not answer) is logged (`extension not closed: timed out`, `a command channel not stopped: timed
out`) and left behind, so it never keeps the runs going (2026-11-15).
- The drain budget includes the larger of `shutdownWaitMs` and `closeTimeoutMs`, the final write
  budget (30 s of retry delays and `closeTimeoutMs`), and a concurrent cleanup phase for lock
  release and history purge (one `closeTimeoutMs`). It is 80 s with the defaults.
  Drain also waits for runs whose final persistence began before drain. The host
  tells it to `drainNeeds.need('scheduler', ...)` of `@leyyo/core`; the shutdown of
  `@leyyo/app-infra`, plugged into it, warns at
  start when `INFRA_FORCE_EXIT_AFTER_MS` is shorter: the process would exit with 1 in the middle
  of the drain, leaving runs `running` and locks held. Set `INFRA_FORCE_EXIT_AFTER_MS` above the
  budget and the Kubernetes `terminationGracePeriodSeconds` above `INFRA_DRAIN_DELAY_MS` +
  `INFRA_FORCE_EXIT_AFTER_MS` (with the defaults `65000` and at least 75 s), or shorten
  `shutdownWaitMs`. The lifecycle of `@leyyo/core` ends the whole stop at
  `LIFECYCLE_STOP_TIMEOUT_MS` (30 s by default), so it is raised with the force exit
  (`65000` with the defaults).
- The store and the extensions open once, shared by concurrent callers; a failed opening is
  forgotten (the extensions it opened are closed again), so the next call (a run, `history`,
  `trigger`) tries again: a database down for a moment at start fails only the calls of that
  moment, not every run until a restart (2026-11-15).
- The start waits for each command channel of a transport (`transport.consume`) and each extension
  (`open()`, the broker plug's subscriptions) up to `openTimeoutMs` (setup option or
  `SCHEDULER_OPEN_TIMEOUT_MS`, 30 000 by default, `0` for no limit; `dsr.10.3`, audit 3, 2026-11-16).
  Until then a transport or a broker that did not answer held the start (and the application's
  readiness) forever. The channels of a transport are consumed all at once, so such a transport
  holds the start once, not once per channel. One that takes longer is logged (`a command channel
not consumed: timed out; ...`, `extension not opened: timed out; ...`) and the start goes on, as
  for a channel whose consume fails: the jobs run, and the other ways in still take commands. It is
  left going and never started twice: a channel consumed late takes commands from then on and an
  extension opened late works from then on (both logged); after a drain, a late channel is stopped
  at once and a late extension is closed when its opening ends. An extension whose `open()` fails
  within the time still fails the opening, as before. An extension is never opened twice at once:
  after a failed opening the next one takes over an opening still going (instead of calling
  `open()` again, whose close would later close the newer opening too), and waits up to
  `openTimeoutMs` for a close still going; past it the extension is left out of that opening,
  logged (`extension not opened: its last close has not ended`).
- Opening the store is tried again through `retryTool` of `@leyyo/util-retry` (`prd.5.4`; audit 3,
  3.9, 2026-11-15): `openRetry` of the setup, `DEFAULT_SCHEDULER_OPEN_RETRY` by default (5 tries
  after the first, 500 ms doubling up to 10 s with full jitter: at most about 15 s), each failed
  try logged (`the scheduler store did not open; trying again`, `attempt`, `delayMs`); a
  `DeveloperError` (a mistake of the setup, such as `leyyo.record.missing-collection`) is
  thrown at once, never tried again (2026-12-02). So a
  database that comes up a few seconds after the service no longer fails `start`; one still down
  after the tries fails it with the last error (and is forgotten, as above). A drain ends the
  waits; `{ times: 0 }` tries once. A malformed `openRetry` is
  `leyyo.util.retry.invalid-options` at the setup.

### 5.2 Checks at start

Like `prv.2.7`, every setup mistake fails at start with a `DeveloperError`, never at the first
run: an invalid pattern, an unknown time zone, a missing token of a plug, two jobs with the same
identity, a class that does not extend `BaseScheduler`, a lazy job whose FQN no unit lists (section
5.4). At start one log line gives every job with
its pattern and time zone; disabled jobs are listed as such.

### 5.3 Each run

- Runs in its own `cron` context; the middleware and duration thresholds of the `cron` context
  apply.
- Its call fields (`ctx.9`) are written with one `setAll` when it starts: `cronCall` of the
  rule set `leyyo.scheduler.CronCall` (`job`, `runId`, `attempt` (1, no retries yet),
  `scheduledAt` in ISO 8601 UTC), `cron` only, never propagated; the core adds
  `callHandler.name`. A run triggered through a broker or HTTP is still a `cron` call with them.
- The correlation id is the `runId`. A run triggered from the panel (over HTTP) takes the
  request's `Correlation-Id` instead, so the click and the job's last log line share one id.
- `maxConcurrency` (setup option) limits the runs of the process; a due run waits for a place, and
  the wait is logged.
- The duration and the errors are logged at the end, and only the shape of the result (its type,
  its number of keys, its size), never its values (`log.3.5`).
- A run cannot be stopped from outside (a running JavaScript function cannot be cut). At
  `timeoutMs` the scheduler aborts `ctx.signal`; the run keeps its place of `maxConcurrency`, its
  `running` record and its heartbeats until its job returns, then it is recorded `timeout`, so no
  other run of the job starts beside a job that is still working (changed 2026-11-14; before, the
  place was freed at once). Listening to the signal is the job's duty, and the guide says so. A
  job that has not returned one heartbeat after the abort ignores its signal (2026-11-15): its run
  is closed anyway (`timeout`, or `cancelled` after a cancel), its heartbeat stops, its place and
  the lock of its job are freed, and it is logged as an error; otherwise the heartbeat would keep
  the record fresh and every later run would be an overlap for the life of the pod. The
  one job mode of `@leyyo/scheduler-k8s` records `timeout` at once and fails its task, so the
  process exits and the job with it. A drain that began during the start of a run (opening, the
  control, the wait for a place, the claim) stops it before its job starts; a run claimed already
  is recorded `interrupted`. `timeoutMs`, `heartbeatMs`, `shutdownWaitMs`, `closeTimeoutMs` and `openTimeoutMs` are at most
  2 147 483 647, the longest Node.js timer.

### 5.4 Lazy jobs (decided and built 2026-11-27)

The user, through leyyo-site: "24 saat sonra çalışacaksa niye yüklüyoruz hemen?" (why load a job
at start that runs in 24 hours?). A job of `@Scheduler` is imported at start, since its decorator
must run for the job to be known. A lazy job is known by the FQN of its class and imported through
a unit of `@leyyo/core` (`defineUnit`, `catalog.resolve`) only when it is due.

- **The API: a scheduler-side declaration.** `scheduler.lazy(fqn, options)`, where `options` are
  the options of `@Scheduler` (`preloadMs` among them, used by a lazy job only); the class has `@Fqn(fqn)` and `@Scheduler()`
  without options. It is the job's one declaration (one source): a class that declares options too
  is refused (`leyyo.scheduler.lazy-declared-twice`). The other way, a declaration on the unit's
  entry, was left: core's entries are `() => import(...)` and know no scheduler; carrying the
  scheduler's options there would make core keep an opaque bag for one consumer, need a core
  release, and make the scheduler walk every unit at mount to find its jobs. The scheduler side
  needs no change in core: `catalog.unitOf` checks the FQN at start, `catalog.resolve` loads it.
- **At start** the declaration is mounted like a job's (time zone, pattern checked by the timing
  provider, `isEnabled`), the job is timed and nothing is imported; an FQN that no unit lists stops
  the start (`leyyo.scheduler.lazy-without-unit`). A lazy class imported before the start by other
  code is still a lazy job, checked at mount.
- **Claiming.** The import comes after the claim in `_run` (and after a takeover's bookkeeping), so
  only the pod that wins a run imports the job; concurrent runs share one load, a loaded job keeps
  its class and plan. A skipped run (paused, disabled, stopped, an overlap, a claim another pod
  won) imports nothing.
- **Preload** (`preloadMs`): the job is imported that long before its next time, told by the new
  optional `nextDue(pattern, timezone, after)` of `SchedulerProvider` (croner's `nextRun`;
  node-cron walks the minutes forward, at most 31 days; the manual provider's `next`). Off by
  default, against the "e.g. one minute" of the plan: a preload runs on every pod that times the
  job, so a default of a minute would load a daily job on all ten pods and undo the claim's saving.
  The import is usually milliseconds; a job whose module is heavy turns it on. A preload timer is
  cleared at the drain; a failed preload is a warning and the run tries again.
- **Never loaded.** `state`, `history`, the controls and their commands read the declaration and
  the store only; `JobState` has `isLazy` and `isLoaded`. A trigger (local, `trigger-job`, HTTP)
  loads the job on the pod that runs it; a dry run is checked against the declaration first.
- **Failures.** A load that fails (`leyyo.scheduler.lazy-load-failed` with its cause,
  `leyyo.scheduler.lazy-not-a-job`, `leyyo.core.unit.entry-missing` for a module that defines no
  class with the FQN, `lazy-declared-twice`) ends that claimed run `failed` with the error, logged
  once; the load is forgotten, so the next run tries again (the catalog retries a failed unit).
  The scheduler goes on.
- **Unloading.** None: JavaScript cannot unload a module, so loaded code stays until the process
  ends. The saving is on the pods that never run the job and in the start time.
- **Shared with the other areas.** The FQN check, the check at start that a unit lists it, the one
  shared load and the retry after a failed load are `lazyHost` of `@leyyo/core`, which the broker's
  lazy listeners use too; the scheduler gives it its own errors and its `prepare` (the class is a
  job of `@Scheduler` that declares nothing, compiled once), and keeps the claim, the preload and
  what a failed load does to a run.
- A unit loads as a whole, so a job that should load alone has a unit of its own.
- **`@Lazy()` and its record** (built 2026-11-27, leyyo/common-mono common-1475). A job may keep
  its options on `@Scheduler` and be marked `@Lazy()` of `@leyyo/core`; `leyyo extract` writes them
  into `src/leyyo/gen/lazy.ts` (`lazyRecords.register`, kind `scheduler`), which `main.ts` imports
  first. At mount the scheduler reads `lazyRecords.of('scheduler')` and mounts each job not loaded
  through `lazyHost`, importing nothing; on the load it calls `lazyRecords.verify` with the
  options of the class. A job loaded at start (`LEYYO_LAZY=off`, an early import) is mounted from
  its class as an eager one and verified there. `preloadMs` is an option of
  `JobOptions` (`LazyJobOptions` is an alias of it), so the decorator takes it too. Decisions,
  accepted by the user:
  - **`scheduler.lazy` stays.** It declares a lazy job without `leyyo extract` (a project without the
    CLI, a job defined by a library); a job is declared one way, and a record with a
    `scheduler.lazy` of the same FQN is `leyyo.scheduler.duplicate-job`.
  - **Literal options only.** The start reads the options from the record, without running the
    class, so `leyyo extract` reads them from the source as literals; a constant or an expression is
    a problem of `leyyo extract`, not a guess.
  - **A hash of the declaration, not of the source.** The record's hash is of its kind and its
    options (canonical JSON), so editing the body of `run`, a comment or the formatting never
    makes the record stale; only a change to what the scheduler reads at start does.
  - **A stale record is a developer warning** (`leyyo.core.lazy.stale.record`, dot case as every
    warning key, so `@Suppress` and `WarningSettings` take it), not an error: the job was timed by
    the record at start, so it keeps the recorded options until the next start and its run goes
    on; the warning says what to run. `leyyo extract --check` in the commit hook and CI catches it
    before.
- **`@Lazy() @Isolated()`** (leyyo/common-mono common-1463, common-1475). A job whose record says
  `isolated` (with its `url`) is mounted from the record and never loaded on the main thread: every
  run calls `runIsolated` of `BaseScheduler` in a worker of its own (`isolated.entry(fqn, url)` of
  the core), which builds the job's `SchedulerContext` from the run's facts, runs `run` in the
  `cron` context carried over, and is terminated after it. Decisions:
  - **A worker per run, no pool.** The point is that the job's imports are freed after each run;
    a pool would keep them. The price (a worker start and the imports, about 70 ms on a build) is
    small for a job that runs a few times a day.
  - **The run stays on the main thread.** The claim, the record, the heartbeat, the control and the
    hooks are the main thread's; the worker only runs `run`. Progress and added errors come back
    as notices (`isolated.notify`), the result and the error that ended the run as the answer, so
    the run record is written as for any job. The `SchedulerHost` of the worker does nothing.
  - **One timeout.** The run's `timeoutMs` is the worker's deadline too; whichever fires first ends
    the run `timeout`. The signal of the run (a cancel, the timeout, the drain) is the worker's
    signal, and a worker that ignores it is terminated after one heartbeat, as a job that ignores
    its signal loses its place.
  - **The stale check moves into the worker.** The main thread has no class to verify, so the
    worker compares the class's options with the record's hash and warns
    `leyyo.scheduler.isolated.stale.record`; the job keeps the recorded options, as a stale lazy
    job does.
  - **`preloadMs` is ignored**, since a preload would import the class on the main thread.
  - **Next to the one job mode, not instead of it.** A CronJob (`@leyyo/scheduler-k8s`) gives the
    job its own pod and limits; an isolated job needs no cluster object, but shares the pod's
    limits.

### 5.5 Ticks of a platform cron (decided and built 2026-11-27)

leyyo/common-mono `docs/edge.md` E11: where no process keeps a timer, a platform cron calls the
application; `scheduler.runTick(at, cron?, deadline?)` runs what is due then. The optional deadline
prevents new run starts. If a scheduled run was already claimed, Scheduler records it as
interrupted. The deadline is turned into a point on the monotonic clock once, at the start of the
tick, so a step of the wall clock cannot reopen the window, and a run that skipped its lock
because the window closed never starts. Work that began within the window can still finish. The core "scheduled" entry point
calls it: `SchedulerHost` adds the round `leyyo.scheduler` to `scheduledRounds` at `@OnBootstrap`
and removes it at `@OnShutdown` (common-1549, 2026-11-28), next to `leyyo.delayed`,
`leyyo.webhook` and `leyyo.entity.loops`.

- **The round is added always**, not only without a timing provider: it runs only when a platform
  calls `scheduledRounds.run`, a minute a timer ran already has the same run id and claim, and a
  process without jobs makes a tick a no-op. It is asked of the rounds by name, not kept in a flag,
  since a test may reset the rounds of core; the worker of an isolated job adds none.
- **The beat and the stop**: the beat runs on `backgroundWork.every`; its takeover, a run's
  heartbeat write and the grace close of a run that ignores its signal are deferred
  (`backgroundWork.defer`), so `lifecycle.stop()` waits for them before the shutdown hooks close
  the store. The preloads of lazy jobs run on `backgroundWork.retryLater` and are not deferred: a
  stop has nothing to wait for in a module still loading; nor are the polls of the run feed of
  `@leyyo/scheduler-http`.
- **The run heartbeat stays a plain timer**: it lives while its run does and must beat inside the
  invocation of a platform cron on an edge isolate, where a loop of `backgroundWork.every` waits
  for the next tick and other pods would take the run over as dead.

- **A pure matcher on the provider**: the optional `matches(pattern, timezone, at)` of
  `SchedulerProvider`, like `lastDue` and `nextDue` (croner's `match`, node-cron's task `match`, the
  manual provider's `matcher`). It starts no timer, so a provider attached without `start()` serves
  ticks; the time zone is the job's, as for its timer.
- **The tick is a minute.** `at` is cut to the minute and the matcher asked at its first second:
  every platform cron (Workers, Vercel, EventBridge, a CronJob) ticks at most once a minute and may
  call a few seconds late, so two ticks of one minute are one tick. A 6-field pattern runs on a
  tick only at second 0; covering every second of the minute would run times not come yet.
- **`cron` is a fallback, not a filter.** With a matcher every job is checked, whatever trigger
  fired: a platform with several triggers sends several ticks of one minute, and the claim keeps
  them to one run. Without a matcher (`K8sCronJobProvider`) the job whose pattern is `cron` (fields
  compared) is due, in the platform's time zone, as a CronJob's `timeZone`; without either the tick
  is a developer error (`tick-not-supported`). Comparing `cron` with a matcher too was left: a
  platform trigger is in its own time zone (UTC on Workers), so the same text would run a job of
  another zone at the wrong hour.
- **The same run as a timer's**: trigger `schedule`, `runIds.scheduled(job, minute)`, the claim,
  the control read first, the lazy import after the claim (`_run`, `isStoreOnly` as `runDue`). A
  pod with croner and an isolate with ticks never run one minute twice.
- **One beat per tick**: the `beat` event and `_takeOver`, which now gives the runs it started; the
  beat's timer leaves them detached, the tick awaits them, so an isolate does not end under them.
  Preloads of lazy jobs are not planned at a tick: an isolate keeps no timer between calls.
- **It waits** for every run and gives a `TickRound` (`at`, `due`, `records`), so the entry point can
  `waitUntil` it and log what ran. It mounts the jobs once when the lifecycle has not (`_isMounted`).

## 6. Store (db)

An interface of `@leyyo/scheduler`: `@leyyo/scheduler-records` on the system records of any
record store (section 6.1.5) and the memory store in the base (tests, single process).
`@leyyo/scheduler-sql` and `@leyyo/scheduler-document` were the first two (sections 6.1.1 and
6.1.3); they went on 2026-12-02.

**Attaching it (scheduler-331, 2026-12-11)**, as every area with a store of its own does
(`docs/stores.md` of leyyo/common-mono, the model `@leyyo/outbox`): `schedulers` keeps the stores
by name and the scheduler reads `main` (`schedulers.get()`); other names are kept but unused, since
the scheduler is one per process. A store package has a setup,
`SchedulerRecords.create(name?).configure({ store }).attach()`, which calls
`schedulers.attach(name, store)` (`leyyo.scheduler.records.configured`, `.not-configured`,
`leyyo.scheduler.name-taken`). The store left the options of the timing providers
(`.scheduler({ store })` is gone, no deprecation): the timing and the store are two choices.
Without an attached `main` the scheduler makes a memory one (`schedulers.attachMemory()`), checked
when the scheduler opens: a developer warning in `development` and `test`
(`leyyo.scheduler.memory`), refused elsewhere (`leyyo.scheduler.memory-refused`, scheduler-t347)
unless a reason is given (`attachMemory('main', { memory: { reason } })`,
`SCHEDULER_MEMORY_REASON`). Until 2026-12-11 it was only a log warning (scheduler-315). The check
is in the open of the store, and the scheduler opens its store at its first use, whatever that is
(the start, a tick, a run by hand, `state`, `history`, a change), once: a process that never starts
the scheduler (no `SchedulerHost`) is checked at that first use, refused before anything is kept
(looked at on 2026-12-23 for the gap the user closed in the other areas; none here, scheduler-t377
holds it). Without a loaded config the reason is read from the config sources as they are
(scheduler-t352), so the check never waits for the config stage. Since 2026-12-23 an empty option
no longer hides the variable (before, `memory: { reason: '' }` was refused although
`SCHEDULER_MEMORY_REASON` was set; scheduler-t376).

### 6.1 One run per scheduled time

- The run id of a scheduled run is derived from the job and its scheduled time (a UUID v5 of
  `(job, scheduledAt)`): every pod computes the same id. Manual runs get a UUID v7.
- Before running, a pod inserts the run's record. The first insert wins; the others find the key
  taken and skip. The guarantee is "at most once" per scheduled time: a pod that dies while running
  loses that run (see heartbeat below).
- Redis is not used for it: it is a cache only (`cas.1.3`), a restart would lose the claim.
- Overlap across pods (user's decision, 2026-11-06): with `canOverlap: false`, a second run of
  the job while one is going, on any pod, is recorded `skipped` (`overlap`). The memory store looks
  for a `running` record of the job with a fresh heartbeat in its claim (only the process's own
  runs); on a store without such a check (`hasOverlapCheck: false`, the records store) the
  scheduler holds the lock `scheduler:running:<job>` of `@leyyo/lock` (section 6.1.5, "Locks").
- `shouldRunOnStart` (user's decision, 2026-11-06): with a store, the start run is claimed once per
  deploy, with the application's version in place of the scheduled time
  (`(job, 'start', version)`): three pods of one version run it once. Without a store every
  process runs it once.

### 6.1.1 On leyyo/sql-mono (removed 2026-12-02)

`@leyyo/scheduler-sql` wrote its own statements per dialect (PostgreSQL and SQLite) on a
connection of `@leyyo/sql`: `scheduler_runs` keyed by the run id (`INSERT ... ON CONFLICT DO
NOTHING`), `scheduler_controls` with a `revision` for the compare-and-set, the running run of a job
that cannot overlap as a row `running:<job>` aged by the database's clock, `shouldCreateTables`
with the DDL in its README. The records store (section 6.1.5) replaced it.

### 6.1.2 At least once (decided and built 2026-11-13)

- Opt-in per job (the user, 2026-11-13): `@Scheduler({ delivery: 'at-least-once' })`. The
  default stays `'at-most-once'` (section 6.1): a dead pod's run is never run again. Since
  2026-12-04 (scheduler-316) the next pod that reads it after its lease ran out (no heartbeat for
  3 beats) closes it as `abandoned`, with a warning naming the job, the run, the pod and the end of
  its lease; each pod reads the newest 20 runs of its at-most-once jobs once per lease (every tick
  with `runTick`). The store writes it by compare-and-set (`abandon` of `SchedulerStore`, optional:
  the memory store and the records store have it; without it the scheduler reads the run again
  and writes it with `update`, not atomic): of the pods that read it one closes it, and a heartbeat
  written since keeps it `running`. Before, it stayed `running` until it was cleared by hand.
- Only for a job that may run twice (idempotent): the dead pod may have done part of the work, and
  the run that takes it over does it again (invoices sent twice), unless it resumes (section
  4.4.1).
- How: on every beat, each pod looks at the newest runs of its jobs with `'at-least-once'`. A
  `running` record whose heartbeat is older than 3 beats, and that is not a run of this process,
  is claimed under a takeover id (a UUID v5 of the dead run's id, the same on every pod), so the
  claim of the store lets one pod win, as for one run per scheduled time. The winner writes the
  old record `taken-over` and runs the job with the trigger `takeover` (the old run's scheduled
  time and payload). A winner whose claim got no answer, or that died right after it, writes
  nothing: a pod that finds the takeover id taken by a claim older than 3 beats closes the old
  record itself, by the compare-and-set of `abandon` (scheduler-t393).
- A run a drain cut short is run again too (scheduler-mono-base-2, 2026-12-25). A store never
  changes an ended record, so the run is recorded `interrupted` with `shouldRunAgain: true` and stays
  so; the run that does it again is known by its takeover id among the newest runs, and by the claim of
  that id when it is not among them. The mark, and not the status alone, decides: the runs cut before
  this version, some of them weeks old, must not all start after an upgrade. It waits 3 beats
  from the end, as for a dead pod, since a job that ignores its signal works on until the process exits.
- A run is stamped (`startedAt`, `heartbeatAt`) when it has its place, not when it begins to wait
  (scheduler-mono-base-1, 2026-12-25): a run that waited 3 beats was born stale, so the overlap check
  let a second one in and another pod's look closed or took over a run that was going. When the claim,
  the lock or the load took a beat already, the first heartbeat is written at once.
- It needs a store the pods share (`isShared` of `SchedulerStore`; `false` for the store in
  memory, `true` for `@leyyo/scheduler-records`): the option without one is the developer error
  `leyyo.scheduler.at-least-once-without-store` at start.

### 6.1.3 On leyyo/document-mono (removed 2026-12-02)

`@leyyo/scheduler-document` kept the same two collections on a store of `@leyyo/document`, claimed
by `insert` and written by CAS, with the running run of a job aged by the pods' clocks. The records
store (section 6.1.5) replaced it.

### 6.1.4 A missed time runs once (decided 2026-11-06, built 2026-11-13)

`misfirePolicy: 'run-once'`: a time of the pattern missed while no pod ran the job is run once at
start, with the trigger `misfire`.

- The last planned time is the newest `scheduledAt` of the job's runs its pattern started
  (`schedule`, `misfire`; skipped runs too), read from the store (`lastScheduled` of
  `SchedulerStore`); no column or document of its own, and nothing written on each tick.
- The missed time is the latest time of the pattern after it and up to now, given by the timing
  provider (`lastDue`: croner's `previousRuns`; node-cron walks the minutes back, at most 31 days).
- It runs with the id of that time's scheduled run, so of the pods that start one runs it, and a
  time that did run (another pod was up) is taken already. Only the latest missed time runs, once.
- A job without planned runs (new, or its runs purged after 30 days) has missed nothing. A job the
  code disabled for a while runs its latest missed time when enabled again.
- It needs a shared store with `lastScheduled` and a provider with `lastDue`; otherwise the start
  fails (`leyyo.scheduler.run-once-without-store`, `leyyo.scheduler.run-once-not-supported`; the
  CronJob provider leaves missed times to Kubernetes).

### 6.1.5 The records store (entity-681, built 2026-12-02)

`@leyyo/scheduler-records`, `SchedulerRecords.create(name?).configure({ store, clockRefreshMs?,
shouldCreateCollections? }).attach()` (`schedulers.attach(name, store)`; scheduler-331): the store on the system record layer of leyyo/entity-mono
(`@leyyo/record`, its design 12.2), so the scheduler runs on every database the entity
stores run on (PostgreSQL, MySQL, SQL Server, Oracle, MongoDB, Couchbase, Cosmos DB, Firestore,
DynamoDB) with no SQL or document code of its own. Its README maps each method of the contract.

- **Collections.** The namespace `scheduler`: `runs` (`leyyo_scheduler_runs`, a run keyed by its
  id, with `startedMs` and `scheduledMs` besides its ISO times; indexes `job (job, startedMs, runId)`,
  `planned (job, trigger, scheduledMs)`, `started (startedMs)`) and `controls`
  (`leyyo_scheduler_controls`: a job's control keyed by its FQN, the claims of timed changes as
  `change:<claim id>`; index `kept (keptMs)`). The prefix is `RECORD_TABLE_PREFIX`, `leyyo_` by default.
- **Claims.** A run is claimed by `insertIfAbsent` of its id: the first pod wins, the others get
  `taken`. The claim never answers `overlap` (`hasOverlapCheck: false`): the lock of the next
  point keeps a job that cannot overlap apart. `claimChange` is `insertIfAbsent` of its claim id.
- **Locks (lock-2, 2026-12-02).** Judged one by one, with the test of delayed-mono (its design 11):
  - The claim of a run (`insertIfAbsent` of its id), of a takeover (of the takeover id) and of a
    timed change (of the claim id) stay: each is the first write of the record it claims, so there
    is no second thing to drift from it. The run's heartbeat stays in the run's record too, with
    its self-fencing (section 6.2).
  - The overlap lock `running:<job>` moved onto `@leyyo/lock` (built 2026-12-02): it was a lock
    with no record of its own, one per job, next to the run it names, and it could drift from it
    (a lock left by a run that ended, a run without the lock), aged by `keptMs` that the heartbeat
    kept. A run of a job that cannot overlap, on a store with `hasOverlapCheck: false`, holds
    `scheduler:running:<job>`:
    - **After the claim of the run's id, not before** (a change to the plan, 2026-12-02): taken
      first, a pod that loses the lock to the pod about to run the same time would write that
      time `skipped` before the winner's claim, and the time would never run; and only the
      claim's winner may write the run's record. So the claim (with `canOverlap: true` passed to
      the store) comes first, then `locks.tryAcquire`; a run that does not get the lock is written
      `skipped` (`overlap`) over its own claim, as the records store did with `running:<job>`. Of
      two runs claimed at once exactly one gets the lock (scheduler-t295).
    - The lease is three beats (a heartbeat counts a run as stuck after three) and is renewed
      every beat (`locks.keepAlive`, the lock's own timer, which keeps beating on an edge
      isolate); it is freed once the run's record is final, so the next run never meets this one
      `running` (scheduler-t297). A takeover (`delivery: 'at-least-once'`) waits up to one beat
      for the dead run's lock to run out (`locks.acquire` with `waitMs`).
    - A lost lock (a renewal found another holder, or the lease ran out before a renewal got
      through) aborts the run's signal with `RunLeaseLostError` (its `lock` param), as a run
      without heartbeats; the run ends `failed` (scheduler-t296). A lock store that cannot be
      reached when the lock is taken skips the run as `store-down`.
    - `@leyyo/lock` is a peer of `@leyyo/scheduler`. A job that cannot overlap on such a store
      without a lock store attached (`locks.isConfigured` false) fails the start with
      `leyyo.scheduler.overlap-without-lock-store`, whose fix names `LockRecords` of
      `@leyyo/lock-records` and `LockCache` of `@leyyo/lock-cache` (scheduler-t298); a run
      started without a start (`runTick`, `runDue`) takes the lock store `locks` gives then (a
      memory one where the lock's own rules allow it) or is skipped as `store-down` with the lock's
      own error.
    - The contract of `SchedulerStore.claim` stays: `hasOverlapCheck` is optional, and a store
      written outside Leyyo that leaves it out keeps the overlap in its claim as before and needs
      no lock store; the memory store says `true`. The shared store suite skips its overlap tests
      (scheduler-t39, t40, t49) for a store that says `false`.
    - The records store dropped `running:<job>`; the marks old releases left are removed by the
      purge once their last heartbeat is older than its time (scheduler-t288, scheduler-t299).
- **Controls.** By compare-and-set on the record's revision (`changeControl`; `setControl` goes
  through it): `insertIfAbsent` of a missing control, `update` at the revision read, read again up
  to five times, then `JobControlConflictError`.
- **Times.** The lock of a running run that blocks an overlap is judged by the clock of the lock
  store, one clock on every pod; the claim's `staleMs` and `staleBefore` are not used. The run's
  `heartbeatAt` stays the pod's, which the takeover reads as before. The purge's time is the
  scheduler's (the contract passes it).
- **Retention.** `purge(before)` is `expire` of the layer's collections at `before - 1`: on
  `startedMs` for the runs, on `keptMs` for the claims and the old marks `running:<job>` (one `DELETE`
  where native, a sweep by revision elsewhere). No TTL is declared, which would hide a claim of a
  change once its time passed. The memory store's per-job cap is not taken over: it protects a
  pod's memory, a database keeps its size by the purge.
- **Paging.** `listRuns` pages with the layer's `find` (`offset`) and its `count` on the index
  `job (job, startedMs, runId)`, which ends with the id the page is ordered by too; `purge` passes
  its time to the layer (`expire({ field, now })`). Todo entity-711 of leyyo/common-mono gave the
  layer both (2026-12-02), so the store never reads the record store's collection itself.
- **Races of the database.** On PostgreSQL two pods that run `ensure()` at once may fail on the
  catalog (`pg_type_typname_nsp_index`, `type ... already exists`), and on MySQL two inserts of
  one key at once may end one as a deadlock (`SqlDeadlockError`). The record layer runs both again
  itself since entity-711 (`ensure()` up to three times, a deadlocked insert reads again, a
  deadlocked update or remove writes again), so the store has no retry of its own for them; its
  CAS loops still read again on any `ConflictError` (scheduler-t293 checks the race on every
  server). On SQL Server an `ensure()` could still lose the race, now and then in a full run: a
  table, index or column that the other pod made at the same moment is tried again per statement
  since `@leyyo/record-sql` 0.1.14 with `@leyyo/record-mssql` 0.1.9 and `@leyyo/record-postgres`
  0.1.11, the versions the tests ask for (2026-12-24).
- **One store by name.** The record store is given by name; the layer defines its collections
  once, so no token, object or per-tenant function (section 3.1).
- **The old stores.** `@leyyo/scheduler-sql` and `@leyyo/scheduler-document` (2.0.0 to 2.0.20 each)
  were on Verdaccio only, never on npmjs. One repository uses `@leyyo/scheduler-sql`:
  leyyo/nest-vs-leyyo-mono (`workspaces/cron/leyyo`, `^2.0.7`, a measured sample). So their
  workspaces were deleted here and the published versions stay on Verdaccio, to be deprecated
  there (`npm deprecate`, by the developer) once that sample moves to the records store. Their
  tables (`scheduler_runs`, `scheduler_controls`) get no migration: the records store does not read
  them. Their own tests (the dialects, the transaction, the added columns, the CAS of the lock)
  went with them; the shared suite and scheduler-t284 to scheduler-t293 cover the records store:
  the lazy job claimed once is scheduler-t291 now, the quiet creation by pods that start together
  scheduler-t293.

### 6.2 The run record

`job`, `runId`, `trigger`, `scheduledAt`, `startedAt`, `finishedAt`, `durationMs`, `pod`
(`HOSTNAME`), `status`, `result` (the `SchedulerResult`), `progress`, `errorCount`, `error` (the first one,
section 4.3), `heartbeatAt`, `correlationId` (to find the run's log lines), `isDryRun`,
`payload`, `triggeredBy` (the `by` of a manual trigger), `cancelledBy`.

Statuses: `running`, `success`, `partial`, `failed`, `timeout`, `skipped` (with its reason:
`overlap`, `paused`, `disabled`, `store-down`, `stopped`), `interrupted` (shutdown), `abandoned`
(cleared by hand, or its pod died and its job is not taken over, section 6.1.2), `cancelled` (section 8), `taken-over` (its pod died and another took it over,
`delivery: 'at-least-once'`).

- The reads and the claim before a run, and the looks for dead runs, end after 15 seconds
  (2026-12-25): a claim without an answer skips the run as `store-down` and frees its place, a look
  without one is made again at the next beat. Before, one lost connection ended the takeover for good.
- The running pod writes `heartbeatAt` (and the progress) every few seconds. A `running` record
  whose heartbeat stopped is stuck; it can be cleared by hand to `abandoned` (the "reset" of the
  remote control).
- The writes of a run's record go one after the other (2026-11-15): the final write waits for a
  heartbeat still on its way, so a heartbeat never lands between the end's read and its write
  (the records store reads the run again on a revision conflict). A final write that fails
  is tried again, 5 times over about 30 seconds, while the heartbeat keeps the record fresh, so a
  blip of the store at the end of a run does not let another pod take over a run that succeeded;
  after the last try it is logged as an error.
- The final write budget also covers a pending heartbeat or a driver call that never confirms
  its result. At expiry, the scheduler stops starting further writes for that run and returns
  its in-memory outcome. A driver write already in flight can still settle afterward.
- Self-fencing (2026-11-16): another pod takes a job over once its run's heartbeat is older than
  three beats, while the running pod cannot tell that it lost the lease (the store's `update`
  answers nothing about it). So the scheduler keeps, per run, the time of the last heartbeat the
  store took (its claim first); when no heartbeat was taken for two beats (one beat before a
  takeover, the safety margin), a heartbeat that hangs counting as one that failed, the run's
  `ctx.signal` is aborted with `RunLeaseLostError` (503) and a warning is logged. The run ends as
  `failed` with that error, written by the retries of the final write once the store takes writes
  again (best effort). A job that ignores its signal is closed after the grace of one beat, as
  for a timeout. The store contract is unchanged; the records store's run write throws its last
  revision conflict after 5 tries instead of returning, so a lost write is never silent.
- How long records are kept (user's decision, 2026-11-06): with a hook that keeps the history
  (`scheduler.hook(h, { keepsHistory: true })`, a service that receives the records, section 7),
  that service or the database decides and removes them. Without one, the store removes records older than 30 days itself (a purge after the runs,
  at most once a day per process).
- The memory store's cap (scheduler-259, 2026-11-27): a job every ten minutes held 4,320 records
  in a pod before the 30-day purge, so the memory store also keeps at most `maxRunsPerJob` runs
  per job (`schedulers.attachMemory('main', { maxRunsPerJob })`; the default store takes
  `SCHEDULER_MAX_RUNS_PER_JOB`, 100). When a run is claimed or ends and its job has more, the
  oldest ended runs (by `startedAt`, then the order they were added) are dropped; a `running` run
  never is, so a job with more runs going at once keeps them until they end. `history()` pages
  over what is kept: `total` is the count kept, newest first. The cap applies also while a hook
  keeps the history (`keepsHistory` only turns off the age purge): it protects the pod's memory,
  and the receiver got every run already. The memory store is for one pod and for tests; the
  shared stores have no cap and keep the age purge only. A store attached to `schedulers` takes
  its own options, not the setting.

### 6.3 The control

The remote state of a job, apart from its declaration (`JobControl`):

- `pause: { from?, until?, reason, by?, at }`: holds from `from` (at once without it) until `until`
  (until resumed without it);
- `disabled: { reason?, by?, at }`: the remote `disable`, a switch over the code's `isEnabled`. The
  code still wins when it says `false`: such a job is never timed, and `enable` does not change it;
- `stopped: { reason?, by?, at }`: set on every job of the process by `stopAll`, removed by
  `startAll`. A switch that is cleared (`startAll`, `enable`) is gone from the control, so their
  `reason` travels in the `controlChanged` event (`reason`), next to `by`;
- `changes`: timed changes (`{ id, action: 'activate' | 'deactivate', at, reason?, by? }`) not done
  yet. They are kept in the store and done before each scheduled or start run (and when the state
  is read): a `deactivate` sets a pause, an `activate` ends it, and the hooks hear `applied`. So
  they hold while a central server is down; the server only sets them (the proposal of
  leyyo/common-mono's `docs/hooks.md`, built so). A due change is claimed in the store
  (`claimChange`, built 2026-11-13, todo [13]): its claim id is a UUID v5 of the job, the change's
  id and its time, inserted like a run's claim (a row or document of its own in the controls), so
  of the pods that read it one writes the control back and the hooks hear `applied` once; a pod
  that loses the claim takes the same result for its run without writing it. A store without
  `claimChange` lets every pod do it, as before. `purge` removes the claims with the old runs.

A scheduled or start run is skipped when the job is disabled (`disabled`), stopped (`stopped`) or
paused (`paused`), in that order; a manual trigger is not (the call is explicit). With a store the
control is durable and shared; pods read it before each run. The records store keeps the parts as
the JSON body of the job's record in `leyyo_scheduler_controls`.

## 7. Hooks

Built 2026-11-08 after leyyo/common-mono's `docs/hooks.md` (section 5). The notifier of the first
phase became the area's hook, `SchedulerHook`, attached with `scheduler.hook(hookOrTransport,
options?)`: the scheduler has no pool, so its singleton carries the method every area has
(`sqls.hook`, `brokers.hook`, ...). It is backed by core's `HookSet<SchedulerHook>('scheduler',
'@leyyo/scheduler')`: only the application attaches, several hooks may be attached, nothing is
built while none is, and a call runs after the work, unawaited; a failure is logged and dropped.

| Event            | When                                               | Data                                        |
| ---------------- | -------------------------------------------------- | ------------------------------------------- |
| `announced`      | at start                                           | service, version, pod, `JobDeclaration[]`   |
| `started`        | a run started                                      | the run record                              |
| `progressed`     | the heartbeat tick, only when the progress changed | the run record                              |
| `finished`       | a run ended, also skipped, cancelled, abandoned    | the run record                              |
| `beat`           | every heartbeat (`heartbeatMs`)                    | service, pod, the running run ids           |
| `controlChanged` | a job's control changed (`JobControlAction`)       | job, action, control, change id, reason, by |
| `drained`        | the drain ended                                    | service, pod, the interrupted run ids       |

A transport (`HookTransport` of `@leyyo/core`: Leyyo's HTTP or broker transport, or one of the
application's) gets every event on `scheduler.{event}` in kebab-case (`scheduler.control-changed`).
`announced` replaces "declarations to a central service", which section 13 left out before: a
server keeps a registry of jobs from it, and ignores an older version's.

The notifiers of the first phase (`brokerSchedulerNotifier`, `httpSchedulerNotifier` and the
receiver contract `SchedulerRunsApi`) were removed on 2026-11-13 (the user's decision): they sent
only the start and the end of runs, and a transport sends every event.

## 8. Remote control

`SchedulerCommands` is the one interface of the commands, served by the scheduler
(`scheduler.commands`): `trigger` (`by` kept as `triggeredBy`), `pause` (`from`, `until`, `reason`,
`by`), `resume`, `enable`, `disable`, `schedule` / `unschedule` (timed changes, section 6.3),
`cancel` (aborts the run's `ctx.signal` with a `JobRunCancelledError`, as a timeout does; the run ends
`cancelled` with `cancelledBy` when its job returns, keeping its place and its `running` record
until then), `clear`,
`stopAll`, `startAll`, `state`, `jobs`. Jobs are named by their identity, times are ISO strings.
The engine keeps its own typed methods (classes, `Date`s) for code.

Every way in goes through it:

- **A transport** attached with `scheduler.hook(transport)`: from start until the drain, the
  scheduler consumes its command channels (`SCHEDULER_COMMAND_CHANNELS`: `scheduler.trigger-job`,
  `pause-job`, `resume-job`, `enable-job`, `disable-job`, `schedule-change`, `unschedule-change`,
  `cancel-run`, `clear-run`, `stop-all`, `start-all`). A transport attached after the start is
  consumed at once. A trigger and a clear are consumed `shared`, the other commands `broadcast`
  (`HookConsumeOptions` of core), as the broker plug splits its topics.
- **The broker plug** (`brokerSchedulerCommands(ref)`, an extension): the same channels as topics.
  `scheduler.trigger-job` and `scheduler.clear-run` go to one pod of each service (its group); the
  controls and `scheduler.cancel-run` to every pod (a broadcast group, `nam.9.7`), so they hold with
  a store in memory and only the pod of the run cancels it.
- **The HTTP endpoints** of `@leyyo/scheduler-http` (`SchedulerApi`, under Leyyo's reserved prefix
  `/leyyo/scheduler/...`, which another service can also call with `@Remote`). They are opened only
  when the setup asks for them (`.scheduler({ extensions: [httpSchedulerApi({ authorize })] })`),
  never by importing the package (user's decision, 2026-11-06; `prv.7.7`). `authorize` is required
  and runs before every route (`false` is 403), as `cqrsHttpReceiver.serve` of leyyo/cqrs-mono
  (2026-11-15).
  The event stream (`GET /leyyo/scheduler/events`) is bounded per pod (2026-11-24, scheduler-14):
  at most `maxEventStreams` (100) open at once, a client over it refused with 503
  `EventStreamLimitError` and `Retry-After: 5`. A 503, not a 429: the limit is the capacity of
  the pod, not the rate of one caller, and another pod may have room. A poll of the store that
  comes while one runs is skipped, so a slow store never stacks reads.

Both the transport and the broker plug hand the data to `scheduler.runCommand(channel, data)`: a
command of a job or a run this process does not have (`JobNotFoundError`, `RunNotFoundError`,
`RunNotActiveError`) is skipped, a malformed one dropped with a warning.

Commands name their target service (2026-11-08): every command type extends
`SchedulerCommandTarget` with an optional `service`. `runCommand` runs a command only when
`service` is missing or equals `systemInfo.serviceName`; any other is skipped with a debug log
(a process without a service name runs only commands without one). A job command's FQN is usually
enough, but without `service` a `cancel-run` or `clear-run` is looked for by every service that
consumes the channel. The HTTP endpoints take no target: they are the service's own.
`runCommand` drops a `stop-all`, `start-all` or `trigger-job` without `service`
(`SCHEDULER_TARGETED_CHANNELS`) with a warning (`scheduler command without its service dropped`),
on every path: the broker plug since 2026-11-15, the hook transports too since audit 3 (5.1,
2026-11-15). Before, any service holding a hook token could post `scheduler.stop-all {}` to the
hook server, which relays it, and stop the jobs of every service.

Signed commands (audit 3, 5.1, 2026-11-15): `runCommand` opens every command with the signing of
the hub of `@leyyo/core` (`hubSigning.openCommand(channel, data, hubSigning.keysOf())`, leyyo/common-mono
`docs/hooks.md` section 6.12) before anything else, on every path (hook transports and the broker
plug alike), as the hub areas do with their downstream channels:

- With `HUB_VERIFY_KEY` (the public Ed25519 key of the central application; `HUB_SIGNING_KEY` when
  it is not set) only a command the central application signed runs. One that is unsigned, signed
  with another key (a service's `HUB_REPORT_KEY` included: a key of one kind never takes a
  signature of the other), changed, signed for another channel, older than
  `HUB_SIGNATURE_MAX_AGE_MS` or seen before is dropped, never redelivered, and warned about at most
  once a minute per channel and reason (`a scheduler command without a valid signature is
dropped`, `reason`, `droppedSince`). A malformed key is the core's `DeveloperError`.
- Without a key every command is taken as before, its signature (if any) removed; the hub warns at
  start outside local runs that downstream messages are taken unsigned.
- Except in production (review 2, 11a-04, 2026-12-02): where `hubSigning.isKeyRequired` holds
  (`deployment.environment` is `production`, which it is until `DEPLOY_ENV` or `NODE_ENV` states
  the environment, and `IS_LOCAL` is not `true`) every command without a key is dropped as
  `unsigned`. The start says why once, with the error line `scheduler commands are refused: there
is no hub key to check them in production`, when the scheduler takes commands: a transport of
  `scheduler.hook` (also one hooked after the start) or an extension with `takesCommands` (the
  broker plug); the HTTP routes check their callers and take no unsigned commands. It is said
  before the extensions open, since the broker plug subscribes in its `open`. The start does not
  stop: the jobs run as timed, only the commands are refused. The hub's own gate stays stricter
  (`hub.start()` throws `leyyo.core.hub.signature.required`), since a hub area has nothing else to
  do than take commands.
- The hook server of leyyo/playbook-mono signs what it writes to the command channels with
  `HUB_SIGNING_KEY` (`hookChannels.write`) and refuses a service's post to them.
- An application that publishes scheduler commands to the broker itself (not through the central
  application) must sign them with the private key, or run without `HUB_VERIFY_KEY`.
- The scheduler has no key of its own (no `HUB_SCHEDULER_SIGNING_KEY`): it reads the hub's, as the
  areas without their own key do.

The broker carries no caller: without a key (outside production) whoever can publish on the topics is trusted, and a
trigger's payload reaches the job unchecked (a job declares no runtime type for it); `by` of a
transport or broker command is taken from its data (the HTTP path takes it from the claims), so
it tells who the central application says, not who proved it.

Without a store, a control holds only in the pod that received it and only until restart; with a
broker it reaches every pod but is still lost on restart. Durable control needs a store.

## 9. Testing

- `@leyyo/scheduler/testing`: `schedulerTesting.run(InvoiceScheduler, { payload })` runs a job at
  once and gives back its result, errors and progress, without waiting for its pattern.
- The shared suite every provider passes (`prv.4.2`).
- The memory store (`schedulers.attachMemory()`, or made by itself), so tests need no database;
  `schedulerTesting.reset()` forgets the attached stores too.

## 10. CLI

In this phase, together with leyyo/cli-mono and `@leyyo/build`: `leyyo list` gives the jobs with
their patterns and time zones (from the `scheduler` stereotype and the manifest);
`leyyo generate scheduler` writes the skeleton of a job.

## 11. Metrics

Built 2026-11-07 (`schedulerMetrics`, through `@leyyo/app-infra`; `nam.10`); since 2026-11-16
created through `metricFactory` of `@leyyo/core`, never through `@leyyo/app-infra` (`inf.8.1`):
`scheduler_runs_total{job, status}`, `scheduler_run_duration_seconds{job}`,
`scheduler_run_errors_total{job, name}`. `job` is the job's id, `status` its final `RunStatus`
(skipped and abandoned runs included), `name` an error's class name. The duration and the errors
are measured for executed runs only (not for skipped or cleared ones); the errors are those of
`errorCount`.

## 12. Adapting it

Everything the scheduler is plugged into is an interface or a contract, so a service of one's
own fits in without changing this repository:

| To write                           | Implement or extend                                                                        | Proved by             |
| ---------------------------------- | ------------------------------------------------------------------------------------------ | --------------------- |
| a timing library                   | `SchedulerProvider` and `SchedulerSetup` (`lastDue` for `'run-once'`, `matches` for ticks) | `schedulerSuite`      |
| a store (another database)         | `SchedulerStore` (`claimChange`, `lastScheduled` optional)                                 | `schedulerStoreSuite` |
| where the events go                | `SchedulerHook`, or a `HookTransport`                                                      | —                     |
| control from outside               | `SchedulerExtension` (calls `scheduler.commands`)                                          | —                     |
| a panel or manager receiving runs  | the receiver of a hook transport (`/leyyo/hooks/{channel}`)                                | —                     |
| a client of a service's control    | a `@Remote` extending `SchedulerApi`                                                       | —                     |
| commands from another broker topic | publish `TriggerJobCommand`, ... on `SCHEDULER_TOPICS`                                     | —                     |

The test suites (`schedulerSuite`, `schedulerStoreSuite`) live in `@leyyo/scheduler-testing`, a
test-only package (a dev dependency, with Vitest); the memory store stays in
`@leyyo/scheduler/testing`. Packages written outside Leyyo are named
`leyyo-scheduler-<tech>` (`prv.3.4`).

## 13. Not in this repository

A central manager, a panel, a chunk protocol, HMAC signatures, alerts and daily statistics.
Declarations to a central service are now the hook's `announced`
event (section 7); the server that receives them is not part of this repository.

## 14. Open questions

- Validating the payload of a manual trigger: a DTO class on `@Scheduler` (e.g. `payload: InvoicePayloadDto`), checked with `parseInput`. Built so far: the payload is passed as it is.
