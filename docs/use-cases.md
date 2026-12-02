# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, what it
brings to a team, and why it is shaped this way.

## One run per scheduled time across pods (2026-11-06)

**Situation.** The nightly invoice job runs at 03:00. The service has three pods, so the invoices
go out three times. The team adds a Redis lock; one night Redis restarts during the run and the
lock is gone.

**In NestJS.** `@nestjs/schedule` runs every `@Cron` method on every pod; the docs leave the lock
to the team. The usual ways out are a hand-written lock, or moving the job to a BullMQ repeatable
job (`@nestjs/bullmq`), which runs once per time but turns a scheduled method into a queue, a
producer and a processor.

**What Leyyo offers.** A job stays a class with `@Scheduler`. Plugging in a store makes each
scheduled time run once, whichever pod sees it first:

```ts
@Scheduler({ pattern: '0 3 * * *', description: 'Sends the due invoices' })
export class InvoiceScheduler extends BaseScheduler<{ sent: number }> {
  override async run(ctx: SchedulerContext): Promise<{ sent: number }> { ... }
}

CronerProvider.create()
  .scheduler({ store: recordsSchedulerStore({ store: 'billing' }) }) // an entity store, by name
  .attach();
```

**What it brings.**

- Scaling a service out never runs a job twice; nothing to write for it.
- The claim lives in the database the service already has (PostgreSQL, MySQL, SQL Server,
  Oracle, MongoDB, Couchbase, ...: any entity store), never in a cache.
- `shouldRunOnStart` runs a job once per deploy with a store: three pods of one version run it
  once.
- Without a store the same code runs in one process, with the runs kept in memory: good for local
  work and tests.

**Why it is shaped this way.** The id of a scheduled run is a UUID v5 of the job and its time, so
every pod computes the same id and the first insert wins (`insertIfAbsent` of the record layer of
`@leyyo/entity-records`, on any entity store). Redis is not used: it is a cache only,
and a restart would lose the claim. The default guarantee is at most once per time.

**scheduler-u18**

**scheduler-e228** scheduler-t293 — pods that start together and create the collections (`shouldCreateCollections`) all start quietly: an object another pod made in the meantime counts as made

## A job that must not overlap, across pods (2026-11-06)

**Situation.** A job sometimes runs longer than its interval. The next run starts on another pod
while the first is still going, and both process the same records.

**In NestJS.** `@nestjs/schedule` knows only its own process; a running flag in memory does not
see the other pods.

**What Leyyo offers.** A job does not overlap unless it says `canOverlap: true`. With a shared
store a run of such a job holds the lock `scheduler:running:<job>` of `@leyyo/lock` while it runs
(renewed every beat, lock-2, 2026-12-02); a run on any pod that does not get it is recorded
`skipped` (`overlap`), and a run that loses it is aborted.

**What it brings.**

- No two runs of a job at once in the whole service, with a skipped record that says why.
- The running run of a job is one lock with a fence, so of two pods exactly one runs, on every
  entity store or on Redis; the lease is judged by the lock store's clock, not the pods'.

**scheduler-u19**

## History, progress and errors of each run (2026-11-06)

**Situation.** The job "ran" last night, but did it send all invoices? Which ones failed? The only
answer is in the logs of one pod, if they are still there.

**In NestJS.** `@nestjs/schedule` keeps no history. With BullMQ repeatable jobs a team gets job
states and can add `bull-board` for a view; progress per item and a "partial" result are code of
its own.

**What Leyyo offers.** Every run is a record (status, trigger, times, pod, progress, errors,
result) in the store. The job writes its progress and the errors of single items:

```ts
@Scheduler({ pattern: '0 3 * * *', onError: 'continue' })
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

**What it brings.**

- `scheduler.history(Job, { limit, offset })` and `scheduler.state(Job)` answer what ran, where and
  how it ended, for every pod.
- A run with item errors ends `partial` with `onError: 'continue'`, or `failed` at the first one
  with the default `stop`.
- The progress is written on the heartbeat, so a panel sees where a long run is.

**scheduler-u20**

## Taking over a dead pod's run and resuming where it stopped (2026-11-13)

**Situation.** A pod is killed in the middle of a two-hour import. The run is lost until the next
day, or, if it is restarted by hand, it starts again from the first record.

**In NestJS.** Nothing for `@nestjs/schedule`. BullMQ moves a stalled job back to the queue, but
going on from the last processed item is the job's own bookkeeping.

**What Leyyo offers.** Two options, each only when the job asks for it:

```ts
@Scheduler({ pattern: '0 3 * * *', delivery: 'at-least-once', canResume: true })
export class ImportScheduler extends BaseScheduler<{ imported: number }> {
  override async run(ctx: SchedulerContext): Promise<{ imported: number }> {
    const after = ctx.previous?.progress?.key; // the last record of the run that did not finish
    ...
  }
}
```

**What it brings.**

- `delivery: 'at-least-once'`: a run whose pod stopped beating for 3 heartbeats is taken over by
  another pod (the old record becomes `taken-over`, the new run has the trigger `takeover`).
- `canResume: true`: the run gets the previous unfinished run in `ctx.previous`, with the `key` the
  job wrote, and goes on from there.
- A run that loses its lease (the store took no heartbeat for two beats) has its `ctx.signal`
  aborted with `RunLeaseLostError`, so two pods do not work on it at once.

**Why it is shaped this way.** At most once stays the default: only a job that may run twice asks
for at-least-once, and it needs a store the pods share (with the store in memory it is a
developer error at start).

**scheduler-u21**

## A time missed while no pod ran (decided 2026-11-06, built 2026-11-13)

**Situation.** A deploy took the service down from 02:55 to 03:10. The 03:00 run never happened,
and nobody noticed until the customers did.

**In NestJS.** `@nestjs/schedule` skips the time silently.

**What Leyyo offers.** `misfirePolicy: 'run-once'`: at start the latest missed time of the pattern
runs once, with the trigger `misfire` and the id of that time's scheduled run, so one pod runs it
and a time that did run is not run again.

**What it brings.**

- A deploy, a crash or a scale to zero does not drop a daily job.
- The start fails when the setup cannot do it (`leyyo.scheduler.run-once-without-store`,
  `leyyo.scheduler.run-once-not-supported`), instead of silently skipping.

**Why it is shaped this way.** It needs a shared store that keeps the last planned time and a
timing provider that can tell the times of a pattern (croner; node-cron within 31 days). Skipping
stays the default, as most jobs do not want an old run.

**scheduler-u22**

## Timeout, cancel, manual runs with a payload, dry runs (2026-11-06)

**Situation.** A job hangs and holds its place forever. Support wants to run it now, for one
customer, or see what it would do without writing anything.

**In NestJS.** `@nestjs/schedule` has no timeout or cancel; a manual run is a controller the team
writes that calls the method, outside the job's context.

**What Leyyo offers.** `timeoutMs` and `scheduler.cancel(runId)` abort `ctx.signal` (the run ends
`timeout` or `cancelled`); `scheduler.trigger` runs a job now, with a payload and a dry-run flag:

```ts
const { runId, finished } = scheduler.trigger(InvoiceScheduler, {
  payload: { customerId: 'c-1' },
  isDryRun: true, // only for a job with canDryRun; otherwise DryRunRefusedError
  by: 'support@velo.example',
});
```

**What it brings.**

- A manual run is a recorded run like the others, with `triggeredBy`.
- A dry run is refused for a job that did not declare `canDryRun`, so it never writes by surprise.
- A timed-out run keeps its place until its job returns, so no second run starts beside it.

**scheduler-u23**

## Pausing, switching off and stopping jobs from outside (2026-11-06)

**Situation.** A partner's API is down for maintenance tonight. The sync job should pause from 22:00
to 06:00, on every pod, and stay paused if a pod restarts.

**In NestJS.** `SchedulerRegistry` can stop a cron job, in one process and until it restarts. The
other pods and a durable pause are code of the team's own.

**What Leyyo offers.** The job's control is kept apart from its declaration and stored:
`pause` / `resume`, `disable` / `enable`, `stopAll` / `startAll`, and timed changes that hold
while the central server is down:

```ts
await scheduler.pause(SyncScheduler, {
  reason: 'partner maintenance',
  from: new Date('2026-11-17T22:00:00Z'),
  until: new Date('2026-11-18T06:00:00Z'),
});
```

**What it brings.**

- With a store the control is durable and shared; every pod reads it before each run.
- Skipped runs are recorded with the reason (`paused`, `disabled`, `stopped`).
- The code still wins: a job whose `isEnabled` is `false` is never timed, and `enable` does not
  change it.
- A due timed change is claimed in the store, so the hooks hear `applied` once, not once per pod.

**scheduler-u24**

## Remote control over HTTP, never open, with a live feed (2026-11-06)

**Situation.** Operations want a panel: list the jobs, see the runs live, trigger, pause, cancel.

**In NestJS.** The team writes the controller over `SchedulerRegistry`, the history, the guard and
the live updates itself.

**What Leyyo offers.** `httpSchedulerApi` opens the endpoints of `SchedulerApi` under
`/leyyo/scheduler/...`, only when the setup asks for them, and only with `authorize`:

```ts
CronerProvider.create()
  .scheduler({
    extensions: [httpSchedulerApi({ authorize: (call, ctx) => ctx.find(AUTH_SCHEME) === 'jwt' })],
  })
  .attach();
```

**What it brings.**

- Jobs, state, paged history, trigger, pause, resume, enable, disable, timed changes, cancel,
  clear, stop-all and start-all, without a line of controller code.
- `GET /leyyo/scheduler/events` streams the runs of every pod as server-sent events, read from the
  store while a client listens. A pod keeps at most `maxEventStreams` (100) streams open; the one
  over gets 503 `EventStreamLimitError` with `Retry-After`, so many panels or a client that
  reconnects in a loop never hold every connection of the pod, and a slow store never stacks
  reads.
- Who did it is the authenticated caller (the `sub` of its claims), never a field of the body.
- Another service calls the endpoints with `@Remote`, extending `SchedulerApi`.

**Why it is shaped this way.** The routes stop and start every job of a service, so `authorize` is
required (`leyyo.scheduler.http.no-authorize` without it); a service that trusts every caller
writes `authorize: () => true` and says so.

**scheduler-u25** scheduler-t214, scheduler-t215

## Commands over a broker or a hook, aimed at one service and signed (2026-11-08, 2026-11-15)

**Situation.** A central manager controls the jobs of twenty services. Over HTTP it would need the
address of every pod; a pause must reach all of them, a trigger only one.

**In NestJS.** Nothing; a team would build its own topics and consumers.

**What Leyyo offers.** `brokerSchedulerCommands('events')` (or a hook transport attached with
`scheduler.hook(transport)`) takes the commands on `scheduler.trigger-job`, `pause-job`, ...,
`stop-all`. A trigger and a clear go to one pod of each service, the other commands to every pod.

```ts
CronerProvider.create()
  .scheduler({ extensions: [brokerSchedulerCommands('events')] })
  .attach();
```

**What it brings.**

- Every path (HTTP, broker, hook transport) runs through the same `scheduler.commands`.
- A command names its `service`; `stop-all`, `start-all` and `trigger-job` without one are dropped
  with a warning, so `stop-all {}` cannot stop the jobs of every service on the topic.
- With `HUB_VERIFY_KEY` set only commands the central application signed (Ed25519,
  `hubSigning`) run; unsigned, changed, expired or replayed ones are dropped.

**Why it is shaped this way.** A broker carries no caller: without a key whoever can publish on the
topics is trusted, and a trigger's payload reaches the job unchecked, so a job that takes one
checks it.

**scheduler-u26**

## Hooks and metrics for every run (2026-11-08)

**Situation.** A team wants an alert when the invoice job fails, and a dashboard of run durations.

**In NestJS.** Code in each job, or a wrapper; metrics through a community package such as
`@willsoto/nestjs-prometheus`, wired by hand.

**What Leyyo offers.** `scheduler.hook(...)` hears `announced`, `started`, `progressed`,
`finished`, `beat`, `controlChanged` and `drained`; the metrics `scheduler_runs_total{job, status}`,
`scheduler_run_duration_seconds{job}` and `scheduler_run_errors_total{job, name}` appear once
`@leyyo/app-infra` is imported.

```ts
scheduler.hook({ finished: (run) => alerts.check(run) }); // never blocks the run
scheduler.hook(transport, { keepsHistory: true }); // a server of your own keeps the history
```

**What it brings.**

- A central server builds a registry of every job from `announced` and follows every run.
- A failing hook never fails a run; it is logged and dropped.
- `SchedulerHost` reports its drain budget to the core, so the shutdown of `@leyyo/app-infra` warns
  when its force exit would cut the jobs short.

**scheduler-u27**

## Kubernetes times the jobs: the one job mode (2026-11-13)

**Situation.** A heavy monthly report eats the memory of the API pods while they serve traffic.
The team wants it in its own pod, started by a Kubernetes CronJob, from the same image.

**In NestJS.** A second entry point, often with the community package `nest-commander`, and the
history, the claim and the controls are lost on that path.

**What Leyyo offers.** `K8sCronJobProvider` times nothing in the process. A CronJob starts the
image with `LEYYO_TASK=scheduler.run-job` and the job's FQN; the application starts without
serving, runs the job through `scheduler.runDue(job, scheduledAt)`, records it and exits:

```ts
K8sCronJobProvider.create()
  .scheduler({ store: recordsSchedulerStore({ store: 'main' }) })
  .attach();
```

**What it brings.**

- Heavy jobs leave the API pods; the API pods still take manual triggers and the remote control.
- The run is claimed in the store, so a time Kubernetes starts twice in the same minute runs once,
  and a paused or disabled job is skipped.
- A failed run fails the task, so the pod exits with an error and the Job is marked failed.
- Patterns are checked at start against what a CronJob accepts (no seconds, the CronJob's
  `timeZone`).

**Why it is shaped this way.** A pod cannot read the time its CronJob scheduled, so a run without a
time is the one of the minute the pod started; `concurrencyPolicy: Forbid` keeps two pods of a
CronJob apart. `misfirePolicy: 'run-once'` is refused here: missed times are the CronJob's
`startingDeadlineSeconds`.

**scheduler-u28**

## The CronJob yaml from the code (planned, todo [8])

**Situation.** The CronJob yaml repeats what the code already says (the pattern, the time zone, the
job's FQN), and the two drift apart.

**What is planned.** `leyyo generate` in leyyo/cli-mono writes the CronJob yaml from the `jobs` of
`K8sCronJobProvider`: schedule, `timeZone`, `LEYYO_TASK`, `LEYYO_TASK_ARGS`,
`concurrencyPolicy: Forbid`, `startingDeadlineSeconds`, `backoffLimit`. It depends on the Helm
chart of the devops topic.

**In NestJS.** Nothing generates it; the yaml is written by hand.

**scheduler-u29**

## Testing a job without waiting for its time (2026-11-06)

**Situation.** A test of a nightly job should not wait until 03:00 or need a database.

**In NestJS.** A test calls the method directly, outside the scheduler, with no context, progress
or error handling.

**What Leyyo offers.** `@leyyo/scheduler/testing`: `schedulerTesting.run(Job, { payload })` runs a
job at once through the engine and returns its run record; `ManualSchedulerProvider` makes a job
due when a test calls `tick(id, at)`; the memory store needs no database, and `schedulerSuite` (of `@leyyo/scheduler-testing`) is
the shared suite every timing provider passes.

```ts
const run = await schedulerTesting.run(InvoiceScheduler, { payload: { customerId: 'c-1' } });
```

**What it brings.**

- The test runs the same path as production: context, progress, errors, status.
- A new timing provider proves itself against the same suite.

**scheduler-u30**

## A job loaded only when it is due (2026-11-27)

**Situation.** A service has a monthly billing report and a nightly export, each with its own heavy
dependencies (a PDF library, a spreadsheet writer). They run once a day or once a month, on one pod
of ten, yet every pod imports them at start and keeps them in memory all day.

**In NestJS.** `@nestjs/schedule` finds `@Cron` methods on providers when the module is created,
so the job's module and its dependencies are loaded at start on every pod. `LazyModuleLoader` loads
a module on demand, but the schedule does not use it; a team writes a timer that imports the module
itself, outside the scheduler, its locks and its records.

**What Leyyo offers.** A lazy job is declared by the FQN of its class and found through a unit of
`@leyyo/core`; its file is imported only by the pod that claims a run of it, or a set time before
its next run.

```ts
export const reportsUnit = defineUnit('velo.reports.ReportsUnit', {
  entries: { 'velo.reports.ReportScheduler': () => import('./report.scheduler.ts') },
});
scheduler.lazy('velo.reports.ReportScheduler', { pattern: '0 3 1 * *', timeoutMs: 600_000 });
```

**What it brings.**

- The start does not wait for jobs it will not run, and the pods that never win a claim never load
  them.
- The declaration is still checked at start: a broken pattern stops the deploy, not the first run.
- The panel, the commands and the HTTP plug see the job before it is loaded: its state, its history,
  pause and trigger work by FQN.
- A file that does not load fails its run with a developer error, logged once; the scheduler and the
  other jobs go on.

**scheduler-u241** scheduler-t231, scheduler-t232, scheduler-t234, scheduler-t235, scheduler-t236, scheduler-t237, scheduler-t240, scheduler-t291, scheduler-t246, scheduler-t247

**scheduler-e242** scheduler-t239 — a load that fails is forgotten: the next run of the job tries the load again instead of marking the job broken for the life of the pod (a module whose top level threw stays failed in the module cache of Node.js, so that one needs a restart)

**scheduler-e243** scheduler-t233, scheduler-t238 — the checks stay at start: a broken pattern or an FQN no unit lists stops it, and a lazy class imported early that declares options is refused at mount

**scheduler-d244** scheduler-t238 — declaring the pattern on the class (`@Scheduler({ pattern })`) of a lazy job: it would be a second source, unknown until the class loads, so it is refused; the class carries `@Scheduler()` only

**scheduler-u255** scheduler-t248, scheduler-t249, scheduler-t250, scheduler-t251, scheduler-t252, scheduler-t253, scheduler-t254

## A lazy job that keeps its options on its class (2026-11-27)

**Situation.** The nightly report of a service should load only when it is due, but its team wants
its pattern and timeout where every other job has them: on `@Scheduler` of the class, not in a
`scheduler.lazy(...)` call and a unit in another file.

**In NestJS.** `@Cron` is read from the loaded provider, so a scheduled method is always loaded at
start; there is no lazy form to compare with.

**What Leyyo offers.** `@Lazy()` on the job. `leyyo gen` copies the literal options of its
`@Scheduler` into `src/leyyo.lazy.gen.ts`; the scheduler times the job from that record at start,
importing nothing, and the pod that claims a run imports the file. When the class loads, its
options are compared with the record: a difference is the developer warning
`leyyo.core.lazy.stale.record`, and the job keeps the recorded options until the next start.

```ts
@Fqn(FQN)
@Lazy()
@Scheduler({ pattern: '0 3 * * *', timeoutMs: 600_000 })
export class ReportScheduler extends BaseScheduler { ... }
```

**What it brings.**

- One declaration, on the class, as for an eager job; no unit and no `scheduler.lazy` to keep in
  step.
- A broken pattern in the record still stops the start, before anything is imported.
- A forgotten `leyyo gen` is named at the first load, not discovered when the job runs at the old
  hour.

**scheduler-u266** scheduler-t264, scheduler-t265

**scheduler-e267** scheduler-t265 — a job marked `@Lazy()` but loaded at start (`LEYYO_LAZY=off`, an early import) is mounted from its class as an eager job, and its record is only compared with it

**scheduler-e268** scheduler-t265 — a job marked `@Lazy()` and declared with `scheduler.lazy` too fails the start with `leyyo.scheduler.duplicate-job`

## A nightly job with a heavy library frees its memory after each run

**Situation.** A nightly job builds a report with a large spreadsheet library. Lazy, it is not
imported at start, but the pod that ran it once keeps the library in memory until it is restarted:
every pod that ever claimed the run carries it for a few minutes of work a day. The team does not
want a Kubernetes CronJob, an image and a yaml for one job.

**In NestJS.** `@Cron` runs on the main thread of a provider loaded at bootstrap; freeing a
library means a `worker_threads` worker written by hand (its own DI, config, logs and progress
messages) or a CronJob outside the application.

**What Leyyo offers.** `@Lazy() @Isolated()` on the job. The scheduler times it from its record
and runs each run in a worker of its own, terminated after the run; the main thread never imports
the class. The run keeps its `cron` context, its correlation id and log lines, its progress and
added errors, its timeout, cancel and drain, and its record, as any job's.

```ts
@Fqn(FQN)
@Lazy()
@Isolated()
@Scheduler({ pattern: '0 3 * * *', timeoutMs: 600_000 })
export class ReportScheduler extends BaseScheduler { ... }
```

**What it brings.**

- The library is in memory only while the job runs; the pod returns to its usual size after it.
- No CronJob, image or yaml: the job stays in the application, declared like its other jobs.
- A record that no longer fits the class is warned about in the worker
  (`leyyo.scheduler.isolated.stale.record`), and a record that names the wrong file fails the run
  instead of running another class.

**scheduler-u271** scheduler-t269, scheduler-t270

## Jobs run by a platform cron, without a timer (2026-11-27)

**Situation.** A service runs where no process stays up (an edge isolate, a function); the platform
calls it once a minute and the nightly report must still run at 03:00 in its own time zone, once.

**In NestJS.** `@nestjs/schedule` needs a running process with timers; on a platform cron the team
writes a handler that decides which jobs are due and has no claim, control or record.

**What Leyyo offers.** The round `leyyo.scheduler` of `scheduledRounds` (`@leyyo/core`), added by
`SchedulerHost`, calls `scheduler.runTick(at, cron?)` at every tick: the timing provider's pure
matcher picks the jobs due at that minute, each in its time zone, and every one runs as a timed run
would. The scheduled handler calls only `scheduledRounds.run`.

```ts
await scheduledRounds.run({
  at: new Date(controller.scheduledTime),
  cron: controller.cron,
  waitUntil: ctx.waitUntil.bind(ctx),
});
```

**What it brings.**

- Two ticks of one minute, two isolates, or a pod with a timer of the same minute run a job once.
- Paused, disabled and stopped jobs are skipped and recorded, as at a timed run.
- A lazy job is imported only by the one that claims its run.
- The tick is also a beat: a dead run of an at-least-once job is taken over.

**scheduler-e256** scheduler-t250 — a platform calling a few seconds late, or twice in a minute: the tick is cut to the minute, so both are the same scheduled run and the claim keeps one

**scheduler-e257** scheduler-t254 — a provider that cannot match patterns (the Kubernetes CronJob one): only the pattern that fired runs, and a tick without it is refused instead of running nothing silently

**scheduler-d258** scheduler-t254 — taking `cron` as a filter or comparing it with a job's pattern when a matcher exists: the platform's trigger is in its own time zone, so a job of another zone would run at the wrong hour, and a job without its own trigger would never run

**scheduler-d276** scheduler-t273 — adding the round only when no timing provider times jobs: the round runs only when a platform calls it, and a minute a timer ran already has the same run id and claim, so adding it always costs nothing and needs no setting

**scheduler-e277** scheduler-t274, scheduler-t275 — a stop while a beat's takeover or a run's heartbeat write is still on its way: both are deferred work, so the stop waits for them before the store closes

## The jobs of the application, not of the process (2026-11-28)

**Situation.** A test starts an application with its own `classes`: the scheduler host and one
job. The test file also defines jobs with a bad pattern or a bad time zone, for other tests.
Mounting every job of the process would fail the start, or time a job the application never
listed.

**In NestJS.** A `@Cron` method runs when its provider is part of a module the application
imports; the module graph decides.

**What Leyyo offers.** `SchedulerHost` mounts the `@Scheduler` classes of its application's
container (`containerOf(this)`), and takes their instances, lazy jobs' included, from it, as the
HTTP server and the broker listeners do. `scheduler.mount({ container })` and
`scheduler.mount({ jobs })` choose the same way by hand; `scheduler.mount()` takes the global
container.

```ts
const lifecycle = testTool.lifecycle([SchedulerHost, CountScheduler]);
await lifecycle.start();
scheduler.jobs; // ['CountScheduler']
```

**What it brings.**

- Two applications, or two tests, in one process time only their own jobs.
- The overrides of a test container reach the jobs' instances.

**scheduler-u279** scheduler-t278

## At parity with NestJS

- `@Scheduler` with a cron pattern and a time zone, timed in the process by croner
  (`@leyyo/scheduler-croner`, with seconds) or node-cron (`@leyyo/scheduler-node-cron`):
  `@nestjs/schedule` has the same with `@Cron`. Leyyo's difference starts once a store, a broker or
  the HTTP plug is added.
- Repeatable jobs inside a queue (BullMQ `repeat`, through `@nestjs/bullmq`): Leyyo keeps them in
  the scheduler instead; here NestJS with BullMQ is closer to the queue.

**scheduler-u31**
