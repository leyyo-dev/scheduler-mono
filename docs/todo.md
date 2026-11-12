# Later phases

Postponed on 2026-11-06 while designing (see `design.md`).

## Phase 2

- [1][mid] **Resuming**: build `canResume` of `@Scheduler` as decided on 2026-11-13 (design
  4.4.1): opt-in per job; a run gets the previous unfinished run in `ctx.previous` with its last
  progress, the `key` written by the job; a run with `canResume` that never wrote a `key` is
  logged once.

## Phase 3

- [2][low] **`misfirePolicy: 'run-once'`** (decided 2026-11-06): a time missed while every pod was
  down is run once at start (trigger `misfire`); needs a store. Phase 1 has only `'skip'`.

## Later

- [3][low] **Instances made while running** (2026-11-06): plugs are resolved at start, so a
  connection attached later (one per tenant, made on demand) cannot be given by name. Open: a
  factory or a callback in place of the reference
  (`store: (job) => sqlSchedulerStore(sqls.get(...))`), or a lookup at each use.
- [5][low] **Live progress**: no WebSocket or SSE yet; the panel polls the status endpoint. Since
  2026-11-08 the hook's `progressed` event goes out on the heartbeat tick when the progress
  changed, so a server that takes the hook events has it. Later `@leyyo/scheduler-ws` (once the
  `ws` area of leyyo exists) or an SSE endpoint in `@leyyo/scheduler-http`.
- [6][mid] **At least once**: build `delivery: 'at-least-once'` of `@Scheduler` as decided on
  2026-11-13 (design 6.1.2): opt-in per job, for idempotent jobs; a `running` record whose
  heartbeat stopped for a few beats is taken over by another pod (expiring claim, status
  `taken-over`, trigger `takeover`); a developer error without a store; with `canResume` the new
  run goes on from the dead run's progress.
- [7][low] **Document store**: the store on leyyo/document-mono (Couchbase `insert` fails on an
  existing key).
- [8][low] **Kubernetes CronJob provider** (the third provider, decided 2026-11-06):
  `@leyyo/scheduler-k8s`. A CronJob starts the service's image in a "one job" mode (the job's FQN
  in its env): the application starts, runs that job, records it and exits, like the AWS Lambda
  server provider. Heavy jobs leave the API pods; overlap and misfires are largely Kubernetes's
  (`concurrencyPolicy: Forbid`, `startingDeadlineSeconds`). The pattern lives in code and in the
  yaml: `leyyo generate` writes the CronJob yaml from the patterns. Depends on the devops topic
  (the Helm chart). The base is kept ready for it (`design.md`, section 3.2).
- [9][low] **Kubernetes `terminationGracePeriodSeconds`**: longer than the scheduler's
  `shutdownWaitMs` (30 s by default); a to-do of the devops topic.
- [10][low] **Hooks: `request` of a transport** (2026-11-08, `design.md` sections 7 and 8): the
  commands come only through `consume`; `request` is not used (no command needs an answer back
  yet).
- [11][low] **Hooks: remove the `SchedulerNotifier` alias** (2026-11-08): the
  `.scheduler({ notifiers })` option is gone; the deprecated alias is removed in the next version.
- [12][low] **Hooks: deprecate the notifiers** (2026-11-08): `brokerSchedulerNotifier` and
  `httpSchedulerNotifier` send only the start and the end of runs, on their own topics and route;
  once the transports of `@leyyo/broker` and `@leyyo/http` are published, decide whether to
  deprecate them in favour of `scheduler.hook(transport)`.
- [13][low] **Hooks: a timed change done twice** (2026-11-08): a due timed change is done by the
  first pod that reads the control; two pods may both do it and both send `applied` (same result).
  A claim of the change, if a server needs one event.
