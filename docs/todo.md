# Later phases

Postponed on 2026-11-06 while designing (see `design.md`).

## Phase 2

- **Resuming** (decided 2026-11-06; a heavy topic): a run gets the last progress of the previous,
  unfinished run (`ctx.previous?.progress.key`) and may go on from there. Until then a job starts
  from the beginning and finds its own place (e.g. "the invoices not sent yet").

## Phase 3

- **`misfirePolicy: 'run-once'`** (decided 2026-11-06): a time missed while every pod was down is
  run once at start (trigger `misfire`); needs a store. Phase 1 has only `'skip'`.

## Later

- **Instances made while running** (2026-11-06): plugs are resolved at start, so a connection
  attached later (one per tenant, made on demand) cannot be given by name. Open: a factory or a
  callback in place of the reference (`store: (job) => sqlSchedulerStore(sqls.get(...))`), or a
  lookup at each use.
- **HTTP client by name** (2026-11-06): once http-mono has its pool of clients (`prv.6.4`),
  `httpSchedulerNotifier` takes a name too (`find: (name) => httpClients.find(name)`).
- **Live progress**: no WebSocket or SSE yet; the panel polls the status endpoint. Since
  2026-11-08 the hook's `progressed` event goes out on the heartbeat tick when the progress
  changed, so a server that takes the hook events has it. Later `@leyyo/scheduler-ws` (once the
  `ws` area of leyyo exists) or an SSE endpoint in `@leyyo/scheduler-http`.
- **At least once**: a run whose pod died is taken over by another pod (heartbeat and an expiring
  claim); today it is "at most once" and the run can only be cleared to `abandoned`.
- **Document store**: the store on leyyo/document-mono (Couchbase `insert` fails on an existing
  key).
- **Kubernetes CronJob provider** (the third provider, decided 2026-11-06): `@leyyo/scheduler-k8s`.
  A CronJob starts the service's image in a "one job" mode (the job's FQN in its env): the
  application starts, runs that job, records it and exits, like the AWS Lambda server provider.
  Heavy jobs leave the API pods; overlap and misfires are largely Kubernetes's
  (`concurrencyPolicy: Forbid`, `startingDeadlineSeconds`). The pattern lives in code and in the
  yaml: `leyyo generate` writes the CronJob yaml from the patterns. Depends on the devops topic
  (the Helm chart). The base is kept ready for it (`design.md`, section 3.2).
- **Kubernetes**: `terminationGracePeriodSeconds` longer than the scheduler's `shutdownWaitMs`
  (30 s by default); a to-do of the devops topic.
- **Hooks, what is left** (2026-11-08, `design.md` sections 7 and 8):
  - The commands come only through `consume`; `request` of a transport is not used (no command
    needs an answer back yet).
  - The `.scheduler({ notifiers })` option is gone; the deprecated `SchedulerNotifier` alias is
    removed in the next version.
  - `brokerSchedulerNotifier` and `httpSchedulerNotifier` send only the start and the end of runs,
    on their own topics and route; once the transports of `@leyyo/broker` and `@leyyo/http` are
    published, decide whether to deprecate them in favour of `scheduler.hook(transport)`.
  - A due timed change is done by the first pod that reads the control; two pods may both do it
    and both send `applied` (same result). A claim of the change, if a server needs one event.
