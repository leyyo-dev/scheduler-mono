# Later phases

Postponed on 2026-11-06 while designing (see `design.md`).

## Later

- [8][low] **Kubernetes CronJob provider: the yaml** (the third provider, decided 2026-11-06; the
  provider and the one job mode are built in `@leyyo/scheduler-k8s`, 2026-11-13, `design.md`
  section 3.3): `leyyo generate` writes the CronJob yaml from the patterns of `jobs` of
  `K8sCronJobProvider` (schedule, `timeZone`, `LEYYO_TASK=scheduler.run-job`, `LEYYO_TASK_ARGS`
  with the job's FQN, `concurrencyPolicy: Forbid`, `startingDeadlineSeconds`, `backoffLimit`), in
  leyyo/cli-mono. Depends on the devops topic (the Helm chart).
- [9][low] **Kubernetes `terminationGracePeriodSeconds`**: longer than the scheduler's
  `shutdownWaitMs` (30 s by default); a to-do of the devops topic.
- [10][low] **Hooks: `request` of a transport** (2026-11-08, `design.md` sections 7 and 8): the
  commands come only through `consume`; `request` is not used (no command needs an answer back
  yet).
- [12][low] **Hooks: deprecate the notifiers** (2026-11-08): `brokerSchedulerNotifier` and
  `httpSchedulerNotifier` send only the start and the end of runs, on their own topics and route;
  once the transports of `@leyyo/broker` and `@leyyo/http` are published, decide whether to
  deprecate them in favour of `scheduler.hook(transport)`.
