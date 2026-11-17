# Later phases

Postponed on 2026-11-06 while designing (see `design.md`).

## Later

- [8][low] **Kubernetes CronJob provider: the yaml** (the third provider, decided 2026-11-06; the
  provider and the one job mode are built in `@leyyo/scheduler-k8s`, 2026-11-13, `design.md`
  section 3.3): `leyyo generate` writes the CronJob yaml from the patterns of `jobs` of
  `K8sCronJobProvider` (schedule, `timeZone`, `LEYYO_TASK=scheduler.run-job`, `LEYYO_TASK_ARGS`
  with the job's FQN, `concurrencyPolicy: Forbid`, `startingDeadlineSeconds`, `backoffLimit`), in
  leyyo/cli-mono. Depends on the devops topic (the Helm chart).
- [9][hot] **Kubernetes `terminationGracePeriodSeconds`**: above `INFRA_DRAIN_DELAY_MS` +
  `INFRA_FORCE_EXIT_AFTER_MS` and `LIFECYCLE_STOP_TIMEOUT_MS` of `@leyyo/core`, which cover
  `scheduler.drainBudgetMs` (60 s by default; infra
  warns at start when it does not); a to-do of the devops topic.
- [10][low] **Hooks: `request` of a transport** (2026-11-08, `design.md` sections 7 and 8): the
  commands come only through `consume`; `request` is not used (no command needs an answer back
  yet).

## From the notes (user, 2026-11-17)

- [14][mid] **A final catch on the background chains**: `void this._run(...)`
  (`base/src/scheduler.ts` near 504, 525, 534, 537, 860, 1802, 1858, 1870) rejects when `_open()`
  fails (the store, an extension) and ends the process. Also `http/src/run-feed.ts` near 236:
  overlapping polls (no in-flight guard) and no cap on SSE streams (audit 3, C5, R2).

## Docs out of date (user, 2026-11-17)

Found while writing `docs/use-cases.md`; the code is right, the docs follow it.

- [15][mid] The "Hooks" section of `workspaces/broker/README.md` has a sentence that does not parse.
- [16][mid] `docs/design.md` still says "draft ... no code yet"; every package is built.
