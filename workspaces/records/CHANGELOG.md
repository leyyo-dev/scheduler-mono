# Changelog

## 2.0.25 (2026-12-28)

JobRunCancelledError names a cancelled run (common-2286); leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.24 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.23 (2026-12-25)

tests: ids used twice get their own (search-t490, search-t491, scheduler-t406, scheduler-t407)

## 2.0.22 (2026-12-25)

scheduler: a schedule runs once with several instances and after failures; record state outside the caller's transaction

## 2.0.21 (2026-12-24)

the lock takes the record packages that try a lost creation race again (scheduler-375)

## 2.0.20 (2026-12-23)

tests: the suite passes against the built packages (test:dist); internals read from the source only

## 2.0.19 (2026-12-23)

tests: suites against real servers record their run with vitestKit.useRealRun (site-33)

## 2.0.18 (2026-12-11)

scheduler: the memory reason without a loaded config is read from the sources (no config error); SchedulerRecords.attach() gives RecordsSchedulerStore; README lists the schedulers API

## 2.0.17 (2026-12-11)

scheduler-mono: raise the floors the publish asked for

## 2.0.16 (2026-12-11)

scheduler: stores on the store convention

## 2.0.15 (2026-12-10)

scheduler: bound final writes only during drain, purge never holds a run; missed-time tests on recent dates

## 2.0.14 (2026-12-10)

Scheduler: bounded cleanup and final writes, awaited node-cron tasks, a monotonic start window

## 2.0.13 (2026-12-07)

Docs: RECORD_TABLE_PREFIX, the new name of the record table prefix

## 2.0.12 (2026-12-07)

Move to @leyyo/record: record stores, drivers and RecordStoreHost replace the entity store names

## 2.0.11 (2026-12-07)

Depend on the stable lock 2.0

## 2.0.10 (2026-12-07)

Start scheduler work only after the lifecycle start completes

## 2.0.9 (2026-12-04)

scheduler: close the run of a dead pod as abandoned

## 2.0.8 (2026-12-03)

records: raise the scheduler floor to 2.0.54
