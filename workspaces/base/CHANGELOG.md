# Changelog

## 2.0.81 (2026-12-30)

test: the hub tests run against MemoryHub of @leyyo/common-testing

## 2.0.80 (2026-12-28)

JobRunCancelledError names a cancelled run (common-2286); leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.79 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.78 (2026-12-25)

test: a drain that begins as a run ends waits until its lock is freed (scheduler-t408)

## 2.0.77 (2026-12-25)

ctx.markDone: a shutdown after it leaves the run its end and it never runs again; SCHEDULER_STORE_TIMEOUT_MS

## 2.0.76 (2026-12-25)

an at-least-once run cut short by a shutdown runs again on another pod; the takeover of a dry run stays a dry run

## 2.0.75 (2026-12-25)

scheduler: a schedule runs once with several instances and after failures; record state outside the caller's transaction

## 2.0.74 (2026-12-23)

the memory reason: a blank option no longer hides the variable, and the first use checks a store that no start checked (prd.12)

## 2.0.73 (2026-12-16)

A job gets the fence token of its lock as ctx.fence (scheduler-17)

## 2.0.72 (2026-12-16)

A triggered run takes the propagated context of its call (scheduler-317)

## 2.0.71 (2026-12-16)

trigger(Job) keeps the correlation id of the call it runs in (scheduler-317)

## 2.0.70 (2026-12-16)

Tests of the isolated job paths: dry run, cancel, termination, LEYYO_LAZY=off, a lost error (scheduler-272)

## 2.0.69 (2026-12-16)

clear(runId) closes a run through the store's abandon (scheduler-326)

## 2.0.68 (2026-12-16)

The result of a job may be an interface (scheduler-312)

## 2.0.67 (2026-12-14)

Start the scheduler in @OnServe, after the checks of the start (common-1774)

## 2.0.66 (2026-12-11)

use backgroundWork's { isPending } instead of deferring the run by hand (common-1567)

## 2.0.65 (2026-12-11)

scheduler: the memory refusal leads with the one-line reason for a single-pod application (common-1872)

## 2.0.64 (2026-12-11)

scheduler: the memory reason without a loaded config is read from the sources (no config error); SchedulerRecords.attach() gives RecordsSchedulerStore; README lists the schedulers API

## 2.0.63 (2026-12-11)

scheduler: the overlap fix text drops a stray import; the memory exception warns one pod only; the README says which refusal comes first

## 2.0.62 (2026-12-11)

scheduler: stores on the store convention

## 2.0.61 (2026-12-10)

scheduler: warn about the memory store outside development and test (scheduler-315)

## 2.0.60 (2026-12-10)

scheduler: bound final writes only during drain, purge never holds a run; missed-time tests on recent dates

## 2.0.59 (2026-12-10)

Scheduler: bounded cleanup and final writes, awaited node-cron tasks, a monotonic start window

## 2.0.58 (2026-12-07)

Move to @leyyo/record: record stores, drivers and RecordStoreHost replace the entity store names

## 2.0.57 (2026-12-07)

Depend on the stable lock 2.0

## 2.0.56 (2026-12-07)

Start scheduler work only after the lifecycle start completes

## 2.0.55 (2026-12-04)

scheduler: close the run of a dead pod as abandoned

## 2.0.54 (2026-12-03)

README: the scheduled entry starts with lifecycle.startOnce
