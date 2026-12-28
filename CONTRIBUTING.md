# Contributing

Leyyo monorepo of scheduled jobs (the leyyo `mon` rules). The base package `@leyyo/scheduler`
lives in `workspaces/base`; every other package is `@leyyo/scheduler-{role}` in
`workspaces/{role}`: the timing providers (`croner`, `node-cron`, `k8s`) and the plugs (`records`,
`broker`, `http`). The root `workspaces` field lists them in build order. The design and its decisions are
in `docs/design.md`, the later phases in `docs/todo.md` of leyyo/common-mono; `workspaces.md` lists the packages
planned. The developer tools (version, commit, publish, banner) come from the global leyyo CLI
(`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/scheduler` is a peer dependency of every other package, linked with `"*"` as a dev
  dependency.
- `@leyyo/lock` (leyyo/lock-mono, from the registry) is a peer dependency of `@leyyo/scheduler`
  (lock-2, 2026-12-02): a job that cannot overlap holds `scheduler:running:<job>` on a store
  without an overlap check of its own; the tests attach a memory lock store (`locks.attachMemory()`).
- The timing is the `scheduler` area of providers (`prv`); the library of a provider is installed
  by that provider only and re-exported from it (croner from `@leyyo/scheduler-croner`).
- A plug builds on the base package of its kind, never on a driver: `@leyyo/entity`,
  `@leyyo/record`, `@leyyo/broker`, `@leyyo/http` and `@leyyo/server` come from the
  registry and are peer dependencies of their plug.
- A plugged instance is taken by name, token or object (`prv.6.3`), resolved at start, or by a
  function (`PlugFactory`) resolved at every use; a plug checks `plugs.isFactory(ref, kind)` and
  prepares each object a function gives the first time (tables, collections).
- No package reads `process.env`: the settings come from `SchedulerConfig` (`SCHEDULER_*`, options
  in code win) and the time zone from `TZ` of `CommonConfig` of `@leyyo/core`. The one
  job mode of `@leyyo/scheduler-k8s` takes its job from the task arguments of `@leyyo/core`
  (`LEYYO_TASK_ARGS`), which the core reads.
- There is no `scheduler-contracts` and no `scheduler-types`.
- Inside this repository packages resolve to their source through the `@leyyo/scheduler-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Every package registers itself with `packageGuard` in `src/leyyo/guard.ts`, the first import of its
  `index.ts`.
- Hooks (leyyo/common-mono's `docs/hooks.md`, section 5): `scheduler.hook(hookOrTransport)` puts a
  `SchedulerHook` or a transport into core's `HookSet`; the engine emits through `_emit`, never
  awaited, never built without a hook. Every command, from a transport, the broker plug or the
  HTTP endpoints, goes through `SchedulerCommands` (`scheduler.commands`, `scheduler.runCommand`);
  a new command gets a method there, a channel in `SCHEDULER_COMMAND_CHANNELS`, a case in the
  router of `commands.ts` and a route in `SchedulerApi`; its data type extends
  `SchedulerCommandTarget` (the optional `service` the router checks before running it). The
  router opens every command with `hubSigning` of core first (dropped without a valid signature
  while a hub key is set); a command that could reach every service (`stop-all`, `start-all`,
  `trigger-job`) goes into `SCHEDULER_TARGETED_CHANNELS`, so it is dropped without `service`.
  Never check a signature or a target in a plug of its own: every path goes through the router.
- Importing the package starts nothing: `SchedulerHost` joins the lifecycle on import, so it and
  `scheduler.start()` do nothing while `scheduler.isConfigured` is false (no job, no timing
  provider). Nothing at module level may open, time or emit.
- A new field of the run record or of the control goes into the memory store, the records store
  (a field of its JSON body; a field a query reads gets an index there) and the shared store
  suite. A new method of `SchedulerStore` the same; an optional one (`claimChange`,
  `lastScheduled`) keeps stores written outside Leyyo working.
- Error texts live in `src/assets/i18n/en.json` (the leyyo `txt` rule); a test checks them.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, named by their id
  (`[scheduler-t12] ...`, numbers from `commands/next-id.cjs` of leyyo/common-mono).
- `describe`/`test` are imported from `vitest` (never `it`); assertions use `node:assert`
  (`import { strict as assert } from 'node:assert'`), and `testMatch` of `@leyyo/core/testing`
  where it has no form (`same`, `like`, `error`, `anyOf`, `text`, `someOf`). Never Vitest's
  `expect`; ESLint asks for `test` and for an assertion in every test.
- Test runs are quiet: console output shows only for failing tests.
- `npm run test:dist` runs the tests on the built packages (after `npm run build`);
  `LEYYO_TEST_MODE` is `dist` then, `source` otherwise (`vitest.shared.ts`). What a package exports
  is imported by its name, never from `../src/...`; a test reaches an internal through the public
  API where it can (the records store through `SchedulerRecords`, `recordsStoreOf` of
  `workspaces/records/test/records-store.ts`). A test that needs an internal module itself (the run
  feed of `@leyyo/scheduler-http`) is a test of the sources only: it is skipped under `dist`
  (`test.skipIf(IS_DIST)` / `describe.skipIf(IS_DIST)`) and loads the module with
  `await import(...)` in a `beforeAll` or in the test, never with a static import, which would
  register the package's classes a second time beside the built copy (`FQN "…" is already used`)
  (2026-12-23).
- The shared test helpers come from the registry: `guardSuite` of `@leyyo/test/vitest` is every
  package's `guard.test.ts`; `testTool` of `@leyyo/core/testing` gives the config sources, the
  rejection reader, `settle(ms)` and the server keys (`envOf`). The base keeps its own
  `FakeTransport` (`test/fake.ts`): its `deliver` answers whether a consumer took the command, it
  lists the stopped channels and its consume mode defaults to `shared`.
- Every timing provider runs the shared suite (`schedulerSuite` of `@leyyo/scheduler-testing`, a dev
  dependency next to Vitest). The store tests (`schedulerStoreSuite`) run on the memory store, and the records store on the
  memory record store of `@leyyo/entity/testing` always; on PostgreSQL, MySQL, MongoDB and
  Couchbase only when their keys are set (`SQL_POSTGRES_*`, `SQL_MYSQL_*`, `DOCUMENT_MONGODB_*`,
  `DOCUMENT_COUCHBASE_*`, with `couchbase://127.0.0.1:41210?network=external`; the values of the
  `ly-*` containers in the leyyo catalog). The broker plug runs on the memory broker of
  `@leyyo/broker/testing`.
- A run against the real servers is recorded in `docs/real-runs.json`: every suite gated on a
  server's keys says what it runs against (`vitestKit.useRealRun(...)` of `@leyyo/test/vitest`,
  first in its `describe`). Record with a full run, the server keys set and `LEYYO_REAL_RUNS=1`
  (`LEYYO_REAL_RUNS=1 npm test`), never with a filter (`-t`, one file): the line counts the tests
  that ran. Without the switch nothing is written.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of each
package it changes and leaves the others as they are. Stage the files (`git add`), then
`leyyo commit "<message>"` raises the build number of the changed packages when needed
(`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook
(`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves the
version of a package that did not change.
