# Contributing

Leyyo monorepo of scheduled jobs (the leyyo `mon` rules). The base package `@leyyo/scheduler`
lives in `workspaces/base`; every other package is `@leyyo/scheduler-{role}` in
`workspaces/{role}`: the timing providers (`croner`, `node-cron`) and the plugs (`sql`, `broker`,
`http`). The root `workspaces` field lists them in build order. The design and its decisions are
in `docs/design.md`, the later phases in `docs/todo.md`; `workspaces.md` lists the packages
planned. The developer tools (version, commit, publish, banner) come from the global leyyo CLI
(`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/scheduler` is a peer dependency of every other package, linked with `"*"` as a dev
  dependency.
- The timing is the `scheduler` area of providers (`prv`); the library of a provider is installed
  by that provider only and re-exported from it (croner from `@leyyo/scheduler-croner`).
- A plug builds on the base package of its kind, never on a driver: `@leyyo/sql`,
  `@leyyo/broker`, `@leyyo/http` and `@leyyo/server` come from the registry and are peer
  dependencies of their plug.
- A plugged instance is taken by name, token or object (`prv.6.3`).
- No package reads environment variables, except the time zone (`TZ`) read once at start.
- There is no `scheduler-contracts` and no `scheduler-types`.
- Inside this repository packages resolve to their source through the `@leyyo/scheduler-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Every package registers itself with `packageGuard` in `src/guard.ts`, the first import of its
  `index.ts`.
- Error texts live in `src/assets/i18n/en.json` (the leyyo `txt` rule); a test checks them.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, with hierarchical ids.
- Test runs are quiet: console output shows only for failing tests.
- Every timing provider runs the shared suite of `@leyyo/scheduler/testing`. The store tests run
  on the memory store, and the SQL store on SQLite in memory; PostgreSQL only when `SQL_POSTGRES_HOST`
  is set (with `SQL_POSTGRES_PORT`, `_DATABASE`, `_USER`, `_PASSWORD`; the values of `my-postgres`
  in the Docker catalog). The broker plug runs on the memory broker of `@leyyo/broker/testing`.

## Before committing

`npm run check` must pass. Every commit raises the version, the same in every workspace:
`leyyo commit "<message>"` raises the build number when needed. The pre-commit hook
(`leyyo guard`) refuses a commit whose version is not greater than the one in `HEAD`.
