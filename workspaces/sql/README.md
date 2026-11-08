<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                    ░██                        ░██          ░██
                    ░██                        ░██          ░██
 ░███████  ░███████ ░████████  ░███████  ░████████░██    ░██░██ ░███████ ░██░████
░██       ░██    ░██░██    ░██░██    ░██░██    ░██░██    ░██░██░██    ░██░███
 ░███████ ░██       ░██    ░██░█████████░██    ░██░██    ░██░██░█████████░██
       ░██░██    ░██░██    ░██░██       ░██   ░███░██   ░███░██░██       ░██
 ░███████  ░███████ ░██    ░██ ░███████  ░█████░██ ░█████░██░██ ░███████ ░██

                    ░██
                    ░██
 ░███████  ░████████░██
░██       ░██    ░██░██
 ░███████ ░██    ░██░██
       ░██░██   ░███░██
 ░███████  ░█████░██░██
                 ░██
                 ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 sql
🟩 database

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/scheduler-sql

The SQL store of `@leyyo/scheduler`, on a connection of `@leyyo/sql` (never a driver): one run per
scheduled time across pods, the run history and the remote control of the jobs. PostgreSQL and
SQLite for now.

```ts
import { SqlPostgres } from '@leyyo/sql-postgres';
import { CronerProvider } from '@leyyo/scheduler-croner';
import { sqlSchedulerStore } from '@leyyo/scheduler-sql';

SqlPostgres.create('billing').configure({ host, database, user, password }).attach();

CronerProvider.create()
  .scheduler({ store: sqlSchedulerStore('billing') }) // a name, a token or the connection itself
  .attach();
```

A run's id is the primary key of `scheduler_runs`: a scheduled run gets the same id on every pod,
so the first insert wins (`INSERT ... ON CONFLICT (run_id) DO NOTHING`). The same statement skips
the run (`overlap`) when another run of the job is still going with a fresh heartbeat.

## Tables

`sqlSchedulerStore(ref, { shouldCreateTables: true })` creates them; without it a missing table
stops the start. For PostgreSQL (SQLite uses `TEXT` for times and JSON, `INTEGER` for booleans):

```sql
CREATE TABLE scheduler_runs (
  run_id TEXT PRIMARY KEY, job TEXT NOT NULL, trigger_kind TEXT NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL, started_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ,
  duration_ms BIGINT, pod TEXT NOT NULL, status TEXT NOT NULL, skip_reason TEXT,
  result JSONB, progress JSONB, error_count INTEGER NOT NULL, error JSONB,
  heartbeat_at TIMESTAMPTZ, correlation_id TEXT NOT NULL, is_dry_run BOOLEAN NOT NULL,
  payload JSONB, pattern TEXT, timezone TEXT NOT NULL
);
CREATE INDEX ix_scheduler_runs_job_started ON scheduler_runs (job, started_at);
CREATE INDEX ix_scheduler_runs_job_status ON scheduler_runs (job, status);
CREATE TABLE scheduler_controls (job TEXT PRIMARY KEY, pause JSONB, updated_at TIMESTAMPTZ NOT NULL);
```

The tests run the shared store suite on SQLite in memory, and on PostgreSQL when `SQL_POSTGRES_HOST`
is set, with the other keys of the driver (`SQL_POSTGRES_PORT`, `_DATABASE`, `_USER`, `_PASSWORD`).
