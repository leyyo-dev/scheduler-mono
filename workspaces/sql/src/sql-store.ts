import { DeveloperError } from '@leyyo/core';
import { SqlBase, SqlDuplicateError, SqlQueryError, sqls } from '@leyyo/sql';
import {
  plugs,
  type ChangeClaim,
  type ClaimOptions,
  type ClaimOutcome,
  type JobChange,
  type JobControl,
  type JobPause,
  type JobSwitch,
  JobControlConflictError,
  type PlugRef,
  type RunPage,
  type RunRecord,
  type SchedulerStore,
  storedControlCodec,
  type StoredValue,
} from '@leyyo/scheduler';

/** Options of `sqlSchedulerStore`. */
export interface SqlSchedulerStoreOptions {
  /**
   * Creates the tables and indexes when they are missing (`CREATE ... IF NOT EXISTS`); `false` by
   * default: a missing table then stops the start, and DevOps creates them from the README. Pods
   * that start together may all create them; an object another pod made meanwhile counts as made.
   */
  readonly shouldCreateTables?: boolean;
}

/** What differs between the databases: placeholders and column types. */
interface Dialect {
  /** The placeholder of the n-th parameter, from 1. */
  param(n: number): string;
  readonly time: string;
  readonly json: string;
  readonly bool: string;
  /** A value to write into a time column. */
  toTime(value: Date | undefined): unknown;
  /** A value to write into a boolean column. */
  toBool(isTrue: boolean): unknown;
  /**
   * A placeholder in a SELECT list, typed for its column: PostgreSQL does not take the types of
   * `INSERT ... SELECT` parameters from the target columns.
   */
  typed(n: number, column: string): string;
  /** The database's time now, in the form of a time column. */
  readonly now: string;
  /** The database's time now less the milliseconds of the n-th parameter. */
  nowLess(n: number): string;
  /**
   * The statement that adds a column; `IF NOT EXISTS` where the database has it, so another pod
   * that added it in the meantime is no failure.
   */
  addColumn(table: string, column: string, type: string): string;
  /** A query that gives one row when the index exists, none when not; its name is parameter 1. */
  readonly findIndex: string;
}

/** A statement of `shouldCreateTables`, with the query that tells whether its object is there. */
interface DdlStep {
  readonly sql: string;
  /** Whether the object of the statement exists, read when the statement failed. */
  exists(db: SqlBase): Promise<boolean>;
}

/** The PostgreSQL types of the columns that are not text. */
const PG_TYPES: Readonly<Record<string, string>> = {
  scheduled_at: 'timestamptz',
  started_at: 'timestamptz',
  finished_at: 'timestamptz',
  heartbeat_at: 'timestamptz',
  duration_ms: 'bigint',
  error_count: 'integer',
  is_dry_run: 'boolean',
  result: 'jsonb',
  progress: 'jsonb',
  error: 'jsonb',
  payload: 'jsonb',
};

const DIALECTS: Readonly<Record<string, Dialect>> = {
  postgres: {
    param: (n) => `$${String(n)}`,
    time: 'TIMESTAMPTZ',
    json: 'JSONB',
    bool: 'BOOLEAN',
    toTime: (value) => value ?? null,
    toBool: (isTrue) => isTrue,
    typed: (n, column) => {
      const type = PG_TYPES[column];
      return type === undefined ? `$${String(n)}` : `$${String(n)}::${type}`;
    },
    now: 'CURRENT_TIMESTAMP',
    nowLess: (n) =>
      `CURRENT_TIMESTAMP - ($${String(n)}::double precision * INTERVAL '1 millisecond')`,
    addColumn: (table, column, type) =>
      `ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${column} ${type}`,
    findIndex: 'SELECT 1 AS found WHERE to_regclass($1) IS NOT NULL',
  },
  sqlite: {
    // Numbered (`?N`): the claim refers to some parameters twice.
    param: (n) => `?${String(n)}`,
    time: 'TEXT',
    json: 'TEXT',
    bool: 'INTEGER',
    toTime: (value) => value?.toISOString() ?? null,
    toBool: (isTrue) => (isTrue ? 1 : 0),
    typed: (n) => `?${String(n)}`,
    // The form of toISOString, so times compare as text.
    now: "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    nowLess: (n) =>
      `strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || (?${String(n)} / 1000.0) || ' seconds')`,
    // SQLite has no `ADD COLUMN IF NOT EXISTS`: a column another pod added fails as a duplicate,
    // and the step reads it as done.
    addColumn: (table, column, type) => `ALTER TABLE ${table} ADD COLUMN ${column} ${type}`,
    findIndex: "SELECT 1 AS found FROM sqlite_master WHERE type = 'index' AND name = ?1",
  },
};

/** The columns of `scheduler_runs`, in the order the statements write them. */
const COLUMNS = [
  'run_id',
  'job',
  'trigger_kind',
  'scheduled_at',
  'started_at',
  'finished_at',
  'duration_ms',
  'pod',
  'status',
  'skip_reason',
  'result',
  'progress',
  'error_count',
  'error',
  'heartbeat_at',
  'correlation_id',
  'is_dry_run',
  'payload',
  'pattern',
  'timezone',
  'triggered_by',
  'cancelled_by',
] as const;

/** The columns of `scheduler_controls` besides `job` and `updated_at`: one JSON value each. */
const CONTROL_COLUMNS = ['pause', 'disabled', 'stopped', 'changes'] as const;

/**
 * Columns added after the first version of the tables. `shouldCreateTables` adds them to tables
 * made before; without it, a table that lacks one stops the start like a missing table.
 */
const ADDED_COLUMNS: readonly {
  readonly table: string;
  readonly column: string;
  readonly type: (dialect: Dialect) => string;
}[] = [
  { table: 'scheduler_runs', column: 'triggered_by', type: () => 'TEXT' },
  { table: 'scheduler_runs', column: 'cancelled_by', type: () => 'TEXT' },
  { table: 'scheduler_controls', column: 'disabled', type: (d) => d.json },
  { table: 'scheduler_controls', column: 'stopped', type: (d) => d.json },
  { table: 'scheduler_controls', column: 'changes', type: (d) => d.json },
  { table: 'scheduler_controls', column: 'run_id', type: () => 'TEXT' },
  { table: 'scheduler_controls', column: 'revision', type: () => 'BIGINT' },
];

/** How often `changeControl` reads again after a write between its read and its write. */
const CONTROL_TRIES = 5;

type Row = Record<(typeof COLUMNS)[number], unknown>;
type ControlRow = Record<(typeof CONTROL_COLUMNS)[number], unknown>;

const json = (value: unknown): string | null =>
  value === undefined ? null : JSON.stringify(value);
const parsed = (value: unknown): unknown =>
  value === null || value === undefined
    ? undefined
    : typeof value === 'string'
      ? JSON.parse(value)
      : value;
const time = (value: unknown): Date | undefined =>
  value === null || value === undefined ? undefined : new Date(value as string | Date);

/**
 * The prefix of the rows of `scheduler_controls` that claim a timed change (`claimChange`):
 * `change:<claim id>`. A job's FQN never has a colon, so they never meet a job's row.
 */
const CLAIM_PREFIX = 'change:';
/**
 * The prefix of the rows of `scheduler_controls` that hold the running run of a job that cannot
 * overlap: `running:<job>`, its `run_id` and, in `updated_at`, the database's time of its last
 * heartbeat.
 */
const LOCK_PREFIX = 'running:';

const sqlKind = {
  kind: 'SQL connection',
  find: (name: string) => sqls.find(name),
  is: (value: unknown): value is SqlBase => value instanceof SqlBase,
};

/**
 * The store on a SQL connection of `@leyyo/sql` (PostgreSQL, SQLite): `scheduler_runs` and
 * `scheduler_controls`. A run's id is its primary key, so of two pods the first insert wins.
 */
class SqlSchedulerStore implements SchedulerStore {
  /** The pods of the service share the database: a dead pod's run is seen by the others. */
  readonly isShared = true;
  private readonly _ref: PlugRef<SqlBase>;
  private readonly _shouldCreateTables: boolean;
  private _db: SqlBase | undefined;
  private _dialect: Dialect | undefined;
  /** The connections checked so far, with their dialect: once each, also those a function gives. */
  private readonly _prepared = new WeakMap<SqlBase, Promise<Dialect>>();

  constructor(ref: PlugRef<SqlBase>, options: SqlSchedulerStoreOptions) {
    this._ref = ref;
    this._shouldCreateTables = options.shouldCreateTables ?? false;
  }

  get name(): string {
    if (plugs.isFactory(this._ref, sqlKind)) {
      return 'sql:(function)';
    }
    return `sql:${this._db?.name ?? (typeof this._ref === 'string' ? this._ref : '?')}`;
  }

  /**
   * Resolves the connection, checks its database and the tables. A function in place of the
   * connection is resolved at every use instead, and each connection it gives is checked the
   * first time.
   * @throws {DeveloperError} `leyyo.scheduler.plug-not-found`, `leyyo.scheduler.plug-wrong-kind`,
   * `leyyo.scheduler.sql.unsupported-database`, `leyyo.scheduler.sql.missing-tables`.
   */
  async open(): Promise<void> {
    if (plugs.isFactory(this._ref, sqlKind)) {
      return;
    }
    const db = plugs.resolve(this._ref, sqlKind);
    this._dialect = await this._prepare(db);
    this._db = db;
  }

  /** The dialect of a connection, after its tables are checked (or created), once per connection. */
  private _prepare(db: SqlBase): Promise<Dialect> {
    let prepared = this._prepared.get(db);
    if (prepared === undefined) {
      prepared = this._check(db);
      this._prepared.set(db, prepared);
      prepared.catch(() => {
        this._prepared.delete(db);
      });
    }
    return prepared;
  }

  private async _check(db: SqlBase): Promise<Dialect> {
    const dialect = DIALECTS[db.tech];
    if (dialect === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.sql.unsupported-database',
        `The scheduler's SQL store supports ${Object.keys(DIALECTS).join(', ')}, not ${db.tech}`,
        {
          database: db.name,
          tech: db.tech,
          hint: `The store writes SQL of its own per database; it has it for ${Object.keys(DIALECTS).join(', ')} only.`,
          fix: `Plug in a connection of a supported database: sqlSchedulerStore('<name of a ${Object.keys(DIALECTS).join(' or ')} connection>'), or leave the store out to keep runs in memory.`,
        },
      );
    }
    if (this._shouldCreateTables) {
      for (const step of this._ddl(dialect)) {
        await this._create(db, step);
      }
      for (const added of ADDED_COLUMNS) {
        if (!(await this._hasColumn(db, added.table, added.column))) {
          await this._create(db, {
            sql: dialect.addColumn(added.table, added.column, added.type(dialect)),
            exists: (d) => this._hasColumn(d, added.table, added.column),
          });
        }
      }
      return dialect;
    }
    try {
      await db.execute(`SELECT ${COLUMNS.join(', ')} FROM scheduler_runs WHERE 1 = 0`);
      await db.execute(
        `SELECT job, ${CONTROL_COLUMNS.join(', ')}, run_id, revision FROM scheduler_controls WHERE 1 = 0`,
      );
    } catch (e) {
      if (e instanceof SqlQueryError) {
        throw DeveloperError.from(
          e,
          'The tables of the scheduler are missing or lack columns; create them (README) or set shouldCreateTables',
          {
            $code: 'leyyo.scheduler.sql.missing-tables',
            database: db.name,
            hint: 'The store reads and writes scheduler_runs and scheduler_controls with the columns of its README; it does not create them unless asked.',
            fix: "Create the tables with the SQL of the README of @leyyo/scheduler-sql, or let the store create them: sqlSchedulerStore('billing', { shouldCreateTables: true }).",
          },
        );
      }
      throw e;
    }
    return dialect;
  }

  /**
   * Inserts the run; a taken id inserts nothing (`taken`). A job that cannot overlap then takes the
   * row `running:<job>` of `scheduler_controls` in one conditional upsert: free, or held by a run
   * whose heartbeat is older than `staleMs` by the database's clock. Of two pods with different run
   * ids, one gets it; the other's run becomes `skipped` (`overlap`). The run and the lock are
   * written in one transaction: a lock that fails leaves no `running` row behind.
   */
  async claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    const { db, dialect } = await this._ready();
    return db.transaction(async (tx): Promise<ClaimOutcome> => {
      const { affected } = await tx.execute(
        `INSERT INTO scheduler_runs (${COLUMNS.join(', ')}) VALUES (${COLUMNS.map((_, i) => dialect.param(i + 1)).join(', ')}) ` +
          'ON CONFLICT (run_id) DO NOTHING',
        this._values(record, dialect),
      );
      if (affected === 0) {
        return 'taken';
      }
      if (options.canOverlap) {
        return 'claimed';
      }
      const locked = await tx.execute(
        `INSERT INTO scheduler_controls (job, run_id, updated_at) VALUES (${dialect.param(1)}, ${dialect.param(2)}, ${dialect.now}) ` +
          'ON CONFLICT (job) DO UPDATE SET run_id = excluded.run_id, updated_at = excluded.updated_at ' +
          `WHERE scheduler_controls.run_id IS NULL OR scheduler_controls.updated_at < ${dialect.nowLess(3)}`,
        [`${LOCK_PREFIX}${record.job}`, record.runId, options.staleMs],
      );
      if (locked.affected === 1) {
        return 'claimed';
      }
      await tx.execute(
        "UPDATE scheduler_runs SET status = 'skipped', skip_reason = 'overlap', " +
          `finished_at = started_at, duration_ms = 0 WHERE run_id = ${dialect.param(1)} AND status = 'running'`,
        [record.runId],
      );
      return 'overlap';
    });
  }

  /**
   * Writes the record, unless the stored one has ended already: a late heartbeat never turns a
   * finished run back to `running`. A `running` record refreshes the row of its job's running run
   * (the database's time); an ended one frees it.
   */
  async update(record: RunRecord): Promise<void> {
    const { db, dialect } = await this._ready();
    const updates = COLUMNS.filter((c) => c !== 'run_id').map((c) => `${c} = excluded.${c}`);
    const sql =
      `INSERT INTO scheduler_runs (${COLUMNS.join(', ')}) VALUES (${COLUMNS.map((_, i) => dialect.param(i + 1)).join(', ')}) ` +
      `ON CONFLICT (run_id) DO UPDATE SET ${updates.join(', ')} WHERE scheduler_runs.status = 'running'`;
    await db.execute(sql, this._values(record, dialect));
    const lock = [`${LOCK_PREFIX}${record.job}`, record.runId];
    await db.execute(
      record.status === 'running'
        ? `UPDATE scheduler_controls SET updated_at = ${dialect.now} WHERE job = ${dialect.param(1)} AND run_id = ${dialect.param(2)}`
        : `DELETE FROM scheduler_controls WHERE job = ${dialect.param(1)} AND run_id = ${dialect.param(2)}`,
      lock,
    );
  }

  async findRun(runId: string): Promise<RunRecord | undefined> {
    const { db, dialect } = await this._ready();
    const { rows } = await db.execute<Row>(
      `SELECT ${COLUMNS.join(', ')} FROM scheduler_runs WHERE run_id = ${dialect.param(1)}`,
      [runId],
    );
    const row = rows[0];
    return row === undefined ? undefined : this._record(row);
  }

  async listRuns(
    job: string,
    page: { readonly limit: number; readonly offset: number },
  ): Promise<RunPage> {
    const { db, dialect } = await this._ready();
    const { rows } = await db.execute<Row>(
      `SELECT ${COLUMNS.join(', ')} FROM scheduler_runs WHERE job = ${dialect.param(1)} ` +
        `ORDER BY started_at DESC LIMIT ${dialect.param(2)} OFFSET ${dialect.param(3)}`,
      [job, page.limit, page.offset],
    );
    const counted = await db.execute<{ total: number | string }>(
      `SELECT COUNT(*) AS total FROM scheduler_runs WHERE job = ${dialect.param(1)}`,
      [job],
    );
    return {
      items: rows.map((r) => this._record(r)),
      total: Number(counted.rows[0]?.total ?? 0),
    };
  }

  async findControl(job: string): Promise<JobControl | undefined> {
    return (await this._readControl(job))?.control;
  }

  /** Replaces the control of a job; its revision moves on, so a `changeControl` between sees it. */
  async setControl(job: string, control: JobControl): Promise<void> {
    const { db, dialect } = await this._ready();
    const columns = ['job', ...CONTROL_COLUMNS, 'updated_at', 'revision'];
    const updates = columns
      .filter((c) => c !== 'job' && c !== 'revision')
      .map((c) => `${c} = excluded.${c}`);
    await db.execute(
      `INSERT INTO scheduler_controls (${columns.join(', ')}) VALUES (${columns.map((_, i) => dialect.param(i + 1)).join(', ')}) ` +
        `ON CONFLICT (job) DO UPDATE SET ${updates.join(', ')}, ` +
        'revision = COALESCE(scheduler_controls.revision, 0) + 1',
      [...this._controlValues(job, control, dialect), 1],
    );
  }

  /**
   * Changes the control of a job by compare-and-set on its `revision`: a missing row is inserted
   * unless another pod inserted it first, an existing one updated only while its revision is the
   * one read (a row of an earlier version, without one, counts as 0). A write between is read
   * again, up to `CONTROL_TRIES` times.
   * @throws {JobControlConflictError} when the control kept changing.
   */
  async changeControl(
    job: string,
    change: (control: JobControl) => JobControl,
  ): Promise<JobControl> {
    const { db, dialect } = await this._ready();
    const columns = ['job', ...CONTROL_COLUMNS, 'updated_at', 'revision'];
    for (let attempt = 0; attempt < CONTROL_TRIES; attempt++) {
      const read = await this._readControl(job);
      const next = change(read?.control ?? {});
      const values = this._controlValues(job, next, dialect);
      if (read === undefined) {
        const { affected } = await db.execute(
          `INSERT INTO scheduler_controls (${columns.join(', ')}) VALUES (${columns.map((_, i) => dialect.param(i + 1)).join(', ')}) ` +
            'ON CONFLICT (job) DO NOTHING',
          [...values, 1],
        );
        if (affected === 1) {
          return next;
        }
        continue;
      }
      const sets = [...CONTROL_COLUMNS, 'updated_at'].map(
        (c, i) => `${c} = ${dialect.param(i + 1)}`,
      );
      const at = sets.length;
      const { affected } = await db.execute(
        `UPDATE scheduler_controls SET ${sets.join(', ')}, revision = ${dialect.param(at + 1)} ` +
          `WHERE job = ${dialect.param(at + 2)} AND COALESCE(revision, 0) = ${dialect.param(at + 3)}`,
        [...values.slice(1), read.revision + 1, job, read.revision],
      );
      if (affected === 1) {
        return next;
      }
    }
    throw new JobControlConflictError({ job, tries: CONTROL_TRIES });
  }

  /** The control of a job and its revision, or `undefined` without a row. */
  private async _readControl(
    job: string,
  ): Promise<{ readonly control: JobControl; readonly revision: number } | undefined> {
    const { db, dialect } = await this._ready();
    const { rows } = await db.execute<ControlRow & { revision: unknown }>(
      `SELECT ${CONTROL_COLUMNS.join(', ')}, revision FROM scheduler_controls WHERE job = ${dialect.param(1)}`,
      [job],
    );
    const row = rows[0];
    if (row === undefined) {
      return undefined;
    }
    return {
      control: storedControlCodec.fromStored({
        pause: parsed(row.pause) as StoredValue<JobPause> | undefined,
        disabled: parsed(row.disabled) as StoredValue<JobSwitch> | undefined,
        stopped: parsed(row.stopped) as StoredValue<JobSwitch> | undefined,
        changes: parsed(row.changes) as readonly StoredValue<JobChange>[] | undefined,
      }),
      revision: row.revision === null || row.revision === undefined ? 0 : Number(row.revision),
    };
  }

  /** The values of a control's row: the job, its JSON parts and the time of the write. */
  private _controlValues(job: string, control: JobControl, dialect: Dialect): unknown[] {
    return [
      job,
      json(control.pause),
      json(control.disabled),
      json(control.stopped),
      control.changes === undefined || control.changes.length === 0 ? null : json(control.changes),
      dialect.toTime(new Date()),
    ];
  }

  async claimChange(claim: ChangeClaim): Promise<boolean> {
    const { db, dialect } = await this._ready();
    // A row of its own in scheduler_controls: the first insert of the claim's id wins.
    const { affected } = await db.execute(
      `INSERT INTO scheduler_controls (job, updated_at) VALUES (${dialect.param(1)}, ${dialect.param(2)}) ` +
        'ON CONFLICT (job) DO NOTHING',
      [`${CLAIM_PREFIX}${claim.claimId}`, dialect.toTime(claim.at)],
    );
    return affected === 1;
  }

  async lastScheduled(job: string): Promise<Date | undefined> {
    const { db, dialect } = await this._ready();
    const { rows } = await db.execute<{ last: unknown }>(
      `SELECT MAX(scheduled_at) AS last FROM scheduler_runs WHERE job = ${dialect.param(1)} ` +
        "AND trigger_kind IN ('schedule', 'misfire')",
      [job],
    );
    return time(rows[0]?.last);
  }

  async purge(before: Date): Promise<number> {
    const { db, dialect } = await this._ready();
    const { affected } = await db.execute(
      `DELETE FROM scheduler_runs WHERE started_at < ${dialect.param(1)}`,
      [dialect.toTime(before)],
    );
    await db.execute(
      `DELETE FROM scheduler_controls WHERE (job LIKE '${CLAIM_PREFIX}%' OR job LIKE '${LOCK_PREFIX}%') AND updated_at < ${dialect.param(1)}`,
      [dialect.toTime(before)],
    );
    return affected;
  }

  /**
   * Runs a statement of `shouldCreateTables`. Pods that start together race for the same objects:
   * `IF NOT EXISTS` does not hold against a creation still running (PostgreSQL fails the second on
   * its catalog, `pg_type_typname_nsp_index`), and SQLite has no `ADD COLUMN IF NOT EXISTS`. So a
   * failed statement whose object is there now counts as done; any other failure stays.
   */
  private async _create(db: SqlBase, step: DdlStep): Promise<void> {
    try {
      await db.execute(step.sql);
    } catch (e) {
      if (
        !(e instanceof SqlQueryError || e instanceof SqlDuplicateError) ||
        !(await step.exists(db))
      ) {
        throw e;
      }
    }
  }

  /** Whether a query runs: a query of a missing table or column fails. */
  private async _canQuery(db: SqlBase, sql: string): Promise<boolean> {
    try {
      await db.execute(sql);
      return true;
    } catch (e) {
      if (e instanceof SqlQueryError) {
        return false;
      }
      throw e;
    }
  }

  /** Whether a table has a column: a query of it fails when it has not. */
  private _hasColumn(db: SqlBase, table: string, column: string): Promise<boolean> {
    return this._canQuery(db, `SELECT ${column} FROM ${table} WHERE 1 = 0`);
  }

  private async _ready(): Promise<{ readonly db: SqlBase; readonly dialect: Dialect }> {
    if (plugs.isFactory(this._ref, sqlKind)) {
      const db = plugs.resolve(this._ref, sqlKind);
      return { db, dialect: await this._prepare(db) };
    }
    if (this._db === undefined || this._dialect === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.sql.not-open',
        'The SQL store is used before the scheduler opened it',
        {
          hint: 'The scheduler opens its store at start, before any run; this is an internal assertion an application cannot trigger.',
          fix: 'This is a bug of leyyo; report it with the stack.',
        },
      );
    }
    return { db: this._db, dialect: this._dialect };
  }

  private _values(record: RunRecord, dialect: Dialect): unknown[] {
    return [
      record.runId,
      record.job,
      record.trigger,
      dialect.toTime(record.scheduledAt),
      dialect.toTime(record.startedAt),
      dialect.toTime(record.finishedAt),
      record.durationMs ?? null,
      record.pod,
      record.status,
      record.skipReason ?? null,
      json(record.result),
      json(record.progress),
      record.errorCount,
      json(record.error),
      dialect.toTime(record.heartbeatAt),
      record.correlationId,
      dialect.toBool(record.isDryRun),
      json(record.payload),
      record.pattern ?? null,
      record.timezone,
      record.triggeredBy ?? null,
      record.cancelledBy ?? null,
    ];
  }

  private _record(row: Row): RunRecord {
    const optional = <T>(key: string, value: T | undefined): Partial<Record<string, T>> =>
      value === undefined ? {} : { [key]: value };
    return {
      runId: row.run_id as string,
      job: row.job as string,
      trigger: row.trigger_kind as RunRecord['trigger'],
      scheduledAt: time(row.scheduled_at) ?? new Date(0),
      startedAt: time(row.started_at) ?? new Date(0),
      pod: row.pod as string,
      status: row.status as RunRecord['status'],
      errorCount: Number(row.error_count),
      correlationId: row.correlation_id as string,
      isDryRun: row.is_dry_run === true || row.is_dry_run === 1,
      timezone: row.timezone as string,
      ...optional('finishedAt', time(row.finished_at)),
      ...optional('durationMs', row.duration_ms === null ? undefined : Number(row.duration_ms)),
      ...optional('skipReason', (row.skip_reason ?? undefined) as string | undefined),
      ...optional('result', parsed(row.result)),
      ...optional('progress', parsed(row.progress)),
      ...optional('error', parsed(row.error)),
      ...optional('heartbeatAt', time(row.heartbeat_at)),
      ...optional('payload', parsed(row.payload)),
      ...optional('pattern', (row.pattern ?? undefined) as string | undefined),
      ...optional('triggeredBy', (row.triggered_by ?? undefined) as string | undefined),
      ...optional('cancelledBy', (row.cancelled_by ?? undefined) as string | undefined),
    };
  }

  private _ddl(dialect: Dialect): DdlStep[] {
    const table = (name: string, sql: string): DdlStep => ({
      sql,
      exists: (db) => this._canQuery(db, `SELECT * FROM ${name} WHERE 1 = 0`),
    });
    const index = (name: string, sql: string): DdlStep => ({
      sql,
      exists: async (db) => (await db.execute(dialect.findIndex, [name])).rows.length > 0,
    });
    return [
      table(
        'scheduler_runs',
        'CREATE TABLE IF NOT EXISTS scheduler_runs (' +
          'run_id TEXT PRIMARY KEY, job TEXT NOT NULL, trigger_kind TEXT NOT NULL, ' +
          `scheduled_at ${dialect.time} NOT NULL, started_at ${dialect.time} NOT NULL, finished_at ${dialect.time}, ` +
          'duration_ms BIGINT, pod TEXT NOT NULL, status TEXT NOT NULL, skip_reason TEXT, ' +
          `result ${dialect.json}, progress ${dialect.json}, error_count INTEGER NOT NULL, error ${dialect.json}, ` +
          `heartbeat_at ${dialect.time}, correlation_id TEXT NOT NULL, is_dry_run ${dialect.bool} NOT NULL, ` +
          `payload ${dialect.json}, pattern TEXT, timezone TEXT NOT NULL, triggered_by TEXT, cancelled_by TEXT)`,
      ),
      index(
        'ix_scheduler_runs_job_started',
        'CREATE INDEX IF NOT EXISTS ix_scheduler_runs_job_started ON scheduler_runs (job, started_at)',
      ),
      index(
        'ix_scheduler_runs_job_status',
        'CREATE INDEX IF NOT EXISTS ix_scheduler_runs_job_status ON scheduler_runs (job, status)',
      ),
      table(
        'scheduler_controls',
        'CREATE TABLE IF NOT EXISTS scheduler_controls (job TEXT PRIMARY KEY, ' +
          `pause ${dialect.json}, disabled ${dialect.json}, stopped ${dialect.json}, changes ${dialect.json}, ` +
          `updated_at ${dialect.time} NOT NULL, run_id TEXT, revision BIGINT)`,
      ),
    ];
  }
}

/**
 * The scheduler's store on a SQL connection, given by name, token or object (`prv.6.3`):
 * `sqlSchedulerStore('billing', { shouldCreateTables: true })`.
 */
export function sqlSchedulerStore(
  ref: PlugRef<SqlBase>,
  options: SqlSchedulerStoreOptions = {},
): SchedulerStore {
  return new SqlSchedulerStore(ref, options);
}
