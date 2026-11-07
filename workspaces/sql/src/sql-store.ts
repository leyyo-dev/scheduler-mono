import { DeveloperError } from '@leyyo/core';
import { SqlDatabase, SqlQueryError, sqls } from '@leyyo/sql';
import {
  plugs,
  type ClaimOptions,
  type ClaimOutcome,
  type JobControl,
  type PlugRef,
  type RunPage,
  type RunRecord,
  type SchedulerStore,
} from '@leyyo/scheduler';

/** Options of `sqlSchedulerStore`. */
export interface SqlSchedulerStoreOptions {
  /**
   * Creates the tables and indexes when they are missing (`CREATE ... IF NOT EXISTS`); `false` by
   * default: a missing table then stops the start, and DevOps creates them from the README.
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
  toBool(value: boolean): unknown;
  /**
   * A placeholder in a SELECT list, typed for its column: PostgreSQL does not take the types of
   * `INSERT ... SELECT` parameters from the target columns.
   */
  typed(n: number, column: string): string;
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
    toBool: (value) => value,
    typed: (n, column) => {
      const type = PG_TYPES[column];
      return type === undefined ? `$${String(n)}` : `$${String(n)}::${type}`;
    },
  },
  sqlite: {
    // Numbered (`?N`): the claim refers to some parameters twice.
    param: (n) => `?${String(n)}`,
    time: 'TEXT',
    json: 'TEXT',
    bool: 'INTEGER',
    toTime: (value) => value?.toISOString() ?? null,
    toBool: (value) => (value ? 1 : 0),
    typed: (n) => `?${String(n)}`,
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
] as const;

type Row = Record<(typeof COLUMNS)[number], unknown>;
interface ControlRow {
  readonly pause: unknown;
}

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
 * The store on a SQL connection of `@leyyo/sql` (PostgreSQL, SQLite): `scheduler_runs` and
 * `scheduler_controls`. A run's id is its primary key, so of two pods the first insert wins.
 */
class SqlSchedulerStore implements SchedulerStore {
  private readonly _ref: PlugRef<SqlDatabase>;
  private readonly _shouldCreateTables: boolean;
  private _db: SqlDatabase | undefined;
  private _dialect: Dialect | undefined;

  constructor(ref: PlugRef<SqlDatabase>, options: SqlSchedulerStoreOptions) {
    this._ref = ref;
    this._shouldCreateTables = options.shouldCreateTables ?? false;
  }

  get name(): string {
    return `sql:${this._db?.name ?? (typeof this._ref === 'string' ? this._ref : '?')}`;
  }

  /**
   * Resolves the connection, checks its database and the tables.
   * @throws {DeveloperError} `leyyo.scheduler.plug-not-found`, `leyyo.scheduler.plug-wrong-kind`,
   * `leyyo.scheduler.sql.unsupported-database`, `leyyo.scheduler.sql.missing-tables`.
   */
  async open(): Promise<void> {
    const db = plugs.resolve(this._ref, {
      kind: 'SQL connection',
      find: (name) => sqls.find(name),
      is: (value): value is SqlDatabase => value instanceof SqlDatabase,
    });
    const dialect = DIALECTS[db.tech];
    if (dialect === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.sql.unsupported-database',
        `The scheduler's SQL store supports ${Object.keys(DIALECTS).join(', ')}, not ${db.tech}`,
        { database: db.name, tech: db.tech },
      );
    }
    this._db = db;
    this._dialect = dialect;
    if (this._shouldCreateTables) {
      for (const statement of this._ddl(dialect)) {
        await db.execute(statement);
      }
      return;
    }
    try {
      await db.execute('SELECT run_id FROM scheduler_runs WHERE 1 = 0');
      await db.execute('SELECT job FROM scheduler_controls WHERE 1 = 0');
    } catch (e) {
      if (e instanceof SqlQueryError) {
        throw DeveloperError.from(
          e,
          'The tables of the scheduler are missing; create them (README) or set shouldCreateTables',
          { $code: 'leyyo.scheduler.sql.missing-tables', database: db.name },
        );
      }
      throw e;
    }
  }

  async claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    const { db, dialect } = this._ready();
    const values = this._values(record, dialect);
    const n = values.length;
    // One statement: the record is `running`, or `skipped` (overlap) when another run of the job
    // is still going with a fresh heartbeat; a taken run id inserts nothing.
    const status = options.canOverlap
      ? dialect.param(9)
      : `CASE WHEN EXISTS (SELECT 1 FROM scheduler_runs WHERE job = ${dialect.param(2)} AND status = 'running' AND heartbeat_at >= ${dialect.param(n + 1)}) THEN 'skipped' ELSE ${dialect.param(9)} END`;
    const skipReason = options.canOverlap
      ? dialect.param(10)
      : `CASE WHEN EXISTS (SELECT 1 FROM scheduler_runs WHERE job = ${dialect.param(2)} AND status = 'running' AND heartbeat_at >= ${dialect.param(n + 1)}) THEN 'overlap' ELSE ${dialect.param(10)} END`;
    const selected = COLUMNS.map((column, index) =>
      column === 'status'
        ? status
        : column === 'skip_reason'
          ? skipReason
          : dialect.typed(index + 1, column),
    );
    const params = options.canOverlap ? values : [...values, dialect.toTime(options.staleBefore)];
    const sql =
      `INSERT INTO scheduler_runs (${COLUMNS.join(', ')}) SELECT ${selected.join(', ')} WHERE 1 = 1 ` +
      'ON CONFLICT (run_id) DO NOTHING';
    const { affected } = await db.execute(sql, params);
    if (affected === 0) {
      return 'taken';
    }
    if (options.canOverlap) {
      return 'claimed';
    }
    const found = await this.findRun(record.runId);
    if (found?.status === 'skipped') {
      await this.update({ ...found, finishedAt: found.startedAt, durationMs: 0 });
      return 'overlap';
    }
    return 'claimed';
  }

  async update(record: RunRecord): Promise<void> {
    const { db, dialect } = this._ready();
    const updates = COLUMNS.filter((c) => c !== 'run_id').map((c) => `${c} = excluded.${c}`);
    const sql =
      `INSERT INTO scheduler_runs (${COLUMNS.join(', ')}) VALUES (${COLUMNS.map((_, i) => dialect.param(i + 1)).join(', ')}) ` +
      `ON CONFLICT (run_id) DO UPDATE SET ${updates.join(', ')}`;
    await db.execute(sql, this._values(record, dialect));
  }

  async findRun(runId: string): Promise<RunRecord | undefined> {
    const { db, dialect } = this._ready();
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
    const { db, dialect } = this._ready();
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
    const { db, dialect } = this._ready();
    const { rows } = await db.execute<ControlRow>(
      `SELECT pause FROM scheduler_controls WHERE job = ${dialect.param(1)}`,
      [job],
    );
    const row = rows[0];
    if (row === undefined) {
      return undefined;
    }
    const pause = parsed(row.pause) as
      { until?: string; reason: string; by?: string; at: string } | undefined;
    if (pause === undefined) {
      return {};
    }
    return {
      pause: {
        reason: pause.reason,
        at: new Date(pause.at),
        ...(pause.until === undefined ? {} : { until: new Date(pause.until) }),
        ...(pause.by === undefined ? {} : { by: pause.by }),
      },
    };
  }

  async setControl(job: string, control: JobControl): Promise<void> {
    const { db, dialect } = this._ready();
    await db.execute(
      `INSERT INTO scheduler_controls (job, pause, updated_at) VALUES (${dialect.param(1)}, ${dialect.param(2)}, ${dialect.param(3)}) ` +
        'ON CONFLICT (job) DO UPDATE SET pause = excluded.pause, updated_at = excluded.updated_at',
      [job, json(control.pause), dialect.toTime(new Date())],
    );
  }

  async purge(before: Date): Promise<number> {
    const { db, dialect } = this._ready();
    const { affected } = await db.execute(
      `DELETE FROM scheduler_runs WHERE started_at < ${dialect.param(1)}`,
      [dialect.toTime(before)],
    );
    return affected;
  }

  private _ready(): { readonly db: SqlDatabase; readonly dialect: Dialect } {
    if (this._db === undefined || this._dialect === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.sql.not-open',
        'The SQL store is used before the scheduler opened it',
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
    };
  }

  private _ddl(dialect: Dialect): string[] {
    return [
      'CREATE TABLE IF NOT EXISTS scheduler_runs (' +
        'run_id TEXT PRIMARY KEY, job TEXT NOT NULL, trigger_kind TEXT NOT NULL, ' +
        `scheduled_at ${dialect.time} NOT NULL, started_at ${dialect.time} NOT NULL, finished_at ${dialect.time}, ` +
        'duration_ms BIGINT, pod TEXT NOT NULL, status TEXT NOT NULL, skip_reason TEXT, ' +
        `result ${dialect.json}, progress ${dialect.json}, error_count INTEGER NOT NULL, error ${dialect.json}, ` +
        `heartbeat_at ${dialect.time}, correlation_id TEXT NOT NULL, is_dry_run ${dialect.bool} NOT NULL, ` +
        `payload ${dialect.json}, pattern TEXT, timezone TEXT NOT NULL)`,
      'CREATE INDEX IF NOT EXISTS ix_scheduler_runs_job_started ON scheduler_runs (job, started_at)',
      'CREATE INDEX IF NOT EXISTS ix_scheduler_runs_job_status ON scheduler_runs (job, status)',
      `CREATE TABLE IF NOT EXISTS scheduler_controls (job TEXT PRIMARY KEY, pause ${dialect.json}, updated_at ${dialect.time} NOT NULL)`,
    ];
  }
}

/**
 * The scheduler's store on a SQL connection, given by name, token or object (`prv.6.3`):
 * `sqlSchedulerStore('billing', { shouldCreateTables: true })`.
 */
export function sqlSchedulerStore(
  ref: PlugRef<SqlDatabase>,
  options: SqlSchedulerStoreOptions = {},
): SchedulerStore {
  return new SqlSchedulerStore(ref, options);
}
