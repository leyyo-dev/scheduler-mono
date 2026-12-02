import { ConflictError, DeveloperError, logger } from '@leyyo/core';
import type { StoreValue, StoreWhere } from '@leyyo/entity';
import {
  RecordCollection,
  RecordConflictError,
  type RecordInsert,
  type SystemRecord,
} from '@leyyo/entity-records';
import {
  JobControlConflictError,
  storedControlCodec,
  type ChangeClaim,
  type ClaimOptions,
  type ClaimOutcome,
  type JobControl,
  type RunPage,
  type RunRecord,
  type SchedulerStore,
} from '@leyyo/scheduler';

/** The namespace of the collections: the tables are `{prefix}scheduler_runs` and `_controls`. */
export const SCHEDULER_RECORDS_NAMESPACE = 'scheduler';

/** Options of `recordsSchedulerStore`. */
export interface RecordsSchedulerStoreOptions {
  /** The entity store the records live in, by name; `main` when left out. */
  readonly store?: string;
  /**
   * How long the offset to the store's clock is used before it is read again, in milliseconds
   * (`clockRefreshMs` of the collections); 10 s by default, `0` reads the store's clock every time.
   */
  readonly clockRefreshMs?: number;
  /**
   * Creates the collections and their indexes at `open` unless they exist (`applySchema`);
   * `false` by default: the schema step `records.scheduler.{store}` of `@leyyo/core` makes them
   * (`leyyo run core.schema`), and in development and test the start does
   * (`schemaSteps.isOnStart`). Pods that open together may all create them; an object another pod
   * made meanwhile counts as made.
   */
  readonly shouldCreateCollections?: boolean;
}

/**
 * The store of the scheduler on the system records of `@leyyo/entity-records`: the collections
 * `scheduler.runs` and `scheduler.controls` (`leyyo_scheduler_runs`, `leyyo_scheduler_controls`)
 * on any entity store.
 */
export interface RecordsSchedulerStore extends SchedulerStore {
  /** The collection of the runs, one record per run id. */
  readonly runs: RecordCollection;
  /**
   * The collection of the controls (one record per job), the claims of timed changes
   * (`change:<claim id>`) and the running run of each job that cannot overlap (`running:<job>`).
   */
  readonly controls: RecordCollection;
  /** What the schema step makes: the two collections and their indexes. */
  planSchema(): Promise<readonly string[]>;
  /**
   * Creates the collections and their indexes unless they exist (`ensure()` of the record layer),
   * never on every connect; the step `records.scheduler.{store}` of `leyyo run core.schema` does the
   * same.
   */
  applySchema(): Promise<void>;
  /** The store's clock (`now()` of the record layer). */
  now(): Promise<Date>;
  /** Always there: the controls are written by compare-and-set on their revision. */
  changeControl(job: string, change: (control: JobControl) => JobControl): Promise<JobControl>;
  /** Always there: the first insert of the claim's id wins. */
  claimChange(claim: ChangeClaim): Promise<boolean>;
  /** Always there: the jobs of `misfirePolicy: 'run-once'` run on it. */
  lastScheduled(job: string): Promise<Date | undefined>;
}

/**
 * The key prefix of the claims of timed changes in the controls: `change:<claim id>`. A job's FQN
 * never has a colon, so they never meet a job's control.
 */
const CLAIM_PREFIX = 'change:';
/** The `kind` of a claim record. */
const CLAIM_KIND = 'change-claim';
/**
 * The key prefix of the record that holds the running run of a job that cannot overlap:
 * `running:<job>`, with its `runId` and the store's time of its last heartbeat.
 */
const LOCK_PREFIX = 'running:';
/** The `kind` of the running run's record. */
const LOCK_KIND = 'run-lock';
/** The `kind` of a job's control. */
const CONTROL_KIND = 'control';
/**
 * The field of the claims and the running runs that `purge` expires on, in milliseconds: the time
 * of the claimed change, the last heartbeat of the running run. Controls have none, so they stay.
 */
const KEPT_PATH = 'keptMs';
/** How often a change that lost a race (a moved revision) reads the record again. */
const TRIES = 5;
/** How often `applySchema` runs `ensure` in all, when another pod made an object meanwhile. */
const SCHEMA_TRIES = 3;

/** The indexes of the runs: the history of a job, the planned runs of a job, the purge. */
const RUN_INDEXES = [
  { name: 'job', fields: ['job', 'startedMs'] },
  { name: 'planned', fields: ['job', 'trigger', 'scheduledMs'] },
  { name: 'started', fields: ['startedMs'] },
] as const;
/** The index of the controls: the purge of old claims and of the marks of dead runs. */
const CONTROL_INDEXES = [{ name: 'kept', fields: [KEPT_PATH] }] as const;

/** A run as a record: its times as ISO strings, with its start and its planned time in ms. */
type StoredRun = {
  readonly [K in keyof RunRecord]: RunRecord[K] extends Date | undefined ? string : RunRecord[K];
} & { readonly startedMs: number; readonly scheduledMs: number };

/** The record of a job's running run. */
interface StoredLock {
  readonly kind: typeof LOCK_KIND;
  readonly job: string;
  readonly runId: string;
  /** The store's time of the last heartbeat, in milliseconds. */
  readonly keptMs: number;
}

const log = logger.named('leyyo.scheduler.records.RecordsSchedulerStore');

/** A value as a record: dates become ISO strings, `undefined` fields go. */
const bodyOf = (value: object): StoreValue => JSON.parse(JSON.stringify(value)) as StoreValue;

/**
 * Every write is an insert of a key that is absent or a write at the revision read, so of many
 * pods one wins; the times the store judges (the heartbeat of a running run) are the store's own
 * (`now()`), never a pod's.
 */
class RecordsSchedulerStoreImpl implements RecordsSchedulerStore {
  readonly name: string;
  /** The pods of the service share the entity store: a dead pod's run is seen by the others. */
  readonly isShared = true;
  readonly runs: RecordCollection;
  readonly controls: RecordCollection;
  private readonly _shouldCreateCollections: boolean;

  constructor(options: RecordsSchedulerStoreOptions) {
    const store = options.store ?? 'main';
    this.name = `records:${store}`;
    this._shouldCreateCollections = options.shouldCreateCollections ?? false;
    const base = {
      namespace: SCHEDULER_RECORDS_NAMESPACE,
      store,
      ...(options.clockRefreshMs === undefined ? {} : { clockRefreshMs: options.clockRefreshMs }),
    };
    this.runs = RecordCollection.define({ ...base, name: 'runs', indexes: RUN_INDEXES });
    this.controls = RecordCollection.define({
      ...base,
      name: 'controls',
      indexes: CONTROL_INDEXES,
    });
  }

  /**
   * Finds the entity store and checks that it gives a clock (the heartbeats of running runs) and
   * `expire` (the purge); with `shouldCreateCollections`, creates the collections first. `start()`
   * of each collection makes it where `schemaSteps.isOnStart()` of `@leyyo/core` says so
   * (development and test) and checks that it and its indexes exist, so in staging and production
   * the start stops until `leyyo run core.schema` made them.
   * @throws {DeveloperError} `leyyo.entity.records.missing-collection`,
   * `leyyo.entity.store.not-found`, `leyyo.entity.store.no-capability`.
   */
  async open(): Promise<void> {
    // The schema first: the start checks that the collections and their indexes exist.
    if (this._shouldCreateCollections) {
      await this.applySchema();
    }
    await this.runs.start();
    await this.controls.start();
    this.runs.store.need('clock');
    this.runs.store.need('expire');
  }

  planSchema(): Promise<readonly string[]> {
    const plan = (
      records: RecordCollection,
      indexes: readonly { readonly name: string; readonly fields: readonly string[] }[],
    ): string =>
      [
        `collection ${records.table}`,
        ...indexes.map((i) => `index ix_${records.table}_${i.name} (${i.fields.join(', ')})`),
      ].join(', ');
    return Promise.resolve([plan(this.runs, RUN_INDEXES), plan(this.controls, CONTROL_INDEXES)]);
  }

  /**
   * Pods that start together race for the same objects: on PostgreSQL `CREATE TABLE IF NOT EXISTS`
   * does not hold against a creation still running (the second fails on its catalog, as a taken
   * key of `pg_type_typname_nsp_index` or as `type ... already exists`). So a failed `ensure` runs
   * again: the second finds the objects the other pod made; a failure that stays (a missing
   * permission) is thrown by the last try. A developer error is thrown at once.
   */
  async applySchema(): Promise<void> {
    for (const records of [this.runs, this.controls]) {
      for (let attempt = 1; ; attempt++) {
        try {
          await records.ensure();
          break;
        } catch (e) {
          if (e instanceof DeveloperError || attempt >= SCHEMA_TRIES) {
            throw e;
          }
        }
      }
    }
  }

  async now(): Promise<Date> {
    return new Date(await this.controls.now());
  }

  /**
   * Inserts the run unless its id is there (`taken`). A job that cannot overlap then takes the
   * record `running:<job>` of the controls: an insert, or a write at the revision read when its
   * run's heartbeat is older than `staleMs` by the store's clock. Of two pods with different run
   * ids, one gets it; the other's run becomes `skipped` (`overlap`).
   */
  async claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    const inserted = await this._insert(this.runs, record.runId, this._runBody(record));
    if (!inserted.isInserted) {
      return 'taken';
    }
    if (options.canOverlap || (await this._lock(record, options.staleMs))) {
      return 'claimed';
    }
    await this._writeRun({
      ...record,
      status: 'skipped',
      skipReason: 'overlap',
      finishedAt: record.startedAt,
      durationMs: 0,
    });
    return 'overlap';
  }

  /**
   * Writes the record unless the stored one has ended already: a late heartbeat never turns a
   * finished run back to `running`. A `running` record refreshes its job's running run (the
   * store's time); an ended one removes it. A write between is read again once: when the record
   * still belongs to the run, the write is tried again; when another pod took it over, it is left.
   */
  async update(record: RunRecord): Promise<void> {
    await this._writeRun(record);
    const key = `${LOCK_PREFIX}${record.job}`;
    for (let attempt = 1; attempt <= 2; attempt++) {
      const held = await this.controls.get(key);
      if (held === undefined || (held.value as unknown as StoredLock).runId !== record.runId) {
        return;
      }
      try {
        if (record.status === 'running') {
          await this.controls.update(key, await this._lockBody(record), held.revision);
        } else {
          await this.controls.remove(key, held.revision);
        }
        return;
      } catch (e) {
        if (!(e instanceof ConflictError)) {
          throw e;
        }
        // Changed or gone between the read and the write: read again, once.
      }
    }
  }

  async findRun(runId: string): Promise<RunRecord | undefined> {
    const found = await this.runs.get(runId);
    return found === undefined ? undefined : this._record(found.value);
  }

  /**
   * A page of a job's runs, newest first, and their count. The layer's `find` takes no offset and
   * gives no count, so the page reads the entity store's collection itself, on the index
   * `job (job, startedMs)` (the runs have no TTL, so none of them is hidden).
   */
  async listRuns(
    job: string,
    page: { readonly limit: number; readonly offset: number },
  ): Promise<RunPage> {
    const where: StoreWhere[] = [{ path: 'job', op: 'eq', values: [job] }];
    const collection = this.runs.collection;
    const found = await collection.find({
      where,
      orderBy: [
        { path: 'startedMs', direction: 'desc' },
        { path: 'runId', direction: 'desc' },
      ],
      limit: page.limit,
      offset: page.offset,
      isConsistent: true,
    });
    return {
      items: found.map((r) => this._record(r.value)),
      total: await collection.count(where, { isConsistent: true }),
    };
  }

  async findControl(job: string): Promise<JobControl | undefined> {
    const found = await this.controls.get(job);
    return found === undefined ? undefined : this._control(found.value);
  }

  /** Replaces the control of a job, at the revision read, so a `changeControl` between sees it. */
  async setControl(job: string, control: JobControl): Promise<void> {
    await this.changeControl(job, () => control);
  }

  /**
   * Changes the control of a job by compare-and-set on its revision: a missing record is inserted
   * unless another pod inserted it first, an existing one written at the revision read. A write
   * between is read again, up to `TRIES` times.
   * @throws {JobControlConflictError} when the control kept changing.
   */
  async changeControl(
    job: string,
    change: (control: JobControl) => JobControl,
  ): Promise<JobControl> {
    for (let attempt = 0; attempt < TRIES; attempt++) {
      const found = await this.controls.get(job);
      const next = change(found === undefined ? {} : this._control(found.value));
      const body = this._controlBody(job, next);
      if (found === undefined) {
        if ((await this._insert(this.controls, job, body)).isInserted) {
          return next;
        }
        continue;
      }
      try {
        await this.controls.update(job, body, found.revision);
        return next;
      } catch (e) {
        if (!(e instanceof ConflictError)) {
          throw e;
        }
        // Written between the read and the write: read again.
      }
    }
    throw new JobControlConflictError({ job, tries: TRIES });
  }

  /** The first insert of the claim's id wins; the record keeps the change's time for `purge`. */
  async claimChange(claim: ChangeClaim): Promise<boolean> {
    const inserted = await this._insert(
      this.controls,
      `${CLAIM_PREFIX}${claim.claimId}`,
      bodyOf({
        kind: CLAIM_KIND,
        job: claim.job,
        changeId: claim.changeId,
        [KEPT_PATH]: claim.at.getTime(),
      }),
    );
    return inserted.isInserted;
  }

  async lastScheduled(job: string): Promise<Date | undefined> {
    const [last] = await this.runs.find({
      where: [
        { path: 'job', op: 'eq', values: [job] },
        { path: 'trigger', op: 'in', values: ['schedule', 'misfire'] },
      ],
      orderBy: [{ path: 'scheduledMs', direction: 'desc' }],
      limit: 1,
    });
    const at = last?.value['scheduledMs'];
    return typeof at === 'number' ? new Date(at) : undefined;
  }

  /**
   * Removes the runs started before the time, the claims of changes planned before it and the
   * running runs whose last heartbeat is older, with the expiry of the record layer (one `DELETE`
   * where the store has it, else a sweep by revision). The time is the scheduler's.
   */
  async purge(before: Date): Promise<number> {
    // `expire` removes what is at or before its time; the contract removes what is before.
    const at = before.getTime() - 1;
    const removed = await this.runs.collection.expire('startedMs', at);
    await this.controls.collection.expire(KEPT_PATH, at);
    return Math.max(0, removed);
  }

  /**
   * `insertIfAbsent`, read again after a conflict of the database between two inserts of one key
   * (MySQL may stop one of them as a deadlock), up to `TRIES` times.
   * @throws {ConflictError} When the inserts kept meeting.
   */
  private async _insert(
    records: RecordCollection,
    key: string,
    value: StoreValue,
  ): Promise<RecordInsert> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await records.insertIfAbsent(key, value);
      } catch (e) {
        if (!(e instanceof ConflictError) || attempt >= TRIES) {
          throw e;
        }
      }
    }
  }

  /**
   * Writes a run unless it has ended already, at the revision read. A write that keeps meeting
   * another one is never lost silently: after `TRIES` tries the last conflict is logged and thrown,
   * so the caller's retry and report see it.
   * @throws {RecordConflictError} When the run kept changing.
   */
  private async _writeRun(record: RunRecord): Promise<void> {
    const body = this._runBody(record);
    let conflict: ConflictError | undefined;
    for (let attempt = 0; attempt < TRIES; attempt++) {
      const found = await this.runs.get(record.runId);
      if (found === undefined) {
        if ((await this._insert(this.runs, record.runId, body)).isInserted) {
          return;
        }
        continue;
      }
      if (found.value['status'] !== 'running') {
        return;
      }
      try {
        await this.runs.update(record.runId, body, found.revision);
        return;
      } catch (e) {
        if (!(e instanceof ConflictError)) {
          throw e;
        }
        conflict = e;
      }
    }
    log.warn('a run record kept meeting other writes and was not written', conflict, {
      job: record.job,
      runId: record.runId,
      status: record.status,
      tries: TRIES,
    });
    throw conflict ?? new RecordConflictError({ key: record.runId, collection: this.runs.table });
  }

  /**
   * Takes the running run record of the run's job: free, or held by a run whose heartbeat is
   * older than `staleMs` by the store's clock.
   */
  private async _lock(record: RunRecord, staleMs: number): Promise<boolean> {
    const key = `${LOCK_PREFIX}${record.job}`;
    for (let attempt = 0; attempt < TRIES; attempt++) {
      const body = await this._lockBody(record);
      const inserted = await this._insert(this.controls, key, body);
      if (inserted.isInserted) {
        return true;
      }
      const held: SystemRecord = inserted.record;
      const beat = (held.value as unknown as StoredLock).keptMs;
      if (beat >= (body[KEPT_PATH] as number) - staleMs) {
        return false;
      }
      try {
        await this.controls.update(key, body, held.revision);
        return true;
      } catch (e) {
        if (!(e instanceof ConflictError)) {
          throw e;
        }
        // Taken over or freed meanwhile: read again.
      }
    }
    return false;
  }

  /** The running run record of a job, at the store's time now. */
  private async _lockBody(record: RunRecord): Promise<StoreValue> {
    const lock: StoredLock = {
      kind: LOCK_KIND,
      job: record.job,
      runId: record.runId,
      keptMs: await this.controls.now(),
    };
    return bodyOf(lock);
  }

  private _runBody(record: RunRecord): StoreValue {
    return bodyOf({
      ...record,
      startedMs: record.startedAt.getTime(),
      scheduledMs: record.scheduledAt.getTime(),
    });
  }

  private _record(value: StoreValue): RunRecord {
    const copy: StoreValue = { ...value };
    // The times in milliseconds serve the queries only.
    delete copy['startedMs'];
    delete copy['scheduledMs'];
    const { scheduledAt, startedAt, finishedAt, heartbeatAt, ...rest } =
      copy as unknown as StoredRun;
    return {
      ...rest,
      scheduledAt: new Date(scheduledAt),
      startedAt: new Date(startedAt),
      ...(finishedAt === undefined ? {} : { finishedAt: new Date(finishedAt) }),
      ...(heartbeatAt === undefined ? {} : { heartbeatAt: new Date(heartbeatAt) }),
    };
  }

  /** The record of a job's control: its parts in JSON, with their times as ISO strings. */
  private _controlBody(job: string, control: JobControl): StoreValue {
    const changes = control.changes ?? [];
    return bodyOf({
      kind: CONTROL_KIND,
      job,
      pause: control.pause,
      disabled: control.disabled,
      stopped: control.stopped,
      ...(changes.length === 0 ? {} : { changes }),
    });
  }

  private _control(value: StoreValue): JobControl {
    return storedControlCodec.fromStored(value);
  }
}

/**
 * A new store of the scheduler on the system records of an entity store:
 * `CronerProvider.create().scheduler({ store: recordsSchedulerStore({ store: 'main' }) })`. The
 * schema step `records.scheduler.{store}` of `@leyyo/core` makes its collections (`leyyo run
 * core.schema`); in development and test the start does.
 * @throws {DeveloperError} `leyyo.entity.records.invalid-name` for a configured table prefix that
 * makes a name too long (at the first use).
 */
export function recordsSchedulerStore(
  options: RecordsSchedulerStoreOptions = {},
): RecordsSchedulerStore {
  return new RecordsSchedulerStoreImpl(options);
}
