import {
  DocumentBase,
  DocumentChangedError,
  DocumentExistsError,
  DocumentMissingError,
  documents,
  type DocumentCollection,
  type DocumentValue,
  type DocumentWhere,
} from '@leyyo/document';
import { logger } from '@leyyo/core';
import {
  plugs,
  type ChangeClaim,
  type ClaimOptions,
  type ClaimOutcome,
  type JobControl,
  JobControlConflictError,
  type PlugRef,
  type RunPage,
  type RunRecord,
  type SchedulerStore,
  storedControlCodec,
} from '@leyyo/scheduler';

/** Options of `documentSchedulerStore`. */
export interface DocumentSchedulerStoreOptions {
  /** The collection of the runs; `scheduler_runs` by default. */
  readonly runs?: string;
  /** The collection of the controls and of the claims of timed changes; `scheduler_controls`. */
  readonly controls?: string;
  /**
   * Creates the collections and their indexes when they are missing (`ensureCollection`,
   * `ensureIndex`); `false` by default: DevOps creates them, as the README says.
   */
  readonly shouldCreateCollections?: boolean;
}

/** The two collections of a store. */
interface Collections {
  readonly runs: DocumentCollection;
  readonly controls: DocumentCollection;
}

/** A run as a document: its times are ISO strings. */
type StoredRun = {
  readonly [K in keyof RunRecord]: RunRecord[K] extends Date | undefined ? string : RunRecord[K];
};

/**
 * The key prefix of the claims of timed changes in the controls collection: `change:<claim id>`.
 * A job's FQN never has a colon, so they never meet a job's control.
 */
const CLAIM_PREFIX = 'change:';
/** The `kind` of a claim document. */
const CLAIM_KIND = 'change-claim';
/**
 * The key prefix of the document that holds the running run of a job that cannot overlap:
 * `running:<job>`, with its `runId` and its last heartbeat.
 */
const LOCK_PREFIX = 'running:';
/** The `kind` of the running run's document. */
const LOCK_KIND = 'run-lock';
/** How often a write that lost a race (a changed CAS) is tried again. */
const RETRIES = 5;

const log = logger.named('leyyo.scheduler.document.DocumentSchedulerStore');

/** The document of a job's running run. */
interface StoredLock {
  readonly kind: typeof LOCK_KIND;
  readonly job: string;
  readonly runId: string;
  readonly heartbeatAt: string;
}
/** How many documents `purge` removes per query. */
const PURGE_PAGE = 500;

const documentKind = {
  kind: 'document store',
  find: (name: string) => documents.find(name),
  is: (value: unknown): value is DocumentBase => value instanceof DocumentBase,
};

/** A value as a document: dates become ISO strings, `undefined` fields go. */
const toDocument = (value: object): DocumentValue =>
  JSON.parse(JSON.stringify(value)) as DocumentValue;

const time = (value: string | undefined): Date | undefined =>
  value === undefined ? undefined : new Date(value);

/**
 * The store on a store of `@leyyo/document` (Couchbase, MongoDB, ...): the runs keyed by their id,
 * the controls keyed by their job. A run's id is its key and `insert` fails on a taken key, so of
 * two pods the first insert wins.
 */
class DocumentSchedulerStore implements SchedulerStore {
  /** The pods of the service share the store: a dead pod's run is seen by the others. */
  readonly isShared = true;
  private readonly _ref: PlugRef<DocumentBase>;
  private readonly _runs: string;
  private readonly _controls: string;
  private readonly _shouldCreateCollections: boolean;
  private _collections: Collections | undefined;
  /** The stores prepared so far: once each, also those a function gives. */
  private readonly _prepared = new WeakMap<DocumentBase, Promise<Collections>>();

  constructor(ref: PlugRef<DocumentBase>, options: DocumentSchedulerStoreOptions) {
    this._ref = ref;
    this._runs = options.runs ?? 'scheduler_runs';
    this._controls = options.controls ?? 'scheduler_controls';
    this._shouldCreateCollections = options.shouldCreateCollections ?? false;
  }

  get name(): string {
    if (plugs.isFactory(this._ref, documentKind)) {
      return 'document:(function)';
    }
    const store = this._collections?.runs.store;
    return `document:${store?.name ?? (typeof this._ref === 'string' ? this._ref : '?')}`;
  }

  /**
   * Resolves the store and, with `shouldCreateCollections`, creates the collections and their
   * indexes. A function in place of the store is resolved at every use instead, and each store it
   * gives is prepared the first time.
   * @throws {DeveloperError} `leyyo.scheduler.plug-not-found`, `leyyo.scheduler.plug-wrong-kind`.
   */
  async open(): Promise<void> {
    if (plugs.isFactory(this._ref, documentKind)) {
      return;
    }
    this._collections = await this._prepare(plugs.resolve(this._ref, documentKind));
  }

  /**
   * Inserts the run; a taken id fails the insert (`taken`). A job that cannot overlap then takes
   * the document `running:<job>` of the controls: an insert, or a replace guarded by its CAS when
   * its run's heartbeat is older than `staleBefore` (by the clocks of the pods: a document store
   * has no clock to ask). Of two pods with different run ids, one gets it; the other's run becomes
   * `skipped` (`overlap`).
   */
  async claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    const { runs, controls } = await this._ready();
    try {
      await runs.insert(record.runId, toDocument(record));
    } catch (e) {
      if (e instanceof DocumentExistsError) {
        return 'taken';
      }
      throw e;
    }
    if (options.canOverlap || (await this._lock(controls, record, options.staleBefore))) {
      return 'claimed';
    }
    await this._write(runs, {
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
   * finished run back to `running`. A `running` record refreshes its job's running run document;
   * an ended one removes it. A CAS conflict is read again once: when the document still belongs
   * to the run (a heartbeat of the same run landed between the read and the write), the write is
   * tried again; when another pod took it over, it is left.
   */
  async update(record: RunRecord): Promise<void> {
    const { runs, controls } = await this._ready();
    await this._write(runs, record);
    const key = `${LOCK_PREFIX}${record.job}`;
    for (let attempt = 1; attempt <= 2; attempt++) {
      const held = await controls.get(key);
      if (held === undefined || (held.value as unknown as StoredLock).runId !== record.runId) {
        return;
      }
      const options = held.cas === undefined ? {} : { cas: held.cas };
      try {
        if (record.status === 'running') {
          await controls.replace(key, this._lockOf(record), options);
        } else {
          await controls.remove(key, options);
        }
        return;
      } catch (e) {
        if (e instanceof DocumentMissingError) {
          // Gone: it is not this run's any more.
          return;
        }
        if (!(e instanceof DocumentChangedError)) {
          throw e;
        }
        // Changed between the read and the write: read again, once.
      }
    }
  }

  /**
   * Writes a run unless it has ended already, guarded by its CAS against a write between. A write
   * that keeps meeting another one is never lost silently: after `RETRIES` tries the last conflict
   * is logged and thrown, so the caller's retry and report see it.
   * @throws {DocumentChangedError} (or the exists / missing class of the last conflict).
   */
  private async _write(runs: DocumentCollection, record: RunRecord): Promise<void> {
    let conflict: DocumentChangedError | DocumentExistsError | DocumentMissingError | undefined;
    for (let attempt = 0; attempt < RETRIES; attempt++) {
      const found = await runs.get(record.runId);
      try {
        if (found === undefined) {
          await runs.insert(record.runId, toDocument(record));
        } else if ((found.value as unknown as StoredRun).status !== 'running') {
          return;
        } else {
          await runs.replace(
            record.runId,
            toDocument(record),
            found.cas === undefined ? {} : { cas: found.cas },
          );
        }
        return;
      } catch (e) {
        if (!(
          e instanceof DocumentChangedError ||
          e instanceof DocumentExistsError ||
          e instanceof DocumentMissingError
        )) {
          throw e;
        }
        conflict = e;
      }
    }
    log.warn('a run record kept meeting other writes and was not written', conflict, {
      job: record.job,
      runId: record.runId,
      status: record.status,
      tries: RETRIES,
    });
    throw (
      conflict ?? new DocumentChangedError('The run record kept changing', { runId: record.runId })
    );
  }

  /** Takes the running run document of the run's job: free, or held by a stale run. */
  private async _lock(
    controls: DocumentCollection,
    record: RunRecord,
    staleBefore: Date,
  ): Promise<boolean> {
    const key = `${LOCK_PREFIX}${record.job}`;
    const lock = this._lockOf(record);
    for (let attempt = 0; attempt < RETRIES; attempt++) {
      try {
        await controls.insert(key, lock);
        return true;
      } catch (e) {
        if (!(e instanceof DocumentExistsError)) {
          throw e;
        }
      }
      const held = await controls.get(key);
      if (held === undefined) {
        // Freed between the insert and the read: try again.
        continue;
      }
      if ((held.value as unknown as StoredLock).heartbeatAt >= staleBefore.toISOString()) {
        return false;
      }
      try {
        await controls.replace(key, lock, held.cas === undefined ? {} : { cas: held.cas });
        return true;
      } catch (e) {
        if (e instanceof DocumentChangedError) {
          // Another pod took it over first.
          return false;
        }
        if (!(e instanceof DocumentMissingError)) {
          throw e;
        }
      }
    }
    return false;
  }

  private _lockOf(record: RunRecord): DocumentValue {
    const lock: StoredLock = {
      kind: LOCK_KIND,
      job: record.job,
      runId: record.runId,
      heartbeatAt: (record.heartbeatAt ?? record.startedAt).toISOString(),
    };
    return toDocument(lock);
  }

  async findRun(runId: string): Promise<RunRecord | undefined> {
    const { runs } = await this._ready();
    const found = await runs.get(runId);
    return found === undefined ? undefined : this._record(found.value as unknown as StoredRun);
  }

  async listRuns(
    job: string,
    page: { readonly limit: number; readonly offset: number },
  ): Promise<RunPage> {
    const { runs } = await this._ready();
    const where: DocumentWhere[] = [{ path: 'job', op: 'eq', values: [job] }];
    const found = await runs.find({
      where,
      orderBy: [{ path: 'startedAt', direction: 'desc' }],
      limit: page.limit,
      offset: page.offset,
      isConsistent: true,
    });
    return {
      items: found.map((r) => this._record(r.value as unknown as StoredRun)),
      total: await runs.count(where),
    };
  }

  async findControl(job: string): Promise<JobControl | undefined> {
    const { controls } = await this._ready();
    const found = await controls.get(job);
    if (found === undefined) {
      return undefined;
    }
    return storedControlCodec.fromStored(found.value);
  }

  async setControl(job: string, control: JobControl): Promise<void> {
    const { controls } = await this._ready();
    await controls.upsert(job, this._controlDocument(job, control));
  }

  /**
   * Changes the control of a job by compare-and-set on its document's CAS: a missing document is
   * inserted (the first insert wins), an existing one replaced with the CAS read. A write between
   * is read again, up to `RETRIES` times.
   * @throws {JobControlConflictError} when the control kept changing.
   */
  async changeControl(
    job: string,
    change: (control: JobControl) => JobControl,
  ): Promise<JobControl> {
    const { controls } = await this._ready();
    for (let attempt = 0; attempt < RETRIES; attempt++) {
      const found = await controls.get(job);
      const next = change(found === undefined ? {} : storedControlCodec.fromStored(found.value));
      try {
        if (found === undefined) {
          await controls.insert(job, this._controlDocument(job, next));
        } else {
          await controls.replace(
            job,
            this._controlDocument(job, next),
            found.cas === undefined ? {} : { cas: found.cas },
          );
        }
        return next;
      } catch (e) {
        if (!(
          e instanceof DocumentChangedError ||
          e instanceof DocumentExistsError ||
          e instanceof DocumentMissingError
        )) {
          throw e;
        }
        // Written between the read and the write: read again.
      }
    }
    throw new JobControlConflictError({ job, tries: RETRIES });
  }

  /** The document of a job's control. */
  private _controlDocument(job: string, control: JobControl): DocumentValue {
    const changes = control.changes ?? [];
    return toDocument({
      kind: 'control',
      job,
      pause: control.pause,
      disabled: control.disabled,
      stopped: control.stopped,
      ...(changes.length === 0 ? {} : { changes }),
      updatedAt: new Date(),
    });
  }

  async claimChange(claim: ChangeClaim): Promise<boolean> {
    const { controls } = await this._ready();
    try {
      await controls.insert(
        `${CLAIM_PREFIX}${claim.claimId}`,
        toDocument({ kind: CLAIM_KIND, job: claim.job, changeId: claim.changeId, at: claim.at }),
      );
      return true;
    } catch (e) {
      if (e instanceof DocumentExistsError) {
        return false;
      }
      throw e;
    }
  }

  async lastScheduled(job: string): Promise<Date | undefined> {
    const { runs } = await this._ready();
    const [last] = await runs.find({
      where: [
        { path: 'job', op: 'eq', values: [job] },
        { path: 'trigger', op: 'in', values: ['schedule', 'misfire'] },
      ],
      select: ['scheduledAt'],
      orderBy: [{ path: 'scheduledAt', direction: 'desc' }],
      limit: 1,
      isConsistent: true,
    });
    return time((last?.value as { scheduledAt?: string } | undefined)?.scheduledAt);
  }

  async purge(before: Date): Promise<number> {
    const { runs, controls } = await this._ready();
    const at = before.toISOString();
    const removed = await this._removeAll(runs, [{ path: 'startedAt', op: 'lt', values: [at] }]);
    await this._removeAll(controls, [
      { path: 'kind', op: 'eq', values: [CLAIM_KIND] },
      { path: 'at', op: 'lt', values: [at] },
    ]);
    // A running run document left by a run that never ended (its pod died).
    await this._removeAll(controls, [
      { path: 'kind', op: 'eq', values: [LOCK_KIND] },
      { path: 'heartbeatAt', op: 'lt', values: [at] },
    ]);
    return removed;
  }

  /** Removes every document that matches, a page at a time; gives how many. */
  private async _removeAll(
    collection: DocumentCollection,
    where: readonly DocumentWhere[],
  ): Promise<number> {
    let count = 0;
    for (;;) {
      const page = await collection.find({ where, limit: PURGE_PAGE, isConsistent: true });
      for (const { key } of page) {
        try {
          await collection.remove(key);
          count++;
        } catch (e) {
          // Another pod removed it first.
          if (!(e instanceof DocumentMissingError)) {
            throw e;
          }
        }
      }
      if (page.length < PURGE_PAGE) {
        return count;
      }
    }
  }

  /** The collections of a store, created with their indexes when asked, once per store. */
  private _prepare(store: DocumentBase): Promise<Collections> {
    let prepared = this._prepared.get(store);
    if (prepared === undefined) {
      prepared = this._create(store);
      this._prepared.set(store, prepared);
      prepared.catch(() => {
        this._prepared.delete(store);
      });
    }
    return prepared;
  }

  private async _create(store: DocumentBase): Promise<Collections> {
    const collections = {
      runs: store.collection(this._runs),
      controls: store.collection(this._controls),
    };
    if (this._shouldCreateCollections) {
      await collections.runs.ensureCollection();
      await collections.controls.ensureCollection();
      await collections.runs.ensureIndex({
        name: `ix_${this._runs}_job_started`,
        fields: ['job', 'startedAt'],
      });
      await collections.runs.ensureIndex({
        name: `ix_${this._runs}_started`,
        fields: ['startedAt'],
      });
      await collections.controls.ensureIndex({
        name: `ix_${this._controls}_kind_at`,
        fields: ['kind', 'at'],
      });
    }
    return collections;
  }

  private async _ready(): Promise<Collections> {
    if (plugs.isFactory(this._ref, documentKind)) {
      return this._prepare(plugs.resolve(this._ref, documentKind));
    }
    // Not opened yet (a store used before the scheduler started): resolved now.
    this._collections ??= await this._prepare(plugs.resolve(this._ref, documentKind));
    return this._collections;
  }

  private _record(stored: StoredRun): RunRecord {
    const { scheduledAt, startedAt, finishedAt, heartbeatAt, ...rest } = stored;
    return {
      ...rest,
      scheduledAt: new Date(scheduledAt),
      startedAt: new Date(startedAt),
      ...(finishedAt === undefined ? {} : { finishedAt: new Date(finishedAt) }),
      ...(heartbeatAt === undefined ? {} : { heartbeatAt: new Date(heartbeatAt) }),
    };
  }
}

/**
 * The scheduler's store on a store of `@leyyo/document`, given by name, token or object
 * (`prv.6.3`), or by a function called at every use:
 * `documentSchedulerStore('main', { shouldCreateCollections: true })`.
 */
export function documentSchedulerStore(
  ref: PlugRef<DocumentBase>,
  options: DocumentSchedulerStoreOptions = {},
): SchedulerStore {
  return new DocumentSchedulerStore(ref, options);
}
