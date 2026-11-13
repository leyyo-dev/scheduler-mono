import {
  DocumentBase,
  DocumentExistsError,
  DocumentMissingError,
  documents,
  type DocumentCollection,
  type DocumentValue,
  type DocumentWhere,
} from '@leyyo/document';
import {
  plugs,
  type ChangeClaim,
  type ClaimOptions,
  type ClaimOutcome,
  type JobChange,
  type JobControl,
  type JobPause,
  type JobSwitch,
  type PlugRef,
  type RunPage,
  type RunRecord,
  type SchedulerStore,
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

/** A control part as JSON gives it back: its times are strings. */
type Stored<T> = { readonly [K in keyof T]: T[K] extends Date | undefined ? string : T[K] };

/** A control as a document. */
interface StoredControl {
  readonly kind: 'control';
  readonly job: string;
  readonly pause?: Stored<JobPause>;
  readonly disabled?: Stored<JobSwitch>;
  readonly stopped?: Stored<JobSwitch>;
  readonly changes?: readonly Stored<JobChange>[];
  readonly updatedAt: string;
}

/**
 * The key prefix of the claims of timed changes in the controls collection: `change:<claim id>`.
 * A job's FQN never has a colon, so they never meet a job's control.
 */
const CLAIM_PREFIX = 'change:';
/** The `kind` of a claim document. */
const CLAIM_KIND = 'change-claim';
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

  async claim(record: RunRecord, options: ClaimOptions): Promise<ClaimOutcome> {
    const { runs } = await this._ready();
    let stored = record;
    let outcome: ClaimOutcome = 'claimed';
    if (!options.canOverlap) {
      const going = await runs.find({
        where: [
          { path: 'job', op: 'eq', values: [record.job] },
          { path: 'status', op: 'eq', values: ['running'] },
          { path: 'heartbeatAt', op: 'gte', values: [options.staleBefore.toISOString()] },
        ],
        select: ['runId'],
        limit: 1,
        isConsistent: true,
      });
      if (going.length > 0) {
        stored = {
          ...record,
          status: 'skipped',
          skipReason: 'overlap',
          finishedAt: record.startedAt,
          durationMs: 0,
        };
        outcome = 'overlap';
      }
    }
    try {
      await runs.insert(record.runId, toDocument(stored));
    } catch (e) {
      if (e instanceof DocumentExistsError) {
        return 'taken';
      }
      throw e;
    }
    return outcome;
  }

  async update(record: RunRecord): Promise<void> {
    const { runs } = await this._ready();
    await runs.upsert(record.runId, toDocument(record));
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
    const stored = found.value as unknown as StoredControl;
    const { pause, disabled, stopped, changes } = stored;
    return {
      ...(pause === undefined
        ? {}
        : {
            pause: {
              reason: pause.reason,
              at: new Date(pause.at),
              ...(pause.from === undefined ? {} : { from: new Date(pause.from) }),
              ...(pause.until === undefined ? {} : { until: new Date(pause.until) }),
              ...(pause.by === undefined ? {} : { by: pause.by }),
            },
          }),
      ...(disabled === undefined ? {} : { disabled: this._switch(disabled) }),
      ...(stopped === undefined ? {} : { stopped: this._switch(stopped) }),
      ...(changes === undefined || changes.length === 0
        ? {}
        : {
            changes: changes.map((c): JobChange => ({
              id: c.id,
              action: c.action,
              at: new Date(c.at),
              ...(c.reason === undefined ? {} : { reason: c.reason }),
              ...(c.by === undefined ? {} : { by: c.by }),
            })),
          }),
    };
  }

  async setControl(job: string, control: JobControl): Promise<void> {
    const { controls } = await this._ready();
    const changes = control.changes ?? [];
    await controls.upsert(
      job,
      toDocument({
        kind: 'control',
        job,
        pause: control.pause,
        disabled: control.disabled,
        stopped: control.stopped,
        ...(changes.length === 0 ? {} : { changes }),
        updatedAt: new Date(),
      }),
    );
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

  private _switch(stored: Stored<JobSwitch>): JobSwitch {
    return {
      at: new Date(stored.at),
      ...(stored.reason === undefined ? {} : { reason: stored.reason }),
      ...(stored.by === undefined ? {} : { by: stored.by }),
    };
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
