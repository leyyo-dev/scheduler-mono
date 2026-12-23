import { config, deployment, DeveloperError, developerWarnings, testResets } from '@leyyo/core';
import { SchedulerMemoryConfig } from './config/scheduler-memory.config.ts';
import { SchedulerConfig } from './config/scheduler.config.ts';
import { memorySchedulerStore, type SchedulerStore } from './store.ts';

/** The name of the store `schedulers.get()` answers without a name; the scheduler reads it. */
export const SCHEDULER_DEFAULT_NAME = 'main';

/** How a scheduler store is attached: the exception of a memory store. */
export interface SchedulerAttachOptions {
  /**
   * Lets a memory store run outside `development` and `test`, with the reason: it is not shared
   * by the pods (every pod runs every job) and is lost on a restart. `SCHEDULER_MEMORY_REASON`
   * does the same for every memory store.
   */
  readonly memory?: { readonly reason: string };
}

/** How `schedulers.attachMemory` makes a memory store. */
export interface SchedulerMemoryOptions extends SchedulerAttachOptions {
  /**
   * The most runs the store keeps per job; `SCHEDULER_MAX_RUNS_PER_JOB` (100) when left out.
   */
  readonly maxRunsPerJob?: number;
}

/**
 * The stores of the scheduler, by name. The scheduler reads `main`; a setup of a store package
 * attaches it (`SchedulerRecords.create().configure({ store: 'main' }).attach()` of
 * `@leyyo/scheduler-records`), a test `schedulers.attachMemory()`.
 */
export interface Schedulers {
  /**
   * The store of a name (`main` by default). Without an attached `main`, a memory store is made
   * for it, checked against the environment when the scheduler opens (`open`).
   * @throws {DeveloperError} `leyyo.scheduler.unknown-store` for another name never attached.
   */
  get(name?: string): SchedulerStore;
  /** The store of a name, or `undefined`; makes none. */
  find(name?: string): SchedulerStore | undefined;
  /** The names of the attached stores. */
  readonly names: readonly string[];
  /**
   * Adds a store; the setups of the store packages call it. Only the application attaches, before
   * the scheduler opens.
   * @throws {DeveloperError} `leyyo.scheduler.name-taken` for a name attached before;
   * `leyyo.scheduler.invalid-name` for a name that is not kebab-case.
   */
  attach(name: string, store: SchedulerStore, options?: SchedulerAttachOptions): SchedulerStore;
  /**
   * Adds a memory store: runs and controls of this process only, for one pod and for tests.
   * @throws {DeveloperError} the errors of `attach`; `leyyo.scheduler.invalid-options` for a
   * `maxRunsPerJob` that is not a positive integer.
   */
  attachMemory(name?: string, options?: SchedulerMemoryOptions): SchedulerStore;
  /**
   * Checks the store of a name (`main` by default) against the environment: a memory store gives a
   * developer warning in `development` and `test` and is refused elsewhere without a reason. The
   * scheduler calls it when it opens.
   * @throws {DeveloperError} `leyyo.scheduler.memory-refused`.
   */
  open(name?: string): void;
  /** Only for tests: forgets every store. */
  $testReset(): void;
}

const NAME = /^[a-z][a-z0-9-]{0,62}$/;

/** A store and how it was attached. */
interface Entry {
  readonly store: SchedulerStore;
  readonly options: SchedulerAttachOptions;
  readonly isMemory: boolean;
}

class SchedulersImpl implements Schedulers {
  private readonly _entries = new Map<string, Entry>();

  get names(): readonly string[] {
    return [...this._entries.keys()];
  }

  get(name = SCHEDULER_DEFAULT_NAME): SchedulerStore {
    const found = this._entries.get(name);
    if (found !== undefined) {
      return found.store;
    }
    if (name !== SCHEDULER_DEFAULT_NAME) {
      throw new DeveloperError('leyyo.scheduler.unknown-store', `No scheduler store ${name}`, {
        name,
        known: this.names,
        fix: `Attach it at start, e.g. SchedulerRecords.create('${name}').configure({ store: 'main' }).attach() of @leyyo/scheduler-records.`,
      });
    }
    return this.attachMemory(name);
  }

  find(name = SCHEDULER_DEFAULT_NAME): SchedulerStore | undefined {
    return this._entries.get(name)?.store;
  }

  attach(
    name: string,
    store: SchedulerStore,
    options: SchedulerAttachOptions = {},
  ): SchedulerStore {
    return this._add(name, store, options, false);
  }

  attachMemory(
    name = SCHEDULER_DEFAULT_NAME,
    options: SchedulerMemoryOptions = {},
  ): SchedulerStore {
    const { maxRunsPerJob, ...attach } = options;
    // Without a loaded config (a test, a script without the lifecycle) the default of the section.
    const loaded = config.isLoaded ? config.get(SchedulerConfig) : new SchedulerConfig();
    const store = memorySchedulerStore({ maxRunsPerJob: maxRunsPerJob ?? loaded.maxRunsPerJob });
    return this._add(name, store, attach, true);
  }

  open(name = SCHEDULER_DEFAULT_NAME): void {
    const entry = this._entries.get(name);
    if (entry?.isMemory !== true) {
      return;
    }
    const environment = deployment.environment;
    if (environment === 'development' || environment === 'test') {
      developerWarnings.warn(
        'leyyo.scheduler.memory',
        `The scheduler store ${name} keeps its runs in memory`,
        {
          name,
          hint: 'A memory store is not shared by the pods and is lost on a restart: every pod runs every job, and the history of the runs is gone with the pod; outside development and test it needs a reason.',
          fix: `Attach a store: SchedulerRecords.create('${name}').configure({ store: 'main' }).attach() of @leyyo/scheduler-records.`,
        },
      );
      return;
    }
    // Without a loaded config (a script, `schedulerTesting.run` without an application) the
    // section is read from its sources as they are, so the refusal says what to do.
    // The option first, the variable second; an empty text of one never hides the other.
    const reason = [
      entry.options.memory?.reason,
      config.isLoaded
        ? config.get(SchedulerMemoryConfig).reason
        : config.$leyyo.peek(SchedulerMemoryConfig)?.reason,
    ].find((i) => typeof i === 'string' && i.trim() !== '');
    if (reason === undefined) {
      throw new DeveloperError(
        'leyyo.scheduler.memory-refused',
        `The scheduler store ${name} would keep its runs in memory in ${environment}`,
        {
          name,
          environment,
          hint: 'A memory store is not shared by the pods (every pod runs every job, the nightly job once per pod) and loses the history on a restart, so it runs outside development and test only with a stated reason.',
          fix: `For an application that runs one pod, state why memory is fine; one line is enough:\nSCHEDULER_MEMORY_REASON='one pod'\n(or schedulers.attachMemory('${name}', { memory: { reason: 'one pod' } })). With several pods, attach a shared store: SchedulerRecords.create('${name}').configure({ store: 'main' }).attach() of @leyyo/scheduler-records.`,
        },
      );
    }
    developerWarnings.warn(
      'leyyo.scheduler.memory.exception',
      `The scheduler store ${name} keeps its runs in memory in ${environment}: run one pod only, as every pod runs every job`,
      {
        name,
        environment,
        reason,
        hint: 'The reason is taken as given and cannot be checked: two pods with it run the nightly job twice, each with this one warning.',
      },
    );
  }

  $testReset(): void {
    this._entries.clear();
  }

  private _add(
    name: string,
    store: SchedulerStore,
    options: SchedulerAttachOptions,
    isMemory: boolean,
  ): SchedulerStore {
    if (!NAME.test(name)) {
      throw new DeveloperError(
        'leyyo.scheduler.invalid-name',
        `The scheduler store name ${name} is not kebab-case`,
        {
          name,
          fix: "Name it in lowercase kebab-case, e.g. 'main'.",
        },
      );
    }
    if (this._entries.has(name)) {
      throw new DeveloperError(
        'leyyo.scheduler.name-taken',
        `The scheduler store ${name} is attached already`,
        {
          name,
          store: store.name,
          fix: 'Attach each scheduler store once, with a name of its own.',
        },
      );
    }
    this._entries.set(name, { store, options, isMemory });
    return store;
  }
}

/** The stores of the scheduler: `schedulers.attachMemory()` in a test. */
export const schedulers: Schedulers = new SchedulersImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.scheduler.schedulers', () => {
  schedulers.$testReset();
});
