import {
  backgroundWork,
  logger,
  ServiceUnavailableError,
  systemInfo,
  timeLimits,
  type StopWork,
} from '@leyyo/core';
import { scheduler, type RunRecord } from '@leyyo/scheduler';
import { EventStreamLimitError } from './event-stream-limit.error.ts';
import type { SchedulerRunEventType } from './scheduler-run-event-type.ts';
import { FQN } from './leyyo/namespace.ts';

/** One event of the scheduler's event stream (`GET /leyyo/scheduler/events`). */
export interface SchedulerRunEvent {
  /**
   * `{pod}:{n}`, the id of the event: a client that connects again sends it in `Last-Event-ID`
   * and gets what it missed when it lands on the same pod, the state of every job otherwise.
   */
  readonly id: string;
  readonly type: SchedulerRunEventType;
  readonly run: RunRecord;
}

/** Options of the event stream: `httpSchedulerApi({ eventPollMs })`. */
export interface SchedulerRunFeedOptions {
  /**
   * How often the store is read while a client listens; 2 000 by default. The store has the runs
   * of every pod, with their progress of the last heartbeat.
   */
  readonly eventPollMs?: number;
  /**
   * The most events kept for a client that reads slower than they come; 1 000 by default. A
   * client past it is ended and connects again (with its `Last-Event-ID`), so a stalled client
   * never holds the memory of the pod.
   */
  readonly maxQueuedEvents?: number;
  /**
   * The most event streams open at once on this pod; 100 by default. A client over it is refused
   * with 503 `EventStreamLimitError` and `Retry-After`, so many panels (or a client that reconnects
   * in a loop) never hold every connection and the memory of the pod.
   */
  readonly maxEventStreams?: number;
}

/** The events of the scheduler's runs as clients listen to them. */
export interface SchedulerRunFeed {
  /** Sets the options. */
  configure(options: SchedulerRunFeedOptions): void;
  /**
   * The events from now on, after what the client missed (its `Last-Event-ID`) or the state of
   * every job; only of one job when it is given. Ends when the loop breaks off (also while it
   * waits for an event), when the client falls `maxQueuedEvents` behind and when the feed closes.
   * @throws {EventStreamLimitError} when `maxEventStreams` streams are open already.
   */
  events(lastEventId?: string, job?: string): AsyncIterableIterator<SchedulerRunEvent>;
  /** Ends every stream and stops reading the store; the scheduler's drain does it. */
  close(): void;
  /** Forgets the events and the options. Only for tests. */
  $testReset(): void;
}

/** The events kept for clients that connect again; older ones get the state instead. */
const KEPT = 200;
/** The runs whose last pushed state is remembered, so the store's runs are not sent twice. */
const SEEN = 1_000;
/** The events a slow client may fall behind by default. */
const MAX_QUEUED = 1_000;
/** The event streams open at once by default. */
const MAX_STREAMS = 100;
/** The seconds a refused client waits before it connects again (`Retry-After`). */
export const EVENT_STREAM_RETRY_AFTER_SECONDS = 5;

/** A client's stream: what it has not read yet, and how to end it. */
interface Stream {
  readonly push: (event: SchedulerRunEvent) => void;
  readonly end: () => void;
}

/** How long a poll waits for the store. */
const READ_TIMEOUT_MS = 15_000;

const log = logger.named(FQN.of('SchedulerRunFeed'));

class SchedulerRunFeedImpl implements SchedulerRunFeed {
  private _pollMs = 2_000;
  private _maxQueued = MAX_QUEUED;
  private _maxStreams = MAX_STREAMS;
  private _sequence = 0;
  private _kept: SchedulerRunEvent[] = [];
  private _seen = new Map<string, string>();
  private readonly _streams = new Set<Stream>();
  private _stopPoll: StopWork | undefined;

  configure(options: SchedulerRunFeedOptions): void {
    this._pollMs = options.eventPollMs ?? 2_000;
    this._maxQueued = options.maxQueuedEvents ?? MAX_QUEUED;
    this._maxStreams = options.maxEventStreams ?? MAX_STREAMS;
  }

  close(): void {
    for (const stream of [...this._streams]) {
      stream.end();
    }
    this._stopPolling();
  }

  events(lastEventId?: string, job?: string): AsyncIterableIterator<SchedulerRunEvent> {
    if (this._streams.size >= this._maxStreams) {
      log.warn('an event stream was refused; too many are open', {
        maxEventStreams: this._maxStreams,
      });
      throw new EventStreamLimitError({
        maxEventStreams: this._maxStreams,
        retryAfterSeconds: EVENT_STREAM_RETRY_AFTER_SECONDS,
      });
    }
    // An iterator of its own, not a generator: a generator waiting for an event takes `return()`
    // only at its next `yield`, so a client gone while nothing happens would stay forever.
    const queue: SchedulerRunEvent[] = [];
    let waiting: ((result: IteratorResult<SchedulerRunEvent>) => void) | undefined;
    let isDone = false;
    const done = (): IteratorResult<SchedulerRunEvent> => ({ done: true, value: undefined });
    // The state this client got of each run, until the run changes: what the next poll finds new
    // for the others may be what this one has already.
    const told = new Map<string, string>();
    const isTold = (event: SchedulerRunEvent): boolean => {
      if (told.get(event.run.runId) === this._stateOf(event.run)) {
        return true;
      }
      told.delete(event.run.runId);
      return false;
    };
    const stream: Stream = {
      push: (event) => {
        if (isDone || (job !== undefined && event.run.job !== job) || isTold(event)) {
          return;
        }
        if (waiting !== undefined) {
          const resolve = waiting;
          waiting = undefined;
          resolve({ done: false, value: event });
          return;
        }
        queue.push(event);
        if (queue.length > this._maxQueued) {
          log.warn('a client of the event stream fell too far behind; it is ended', {
            maxQueuedEvents: this._maxQueued,
          });
          stream.end();
        }
      },
      end: () => {
        if (isDone) {
          return;
        }
        isDone = true;
        queue.length = 0;
        this._streams.delete(stream);
        if (this._streams.size === 0) {
          this._stopPolling();
        }
        const resolve = waiting;
        waiting = undefined;
        resolve?.(done());
      },
    };
    this._streams.add(stream);
    this._startPolling();
    const first = this._firstOf(lastEventId, job).then((events) => {
      for (const { type, run } of events) {
        if (type === 'state') {
          told.set(run.runId, this._stateOf(run));
        }
      }
      // What a poll pushed before the state came.
      const early = queue.splice(0).filter((e) => !isTold(e));
      queue.push(...events, ...early);
    });
    // A failed first read rejects the first `next()`; it is never left unhandled.
    first.catch(() => undefined);
    const iterator: AsyncIterableIterator<SchedulerRunEvent> = {
      next: async () => {
        try {
          await first;
        } catch (e) {
          stream.end();
          throw e;
        }
        if (isDone) {
          return done();
        }
        const event = queue.shift();
        if (event !== undefined) {
          return { done: false, value: event };
        }
        return new Promise<IteratorResult<SchedulerRunEvent>>((resolve) => {
          waiting = resolve;
        });
      },
      return: () => {
        stream.end();
        return Promise.resolve(done());
      },
      [Symbol.asyncIterator]: () => iterator,
    };
    return iterator;
  }

  $testReset(): void {
    this.close();
    this._pollMs = 2_000;
    this._maxQueued = MAX_QUEUED;
    this._maxStreams = MAX_STREAMS;
    this._sequence = 0;
    this._kept = [];
    this._seen = new Map();
  }

  /** What the client missed on this pod, or the state of every job. */
  private async _firstOf(
    lastEventId: string | undefined,
    job: string | undefined,
  ): Promise<SchedulerRunEvent[]> {
    const last = this._numberOf(lastEventId);
    const first = this._kept[0];
    const isReplayable =
      last !== undefined &&
      // A number above ours is of an earlier life of the process.
      last <= this._sequence &&
      (first === undefined || (this._numberOf(first.id) ?? 0) <= last + 1);
    if (isReplayable) {
      return this._kept.filter(
        (e) => (this._numberOf(e.id) ?? 0) > last && (job === undefined || e.run.job === job),
      );
    }
    const id = this._id(this._sequence);
    // Never remembered as sent: the other clients did not get it, their poll finds the change.
    const states = await scheduler.commands.jobs();
    return states.flatMap((s) =>
      s.last === undefined || (job !== undefined && s.job !== job)
        ? []
        : [{ id, type: 'state' as const, run: s.last }],
    );
  }

  /** The number of an event id of this pod; `undefined` for another pod's or none. */
  private _numberOf(id: string | undefined): number | undefined {
    const prefix = `${systemInfo.instance}:`;
    if (id?.startsWith(prefix) !== true) {
      return undefined;
    }
    const n = Number(id.slice(prefix.length));
    return Number.isInteger(n) ? n : undefined;
  }

  /** Where a run stands, as a text to compare. */
  private _stateOf(run: RunRecord): string {
    return `${run.status} ${JSON.stringify(run.progress ?? null)}`;
  }

  /** Remembers where a run stands; `false` when it stood there already. */
  private _remember(run: RunRecord): boolean {
    const state = this._stateOf(run);
    if (this._seen.get(run.runId) === state) {
      return false;
    }
    this._seen.delete(run.runId);
    this._seen.set(run.runId, state);
    if (this._seen.size > SEEN) {
      const [oldest] = this._seen.keys();
      if (oldest !== undefined) {
        this._seen.delete(oldest);
      }
    }
    return true;
  }

  private _id(n: number): string {
    return `${systemInfo.instance}:${String(n)}`;
  }

  /** Reads the newest run of every job from the store while a client listens. */
  private _startPolling(): void {
    if (this._stopPoll !== undefined) {
      return;
    }
    // A slow store never stacks reads: `every` skips the tick that comes while one runs. Reading
    // for clients never keeps the process alive, and a stop has nothing to wait for in it, so the
    // reads are not counted as pending work.
    this._stopPoll = backgroundWork.every(
      'leyyo.scheduler.http.SchedulerRunFeed.poll',
      this._pollMs,
      () => this._poll(),
    );
  }

  private _stopPolling(): void {
    this._stopPoll?.();
    this._stopPoll = undefined;
  }

  private async _poll(): Promise<void> {
    try {
      const reading = scheduler.commands.jobs();
      // A read that never answers would end the polling: no other one begins while it runs.
      if (await timeLimits.outlasts(reading, READ_TIMEOUT_MS)) {
        throw new ServiceUnavailableError('The runs were not read in time', {
          timeoutMs: READ_TIMEOUT_MS,
        });
      }
      for (const state of await reading) {
        const run = state.last;
        if (run !== undefined) {
          const isKnown = this._seen.has(run.runId);
          this._push(
            run.status !== 'running' ? 'finished' : isKnown ? 'progressed' : 'started',
            run,
          );
        }
      }
    } catch (e) {
      log.warn('the runs could not be read for the event stream', e);
    }
  }

  /** Sends an event when the run changed since it was last sent. */
  private _push(type: SchedulerRunEventType, run: RunRecord): void {
    if (!this._remember(run)) {
      return;
    }
    const event: SchedulerRunEvent = { id: this._id(++this._sequence), type, run };
    this._kept.push(event);
    if (this._kept.length > KEPT) {
      this._kept.shift();
    }
    for (const stream of [...this._streams]) {
      stream.push(event);
    }
  }
}

/** The event stream of the scheduler. */
export const schedulerRunFeed: SchedulerRunFeed = new SchedulerRunFeedImpl();
