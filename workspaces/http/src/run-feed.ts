import { logger, systemInfo } from '@leyyo/core';
import { scheduler, type RunRecord } from '@leyyo/scheduler';
import type { SchedulerRunEventType } from './scheduler-run-event-type.ts';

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
}

/** The events of the scheduler's runs as clients listen to them. */
export interface SchedulerRunFeed {
  /** Sets the options. */
  configure(options: SchedulerRunFeedOptions): void;
  /**
   * The events from now on, after what the client missed (its `Last-Event-ID`) or the state of
   * every job; only of one job when it is given. Ends when the loop breaks off.
   */
  events(lastEventId?: string, job?: string): AsyncGenerator<SchedulerRunEvent>;
  /** Forgets the events and the options. Only for tests. */
  $testReset(): void;
}

/** The events kept for clients that connect again; older ones get the state instead. */
const KEPT = 200;
/** The runs whose last state is remembered, so the store's runs are not sent twice. */
const SEEN = 1_000;

const log = logger.named('leyyo.scheduler.http.SchedulerRunFeed');

class SchedulerRunFeedImpl implements SchedulerRunFeed {
  private _pollMs = 2_000;
  private _sequence = 0;
  private _kept: SchedulerRunEvent[] = [];
  private _seen = new Map<string, string>();
  private readonly _listeners = new Set<(event: SchedulerRunEvent) => void>();
  private _timer: ReturnType<typeof setInterval> | undefined;

  configure(options: SchedulerRunFeedOptions): void {
    this._pollMs = options.eventPollMs ?? 2_000;
  }

  async *events(lastEventId?: string, job?: string): AsyncGenerator<SchedulerRunEvent> {
    const queue: SchedulerRunEvent[] = [];
    let wake: (() => void) | undefined;
    const listener = (event: SchedulerRunEvent): void => {
      if (job === undefined || event.run.job === job) {
        queue.push(event);
        wake?.();
      }
    };
    this._listeners.add(listener);
    this._startPolling();
    try {
      for (const event of await this._firstOf(lastEventId, job)) {
        yield event;
      }
      for (;;) {
        const event = queue.shift();
        if (event !== undefined) {
          yield event;
          continue;
        }
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
        wake = undefined;
      }
    } finally {
      this._listeners.delete(listener);
      if (this._listeners.size === 0) {
        clearInterval(this._timer);
        this._timer = undefined;
      }
    }
  }

  $testReset(): void {
    this._pollMs = 2_000;
    this._sequence = 0;
    this._kept = [];
    this._seen = new Map();
    clearInterval(this._timer);
    this._timer = undefined;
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
    const states = await scheduler.commands.jobs();
    // What the client gets as the state is not sent again as a change.
    for (const state of states) {
      if (state.last !== undefined) {
        this._remember(state.last);
      }
    }
    return states.flatMap((s) =>
      s.last === undefined || (job !== undefined && s.job !== job)
        ? []
        : [{ id, type: 'state' as const, run: s.last }],
    );
  }

  /** The number of an event id of this pod; `undefined` for another pod's or none. */
  private _numberOf(id: string | undefined): number | undefined {
    const prefix = `${systemInfo.hostname}:`;
    if (id?.startsWith(prefix) !== true) {
      return undefined;
    }
    const n = Number(id.slice(prefix.length));
    return Number.isInteger(n) ? n : undefined;
  }

  /** Remembers where a run stands; `false` when it stood there already. */
  private _remember(run: RunRecord): boolean {
    const state = `${run.status} ${JSON.stringify(run.progress ?? null)}`;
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
    return `${systemInfo.hostname}:${String(n)}`;
  }

  /** Reads the newest run of every job from the store while a client listens. */
  private _startPolling(): void {
    if (this._timer !== undefined) {
      return;
    }
    this._timer = setInterval(() => {
      void this._poll();
    }, this._pollMs);
  }

  private async _poll(): Promise<void> {
    try {
      for (const state of await scheduler.commands.jobs()) {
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
    for (const listener of this._listeners) {
      listener(event);
    }
  }
}

/** The event stream of the scheduler. */
export const schedulerRunFeed: SchedulerRunFeed = new SchedulerRunFeedImpl();
