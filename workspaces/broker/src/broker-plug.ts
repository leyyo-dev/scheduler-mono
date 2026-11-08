import { asl, logger, systemInfo } from '@leyyo/core';
import { BrokerBase, brokers, type BrokerMessage, type Subscription } from '@leyyo/broker';
import {
  JobNotFoundError,
  plugs,
  RunNotFoundError,
  scheduler,
  type PlugRef,
  type RunRecord,
  type SchedulerExtension,
  type SchedulerNotifier,
} from '@leyyo/scheduler';

/** The topics of the scheduler on a broker (`nam.9`): events past tense, commands imperative. */
export const SCHEDULER_TOPICS = {
  runStarted: 'scheduler.run-started',
  runFinished: 'scheduler.run-finished',
  triggerJob: 'scheduler.trigger-job',
  pauseJob: 'scheduler.pause-job',
  resumeJob: 'scheduler.resume-job',
  clearRun: 'scheduler.clear-run',
} as const;

/** The data of `scheduler.run-started` and `scheduler.run-finished`: the record and its service. */
export interface RunEvent extends RunRecord {
  /** The service that ran it, when the process knows its name. */
  readonly service?: string;
}

/** `scheduler.trigger-job`: runs a job once, on one pod of each service that has it. */
export interface TriggerJobCommand {
  readonly job: string;
  readonly payload?: unknown;
  readonly isDryRun?: boolean;
}

/** `scheduler.pause-job`: pauses a job on every pod. */
export interface PauseJobCommand {
  readonly job: string;
  readonly reason: string;
  /** An ISO time; until resumed when left out. */
  readonly until?: string;
  readonly by?: string;
}

/** `scheduler.resume-job`: ends a pause on every pod. */
export interface ResumeJobCommand {
  readonly job: string;
}

/** `scheduler.clear-run`: a stuck run becomes `abandoned`. */
export interface ClearRunCommand {
  readonly runId: string;
}

/** Options of `brokerSchedulerNotifier`. */
export interface BrokerNotifierOptions {
  /**
   * The consumers of the events keep the history and remove old runs themselves; the store then
   * keeps its runs. `false` by default.
   */
  readonly keepsHistory?: boolean;
}

const log = logger.named('leyyo.scheduler.broker');

const brokerKind = {
  kind: 'broker',
  find: (name: string) => brokers.find(name),
  is: (value: unknown): value is BrokerBase => value instanceof BrokerBase,
};

const nameOf = (ref: PlugRef<BrokerBase>): string =>
  typeof ref === 'string' ? ref : ref instanceof BrokerBase ? ref.name : '?';

const isText = (value: unknown): value is string => typeof value === 'string' && value !== '';

/** Publishes the start and the end of every run, keyed by the job, so a job's events keep their order. */
class BrokerNotifier implements SchedulerNotifier {
  readonly name: string;
  readonly keepsHistory: boolean;
  private readonly _ref: PlugRef<BrokerBase>;
  private _broker: BrokerBase | undefined;

  constructor(ref: PlugRef<BrokerBase>, options: BrokerNotifierOptions) {
    this._ref = ref;
    this.name = `broker:${nameOf(ref)}`;
    this.keepsHistory = options.keepsHistory ?? false;
  }

  open(): Promise<void> {
    return Promise.resolve().then(() => {
      this._broker = plugs.resolve(this._ref, brokerKind);
    });
  }

  async started(record: RunRecord): Promise<void> {
    await this._publish(SCHEDULER_TOPICS.runStarted, record);
  }

  async finished(record: RunRecord): Promise<void> {
    await this._publish(SCHEDULER_TOPICS.runFinished, record);
  }

  private async _publish(topic: string, record: RunRecord): Promise<void> {
    const service = systemInfo.serviceName;
    const data: RunEvent = service === undefined ? record : { ...record, service };
    await (this._broker ?? plugs.resolve(this._ref, brokerKind)).publish(topic, {
      key: record.job,
      data,
    });
  }
}

/**
 * Takes the commands of the scheduler from a broker. A trigger and a clear go to one pod of the
 * service (its group); a pause and a resume go to every pod (a broadcast), so they hold also with
 * a store in memory. A command of a job this service does not have is skipped.
 */
class BrokerCommands implements SchedulerExtension {
  readonly name: string;
  private readonly _ref: PlugRef<BrokerBase>;
  private readonly _subscriptions: Subscription[] = [];

  constructor(ref: PlugRef<BrokerBase>) {
    this._ref = ref;
    this.name = `broker-commands:${nameOf(ref)}`;
  }

  async open(): Promise<void> {
    const broker = plugs.resolve(this._ref, brokerKind);
    this._subscriptions.push(
      await broker.subscribe({
        topics: [SCHEDULER_TOPICS.triggerJob, SCHEDULER_TOPICS.clearRun],
        purpose: 'scheduler-commands',
        handler: (message) => this._handle(message),
      }),
      await broker.subscribe({
        topics: [SCHEDULER_TOPICS.pauseJob, SCHEDULER_TOPICS.resumeJob],
        purpose: 'scheduler-controls',
        isBroadcast: true,
        handler: (message) => this._handle(message),
      }),
    );
  }

  async close(): Promise<void> {
    const subscriptions = this._subscriptions.splice(0);
    await Promise.allSettled(subscriptions.map((s) => s.stop()));
  }

  private async _handle(message: BrokerMessage): Promise<void> {
    const data = (message.data ?? {}) as Record<string, unknown>;
    try {
      switch (message.topic) {
        case SCHEDULER_TOPICS.triggerJob: {
          const command = data as Partial<TriggerJobCommand>;
          if (!isText(command.job)) {
            this._drop(message);
            return;
          }
          scheduler.trigger(command.job, {
            ...(command.payload === undefined ? {} : { payload: command.payload }),
            ...(command.isDryRun === true ? { isDryRun: true } : {}),
            ...(asl.correlationId === undefined ? {} : { correlationId: asl.correlationId }),
          });
          return;
        }
        case SCHEDULER_TOPICS.pauseJob: {
          const command = data as Partial<PauseJobCommand>;
          if (!isText(command.job) || !isText(command.reason)) {
            this._drop(message);
            return;
          }
          const until = isText(command.until) ? new Date(command.until) : undefined;
          if (until !== undefined && Number.isNaN(until.getTime())) {
            this._drop(message);
            return;
          }
          await scheduler.pause(command.job, {
            reason: command.reason,
            ...(until === undefined ? {} : { until }),
            ...(isText(command.by) ? { by: command.by } : {}),
          });
          return;
        }
        case SCHEDULER_TOPICS.resumeJob: {
          const command = data as Partial<ResumeJobCommand>;
          if (!isText(command.job)) {
            this._drop(message);
            return;
          }
          await scheduler.resume(command.job);
          return;
        }
        case SCHEDULER_TOPICS.clearRun: {
          const command = data as Partial<ClearRunCommand>;
          if (!isText(command.runId)) {
            this._drop(message);
            return;
          }
          await scheduler.clear(command.runId);
          return;
        }
        default:
          return;
      }
    } catch (e) {
      // Commands go to every service; a job or a run of another service is not this one's.
      if (e instanceof JobNotFoundError || e instanceof RunNotFoundError) {
        log.debug('command for another service skipped', { topic: message.topic });
        return;
      }
      throw e;
    }
  }

  private _drop(message: BrokerMessage): void {
    log.warn('malformed scheduler command dropped', { topic: message.topic });
  }
}

/**
 * Publishes `scheduler.run-started` and `scheduler.run-finished` on a broker, given by name, token
 * or object (`prv.6.3`): `notifiers: [brokerSchedulerNotifier('events')]`.
 */
export function brokerSchedulerNotifier(
  ref: PlugRef<BrokerBase>,
  options: BrokerNotifierOptions = {},
): SchedulerNotifier {
  return new BrokerNotifier(ref, options);
}

/**
 * Takes `scheduler.trigger-job`, `pause-job`, `resume-job` and `clear-run` from a broker:
 * `extensions: [brokerSchedulerCommands('events')]`.
 */
export function brokerSchedulerCommands(ref: PlugRef<BrokerBase>): SchedulerExtension {
  return new BrokerCommands(ref);
}
