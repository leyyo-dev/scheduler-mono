import { systemInfo } from '@leyyo/core';
import { BrokerBase, brokers, type BrokerMessage, type Subscription } from '@leyyo/broker';
import {
  plugs,
  scheduler,
  SCHEDULER_COMMAND_CHANNELS,
  type PlugRef,
  type RunRecord,
  type SchedulerExtension,
  type SchedulerHook,
} from '@leyyo/scheduler';

export type {
  ClearRunCommand,
  PauseJobCommand,
  ResumeJobCommand,
  TriggerJobCommand,
} from '@leyyo/scheduler';

/**
 * The topics of the scheduler on a broker (`nam.9`): events past tense, commands imperative. The
 * command topics are the command channels of `@leyyo/scheduler` (`SCHEDULER_COMMAND_CHANNELS`).
 */
export const SCHEDULER_TOPICS = {
  runStarted: 'scheduler.run-started',
  runFinished: 'scheduler.run-finished',
  ...SCHEDULER_COMMAND_CHANNELS,
} as const;

/** The data of `scheduler.run-started` and `scheduler.run-finished`: the record and its service. */
export interface RunEvent extends RunRecord {
  /** The service that ran it, when the process knows its name. */
  readonly service?: string;
}

/** Options of `brokerSchedulerNotifier`. */
export interface BrokerNotifierOptions {
  /**
   * The consumers of the events keep the history and remove old runs themselves; the store then
   * keeps its runs. `false` by default.
   */
  readonly keepsHistory?: boolean;
}

const brokerKind = {
  kind: 'broker',
  find: (name: string) => brokers.find(name),
  is: (value: unknown): value is BrokerBase => value instanceof BrokerBase,
};

const nameOf = (ref: PlugRef<BrokerBase>): string =>
  typeof ref === 'string' ? ref : ref instanceof BrokerBase ? ref.name : '?';

/** The broker notifier: a hook with a name for the logs and `keepsHistory`. */
export interface BrokerSchedulerNotifier extends SchedulerHook {
  /** For logs: `broker:events`. */
  readonly name: string;
  readonly keepsHistory: boolean;
  /** Resolves the broker; called at start when given in `.scheduler({ notifiers })`. */
  open(): Promise<void>;
}

/** Publishes the start and the end of every run, keyed by the job, so a job's events keep their order. */
class BrokerNotifier implements BrokerSchedulerNotifier {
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
    this._broker ??= plugs.resolve(this._ref, brokerKind);
    await this._broker.publish(topic, { key: record.job, data });
  }
}

/** The commands every pod must hear: the controls (also with a store in memory) and the cancel. */
const BROADCAST_TOPICS = [
  SCHEDULER_TOPICS.pauseJob,
  SCHEDULER_TOPICS.resumeJob,
  SCHEDULER_TOPICS.enableJob,
  SCHEDULER_TOPICS.disableJob,
  SCHEDULER_TOPICS.scheduleChange,
  SCHEDULER_TOPICS.unscheduleChange,
  SCHEDULER_TOPICS.cancelRun,
  SCHEDULER_TOPICS.stopAll,
  SCHEDULER_TOPICS.startAll,
];

/**
 * Takes the commands of the scheduler from a broker and runs them through `SchedulerCommands`
 * (`scheduler.runCommand`). A trigger and a clear go to one pod of the service (its group); the
 * controls and a cancel go to every pod (a broadcast): the controls hold also with a store in
 * memory, and only the pod of the run can cancel it. A command of a job or a run this pod does
 * not have, and a malformed one, is skipped.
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
        topics: BROADCAST_TOPICS,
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

  private _handle(message: BrokerMessage): Promise<void> {
    return scheduler.runCommand(message.topic, message.data);
  }
}

/**
 * Publishes `scheduler.run-started` and `scheduler.run-finished` on a broker, given by name, token
 * or object (`prv.6.3`), as a hook of the scheduler:
 * `scheduler.hook(brokerSchedulerNotifier('events'), { keepsHistory })`. Given in the deprecated
 * `.scheduler({ notifiers })`, its own `keepsHistory` counts.
 */
export function brokerSchedulerNotifier(
  ref: PlugRef<BrokerBase>,
  options: BrokerNotifierOptions = {},
): BrokerSchedulerNotifier {
  return new BrokerNotifier(ref, options);
}

/**
 * Takes the command topics of the scheduler (`SCHEDULER_COMMAND_CHANNELS`: `scheduler.trigger-job`,
 * `pause-job`, `cancel-run`, ...) from a broker: `extensions: [brokerSchedulerCommands('events')]`.
 */
export function brokerSchedulerCommands(ref: PlugRef<BrokerBase>): SchedulerExtension {
  return new BrokerCommands(ref);
}
