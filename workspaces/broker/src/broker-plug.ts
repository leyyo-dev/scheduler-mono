import { logger } from '@leyyo/core';
import { BrokerBase, brokers, type BrokerMessage, type Subscription } from '@leyyo/broker';
import {
  plugs,
  scheduler,
  SCHEDULER_COMMAND_CHANNELS,
  type PlugRef,
  type SchedulerExtension,
} from '@leyyo/scheduler';

export type {
  ClearRunCommand,
  PauseJobCommand,
  ResumeJobCommand,
  TriggerJobCommand,
} from '@leyyo/scheduler';

/**
 * The command topics of the scheduler on a broker (`nam.9`): the command channels of
 * `@leyyo/scheduler` (`SCHEDULER_COMMAND_CHANNELS`). Events go through a transport of
 * `@leyyo/broker` attached with `scheduler.hook(transport)`.
 */
export const SCHEDULER_TOPICS = {
  ...SCHEDULER_COMMAND_CHANNELS,
} as const;

const brokerKind = {
  kind: 'broker',
  find: (name: string) => brokers.find(name),
  is: (value: unknown): value is BrokerBase => value instanceof BrokerBase,
};

const nameOf = (ref: PlugRef<BrokerBase>): string =>
  typeof ref === 'string' ? ref : ref instanceof BrokerBase ? ref.name : '?';

const log = logger.named('leyyo.scheduler.broker.BrokerCommands');

/**
 * The commands that must name their service (`service`): without it every service that consumes
 * the topic would stop, start or run its jobs (a `stop-all` with `{}` stops the jobs of every
 * service until a `start-all`).
 */
const TARGETED_TOPICS: ReadonlySet<string> = new Set([
  SCHEDULER_TOPICS.stopAll,
  SCHEDULER_TOPICS.startAll,
  SCHEDULER_TOPICS.triggerJob,
]);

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
 * not have, and a malformed one, is skipped. `stop-all`, `start-all` and `trigger-job` must name
 * their service (`service`); without it they are dropped with a warning. Whoever can publish on
 * the topics is trusted: the broker carries no caller, and a trigger's payload reaches the job as
 * it is (a job declares no type for it; `run` reads it as its `P` and must check it).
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
    if (TARGETED_TOPICS.has(message.topic)) {
      const data = message.data as { readonly service?: unknown } | null | undefined;
      const service = typeof data === 'object' && data !== null ? data.service : undefined;
      if (typeof service !== 'string' || service === '') {
        // Dropped, never redelivered: it would be refused the same way every time.
        log.warn('scheduler command without its service dropped', {
          topic: message.topic,
          fix: "Name the service that runs it: { service: 'billing-service', ... }.",
        });
        return Promise.resolve();
      }
    }
    return scheduler.runCommand(message.topic, message.data);
  }
}

/**
 * Takes the command topics of the scheduler (`SCHEDULER_COMMAND_CHANNELS`: `scheduler.trigger-job`,
 * `pause-job`, `cancel-run`, ...) from a broker: `extensions: [brokerSchedulerCommands('events')]`.
 * It subscribes when the scheduler opens, so a function in place of the broker is called then,
 * once.
 */
export function brokerSchedulerCommands(ref: PlugRef<BrokerBase>): SchedulerExtension {
  return new BrokerCommands(ref);
}
