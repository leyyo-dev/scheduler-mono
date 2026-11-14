import { asl, AUTH_CLAIMS, Fqn, type AnyClass } from '@leyyo/core';
import { HttpList } from '@leyyo/common-http';
import { Controller } from '@leyyo/server';
import {
  scheduler,
  type JobState,
  type RunRecord,
  type ScheduledAction,
  type SchedulerExtension,
} from '@leyyo/scheduler';
import {
  SchedulerApi,
  type AllJobsInput,
  type CancelRunInput,
  type ChangePath,
  type JobPath,
  type JobRunsQuery,
  type PauseJobInput,
  type ResumeJobInput,
  type RunPath,
  type ScheduleChangeInput,
  type SchedulerEventsQuery,
  type SwitchJobInput,
  type TriggeredJob,
  type TriggerJobInput,
} from './api.ts';
import {
  schedulerRunFeed,
  type SchedulerRunEvent,
  type SchedulerRunFeedOptions,
} from './run-feed.ts';

/** `{ key: value }` when the value is given, else nothing: for the optional fields of a command. */
const given = <K extends string, V>(key: K, value: V | undefined): Partial<Record<K, V>> =>
  (value === undefined ? {} : { [key]: value }) as Partial<Record<K, V>>;

/**
 * `{ by }` of the authenticated caller (the `sub` of its claims), else nothing: who did a command
 * is never taken from the request body, which anyone can write.
 */
const byCaller = (): { by?: string } => {
  const sub = asl.find(AUTH_CLAIMS)?.['sub'];
  return typeof sub === 'string' && sub !== '' ? { by: sub } : {};
};

/**
 * Serves `SchedulerApi` with the commands of the scheduler (`scheduler.commands`), the same path
 * as the transports and the broker plug. The class is made when the setup asks for it
 * (`httpSchedulerApi()`), so importing the package opens no endpoint.
 */
const makeController = (): AnyClass => {
  // Its FQN is in Leyyo's scope, so @leyyo/server serves it under /leyyo/.
  @Fqn('leyyo.scheduler.http.SchedulerController')
  @Controller()
  class SchedulerController extends SchedulerApi {
    override async jobs(): Promise<HttpList<JobState>> {
      return HttpList.of([...(await scheduler.commands.jobs())]);
    }

    override events(input: SchedulerEventsQuery): AsyncIterable<SchedulerRunEvent> {
      return schedulerRunFeed.events(input.lastEventId, input.job);
    }

    override job(input: JobPath): Promise<JobState> {
      return scheduler.commands.state(input.job);
    }

    override async runs(input: JobRunsQuery): Promise<HttpList<RunRecord>> {
      const { items, pagination } = await scheduler.history(input.job, input);
      return HttpList.of(items, pagination);
    }

    override trigger(input: TriggerJobInput): Promise<TriggeredJob> {
      // The request's correlation id goes on with the run (the commands take it from the call).
      return scheduler.commands.trigger(input.job, {
        ...given('payload', input.payload),
        ...(input.isDryRun === true ? { isDryRun: true } : {}),
        ...byCaller(),
      });
    }

    override pause(input: PauseJobInput): Promise<void> {
      return scheduler.commands.pause(input.job, {
        reason: input.reason,
        ...given('from', input.from?.toISOString()),
        ...given('until', input.until?.toISOString()),
        ...byCaller(),
      });
    }

    override resume(input: ResumeJobInput): Promise<void> {
      return scheduler.commands.resume(input.job, byCaller());
    }

    override enable(input: SwitchJobInput): Promise<void> {
      return scheduler.commands.enable(input.job, {
        ...given('reason', input.reason),
        ...byCaller(),
      });
    }

    override disable(input: SwitchJobInput): Promise<void> {
      return scheduler.commands.disable(input.job, {
        ...given('reason', input.reason),
        ...byCaller(),
      });
    }

    override schedule(input: ScheduleChangeInput): Promise<void> {
      return scheduler.commands.schedule(input.job, {
        id: input.id,
        // Checked by the commands: anything else is a 400.
        action: input.action as ScheduledAction,
        at: input.at,
        ...given('reason', input.reason),
        ...byCaller(),
      });
    }

    override unschedule(input: ChangePath): Promise<void> {
      return scheduler.commands.unschedule(input.job, input.changeId);
    }

    override cancel(input: CancelRunInput): Promise<void> {
      return scheduler.commands.cancel(input.runId, {
        ...given('reason', input.reason),
        ...byCaller(),
      });
    }

    override stopAll(input: AllJobsInput): Promise<void> {
      return scheduler.commands.stopAll({
        ...given('reason', input.reason),
        ...byCaller(),
      });
    }

    override startAll(): Promise<void> {
      return scheduler.commands.startAll(byCaller());
    }

    override clear(input: RunPath): Promise<RunRecord> {
      return scheduler.commands.clear(input.runId);
    }
  }
  return SchedulerController;
};

let controller: AnyClass | undefined;

/** The endpoints as an extension: the controller exists from the call on. */
class HttpSchedulerApi implements SchedulerExtension {
  readonly name = 'http-api';
  /** The controller class, for `httpServer.mount({ controllers })` in tests. */
  readonly controller: AnyClass;

  constructor(options: SchedulerRunFeedOptions) {
    controller ??= makeController();
    this.controller = controller;
    schedulerRunFeed.configure(options);
  }

  open(): Promise<void> {
    return Promise.resolve();
  }

  /** Ends the event streams and stops their reading of the store when the scheduler drains. */
  close(): Promise<void> {
    schedulerRunFeed.close();
    return Promise.resolve();
  }
}

/**
 * The endpoints of the remote control (`SchedulerApi`), opened only when the setup asks for them:
 * `.scheduler({ extensions: [httpSchedulerApi()] })`. The HTTP server of `@leyyo/server` serves
 * them under the service's context path, at `/leyyo/scheduler/...`, with the event stream of the
 * runs at `/leyyo/scheduler/events`. Calling it more than once gives the same controller.
 */
export function httpSchedulerApi(
  options: SchedulerRunFeedOptions = {},
): SchedulerExtension & { readonly controller: AnyClass } {
  return new HttpSchedulerApi(options);
}
