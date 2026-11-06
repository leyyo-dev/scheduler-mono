import { asl, type AnyClass } from '@leyyo/core';
import { HttpList } from '@leyyo/common-http';
import { Controller } from '@leyyo/server';
import {
  scheduler,
  type JobState,
  type RunRecord,
  type SchedulerExtension,
} from '@leyyo/scheduler';
import {
  SchedulerApi,
  type JobPath,
  type JobRunsQuery,
  type PauseJobInput,
  type RunPath,
  type TriggeredJob,
  type TriggerJobInput,
} from './api.ts';

/**
 * Serves `SchedulerApi` with the scheduler of the process. The class is made when the setup
 * asks for it (`httpSchedulerApi()`), so importing the package opens no endpoint.
 */
const makeController = (): AnyClass => {
  @Controller()
  class SchedulerController extends SchedulerApi {
    override async jobs(): Promise<HttpList<JobState>> {
      const states = await Promise.all(scheduler.jobs.map((job) => scheduler.state(job)));
      return HttpList.of(states);
    }

    override job(input: JobPath): Promise<JobState> {
      return scheduler.state(input.job);
    }

    override async runs(input: JobRunsQuery): Promise<HttpList<RunRecord>> {
      const { items, pagination } = await scheduler.history(input.job, input);
      return HttpList.of(items, pagination);
    }

    override trigger(input: TriggerJobInput): Promise<TriggeredJob> {
      // The request's correlation id goes on with the run: the click and the job's last log line
      // share it.
      const correlationId = asl.correlationId;
      const run = scheduler.trigger(input.job, {
        ...(input.payload === undefined ? {} : { payload: input.payload }),
        ...(input.isDryRun === true ? { isDryRun: true } : {}),
        ...(correlationId === undefined ? {} : { correlationId }),
      });
      // The answer does not wait for the run; its end is in the history and the notifications.
      run.finished.catch(() => undefined);
      return Promise.resolve({ runId: run.runId });
    }

    override pause(input: PauseJobInput): Promise<void> {
      return scheduler.pause(input.job, {
        reason: input.reason,
        ...(input.until === undefined ? {} : { until: input.until }),
        ...(input.by === undefined ? {} : { by: input.by }),
      });
    }

    override resume(input: JobPath): Promise<void> {
      return scheduler.resume(input.job);
    }

    override clear(input: RunPath): Promise<RunRecord> {
      return scheduler.clear(input.runId);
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

  constructor() {
    controller ??= makeController();
    this.controller = controller;
  }

  open(): Promise<void> {
    return Promise.resolve();
  }
}

/**
 * The endpoints of the remote control (`SchedulerApi`), opened only when the setup asks for them:
 * `.scheduler({ extensions: [httpSchedulerApi()] })`. The HTTP server of `@leyyo/server` serves
 * them under the service's context path. Calling it more than once gives the same controller.
 */
export function httpSchedulerApi(): SchedulerExtension & { readonly controller: AnyClass } {
  return new HttpSchedulerApi();
}
