import {
  asl,
  AUTH_CLAIMS,
  defineCheck,
  DeveloperError,
  ForbiddenError,
  Fqn,
  type AnyClass,
  type HandlerContext,
} from '@leyyo/core';
import { HttpList } from '@leyyo/common-http';
import { Controller, HTTP_REQUEST, HTTP_RESPONSE } from '@leyyo/server';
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
import { EventStreamLimitError } from './event-stream-limit.error.ts';
import {
  EVENT_STREAM_RETRY_AFTER_SECONDS,
  schedulerRunFeed,
  type SchedulerRunEvent,
  type SchedulerRunFeedOptions,
} from './run-feed.ts';

/** One call of the remote control, as `authorize` sees it. */
export interface SchedulerHttpCall {
  /** The route's method of `SchedulerApi`: `jobs`, `events`, `trigger`, `stopAll`, ... */
  readonly action: string;
  /** The job named in the path, if any. */
  readonly job: string | undefined;
  /** The run named in the path, if any. */
  readonly runId: string | undefined;
}

/**
 * Decides whether the caller of the running HTTP call may use the remote control, after the
 * middleware of the application (`pipeline.use(...)`) wrote the caller into the context: `false`
 * answers 403 `ForbiddenError`; throwing `UnauthorizedError` answers 401.
 */
export type SchedulerHttpAuthorize = (
  call: SchedulerHttpCall,
  ctx: HandlerContext,
) => boolean | Promise<boolean>;

/** Options of `httpSchedulerApi`. */
export interface HttpSchedulerApiOptions extends SchedulerRunFeedOptions {
  /**
   * Required: runs before every route of the remote control, the reading ones too (the jobs, the
   * runs with their payloads and results, the event stream). The routes stop, start and trigger
   * jobs, so they are never open; a service that trusts every caller that reaches it (only behind
   * a gateway that already checks) says so explicitly: `authorize: () => true`. That is
   * dangerous: whoever reaches the pod can then stop every job of the service.
   */
  readonly authorize: SchedulerHttpAuthorize;
}

/** The `authorize` of the last `httpSchedulerApi(...)`; nothing passes without one. */
let authorized: SchedulerHttpAuthorize | undefined;

/** Runs `authorize` before every route of the controller; `false` is 403 `ForbiddenError`. */
const authorizeDef = defineCheck({
  fqn: 'leyyo.scheduler.http.SchedulerAuthorize',
  contexts: ['http'],
  failure: ForbiddenError,
  callback: (ctx: HandlerContext) => {
    if (authorized === undefined) {
      return false;
    }
    const params = ctx.find(HTTP_REQUEST)?.params ?? {};
    return authorized({ action: ctx.member, job: params['job'], runId: params['runId'] }, ctx);
  },
});
const SchedulerAuthorize = authorizeDef.factory(() => authorizeDef.decorate());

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
  // Its FQN is in Leyyo's scope, so @leyyo/server serves it under /leyyo/; every route asks
  // `authorize` first.
  @Fqn('leyyo.scheduler.http.SchedulerController')
  @Controller({ hasOwnSecurity: true })
  @SchedulerAuthorize()
  class SchedulerController extends SchedulerApi {
    override async jobs(): Promise<HttpList<JobState>> {
      return HttpList.of([...(await scheduler.commands.jobs())]);
    }

    override events(
      input: SchedulerEventsQuery,
      ctx?: HandlerContext,
    ): AsyncIterable<SchedulerRunEvent> {
      try {
        return schedulerRunFeed.events(input.lastEventId, input.job);
      } catch (e) {
        // Over `maxEventStreams`: 503, and when to connect again.
        if (e instanceof EventStreamLimitError) {
          ctx
            ?.find(HTTP_RESPONSE)
            ?.setHeader('Retry-After', String(EVENT_STREAM_RETRY_AFTER_SECONDS));
        }
        throw e;
      }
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

    override startAll(input: AllJobsInput): Promise<void> {
      return scheduler.commands.startAll({
        ...given('reason', input.reason),
        ...byCaller(),
      });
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

  constructor(options: HttpSchedulerApiOptions) {
    // A caller in plain JavaScript (or with a cast) may leave it out; the routes are never open.
    const { authorize, ...feed } = (options as Partial<HttpSchedulerApiOptions> | undefined) ?? {};
    if (typeof authorize !== 'function') {
      throw new DeveloperError(
        'leyyo.scheduler.http.no-authorize',
        'httpSchedulerApi(...) needs options.authorize',
        {
          hint: 'The routes of /leyyo/scheduler stop, start and trigger the jobs of the service; whoever reaches the service could use them, so they are never served open.',
          fix: "httpSchedulerApi({ authorize: (call, ctx) => ctx.find(AUTH_SCHEME) === 'jwt' }), with the caller written by the application's middleware (pipeline.use(registry.get(Authenticate))); only a service that trusts every caller writes authorize: () => true.",
        },
      );
    }
    authorized = authorize;
    controller ??= makeController();
    this.controller = controller;
    schedulerRunFeed.configure(feed);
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
 * `.scheduler({ extensions: [httpSchedulerApi({ authorize })] })`. The HTTP server of
 * `@leyyo/server` serves them under the service's context path, at `/leyyo/scheduler/...`, with
 * the event stream of the runs at `/leyyo/scheduler/events`. `options.authorize` runs before every
 * route (`false` is 403 `ForbiddenError`). Calling it more than once gives the same controller;
 * the `authorize` of the last call decides.
 * @throws {DeveloperError} `leyyo.scheduler.http.no-authorize` without `options.authorize`.
 */
export function httpSchedulerApi(
  options: HttpSchedulerApiOptions,
): SchedulerExtension & { readonly controller: AnyClass } {
  return new HttpSchedulerApi(options);
}
