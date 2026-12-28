import { Field, Fqn, Input, Output } from '@leyyo/core';
import type { HttpList } from '@leyyo/common-http';
import {
  Body,
  contract,
  Delete,
  EventStream,
  Get,
  Header,
  HttpApi,
  PageQuery,
  Path,
  Post,
  Query,
  Status,
} from '@leyyo/common-http';
import type { JobState, RunRecord } from '@leyyo/scheduler';
import { FQN } from './leyyo/namespace.ts';
import type { SchedulerRunEvent } from './run-feed.ts';

/** A job named in the path by its identity (its class's FQN). */
export class JobPath {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
}

/** A run named in the path by its id. */
export class RunPath {
  @Path()
  @Field('leyyo.core.PlainText')
  runId!: string;
}

/** The runs of a job, a page at a time. */
export class JobRunsQuery extends PageQuery {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
}

/** Runs a job now. */
export class TriggerJobInput {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
  @Body()
  @Field('unknown')
  payload?: unknown;
  /** Only for a job with `canDryRun`. */
  @Body()
  @Field('boolean | undefined')
  isDryRun?: boolean;
}

/** Pauses a job, from a time (at once without it) until a time or until resumed. */
export class PauseJobInput {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
  @Body()
  @Field('leyyo.core.PlainText')
  reason!: string;
  @Body()
  @Field('date | undefined')
  from?: Date;
  @Body()
  @Field('date | undefined')
  until?: Date;
}

/** Ends the pause of a job. */
export class ResumeJobInput {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
}

/** Enables or disables a job from outside. */
export class SwitchJobInput {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
  @Body()
  @Field('leyyo.core.PlainText | undefined')
  reason?: string;
}

/** Plans an activation or a deactivation of a job for a time (`ScheduledChange`). */
export class ScheduleChangeInput {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
  @Body()
  @Field('leyyo.core.PlainText')
  id!: string;
  /** `activate` or `deactivate`. */
  @Body()
  @Field('leyyo.core.PlainText')
  action!: string;
  /**
   * ISO 8601.
   * @see ISO 8601
   */
  @Body()
  @Field('leyyo.core.PlainText')
  at!: string;
  @Body()
  @Field('leyyo.core.PlainText | undefined')
  reason?: string;
}

/** A timed change of a job, by its id. */
export class ChangePath {
  @Path()
  @Field('leyyo.core.PlainText')
  job!: string;
  @Path()
  @Field('leyyo.core.PlainText')
  changeId!: string;
}

/** Cancels a run. */
export class CancelRunInput {
  @Path()
  @Field('leyyo.core.PlainText')
  runId!: string;
  @Body()
  @Field('leyyo.core.PlainText | undefined')
  reason?: string;
}

/** Stops or starts every job of the service. */
export class AllJobsInput {
  @Body()
  @Field('leyyo.core.PlainText | undefined')
  reason?: string;
}

/** The events of the runs, of every job or of one. */
export class SchedulerEventsQuery {
  @Query()
  @Field('leyyo.core.PlainText | undefined')
  job?: string;
  /** The id of the last event the client got, when it connects again. */
  @Header('Last-Event-ID')
  @Field('leyyo.core.PlainText | undefined')
  lastEventId?: string;
}

/** The answer to a trigger: the id of the run that started. */
export interface TriggeredJob {
  readonly runId: string;
}

/**
 * The remote control of the scheduler of a service, under its context path and Leyyo's reserved
 * prefix: `/{service}/leyyo/scheduler/...`. Who did a command (`triggeredBy`, `cancelledBy`, the
 * `by` of a pause or a switch) is the authenticated caller (the `sub` of its claims), never a
 * field of the body; without a security layer it stays empty. A service serves it with `httpSchedulerApi()`; another
 * service (a panel, a central scheduler server) calls it with `@Remote`, extending this contract.
 * Every command goes through `SchedulerCommands` of `@leyyo/scheduler`.
 */
// claude-ignore sty.3 -- remote contract of the scheduler panel; clients extend it whole with @Remote
@Fqn(FQN)
@HttpApi('/leyyo/scheduler')
export class SchedulerApi {
  /** Every job of the service with its state; not paged. */
  @Get('/jobs')
  jobs(): Promise<HttpList<JobState>> {
    return contract(undefined);
  }

  /**
   * The runs as they start, report progress and finish, as server-sent events (a live panel):
   * first the newest run of every job (`state`), or what the client missed when it connects
   * again on the same pod; then the changes of the newest runs, read from the store (every pod's)
   * every `eventPollMs`. Over `maxEventStreams` open streams of the pod it answers 503
   * `EventStreamLimitError` with `Retry-After`.
   */
  @Get('/events')
  @EventStream({ id: 'id' })
  @Input(SchedulerEventsQuery)
  // The type of an item: leyyo extract records no AsyncIterable return type.
  @Output(FQN.of('SchedulerRunEvent'))
  events(input: SchedulerEventsQuery): AsyncIterable<SchedulerRunEvent> {
    return contract(input);
  }

  /** A job's declaration, pause and newest run. */
  @Get('/jobs/:job')
  @Input(JobPath)
  job(input: JobPath): Promise<JobState> {
    return contract(input);
  }

  /** The runs of a job, newest first (`limit`, `offset`). */
  @Get('/jobs/:job/runs')
  @Input(JobRunsQuery)
  runs(input: JobRunsQuery): Promise<HttpList<RunRecord>> {
    return contract(input);
  }

  /** Runs a job now; answers at once with the run's id (202). */
  @Post('/jobs/:job/trigger')
  @Input(TriggerJobInput)
  @Status(202)
  trigger(input: TriggerJobInput): Promise<TriggeredJob> {
    return contract(input);
  }

  /** Pauses a job: its scheduled and start runs are skipped. */
  @Post('/jobs/:job/pause')
  @Input(PauseJobInput)
  @Output('undefined')
  pause(input: PauseJobInput): Promise<void> {
    return contract(input);
  }

  /** Ends the pause of a job. */
  @Post('/jobs/:job/resume')
  @Input(ResumeJobInput)
  @Output('undefined')
  resume(input: ResumeJobInput): Promise<void> {
    return contract(input);
  }

  /** Ends the remote `disable` of a job; a job the code disables stays disabled. */
  @Post('/jobs/:job/enable')
  @Input(SwitchJobInput)
  @Output('undefined')
  enable(input: SwitchJobInput): Promise<void> {
    return contract(input);
  }

  /** Disables a job from outside: its scheduled and start runs are skipped. */
  @Post('/jobs/:job/disable')
  @Input(SwitchJobInput)
  @Output('undefined')
  disable(input: SwitchJobInput): Promise<void> {
    return contract(input);
  }

  /** Plans an activation or a deactivation for a time; done before the first run after it. */
  @Post('/jobs/:job/changes')
  @Input(ScheduleChangeInput)
  @Output('undefined')
  schedule(input: ScheduleChangeInput): Promise<void> {
    return contract(input);
  }

  /** Removes a timed change that is not done yet. */
  @Delete('/jobs/:job/changes/:changeId')
  @Input(ChangePath)
  @Output('undefined')
  unschedule(input: ChangePath): Promise<void> {
    return contract(input);
  }

  /** Aborts a run's signal; it ends `cancelled`. 409 when it is not running on this pod. */
  @Post('/runs/:runId/cancel')
  @Input(CancelRunInput)
  @Output('undefined')
  cancel(input: CancelRunInput): Promise<void> {
    return contract(input);
  }

  /** Stops every job of the service until `start-all`. */
  @Post('/stop-all')
  @Input(AllJobsInput)
  @Output('undefined')
  stopAll(input: AllJobsInput): Promise<void> {
    return contract(input);
  }

  /** Ends `stop-all`. */
  @Post('/start-all')
  @Input(AllJobsInput)
  @Output('undefined')
  startAll(input: AllJobsInput): Promise<void> {
    return contract(input);
  }

  /** A stuck run (no heartbeat) becomes `abandoned`. */
  @Post('/runs/:runId/clear')
  @Input(RunPath)
  @Status(200)
  clear(input: RunPath): Promise<RunRecord> {
    return contract(input);
  }
}
