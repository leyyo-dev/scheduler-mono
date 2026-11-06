import { Field, Input } from '@leyyo/core';
import type { HttpList } from '@leyyo/common-http';
import { Body, contract, Get, HttpApi, PageQuery, Path, Post, Status } from '@leyyo/common-http';
import type { JobState, RunRecord } from '@leyyo/scheduler';

/** A job named in the path by its identity (its class's FQN). */
export class JobPath {
  @Path() @Field('text') job!: string;
}

/** A run named in the path by its id. */
export class RunPath {
  @Path() @Field('text') runId!: string;
}

/** The runs of a job, a page at a time. */
export class JobRunsQuery extends PageQuery {
  @Path() @Field('text') job!: string;
}

/** Runs a job now. */
export class TriggerJobInput {
  @Path() @Field('text') job!: string;
  @Body() @Field('unknown') payload?: unknown;
  /** Only for a job with `canDryRun`. */
  @Body() @Field('boolean | undefined') isDryRun?: boolean;
}

/** Pauses a job, until a time or until resumed. */
export class PauseJobInput {
  @Path() @Field('text') job!: string;
  @Body() @Field('text') reason!: string;
  @Body() @Field('date | undefined') until?: Date;
  @Body() @Field('text | undefined') by?: string;
}

/** The answer to a trigger: the id of the run that started. */
export interface TriggeredJob {
  readonly runId: string;
}

/**
 * The remote control of the scheduler of a service, under its context path:
 * `/{service}/scheduler/...`. A service serves it with `httpSchedulerApi()`; another service (a
 * panel, a central manager) calls it with `@Remote`, extending this contract.
 */
@HttpApi('/scheduler')
export class SchedulerApi {
  /** Every job of the service with its state; not paged. */
  @Get('/jobs')
  jobs(): Promise<HttpList<JobState>> {
    return contract(undefined);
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
  @Status(204)
  pause(input: PauseJobInput): Promise<void> {
    return contract(input);
  }

  /** Ends the pause of a job. */
  @Post('/jobs/:job/resume')
  @Input(JobPath)
  @Status(204)
  resume(input: JobPath): Promise<void> {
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

/** What the HTTP notifier sends: the event and the run. */
export class RunEventInput {
  /** `started` or `finished`. */
  @Body() @Field('text') event!: string;
  /** The run record with the service that ran it (dates as ISO strings). */
  @Body() @Field('unknown') run!: unknown;
}

/**
 * What a service that receives the runs of other services serves (a panel, a central manager):
 * it extends this contract with a `@Controller`, and `httpSchedulerNotifier` of each service
 * sends to it: `POST /{receiver}/scheduler-runs`.
 */
@HttpApi('/scheduler-runs')
export class SchedulerRunsApi {
  /** Takes the start or the end of a run. */
  @Post()
  @Input(RunEventInput)
  @Status(204)
  receive(input: RunEventInput): Promise<void> {
    return contract(input);
  }
}
