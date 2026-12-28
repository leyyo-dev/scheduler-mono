import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/**
 * The exception that lets the scheduler run on the memory store outside `development` and `test`
 * (`SCHEDULER_MEMORY_*`).
 */
@Config(FQN, { prefix: 'SCHEDULER_MEMORY', onDemand: true })
export class SchedulerMemoryConfig {
  /**
   * `SCHEDULER_MEMORY_REASON`: why the memory store is fine in this environment (a single pod, a
   * demo, a preview deploy). A memory store is not shared by the pods (every pod runs every job)
   * and loses the history on a restart; without a reason the scheduler refuses to open on it
   * outside `development` and `test`.
   */
  @Field('string | undefined')
  reason?: string;
}
