import { defineAslRules, type AslRuleSet } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * What a run knows about itself (`ctx.9`), in its `cron` context; never propagated, it describes
 * the run this process does.
 */
export interface CronCallFields {
  /** The job's identity: its class's FQN. */
  readonly job: string;
  readonly runId: string;
  /** The try of the run, 1 for the first one; the scheduler does not retry runs yet. */
  readonly attempt: number;
  /**
   * The time of the pattern, or of a start or manual trigger: ISO 8601 in UTC.
   * @see ISO 8601
   */
  readonly scheduledAt: string;
}

/** The run of the running `cron` context: `cronCall.job`, `cronCall.runId`. */
export const cronCall: AslRuleSet<CronCallFields> = defineAslRules<CronCallFields>(
  FQN.of('CronCall'),
  {
    job: { type: 'leyyo.core.PlainText', kinds: ['cron'] },
    runId: { type: 'leyyo.core.PlainText', kinds: ['cron'] },
    attempt: { type: 'leyyo.core.Integer', kinds: ['cron'] },
    scheduledAt: { type: 'leyyo.core.PlainText', kinds: ['cron'] },
  },
);
