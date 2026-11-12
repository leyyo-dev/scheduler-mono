import { defineLiteral } from '@leyyo/core';
import { DeliveryItems } from './delivery.ts';
import { ErrorModeItems } from './error-mode.ts';
import { JobControlActionItems } from './job-control-action.ts';
import { MisfirePolicyItems } from './misfire-policy.ts';
import { RunStatusItems } from './run-status.ts';
import { RunTriggerItems } from './run-trigger.ts';
import { ScheduledActionItems } from './scheduled-action.ts';
import { SkipReasonItems } from './skip-reason.ts';

// The FQNs of the literal lists: their texts are under them (`assets/i18n`).
defineLiteral(RunStatusItems, 'leyyo.scheduler.RunStatus');
defineLiteral(RunTriggerItems, 'leyyo.scheduler.RunTrigger');
defineLiteral(SkipReasonItems, 'leyyo.scheduler.SkipReason');
defineLiteral(ErrorModeItems, 'leyyo.scheduler.ErrorMode');
defineLiteral(MisfirePolicyItems, 'leyyo.scheduler.MisfirePolicy');
defineLiteral(DeliveryItems, 'leyyo.scheduler.Delivery');
defineLiteral(ScheduledActionItems, 'leyyo.scheduler.ScheduledAction');
defineLiteral(JobControlActionItems, 'leyyo.scheduler.JobControlAction');
