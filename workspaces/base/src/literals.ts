import { defineLiteral } from '@leyyo/core';
import { DeliveryItems } from './delivery.ts';
import { ErrorModeItems } from './error-mode.ts';
import { JobControlActionItems } from './job-control-action.ts';
import { MisfirePolicyItems } from './misfire-policy.ts';
import { RunStatusItems } from './run-status.ts';
import { RunTriggerItems } from './run-trigger.ts';
import { ScheduledActionItems } from './scheduled-action.ts';
import { SkipReasonItems } from './skip-reason.ts';
import { FQN } from './leyyo/namespace.ts';

// The FQNs of the literal lists: their texts are under them (`assets/i18n`).
defineLiteral(RunStatusItems, FQN.of('RunStatus'));
defineLiteral(RunTriggerItems, FQN.of('RunTrigger'));
defineLiteral(SkipReasonItems, FQN.of('SkipReason'));
defineLiteral(ErrorModeItems, FQN.of('ErrorMode'));
defineLiteral(MisfirePolicyItems, FQN.of('MisfirePolicy'));
defineLiteral(DeliveryItems, FQN.of('Delivery'));
defineLiteral(ScheduledActionItems, FQN.of('ScheduledAction'));
defineLiteral(JobControlActionItems, FQN.of('JobControlAction'));
