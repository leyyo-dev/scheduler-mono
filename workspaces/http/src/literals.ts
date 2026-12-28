import { defineLiteral } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';
import { SchedulerRunEventTypeItems } from './scheduler-run-event-type.ts';

// The FQNs of the literal lists: their texts are under them (`assets/i18n`).
defineLiteral(SchedulerRunEventTypeItems, FQN.of('SchedulerRunEventType'));
