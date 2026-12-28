import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * A client asked for the event stream (`GET /leyyo/scheduler/events`) while `maxEventStreams`
 * streams were open on the pod: answered 503 with `Retry-After`, shown as it is with its counts
 * (a hidden 503 has only the bare `leyyo.core.ServiceUnavailableError`); the client connects again
 * later.
 */
@ErrorDef(FQN, {
  message:
    'Too many event streams are open ({{maxEventStreams}}); retry after {{retryAfterSeconds}} s',
  // The caller tells it by its name, so it knows to connect again; the params are only counts.
  isShown: true,
})
export class EventStreamLimitError extends ServiceUnavailableError {}
