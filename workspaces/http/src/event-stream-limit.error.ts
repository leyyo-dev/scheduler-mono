import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * A client asked for the event stream (`GET /leyyo/scheduler/events`) while `maxEventStreams`
 * streams were open on the pod: answered 503 with `Retry-After` (shown as it is, never hidden
 * behind `InternalError`); the client connects again later.
 */
@ErrorDef({
  message:
    'Too many event streams are open ({{maxEventStreams}}); retry after {{retryAfterSeconds}} s',
  fqn: 'leyyo.scheduler.http.EventStreamLimitError',
  // The caller tells it by its name, so it knows to connect again; the params are only counts.
  isShown: true,
})
export class EventStreamLimitError extends ServiceUnavailableError {}
