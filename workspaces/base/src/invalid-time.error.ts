import { BadRequestError, ErrorDef } from '@leyyo/core';

/** A command gave a time that is not an ISO 8601 time. */
@ErrorDef({
  message: '{{field}} is not an ISO 8601 time: {{value}}',
  fqn: 'leyyo.scheduler.InvalidTimeError',
})
export class InvalidTimeError extends BadRequestError {}
