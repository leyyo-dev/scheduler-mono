import { BadRequestError, ErrorDef } from '@leyyo/core';

/** A timed change has no id, or an action other than `activate` and `deactivate`. */
@ErrorDef({
  message: 'The timed change has an invalid {{field}}: {{value}}',
  fqn: 'leyyo.scheduler.InvalidChangeError',
})
export class InvalidChangeError extends BadRequestError {}
