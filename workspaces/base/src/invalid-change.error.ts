import { BadRequestError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A timed change has no id, or an action other than `activate` and `deactivate`. */
@ErrorDef(FQN, {
  message: 'The timed change has an invalid {{field}}: {{value}}',
})
export class InvalidChangeError extends BadRequestError {}
