import { BadRequestError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * A command gave a time that is not an ISO 8601 time.
 * @see ISO 8601
 */
@ErrorDef(FQN, {
  message: '{{field}} is not an ISO 8601 time: {{value}}',
})
export class InvalidTimeError extends BadRequestError {}
