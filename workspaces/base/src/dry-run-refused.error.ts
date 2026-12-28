import { BadRequestError, ErrorDef } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/** A dry run was asked of a job without `canDryRun`. */
@ErrorDef(FQN, {
  message: 'Job {{job}} does not support a dry run',
})
export class DryRunRefusedError extends BadRequestError {}
