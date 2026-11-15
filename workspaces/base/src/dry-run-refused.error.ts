import { BadRequestError, ErrorDef } from '@leyyo/core';

/** A dry run was asked of a job without `canDryRun`. */
@ErrorDef({
  message: 'Job {{job}} does not support a dry run',
  fqn: 'leyyo.scheduler.DryRunRefusedError',
})
export class DryRunRefusedError extends BadRequestError {}
