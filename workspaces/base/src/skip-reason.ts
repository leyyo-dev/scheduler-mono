// samet-define:literal
const ITEMS = ['overlap', 'paused', 'disabled', 'store-down', 'stopped'] as const;
/**
 * Why a run was skipped: the previous one was still going, the job was paused or disabled, the
 * store could not be reached, or the jobs of the service were stopped (`stopAll`).
 */
export type SkipReason = (typeof ITEMS)[number];
/** Every value of `SkipReason`. */
export const SkipReasonItems: readonly [SkipReason, ...SkipReason[]] = ITEMS;
