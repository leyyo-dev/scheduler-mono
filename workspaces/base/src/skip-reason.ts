// samet-define:literal
const ITEMS = ['overlap', 'paused', 'disabled', 'store-down'] as const;
/** Why a run was skipped: the previous one was still going, the job was paused or disabled, or the store could not be reached. */
export type SkipReason = (typeof ITEMS)[number];
/** Every value of `SkipReason`. */
export const SkipReasonItems: readonly [SkipReason, ...SkipReason[]] = ITEMS;
