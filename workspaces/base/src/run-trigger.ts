// samet-define:literal
const ITEMS = ['schedule', 'start', 'manual'] as const;
/** What started a run: its pattern, the start of the application, or a call (`scheduler.trigger`). */
export type RunTrigger = (typeof ITEMS)[number];
/** Every value of `RunTrigger`. */
export const RunTriggerItems: readonly [RunTrigger, ...RunTrigger[]] = ITEMS;
