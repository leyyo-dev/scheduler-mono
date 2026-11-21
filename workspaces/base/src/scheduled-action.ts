// leyyo-define:literal
const ITEMS = ['activate', 'deactivate'] as const;
/** What a timed change does to a job at its time: ends its pause, or pauses it. */
export type ScheduledAction = (typeof ITEMS)[number];
/** Every value of `ScheduledAction`. */
export const ScheduledActionItems: readonly [ScheduledAction, ...ScheduledAction[]] = ITEMS;
