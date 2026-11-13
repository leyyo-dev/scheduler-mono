// samet-define:literal
const ITEMS = ['schedule', 'start', 'manual', 'takeover', 'misfire'] as const;
/**
 * What started a run: its pattern, the start of the application, a call (`scheduler.trigger`),
 * the death of the pod of a run it takes over (`delivery: 'at-least-once'`), or a time of the
 * pattern missed while no pod ran the job (`misfirePolicy: 'run-once'`).
 */
export type RunTrigger = (typeof ITEMS)[number];
/** Every value of `RunTrigger`. */
export const RunTriggerItems: readonly [RunTrigger, ...RunTrigger[]] = ITEMS;
