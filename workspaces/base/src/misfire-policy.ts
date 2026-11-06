// samet-define:literal
const ITEMS = ['skip'] as const;
/** What happens to a time missed while every pod was down: skipped. `run-once` comes in a later phase. */
export type MisfirePolicy = (typeof ITEMS)[number];
/** Every value of `MisfirePolicy`. */
export const MisfirePolicyItems: readonly [MisfirePolicy, ...MisfirePolicy[]] = ITEMS;
