// leyyo-define:literal
const ITEMS = ['skip', 'run-once'] as const;
/**
 * What happens to a time of the pattern missed while no pod ran the job: skipped, or the latest
 * one run once at start (`run-once`, trigger `misfire`; needs a shared store).
 */
export type MisfirePolicy = (typeof ITEMS)[number];
/** Every value of `MisfirePolicy`. */
export const MisfirePolicyItems: readonly [MisfirePolicy, ...MisfirePolicy[]] = ITEMS;
