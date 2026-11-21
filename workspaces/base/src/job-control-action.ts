// leyyo-define:literal
const ITEMS = [
  'paused',
  'resumed',
  'enabled',
  'disabled',
  'stopped',
  'started',
  'scheduled',
  'unscheduled',
  'applied',
] as const;
/**
 * What changed in a job's control: a pause or its end, the remote switch, `stopAll` or
 * `startAll`, a timed change set, removed or done at its time.
 */
export type JobControlAction = (typeof ITEMS)[number];
/** Every value of `JobControlAction`. */
export const JobControlActionItems: readonly [JobControlAction, ...JobControlAction[]] = ITEMS;
