// leyyo-define:literal
const ITEMS = [
  'running',
  'success',
  'partial',
  'failed',
  'timeout',
  'skipped',
  'interrupted',
  'abandoned',
  'cancelled',
  'taken-over',
] as const;
/** The state of a run: `running` is active, every other one is final. */
export type RunStatus = (typeof ITEMS)[number];
/** Every value of `RunStatus`. */
export const RunStatusItems: readonly [RunStatus, ...RunStatus[]] = ITEMS;
