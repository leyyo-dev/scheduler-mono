// leyyo-define:literal
const ITEMS = ['state', 'started', 'progressed', 'finished'] as const;
/**
 * What an event of the scheduler's event stream says of a run: `state` (where the newest run of
 * a job stands when the client connects), `started`, `progressed`, `finished`.
 */
export type SchedulerRunEventType = (typeof ITEMS)[number];
/** Every `SchedulerRunEventType`. */
export const SchedulerRunEventTypeItems: readonly [
  SchedulerRunEventType,
  ...SchedulerRunEventType[],
] = ITEMS;
