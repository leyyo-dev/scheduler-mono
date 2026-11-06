import type { RunRecord } from './run.ts';

/**
 * Where the start and the end of a run go out (a broker, a service). A notification that fails
 * is only logged; it never changes the run.
 */
export interface SchedulerNotifier {
  /** For logs: `broker:events`, `http:panel`. */
  readonly name: string;
  /**
   * Whether the receiver keeps the history and removes old runs itself; without such a notifier
   * the store removes runs older than 30 days.
   */
  readonly keepsHistory?: boolean;
  /** Resolves what the notifier is plugged into and checks it; called once at start. */
  open?(): Promise<void>;
  /** A run started (`running`). */
  started?(record: RunRecord): Promise<void>;
  /** A run ended, or was skipped. */
  finished?(record: RunRecord): Promise<void>;
  /** The progress of a running run, throttled; nothing sends it yet (a later phase). */
  progressed?(record: RunRecord): Promise<void>;
}
