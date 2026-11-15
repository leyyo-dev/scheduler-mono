/**
 * Something that works with the scheduler from outside and lives as long as it does: the
 * consumer of commands from a broker, the endpoints of the remote control. Opened after the store,
 * closed while the runs end when the scheduler drains.
 */
export interface SchedulerExtension {
  /** For logs: `broker-commands:events`. */
  readonly name: string;
  /** Starts it; called once when the scheduler opens. */
  open(): Promise<void>;
  /**
   * Stops it; called when the scheduler drains, after the runs are aborted and while they end,
   * within `closeTimeoutMs`.
   */
  close?(): Promise<void>;
}
