/**
 * Something that works with the scheduler from outside and lives as long as it does: the
 * consumer of commands from a broker, the endpoints of the remote control. Opened after the store,
 * closed while the runs end when the scheduler drains.
 */
export interface SchedulerExtension {
  /** For logs: `broker-commands:events`. */
  readonly name: string;
  /**
   * Whether it hands commands to `scheduler.runCommand` (the broker plug does): then a start in
   * production without a hub key says once that they are refused (`hubSigning.isKeyRequired`).
   */
  readonly takesCommands?: boolean;
  /**
   * Starts it; called once when the scheduler opens, waited for up to `openTimeoutMs`. One that
   * fails within it fails the opening; one that takes longer is logged and the scheduler goes on
   * (it is not called again, and it is closed once its opening ends).
   */
  open(): Promise<void>;
  /**
   * Stops it; called when the scheduler drains, after the runs are aborted and while they end,
   * within `closeTimeoutMs`.
   */
  close?(): Promise<void>;
}
