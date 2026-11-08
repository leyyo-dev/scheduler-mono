import type { SchedulerHook } from './hook.ts';

/**
 * The notifier of the first phase, now a `SchedulerHook` with a name for the logs. The
 * `.scheduler({ notifiers })` option is gone: attach it with `scheduler.hook(notifier, {
 * keepsHistory })`; `open()` is not called and `keepsHistory` is read from the options.
 * @deprecated Use `SchedulerHook`; this type goes in the next version.
 */
export interface SchedulerNotifier extends SchedulerHook {
  /** For logs: `broker:events`, `http:panel`. */
  readonly name?: string;
  /**
   * Whether the receiver keeps the history and removes old runs itself; without such a notifier
   * the store removes runs older than 30 days.
   */
  readonly keepsHistory?: boolean;
  /** Resolves what the notifier is plugged into and checks it; called once at start. */
  open?(): Promise<void>;
}
