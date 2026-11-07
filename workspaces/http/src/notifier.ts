import { systemInfo } from '@leyyo/core';
import { HttpClient } from '@leyyo/http';
import { plugs, type PlugRef, type RunRecord, type SchedulerNotifier } from '@leyyo/scheduler';

/** Options of `httpSchedulerNotifier`. */
export interface HttpNotifierOptions {
  /**
   * The receiver keeps the history and removes old runs itself; the store then keeps its runs.
   * `false` by default.
   */
  readonly keepsHistory?: boolean;
}

/**
 * Sends the start and the end of every run to a service that serves `SchedulerRunsApi`
 * (`POST /scheduler-runs`), through an `HttpClient` of `@leyyo/http` whose `baseUrl` is that
 * service's.
 */
class HttpNotifier implements SchedulerNotifier {
  readonly name: string;
  readonly keepsHistory: boolean;
  private readonly _ref: PlugRef<HttpClient>;
  private _client: HttpClient | undefined;

  constructor(ref: PlugRef<HttpClient>, options: HttpNotifierOptions) {
    this._ref = ref;
    this.name = `http:${typeof ref === 'string' ? ref : 'client'}`;
    this.keepsHistory = options.keepsHistory ?? false;
  }

  open(): Promise<void> {
    return Promise.resolve().then(() => {
      this._client = plugs.resolve(this._ref, {
        kind: 'HTTP client',
        // Clients are not pooled by name: give the client itself or a token of it.
        find: () => undefined,
        is: (value): value is HttpClient => value instanceof HttpClient,
      });
    });
  }

  async started(record: RunRecord): Promise<void> {
    await this._send('started', record);
  }

  async finished(record: RunRecord): Promise<void> {
    await this._send('finished', record);
  }

  private async _send(event: 'started' | 'finished', record: RunRecord): Promise<void> {
    const service = systemInfo.serviceName;
    const run = service === undefined ? record : { ...record, service };
    await this._client?.post('/scheduler-runs', { event, run });
  }
}

/**
 * Sends `{ event, run }` to `POST /scheduler-runs` of a receiver, through an `HttpClient` given
 * as the client or a token of it (`prv.6.3`; clients have no pool of names):
 * `notifiers: [httpSchedulerNotifier(new HttpClient({ baseUrl: panelUrl }))]`.
 */
export function httpSchedulerNotifier(
  ref: PlugRef<HttpClient>,
  options: HttpNotifierOptions = {},
): SchedulerNotifier {
  return new HttpNotifier(ref, options);
}
