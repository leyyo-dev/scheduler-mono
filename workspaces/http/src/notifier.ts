import { systemInfo } from '@leyyo/core';
import { HttpClient, httpClients } from '@leyyo/http';
import { plugs, type PlugRef, type RunRecord, type SchedulerHook } from '@leyyo/scheduler';

/** Options of `httpSchedulerNotifier`. */
export interface HttpNotifierOptions {
  /**
   * The receiver keeps the history and removes old runs itself; the store then keeps its runs.
   * `false` by default.
   */
  readonly keepsHistory?: boolean;
}

/** The HTTP notifier: a hook with a name for the logs and `keepsHistory`. */
export interface HttpSchedulerNotifier extends SchedulerHook {
  /** For logs: `http:client`. */
  readonly name: string;
  readonly keepsHistory: boolean;
  /** Resolves the client; called at start when given in `.scheduler({ notifiers })`. */
  open(): Promise<void>;
}

const httpClientKind = {
  kind: 'HTTP client',
  // The clients the application attached by name (`new HttpClient({ name, baseUrl }).attach()`).
  find: (name: string): HttpClient | undefined => httpClients.find(name),
  is: (value: unknown): value is HttpClient => value instanceof HttpClient,
};

/**
 * Sends the start and the end of every run to a service that serves `SchedulerRunsApi`
 * (`POST /scheduler-runs`), through an `HttpClient` of `@leyyo/http` whose `baseUrl` is that
 * service's.
 */
class HttpNotifier implements HttpSchedulerNotifier {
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
      this._client = plugs.resolve(this._ref, httpClientKind);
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
    this._client ??= plugs.resolve(this._ref, httpClientKind);
    await this._client.post('/scheduler-runs', { event, run });
  }
}

/**
 * Sends `{ event, run }` to `POST /scheduler-runs` of a receiver, through an `HttpClient` given
 * by the name it was attached under (`httpClients` of `@leyyo/http`), as a token of it or as the
 * client itself (`prv.6.3`), as a hook of the scheduler:
 * `scheduler.hook(httpSchedulerNotifier('panel'))`. Only
 * the start and the end of runs go; every event goes through the HTTP hook transport of
 * `@leyyo/http` (`/leyyo/hooks/{channel}`).
 */
export function httpSchedulerNotifier(
  ref: PlugRef<HttpClient>,
  options: HttpNotifierOptions = {},
): HttpSchedulerNotifier {
  return new HttpNotifier(ref, options);
}
