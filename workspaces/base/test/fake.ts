import { BadRequestError, type HookConsumeOptions, type HookTransport } from '@leyyo/core';

/** Waits for the promises the scheduler started on its own. */
export const settle = (ms = 20): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** A transport the tests drive by hand: what was sent, and commands delivered with `deliver`. */
export class FakeTransport implements HookTransport {
  readonly sent: { readonly channel: string; readonly data: object }[] = [];
  readonly handlers = new Map<string, (data: unknown) => Promise<void>>();
  readonly stopped: string[] = [];
  /** The consume mode of each channel. */
  readonly modes = new Map<string, string>();

  send(channel: string, data: object): Promise<void> {
    this.sent.push({ channel, data });
    return Promise.resolve();
  }

  request<R>(): Promise<R> {
    return Promise.reject(new BadRequestError('not used'));
  }

  consume(
    channel: string,
    handler: (data: unknown) => Promise<void>,
    options?: HookConsumeOptions,
  ): Promise<() => Promise<void>> {
    this.handlers.set(channel, handler);
    this.modes.set(channel, options?.mode ?? 'shared');
    return Promise.resolve(() => {
      this.handlers.delete(channel);
      this.stopped.push(channel);
      return Promise.resolve();
    });
  }

  /** Writes a command to a channel, as the other side would; `false` when nobody consumes it. */
  async deliver(channel: string, data: unknown): Promise<boolean> {
    const handler = this.handlers.get(channel);
    if (handler === undefined) {
      return false;
    }
    await handler(data);
    return true;
  }

  /** The channels sent so far, in order. */
  get channels(): string[] {
    return this.sent.map((s) => s.channel);
  }
}
