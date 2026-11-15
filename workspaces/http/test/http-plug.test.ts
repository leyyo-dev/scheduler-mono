import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { asl, AUTH_CLAIMS, provider } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { httpClients, Remote } from '@leyyo/http';
import { AxiosProvider } from '@leyyo/http-axios';
import { httpServer } from '@leyyo/server';
import { NodeHttpProvider } from '@leyyo/server-node';
import { BaseScheduler, Scheduler, scheduler, type SchedulerContext } from '@leyyo/scheduler';

/** Waits until its signal is aborted. */
@Scheduler()
class WaitingScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ aborted: boolean }> {
    await new Promise<void>((resolve) => {
      ctx.signal.addEventListener('abort', () => {
        resolve();
      });
    });
    return { aborted: ctx.signal.aborted };
  }
}
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';
import {
  httpSchedulerApi,
  PauseJobInput,
  SchedulerApi,
  TriggerJobInput,
  type SchedulerHttpCall,
  type SchedulerRunEvent,
} from '@leyyo/scheduler-http';
import { schedulerRunFeed } from '../src/run-feed.ts';

@Scheduler({ canDryRun: true, description: 'Sends the invoices' })
class InvoiceScheduler extends BaseScheduler<
  { sent: number; isDryRun: boolean },
  { upTo?: number }
> {
  override run(
    ctx: SchedulerContext<{ upTo?: number }>,
  ): Promise<{ sent: number; isDryRun: boolean }> {
    return Promise.resolve({ sent: ctx.payload?.upTo ?? 1, isDryRun: ctx.isDryRun });
  }
}

@Scheduler()
class ReportScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

let base = '';
let api: SchedulerApi;
/** What `authorize` answers, and the calls it saw. */
let isAllowed = true;
const asked: SchedulerHttpCall[] = [];
const authorize = (call: SchedulerHttpCall): boolean => {
  asked.push(call);
  return isAllowed;
};

const call = (path: string, init?: RequestInit): Promise<Response> =>
  fetch(`${base}/billing/leyyo/scheduler${path}`, init);
const post = (path: string, body?: unknown): Promise<Response> =>
  call(path, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body ?? {}),
  });
beforeAll(async () => {
  AxiosProvider.create().client({ timeoutMs: 5_000 }).attach();
  const server = NodeHttpProvider.create()
    .http({ port: 0, host: '127.0.0.1', contextPath: 'billing' })
    .attach();
  const extension = httpSchedulerApi({ eventPollMs: 20, authorize });
  httpServer.mount({ controllers: [extension.controller] });
  const address = await server.listen();
  base = `http://127.0.0.1:${String(address.port)}`;

  ManualSchedulerProvider.create()
    .scheduler({ extensions: [extension] })
    .attach();
  scheduler.mount({ jobs: [InvoiceScheduler, ReportScheduler, WaitingScheduler] });
  await scheduler.start();

  // Another service calls the remote control with `@Remote`, extending the contract.
  @Remote({ baseUrl: () => `${base}/billing` })
  class BillingSchedulerRemote extends SchedulerApi {}
  api = new BillingSchedulerRemote();
});

afterAll(async () => {
  await scheduler.drain();
  schedulerTesting.reset();
  await httpServer.close();
  httpServer.$testReset();
  provider.$testClear('http-server');
  provider.$testClear('http-client');
  httpClients.$testReset();
});

describe('[2.1] the endpoints', () => {
  it('[2.1.1] list the jobs and give a job', async () => {
    const list = (await (await call('/jobs')).json()) as { items: { job: string }[] };
    expect(list.items.map((j) => j.job).sort()).toEqual([
      'InvoiceScheduler',
      'ReportScheduler',
      'WaitingScheduler',
    ]);
    const job = (await (await call('/jobs/InvoiceScheduler')).json()) as {
      description: string;
      isPaused: boolean;
    };
    expect(job).toMatchObject({ description: 'Sends the invoices', isPaused: false });
  });

  it('[2.1.2] a trigger answers 202 with the run id; the run is in the history', async () => {
    const response = await post('/jobs/InvoiceScheduler/trigger', { payload: { upTo: 4 } });
    expect(response.status).toBe(202);
    const { runId } = (await response.json()) as { runId: string };
    await testTool.settle(50);
    const runs = (await (await call('/jobs/InvoiceScheduler/runs?limit=1')).json()) as {
      items: { runId: string; result: unknown }[];
      pagination: { limit: number; offset: number; total: number };
    };
    expect(runs.items[0]).toMatchObject({ runId, result: { sent: 4, isDryRun: false } });
    expect(runs.pagination).toMatchObject({ limit: 1, offset: 0 });
  });

  it('[2.1.3] a dry run of a job without canDryRun is 400, an unknown job 404', async () => {
    expect((await post('/jobs/ReportScheduler/trigger', { isDryRun: true })).status).toBe(400);
    expect((await post('/jobs/NoSuchJob/trigger')).status).toBe(404);
    expect((await call('/jobs/NoSuchJob')).status).toBe(404);
  });

  it('[2.1.4] pause and resume answer 204 and change the state', async () => {
    const paused = await post('/jobs/ReportScheduler/pause', {
      reason: 'maintenance',
      until: '2099-01-01T00:00:00Z',
    });
    expect(paused.status).toBe(204);
    // No security layer: no caller, so no `by`.
    expect((await scheduler.state(ReportScheduler)).pause?.by).toBeUndefined();
    expect((await post('/jobs/ReportScheduler/resume')).status).toBe(204);
    expect((await scheduler.state(ReportScheduler)).isPaused).toBe(false);
  });

  it('[2.1.5] clearing an unknown run is 404; a pause without a reason is 422', async () => {
    expect((await post('/runs/no-such-run/clear')).status).toBe(404);
    expect((await post('/jobs/ReportScheduler/pause', {})).status).toBe(422);
  });

  it('[2.1.6] another service calls them through @Remote', async () => {
    const { runId } = await api.trigger(
      Object.assign(new TriggerJobInput(), {
        job: 'InvoiceScheduler',
        isDryRun: true,
      }),
    );
    await testTool.settle(50);
    const page = await scheduler.history(InvoiceScheduler, { limit: 1 });
    expect(page.items[0]?.runId).toBe(runId);
    expect(page.items[0]?.result).toEqual({ sent: 1, isDryRun: true });
  });
});

describe('[2.3] the remote control under /leyyo/scheduler', () => {
  const del = (path: string): Promise<Response> => call(path, { method: 'DELETE' });

  it('[2.3.1] enable and disable answer 204 and switch the job', async () => {
    expect(
      (await post('/jobs/ReportScheduler/disable', { reason: 'broken', by: 'ops' })).status,
    ).toBe(204);
    expect(await scheduler.state(ReportScheduler)).toMatchObject({ isDisabled: true });
    expect((await post('/jobs/ReportScheduler/enable', {})).status).toBe(204);
    expect(await scheduler.state(ReportScheduler)).toMatchObject({ isDisabled: false });
  });

  it('[2.3.2] a timed change is set and removed; an invalid one is 400', async () => {
    const at = new Date(Date.now() + 3_600_000).toISOString();
    const set = await post('/jobs/ReportScheduler/changes', {
      id: 'c-1',
      action: 'deactivate',
      at,
    });
    expect(set.status).toBe(204);
    expect((await scheduler.state(ReportScheduler)).changes.map((c) => c.id)).toEqual(['c-1']);
    expect((await del('/jobs/ReportScheduler/changes/c-1')).status).toBe(204);
    expect((await scheduler.state(ReportScheduler)).changes).toEqual([]);
    const bad = await post('/jobs/ReportScheduler/changes', { id: 'c-2', action: 'explode', at });
    expect(bad.status).toBe(400);
  });

  it('[2.3.3] a cancel ends the run cancelled; a finished run is 409', async () => {
    const { runId } = (await (await post('/jobs/WaitingScheduler/trigger', {})).json()) as {
      runId: string;
    };
    await testTool.settle(30);
    expect((await post(`/runs/${runId}/cancel`, {})).status).toBe(204);
    await testTool.settle(30);
    const last = (await scheduler.state(WaitingScheduler)).last;
    expect(last).toMatchObject({ runId, status: 'cancelled' });
    expect((await post(`/runs/${runId}/cancel`, {})).status).toBe(409);
  });

  it('[2.3.4] stop-all and start-all switch every job', async () => {
    expect((await post('/stop-all', { reason: 'incident' })).status).toBe(204);
    expect((await scheduler.state(InvoiceScheduler)).isStopped).toBe(true);
    expect((await post('/start-all', {})).status).toBe(204);
    expect((await scheduler.state(InvoiceScheduler)).isStopped).toBe(false);
  });

  it('[2.3.5] the old path without /leyyo is gone', async () => {
    expect((await fetch(`${base}/billing/scheduler/jobs`)).status).toBe(404);
  });
});

describe('[2.4] the event stream', () => {
  /** The events of the stream until `isEnough` says so; the loop is broken off then. */
  const until = async (
    events: AsyncIterable<SchedulerRunEvent>,
    isEnough: (got: readonly SchedulerRunEvent[]) => boolean,
  ): Promise<SchedulerRunEvent[]> => {
    const got: SchedulerRunEvent[] = [];
    for await (const event of events) {
      got.push(event);
      if (isEnough(got)) {
        break;
      }
    }
    return got;
  };

  it('[2.4.1] gives the state of every job, then the runs as they start and finish', async () => {
    const events = api.events({ job: 'WaitingScheduler' });
    const reading = until(events, (got) =>
      got.some((e) => e.type === 'finished' && e.run.status === 'cancelled'),
    );
    await testTool.settle(60);
    const { runId } = await api.trigger(
      Object.assign(new TriggerJobInput(), { job: 'WaitingScheduler' }),
    );
    await testTool.settle(80);
    await api.cancel({ runId });
    const got = await reading;
    expect(got.every((e) => e.run.job === 'WaitingScheduler')).toBe(true);
    const ofRun = got.filter((e) => e.run.runId === runId);
    expect(ofRun.map((e) => [e.type, e.run.status])).toEqual([
      ['started', 'running'],
      ['finished', 'cancelled'],
    ]);
    expect(got[0]?.type).toBe('state');
  });

  it('[2.4.2] a client that connects again gets what it missed; ids of another pod get the state', async () => {
    const first = await until(api.events({}), (got) => got.length > 0);
    const last = first.at(-1)?.id ?? '';
    await api.trigger(Object.assign(new TriggerJobInput(), { job: 'ReportScheduler' }));
    await testTool.settle(100);
    const missed = await until(api.events({ lastEventId: last }), (got) =>
      got.some((e) => e.type === 'finished' && e.run.job === 'ReportScheduler'),
    );
    expect(missed.every((e) => e.type !== 'state')).toBe(true);
    const other = await until(
      api.events({ lastEventId: 'another-pod:3' }),
      (got) => got.length > 0,
    );
    expect(other[0]?.type).toBe('state');
  });
});

describe('[2.5] callers and streams', () => {
  const pending = (ms: number): Promise<'pending'> =>
    new Promise((resolve) => {
      setTimeout(() => {
        resolve('pending');
      }, ms);
    });

  it('[2.5.1] who did a command is the authenticated caller, never a field of the body', async () => {
    const extension = httpSchedulerApi({ authorize });
    const controller = new (extension.controller as new () => SchedulerApi)();
    await asl.$test({}, async () => {
      asl.set(AUTH_CLAIMS, { sub: 'ops' });
      await controller.pause(
        Object.assign(new PauseJobInput(), {
          job: 'ReportScheduler',
          reason: 'maintenance',
          by: 'mallory',
        }),
      );
    });
    expect((await scheduler.state(ReportScheduler)).pause?.by).toBe('ops');
    expect(
      (await post('/jobs/ReportScheduler/pause', { reason: 'again', by: 'mallory' })).status,
    ).toBe(204);
    expect((await scheduler.state(ReportScheduler)).pause?.by).toBeUndefined();
    await post('/jobs/ReportScheduler/resume');
  });

  it('[2.5.2] a stream broken off while it waits for an event ends at once', async () => {
    const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
    const next = events.next();
    expect(await Promise.race([next, pending(30)])).toBe('pending');
    const ended = await Promise.race([events.return?.(undefined), pending(200)]);
    expect(ended).toEqual({ done: true, value: undefined });
    expect(await next).toEqual({ done: true, value: undefined });
  });

  it('[2.5.3] a client that falls too far behind is ended', async () => {
    schedulerRunFeed.configure({ eventPollMs: 5, maxQueuedEvents: 1 });
    try {
      const events = schedulerRunFeed.events(undefined, 'ReportScheduler');
      // The first read gives the state; nothing is read after it.
      await events.next();
      for (let index = 0; index < 3; index++) {
        await api.trigger(Object.assign(new TriggerJobInput(), { job: 'ReportScheduler' }));
        await testTool.settle(30);
      }
      expect(await Promise.race([events.next(), pending(200)])).toEqual({
        done: true,
        value: undefined,
      });
    } finally {
      schedulerRunFeed.configure({ eventPollMs: 20 });
    }
  });

  it('[2.5.4] closing the feed (the drain) ends every stream', async () => {
    const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
    const next = events.next();
    await testTool.settle(10);
    schedulerRunFeed.close();
    expect(await Promise.race([next, pending(200)])).toEqual({ done: true, value: undefined });
  });
});

describe('[2.6] authorization', () => {
  afterEach(() => {
    isAllowed = true;
    asked.length = 0;
  });

  it('[2.6.1] without authorize the endpoints are never made', () => {
    expect(() => httpSchedulerApi({} as Parameters<typeof httpSchedulerApi>[0])).toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.http.no-authorize' }),
    );
  });

  it('[2.6.2] a refused caller gets 403 on every route and changes nothing', async () => {
    isAllowed = false;
    expect((await post('/stop-all', { reason: 'mallory' })).status).toBe(403);
    expect((await scheduler.state(InvoiceScheduler)).isStopped).toBe(false);
    expect((await post('/start-all', {})).status).toBe(403);
    expect((await post('/jobs/InvoiceScheduler/trigger', {})).status).toBe(403);
    expect((await post('/jobs/ReportScheduler/pause', { reason: 'x' })).status).toBe(403);
    expect((await scheduler.state(ReportScheduler)).isPaused).toBe(false);
    expect((await call('/jobs')).status).toBe(403);
    expect((await call('/events')).status).toBe(403);
  });

  it('[2.6.3] authorize sees the action and the job of the call', async () => {
    const before = (await scheduler.history(ReportScheduler, { limit: 100 })).pagination.total;
    isAllowed = false;
    expect((await post('/jobs/ReportScheduler/trigger', {})).status).toBe(403);
    expect(asked).toEqual([{ action: 'trigger', job: 'ReportScheduler', runId: undefined }]);
    await testTool.settle(30);
    expect((await scheduler.history(ReportScheduler, { limit: 100 })).pagination.total).toBe(
      before,
    );
  });
});
