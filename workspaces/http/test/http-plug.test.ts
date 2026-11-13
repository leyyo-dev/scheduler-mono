import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { provider } from '@leyyo/core';
import { HttpClient, httpClients, Remote } from '@leyyo/http';
import { AxiosProvider } from '@leyyo/http-axios';
import { Controller, httpServer } from '@leyyo/server';
import { NodeHttpProvider } from '@leyyo/server-node';
import { BaseScheduler, Scheduler, scheduler, type SchedulerContext } from '@leyyo/scheduler';

const wait = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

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
import { schedulerTesting } from '@leyyo/scheduler/testing';
import {
  httpSchedulerApi,
  httpSchedulerNotifier,
  SchedulerApi,
  SchedulerRunsApi,
  TriggerJobInput,
  type RunEventInput,
  type SchedulerRunEvent,
} from '@leyyo/scheduler-http';
import { FakeTiming } from './fake.ts';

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

/** A service of its own that receives the runs of others: it serves `SchedulerRunsApi`. */
const received: { event: string; job: string; status: string }[] = [];

@Controller()
class PanelController extends SchedulerRunsApi {
  override receive(input: RunEventInput): Promise<void> {
    const run = input.run as { job: string; status: string };
    received.push({ event: input.event, job: run.job, status: run.status });
    return Promise.resolve();
  }
}

let base = '';
let api: SchedulerApi;

const call = (path: string, init?: RequestInit): Promise<Response> =>
  fetch(`${base}/billing/leyyo/scheduler${path}`, init);
const post = (path: string, body?: unknown): Promise<Response> =>
  call(path, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body ?? {}),
  });
const settle = (ms = 50): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

beforeAll(async () => {
  AxiosProvider.create().client({ timeoutMs: 5_000 }).attach();
  const server = NodeHttpProvider.create()
    .http({ port: 0, host: '127.0.0.1', contextPath: 'billing' })
    .attach();
  const extension = httpSchedulerApi({ eventPollMs: 20 });
  httpServer.mount({ controllers: [extension.controller, PanelController] });
  const address = await server.listen();
  base = `http://127.0.0.1:${String(address.port)}`;

  // The service's own scheduler reports to the panel (here the same process).
  new HttpClient({ name: 'panel', baseUrl: `${base}/billing` }).attach();
  FakeTiming.create()
    .scheduler({ extensions: [extension] })
    .attach();
  scheduler.hook(httpSchedulerNotifier('panel'));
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
    await settle();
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
      by: 'ops',
    });
    expect(paused.status).toBe(204);
    expect((await scheduler.state(ReportScheduler)).pause?.by).toBe('ops');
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
    await settle();
    const page = await scheduler.history(InvoiceScheduler, { limit: 1 });
    expect(page.items[0]?.runId).toBe(runId);
    expect(page.items[0]?.result).toEqual({ sent: 1, isDryRun: true });
  });
});

describe('[2.2] the notifier', () => {
  it('[2.2.1] a service of its own that serves SchedulerRunsApi gets the start and the end', async () => {
    received.length = 0;
    await schedulerTesting.run(ReportScheduler);
    await settle();
    expect(received).toEqual([
      { event: 'started', job: 'ReportScheduler', status: 'running' },
      { event: 'finished', job: 'ReportScheduler', status: 'success' },
    ]);
  });

  it('[2.2.2] a name is read from httpClients; an unknown one stops the start', async () => {
    const named = httpSchedulerNotifier('panel');
    await named.open();
    expect(named.name).toBe('http:panel');
    const notifier = httpSchedulerNotifier('nowhere');
    await expect(notifier.open()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-not-found' }),
    );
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
    const { runId } = (await (
      await post('/jobs/WaitingScheduler/trigger', { by: 'alice' })
    ).json()) as {
      runId: string;
    };
    await wait(30);
    expect((await post(`/runs/${runId}/cancel`, { by: 'ops' })).status).toBe(204);
    const last = (await scheduler.state(WaitingScheduler)).last;
    expect(last).toMatchObject({
      runId,
      status: 'cancelled',
      triggeredBy: 'alice',
      cancelledBy: 'ops',
    });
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
    await wait(60);
    const { runId } = await api.trigger(
      Object.assign(new TriggerJobInput(), { job: 'WaitingScheduler' }),
    );
    await wait(80);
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
    await wait(100);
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
