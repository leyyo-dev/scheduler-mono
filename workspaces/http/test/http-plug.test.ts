import { afterAll, afterEach, beforeAll, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, AUTH_CLAIMS, provider } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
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
  EventStreamLimitError,
  httpSchedulerApi,
  PauseJobInput,
  SchedulerApi,
  TriggerJobInput,
  type SchedulerHttpCall,
  type SchedulerRunEvent,
} from '@leyyo/scheduler-http';
import type { SchedulerRunFeed } from '../src/run-feed.ts';

// The run feed is internal: its tests run on the sources only (see CONTRIBUTING.md). Under `dist`
// a static import would register the package's classes a second time beside the built copy.
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';
let schedulerRunFeed: SchedulerRunFeed;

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
  if (!IS_DIST) {
    ({ schedulerRunFeed } = await import('../src/run-feed.ts'));
  }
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

describe('the endpoints', () => {
  test('[scheduler-t170] list the jobs and give a job', async () => {
    const list = (await (await call('/jobs')).json()) as { items: { job: string }[] };
    testMatch.same(list.items.map((j) => j.job).sort(), [
      'InvoiceScheduler',
      'ReportScheduler',
      'WaitingScheduler',
    ]);
    const job = (await (await call('/jobs/InvoiceScheduler')).json()) as {
      description: string;
      isPaused: boolean;
    };
    testMatch.like(job, { description: 'Sends the invoices', isPaused: false });
  });

  test('[scheduler-t171] a trigger answers 202 with the run id; the run is in the history', async () => {
    const response = await post('/jobs/InvoiceScheduler/trigger', { payload: { upTo: 4 } });
    assert.equal(response.status, 202);
    const { runId } = (await response.json()) as { runId: string };
    await testTool.settle(50);
    const runs = (await (await call('/jobs/InvoiceScheduler/runs?limit=1')).json()) as {
      items: { runId: string; result: unknown }[];
      pagination: { limit: number; offset: number; total: number };
    };
    testMatch.like(runs.items[0], { runId, result: { sent: 4, isDryRun: false } });
    testMatch.like(runs.pagination, { limit: 1, offset: 0 });
  });

  test('[scheduler-t172] a dry run of a job without canDryRun is 400, an unknown job 404', async () => {
    assert.equal((await post('/jobs/ReportScheduler/trigger', { isDryRun: true })).status, 400);
    assert.equal((await post('/jobs/NoSuchJob/trigger')).status, 404);
    assert.equal((await call('/jobs/NoSuchJob')).status, 404);
  });

  test('[scheduler-t173] pause and resume answer 204 and change the state', async () => {
    const paused = await post('/jobs/ReportScheduler/pause', {
      reason: 'maintenance',
      until: '2099-01-01T00:00:00Z',
    });
    assert.equal(paused.status, 204);
    // No security layer: no caller, so no `by`.
    assert.equal((await scheduler.state(ReportScheduler)).pause?.by, undefined);
    assert.equal((await post('/jobs/ReportScheduler/resume')).status, 204);
    assert.equal((await scheduler.state(ReportScheduler)).isPaused, false);
  });

  test('[scheduler-t174] clearing an unknown run is 404; a pause without a reason is 422', async () => {
    assert.equal((await post('/runs/no-such-run/clear')).status, 404);
    assert.equal((await post('/jobs/ReportScheduler/pause', {})).status, 422);
  });

  test('[scheduler-t175] another service calls them through @Remote', async () => {
    const { runId } = await api.trigger(
      Object.assign(new TriggerJobInput(), {
        job: 'InvoiceScheduler',
        isDryRun: true,
      }),
    );
    await testTool.settle(50);
    const page = await scheduler.history(InvoiceScheduler, { limit: 1 });
    assert.equal(page.items[0]?.runId, runId);
    testMatch.same(page.items[0].result, { sent: 1, isDryRun: true });
  });
});

describe('the remote control under /leyyo/scheduler', () => {
  const del = (path: string): Promise<Response> => call(path, { method: 'DELETE' });

  test('[scheduler-t176] enable and disable answer 204 and switch the job', async () => {
    assert.equal(
      (await post('/jobs/ReportScheduler/disable', { reason: 'broken', by: 'ops' })).status,
      204,
    );
    testMatch.like(await scheduler.state(ReportScheduler), { isDisabled: true });
    assert.equal((await post('/jobs/ReportScheduler/enable', {})).status, 204);
    testMatch.like(await scheduler.state(ReportScheduler), { isDisabled: false });
  });

  test('[scheduler-t177] a timed change is set and removed; an invalid one is 400', async () => {
    const at = new Date(Date.now() + 3_600_000).toISOString();
    const set = await post('/jobs/ReportScheduler/changes', {
      id: 'c-1',
      action: 'deactivate',
      at,
    });
    assert.equal(set.status, 204);
    testMatch.same(
      (await scheduler.state(ReportScheduler)).changes.map((c) => c.id),
      ['c-1'],
    );
    assert.equal((await del('/jobs/ReportScheduler/changes/c-1')).status, 204);
    testMatch.same((await scheduler.state(ReportScheduler)).changes, []);
    const bad = await post('/jobs/ReportScheduler/changes', { id: 'c-2', action: 'explode', at });
    assert.equal(bad.status, 400);
  });

  test('[scheduler-t178] a cancel ends the run cancelled; a finished run is 409', async () => {
    const { runId } = (await (await post('/jobs/WaitingScheduler/trigger', {})).json()) as {
      runId: string;
    };
    await testTool.settle(30);
    assert.equal((await post(`/runs/${runId}/cancel`, {})).status, 204);
    await testTool.settle(30);
    const last = (await scheduler.state(WaitingScheduler)).last;
    testMatch.like(last, { runId, status: 'cancelled' });
    assert.equal((await post(`/runs/${runId}/cancel`, {})).status, 409);
  });

  test('[scheduler-t179] stop-all and start-all switch every job', async () => {
    assert.equal((await post('/stop-all', { reason: 'incident' })).status, 204);
    assert.equal((await scheduler.state(InvoiceScheduler)).isStopped, true);
    assert.equal((await post('/start-all', {})).status, 204);
    assert.equal((await scheduler.state(InvoiceScheduler)).isStopped, false);
  });

  test('[scheduler-t217] start-all passes its reason on, as stop-all does', async () => {
    const spy = vi.spyOn(scheduler.commands, 'startAll');
    try {
      assert.equal((await post('/stop-all', { reason: 'incident' })).status, 204);
      assert.equal((await post('/start-all', { reason: 'incident over' })).status, 204);
      testMatch.like(spy.mock.calls[0]?.[0], { reason: 'incident over' });
      assert.equal((await scheduler.state(InvoiceScheduler)).isStopped, false);
    } finally {
      spy.mockRestore();
    }
  });

  test('[scheduler-t180] the old path without /leyyo is gone', async () => {
    assert.equal((await fetch(`${base}/billing/scheduler/jobs`)).status, 404);
  });
});

describe('the event stream', () => {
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

  test('[scheduler-t181] gives the state of every job, then the runs as they start and finish', async () => {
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
    assert.equal(
      got.every((e) => e.run.job === 'WaitingScheduler'),
      true,
    );
    const ofRun = got.filter((e) => e.run.runId === runId);
    testMatch.same(
      ofRun.map((e) => [e.type, e.run.status]),
      [
        ['started', 'running'],
        ['finished', 'cancelled'],
      ],
    );
    assert.equal(got[0]?.type, 'state');
  });

  test('[scheduler-t182] a client that connects again gets what it missed; ids of another pod get the state', async () => {
    const first = await until(api.events({}), (got) => got.length > 0);
    const last = first.at(-1)?.id ?? '';
    await api.trigger(Object.assign(new TriggerJobInput(), { job: 'ReportScheduler' }));
    await testTool.settle(100);
    const missed = await until(api.events({ lastEventId: last }), (got) =>
      got.some((e) => e.type === 'finished' && e.run.job === 'ReportScheduler'),
    );
    assert.equal(
      missed.every((e) => e.type !== 'state'),
      true,
    );
    const other = await until(
      api.events({ lastEventId: 'another-pod:3' }),
      (got) => got.length > 0,
    );
    assert.equal(other[0]?.type, 'state');
  });
});

describe('callers and streams', () => {
  const pending = (ms: number): Promise<'pending'> =>
    new Promise((resolve) => {
      setTimeout(() => {
        resolve('pending');
      }, ms);
    });

  test('[scheduler-t183] who did a command is the authenticated caller, never a field of the body', async () => {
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
    assert.equal((await scheduler.state(ReportScheduler)).pause?.by, 'ops');
    assert.equal(
      (await post('/jobs/ReportScheduler/pause', { reason: 'again', by: 'mallory' })).status,
      204,
    );
    assert.equal((await scheduler.state(ReportScheduler)).pause?.by, undefined);
    await post('/jobs/ReportScheduler/resume');
  });

  test.skipIf(IS_DIST)(
    '[scheduler-t184] a stream broken off while it waits for an event ends at once',
    async () => {
      const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
      const next = events.next();
      assert.equal(await Promise.race([next, pending(30)]), 'pending');
      const ended = await Promise.race([events.return?.(undefined), pending(200)]);
      testMatch.same(ended, { done: true, value: undefined });
      testMatch.same(await next, { done: true, value: undefined });
    },
  );

  test.skipIf(IS_DIST)('[scheduler-t185] a client that falls too far behind is ended', async () => {
    schedulerRunFeed.configure({ eventPollMs: 5, maxQueuedEvents: 1 });
    try {
      const events = schedulerRunFeed.events(undefined, 'ReportScheduler');
      // The first read gives the state; nothing is read after it.
      await events.next();
      for (let index = 0; index < 3; index++) {
        await api.trigger(Object.assign(new TriggerJobInput(), { job: 'ReportScheduler' }));
        await testTool.settle(30);
      }
      testMatch.same(await Promise.race([events.next(), pending(200)]), {
        done: true,
        value: undefined,
      });
    } finally {
      schedulerRunFeed.configure({ eventPollMs: 20 });
    }
  });

  test.skipIf(IS_DIST)('[scheduler-t214] a poll that comes while one runs is skipped', async () => {
    let reads = 0;
    let open = 0;
    let mostOpen = 0;
    const original = scheduler.commands.jobs.bind(scheduler.commands);
    const spy = vi.spyOn(scheduler.commands, 'jobs').mockImplementation(async () => {
      reads++;
      open++;
      mostOpen = Math.max(mostOpen, open);
      try {
        // A slow store: each read takes many ticks of the poll.
        await testTool.settle(60);
        return await original();
      } finally {
        open--;
      }
    });
    schedulerRunFeed.configure({ eventPollMs: 5 });
    const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
    try {
      const next = events.next();
      await testTool.settle(200);
      await events.return?.(undefined);
      await next;
      // The first read of the stream and the polls; never two polls at once.
      assert.equal(mostOpen <= 2, true, `most reads at once: ${String(mostOpen)}`);
      assert.equal(reads < 10, true, `reads: ${String(reads)}`);
    } finally {
      spy.mockRestore();
      schedulerRunFeed.configure({ eventPollMs: 20 });
    }
  });

  test.skipIf(IS_DIST)(
    '[scheduler-t388] a read that never answers does not end the polling',
    async () => {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
      let reads = 0;
      const spy = vi.spyOn(scheduler.commands, 'jobs').mockImplementation(() => {
        reads++;
        // The first read of the stream, then a poll that hangs.
        return reads === 2 ? new Promise(() => undefined) : Promise.resolve([]);
      });
      schedulerRunFeed.close();
      schedulerRunFeed.configure({ eventPollMs: 1_000 });
      const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
      try {
        const next = events.next();
        await vi.advanceTimersByTimeAsync(20_000);
        assert.ok(reads > 2, `reads: ${String(reads)}`);
        await events.return?.(undefined);
        await next;
      } finally {
        spy.mockRestore();
        vi.useRealTimers();
        schedulerRunFeed.configure({ eventPollMs: 20 });
      }
    },
  );

  test.skipIf(IS_DIST)(
    '[scheduler-t215] a stream over maxEventStreams is refused with 503 and Retry-After',
    async () => {
      schedulerRunFeed.configure({ eventPollMs: 20, maxEventStreams: 1 });
      // The HTTP streams of the tests above stay open on the server until its next keep-alive
      // write finds their clients gone; the drain's close ends them.
      schedulerRunFeed.close();
      const held = schedulerRunFeed.events(undefined, 'NoSuchJob');
      try {
        assert.throws(
          () => schedulerRunFeed.events(),
          (e: unknown) => e instanceof EventStreamLimitError,
        );
        const refused = await call('/events', { headers: { accept: 'text/event-stream' } });
        assert.equal(refused.status, 503);
        assert.equal(refused.headers.get('retry-after'), '5');
        testMatch.like(await refused.json(), {
          name: 'leyyo.scheduler.http.EventStreamLimitError',
          params: { maxEventStreams: 1, retryAfterSeconds: 5 },
        });
        await held.return?.(undefined);
        // A place is free again.
        const again = schedulerRunFeed.events(undefined, 'NoSuchJob');
        await again.return?.(undefined);
      } finally {
        await held.return?.(undefined);
        schedulerRunFeed.configure({ eventPollMs: 20 });
      }
    },
  );

  /** The feed on a store of one job, whose newest run the test sets. */
  const onRun = async (
    work: (set: (status: string, progress?: number) => void) => Promise<void>,
  ): Promise<void> => {
    const runId = `feed-${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
    let last: object = { runId, job: 'FeedJob', status: 'running' };
    const spy = vi
      .spyOn(scheduler.commands, 'jobs')
      .mockImplementation(() => Promise.resolve([{ job: 'FeedJob', last }] as never));
    schedulerRunFeed.close();
    schedulerRunFeed.configure({ eventPollMs: 100 });
    try {
      await work((status, progress) => {
        last = { runId, job: 'FeedJob', status, progress };
      });
    } finally {
      schedulerRunFeed.close();
      spy.mockRestore();
      schedulerRunFeed.configure({ eventPollMs: 20 });
    }
  };
  /** Reads a stream on, collecting `type status` of its events. */
  const collect = (events: AsyncIterable<SchedulerRunEvent>): string[] => {
    const got: string[] = [];
    void (async () => {
      for await (const event of events) {
        got.push(`${event.type} ${event.run.status}`);
      }
    })();
    return got;
  };

  test.skipIf(IS_DIST)(
    '[scheduler-t394] a client that opens takes no change from the open streams',
    async () => {
      await onRun(async (set) => {
        const first = collect(schedulerRunFeed.events());
        await testTool.settle(150);
        set('succeeded');
        const second = collect(schedulerRunFeed.events());
        await testTool.settle(300);
        testMatch.same(first, ['state running', 'finished succeeded']);
        // It has the change as its state; it is not told twice.
        testMatch.same(second, ['state succeeded']);
      });
    },
  );

  test.skipIf(IS_DIST)(
    '[scheduler-t395] nor from a client that connects again with its Last-Event-ID',
    async () => {
      await onRun(async (set) => {
        set('running', 1);
        const held = schedulerRunFeed.events();
        await held.next();
        set('running', 2);
        const { value } = (await held.next()) as { value: SchedulerRunEvent };
        await held.return?.(undefined);
        set('succeeded');
        const other = schedulerRunFeed.events();
        await other.next();
        const again = collect(schedulerRunFeed.events(value.id));
        await testTool.settle(300);
        testMatch.same(again, ['finished succeeded']);
      });
    },
  );

  test.skipIf(IS_DIST)(
    '[scheduler-t396] a client gets the changes after its state, a change back to it too',
    async () => {
      await onRun(async (set) => {
        set('running', 1);
        const got = collect(schedulerRunFeed.events());
        await testTool.settle(150);
        set('running', 2);
        await testTool.settle(150);
        set('running', 1);
        await testTool.settle(150);
        set('succeeded');
        await testTool.settle(150);
        testMatch.same(got, [
          'state running',
          'progressed running',
          'progressed running',
          'finished succeeded',
        ]);
      });
    },
  );

  test.skipIf(IS_DIST)(
    '[scheduler-t186] closing the feed (the drain) ends every stream',
    async () => {
      const events = schedulerRunFeed.events(undefined, 'NoSuchJob');
      const next = events.next();
      await testTool.settle(10);
      schedulerRunFeed.close();
      testMatch.same(await Promise.race([next, pending(200)]), { done: true, value: undefined });
    },
  );
});

describe('authorization', () => {
  afterEach(() => {
    isAllowed = true;
    asked.length = 0;
  });

  test('[scheduler-t187] without authorize the endpoints are never made', () => {
    assert.throws(
      () => httpSchedulerApi({} as Parameters<typeof httpSchedulerApi>[0]),
      testMatch.error({ code: 'leyyo.scheduler.http.no-authorize' }),
    );
  });

  test('[scheduler-t188] a refused caller gets 403 on every route and changes nothing', async () => {
    isAllowed = false;
    assert.equal((await post('/stop-all', { reason: 'mallory' })).status, 403);
    assert.equal((await scheduler.state(InvoiceScheduler)).isStopped, false);
    assert.equal((await post('/start-all', {})).status, 403);
    assert.equal((await post('/jobs/InvoiceScheduler/trigger', {})).status, 403);
    assert.equal((await post('/jobs/ReportScheduler/pause', { reason: 'x' })).status, 403);
    assert.equal((await scheduler.state(ReportScheduler)).isPaused, false);
    assert.equal((await call('/jobs')).status, 403);
    assert.equal((await call('/events')).status, 403);
  });

  test('[scheduler-t189] authorize sees the action and the job of the call', async () => {
    const before = (await scheduler.history(ReportScheduler, { limit: 100 })).pagination.total;
    isAllowed = false;
    assert.equal((await post('/jobs/ReportScheduler/trigger', {})).status, 403);
    testMatch.same(asked, [{ action: 'trigger', job: 'ReportScheduler', runId: undefined }]);
    await testTool.settle(30);
    assert.equal(
      (await scheduler.history(ReportScheduler, { limit: 100 })).pagination.total,
      before,
    );
  });
});
