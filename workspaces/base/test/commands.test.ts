import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { generateKeyPairSync } from 'node:crypto';
import { config, developerWarnings, hubSigning, logger, systemInfo } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import {
  BaseScheduler,
  InvalidChangeError,
  InvalidTimeError,
  memorySchedulerStore,
  JobRunCancelledError,
  RunNotActiveError,
  RunNotFoundError,
  Scheduler,
  scheduler,
  schedulers,
  SCHEDULER_COMMAND_CHANNELS,
  SCHEDULER_TARGETED_CHANNELS,
  type JobControlChanged,
  type RunRecord,
  type SchedulerContext,
  type SchedulerStore,
} from '@leyyo/scheduler';
import { ManualSchedulerProvider, schedulerTesting } from '@leyyo/scheduler/testing';

@Scheduler({ pattern: '0 3 * * *' })
class NightlyScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

@Scheduler({ pattern: '0 4 * * *', isEnabled: false })
class OffScheduler extends BaseScheduler {
  override run(): Promise<{ ok: boolean }> {
    return Promise.resolve({ ok: true });
  }
}

let reason: unknown;

/** Waits until its signal is aborted. */
@Scheduler()
class WaitingScheduler extends BaseScheduler {
  override async run(ctx: SchedulerContext): Promise<{ aborted: boolean }> {
    await new Promise<void>((resolve) => {
      ctx.signal.addEventListener('abort', () => {
        resolve();
      });
    });
    reason = ctx.signal.reason;
    return { aborted: ctx.signal.aborted };
  }
}

const start = async (): Promise<ManualSchedulerProvider> => {
  const fake = ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
  scheduler.mount({ jobs: [NightlyScheduler, OffScheduler, WaitingScheduler] });
  await scheduler.start();
  return fake;
};

let day = 1;
/** Makes the nightly job due on a new day and gives the record of that run. */
const tick = async (fake: ManualSchedulerProvider): Promise<RunRecord | undefined> => {
  day++;
  const at = new Date(Date.UTC(2026, 10, day, 0, 0, 0));
  fake.tick('NightlyScheduler', at);
  await testTool.settle(20);
  const { items } = await scheduler.history(NightlyScheduler, { limit: 100 });
  return items.find((r) => r.scheduledAt.getTime() === at.getTime());
};

const outcome = (record: RunRecord | undefined): string =>
  `${record?.status ?? 'none'}:${record?.skipReason ?? ''}`;

afterEach(() => {
  schedulerTesting.reset();
});

describe('commands from a transport', () => {
  test('[scheduler-t51] every command channel is consumed and runs its command', async () => {
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    const fake = await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;
    testMatch.same([...central.consumed.keys()].sort(), Object.values(ch).sort());

    const service = systemInfo.serviceName;
    assert.equal(
      await central.publish(ch.triggerJob, { service, job: 'NightlyScheduler', by: 'alice' }),
      1,
    );
    await testTool.settle(20);
    const manual = (await scheduler.history(NightlyScheduler)).items[0];
    testMatch.like(manual, { trigger: 'manual', status: 'success', triggeredBy: 'alice' });

    await central.publish(ch.pauseJob, { job: 'NightlyScheduler', reason: 'window' });
    assert.equal(outcome(await tick(fake)), 'skipped:paused');
    await central.publish(ch.resumeJob, { job: 'NightlyScheduler' });
    assert.equal(outcome(await tick(fake)), 'success:');

    await central.publish(ch.disableJob, { job: 'NightlyScheduler', reason: 'broken' });
    assert.equal(outcome(await tick(fake)), 'skipped:disabled');
    await central.publish(ch.enableJob, { job: 'NightlyScheduler' });
    assert.equal(outcome(await tick(fake)), 'success:');

    await central.publish(ch.stopAll, { service, reason: 'incident', by: 'ops' });
    assert.equal(outcome(await tick(fake)), 'skipped:stopped');
    assert.equal((await scheduler.state(WaitingScheduler)).isStopped, true);
    await central.publish(ch.startAll, { service });
    assert.equal(outcome(await tick(fake)), 'success:');

    const later = new Date(Date.now() + 3_600_000).toISOString();
    await central.publish(ch.scheduleChange, {
      job: 'NightlyScheduler',
      change: { id: 'c-1', action: 'deactivate', at: later },
    });
    testMatch.same(
      (await scheduler.state(NightlyScheduler)).changes.map((c) => c.id),
      ['c-1'],
    );
    await central.publish(ch.unscheduleChange, { job: 'NightlyScheduler', changeId: 'c-1' });
    testMatch.same((await scheduler.state(NightlyScheduler)).changes, []);

    const { runId } = await scheduler.commands.trigger('WaitingScheduler');
    await testTool.settle(20);
    await central.publish(ch.cancelRun, { runId, by: 'ops' });
    // The record is closed when the job returns, a few ticks after the command.
    const cancelled = await testTool.until(async () => {
      const state = await scheduler.commands.state('WaitingScheduler');
      return state.last?.status === 'cancelled' ? state : undefined;
    });
    testMatch.like(cancelled.last, { runId, status: 'cancelled', cancelledBy: 'ops' });

    await central.publish(ch.clearRun, { runId: 'no-such-run' });
  });

  test('[scheduler-t52] malformed commands and those of other services are dropped', async () => {
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;
    await central.publish(ch.triggerJob, { payload: 1 });
    await central.publish(ch.pauseJob, { job: 'NightlyScheduler' });
    await central.publish(ch.scheduleChange, { job: 'NightlyScheduler' });
    await central.publish(ch.triggerJob, { job: 'billing.OtherScheduler' });
    await central.publish(ch.cancelRun, { runId: 'no-such-run' });
    await central.publish(ch.pauseJob, 'not an object');
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, false);
    testMatch.same((await scheduler.history(NightlyScheduler)).items, []);
  });

  test('[scheduler-t53] the channels are consumed from start until the drain', async () => {
    const early = MemoryHub.create();
    scheduler.hook(early.transport());
    assert.equal(early.consumed.size, 0);
    await start();
    assert.equal(early.consumed.size, 11);
    const late = MemoryHub.create();
    scheduler.hook(late.transport());
    await testTool.settle(20);
    assert.equal(late.consumed.size, 11);
    await scheduler.drain();
    assert.equal(early.consumed.size, 0);
    assert.equal(late.consumed.size, 0);
  });

  test('[scheduler-t54] runCommand runs a command without a transport', async () => {
    await start();
    await scheduler.runCommand('scheduler.pause-job', { job: 'NightlyScheduler', reason: 'x' });
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, true);
  });

  test('[scheduler-t55] a trigger and a clear go to one pod, every other command to every pod', async () => {
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    await start();
    assert.equal(central.consumed.get('scheduler.trigger-job'), 'shared');
    assert.equal(central.consumed.get('scheduler.clear-run'), 'shared');
    const broadcast = [...central.consumed].filter(([, mode]) => mode === 'broadcast');
    testMatch.same(
      broadcast.map(([channel]) => channel).sort(),
      [
        'scheduler.cancel-run',
        'scheduler.disable-job',
        'scheduler.enable-job',
        'scheduler.pause-job',
        'scheduler.resume-job',
        'scheduler.schedule-change',
        'scheduler.start-all',
        'scheduler.stop-all',
        'scheduler.unschedule-change',
      ].sort(),
    );
  });

  test('[scheduler-t56] a command naming another service is skipped; one naming this service runs', async () => {
    const service = systemInfo.serviceName;
    assert.notEqual(service, undefined, 'the tests know their service name');
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    const fake = await start();
    const ch = SCHEDULER_COMMAND_CHANNELS;

    await central.publish(ch.stopAll, { service: 'billing-service', reason: 'not ours' });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
    assert.equal(outcome(await tick(fake)), 'success:');
    await central.publish(ch.stopAll, { service, reason: 'ours' });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, true);
    await central.publish(ch.startAll, { service: 'billing-service' });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, true);
    await central.publish(ch.startAll, { service });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);

    await central.publish(ch.pauseJob, {
      service: 'billing-service',
      job: 'NightlyScheduler',
      reason: 'x',
    });
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, false);
    await central.publish(ch.triggerJob, { service: 'billing-service', job: 'NightlyScheduler' });
    await testTool.settle(20);
    testMatch.same(
      (await scheduler.history(NightlyScheduler)).items.map((r) => r.trigger),
      ['schedule'],
    );

    const { runId } = await scheduler.commands.trigger('WaitingScheduler');
    await testTool.settle(20);
    await central.publish(ch.cancelRun, { service: 'billing-service', runId });
    assert.equal((await scheduler.state(WaitingScheduler)).last?.status, 'running');
    await central.publish(ch.cancelRun, { service, runId });
    // The record is closed when the job returns, a few ticks after the command.
    await testTool.until(
      async () => (await scheduler.state(WaitingScheduler)).last?.status === 'cancelled',
    );
  });

  test('[scheduler-t57] runCommand skips a command for another service, also one without a text service', async () => {
    await start();
    await scheduler.runCommand('scheduler.stop-all', { service: 'billing-service' });
    await scheduler.runCommand('scheduler.stop-all', { service: 42 });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
    // Without its service a stop-all would reach every service: dropped (9.1.9).
    await scheduler.runCommand('scheduler.stop-all', {});
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
    await scheduler.runCommand('scheduler.stop-all', { service: systemInfo.serviceName });
    assert.equal((await scheduler.state(NightlyScheduler)).isStopped, true);
  });

  test('[scheduler-t58] a command with malformed data is dropped, not rejected for redelivery', async () => {
    await start();
    await assert.doesNotReject(
      scheduler.runCommand('scheduler.pause-job', {
        job: 'NightlyScheduler',
        reason: 'x',
        until: 'tomorrow',
      }),
    );
    await assert.doesNotReject(
      scheduler.runCommand('scheduler.schedule-change', {
        job: 'NightlyScheduler',
        change: { id: 'c', action: 'explode', at: new Date().toISOString() },
      }),
    );
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, false);
  });

  test('[scheduler-t218] start-all from a transport passes its reason and its caller on', async () => {
    const central = MemoryHub.create();
    scheduler.hook(central.transport());
    await start();
    const service = systemInfo.serviceName;
    const ch = SCHEDULER_COMMAND_CHANNELS;
    const spy = vi.spyOn(scheduler.commands, 'startAll');
    try {
      await central.publish(ch.stopAll, { service, reason: 'incident', by: 'ops' });
      assert.equal(
        await central.publish(ch.startAll, { service, reason: 'incident over', by: 'ops' }),
        1,
      );
      testMatch.same(spy.mock.calls[0]?.[0], { reason: 'incident over', by: 'ops' });
      assert.equal((await scheduler.state(WaitingScheduler)).isStopped, false);
    } finally {
      spy.mockRestore();
    }
  });

  test('[scheduler-t219] start-all and enable keep their reason in the change, as stop-all and disable do', async () => {
    const changed: JobControlChanged[] = [];
    scheduler.hook({ controlChanged: (e) => void changed.push(e) });
    await start();
    await scheduler.commands.stopAll({ reason: 'incident', by: 'ops' });
    await scheduler.commands.startAll({ reason: 'incident over', by: 'ops' });
    await scheduler.commands.disable('NightlyScheduler', { reason: 'broken', by: 'ops' });
    await scheduler.commands.enable('NightlyScheduler', { reason: 'fixed', by: 'ops' });
    const of = (action: string, job: string): JobControlChanged | undefined =>
      changed.find((e) => e.action === action && e.job === job);
    testMatch.like(of('stopped', 'NightlyScheduler')?.control.stopped, {
      reason: 'incident',
      by: 'ops',
    });
    testMatch.like(of('started', 'NightlyScheduler'), { reason: 'incident over', by: 'ops' });
    testMatch.like(of('disabled', 'NightlyScheduler')?.control.disabled, {
      reason: 'broken',
      by: 'ops',
    });
    testMatch.like(of('enabled', 'NightlyScheduler'), { reason: 'fixed', by: 'ops' });
    await scheduler.commands.startAll();
    const bare = changed.filter((e) => e.action === 'started').at(-1);
    assert.equal(bare !== undefined && 'reason' in bare, false);
  });

  test('[scheduler-t59] stop-all, start-all and a trigger without a service are dropped on every path, with a warning', async () => {
    const lines = logger.$testCapture();
    try {
      const central = MemoryHub.create();
      scheduler.hook(central.transport());
      await start();
      const ch = SCHEDULER_COMMAND_CHANNELS;
      testMatch.same([...SCHEDULER_TARGETED_CHANNELS].sort(), [
        ch.startAll,
        ch.stopAll,
        ch.triggerJob,
      ]);
      await central.publish(ch.stopAll, {});
      await central.publish(ch.stopAll, { service: '' });
      await central.publish(ch.triggerJob, { job: 'NightlyScheduler' });
      await testTool.settle(20);
      assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
      testMatch.same((await scheduler.history(NightlyScheduler)).items, []);
      await central.publish(ch.stopAll, { service: systemInfo.serviceName });
      await central.publish(ch.startAll, {});
      assert.equal((await scheduler.state(NightlyScheduler)).isStopped, true);
      assert.equal(
        lines.filter((l) => l.message === 'scheduler command without its service dropped').length,
        4,
      );
      // A job command names its job: it needs no service.
      await central.publish(ch.pauseJob, { job: 'NightlyScheduler', reason: 'x' });
      assert.equal((await scheduler.state(NightlyScheduler)).isPaused, true);
    } finally {
      logger.$testReset();
    }
  });

  test('[scheduler-t60] with HUB_VERIFY_KEY only commands signed by the central application run', async () => {
    const pair = generateKeyPairSync('ed25519');
    const privateKey = pair.privateKey.export({ type: 'pkcs8', format: 'pem' });
    const publicKey = pair.publicKey.export({ type: 'spki', format: 'pem' });
    const lines = logger.$testCapture();
    try {
      config.load({
        sources: [testTool.source({ HUB_VERIFY_KEY: publicKey, HUB_REPORT_KEY: 'r'.repeat(32) })],
      });
      const central = MemoryHub.create();
      scheduler.hook(central.transport());
      await start();
      const ch = SCHEDULER_COMMAND_CHANNELS;
      const service = systemInfo.serviceName;
      const stop = { service, reason: 'incident' };
      // Unsigned, signed by a service with the report key, signed for another channel: dropped.
      await central.publish(ch.stopAll, stop);
      await central.publish(ch.stopAll, stop);
      await central.publish(ch.stopAll, await hubSigning.signReport(ch.stopAll, stop));
      await central.publish(
        ch.stopAll,
        await hubSigning.sign(ch.startAll, stop, { current: privateKey }),
      );
      assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
      // Signed by the central application: runs, without its signature; once.
      const signed = await hubSigning.sign(ch.stopAll, stop, { current: privateKey });
      await central.publish(ch.stopAll, signed);
      assert.equal((await scheduler.state(NightlyScheduler)).isStopped, true);
      await central.publish(
        ch.startAll,
        await hubSigning.sign(ch.startAll, { service }, { current: privateKey }),
      );
      await central.publish(ch.stopAll, signed);
      assert.equal((await scheduler.state(NightlyScheduler)).isStopped, false);
      await scheduler.runCommand(ch.pauseJob, { job: 'NightlyScheduler', reason: 'broker' });
      assert.equal((await scheduler.state(NightlyScheduler)).isPaused, false);
      testMatch.same(
        lines
          .filter((l) => l.message === 'a scheduler command without a valid signature is dropped')
          .map((l) => `${String(l.fields?.['channel'])}:${String(l.fields?.['reason'])}`),
        [
          'scheduler.stop-all:unsigned',
          'scheduler.stop-all:unknown-key',
          'scheduler.stop-all:bad-signature',
          'scheduler.stop-all:replayed',
          'scheduler.pause-job:unsigned',
        ],
      );
    } finally {
      logger.$testReset();
      hubSigning.$testReset();
      config.$testReset();
    }
  });

  /** Leaves the process without DEPLOY_ENV and NODE_ENV for one test; Vitest sets NODE_ENV=test. */
  const unstate = (): void => {
    const saved = { DEPLOY_ENV: process.env['DEPLOY_ENV'], NODE_ENV: process.env['NODE_ENV'] };
    onTestFinished(() => {
      for (const [key, value] of Object.entries(saved)) {
        if (value === undefined) {
          Reflect.deleteProperty(process.env, key);
        } else {
          process.env[key] = value;
        }
      }
    });
    Reflect.deleteProperty(process.env, 'DEPLOY_ENV');
    Reflect.deleteProperty(process.env, 'NODE_ENV');
  };

  const REFUSED_AT_START =
    'scheduler commands are refused: there is no hub key to check them in production';

  test('[scheduler-t282] an unstated environment is production: without a hub key every command is refused, said once at start', async () => {
    unstate();
    const lines = logger.$testCapture();
    try {
      // The memory store of the scheduler needs a reason outside development and test.
      config.load({ sources: [testTool.source({ SCHEDULER_MEMORY_REASON: 'a test' }, 'env')] });
      const central = MemoryHub.create();
      scheduler.hook(central.transport());
      await start();
      // A second transport after the start says nothing more.
      scheduler.hook(MemoryHub.create().transport());
      const ch = SCHEDULER_COMMAND_CHANNELS;
      await central.publish(ch.stopAll, { service: systemInfo.serviceName, reason: 'x' });
      await scheduler.runCommand(ch.pauseJob, { job: 'NightlyScheduler', reason: 'x' });
      const state = await scheduler.state(NightlyScheduler);
      assert.equal(state.isStopped, false);
      assert.equal(state.isPaused, false);
      assert.equal(lines.filter((l) => l.message === REFUSED_AT_START).length, 1);
      testMatch.same(
        lines
          .filter((l) => l.message === 'a scheduler command without a valid signature is dropped')
          .map((l) => `${String(l.fields?.['channel'])}:${String(l.fields?.['reason'])}`),
        ['scheduler.stop-all:unsigned', 'scheduler.pause-job:unsigned'],
      );
    } finally {
      logger.$testReset();
      config.$testReset();
    }
  });

  test('[scheduler-t283] in production an extension that takes commands is named at start; staging and a local run take commands again', async () => {
    const lines = logger.$testCapture();
    const startWith = async (values: Record<string, string>): Promise<boolean> => {
      config.load({
        sources: [testTool.source({ ...values, SCHEDULER_MEMORY_REASON: 'a test' }, 'env')],
      });
      ManualSchedulerProvider.create()
        .scheduler({
          heartbeatMs: 1_000,
          extensions: [{ name: 'commands', takesCommands: true, open: () => Promise.resolve() }],
        })
        .attach();
      scheduler.mount({ jobs: [NightlyScheduler] });
      await scheduler.start();
      await scheduler.runCommand(SCHEDULER_COMMAND_CHANNELS.pauseJob, {
        job: 'NightlyScheduler',
        reason: 'x',
      });
      const isPaused = (await scheduler.state(NightlyScheduler)).isPaused;
      schedulerTesting.reset();
      config.$testReset();
      return isPaused;
    };
    try {
      assert.equal(await startWith({ DEPLOY_ENV: 'production' }), false);
      assert.equal(lines.filter((l) => l.message === REFUSED_AT_START).length, 1);
      // An extension that takes no commands (the HTTP routes check their callers) says nothing.
      config.load({
        sources: [
          testTool.source({ DEPLOY_ENV: 'production', SCHEDULER_MEMORY_REASON: 'a test' }, 'env'),
        ],
      });
      ManualSchedulerProvider.create()
        .scheduler({ extensions: [{ name: 'routes', open: () => Promise.resolve() }] })
        .attach();
      scheduler.mount({ jobs: [NightlyScheduler] });
      await scheduler.start();
      schedulerTesting.reset();
      config.$testReset();
      assert.equal(lines.filter((l) => l.message === REFUSED_AT_START).length, 1);
      assert.equal(await startWith({ DEPLOY_ENV: 'staging' }), true);
      assert.equal(await startWith({ DEPLOY_ENV: 'production', IS_LOCAL: 'true' }), true);
      assert.equal(lines.filter((l) => l.message === REFUSED_AT_START).length, 1);
    } finally {
      logger.$testReset();
      hubSigning.$testReset();
      config.$testReset();
    }
  });
});

describe('timed changes', () => {
  test('[scheduler-t61] a deactivation and an activation take effect at their times', async () => {
    const changed: JobControlChanged[] = [];
    scheduler.hook({ controlChanged: (e) => void changed.push(e) });
    const fake = await start();
    const now = Date.now();
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'off',
      action: 'deactivate',
      at: new Date(now + 60).toISOString(),
      reason: 'night window',
      by: 'panel',
    });
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'on',
      action: 'activate',
      at: new Date(now + 160).toISOString(),
    });
    assert.equal(outcome(await tick(fake)), 'success:');
    await testTool.settle(80);
    assert.equal(outcome(await tick(fake)), 'skipped:paused');
    const paused = await scheduler.state(NightlyScheduler);
    testMatch.like(paused.pause, { reason: 'night window', by: 'panel' });
    testMatch.same(
      paused.changes.map((c) => c.id),
      ['on'],
    );
    await testTool.settle(100);
    assert.equal(outcome(await tick(fake)), 'success:');
    testMatch.same((await scheduler.state(NightlyScheduler)).changes, []);
    testMatch.same(
      changed.filter((e) => e.action === 'applied').map((e) => e.changeId),
      ['off', 'on'],
    );
  });

  test('[scheduler-t62] a pause with a later from holds only from then', async () => {
    const fake = await start();
    await scheduler.commands.pause('NightlyScheduler', {
      reason: 'later',
      from: new Date(Date.now() + 60).toISOString(),
    });
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, false);
    assert.equal(outcome(await tick(fake)), 'success:');
    await testTool.settle(80);
    assert.equal(outcome(await tick(fake)), 'skipped:paused');
  });

  test('[scheduler-t63] invalid times and changes are refused', async () => {
    await start();
    await assert.rejects(
      scheduler.commands.pause('NightlyScheduler', { reason: 'x', until: 'tomorrow' }),
      InvalidTimeError,
    );
    await assert.rejects(
      scheduler.commands.schedule('NightlyScheduler', { id: 'c', action: 'activate', at: 'x' }),
      InvalidTimeError,
    );
    await assert.rejects(
      scheduler.commands.schedule('NightlyScheduler', {
        id: 'c',
        action: 'explode' as 'activate',
        at: new Date().toISOString(),
      }),
      InvalidChangeError,
    );
    await assert.rejects(
      scheduler.commands.schedule('NightlyScheduler', {
        id: '',
        action: 'activate',
        at: new Date().toISOString(),
      }),
      InvalidChangeError,
    );
  });

  test('[scheduler-t64] a due change another pod claimed takes effect here without being written or announced', async () => {
    const memory = memorySchedulerStore();
    // Every claim of a change is lost, as when another pod claimed it first.
    const store: SchedulerStore = {
      name: 'lost-claims',
      open: () => memory.open(),
      claim: (r, o) => memory.claim(r, o),
      update: (r) => memory.update(r),
      findRun: (id) => memory.findRun(id),
      listRuns: (job, page) => memory.listRuns(job, page),
      findControl: (job) => memory.findControl(job),
      setControl: (job, control) => memory.setControl(job, control),
      claimChange: () => Promise.resolve(false),
      purge: (before) => memory.purge(before),
    };
    const changed: JobControlChanged[] = [];
    scheduler.hook({ controlChanged: (e) => void changed.push(e) });
    schedulers.attach('main', store);
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.start();
    await scheduler.commands.schedule('NightlyScheduler', {
      id: 'off',
      action: 'deactivate',
      at: new Date(Date.now() + 30).toISOString(),
    });
    await testTool.settle(50);
    assert.equal((await scheduler.state(NightlyScheduler)).isPaused, true);
    await testTool.settle(20);
    testMatch.same(
      changed.map((e) => e.action),
      ['scheduled'],
    );
    const kept = await memory.findControl('NightlyScheduler');
    assert.equal(kept?.pause, undefined);
    testMatch.same(
      kept?.changes?.map((c) => c.id),
      ['off'],
    );
  });
});

describe('cancel', () => {
  test('[scheduler-t65] cancel aborts the signal and the run ends cancelled', async () => {
    await start();
    const run = scheduler.trigger(WaitingScheduler, { by: 'alice' });
    await testTool.settle(20);
    await scheduler.commands.cancel(run.runId, { reason: 'too slow', by: 'ops' });
    const record = await run.finished;
    testMatch.like(record, {
      status: 'cancelled',
      triggeredBy: 'alice',
      cancelledBy: 'ops',
    });
    await testTool.settle(20);
    assert.ok(reason instanceof JobRunCancelledError);
    assert.equal((await scheduler.state(WaitingScheduler)).last?.status, 'cancelled');
  });

  test('[scheduler-t66] an unknown run and a finished one cannot be cancelled', async () => {
    await start();
    await assert.rejects(scheduler.commands.cancel('no-such-run'), RunNotFoundError);
    const done = await schedulerTesting.run(NightlyScheduler);
    await assert.rejects(scheduler.commands.cancel(done.runId), RunNotActiveError);
  });
});

describe('the remote switch and the code', () => {
  test('[scheduler-t67] disable skips the runs of an enabled job until enable', async () => {
    const fake = await start();
    await scheduler.commands.disable('NightlyScheduler', { reason: 'broken', by: 'ops' });
    const state = await scheduler.commands.state('NightlyScheduler');
    testMatch.like(state, { isEnabled: true, isDisabled: true });
    testMatch.like(state.disabled, { reason: 'broken', by: 'ops' });
    assert.equal(outcome(await tick(fake)), 'skipped:disabled');
    await scheduler.commands.enable('NightlyScheduler');
    assert.equal(outcome(await tick(fake)), 'success:');
  });

  test('[scheduler-t68] enable does not turn on a job the code disables', async () => {
    const fake = await start();
    assert.equal(fake.jobs.has('OffScheduler'), false);
    await scheduler.commands.enable('OffScheduler', { by: 'ops' });
    const state = await scheduler.commands.state('OffScheduler');
    testMatch.like(state, { isEnabled: false, isDisabled: false });
    assert.equal(fake.jobs.has('OffScheduler'), false);
  });

  test('[scheduler-t69] jobs lists every job with its state', async () => {
    await start();
    const jobs = await scheduler.commands.jobs();
    testMatch.same(jobs.map((j) => j.job).sort(), [
      'NightlyScheduler',
      'OffScheduler',
      'WaitingScheduler',
    ]);
  });
});

describe('memory store outside development and test', () => {
  test('[scheduler-t347] the memory store is a developer warning in development and test, refused elsewhere without a reason', async () => {
    const startIn = async (
      environment: string,
      env: Record<string, string> = {},
      reason?: string,
    ): Promise<void> => {
      config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env }, 'env')] });
      try {
        schedulers.attachMemory('main', reason === undefined ? {} : { memory: { reason } });
        ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
        scheduler.mount({ jobs: [NightlyScheduler] });
        await scheduler.start();
      } finally {
        schedulerTesting.reset();
        config.$testReset();
      }
    };
    const warned = vi.spyOn(developerWarnings, 'warn');
    try {
      await startIn('development');
      await startIn('test');
      testMatch.same(
        warned.mock.calls.map((c) => c[0]).filter((k) => k.startsWith('leyyo.scheduler.memory')),
        ['leyyo.scheduler.memory', 'leyyo.scheduler.memory'],
      );
      for (const environment of ['staging', 'production']) {
        await assert.rejects(
          startIn(environment),
          testMatch.error({ code: 'leyyo.scheduler.memory-refused' }),
        );
      }
      warned.mockClear();
      await startIn('production', {}, 'a single pod');
      await startIn('staging', { SCHEDULER_MEMORY_REASON: 'a preview deploy' });
      testMatch.same(
        warned.mock.calls.map((c) => [c[0], c[2]?.['reason']]),
        [
          ['leyyo.scheduler.memory.exception', 'a single pod'],
          ['leyyo.scheduler.memory.exception', 'a preview deploy'],
        ],
      );
    } finally {
      warned.mockRestore();
      config.$testReset();
    }
  });

  test('[scheduler-t376] an empty reason of the option never hides the variable: the memory store runs and is logged once with the reason of the variable', async () => {
    onTestFinished(() => {
      schedulerTesting.reset();
      config.$testReset();
    });
    const warned = vi.spyOn(developerWarnings, 'warn');
    onTestFinished(() => {
      warned.mockRestore();
    });
    config.load({
      sources: [
        testTool.source(
          { DEPLOY_ENV: 'production', SCHEDULER_MEMORY_REASON: 'a preview deploy' },
          'env',
        ),
      ],
    });
    schedulers.attachMemory('main', { memory: { reason: ' ' } });
    ManualSchedulerProvider.create().scheduler({ heartbeatMs: 1_000 }).attach();
    scheduler.mount({ jobs: [NightlyScheduler] });
    await scheduler.start();
    assert.deepEqual(
      warned.mock.calls
        .filter((c) => c[0] === 'leyyo.scheduler.memory.exception')
        .map((c) => c[2]?.['reason']),
      ['a preview deploy'],
    );
  });

  test('[scheduler-t377] a scheduler never started checks its memory store at its first use: a run by hand is refused without a reason and nothing kept, logged once with one', async () => {
    onTestFinished(() => {
      schedulerTesting.reset();
      config.$testReset();
    });
    const warned = vi.spyOn(developerWarnings, 'warn');
    onTestFinished(() => {
      warned.mockRestore();
    });
    const logged = (): unknown[] =>
      warned.mock.calls
        .filter((c) => c[0] === 'leyyo.scheduler.memory.exception')
        .map((c) => c[2]?.['reason']);
    const refused = testMatch.error({ code: 'leyyo.scheduler.memory-refused' });
    config.load({ sources: [testTool.source({ DEPLOY_ENV: 'production' }, 'env')] });
    // No SchedulerHost, no scheduler.start(): the first use opens the store, and the open checks.
    const bare = schedulers.attachMemory();
    await assert.rejects(schedulerTesting.run(NightlyScheduler), refused);
    await assert.rejects(scheduler.state(NightlyScheduler), refused);
    const kept = await bare.listRuns('NightlyScheduler', { limit: 10, offset: 0 });
    assert.deepEqual(kept.items, [], 'nothing is kept');
    assert.deepEqual(logged(), []);

    schedulerTesting.reset();
    schedulers.attachMemory('main', { memory: { reason: 'one pod' } });
    assert.equal((await schedulerTesting.run(NightlyScheduler)).status, 'success');
    assert.equal((await schedulerTesting.run(NightlyScheduler)).status, 'success');
    assert.equal((await scheduler.history(NightlyScheduler)).items.length, 2);
    assert.deepEqual(logged(), ['one pod']);
  });

  test('[scheduler-t352] without a loaded config the memory reason is read from the config sources as they are, and its absence is the refusal', () => {
    vi.stubEnv('DEPLOY_ENV', 'production');
    onTestFinished(() => {
      vi.unstubAllEnvs();
      schedulerTesting.reset();
    });
    assert.equal(config.isLoaded, false);
    schedulers.attachMemory('main');
    assert.throws(
      () => {
        schedulers.open('main');
      },
      testMatch.error({ code: 'leyyo.scheduler.memory-refused' }),
    );
    // The sources the config would load from, not loaded: `peek` reads them as they are.
    config.useSources(testTool.source({ SCHEDULER_MEMORY_REASON: 'an example run' }, 'env'));
    onTestFinished(() => {
      config.$testReset();
    });
    assert.equal(config.isLoaded, false);
    const warned = vi.spyOn(developerWarnings, 'warn');
    onTestFinished(() => {
      warned.mockRestore();
    });
    schedulers.open('main');
    testMatch.same(
      warned.mock.calls.map((c) => [c[0], c[2]?.['reason']]),
      [['leyyo.scheduler.memory.exception', 'an example run']],
    );
  });

  test('[scheduler-t350] schedulers keep their stores by name: main by default, a memory main when none, a taken name refused', () => {
    const memory = schedulers.get();
    assert.equal(memory.name, 'memory');
    assert.equal(schedulers.get(), memory);
    testMatch.same(schedulers.names, ['main']);
    assert.throws(
      () => schedulers.attachMemory(),
      testMatch.error({ code: 'leyyo.scheduler.name-taken' }),
    );
    assert.throws(
      () => schedulers.get('audit'),
      testMatch.error({ code: 'leyyo.scheduler.unknown-store' }),
    );
    assert.throws(
      () => schedulers.attachMemory('Audit'),
      testMatch.error({ code: 'leyyo.scheduler.invalid-name' }),
    );
    const audit = schedulers.attach('audit', memorySchedulerStore());
    assert.equal(schedulers.find('audit'), audit);
  });
});
