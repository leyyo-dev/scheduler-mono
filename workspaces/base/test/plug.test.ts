import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { container, token } from '@leyyo/core';
import { plugs, type PlugKind } from '@leyyo/scheduler';

class Connection {
  constructor(readonly name: string) {}
}

const pool = new Map([['billing', new Connection('billing')]]);
const kind: PlugKind<Connection> = {
  kind: 'connection',
  find: (name) => pool.get(name),
  is: (value): value is Connection => value instanceof Connection,
};

describe('[3.1] plug references', () => {
  test('[3.1.1] a name is looked up in the pool of its kind', () => {
    assert.equal(plugs.resolve('billing', kind).name, 'billing');
  });

  test('[3.1.2] a token is read from the container', () => {
    const key = token<Connection>('test.scheduler.Connection');
    container.provide(key, { useValue: new Connection('from-token') });
    assert.equal(plugs.resolve(key, kind).name, 'from-token');
  });

  test('[3.1.3] an object is taken as it is', () => {
    const own = new Connection('own');
    assert.equal(plugs.resolve(own, kind), own);
  });

  test('[3.1.4] a missing name and an object of another kind are developer errors', () => {
    assert.throws(
      () => plugs.resolve('nope', kind),
      testMatch.error({ code: 'leyyo.scheduler.plug-not-found' }),
    );
    assert.throws(
      () => plugs.resolve({ name: 'fake' }, kind),
      testMatch.error({ code: 'leyyo.scheduler.plug-wrong-kind' }),
    );
  });
});

describe('[3.2] functions in place of a reference', () => {
  test('[3.2.1] a function is called at every use and may give a name, a token or an object', () => {
    let calls = 0;
    const later = new Connection('later');
    const factory = (): string | Connection => {
      calls++;
      return calls === 1 ? 'billing' : later;
    };
    assert.equal(plugs.isFactory(factory, kind), true);
    assert.equal(plugs.isFactory('billing', kind), false);
    assert.equal(plugs.resolve(factory, kind).name, 'billing');
    assert.equal(plugs.resolve(factory, kind), later);
    const key = token<Connection>('test.scheduler.LaterConnection');
    container.provide(key, { useValue: new Connection('later-token') });
    assert.equal(plugs.resolve(() => key, kind).name, 'later-token');
  });

  test('[3.2.2] a function that gives another kind or another function is a developer error', () => {
    assert.throws(
      () => plugs.resolve(() => ({ name: 'fake' }), kind),
      testMatch.error({ code: 'leyyo.scheduler.plug-wrong-kind' }),
    );
    assert.throws(
      () => plugs.resolve(() => () => 'billing', kind),
      testMatch.error({ code: 'leyyo.scheduler.plug-wrong-kind' }),
    );
  });
});
