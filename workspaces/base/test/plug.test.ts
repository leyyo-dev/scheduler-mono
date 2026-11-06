import { describe, expect, it } from 'vitest';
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
  it('[3.1.1] a name is looked up in the pool of its kind', () => {
    expect(plugs.resolve('billing', kind).name).toBe('billing');
  });

  it('[3.1.2] a token is read from the container', () => {
    const key = token<Connection>('test.scheduler.Connection');
    container.provide(key, { useValue: new Connection('from-token') });
    expect(plugs.resolve(key, kind).name).toBe('from-token');
  });

  it('[3.1.3] an object is taken as it is', () => {
    const own = new Connection('own');
    expect(plugs.resolve(own, kind)).toBe(own);
  });

  it('[3.1.4] a missing name and an object of another kind are developer errors', () => {
    expect(() => plugs.resolve('nope', kind)).toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-not-found' }),
    );
    expect(() => plugs.resolve({ name: 'fake' }, kind)).toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-wrong-kind' }),
    );
  });
});
