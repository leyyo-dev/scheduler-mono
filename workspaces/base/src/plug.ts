import { container, DeveloperError, Token } from '@leyyo/core';

/**
 * Something the scheduler is plugged into (a SQL connection, a broker, an HTTP target), given as
 * its name in the pool of its kind, a DI token, or the object itself (`prv.6.3`).
 */
export type PlugRef<T> = string | Token<T> | T;

/** How a plug package finds and recognizes the objects of its kind. */
export interface PlugKind<T> {
  /** For errors: `SQL connection`, `broker`. */
  readonly kind: string;
  /** The object of a name in the pool of the kind (`sqls.find(name)`), or `undefined`. */
  find(name: string): T | undefined;
  /** Whether a value is an object of the kind. */
  is(value: unknown): value is T;
}

/** Resolves a `PlugRef` at start; plug packages call it from their `open()`. */
class PlugResolver {
  /**
   * The object a reference stands for.
   * @throws {DeveloperError} `leyyo.scheduler.plug-not-found` for a name without an object,
   * `leyyo.scheduler.plug-wrong-kind` for a token or an object of another kind.
   */
  resolve<T>(ref: PlugRef<T>, spec: PlugKind<T>): T {
    if (typeof ref === 'string') {
      const found = spec.find(ref);
      if (found === undefined) {
        throw new DeveloperError(
          'leyyo.scheduler.plug-not-found',
          `No ${spec.kind} is named "${ref}"; attach it before the application starts`,
          {
            kind: spec.kind,
            name: ref,
            hint: `A name is looked up in the pool of the ${spec.kind}s when the scheduler starts; only a connection created with that name is there.`,
            fix: `Create the ${spec.kind} with the name "${ref}" before the application starts, or pass the token or the object itself instead of the name.`,
          },
        );
      }
      return found;
    }
    const value: unknown = ref instanceof Token ? container.get(ref) : ref;
    if (!spec.is(value)) {
      throw new DeveloperError(
        'leyyo.scheduler.plug-wrong-kind',
        `The scheduler was given something that is not a ${spec.kind}`,
        {
          kind: spec.kind,
          ...(ref instanceof Token ? { token: ref.toString() } : {}),
          hint: `The scheduler uses this plug as a ${spec.kind}; a token or an object of another class cannot stand in for it.`,
          fix: `Pass the name of a ${spec.kind}, a DI token that resolves to one, or the ${spec.kind} itself.`,
        },
      );
    }
    return value;
  }
}

/** Resolves the plugs of the scheduler: `plugs.resolve(ref, { kind, find, is })`. */
export const plugs = new PlugResolver();
