import { container, DeveloperError, Token } from '@leyyo/core';

/**
 * A function that gives the object a plug uses, called at every use instead of once at start: for
 * a connection attached while the application runs (one per tenant, made on demand). It may
 * return the object, its name or a token.
 */
export type PlugFactory<T> = () => string | Token<T> | T;

/**
 * Something the scheduler is plugged into (a SQL connection, a broker, an HTTP target), given as
 * its name in the pool of its kind, a DI token, or the object itself (`prv.6.3`), all resolved at
 * start; or a function (`PlugFactory`), resolved at every use.
 */
export type PlugRef<T> = string | Token<T> | T | PlugFactory<T>;

/** How a plug package finds and recognizes the objects of its kind. */
export interface PlugKind<T> {
  /** For errors: `SQL connection`, `broker`. */
  readonly kind: string;
  /** The object of a name in the pool of the kind (`sqls.find(name)`), or `undefined`. */
  find(name: string): T | undefined;
  /** Whether a value is an object of the kind. */
  is(value: unknown): value is T;
}
/**
 * Resolves a `PlugRef`: plug packages call it from their `open()` for a name, a token or an
 * object, and at every use for a function (`isFactory`).
 */
interface PlugResolver {
  /**
   * Whether the reference is a function, resolved at every use: the plug then resolves nothing at
   * start, and checks each object the function gives the first time it sees it.
   */
  isFactory<T>(ref: PlugRef<T>, spec: PlugKind<T>): ref is PlugFactory<T>;
  /**
   * The object a reference stands for; a function is called now, and what it gives is resolved
   * as a name, a token or an object.
   * @throws {DeveloperError} `leyyo.scheduler.plug-not-found` for a name without an object,
   * `leyyo.scheduler.plug-wrong-kind` for a token or an object of another kind, also when a
   * function gives one or gives another function.
   */
  resolve<T>(ref: PlugRef<T>, spec: PlugKind<T>): T;
}

class PlugResolverImpl implements PlugResolver {
  isFactory<T>(ref: PlugRef<T>, spec: PlugKind<T>): ref is PlugFactory<T> {
    return typeof ref === 'function' && !spec.is(ref);
  }

  resolve<T>(ref: PlugRef<T>, spec: PlugKind<T>): T {
    if (this.isFactory(ref, spec)) {
      const given = ref();
      if (typeof given === 'function' && !spec.is(given)) {
        return this._wrongKind(given, spec);
      }
      return this.resolve(given, spec);
    }
    if (typeof ref === 'string') {
      const found = spec.find(ref);
      if (found === undefined) {
        throw new DeveloperError(
          'leyyo.scheduler.plug-not-found',
          `No ${spec.kind} is named "${ref}"; attach it before the application starts`,
          {
            kind: spec.kind,
            name: ref,
            hint: `A name is looked up in the pool of the ${spec.kind}s when the plug is resolved (at start, or at every use when a function gives it); only a connection created with that name is there.`,
            fix: `Create the ${spec.kind} with the name "${ref}" before it is used, or pass the token or the object itself instead of the name.`,
          },
        );
      }
      return found;
    }
    const value: unknown = ref instanceof Token ? container.get(ref) : ref;
    if (!spec.is(value)) {
      return this._wrongKind(ref, spec);
    }
    return value;
  }

  private _wrongKind<T>(ref: unknown, spec: PlugKind<T>): never {
    throw new DeveloperError(
      'leyyo.scheduler.plug-wrong-kind',
      `The scheduler was given something that is not a ${spec.kind}`,
      {
        kind: spec.kind,
        ...(ref instanceof Token ? { token: ref.toString() } : {}),
        hint: `The scheduler uses this plug as a ${spec.kind}; a token or an object of another class cannot stand in for it.`,
        fix: `Pass the name of a ${spec.kind}, a DI token that resolves to one, the ${spec.kind} itself, or a function that gives one of them.`,
      },
    );
  }
}

/** Resolves the plugs of the scheduler: `plugs.resolve(ref, { kind, find, is })`. */
export const plugs: PlugResolver = new PlugResolverImpl();
