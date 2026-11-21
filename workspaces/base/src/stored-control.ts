import type { JobChange, JobControl, JobPause, JobSwitch } from './run.ts';

/** A value as JSON gives it back: its times are ISO strings. */
export type StoredValue<T> = {
  readonly [K in keyof T]: T[K] extends Date | undefined ? string : T[K];
};

/** The parts of a control as a store keeps them in JSON: their times are ISO strings. */
export interface StoredControlParts {
  readonly pause?: StoredValue<JobPause> | undefined;
  readonly disabled?: StoredValue<JobSwitch> | undefined;
  readonly stopped?: StoredValue<JobSwitch> | undefined;
  readonly changes?: readonly StoredValue<JobChange>[] | undefined;
}
/** Turns the JSON parts of a stored control back into a `JobControl`, for every store. */
export interface StoredControlCodec {
  /** The control of the stored parts, with `Date`s; parts that are missing stay out. */
  fromStored(stored: StoredControlParts): JobControl;
}

class StoredControlCodecImpl implements StoredControlCodec {
  fromStored(stored: StoredControlParts): JobControl {
    const { pause, disabled, stopped, changes } = stored;
    return {
      ...(pause === undefined
        ? {}
        : {
            pause: {
              reason: pause.reason,
              at: new Date(pause.at),
              ...(pause.from === undefined ? {} : { from: new Date(pause.from) }),
              ...(pause.until === undefined ? {} : { until: new Date(pause.until) }),
              ...(pause.by === undefined ? {} : { by: pause.by }),
            },
          }),
      ...(disabled === undefined ? {} : { disabled: this._switch(disabled) }),
      ...(stopped === undefined ? {} : { stopped: this._switch(stopped) }),
      ...(changes === undefined || changes.length === 0
        ? {}
        : {
            changes: changes.map((c): JobChange => ({
              id: c.id,
              action: c.action,
              at: new Date(c.at),
              ...(c.reason === undefined ? {} : { reason: c.reason }),
              ...(c.by === undefined ? {} : { by: c.by }),
            })),
          }),
    };
  }

  private _switch(stored: StoredValue<JobSwitch>): JobSwitch {
    return {
      at: new Date(stored.at),
      ...(stored.reason === undefined ? {} : { reason: stored.reason }),
      ...(stored.by === undefined ? {} : { by: stored.by }),
    };
  }
}

/** Turns stored controls back into `JobControl`s: `storedControlCodec.fromStored(parts)`. */
export const storedControlCodec: StoredControlCodec = new StoredControlCodecImpl();
