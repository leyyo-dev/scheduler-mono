import { describe, expect, it } from 'vitest';
import { getFqn } from '@leyyo/core';
import { SchedulerRunEventTypeItems } from '@leyyo/scheduler-http';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[3.1] en texts', () => {
  it('[3.1.1] the event types are registered and every one has a text', () => {
    expect(getFqn(SchedulerRunEventTypeItems)).toBe('leyyo.scheduler.http.SchedulerRunEventType');
    const types = texts['leyyo.scheduler.http.SchedulerRunEventType'] ?? {};
    expect(Object.keys(types).sort()).toEqual([...SchedulerRunEventTypeItems].sort());
  });
});
