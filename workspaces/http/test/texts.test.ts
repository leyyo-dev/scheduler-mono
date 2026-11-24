import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { getFqn } from '@leyyo/core';
import { EventStreamLimitError, SchedulerRunEventTypeItems } from '@leyyo/scheduler-http';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[scheduler-t190] the event types are registered and every one has a text', () => {
    assert.equal(getFqn(SchedulerRunEventTypeItems), 'leyyo.scheduler.http.SchedulerRunEventType');
    const types = texts['leyyo.scheduler.http.SchedulerRunEventType'] ?? {};
    testMatch.same(Object.keys(types).sort(), [...SchedulerRunEventTypeItems].sort());
  });

  test('[scheduler-t216] every error class has a text', () => {
    const errors = texts['leyyo.scheduler.http.error'] ?? {};
    for (const cls of [EventStreamLimitError]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });
});
