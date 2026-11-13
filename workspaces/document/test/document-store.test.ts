import { afterEach, describe, expect, it } from 'vitest';
import { documents } from '@leyyo/document';
import { DocumentMemory } from '@leyyo/document/testing';
import { schedulerStoreSuite } from '@leyyo/scheduler/testing';
import { documentSchedulerStore } from '@leyyo/scheduler-document';

afterEach(async () => {
  for (const store of documents.list()) {
    await store.close();
  }
  documents.$testReset();
});

let count = 0;
const memory = async (name?: string): Promise<DocumentMemory> => {
  count++;
  const store = DocumentMemory.create(name ?? `scheduler-${String(count)}`)
    .configure({})
    .attach();
  await store.connect();
  return store;
};

// The memory store of @leyyo/document answers every query, so the shared suite always runs.
schedulerStoreSuite(2, async () => {
  const store = documentSchedulerStore(await memory(), { shouldCreateCollections: true });
  await store.open();
  return store;
});

describe('[4.1] opening', () => {
  it('[4.1.1] the store is found by name', async () => {
    await memory('billing');
    const store = documentSchedulerStore('billing');
    await store.open();
    expect(store.name).toBe('document:billing');
  });

  it('[4.1.2] an unknown store name is a developer error', async () => {
    await expect(documentSchedulerStore('nope').open()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.scheduler.plug-not-found' }),
    );
  });

  it('[4.1.3] a function in place of the store is resolved at every use', async () => {
    let tenant = 'tenant-a';
    const store = documentSchedulerStore(() => tenant);
    // Nothing is resolved at start: the stores do not exist yet.
    await store.open();
    expect(store.name).toBe('document:(function)');
    await memory('tenant-a');
    await memory('tenant-b');
    await store.setControl('Job', { disabled: { at: new Date('2026-11-13T00:00:00.000Z') } });
    expect(await store.findControl('Job')).toBeDefined();
    tenant = 'tenant-b';
    expect(await store.findControl('Job')).toBeUndefined();
  });
});
