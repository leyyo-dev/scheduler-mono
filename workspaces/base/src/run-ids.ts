import { createHash, randomBytes } from 'node:crypto';

/** The namespace of the scheduler's name-based ids (UUID v5); fixed, never changed. */
const NAMESPACE = Buffer.from('5c1f2b7e9d4a4e0f8b3c6a1d2e7f9081', 'hex');

/** Formats 16 bytes as a UUID. */
const format = (bytes: Buffer): string => {
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
};
/**
 * The ids of runs: a scheduled or start run gets the same id on every pod (UUID v5 of the job and
 * its time or version), so the store lets one pod claim it; a manual run gets a new one (UUID v7).
 */
export interface RunIds {
  /** The id of the run of a job at the time of its pattern. */
  scheduled(job: string, scheduledAt: Date): string;
  /** The id of the start run of a job in one version of the application. */
  start(job: string, version: string): string;
  /** The id of the run that takes over a run whose pod died: the same on every pod. */
  takeover(runId: string): string;
  /**
   * The id of the claim of a timed change of a job (`JobChange`): the same on every pod, so one
   * pod applies it. A change planned again for another time gets another id.
   */
  change(job: string, changeId: string, at: Date): string;
  /** A new id, ordered by time. */
  manual(): string;
}

class RunIdsImpl implements RunIds {
  scheduled(job: string, scheduledAt: Date): string {
    return this._nameBased(`${job}@${scheduledAt.toISOString()}`);
  }

  start(job: string, version: string): string {
    return this._nameBased(`${job}@start:${version}`);
  }

  takeover(runId: string): string {
    return this._nameBased(`${runId}@takeover`);
  }

  change(job: string, changeId: string, at: Date): string {
    return this._nameBased(`${job}@change:${changeId}@${at.toISOString()}`);
  }

  manual(): string {
    const bytes = randomBytes(16);
    bytes.writeUIntBE(Date.now(), 0, 6);
    bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x70;
    bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
    return format(bytes);
  }

  private _nameBased(name: string): string {
    const hash = createHash('sha1').update(NAMESPACE).update(name, 'utf8').digest();
    const bytes = hash.subarray(0, 16);
    bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x50;
    bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
    return format(bytes);
  }
}

/** The ids of runs. */
export const runIds: RunIds = new RunIdsImpl();
