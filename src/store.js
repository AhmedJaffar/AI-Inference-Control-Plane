import { appendFile, mkdir, readFile, truncate } from 'node:fs/promises';
import { dirname } from 'node:path';
import { manifestHash } from './benchmark.js';
import { assertMetadataOnly, validateEvent } from './index.js';

/**
 * Read a JSONL journal. Every complete write ends in a newline, so text after the last
 * newline is a write that was cut short (a crash or a full disk) and was never confirmed.
 */
async function readJournal(path) {
  let data;
  try { data = await readFile(path); }
  catch (error) { if (error.code === 'ENOENT') return { records: [], end: 0, torn: false }; throw error; }
  const end = data.lastIndexOf(0x0a) + 1;
  const records = data.subarray(0, end).toString('utf8').split('\n').filter(Boolean).map((line, index) => {
    try { return JSON.parse(line); }
    catch (cause) { throw new Error(`Corrupt journal ${path}, record ${index + 1}`, { cause }); }
  });
  return { records, end, torn: end < data.length };
}

async function appendRecord(path, journal, record) {
  // Otherwise the new record would be glued to the unfinished one and lost with it.
  if (journal.torn) await truncate(path, journal.end);
  await appendFile(path, JSON.stringify(record) + '\n', { mode: 0o600 });
}

export class EventStore {
  constructor(path) { this.path = path; this.tail = Promise.resolve(); }

  /** Run one operation at a time; a failure is reported to its caller and does not block the next. */
  #enqueue(operation) {
    const result = this.tail.then(operation);
    this.tail = result.catch(() => {});
    return result;
  }

  list() {
    return this.#enqueue(async () => {
      const events = (await readJournal(this.path)).records.map(validateEvent);
      const outcomes = (await readJournal(this.path + '.outcomes')).records;
      const latest = new Map(outcomes.map(o => [o.executionId, o.accepted]));
      return events.map(e => latest.has(e.executionId) ? { ...e, accepted: latest.get(e.executionId) } : e);
    });
  }

  recordOutcome(executionId, accepted) {
    if (typeof executionId !== 'string' || typeof accepted !== 'boolean') throw new TypeError('Outcome requires executionId and boolean accepted');
    return this.#enqueue(async () => {
      const { records } = await readJournal(this.path);
      if (!records.some(e => e.executionId === executionId)) throw new TypeError('Unknown execution');
      const path = this.path + '.outcomes';
      await appendRecord(path, await readJournal(path), { executionId, accepted, timestamp: new Date().toISOString() });
    });
  }

  append(event) {
    assertMetadataOnly(validateEvent(event));
    // Snapshot now, so later changes by the caller cannot alter what is stored.
    const stored = JSON.parse(JSON.stringify(event));
    return this.#enqueue(async () => {
      const journal = await readJournal(this.path);
      const duplicate = journal.records.find(e => e.id === stored.id);
      if (duplicate) {
        if (manifestHash(duplicate) !== manifestHash(stored)) throw new Error('Conflicting event ID');
        return;
      }
      const attempts = journal.records.filter(e => e.executionId === stored.executionId);
      if (attempts.some(e => ['project', 'task', 'provider', 'model'].some(k => e[k] !== stored[k]))) throw new Error('Execution attribution/configuration cannot change');
      await mkdir(dirname(this.path), { recursive: true });
      await appendRecord(this.path, journal, stored);
    });
  }
}
