import test from 'node:test';
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runBenchmark } from '../src/benchmark.js';
import { createEvent, createTracker, summarize, validateEvent } from '../src/index.js';
import { createServer } from '../src/server.js';
import { EventStore } from '../src/store.js';

const rates = { version: 'fixture', input: 1000000, cachedInput: 200000, output: 3000000 };
const event = overrides => createEvent({ project: 'p', task: 't', provider: 'mock', model: 'm', usage: { inputTokens: 10, outputTokens: 1 }, rates, ...overrides });

async function withStore(run) {
  const dir = await mkdtemp(join(tmpdir(), 'ieop-'));
  try { await run(new EventStore(join(dir, 'events')), join(dir, 'events')); }
  finally { await rm(dir, { recursive: true, force: true }); }
}

const benchmark = ({ tasks, estimate, cost, ...options }) => runBenchmark({
  manifest: { tasks: Array.from({ length: tasks }, (_, i) => ({ id: `t${i}` })), configurations: [{ id: 'c', estimatedMaxCost: estimate }] },
  execute: async () => { await new Promise(resolve => setTimeout(resolve, 1)); return { output: 1, cost }; },
  evaluate: () => true,
  ...options
});
const completed = run => run.results.filter(r => r.status === 'completed').length;

test('a write cut short loses only itself', () => withStore(async (store, path) => {
  const first = event({ executionId: 'a' }), second = event({ executionId: 'b' });
  await store.append(first);
  await store.recordOutcome('a', true);
  await appendFile(path, '{"id":"unfinis');
  await appendFile(path + '.outcomes', '{"executionId":"a","acc');
  assert.deepEqual((await store.list()).map(e => e.id), [first.id]);

  await store.append(second);
  await store.recordOutcome('b', false);
  assert.deepEqual((await store.list()).map(e => [e.id, e.accepted]), [[first.id, true], [second.id, false]]);
  assert.ok(!(await readFile(path, 'utf8')).includes('unfinis'));
}));

test('damage before the last record is reported, not skipped', () => withStore(async (store, path) => {
  await store.append(event());
  await appendFile(path, 'not json\n');
  await assert.rejects(store.list(), /Corrupt journal .* record 2/);
  await assert.rejects(store.append(event()), /Corrupt journal/);
}));

test('the store refuses prompts and other unknown fields', () => withStore(async store => {
  assert.throws(() => store.append({ ...event(), prompt: 'secret' }), /Unknown event fields: prompt/);
  const smuggled = event();
  smuggled.usage.text = 'secret';
  assert.throws(() => store.append(smuggled), /usage\.text/);
  assert.deepEqual(await store.list(), []);
}));

test('extra provider usage fields are dropped instead of failing a paid call', () => withStore(async store => {
  const tracker = createTracker({ record: e => store.append(e) });
  const usage = { inputTokens: 10, outputTokens: 1, serviceTier: 'default' };
  await tracker.track({ project: 'p', task: 't', provider: 'x', model: 'm', rates }, async () => ({ output: 'ok', usage }));
  assert.deepEqual((await store.list())[0].usage, { inputTokens: 10, outputTokens: 1 });
}));

test('key order does not matter for costs or repeated deliveries', () => withStore(async store => {
  const original = event();
  const reordered = Object.fromEntries(Object.entries(original).reverse());
  reordered.cost = Object.fromEntries(Object.entries(original.cost).reverse());
  validateEvent(reordered);
  await store.append(original);
  await store.append(reordered);
  assert.equal((await store.list()).length, 1);
  assert.throws(() => validateEvent({ ...original, cost: { ...original.cost, usd: 9 } }), /Cost does not match/);
  assert.throws(() => validateEvent({ ...original, cost: null }), /Cost does not match/);
}));

test('an attempt without an outcome keeps the one already recorded', () => {
  const rows = summarize([event({ executionId: 'e', accepted: true }), event({ executionId: 'e', status: 'failed' })]);
  assert.equal(rows[0].successes, 1);
});

test('decimal budgets are not lost to rounding', async () => {
  const run = await benchmark({ tasks: 3, estimate: .1, cost: .1, spendLimit: .3, concurrency: 1 });
  assert.equal(completed(run), 3);
  assert.equal(run.budgetExceeded, false);
});

test('tasks wait for running calls to release unused budget', async () => {
  assert.equal(completed(await benchmark({ tasks: 4, estimate: .6, cost: .1, spendLimit: 1, concurrency: 4 })), 4);
  const tooLarge = await benchmark({ tasks: 3, estimate: 2, cost: .1, spendLimit: 1, concurrency: 2 });
  assert.equal(completed(tooLarge), 0);
});

test('cancelling releases tasks that are waiting for budget', async () => {
  const controller = new AbortController();
  const run = await benchmark({
    tasks: 3, estimate: 1, spendLimit: 1, concurrency: 3, signal: controller.signal,
    execute: async () => { controller.abort(); return { output: 1, cost: 0 }; }
  });
  assert.deepEqual(run.results.map(r => r.status), ['completed', 'cancelled', 'cancelled']);
});

test('the API explains bad requests', () => withStore(async store => {
  const token = 'x'.repeat(24);
  const server = createServer({ store, token });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const post = async (path, body, authorization = `Bearer ${token}`) => {
    const response = await fetch(`http://127.0.0.1:${server.address().port}${path}`, { method: 'POST', headers: { authorization, connection: 'close' }, body });
    return [response.status, (await response.json()).error];
  };
  try {
    assert.deepEqual(await post('/api/outcomes', '{"executionId":"a","accepted":true}'), [400, 'Unknown execution']);
    assert.deepEqual(await post('/api/outcomes', 'null'), [400, 'Outcome requires executionId and boolean accepted']);
    assert.deepEqual(await post('/api/events', 'null'), [400, 'Event must be an object']);
    assert.deepEqual(await post('/api/events', JSON.stringify({ ...event(), prompt: 'x' })), [400, 'Unknown event fields: prompt']);
    for (const wrong of ['', 'Bearer', `Bearer ${token}x`]) assert.equal((await post('/api/events', '{}', wrong))[0], 401);
  } finally { await new Promise(resolve => server.close(resolve)); }
}));
