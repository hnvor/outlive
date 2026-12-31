import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { propagation, trace } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import pg from 'pg';
import { openPostgres } from '../demo/postgres.js';
import { type Context, NotSent, StepFailed, Worker, type Workflow, decide, getRun, migrate, resolveStep, start } from '../src/index.js';

let db: Awaited<ReturnType<typeof openPostgres>>;
let pool: pg.Pool;
const spans = new InMemorySpanExporter();

before(async () => {
  trace.setGlobalTracerProvider(new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(spans)] }));
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  db = await openPostgres();
  pool = new pg.Pool({ connectionString: db.url });
  await Promise.all([migrate(pool), migrate(pool)]);
});
after(async () => { await pool.end(); await db.close(); });

let n = 0;
const flow = (run: (ctx: Context, input: any) => Promise<any>, version = 1): Workflow => ({ name: `flow-${++n}`, version, run });
const worker = (f: Workflow, opts = {}) => new Worker(pool, [f], { leaseMs: 5_000, onError: () => {}, ...opts });

/** Lets one worker run until nothing is ready, waiting out short retry delays. */
async function drain(f: Workflow, id: string) {
  const w = worker(f);
  for (let i = 0; i < 200; i++) {
    while (await w.runOnce());
    const run = (await getRun(pool, id))!;
    if (run.status !== 'queued') return run;
    await delay(10);
  }
  throw new Error('the run never settled');
}

test('a finished step is not executed again after an interruption', async () => {
  let calls = 0;
  const f = flow(async (ctx) => {
    const a = await ctx.step('a', () => ++calls);
    await ctx.sleep('nap', 30);
    return a + (await ctx.step('b', () => 10));
  });
  const run = await drain(f, await start(pool, f, null));
  assert.equal(run.status, 'done');
  assert.equal(run.result, 11);
  assert.equal(calls, 1);
});

test('two hundred runs and eight workers: every run is executed once', async () => {
  const seen: string[] = [];
  const f = flow(async (ctx) => ctx.step('work', () => { seen.push(ctx.runId); }));
  const ids = await Promise.all(Array.from({ length: 200 }, () => start(pool, f, null)));
  await Promise.all(Array.from({ length: 8 }, async () => { const w = worker(f); while (await w.runOnce()); }));
  assert.equal(seen.length, 200);
  assert.deepEqual([...seen].sort(), [...ids].sort());
});

test('a worker that comes back after losing its lease cannot write', async () => {
  let release!: () => void;
  const frozen = new Promise<void>((ok) => { release = ok; });
  let entered!: () => void;
  const inside = new Promise<void>((ok) => { entered = ok; });
  let first = true;
  const f = flow(async (ctx) => ctx.step('slow', async () => {
    if (!first) return 'from the new worker';
    first = false;
    entered();
    await frozen;
    return 'from the zombie';
  }));
  const id = await start(pool, f, null);
  const zombie = worker(f, { id: 'zombie' }).runOnce();
  await inside;
  // The zombie's heartbeat is every 1.7 s, so it does not notice this.
  await pool.query(`UPDATE runs SET lease_until = now() - interval '1 second' WHERE id = $1`, [id]);
  await worker(f, { id: 'fresh' }).runOnce();
  release();
  await zombie;
  const run = (await getRun(pool, id))!;
  assert.equal(run.result, 'from the new worker');
  assert.equal(run.lease_token, 2);
  const late = await pool.query(`SELECT 1 FROM events WHERE run_id = $1 AND actor = 'zombie' AND type IN ('step_done','run_done')`, [id]);
  assert.equal(late.rowCount, 0);
});

test('the heartbeat keeps a long step from being taken over', async () => {
  const f = flow(async (ctx) => ctx.step('long', () => delay(900)));
  const id = await start(pool, f, null);
  const long = worker(f, { leaseMs: 300 }).runOnce();
  await delay(600);
  assert.equal(await worker(f).runOnce(), false);
  await long;
  assert.equal((await getRun(pool, id))!.lease_token, 1);
});

test('an approval frees the worker, takes one answer and survives restarts', async () => {
  const f = flow(async (ctx) => ctx.approval('ok?', { cents: 500 }));
  const id = await start(pool, f, null);
  assert.equal((await drain(f, id)).status, 'waiting');
  assert.equal((await drain(f, id)).status, 'waiting');
  const answers = await Promise.all([decide(pool, id, 0, true, 'ann'), decide(pool, id, 0, false, 'bob')]);
  assert.deepEqual(answers.sort(), [false, true]);
  const run = await drain(f, id);
  assert.equal(run.status, 'done');
  assert.match((run.result as { by: string }).by, /ann|bob/);
});

test('a throwing step is retried, then its failure is replayed to the workflow', async () => {
  let calls = 0;
  const f = flow(async (ctx) => {
    let caught = '';
    try {
      await ctx.step('flaky', () => { calls++; throw new Error('boom'); }, { attempts: 3, backoffMs: 5 });
    } catch (e) {
      assert.ok(e instanceof StepFailed);
      caught = e.message;
    }
    await ctx.sleep('nap', 5);
    return caught;
  });
  const run = await drain(f, await start(pool, f, null));
  assert.equal(run.result, 'boom');
  assert.equal(calls, 3);
});

test('an unclear error in a "stop" step waits for a person, NotSent does not', async () => {
  let calls = 0;
  const f = flow(async (ctx) => ctx.step('email', () => {
    calls++;
    if (calls === 1) throw new NotSent('connection refused');
    if (calls === 2) throw new Error('timeout');
    return 'sent';
  }, { ifUncertain: 'stop', backoffMs: 5 }));
  const id = await start(pool, f, null);
  assert.equal((await drain(f, id)).status, 'needs_attention');
  assert.equal(calls, 2);
  assert.equal(await resolveStep(pool, id, 0, { happened: true, result: 'found in the log' }, 'ann'), true);
  assert.equal(await resolveStep(pool, id, 0, { happened: false }, 'bob'), false);
  assert.equal((await drain(f, id)).result, 'found in the log');
  assert.equal(calls, 2);
});

test('the budget is reserved before a call and settled after it', async () => {
  let calls = 0;
  const f = flow(async (ctx) => {
    for (let i = 0; i < 5; i++) await ctx.step('call', () => { calls++; return 30; }, { maxCost: 50, cost: (c) => c });
  });
  const run = await drain(f, await start(pool, f, null, { budget: 100 }));
  // 30 spent, 30 + 30 spent, and a third call could reach 110.
  assert.equal(run.status, 'failed');
  assert.match(run.error!, /BudgetExceeded/);
  assert.equal(calls, 2);
  assert.equal(run.spent, 60);
});

test('changed code is stopped instead of replaying the wrong results', async () => {
  let renamed = false;
  const f = flow(async (ctx) => {
    await ctx.step(renamed ? 'charge' : 'lookup', () => 1);
    await ctx.approval('ok?', null);
  });
  const id = await start(pool, f, null);
  await drain(f, id);
  renamed = true;
  await decide(pool, id, 1, true, 'ann');
  const run = await drain(f, id);
  assert.equal(run.status, 'failed');
  assert.match(run.error!, /NonDeterminism.*"lookup".*"charge"/);
});

test('a run is only taken by workers that have its version', async () => {
  const v1 = flow(async () => 'old');
  const v2 = { ...v1, version: 2, run: async () => 'new' };
  const id = await start(pool, v1, null);
  assert.equal(await worker(v2).runOnce(), false);
  assert.equal((await drain(v1, id)).result, 'old');
});

test('steps started in parallel are refused', async () => {
  const f = flow(async (ctx) => Promise.all([ctx.step('a', () => delay(20)), ctx.step('b', () => 1)]));
  const run = await drain(f, await start(pool, f, null));
  assert.equal(run.status, 'failed');
  assert.match(run.error!, /NonDeterminism/);
});

test('a workflow that swallows an interruption still cannot continue', async () => {
  let reached = false;
  const f = flow(async (ctx) => {
    try { await ctx.approval('ok?', null); } catch { /* bad habit */ }
    await ctx.step('after', () => { reached = true; });
  });
  const id = await start(pool, f, null);
  assert.equal((await drain(f, id)).status, 'waiting');
  assert.equal(reached, false);
});

test('a run that keeps killing its workers is failed', async () => {
  const f = flow(async () => 'fine');
  const id = await start(pool, f, null);
  await pool.query('UPDATE runs SET stalls = 5 WHERE id = $1', [id]);
  const run = await drain(f, id);
  assert.equal(run.status, 'failed');
  assert.match(run.error!, /5 times in a row/);
});

test('attempts by different workers join one trace', async () => {
  const f = flow(async (ctx) => { await ctx.step('a', () => 1); await ctx.approval('ok?', null); await ctx.step('b', () => 2); });
  spans.reset();
  const id = await start(pool, f, null);
  await drain(f, id);
  await decide(pool, id, 1, true, 'ann');
  await drain(f, id);
  const all = spans.getFinishedSpans();
  const root = all.find((s) => s.name === `run ${f.name}`)!;
  const joined = all.filter((s) => s.spanContext().traceId === root.spanContext().traceId);
  assert.deepEqual(joined.map((s) => s.name), [`run ${f.name}`, 'step a', `attempt ${f.name}`, 'step b', `attempt ${f.name}`]);
});
