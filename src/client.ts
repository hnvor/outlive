import { context, propagation, trace } from '@opentelemetry/api';
import type { Pool } from 'pg';
import { type RunRow, event, transaction } from './store.js';
import type { Workflow } from './worker.js';

/** Queues a run. The version is pinned: only workers that have it will take the run. */
export async function start<I>(
  pool: Pool, flow: Workflow<I, any>, input: I, opts: { budget?: number } = {},
): Promise<string> {
  // The root span is stored with the run, so attempts on different machines join one trace.
  const span = trace.getTracer('outlive').startSpan(`run ${flow.name}`);
  const carrier: { traceparent?: string } = {};
  propagation.inject(trace.setSpan(context.active(), span), carrier);
  span.end();
  return transaction(pool, async (db) => {
    const { rows } = await db.query<{ id: string }>(
      'INSERT INTO runs (workflow, version, input, budget, traceparent) VALUES ($1,$2,$3,$4,$5) RETURNING id',
      [flow.name, flow.version, JSON.stringify(input ?? null), opts.budget ?? null, carrier.traceparent ?? null],
    );
    const id = rows[0]!.id;
    await event(db, id, 'client', null, 'queued');
    return id;
  });
}

export async function getRun(pool: Pool, id: string): Promise<RunRow | undefined> {
  return (await pool.query<RunRow>('SELECT * FROM runs WHERE id = $1', [id])).rows[0];
}

/** Answers an approval. Returns false if it was already answered. */
export function decide(pool: Pool, runId: string, seq: number, approved: boolean, by: string): Promise<boolean> {
  return wake(pool, runId, seq, 'waiting', by, approved ? 'approved' : 'declined',
    `UPDATE steps SET status = 'done', result = $3 WHERE run_id = $1 AND seq = $2 AND kind = 'approval'`,
    JSON.stringify({ approved, by }));
}

/**
 * Settles a step whose outcome was unknown, after a person looked at the other
 * system. `happened: true` records `result` as the step's result; `false` runs it again.
 */
export function resolveStep(
  pool: Pool, runId: string, seq: number,
  outcome: { happened: true; result?: unknown } | { happened: false }, by: string,
): Promise<boolean> {
  return outcome.happened
    ? wake(pool, runId, seq, 'uncertain', by, 'resolved_happened',
      `UPDATE steps SET status = 'done', result = $3 WHERE run_id = $1 AND seq = $2`, JSON.stringify(outcome.result ?? null))
    : wake(pool, runId, seq, 'uncertain', by, 'resolved_not_happened',
      `UPDATE steps SET status = 'retry', error = $3 WHERE run_id = $1 AND seq = $2`, null);
}

function wake(
  pool: Pool, runId: string, seq: number, expected: 'waiting' | 'uncertain',
  by: string, type: string, sql: string, value: string | null,
): Promise<boolean> {
  return transaction(pool, async (db) => {
    // Same lock order as the workers: the run first, then its steps.
    const runStatus = expected === 'waiting' ? 'waiting' : 'needs_attention';
    const run = await db.query('SELECT 1 FROM runs WHERE id = $1 AND status = $2 FOR UPDATE', [runId, runStatus]);
    if (!run.rowCount) return false;
    const { rowCount } = await db.query(`${sql} AND status = '${expected}'`, [runId, seq, value]);
    if (!rowCount) return false;
    await db.query(`UPDATE runs SET status = 'queued', wake_at = now() WHERE id = $1`, [runId]);
    await event(db, runId, by, null, type, seq);
    return true;
  });
}
