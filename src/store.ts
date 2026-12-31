import type { Pool, PoolClient } from 'pg';
import { Interrupted } from './errors.js';

export interface RunRow {
  id: string;
  workflow: string;
  version: number;
  input: unknown;
  status: 'queued' | 'running' | 'waiting' | 'needs_attention' | 'done' | 'failed';
  result: unknown;
  error: string | null;
  lease_owner: string | null;
  lease_token: number;
  stalls: number;
  budget: number | null;
  spent: number;
  traceparent: string | null;
}

export interface StepRow {
  seq: number;
  name: string;
  kind: 'step' | 'approval' | 'sleep';
  status: 'started' | 'retry' | 'uncertain' | 'waiting' | 'done' | 'failed';
  input: unknown;
  result: unknown;
  error: string | null;
  attempt: number;
  failures: number;
  reserved: number;
}

/** Proof of ownership. `token` grows by one on every claim of the run. */
export interface Lease {
  runId: string;
  worker: string;
  token: number;
}

export async function transaction<T>(pool: Pool, fn: (db: PoolClient) => Promise<T>): Promise<T> {
  const db = await pool.connect();
  let broken: Error | undefined;
  try {
    await db.query('BEGIN');
    const out = await fn(db);
    await db.query('COMMIT');
    return out;
  } catch (e) {
    await db.query('ROLLBACK').catch((err: Error) => { broken = err; });
    throw e;
  } finally {
    db.release(broken);
  }
}

/**
 * Runs `fn` in a transaction that holds the run's row lock, and only if the
 * lease is still current. This is the fence: a worker that slept through its
 * lease finds a higher token here and cannot write anything.
 */
export function fenced<T>(pool: Pool, lease: Lease, fn: (db: PoolClient, run: RunRow) => Promise<T>): Promise<T> {
  return transaction(pool, async (db) => {
    const { rows } = await db.query<RunRow>(
      `SELECT * FROM runs WHERE id = $1 AND lease_token = $2 AND status = 'running' FOR UPDATE`,
      [lease.runId, lease.token],
    );
    if (!rows[0]) throw new Interrupted('lease_lost');
    return fn(db, rows[0]);
  });
}

export function event(
  db: Pool | PoolClient, runId: string, actor: string, token: number | null,
  type: string, seq: number | null = null, detail: string | null = null,
) {
  return db.query(
    'INSERT INTO events (run_id, actor, token, type, seq, detail) VALUES ($1,$2,$3,$4,$5,$6)',
    [runId, actor, token, type, seq, detail],
  );
}

/**
 * Takes one run that is ready, or whose worker stopped renewing its lease.
 * SKIP LOCKED lets many workers poll without waiting for each other.
 */
export function claim(
  pool: Pool, worker: string, flows: { name: string; version: number }[], leaseMs: number,
): Promise<RunRow | undefined> {
  return transaction(pool, async (db) => {
    const { rows } = await db.query<RunRow & { taken_over: boolean }>(
      `WITH next AS (
         SELECT r.id, r.status = 'running' AS taken_over
         FROM runs r
         JOIN unnest($2::text[], $3::int[]) AS f(name, version)
           ON r.workflow = f.name AND r.version = f.version
         WHERE (r.status = 'queued' AND r.wake_at <= now())
            OR (r.status = 'running' AND r.lease_until < now())
         ORDER BY r.wake_at
         LIMIT 1
         FOR UPDATE OF r SKIP LOCKED
       )
       UPDATE runs SET
         status = 'running',
         lease_owner = $1,
         lease_token = lease_token + 1,
         lease_until = now() + $4 * interval '1 millisecond',
         stalls = stalls + 1
       FROM next WHERE runs.id = next.id
       RETURNING runs.*, next.taken_over`,
      [worker, flows.map((f) => f.name), flows.map((f) => f.version), leaseMs],
    );
    const run = rows[0];
    if (run) await event(db, run.id, worker, run.lease_token, run.taken_over ? 'taken_over' : 'claimed');
    return run;
  });
}

export async function renew(pool: Pool, lease: Lease, leaseMs: number): Promise<boolean> {
  const { rowCount } = await pool.query(
    `UPDATE runs SET lease_until = now() + $3 * interval '1 millisecond'
     WHERE id = $1 AND lease_token = $2 AND status = 'running'`,
    [lease.runId, lease.token, leaseMs],
  );
  return rowCount === 1;
}
