import { type Context as TraceContext, type Tracer, SpanStatusCode } from '@opentelemetry/api';
import type { Pool, PoolClient } from 'pg';
import { BudgetExceeded, Interrupted, NonDeterminism, NotSent, StepFailed } from './errors.js';
import { type Lease, type RunRow, type StepRow, event, fenced } from './store.js';

export interface StepOptions<T> {
  /**
   * What to do when a worker died (or the call threw) after the step started and
   * nobody knows whether its effect happened.
   *
   * `retry` (default): run it again. Correct for reads and for services that
   * deduplicate by `io.idempotencyKey`.
   * `stop`: never guess. The run waits in `needs_attention` for `resolveStep`.
   */
  ifUncertain?: 'retry' | 'stop';
  /** Attempts allowed when the function throws. Default 3. */
  attempts?: number;
  /** First retry delay, doubled each time. Default 500. */
  backoffMs?: number;
  /** Reserved from the run's budget before the call, in the same unit as `budget`. */
  maxCost?: number;
  /** Actual cost, settled after the call. Without it the reservation is kept. */
  cost?: (result: T) => number;
}

export interface StepIO {
  /** Same value on every attempt of this step, unique across runs. */
  idempotencyKey: string;
  /** Aborted when this worker loses the run. */
  signal: AbortSignal;
}

export interface Approval {
  approved: boolean;
  by: string;
}

/** Named moments between which a process can die. Used by the crash tests. */
export type Point = (name: string) => void;

const plain = (v: unknown): unknown => (v === undefined ? null : JSON.parse(JSON.stringify(v)));
const text = (e: unknown): string => (e instanceof Error ? e.message : String(e));

export class Context {
  private seq = 0;
  private busy = false;
  private stop = new AbortController();
  /** Set once this worker may no longer act on the run. */
  interrupted: Interrupted | undefined;

  constructor(
    private pool: Pool,
    readonly lease: Lease,
    private tracer: Tracer,
    private point: Point,
    private traceContext: TraceContext,
  ) {}

  get runId(): string { return this.lease.runId; }
  get stepsTaken(): number { return this.seq; }

  interrupt(reason: Interrupted): Interrupted {
    this.interrupted ??= reason;
    this.stop.abort(this.interrupted);
    return this.interrupted;
  }

  /** Runs `fn` once and records its result. On replay the recorded result is returned. */
  step<T>(name: string, fn: (io: StepIO) => Promise<T> | T, opts: StepOptions<T> = {}): Promise<T> {
    return this.exclusive(name, async (seq) => {
      const begun = await this.write((db, run) => this.begin(db, run, seq, name, opts));
      if (begun.suspend) throw this.interrupt(new Interrupted('suspended'));
      if (begun.row.status === 'done') return begun.row.result as T;
      if (begun.row.status === 'failed') throw new StepFailed(name, begun.row.error ?? 'failed');
      this.point(`${name}: started`);

      return this.tracer.startActiveSpan(`step ${name}`, {}, this.traceContext, async (span) => {
        span.setAttributes({ 'outlive.step.seq': seq, 'outlive.step.attempt': begun.row.attempt });
        try {
          let result: T;
          try {
            result = await fn({ idempotencyKey: `${this.runId}/${seq}`, signal: this.stop.signal });
          } catch (e) {
            span.recordException(e as Error);
            span.setStatus({ code: SpanStatusCode.ERROR });
            return await this.threw(seq, name, e, opts);
          }
          this.point(`${name}: effect done, not recorded`);
          const value = plain(result);
          const spent = opts.maxCost ? (opts.cost?.(result) ?? opts.maxCost) : 0;
          await this.write(async (db) => {
            await db.query(
              `UPDATE steps SET status = 'done', result = $3 WHERE run_id = $1 AND seq = $2`,
              [this.runId, seq, JSON.stringify(value)],
            );
            await db.query('UPDATE runs SET stalls = 0, spent = spent + $2 WHERE id = $1',
              [this.runId, Math.ceil(spent) - (opts.maxCost ?? 0)]);
            await this.log(db, 'step_done', seq, name);
          });
          this.point(`${name}: recorded`);
          return value as T;
        } finally {
          span.end();
        }
      });
    });
  }

  /**
   * Suspends the run until someone calls `decide`. No worker is held meanwhile.
   * `question` is what the person sees and is stored with the decision.
   */
  approval(name: string, question: unknown): Promise<Approval> {
    return this.exclusive(name, async (seq) => {
      const answer = await this.write(async (db) => {
        const row = await this.recorded(db, seq, name, 'approval');
        if (row?.status === 'done') return row.result as Approval;
        if (!row) {
          await db.query(
            `INSERT INTO steps (run_id, seq, name, kind, status, input) VALUES ($1,$2,$3,'approval','waiting',$4)`,
            [this.runId, seq, name, JSON.stringify(plain(question))],
          );
        }
        await this.release(db, 'waiting');
        await this.log(db, 'waiting_for_approval', seq, name);
        return undefined;
      });
      if (answer) return answer;
      this.point(`${name}: waiting`);
      throw this.interrupt(new Interrupted('suspended'));
    });
  }

  /** Suspends the run for `ms`, measured by the database clock. */
  sleep(name: string, ms: number): Promise<void> {
    return this.exclusive(name, async (seq) => {
      const awake = await this.write(async (db) => {
        const row = await this.recorded(db, seq, name, 'sleep');
        if (row?.status === 'done') return true;
        if (row) {
          // The run is only claimed again after wake_at, so the sleep is over.
          await db.query(`UPDATE steps SET status = 'done' WHERE run_id = $1 AND seq = $2`, [this.runId, seq]);
          return true;
        }
        await db.query(
          `INSERT INTO steps (run_id, seq, name, kind, status) VALUES ($1,$2,$3,'sleep','waiting')`,
          [this.runId, seq, name],
        );
        await this.release(db, 'queued', ms);
        await this.log(db, 'sleeping', seq, `${ms} ms`);
        return false;
      });
      if (!awake) throw this.interrupt(new Interrupted('suspended'));
    });
  }

  /** Every journal write goes through the fence. */
  async write<T>(fn: (db: PoolClient, run: RunRow) => Promise<T>): Promise<T> {
    try {
      return await fenced(this.pool, this.lease, fn);
    } catch (e) {
      if (e instanceof NonDeterminism || e instanceof BudgetExceeded) throw e;
      // If COMMIT itself failed we cannot know the outcome. Walk away: whoever
      // claims the run next reads the truth from the journal.
      throw this.interrupt(e instanceof Interrupted ? e : new Interrupted('store_unavailable', e));
    }
  }

  log(db: PoolClient, type: string, seq: number | null = null, detail: string | null = null) {
    return event(db, this.runId, this.lease.worker, this.lease.token, type, seq, detail);
  }

  private async exclusive<T>(name: string, fn: (seq: number) => Promise<T>): Promise<T> {
    // A workflow that swallowed an interruption must not get any further.
    if (this.interrupted) throw this.interrupted;
    if (this.busy) throw new NonDeterminism(`step "${name}" started while another step is running; await steps one by one`);
    this.busy = true;
    try {
      return await fn(this.seq++);
    } finally {
      this.busy = false;
    }
  }

  private async recorded(db: PoolClient, seq: number, name: string, kind: StepRow['kind']): Promise<StepRow | undefined> {
    const { rows } = await db.query<StepRow>('SELECT * FROM steps WHERE run_id = $1 AND seq = $2', [this.runId, seq]);
    const row = rows[0];
    if (row && (row.name !== name || row.kind !== kind)) {
      throw new NonDeterminism(`step ${seq} is ${row.kind} "${row.name}" in the journal, but the code asked for ${kind} "${name}"`);
    }
    return row;
  }

  private async begin<T>(
    db: PoolClient, run: RunRow, seq: number, name: string, opts: StepOptions<T>,
  ): Promise<{ row: StepRow; suspend?: boolean }> {
    const row = await this.recorded(db, seq, name, 'step');
    if (row?.status === 'done' || row?.status === 'failed') return { row };
    if (row?.status === 'started' && opts.ifUncertain === 'stop') {
      await this.holdForHuman(db, seq, name, 'the worker stopped before recording the outcome');
      return { row, suspend: true };
    }

    // A crashed attempt keeps its reservation: the provider may have billed it.
    const reserve = opts.maxCost ?? 0;
    if (run.budget !== null && run.spent + reserve > run.budget) {
      throw new BudgetExceeded(`"${name}" may cost ${reserve}, but only ${run.budget - run.spent} of ${run.budget} is left`);
    }
    await db.query('UPDATE runs SET spent = spent + $2 WHERE id = $1', [this.runId, reserve]);
    const { rows } = await db.query<StepRow>(
      `INSERT INTO steps (run_id, seq, name, kind, status, reserved) VALUES ($1,$2,$3,'step','started',$4)
       ON CONFLICT (run_id, seq) DO UPDATE
         SET status = 'started', attempt = steps.attempt + 1, reserved = steps.reserved + $4
       RETURNING *`,
      [this.runId, seq, name, reserve],
    );
    await this.log(db, 'step_started', seq, name);
    return { row: rows[0]! };
  }

  private async threw<T>(seq: number, name: string, e: unknown, opts: StepOptions<T>): Promise<never> {
    const message = text(e);
    if (opts.ifUncertain === 'stop' && !(e instanceof NotSent)) {
      // A timeout looks the same whether or not the other side did the work.
      await this.write((db) => this.holdForHuman(db, seq, name, message));
      throw this.interrupt(new Interrupted('suspended'));
    }
    const final = await this.write(async (db) => {
      const { rows } = await db.query<{ failures: number }>(
        `UPDATE steps SET failures = failures + 1, error = $3 WHERE run_id = $1 AND seq = $2 RETURNING failures`,
        [this.runId, seq, message],
      );
      const failures = rows[0]!.failures;
      const last = failures >= (opts.attempts ?? 3);
      await db.query('UPDATE steps SET status = $3 WHERE run_id = $1 AND seq = $2', [this.runId, seq, last ? 'failed' : 'retry']);
      await this.log(db, last ? 'step_failed' : 'step_retry', seq, `${name}: ${message}`);
      if (!last) await this.release(db, 'queued', (opts.backoffMs ?? 500) * 2 ** (failures - 1));
      return last;
    });
    if (final) throw new StepFailed(name, message);
    throw this.interrupt(new Interrupted('suspended'));
  }

  private async holdForHuman(db: PoolClient, seq: number, name: string, why: string) {
    await db.query(`UPDATE steps SET status = 'uncertain', error = $3 WHERE run_id = $1 AND seq = $2`, [this.runId, seq, why]);
    await this.release(db, 'needs_attention');
    await this.log(db, 'needs_attention', seq, `${name}: ${why}`);
  }

  private release(db: PoolClient, status: RunRow['status'], delayMs = 0) {
    return db.query(
      `UPDATE runs SET status = $2, lease_owner = NULL, lease_until = NULL, stalls = 0,
              wake_at = now() + $3 * interval '1 millisecond' WHERE id = $1`,
      [this.runId, status, delayMs],
    );
  }
}
