import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { ROOT_CONTEXT, type Span, SpanStatusCode, propagation, trace } from '@opentelemetry/api';
import type { Pool } from 'pg';
import { Context, type Point } from './context.js';
import { Interrupted, NonDeterminism } from './errors.js';
import { type RunRow, claim, renew } from './store.js';

export interface Workflow<I = any, O = any> {
  name: string;
  /** Raise it when you add, remove or reorder steps. Old runs stay on the old code. */
  version: number;
  run(ctx: Context, input: I): Promise<O>;
}

export interface WorkerOptions {
  id?: string;
  /** A silent worker loses its run after this long. Default 10 000. */
  leaseMs?: number;
  pollMs?: number;
  /** Claims without a single finished step before the run is failed. Default 5. */
  maxStalls?: number;
  onPoint?: Point;
  onError?: (e: unknown) => void;
}

/** Executes one run at a time. Start several for parallelism. */
export class Worker {
  readonly id: string;
  private leaseMs: number;
  private pollMs: number;
  private maxStalls: number;
  private point: Point;
  private onError: (e: unknown) => void;
  private stopping = false;

  constructor(private pool: Pool, private flows: Workflow[], opts: WorkerOptions = {}) {
    this.id = opts.id ?? `worker-${randomUUID().slice(0, 8)}`;
    this.leaseMs = opts.leaseMs ?? 10_000;
    this.pollMs = opts.pollMs ?? 250;
    this.maxStalls = opts.maxStalls ?? 5;
    this.point = opts.onPoint ?? (() => {});
    this.onError = opts.onError ?? ((e) => console.error(`[${this.id}]`, e));
  }

  /** Works until `stop()` is called, then finishes the current run and resolves. */
  async start(): Promise<void> {
    while (!this.stopping) {
      let worked = false;
      try {
        worked = await this.runOnce();
      } catch (e) {
        this.onError(e); // the database is away; keep polling
      }
      if (!worked) await delay(this.pollMs);
    }
  }

  stop(): void { this.stopping = true; }

  /** Claims and executes one run. Returns false if nothing was ready. */
  async runOnce(): Promise<boolean> {
    const run = await claim(this.pool, this.id, this.flows, this.leaseMs);
    if (!run) return false;
    this.point('run claimed');

    const parent = propagation.extract(ROOT_CONTEXT, { traceparent: run.traceparent ?? undefined });
    const span = trace.getTracer('outlive').startSpan(`attempt ${run.workflow}`, {
      attributes: { 'outlive.run.id': run.id, 'outlive.worker': this.id, 'outlive.lease.token': run.lease_token },
    }, parent);
    const ctx = new Context(
      this.pool, { runId: run.id, worker: this.id, token: run.lease_token }, trace.getTracer('outlive'), this.point,
      trace.setSpan(parent, span),
    );
    const beat = setInterval(() => {
      renew(this.pool, ctx.lease, this.leaseMs).then(
        (ok) => { if (!ok) ctx.interrupt(new Interrupted('lease_lost')); },
        this.onError,
      );
    }, this.leaseMs / 3);

    try {
      await this.execute(ctx, run, span);
      if (ctx.interrupted) span.setAttribute('outlive.interrupted', ctx.interrupted.reason);
      if (ctx.interrupted?.reason === 'store_unavailable') this.onError(ctx.interrupted.cause);
    } catch (e) {
      if (!(e instanceof Interrupted)) throw e;
    } finally {
      clearInterval(beat);
      span.end();
    }
    return true;
  }

  private async execute(ctx: Context, run: RunRow, span: Span): Promise<void> {
    const flow = this.flows.find((f) => f.name === run.workflow && f.version === run.version)!;
    let result: unknown;
    try {
      if (run.stalls > this.maxStalls) {
        throw new Error(`workers stopped ${this.maxStalls} times in a row without finishing a step`);
      }
      result = await flow.run(ctx, run.input);
      if (ctx.interrupted) return;
      await ctx.write(async (db) => {
        const { rows } = await db.query<{ n: number }>('SELECT count(*)::int AS n FROM steps WHERE run_id = $1', [run.id]);
        if (rows[0]!.n !== ctx.stepsTaken) {
          throw new NonDeterminism(`the journal has ${rows[0]!.n} steps, but the code took ${ctx.stepsTaken}`);
        }
        await db.query(
          `UPDATE runs SET status = 'done', result = $2, finished_at = now(), lease_owner = NULL, lease_until = NULL WHERE id = $1`,
          [run.id, JSON.stringify(result ?? null)],
        );
        await ctx.log(db, 'run_done');
      });
      this.point('run finished');
    } catch (e) {
      if (ctx.interrupted) return;
      const message = e instanceof Error ? `${e.name}: ${e.message}` : String(e);
      span.setStatus({ code: SpanStatusCode.ERROR, message });
      await ctx.write(async (db) => {
        await db.query(
          `UPDATE runs SET status = 'failed', error = $2, finished_at = now(), lease_owner = NULL, lease_until = NULL WHERE id = $1`,
          [run.id, message],
        );
        await ctx.log(db, 'run_failed', null, message);
      });
    }
  }
}
