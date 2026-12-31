import { type ChildProcess, fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { openPostgres } from '../demo/postgres.js';
import { refundWorkflow, scriptedModel } from '../demo/refund.js';
import { startWorld } from '../demo/world.js';
import { Worker, decide, getRun, migrate, resolveStep } from '../src/index.js';

const LEASE_MS = 1_000;
const PARALLEL = 4;

export interface Outcome {
  point: string;
  status: string;
  refunds: number;
  emails: number;
  askedHuman: boolean;
}

/**
 * Runs the refund agent once to list every point it passes, then once per point:
 * kill the worker process there, let another worker take over, look at the damage.
 */
export async function crashEverywhere(): Promise<Outcome[]> {
  const db = await openPostgres();
  const pool = new pg.Pool({ connectionString: db.url });
  const world = await startWorld();
  try {
    await migrate(pool);
    const points = (await scenario(0)).points!;
    const outcomes: Outcome[] = [];
    let next = 0;
    await Promise.all(Array.from({ length: PARALLEL }, async () => {
      while (next < points.length) {
        const i = next++;
        outcomes[i] = { point: points[i]!, ...(await scenario(i + 1)).outcome };
      }
    }));
    return outcomes;
  } finally {
    await world.close();
    await pool.end();
    await db.close();
  }

  async function scenario(killAt: number) {
    // Each run gets its own workflow name, so parallel scenarios do not share workers.
    const { rows } = await pool.query<{ id: string }>(
      `WITH id AS (SELECT gen_random_uuid() AS id)
       INSERT INTO runs (id, workflow, version, input) SELECT id, 'refund-' || id, 1, $1 FROM id RETURNING id`,
      [JSON.stringify({ order: 'A-1001', complaint: 'It arrived broken.' })],
    );
    const id = rows[0]!.id;
    const child = fork(fileURLToPath(new URL('./doomed.js', import.meta.url)), {
      env: { ...process.env, DATABASE_URL: db.url, WORLD_URL: world.url, RUN_ID: id, KILL_AT: String(killAt), LEASE_MS: String(LEASE_MS) },
    });
    let points: string[] | undefined;
    child.on('message', (m) => { points = m as string[]; });
    const died = exited(child);

    const rescuer = new Worker(pool, [{ ...refundWorkflow(scriptedModel(), world.url), name: `refund-${id}` }],
      { id: 'rescuer', leaseMs: LEASE_MS, pollMs: 20 });
    const rescue = died.then(() => rescuer.start());

    let askedHuman = false;
    const deadline = Date.now() + 30_000;
    for (;;) {
      const run = (await getRun(pool, id))!;
      if (run.status === 'done' || run.status === 'failed') break;
      if (Date.now() > deadline) throw new Error(`stuck in ${run.status} after dying at point ${killAt}`);
      const open = await pool.query<{ seq: number; status: string }>(
        `SELECT seq, status FROM steps WHERE run_id = $1 AND status IN ('waiting','uncertain')`, [id]);
      const step = open.rows[0];
      if (step?.status === 'waiting') await decide(pool, id, step.seq, true, 'tester');
      if (step?.status === 'uncertain') {
        askedHuman = true;
        // Do what an operator would do: look into the mail server's log.
        const sent = world.emails.some((e) => e.run === id);
        await resolveStep(pool, id, step.seq, sent ? { happened: true, result: { accepted: true } } : { happened: false }, 'tester');
      }
      await delay(20);
    }
    await died;
    if (killAt && points) throw new Error(`the worker survived point ${killAt}`);
    rescuer.stop();
    await rescue;
    return {
      points,
      outcome: {
        status: (await getRun(pool, id))!.status,
        refunds: world.refunds.filter((r) => r.key.startsWith(id)).length,
        emails: world.emails.filter((e) => e.run === id).length,
        askedHuman,
      },
    };
  }
}

function exited(child: ChildProcess): Promise<void> {
  return new Promise((ok) => child.once('exit', () => ok()));
}
