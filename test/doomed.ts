// A worker process that kills itself with SIGKILL at the Nth point it passes.
import pg from 'pg';
import { refundWorkflow, scriptedModel } from '../demo/refund.js';
import { Worker, getRun } from '../src/index.js';

const { DATABASE_URL, WORLD_URL, RUN_ID, KILL_AT, LEASE_MS } = process.env;
const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 3 });
const points: string[] = [];
const worker = new Worker(pool, [{ ...refundWorkflow(scriptedModel(), WORLD_URL!), name: `refund-${RUN_ID}` }], {
  id: 'doomed', leaseMs: Number(LEASE_MS), pollMs: 20,
  onPoint(name) {
    points.push(name);
    if (points.length === Number(KILL_AT)) process.kill(process.pid, 'SIGKILL');
  },
});
void worker.start();
while (!['done', 'failed', 'needs_attention'].includes((await getRun(pool, RUN_ID!))!.status)) {
  await new Promise((r) => setTimeout(r, 30));
}
worker.stop();
process.send!(points);
process.disconnect();
await pool.end();
