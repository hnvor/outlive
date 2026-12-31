// One worker process of the demo. The server starts two and lets you kill them.
import pg from 'pg';
import { Worker } from '../src/index.js';
import { claudeModel } from './claude.js';
import { refundWorkflow, scriptedModel } from './refund.js';

const { DATABASE_URL, WORLD_URL, WORKER_ID, MODEL } = process.env;
const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 3 });
pool.on('error', (e) => console.error(e.message));
process.on('disconnect', () => process.exit());

const model = MODEL === 'claude' ? claudeModel() : scriptedModel(1_500);
await new Worker(pool, [refundWorkflow(model, WORLD_URL!)], { id: WORKER_ID, leaseMs: 3_000 }).start();
