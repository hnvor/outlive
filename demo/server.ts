import { type ChildProcess, fork } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { decide, migrate, resolveStep, start } from '../src/index.js';
import { openPostgres } from './postgres.js';
import { refundWorkflow, scriptedModel } from './refund.js';
import { startWorld } from './world.js';

const PORT = Number(process.env.PORT ?? 4600);
const RESTART_MS = 6_000;
const db = await openPostgres();
const pool = new pg.Pool({ connectionString: db.url });
pool.on('error', (e) => console.error(e.message));
await migrate(pool);
const world = await startWorld(1_500);
const page = await readFile(new URL('../../demo/page.html', import.meta.url));

const workers = new Map<string, ChildProcess | undefined>();
let closing = false;
function launch(id: string) {
  const child = fork(fileURLToPath(new URL('./worker.js', import.meta.url)), {
    env: { ...process.env, DATABASE_URL: db.url, WORLD_URL: world.url, WORKER_ID: id },
  });
  workers.set(id, child);
  child.once('exit', () => {
    workers.set(id, undefined);
    if (!closing) setTimeout(() => { if (!closing) launch(id); }, RESTART_MS);
  });
}
launch('worker-1');
launch('worker-2');

async function state() {
  const run = (await pool.query('SELECT * FROM runs ORDER BY created_at DESC LIMIT 1')).rows[0];
  const [steps, events] = run ? await Promise.all([
    pool.query('SELECT * FROM steps WHERE run_id = $1 ORDER BY seq', [run.id]),
    pool.query('SELECT * FROM events WHERE run_id = $1 ORDER BY id', [run.id]),
  ]) : [{ rows: [] }, { rows: [] }];
  return {
    workers: [...workers].map(([id, c]) => ({ id, pid: c?.pid ?? null })),
    run: run ?? null, steps: steps.rows, events: events.rows,
    refunds: world.refunds.filter((r) => run && r.key.startsWith(run.id)),
    emails: world.emails.filter((e) => e.run === run?.id),
  };
}

const actions: Record<string, (body: any) => Promise<unknown> | unknown> = {
  '/start': ({ order }) => start(pool, refundWorkflow(scriptedModel(), world.url),
    { order: order === 'A-1002' ? 'A-1002' : 'A-1001', complaint: 'It arrived broken.' }, { budget: 1_000_000 }),
  '/kill': ({ worker }) => workers.get(worker)?.kill('SIGKILL') ?? false,
  '/decide': ({ run, seq, approved }) => decide(pool, run, seq, approved === true, 'demo visitor'),
  '/resolve': ({ run, seq, happened }) => resolveStep(pool, run, seq,
    happened === true ? { happened: true, result: { accepted: true } } : { happened: false }, 'demo visitor'),
};

const server = createServer(async (req, res) => {
  const json = (code: number, body: unknown) =>
    res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }).end(JSON.stringify(body));
  try {
    // Other sites open in the same browser must not be able to reach this server.
    if (![`localhost:${PORT}`, `127.0.0.1:${PORT}`].includes(req.headers.host ?? '')) return json(403, { error: 'wrong host' });
    if (req.method === 'GET' && req.url === '/') return res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(page);
    if (req.method === 'GET' && req.url === '/state') return json(200, await state());
    const action = req.method === 'POST' && Object.hasOwn(actions, req.url!) ? actions[req.url!] : undefined;
    if (!action) return json(404, { error: 'not found' });
    if (req.headers['content-type'] !== 'application/json') return json(415, { error: 'send JSON' });
    let body = '';
    for await (const chunk of req) if ((body += chunk).length > 10_000) return json(413, { error: 'too large' });
    json(200, { result: await action(JSON.parse(body)) });
  } catch (e) {
    json(500, { error: (e as Error).message });
  }
});
server.listen(PORT, '127.0.0.1', () => {
  console.log(`Open http://localhost:${PORT} (model: ${process.env.MODEL === 'claude' ? 'Claude' : 'scripted'})`);
});

async function close() {
  if (closing) return;
  closing = true;
  server.close();
  server.closeAllConnections();
  for (const child of workers.values()) child?.kill('SIGKILL');
  await world.close();
  await pool.end();
  await db.close();
  process.exit();
}
process.on('SIGINT', close);
process.on('SIGTERM', close);
process.on('message', (m) => { if (m === 'close') void close(); });
