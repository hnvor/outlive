import type { Pool } from 'pg';

const DDL = `
CREATE TABLE IF NOT EXISTS runs (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow     text NOT NULL,
  version      int  NOT NULL,
  input        jsonb NOT NULL,
  status       text NOT NULL DEFAULT 'queued'
               CHECK (status IN ('queued','running','waiting','needs_attention','done','failed')),
  result       jsonb,
  error        text,
  lease_owner  text,
  lease_token  int  NOT NULL DEFAULT 0,
  lease_until  timestamptz,
  wake_at      timestamptz NOT NULL DEFAULT now(),
  stalls       int  NOT NULL DEFAULT 0,
  budget       int,
  spent        int  NOT NULL DEFAULT 0,
  traceparent  text,
  created_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz
);
CREATE INDEX IF NOT EXISTS runs_ready   ON runs (wake_at)     WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS runs_expired ON runs (lease_until) WHERE status = 'running';

CREATE TABLE IF NOT EXISTS steps (
  run_id    uuid NOT NULL REFERENCES runs ON DELETE CASCADE,
  seq       int  NOT NULL,
  name      text NOT NULL,
  kind      text NOT NULL CHECK (kind IN ('step','approval','sleep')),
  status    text NOT NULL CHECK (status IN ('started','retry','uncertain','waiting','done','failed')),
  input     jsonb,
  result    jsonb,
  error     text,
  attempt   int  NOT NULL DEFAULT 1,
  failures  int  NOT NULL DEFAULT 0,
  reserved  int  NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS events (
  id      bigserial PRIMARY KEY,
  run_id  uuid NOT NULL REFERENCES runs ON DELETE CASCADE,
  at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  actor   text NOT NULL,
  token   int,
  type    text NOT NULL,
  seq     int,
  detail  text
);
CREATE INDEX IF NOT EXISTS events_run ON events (run_id, id);
`;

/** Creates the tables. Safe to call from several processes at once. */
export async function migrate(pool: Pool): Promise<void> {
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    await db.query("SELECT pg_advisory_xact_lock(hashtext('outlive.migrate'))");
    await db.query(DDL);
    await db.query('COMMIT');
  } catch (e) {
    await db.query('ROLLBACK').catch(() => {});
    throw e;
  } finally {
    db.release();
  }
}
