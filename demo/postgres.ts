import { type StdioOptions, spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

/**
 * Uses DATABASE_URL if set, otherwise starts a throwaway real Postgres from the
 * binaries that the `embedded-postgres` package brings. It listens on localhost
 * only and is stopped with pg_ctl, which takes all of its processes down.
 */
export async function openPostgres(): Promise<{ url: string; close(): Promise<void> }> {
  if (process.env.DATABASE_URL) return { url: process.env.DATABASE_URL, close: async () => {} };
  const os = process.platform === 'win32' ? 'windows' : process.platform;
  const bin: { initdb: string; pg_ctl: string } = await import(`@embedded-postgres/${os}-${process.arch}`);
  const dir = await mkdtemp(join(tmpdir(), 'outlive-'));
  const data = join(dir, 'data');
  const port = await freePort();
  const sockets = process.platform === 'win32' ? '' : ` -k "${dir}"`;
  await exec(bin.initdb, ['-D', data, '-U', 'postgres', '-A', 'trust', '-E', 'UTF8', '--locale=C', '--no-sync']);
  await exec(bin.pg_ctl, ['-D', data, '-w', '-l', join(dir, 'log'), '-o', `-p ${port} -h 127.0.0.1${sockets}`, 'start']);
  return {
    url: `postgres://postgres@127.0.0.1:${port}/postgres`,
    close: async () => {
      await exec(bin.pg_ctl, ['-D', data, '-w', '-m', 'fast', 'stop']);
      await rm(dir, { recursive: true, force: true, maxRetries: 5 });
    },
  };
}

function exec(file: string, args: string[]): Promise<void> {
  // Pipes would be inherited by the server and keep this process alive.
  const stdio: StdioOptions = 'ignore';
  return new Promise((ok, fail) => {
    spawn(file, args, { stdio, windowsHide: true })
      .on('error', fail)
      .on('exit', (code) => (code === 0 ? ok() : fail(new Error(`${file} exited with ${code}`))));
  });
}

function freePort(): Promise<number> {
  return new Promise((ok) => {
    const s = createServer().listen(0, '127.0.0.1', () => {
      const { port } = s.address() as { port: number };
      s.close(() => ok(port));
    });
  });
}
