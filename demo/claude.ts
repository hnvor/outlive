import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import type { Model } from '../src/index.js';

const SCHEMA = {
  type: 'object',
  properties: {
    type: { enum: ['tool', 'final'] },
    tool: { type: 'string', description: 'tool name, when type is "tool"' },
    args: { type: 'object', description: 'tool arguments, when type is "tool"' },
    text: { type: 'string', description: 'closing summary, when type is "final"' },
  },
  required: ['type'],
};

const PROTOCOL = `You do not run anything yourself. You answer with one JSON object that names the next action, and the
program around you performs it and adds its output to the conversation. All actions listed below are available.
Answer {"type":"tool","tool":<name>,"args":<object>} for an action, or {"type":"final","text":<summary>} only when
nothing is left to do. Write in English.`;

/**
 * A real model through an installed and signed-in Claude Code CLI. All of the
 * CLI's own tools are switched off: it only picks the next action, and the action
 * runs as a journaled step here. Cost is in millionths of a dollar.
 */
export function claudeModel(bin = process.env.CLAUDE_BIN ?? 'claude'): Model {
  return {
    async next({ system, messages, tools }, signal) {
      const list = Object.entries(tools).map(([name, t]) => `- ${name} ${t.args}: ${t.description}`).join('\n');
      const prompt = `Conversation so far, as JSON:\n${JSON.stringify(messages, null, 1)}\n\nChoose the single next action.`;
      const out = await exec(bin, [
        '-p', '--safe-mode', '--no-session-persistence', '--output-format', 'json', '--tools', '',
        '--model', process.env.CLAUDE_MODEL ?? 'haiku',
        '--system-prompt', `${system}\n\n${PROTOCOL}\n\nActions:\n${list}`,
        '--json-schema', JSON.stringify(SCHEMA),
      ], prompt, signal);
      const res = JSON.parse(out);
      const r = res.structured_output;
      if (res.is_error || !r) throw new Error(`the model gave no usable answer: ${String(res.result).slice(0, 200)}`);
      return {
        cost: Math.round((res.total_cost_usd ?? 0) * 1e6),
        reply: r.type === 'final'
          ? { type: 'final', text: String(r.text ?? '') }
          : { type: 'tool', tool: String(r.tool), args: r.args ?? {} },
      };
    },
  };
}

function exec(bin: string, args: string[], input: string, signal: AbortSignal): Promise<string> {
  return new Promise((ok, fail) => {
    const child = spawn(bin, args, { cwd: tmpdir(), signal, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => { out += d; });
    child.stderr.on('data', (d) => { err += d; });
    child.on('error', fail);
    child.on('close', (code) => (code === 0 ? ok(out) : fail(new Error(`claude exited with ${code}: ${(err || out).slice(0, 300)}`))));
    child.stdin.end(input);
  });
}
