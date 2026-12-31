import type { Context, StepIO } from './context.js';
import { StepFailed } from './errors.js';

export type Message =
  | { role: 'user'; text: string }
  | { role: 'assistant'; reply: Reply }
  | { role: 'tool'; tool: string; output: unknown };

export type Reply =
  | { type: 'final'; text: string }
  | { type: 'tool'; tool: string; args: Record<string, unknown> };

export interface Model {
  next(req: { system: string; messages: Message[]; tools: Record<string, Tool> }, signal: AbortSignal):
    Promise<{ reply: Reply; cost: number }>;
}

export interface Tool {
  description: string;
  /** Shown to the model, e.g. `{ order: string, cents: number }`. */
  args: string;
  /** Checks what the model produced. A thrown message goes back to the model. */
  parse(args: Record<string, unknown>): any;
  run(args: any, io: StepIO): Promise<unknown>;
  ifUncertain?: 'retry' | 'stop';
  needsApproval?(args: any): boolean;
}

export interface AgentOptions {
  model: Model;
  tools: Record<string, Tool>;
  system: string;
  task: string;
  maxTurns?: number;
  maxCostPerTurn?: number;
}

/**
 * A tool-calling loop where every model reply and every tool call is a step.
 *
 * Replies are journaled before they are acted on, so a restart continues the
 * same conversation instead of asking the model again and getting another plan.
 * It also means the arguments a person approved are the ones that are executed.
 */
export async function runAgent(ctx: Context, o: AgentOptions): Promise<string> {
  const messages: Message[] = [{ role: 'user', text: o.task }];
  for (let turn = 1; turn <= (o.maxTurns ?? 12); turn++) {
    const { reply } = await ctx.step(
      'model',
      (io) => o.model.next({ system: o.system, messages, tools: o.tools }, io.signal),
      { maxCost: o.maxCostPerTurn, cost: (r) => r.cost },
    );
    messages.push({ role: 'assistant', reply });
    if (reply.type === 'final') return reply.text;
    messages.push({ role: 'tool', tool: reply.tool, output: await callTool(ctx, o.tools, reply) });
  }
  throw new Error('the agent ran out of turns');
}

async function callTool(ctx: Context, tools: Record<string, Tool>, call: { tool: string; args: Record<string, unknown> }) {
  const tool = Object.hasOwn(tools, call.tool) ? tools[call.tool] : undefined;
  if (!tool) return { error: `unknown tool "${call.tool}"` };
  let args: unknown;
  try {
    args = tool.parse(call.args);
  } catch (e) {
    return { error: `invalid arguments: ${(e as Error).message}` };
  }
  if (tool.needsApproval?.(args)) {
    const answer = await ctx.approval(`approve ${call.tool}`, { tool: call.tool, args });
    if (!answer.approved) return { error: 'a person declined this action' };
  }
  try {
    return await ctx.step(call.tool, (io) => tool.run(args, io), { ifUncertain: tool.ifUncertain });
  } catch (e) {
    if (e instanceof StepFailed) return { error: e.message };
    throw e;
  }
}
