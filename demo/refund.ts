import { setTimeout as delay } from 'node:timers/promises';
import { type Model, type Tool, type Workflow, runAgent } from '../src/index.js';

const ORDERS: Record<string, { customer: string; item: string; cents: number }> = {
  'A-1001': { customer: 'ada@example.com', item: 'espresso machine', cents: 24_900 },
  'A-1002': { customer: 'lin@example.com', item: 'milk jug', cents: 1_900 },
};

const SYSTEM = `You are a support agent for a shop. Look the order up first, then refund its full price,
then send the customer one short email that quotes the refund receipt. After that, finish with a one-sentence summary.
Never repeat an action that already succeeded. If a person declines the refund, do not email; finish and say so.`;

async function post(url: string, body: unknown, signal: AbortSignal, headers: Record<string, string> = {}) {
  const res = await fetch(url, {
    method: 'POST', body: JSON.stringify(body), signal, headers: { 'content-type': 'application/json', ...headers },
  });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

const str = (v: unknown, name: string): string => {
  if (typeof v !== 'string' || !v) throw new Error(`${name} must be a string`);
  return v;
};

export function refundWorkflow(model: Model, worldUrl: string): Workflow<{ order: string; complaint: string }, string> {
  return {
    name: 'refund-agent',
    version: 1,
    run(ctx, input) {
      const tools: Record<string, Tool> = {
        lookup_order: {
          description: 'Find an order: customer, item and price in cents.',
          args: '{ order: string }',
          parse: (a) => ({ order: str(a.order, 'order') }),
          run: async ({ order }) => ORDERS[order] ?? { error: 'no such order' },
        },
        refund: {
          description: 'Return money to the customer. Returns a receipt.',
          args: '{ order: string, cents: integer }',
          parse(a) {
            const order = str(a.order, 'order');
            const price = ORDERS[order]?.cents;
            if (!Number.isInteger(a.cents) || (a.cents as number) <= 0) throw new Error('cents must be a positive integer');
            if (price === undefined || (a.cents as number) > price) throw new Error('the refund is larger than the order');
            return { order, cents: a.cents as number };
          },
          needsApproval: ({ cents }) => cents >= 5_000,
          // The bank deduplicates by key, so an uncertain attempt can simply be repeated.
          run: (args, io) => post(`${worldUrl}/refund`, args, io.signal, { 'idempotency-key': io.idempotencyKey }),
        },
        send_email: {
          description: 'Send an email to the customer.',
          args: '{ to: string, text: string }',
          parse: (a) => ({ to: str(a.to, 'to'), text: str(a.text, 'text') }),
          // The mail server has no such key. Nobody can tell a lost email from a lost answer.
          ifUncertain: 'stop',
          run: (args, io) => post(`${worldUrl}/email`, { ...args, run: ctx.runId }, io.signal),
        },
      };
      return runAgent(ctx, {
        model, tools, system: SYSTEM,
        task: `Order ${input.order}. The customer writes: ${input.complaint}`,
        maxCostPerTurn: 100_000,
      });
    },
  };
}

/** Plays the model's part without a network or an account. */
export function scriptedModel(latencyMs = 0): Model {
  return {
    async next({ messages }, signal) {
      await delay(latencyMs, undefined, { signal });
      const outputs = messages.flatMap((m) => (m.role === 'tool' ? [m] : []));
      const last = outputs.at(-1);
      const order = /Order (\S+)\./.exec((messages[0] as { text: string }).text)![1]!;
      const found = outputs[0]?.output as { customer: string; cents: number } | undefined;
      const cost = 1_200;
      if (!found) return { cost, reply: { type: 'tool', tool: 'lookup_order', args: { order } } };
      if (last!.tool === 'lookup_order') return { cost, reply: { type: 'tool', tool: 'refund', args: { order, cents: found.cents } } };
      if (last!.tool === 'refund') {
        const { receipt, error } = last!.output as { receipt?: string; error?: string };
        if (error) return { cost, reply: { type: 'final', text: `No refund for ${order}: ${error}.` } };
        return { cost, reply: { type: 'tool', tool: 'send_email', args: { to: found.customer, text: `Your refund is on its way, receipt ${receipt}.` } } };
      }
      return { cost, reply: { type: 'final', text: `Refunded order ${order} and emailed the customer.` } };
    },
  };
}
