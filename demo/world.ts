import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';

export interface Refund { key: string; order: string; cents: number; receipt: string }
export interface Email { run: string; to: string; text: string }

/**
 * The systems outside our database: a bank that deduplicates by idempotency key
 * and a mail server that does not. It lives in another process than the workers,
 * so killing a worker cannot undo what it already did here.
 */
export async function startWorld(latencyMs = 0) {
  const refunds: Refund[] = [];
  const emails: Email[] = [];
  let refundCalls = 0;

  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const data = JSON.parse(body || '{}');
    let answer: unknown;
    if (req.url === '/refund') {
      refundCalls++;
      const key = String(req.headers['idempotency-key']);
      let refund = refunds.find((r) => r.key === key);
      if (!refund) refunds.push(refund = { key, order: data.order, cents: data.cents, receipt: `R-${refunds.length + 1}` });
      answer = { receipt: refund.receipt };
    } else {
      emails.push({ run: data.run, to: data.to, text: data.text });
      answer = { accepted: true };
    }
    // The work is done, the caller does not know yet. This is where crashes hurt.
    await delay(latencyMs);
    res.setHeader('content-type', 'application/json').end(JSON.stringify(answer));
  });
  await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    refunds, emails,
    get refundCalls() { return refundCalls; },
    close: () => new Promise((ok) => { server.close(ok); server.closeAllConnections(); }),
  };
}
