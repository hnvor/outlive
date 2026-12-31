# outlive

[![test](https://github.com/hnvor/outlive/actions/workflows/test.yml/badge.svg)](https://github.com/hnvor/outlive/actions/workflows/test.yml)

AI agent runs that outlive the process they run in. TypeScript and plain Postgres.

An agent looks up an order, refunds it and emails the customer. Its process is killed halfway.
Another worker continues from the last recorded step: the customer gets one refund and one email,
and the model is not asked to plan everything again.

![A worker was killed while sending an email; the run waits for a person to say whether it was sent](docs/demo.png)

## Try it

Node.js 20.11 or newer. No Docker and no account: a temporary real Postgres is started for you.

```
npm install
npm run demo
```

Open http://localhost:4600, start a refund and kill the busy worker whenever you like. By default the
model's part is scripted. With [Claude Code](https://claude.com/claude-code) installed and signed in,
`MODEL=claude npm run demo` uses a real model and spends your usage limits.

## The evidence

`npm test` runs the refund agent once to list every point between two operations where a process can die,
then once per point: it kills the worker with SIGKILL there and lets another one take over.
There are 25 such points, and every run ends with one refund and one email.
See the [crash matrix](docs/crash-matrix.md), regenerated with `npm run matrix`.

In two of the 25, both around the email, the engine stops and asks a person. The test answers the way an
operator would, by looking at the mail server's log. That stop is deliberate, see below.

The other tests cover a worker that wakes up after losing its lease, 200 runs shared by eight workers,
competing approvals, budgets, retries, changed code and tracing.

## How it works

```ts
const flow: Workflow = {
  name: 'refund', version: 1,
  async run(ctx, { order, cents }) {
    const ok = await ctx.approval('refund?', { order, cents });          // no worker is held while waiting
    if (!ok.approved) return 'declined';
    const { receipt } = await ctx.step('refund', (io) =>
      bank.refund(order, cents, { idempotencyKey: io.idempotencyKey })); // safe to repeat
    await ctx.step('email', () => mail.send(order, receipt), { ifUncertain: 'stop' }); // not safe to repeat
    return receipt;
  },
};
```

The workflow function is replayed from the top after every interruption. Finished steps return their
recorded result instead of running again. `runAgent` builds a tool-calling loop on this: each model reply
and each tool call is a step.

| File | Job |
|---|---|
| [`src/store.ts`](src/store.ts) | claiming runs, leases, the fence |
| [`src/context.ts`](src/context.ts) | steps, approvals, sleeps, budget |
| [`src/worker.ts`](src/worker.ts) | polling, heartbeat, finishing a run |
| [`src/agent.ts`](src/agent.ts) | the agent loop |
| [`test/crashes.ts`](test/crashes.ts) | killing a worker everywhere |

## Decisions

**Exactly once is not promised.** If a process dies after calling another system and before recording the
answer, nobody on this side can know what happened. If that system deduplicates by key, repeating is safe,
so the step is repeated. If it does not, the step is marked `ifUncertain: 'stop'` and a person decides. A timeout is
treated the same way as a crash, because it carries the same information.

**A lease alone is not enough.** A worker can freeze, lose its lease, wake up and write over its successor.
Each claim raises a token, and every write checks it while holding the run's row lock. The old worker can still finish a
call it already started; it cannot record anything.

**Model replies are recorded before they are acted on.** Asked again, a model may choose something else.
This way a restart continues the same plan, and the arguments a person approved are the ones executed.

**Budgets are reserved, not counted afterwards.** The maximum cost is taken before the call and corrected
after it. A crashed call keeps its reservation, since the provider may have billed it.

**Runs are pinned to a version.** New code does not pick up old runs. If code changed without a new version,
a mismatch in step names stops the run instead of feeding it wrong results.

**Postgres is the queue.** `FOR UPDATE SKIP LOCKED` lets the journal and the queue change in one transaction,
with one system to operate. The price is polling and a write for every step. I have not measured where that
becomes the bottleneck.

## Limits

- Steps inside a run are sequential. Parallel ones are refused.
- Code outside `ctx.step` must be deterministic: no clock, randomness or network.
- The mismatch check compares step names, not arguments.
- The model adapter in the demo goes through the Claude Code CLI. There is no direct API adapter.
- Developed on Windows 11. The tests also run on Linux in CI. macOS has not been tried yet.
- It has not run in production. For that, look at [Temporal](https://temporal.io),
  [Restate](https://restate.dev) or [DBOS](https://www.dbos.dev), which solve the same problem far more broadly.
  I built this to work through the hard parts myself.

Spans go to OpenTelemetry if your process registers an SDK. All attempts of a run share one trace.

Built with Claude Code.

## License

MIT
