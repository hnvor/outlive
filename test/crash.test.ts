import assert from 'node:assert/strict';
import { test } from 'node:test';
import { crashEverywhere } from './crashes.js';

test('a worker killed at any point leaves one refund, one email and a finished run', async () => {
  const outcomes = await crashEverywhere();
  assert.ok(outcomes.length > 20, `only ${outcomes.length} points`);
  for (const o of outcomes) {
    // A person is needed exactly where the outcome of the email is unknowable.
    const unknowable = o.point === 'send_email: started' || o.point === 'send_email: effect done, not recorded';
    assert.deepEqual(o, { point: o.point, status: 'done', refunds: 1, emails: 1, askedHuman: unknowable }, `killed at "${o.point}"`);
  }
});
