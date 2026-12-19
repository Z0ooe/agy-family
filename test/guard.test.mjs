import assert from 'node:assert/strict';
import test from 'node:test';
import guard from '../maintenance/guard.mjs';
import app from '../packages/worker/src/index.mjs';

test('Guard rejects invalid origins and excessive requests before invoking the app', async t => {
  assert.equal(guard.scheduled, app.scheduled);
  const fake = t.mock.method(app, 'fetch', async req => {
    assert.equal(await req.text(), 'test');
    return new Response('ok', {status: 201, headers: {'Set-Cookie': 'test=1'}});
  });
  const env = {BOARD_HOST: 'board.example.org', AGY_RATE: {limit: async ({key}) => ({success: key === '192.0.2.1'})}};
  for (const [origin, ip, status] of [
    ['https://example.org', '192.0.2.1', 403],
    ['http://board.example.org', '192.0.2.1', 403],
    ['https://board.example.org', '192.0.2.2', 429],
    ['https://board.example.org', '192.0.2.1', 201],
  ]) {
    const req = new Request(origin + '/api/sync', {method:'POST', body:'test', headers:{'CF-Connecting-IP':ip}});
    const res = await guard.fetch(req, env);
    assert.equal(res.status, status);
    if (status === 201) {
      assert.equal(res.headers.get('set-cookie'), 'test=1');
      assert.equal(res.headers.get('x-frame-options'), 'DENY');
    }
    if (status === 429) assert.equal(res.headers.get('retry-after'), '10');
  }
  assert.equal(fake.mock.callCount(), 1);
});
