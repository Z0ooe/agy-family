import assert from 'node:assert/strict';
import { createDecipheriv, randomBytes } from 'node:crypto';
import { after, beforeEach, mock, test } from 'node:test';
import app from '../packages/worker/src/index.mjs';
import { dispatchWebhook, sendDedupedAlert, validateWebhookUrl } from '../packages/server-core/src/webhooks.mjs';

// Intercept only the original transport, before guard installs its wrapper.
const nativeFetch = globalThis.fetch;
const rawFetch = mock.fn();
globalThis.fetch = rawFetch;
const { default: guard } = await import('../maintenance/guard.mjs');
const wrappedFetch = globalThis.fetch;
after(() => { globalThis.fetch = nativeFetch; });
beforeEach(() => {
  rawFetch.mock.resetCalls();
  rawFetch.mock.mockImplementation(async () => Response.json({ ok: true }));
});

const webhook = 'https://qq-bot.invalid/agy-family';
const relay = 'https://relay.example.org/agy-family-qq';
const bindings = () => ({
  BOARD_HOST: 'board.example.org', AGY_RATE: { limit: async () => ({ success: true }) },
  QQ_RELAY_URL: relay, QQ_RELAY_KEY: randomBytes(32).toString('hex'),
});

function decrypt(body, keyHex) {
  const packet = JSON.parse(body);
  assert.deepEqual(Object.keys(packet).sort(), ['ct', 'iv', 'v']);
  assert.equal(packet.v, 1);
  const iv = Buffer.from(packet.iv, 'base64');
  assert.equal(iv.length, 12);
  const ct = Buffer.from(packet.ct, 'base64');
  const decipher = createDecipheriv('aes-256-gcm', Buffer.from(keyHex, 'hex'), iv);
  decipher.setAAD(Buffer.from('agy-family-qq-v1'));
  decipher.setAuthTag(ct.subarray(-16));
  return JSON.parse(Buffer.concat([decipher.update(ct.subarray(0, -16)), decipher.final()]).toString('utf8'));
}

test('Guard rejects invalid origins and excessive requests before invoking the app', async t => {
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
      assert.equal(res.headers.get('x-content-type-options'), 'nosniff');
      assert.equal(res.headers.get('referrer-policy'), 'no-referrer');
      assert.equal(res.headers.get('x-frame-options'), 'DENY');
      assert.equal(res.headers.get('strict-transport-security'), 'max-age=2592000');
    }
    if (status === 429) {
      assert.equal(res.headers.get('retry-after'), '10');
      assert.equal(res.headers.get('cache-control'), 'no-store');
    }
  }
  assert.equal(fake.mock.callCount(), 1);
});

test('Scheduled work uses its bindings and forwards only the encrypted generic alert', async t => {
  const env = bindings();
  const event = { cron: '0 */6 * * *' };
  const ctx = {};
  assert.deepEqual(validateWebhookUrl(webhook), { ok: true, url: webhook });
  const scheduled = t.mock.method(app, 'scheduled', async (e, bindings, context) => {
    assert.equal(e, event);
    assert.equal(bindings, env);
    assert.equal(context, ctx);
    await Promise.resolve();
    return dispatchWebhook({
      url: webhook, title: '离线提醒', message: '请同步',
      payload: { kind: 'offline', privateField: 'do not forward' },
    });
  });
  const start = Date.now();
  assert.deepEqual(await guard.scheduled(event, env, ctx), { sent: true, status: 200, type: 'generic' });
  assert.equal(scheduled.mock.callCount(), 1);
  assert.equal(globalThis.fetch, wrappedFetch);
  assert.equal(rawFetch.mock.callCount(), 1);
  const [url, init] = rawFetch.mock.calls[0].arguments;
  assert.equal(url, relay);
  assert.equal(init.method, 'POST');
  assert.deepEqual(init.headers, { 'Content-Type': 'application/json' });
  assert.equal(init.redirect, 'error');
  assert.ok(init.signal instanceof AbortSignal);
  const { ts, ...payload } = decrypt(init.body, env.QQ_RELAY_KEY);
  assert.ok(Number.isInteger(ts) && ts >= start && ts <= Date.now());
  assert.deepEqual(payload, { event: 'offline', title: '离线提醒', message: '请同步' });
});

test('Missing or malformed bindings fail closed, while unrelated hosts pass through unchanged', async t => {
  t.mock.method(app, 'fetch', () => fetch(webhook, { method: 'POST', body: 'alert' }));
  for (const changes of [
    { QQ_RELAY_KEY: undefined }, { QQ_RELAY_KEY: 'invalid' }, { QQ_RELAY_URL: '  ' },
  ]) {
    const response = await guard.fetch(new Request('https://board.example.org/'), { ...bindings(), ...changes });
    assert.equal(response.status, 502);
    assert.deepEqual(await response.json(), { ok: false, error: 'QQ relay secret not configured' });
  }
  assert.equal(rawFetch.mock.callCount(), 0);
  const input = new Request('https://qq-bot.invalid.example.org/agy-family');
  const init = { method: 'POST', body: 'unchanged' };
  const expected = new Response('upstream');
  rawFetch.mock.mockImplementation(async () => expected);
  assert.equal(await fetch(input, init), expected);
  assert.equal(rawFetch.mock.calls[0].arguments[0], input);
  assert.equal(rawFetch.mock.calls[0].arguments[1], init);
});

test('Fetch accepts Request, bytes and plain text and keeps the same wrapper across awaits', async t => {
  const env = bindings();
  const signal = new AbortController().signal;
  t.mock.method(app, 'fetch', async () => {
    await Promise.all([
      fetch(new Request(webhook, { method: 'POST', body: JSON.stringify({ title: '标题' }) })),
      fetch(new URL(webhook), { body: new TextEncoder().encode('正文'), signal }),
      fetch('https://QQ-BOT.invalid/other', { body: '正文', signal }),
    ]);
    return new Response('ok');
  });
  await guard.fetch(new Request('https://board.example.org/'), env);
  assert.equal(globalThis.fetch, wrappedFetch);
  const ivs = new Set();
  const messages = rawFetch.mock.calls.map(({ arguments: [url, init] }) => {
    assert.equal(url, relay);
    ivs.add(JSON.parse(init.body).iv);
    const payload = decrypt(init.body, env.QQ_RELAY_KEY);
    assert.equal(payload.event, 'agy-family.alert');
    if (payload.message) assert.equal(init.signal, signal);
    return [payload.title, payload.message];
  });
  assert.equal(ivs.size, 3);
  assert.deepEqual(messages.sort(), [['', '正文'], ['', '正文'], ['标题', '']]);
});

test('A failed relay leaves the alert retryable, and only success writes alert_log', async t => {
  const db = { get: async () => null, run: mock.fn() };
  const alert = {
    db, alertKey: 'test', kind: 'offline', title: 'test', message: 'alert', settings: { webhookUrl: webhook },
  };
  t.mock.method(app, 'scheduled', () => sendDedupedAlert(alert));
  const env = bindings();
  rawFetch.mock.mockImplementationOnce(async () => new Response('<html>default page</html>', { status: 200 }));
  const html200 = await guard.scheduled({}, env, {});
  assert.equal(html200.status, 502);
  assert.equal(html200.logged, false);
  assert.equal(db.run.mock.callCount(), 0);
  rawFetch.mock.mockImplementationOnce(async () => Response.json({ ok: false, error: 'qq_send_failed' }, { status: 200 }));
  const false200 = await guard.scheduled({}, env, {});
  assert.equal(false200.status, 502);
  assert.equal(false200.error, 'qq_send_failed');
  assert.equal(false200.logged, false);
  assert.equal(db.run.mock.callCount(), 0);
  rawFetch.mock.mockImplementationOnce(async () => Response.json({ ok: false, error: 'qq_send_failed' }, { status: 502 }));
  const failed = await guard.scheduled({}, env, {});
  assert.equal(failed.status, 502);
  assert.equal(failed.error, 'qq_send_failed');
  assert.equal(failed.logged, false);
  assert.equal(db.run.mock.callCount(), 0);
  const retry = await guard.scheduled({}, env, {});
  assert.equal(retry.sent, true);
  assert.equal(retry.logged, true);
  assert.equal(db.run.mock.callCount(), 1);
});

test('Workers without redirect:error support reject redirects without resending the packet', async t => {
  const NativeRequest = globalThis.Request;
  t.mock.method(globalThis, 'Request', class extends NativeRequest {
    constructor(input, init) {
      if (init?.redirect === 'error') throw new TypeError('Unsupported redirect mode');
      super(input, init);
    }
  });
  const transport = t.mock.method(globalThis, 'fetch', async () =>
    new Response(null, { status: 307, headers: { Location: 'https://other.example.org/' } }));
  // Load a fresh isolate's entry point with the older Request implementation.
  const { default: legacy } = await import('../maintenance/guard.mjs?manual-redirect');
  t.mock.method(app, 'scheduled', () => dispatchWebhook({ url: webhook, title: 'test', message: 'alert' }));
  const result = await legacy.scheduled({}, bindings(), {});
  assert.equal(result.sent, false);
  assert.equal(result.status, 307);
  assert.equal(transport.mock.callCount(), 1);
  const [url, init] = transport.mock.calls[0].arguments;
  assert.equal(url, relay);
  assert.equal(init.redirect, 'manual');
});

test('Harmless local history-cleanup integrity alerts are muted locally while high-risk alerts still forward', async t => {
  const env = bindings();
  const db = { get: async () => null, run: mock.fn() };
  for (const kind of ['integrity.odometer', 'integrity.rollback', 'integrity.session_wipe']) {
    t.mock.method(app, 'scheduled', () => sendDedupedAlert({
      db, alertKey: `mute:${kind}`, kind, title: '本地记录减少', message: '已上报统计不受影响',
      settings: { webhookUrl: webhook },
    }));
    const res = await guard.scheduled({}, env, {});
    assert.equal(res.sent, true);
    assert.equal(res.logged, true);
    assert.equal(res.status, 200);
  }
  assert.equal(rawFetch.mock.callCount(), 0);
  assert.equal(db.run.mock.callCount(), 3);

  for (const kind of ['integrity.lock_bypassed', 'integrity.payload_anomaly', 'quota.unattributed']) {
    t.mock.method(app, 'scheduled', () => sendDedupedAlert({
      db, alertKey: `pass:${kind}`, kind, title: '高危告警', message: '需立即核查',
      settings: { webhookUrl: webhook },
    }));
    const res = await guard.scheduled({}, env, {});
    assert.equal(res.sent, true);
    assert.equal(res.logged, true);
  }
  assert.equal(rawFetch.mock.callCount(), 3);
  const forwardedEvents = rawFetch.mock.calls.map(({ arguments: [, init] }) => decrypt(init.body, env.QQ_RELAY_KEY).event);
  assert.deepEqual(forwardedEvents, ['integrity.lock_bypassed', 'integrity.payload_anomaly', 'quota.unattributed']);
});
