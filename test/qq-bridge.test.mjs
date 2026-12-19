import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createDecipheriv, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  QQBridge, QQ_MAX_CHARS, QQ_TOKEN_URL, TRUNCATE_SUFFIX, sendQq, sendQqImage, truncateQqText,
} from '../maintenance/qq-bridge.mjs';
import guard, { encryptQqRelayPayload } from '../maintenance/guard.mjs';
import app from '../packages/worker/src/index.mjs';
import { dispatchWebhook } from '../packages/server-core/src/webhooks.mjs';

const cli = fileURLToPath(new URL('../maintenance/qq-bridge.mjs', import.meta.url));
const relayScript = fileURLToPath(new URL('../maintenance/vps-qq-relay.py', import.meta.url));
const randomId = () => randomBytes(12).toString('hex');
const image = randomBytes(250);
const success = id => ({ ok: true, id, error: null });
const failure = error => ({ ok: false, id: null, error });

test('QQ text normalizes newlines, respects the exact limit and breaks near the end', () => {
  assert.equal(QQ_MAX_CHARS, 1750);
  assert.equal(TRUNCATE_SUFFIX, '\n…(内容过长已截断)');
  assert.equal(truncateQqText('  甲\r\n乙\r丙 \n'), '甲\n乙\n丙');
  const atLimit = '甲'.repeat(1750);
  assert.equal(truncateQqText(atLimit), atLimit);
  const budget = 1750 - TRUNCATE_SUFFIX.length;
  const prefix = '甲'.repeat(budget - 100);
  assert.equal(truncateQqText(prefix + '   \n乙\n' + atLimit), prefix + '   \n乙' + TRUNCATE_SUFFIX);
  assert.equal(truncateQqText(prefix + '   \n' + atLimit), prefix + TRUNCATE_SUFFIX);
  assert.equal(truncateQqText(atLimit + '乙'), '甲'.repeat(budget) + TRUNCATE_SUFFIX);
  const emoji = truncateQqText('😀'.repeat(1750));
  assert.ok(emoji.length <= 1750 && emoji.isWellFormed() && emoji.endsWith(TRUNCATE_SUFFIX));
  assert.equal(truncateQqText('abcdef', 3), 'abc');
});

function direct(handler, extraEnv = {}) {
  const env = {
    QQ_BOT_APP_ID: randomId(), QQ_BOT_APP_SECRET: randomId(), QQ_BOT_USER_OPENID: randomId(), ...extraEnv,
  };
  const tokens = [];
  const calls = [];
  const bridge = new QQBridge({
    env,
    fetchFn: async (url, init) => {
      const body = JSON.parse(init.body);
      if (url === QQ_TOKEN_URL) {
        const token = randomId();
        tokens.push({ token, init, body });
        return Response.json({ access_token: token, expires_in: '7200' });
      }
      calls.push({ url, init, body });
      return handler(body, calls.length);
    },
  });
  return { bridge, env, calls, tokens };
}

test('Direct text caches a token across concurrent sends and encodes the target and reply fields', async () => {
  assert.equal(QQ_TOKEN_URL, 'https://api.bot.qq.com/app/getAppAccessToken');
  const { bridge, env, tokens, calls } = direct(() => Response.json({ id: 123 }));
  assert.equal(bridge.isDirectMode(), true);
  const openid = randomId() + '/A ?';
  const sent = await Promise.all([
    bridge.send(' \r\n通知\r第一条 ', { openid, msgId: 7, msgSeq: '2' }), bridge.send('第二条'),
  ]);
  assert.deepEqual(sent, [success('123'), success('123')]);
  await bridge.send('第三条');
  assert.equal(tokens.length, 1);
  assert.deepEqual(tokens[0].body, { appId: env.QQ_BOT_APP_ID, clientSecret: env.QQ_BOT_APP_SECRET });
  assert.equal(tokens[0].init.headers.Authorization, undefined);
  assert.equal(calls[0].url, 'https://api.sgroup.qq.com/v2/users/' + encodeURIComponent(openid) + '/messages');
  assert.equal(calls[1].url, 'https://api.sgroup.qq.com/v2/users/' + env.QQ_BOT_USER_OPENID + '/messages');
  assert.deepEqual(calls[0].body, { msg_type: 0, content: '通知\n第一条', msg_id: '7', msg_seq: 2 });
  assert.deepEqual(calls[1].body, { msg_type: 0, content: '第二条' });
  for (const { init } of [...tokens, ...calls]) {
    assert.equal(init.method, 'POST');
    assert.equal(init.headers['Content-Type'], 'application/json');
    assert.equal(init.redirect, 'error');
    assert.ok(init.signal instanceof AbortSignal);
  }
  for (const { init } of calls) assert.equal(init.headers.Authorization, 'QQBot ' + tokens[0].token);
});

test('Direct mode refreshes once on 401 and keeps the new token for sandbox requests', async () => {
  for (const flag of ['1', ' TRUE ', 'Yes', 'oN']) {
    const { bridge, calls, tokens } = direct((body, count) => count === 1
      ? new Response(null, { status: 401 }) : Response.json({ id: 'sent' }), { QQ_BOT_SANDBOX: flag });
    assert.deepEqual(await bridge.send('alert'), success('sent'));
    await bridge.send('next');
    assert.equal(tokens.length, 2);
    assert.equal(calls.length, 3);
    assert.deepEqual(calls[0].body, calls[1].body);
    for (const [i, { init, url }] of calls.entries()) {
      assert.equal(new URL(url).hostname, 'sandbox.api.sgroup.qq.com');
      assert.equal(init.headers.Authorization, 'QQBot ' + tokens[i === 0 ? 0 : 1].token);
    }
  }
  const rejected = direct(() => new Response(null, { status: 401 }));
  assert.match((await rejected.bridge.send('alert')).error, /401/);
  assert.equal(rejected.calls.length, 2);
  assert.equal(rejected.tokens.length, 2);
});

test('Token refresh honors monotonic expiry, forced refresh and missing credentials', async t => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const { bridge, tokens } = direct();
  const token = await bridge.getAccessToken();
  now = 7_080_000 - 1;
  assert.equal(await bridge.getAccessToken(), token);
  now++;
  assert.notEqual(await bridge.getAccessToken(), token);
  await bridge.getAccessToken(true);
  assert.equal(tokens.length, 3);
  await assert.rejects(new QQBridge({ env: {} }).getAccessToken(), /QQ_BOT_APP_ID/);
  const missing = direct(null, { QQ_BOT_APP_SECRET: '' });
  await assert.rejects(missing.bridge.getAccessToken(), /QQ_BOT_APP_SECRET/);
  const empty = new QQBridge({ env: { ...missing.env, QQ_BOT_APP_SECRET: randomId() }, fetchFn: async () => Response.json({}) });
  await assert.rejects(empty.getAccessToken(), /access_token/);
  assert.match((await direct(null, { QQ_BOT_USER_OPENID: '' }).bridge.send('alert')).error, /QQ_BOT_USER_OPENID/);
  assert.match((await direct(() => Response.json({})).bridge.send('alert')).error, /no id/);
});

test('Direct image retries only the failed step, then sends file_info and reply metadata', async () => {
  const { bridge, calls, tokens } = direct((body, n) => {
    if (n === 1 || n === 3) return new Response(null, { status: 401 });
    return Response.json(n === 2 ? { file_info: 'media' } : { id: 'image' });
  });
  const data = new Uint8Array(image.buffer, image.byteOffset + 5, 200);
  const openid = randomId();
  assert.deepEqual(await bridge.sendImageBytes(data, { openid, caption: '图表', msgId: 42 }), success('image'));
  const base = 'https://api.sgroup.qq.com/v2/users/' + openid;
  assert.deepEqual(calls.map(c => c.url), ['/files', '/files', '/messages', '/messages'].map(path => base + path));
  assert.deepEqual(calls[0].body, {
    file_type: 1, file_data: Buffer.from(data).toString('base64'), srv_send_msg: false,
  });
  assert.deepEqual(calls[1].body, calls[0].body);
  assert.deepEqual(calls[2].body, { msg_type: 7, content: '图表', media: { file_info: 'media' }, msg_id: '42', msg_seq: 1 });
  assert.deepEqual(calls[3].body, calls[2].body);
  assert.equal(tokens.length, 3);
  assert.deepEqual(calls.map(c => c.init.headers.Authorization), [0, 1, 1, 2].map(i => 'QQBot ' + tokens[i].token));
});

test('Image failures fall back to a text reply and preserve the original image error', async () => {
  const { bridge, calls } = direct(body => {
    if (body.file_type) return Response.json({ file_info: 'media' });
    if (body.msg_type === 7) return new Response(null, { status: 503 });
    return Response.json({ id: 'fallback' });
  });
  const openid = randomId();
  const result = await bridge.sendImageBytes(image, { fallbackText: '文字', openid, msgId: 'reply', msgSeq: 3 });
  assert.equal(result.ok, true);
  assert.equal(result.id, 'fallback');
  assert.match(result.image_error, /503/);
  assert.equal(calls[1].body.content, ' ');
  assert.deepEqual(calls[2].body, { msg_type: 0, content: '文字', msg_id: 'reply', msg_seq: 3 });
  assert.ok(calls[2].url.endsWith('/' + openid + '/messages'));
  const upload = direct(body => Response.json(body.file_type ? {} : { id: 'fallback' }));
  assert.match((await upload.bridge.sendImageBytes(image, { fallbackText: 'text' })).image_error, /file_info/);
  assert.equal(upload.calls.length, 2);
});

test('Dry runs and invalid inputs use no transport, including short-image fallback', async () => {
  const { bridge, tokens } = direct();
  assert.deepEqual(await bridge.send(' \n'), failure('Empty message text'));
  assert.deepEqual(await bridge.send('字'.repeat(1900), { dryRun: true }), { ...success('dry-run'), route: 'direct', chars: 1750 });
  assert.deepEqual(await bridge.sendImageBytes(Buffer.alloc(199)), failure('Empty or invalid image bytes'));
  assert.deepEqual(await bridge.sendImageBytes(null, { fallbackText: ' text ', dryRun: true }),
    { ...success('dry-run'), route: 'direct', chars: 4 });
  assert.deepEqual(await bridge.sendImageBytes(image, { dryRun: true }),
    { ...success('dry-run-image'), route: 'direct', bytes: image.length });
  assert.equal(tokens.length, 0);
  assert.equal((await sendQq('alert', { dryRun: true })).id, 'dry-run');
  assert.equal((await sendQqImage(image, { dryRun: true })).id, 'dry-run-image');
});

function sshBridge(...results) {
  const calls = [];
  const bridge = new QQBridge({
    env: { QQ_BOT_APP_ID: '  ' }, sshKeyPath: cli,
    spawnSyncFn(command, args, options) {
      calls.push({ command, args, options });
      return results.shift();
    },
  });
  return { bridge, calls };
}

test('SSH text and image use stdin only, strict host checking and the last valid JSON result', async () => {
  const output = Buffer.from('banner\n{"ok":false}\r\n {"ok":true,"id":"last"}\n{"info":1}\n{invalid}\n');
  const { bridge, calls } = sshBridge({ status: 0, stdout: output }, { status: 0, stdout: output });
  const openid = randomId() + '._-';
  assert.equal(bridge.isDirectMode(), false);
  assert.deepEqual(await bridge.send('书面通知\r\n测试', { openid }), success('last'));
  assert.deepEqual(await bridge.sendImageBytes(image), success('last'));
  const remote = '/opt/okx-ai-trader/venv/bin/python3 /opt/okx-short-sentinel/qq_bridge.py ';
  for (const [i, { command, args, options }] of calls.entries()) {
    assert.equal(command, 'ssh');
    assert.deepEqual(args, [
      '-i', cli, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
      'root@38.47.104.61', remote + (i ? '--stdin-b64' : '--stdin --openid ' + openid),
    ]);
    assert.deepEqual(options, {
      input: i ? Buffer.from(image.toString('base64'), 'ascii') : Buffer.from('书面通知\n测试'),
      timeout: i ? 30_000 : 25_000, windowsHide: true,
    });
  }
  assert.equal(calls.length, 2);
});

test('SSH rejects unsafe openid before launching and falls back once after image failure', async () => {
  const { bridge, calls } = sshBridge(
    { status: 1, stdout: '{"ok":false,"error":"image rejected"}' },
    { status: 0, stdout: '{"ok":true,"id":"text"}' },
    { error: { code: 'ETIMEDOUT' } },
  );
  for (const openid of ['bad; echo', 'a\nb', 'a'.repeat(129), 'a b', '$(x)', [randomId()]]) {
    assert.deepEqual(await bridge.send('x', { openid }), failure('Invalid openid format'));
    assert.deepEqual(await bridge.sendImageBytes(image, { openid }), failure('Invalid openid format'));
  }
  assert.match((await bridge.send('x', { msgId: 'm1' })).error, /msgId/);
  assert.match((await bridge.send('x', { msgSeq: 2 })).error, /msgSeq/);
  assert.match((await bridge.sendImageBytes(image, { caption: 'not supported' })).error, /caption/);
  assert.equal(calls.length, 0);
  const openid = randomId();
  assert.deepEqual(await bridge.sendImageBytes(image, { openid, fallbackText: '摘要' }),
    { ...success('text'), image_error: 'image rejected' });
  assert.equal(calls.length, 2);
  assert.ok(calls[1].args.at(-1).endsWith('--stdin --openid ' + openid));
  assert.equal(calls[1].options.input.toString(), '摘要');
  assert.match((await bridge.send('x')).error, /timed out/);
  const noKey = new QQBridge({ env: {}, sshKeyPath: cli + '.missing' });
  assert.match((await noKey.send('x')).error, /SSH key not found/);
});

function childEnv() {
  return Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^(QQ_|AGY_QQ_)/i.test(key)));
}

test('CLI enforces one input, emits one JSON line and honors dry runs and exit codes', () => {
  function run(args, input, status = 0) {
    const result = spawnSync(process.execPath, [cli, ...args, '--dry-run'], {
      input, env: childEnv(), encoding: 'utf8', windowsHide: true, timeout: 10_000,
    });
    assert.ifError(result.error);
    assert.equal(result.status, status, result.stderr);
    assert.equal(result.stdout.trim().split('\n').length, 1);
    return JSON.parse(result.stdout);
  }
  assert.deepEqual(run(['--text', ' 测试 ']), { ...success('dry-run'), route: 'ssh_vps', chars: 2 });
  assert.equal(run(['--stdin'], '甲\r\n乙').chars, 3);
  assert.equal(run(['--image-file', cli]).id, 'dry-run-image');
  assert.equal(run(['--image-file', cli, '--caption', 'caption'], '', 1).ok, false);
  assert.equal(run(['--stdin-b64'], image.toString('base64')).bytes, image.length);
  assert.equal(run(['--stdin-b64', '--fallback-text', 'text'], '').chars, 4);
  for (const args of [[], ['--text', 'x', '--stdin'], ['--text', 'x', '--text', 'y'], ['--text', ' ']]) {
    assert.equal(run(args, '', 1).ok, false);
  }
});

const relayKey = () => randomBytes(32).toString('hex');
const encrypt = (key, data) => encryptQqRelayPayload(JSON.stringify({ ts: Date.now(), ...data }), key, globalThis.crypto);

test('Worker Web Crypto packets interoperate with Node AES-256-GCM independently of Python', async () => {
  const key = randomBytes(32);
  const plaintext = JSON.stringify({ ts: Date.now(), title: '通知', message: '测试' });
  const packet = await encryptQqRelayPayload(plaintext, key.toString('hex').toUpperCase(), globalThis.crypto);
  const iv = Buffer.from(packet.iv, 'base64');
  const ct = Buffer.from(packet.ct, 'base64');
  assert.equal(packet.v, 1);
  assert.equal(iv.length, 12);
  assert.equal(ct.length, Buffer.byteLength(plaintext) + 16);
  const decipher = createDecipheriv('aes-256-gcm', key, iv);
  decipher.setAAD(Buffer.from('agy-family-qq-v1'));
  decipher.setAuthTag(ct.subarray(-16));
  assert.equal(Buffer.concat([decipher.update(ct.subarray(0, -16)), decipher.final()]).toString(), plaintext);
  await assert.rejects(encryptQqRelayPayload(plaintext, 'invalid'), /Invalid QQ relay key/);
});

function findPython() {
  const probe = 'import sys; from cryptography.hazmat.primitives.ciphers.aead import AESGCM; ' +
    'assert sys.version_info >= (3, 10); print(sys.executable)';
  for (const [cmd, ...args] of [['python'], ['python3'], ['py', '-3']]) {
    const result = spawnSync(cmd, [...args, '-B', '-c', probe], {
      env: childEnv(), encoding: 'utf8', timeout: 5000, windowsHide: true,
    });
    if (result.status === 0 && result.stdout.trim()) return result.stdout.trim();
  }
}

const python = findPython();
const pythonTest = { skip: python ? false : 'Python 3.10+ with cryptography unavailable', timeout: 30_000 };

async function startRelay(t, key, args = [relayScript, '--self-test-echo', '--print-port']) {
  const child = spawn(python, ['-B', ...args], {
    env: { ...childEnv(), QQ_RELAY_KEY: key, AGY_QQ_RELAY_BIND: '127.0.0.1', AGY_QQ_RELAY_PORT: '0' },
    stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true,
  });
  let diagnostics = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { diagnostics += chunk; });
  const lines = createInterface({ input: child.stdout });
  t.after(async () => {
    lines.close();
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      const closed = once(child, 'close');
      child.kill();
      await closed;
    }
  });
  const port = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Relay startup timed out')), 8000);
    child.once('error', reject);
    child.once('exit', () => reject(new Error('Relay stopped: ' + diagnostics)));
    lines.once('line', line => { clearTimeout(timer); resolve(Number(line)); });
    t.after(() => clearTimeout(timer));
  });
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535);
  return 'http://127.0.0.1:' + port + '/agy-family-qq';
}

async function postPacket(url, packet) {
  const response = await fetch(url, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: typeof packet === 'string' ? packet : JSON.stringify(packet),
    signal: AbortSignal.timeout(5000),
  });
  return [response.status, await response.json()];
}

// fetch normalizes Content-Length. Use a loopback socket for malformed frames.
async function rawPost(url, headers, body = '') {
  const { hostname, port, pathname } = new URL(url);
  const socket = createConnection({ host: hostname, port: Number(port) });
  socket.setTimeout(5000, () => socket.destroy(new Error('No relay response')));
  socket.end(['POST ' + pathname + ' HTTP/1.1', 'Host: localhost', ...headers, '', body].join('\r\n'));
  let response = '';
  for await (const chunk of socket) response += chunk.toString('ascii');
  return response.split('\r\n', 1)[0];
}

test('Real Worker webhook reaches Python AESGCM over loopback and replay is atomic', pythonTest, async t => {
  const key = relayKey();
  const url = await startRelay(t, key);
  const env = { QQ_RELAY_KEY: key, QQ_RELAY_URL: url };
  const webhook = 'https://qq-bot.invalid/agy-family';
  t.mock.method(app, 'scheduled', async () => fetch(webhook, {
    method: 'POST', body: JSON.stringify({ event: 'test', title: '标题 ', message: ' 正文\n下一行' }),
    signal: AbortSignal.timeout(5000),
  }));
  const response = await guard.scheduled({}, env, {});
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { ok: true, id: 'echo-1', echo: '标题 \n 正文\n下一行' });
  assert.deepEqual(await dispatchWebhook({ url: webhook, title: '标题', message: '测试' }),
    { sent: true, status: 200, type: 'generic' });

  const packet = await encrypt(key, { message: '一次' });
  const results = await Promise.all(Array.from({ length: 5 }, () => postPacket(url, packet)));
  assert.deepEqual(results.map(([status]) => status).sort(), [200, 403, 403, 403, 403]);
  assert.deepEqual(await postPacket(url, packet), [403, { ok: false, error: 'forbidden' }]);
});

test('Python rejects altered packets, wrong keys, stale timestamps and malformed HTTP input', pythonTest, async t => {
  const key = relayKey();
  const url = await startRelay(t, key);
  const packet = await encrypt(key, { title: '仅标题' });
  const altered = Buffer.from(packet.ct, 'base64');
  altered[0] ^= 1;
  for (const invalid of [
    { ...packet, ct: altered.toString('base64') },
    { ...packet, v: 2 }, { ...packet, iv: randomBytes(11).toString('base64') },
    { ...packet, iv: packet.iv + '!' }, 'not JSON', '{}',
    await encrypt(relayKey(), { message: 'wrong key' }),
    await encrypt(key, { message: 'old', ts: Date.now() - 61_000 }),
    await encrypt(key, { message: 'future', ts: Date.now() + 120_000 }),
    await encrypt(key, { message: 'not an integer', ts: String(Date.now()) }),
    await encryptQqRelayPayload('not JSON', key),
  ]) {
    assert.deepEqual(await postPacket(url, invalid), [403, { ok: false, error: 'forbidden' }]);
  }
  // Malformed or unauthenticated packets must not consume a valid nonce.
  assert.deepEqual(await postPacket(url, packet), [200, { ok: true, id: 'echo-1', echo: '仅标题' }]);
  assert.equal((await postPacket(url, await encrypt(key, { message: '  ' })))[0], 400);
  assert.equal((await postPacket(url, ''))[0], 400);
  assert.equal((await postPacket(url, 'x'.repeat(16384)))[0], 403);
  assert.equal((await postPacket(url, 'x'.repeat(16385)))[0], 413);
  for (const headers of [
    [], ['Content-Length: -1'], ['Content-Length: 1.5'], ['Content-Length: 1', 'Content-Length: 1'],
    ['Transfer-Encoding: chunked', 'Content-Length: 1'],
  ]) {
    assert.match(await rawPost(url, headers), /^HTTP\/1\.\d 400 /);
  }
  assert.match(await rawPost(url, ['Content-Length: 4'], '{}'), /^HTTP\/1\.\d 400 /);
  assert.equal((await postPacket(url + '/other', packet))[0], 404);
  assert.equal((await fetch(url)).status, 405);
  assert.equal((await fetch(url, { method: 'PUT' })).status, 405);
  assert.deepEqual(await (await fetch(new URL('/healthz', url))).json(), { ok: true });
});

test('Python refuses missing keys before startup and supports an injected sender without sentinel', pythonTest, async t => {
  for (const extra of [{}, { QQ_RELAY_KEY: 'invalid' }]) {
    const result = spawnSync(python, ['-B', relayScript, '--self-test-echo'], {
      env: { ...childEnv(), ...extra, AGY_QQ_RELAY_BIND: '127.0.0.1', AGY_QQ_RELAY_PORT: '0' },
      encoding: 'utf8', timeout: 5000, windowsHide: true,
    });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /QQ_RELAY_KEY/);
  }
  const key = relayKey();
  const run = [
    'import runpy, sys',
    'create_server = runpy.run_path(sys.argv[1])["create_server"]',
    'def send(text):',
    '    if text == "raise": raise RuntimeError("private failure")',
    '    if text == "pass": return {"ok": True, "id": 12, "echo": text}',
    '    return {"ok": False, "error": text * 300}',
    'with create_server(send_fn=send) as server:',
    '    print(server.server_port, flush=True)',
    '    server.serve_forever()',
  ].join('\n');
  const url = await startRelay(t, key, ['-c', run, relayScript]);
  const failed = await encrypt(key, { message: 'x' });
  assert.deepEqual(await postPacket(url, failed), [502, { ok: false, error: 'x'.repeat(240) }]);
  assert.equal((await postPacket(url, failed))[0], 403);
  assert.deepEqual(await postPacket(url, await encrypt(key, { message: 'raise' })),
    [502, { ok: false, error: 'qq_send_failed' }]);
  assert.deepEqual(await postPacket(url, await encrypt(key, { message: 'pass' })), [200, { ok: true, id: 12 }]);
});
