import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

export const QQ_TOKEN_URL = 'https://api.bot.qq.com/app/getAppAccessToken';
export const QQ_MAX_CHARS = 1750;
export const TRUNCATE_SUFFIX = '\n…(内容过长已截断)';

export function truncateQqText(text, limit = QQ_MAX_CHARS) {
  const cleaned = String(text ?? '').replace(/\r\n?/g, '\n').trim();
  if (cleaned.length <= limit) return cleaned;
  const suffix = limit > TRUNCATE_SUFFIX.length ? TRUNCATE_SUFFIX : '';
  const budget = Math.max(0, limit - suffix.length);
  // Keep the UTF-16 length bound without splitting a surrogate pair.
  let head = cleaned.slice(0, budget).replace(/[\uD800-\uDBFF]$/, '');
  if (!suffix) return head;
  const newline = head.lastIndexOf('\n');
  if (newline >= Math.max(0, budget - 140)) head = head.slice(0, newline);
  return head.trimEnd() + suffix;
}

const failure = error => ({ ok: false, id: null, error });

async function readJson(response, operation) {
  if (response.ok === false || response.status >= 400) {
    await response.body?.cancel();
    throw new Error(operation + ' failed (HTTP ' + response.status + ')');
  }
  try {
    return await response.json();
  } catch {
    throw new Error(operation + ' returned invalid JSON');
  }
}

export class QQBridge {
  #token = '';
  #expiresAt = 0;
  #pendingToken = null;

  constructor({
    env = process.env, fetchFn = globalThis.fetch, spawnSyncFn = spawnSync,
    httpTimeoutMs = 10_000, sshTimeoutMs = 25_000,
    sshKeyPath = 'C:\\Users\\ZOE\\.ssh\\JAPAN_VPS_SSH.pem', sshTarget = 'root@38.47.104.61',
    remotePython = '/opt/okx-ai-trader/venv/bin/python3',
    remoteScript = '/opt/okx-short-sentinel/qq_bridge.py',
  } = {}) {
    Object.assign(this, {
      env, fetchFn, spawnSyncFn, httpTimeoutMs, sshTimeoutMs,
      sshKeyPath, sshTarget, remotePython, remoteScript,
    });
  }

  isDirectMode() {
    return Boolean(String(this.env?.QQ_BOT_APP_ID || '').trim());
  }

  async #post(url, body, token, timeout = this.httpTimeoutMs) {
    const headers = { 'Content-Type': 'application/json' };
    if (token) headers.Authorization = 'QQBot ' + token;
    try {
      return await this.fetchFn(url, {
        method: 'POST', headers, body: JSON.stringify(body),
        redirect: 'error', signal: AbortSignal.timeout(timeout),
      });
    } catch (err) {
      // A network error can include the URL (and hence the recipient).
      throw new Error(err.name === 'TimeoutError' ? 'QQ request timed out' : 'QQ request failed');
    }
  }

  async #requestToken() {
    const appId = String(this.env?.QQ_BOT_APP_ID || '').trim();
    const clientSecret = String(this.env?.QQ_BOT_APP_SECRET || '').trim();
    if (!appId || !clientSecret) throw new Error('Missing QQ_BOT_APP_ID or QQ_BOT_APP_SECRET');
    const response = await this.#post(QQ_TOKEN_URL, { appId, clientSecret });
    const data = await readJson(response, 'QQ getAppAccessToken');
    const token = String(data?.access_token || '').trim();
    if (!token) throw new Error('QQ getAppAccessToken missing access_token');
    this.#token = token;
    this.#expiresAt = performance.now() + Math.max(60, (Number(data.expires_in) || 7200) - 120) * 1000;
    return token;
  }

  async getAccessToken(forceRefresh = false) {
    if (!forceRefresh && this.#token && performance.now() < this.#expiresAt) return this.#token;
    // Concurrent notifications share a single in-flight token request.
    if (!this.#pendingToken) {
      this.#pendingToken = this.#requestToken().finally(() => { this.#pendingToken = null; });
    }
    return this.#pendingToken;
  }

  async #postToUser(url, body, operation, timeout) {
    let token = await this.getAccessToken();
    let response = await this.#post(url, body, token, timeout);
    if (response.status === 401) {
      // A concurrent request may already have replaced this rejected token.
      const refresh = this.#token === token;
      if (refresh) this.#token = '';
      await response.body?.cancel();
      token = await this.getAccessToken(refresh);
      response = await this.#post(url, body, token, timeout);
    }
    return readJson(response, operation);
  }

  async #direct({ text, image, openid, caption, msgId, msgSeq }) {
    const target = String(openid || this.env.QQ_BOT_USER_OPENID || '').trim();
    if (!target) return failure('Missing QQ_BOT_USER_OPENID');
    const sandbox = /^(1|true|yes|on)$/i.test(String(this.env.QQ_BOT_SANDBOX || '').trim());
    const host = sandbox ? 'sandbox.api.sgroup.qq.com' : 'api.sgroup.qq.com';
    const base = 'https://' + host + '/v2/users/' + encodeURIComponent(target);
    let body = { msg_type: 0, content: text };
    if (image) {
      const upload = await this.#postToUser(base + '/files', {
        file_type: 1, file_data: Buffer.from(image).toString('base64'), srv_send_msg: false,
      }, 'QQ image upload', Math.max(15_000, this.httpTimeoutMs));
      if (!upload?.file_info) return failure('QQ image upload missing file_info');
      body = { msg_type: 7, content: caption || ' ', media: { file_info: upload.file_info } };
    }
    if (msgId != null && msgId !== '') {
      body.msg_id = String(msgId);
      body.msg_seq = Number(msgSeq);
    }
    const result = await this.#postToUser(base + '/messages', body, 'QQ message');
    if (result?.id == null || result.id === '') return failure('QQ message returned no id');
    return { ok: true, id: String(result.id), error: null };
  }

  #validateSshOptions({ openid, caption, msgId, msgSeq }) {
    if (openid != null && (typeof openid !== 'string' || !/^[A-Za-z0-9_.-]{1,128}$/.test(openid))) {
      return 'Invalid openid format';
    }
    if (caption != null && String(caption).trim() !== '') {
      return 'SSH bridge mode does not support caption';
    }
    if ((msgId != null && msgId !== '') || (msgSeq !== undefined && Number(msgSeq) !== 1)) {
      return 'SSH bridge mode does not support msgId or msgSeq';
    }
    return '';
  }

  #ssh({ text, image, openid, caption, msgId, msgSeq }) {
    const optErr = this.#validateSshOptions({ openid, caption, msgId, msgSeq });
    if (optErr) return failure(optErr);
    if (!existsSync(this.sshKeyPath)) return failure('VPS SSH key not found');
    let command = this.remotePython + ' ' + this.remoteScript + (image ? ' --stdin-b64' : ' --stdin');
    if (openid) command += ' --openid ' + openid;
    const result = this.spawnSyncFn('ssh', [
      '-i', this.sshKeyPath, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
      '-o', 'ConnectTimeout=10', this.sshTarget, command,
    ], {
      input: image ? Buffer.from(Buffer.from(image).toString('base64'), 'ascii') : Buffer.from(text, 'utf8'),
      timeout: image ? Math.max(30_000, this.sshTimeoutMs) : this.sshTimeoutMs,
      windowsHide: true,
    });
    if (result.error) {
      return failure(result.error.code === 'ETIMEDOUT' ? 'SSH forward timed out' : 'SSH launch error');
    }
    const lines = String(result.stdout ?? '').split(/\r?\n/);
    for (const line of lines.reverse()) {
      const candidate = line.trim();
      if (!candidate.startsWith('{')) continue;
      try {
        const parsed = JSON.parse(candidate);
        if (Object.hasOwn(parsed, 'ok')) {
          return { ok: Boolean(parsed.ok), id: parsed.id ?? null, error: parsed.error ?? null };
        }
      } catch {
        // Ignore unrelated output from the remote shell.
      }
    }
    return failure(result.status ? 'SSH forward failed (exit ' + result.status + ')' : 'Unparseable remote response');
  }

  async #deliver(payload) {
    try {
      return this.isDirectMode() ? await this.#direct(payload) : this.#ssh(payload);
    } catch (err) {
      return failure(err.message);
    }
  }

  async send(text, { openid, dryRun = false, msgId, msgSeq = 1 } = {}) {
    const payloadText = truncateQqText(text);
    if (!payloadText) return failure('Empty message text');
    if (!this.isDirectMode()) {
      const optErr = this.#validateSshOptions({ openid, msgId, msgSeq });
      if (optErr) return failure(optErr);
    }
    if (dryRun) {
      return {
        ok: true, id: 'dry-run', error: null,
        route: this.isDirectMode() ? 'direct' : 'ssh_vps', chars: payloadText.length,
      };
    }
    return this.#deliver({ text: payloadText, openid, msgId, msgSeq });
  }

  async sendImageBytes(imgBytes, { fallbackText, openid, dryRun = false, caption, msgId, msgSeq = 1 } = {}) {
    const fallback = String(fallbackText ?? '').trim();
    if (!this.isDirectMode()) {
      const optErr = this.#validateSshOptions({ openid, caption, msgId, msgSeq });
      if (optErr) return failure(optErr);
    }
    if (!(imgBytes instanceof Uint8Array) || imgBytes.byteLength < 200) {
      return fallback ? this.send(fallback, { openid, dryRun, msgId, msgSeq })
        : failure('Empty or invalid image bytes');
    }
    if (dryRun) {
      return {
        ok: true, id: 'dry-run-image', error: null,
        route: this.isDirectMode() ? 'direct' : 'ssh_vps', bytes: imgBytes.byteLength,
      };
    }
    const result = await this.#deliver({ image: imgBytes, openid, caption, msgId, msgSeq });
    if (result.ok || !fallback) return result;
    const sent = await this.send(fallback, { openid, dryRun: false, msgId, msgSeq });
    return { ...sent, image_error: result.error };
  }
}

const defaultBridge = new QQBridge();
export const sendQq = (text, opts) => defaultBridge.send(text, opts);
export const sendQqImage = (imgBytes, opts) => defaultBridge.sendImageBytes(imgBytes, opts);

async function main() {
  const inputs = ['text', 'stdin', 'image-file', 'stdin-b64'];
  const usage = 'Specify exactly one of --text, --stdin, --image-file, --stdin-b64';
  let args;
  try {
    args = parseArgs({
      options: {
        text: { type: 'string' }, stdin: { type: 'boolean' },
        'image-file': { type: 'string' }, 'stdin-b64': { type: 'boolean' },
        'fallback-text': { type: 'string' }, caption: { type: 'string' },
        openid: { type: 'string' }, 'dry-run': { type: 'boolean' },
      },
      tokens: true,
    });
  } catch {
    return failure('Invalid arguments. ' + usage);
  }
  if (args.tokens.filter(token => inputs.includes(token.name)).length !== 1) return failure(usage);
  const opts = args.values;
  const options = {
    openid: opts.openid, dryRun: opts['dry-run'], caption: opts.caption, fallbackText: opts['fallback-text'],
  };
  if (opts['image-file'] !== undefined || opts['stdin-b64']) {
    const bytes = opts['stdin-b64'] ? Buffer.from(readFileSync(0, 'utf8').trim(), 'base64')
      : readFileSync(opts['image-file']);
    return sendQqImage(bytes, options);
  }
  return sendQq(opts.stdin ? readFileSync(0, 'utf8') : opts.text, options);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const result = await main().catch(() => failure('Unable to read input or send QQ message'));
  console.log(JSON.stringify(result));
  process.exitCode = result.ok ? 0 : 1;
}
