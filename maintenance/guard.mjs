import app from '../packages/worker/src/index.mjs';

const rawFetch = globalThis.fetch.bind(globalThis);
let currentEnv = null;
const keyPattern = /^[0-9a-fA-F]{64}$/;
const encoder = new TextEncoder();
const MUTED_QQ_EVENTS = new Set([
  'integrity.odometer',
  'integrity.rollback',
  'integrity.session_wipe',
]);

// The project's 2025-05-01 workerd compatibility date rejects redirect: 'error'.
// Probe locally, never by retrying a POST. In manual mode dispatchWebhook
// receives the original 3xx and rejects it without following its Location.
function detectRelayRedirectMode() {
  try {
    const probe = new Request('https://qq-bot.invalid/', { redirect: 'error' });
    if (probe.redirect === 'error') return 'error';
  } catch {
    // Older Workers only support follow and manual.
  }
  return 'manual';
}
const relayRedirectMode = detectRelayRedirectMode();

function base64(bytes) {
  let binary = '';
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}

export async function encryptQqRelayPayload(plaintextStr, keyHex, cryptoObj = globalThis.crypto) {
  if (!keyPattern.test(keyHex)) throw new Error('Invalid QQ relay key');
  const bytes = Uint8Array.from(keyHex.match(/../g), pair => parseInt(pair, 16));
  const key = await cryptoObj.subtle.importKey('raw', bytes, 'AES-GCM', false, ['encrypt']);
  const iv = cryptoObj.getRandomValues(new Uint8Array(12));
  const ciphertext = await cryptoObj.subtle.encrypt({
    name: 'AES-GCM', iv, additionalData: encoder.encode('agy-family-qq-v1'), tagLength: 128,
  }, key, encoder.encode(plaintextStr));
  return { v: 1, iv: base64(iv), ct: base64(new Uint8Array(ciphertext)) };
}

async function webhookText(input, init) {
  const body = init?.body ?? (input instanceof Request ? input : null);
  if (typeof body === 'string') return body;
  if (body instanceof Request) return body.text();
  return new Response(body).text();
}

// Install once per isolate. Both entry points share the same bindings. Snapshot
// the relay settings before the first await, including for deferred cron work.
globalThis.fetch = async (input, init) => {
  let url;
  try {
    url = new URL(input instanceof Request ? input.url : input);
  } catch {
    return rawFetch(input, init);
  }
  if (url.hostname.toLowerCase() !== 'qq-bot.invalid') return rawFetch(input, init);

  const relayUrl = String(currentEnv?.QQ_RELAY_URL || '').trim();
  const keyHex = String(currentEnv?.QQ_RELAY_KEY || '').trim();
  if (!relayUrl || !keyPattern.test(keyHex)) {
    return new Response(JSON.stringify({ ok: false, error: 'QQ relay secret not configured' }), {
      status: 502, headers: { 'Content-Type': 'application/json' },
    });
  }
  const text = await webhookText(input, init);
  let obj;
  try {
    obj = JSON.parse(text) ?? {};
  } catch {
    obj = { message: text };
  }
  const event = String(obj.event || 'agy-family.alert').trim();
  if (MUTED_QQ_EVENTS.has(event)) {
    return new Response(JSON.stringify({ ok: true, muted: true, event }), {
      status: 200, headers: { 'Content-Type': 'application/json' },
    });
  }
  const plaintext = JSON.stringify({
    ts: Date.now(), event,
    title: String(obj.title || ''), message: String(obj.message || ''),
  });
  const encrypted = await encryptQqRelayPayload(plaintext, keyHex);
  const res = await rawFetch(relayUrl, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(encrypted), redirect: relayRedirectMode, signal: init?.signal,
  });
  if (!res.ok || (res.status >= 300 && res.status < 400)) return res;
  let relayBody = null;
  try {
    relayBody = JSON.parse((await res.text()).slice(0, 8192));
  } catch {
    relayBody = null;
  }
  if (!relayBody || relayBody.ok !== true) {
    return new Response(JSON.stringify({
      ok: false, error: String(relayBody?.error || 'Invalid QQ relay acknowledgement').slice(0, 240),
    }), { status: 502, headers: { 'Content-Type': 'application/json' } });
  }
  return new Response(JSON.stringify(relayBody), {
    status: res.status, headers: { 'Content-Type': 'application/json' },
  });
};

export default {
  ...app,
  scheduled(event, env, ctx) {
    currentEnv = env;
    return app.scheduled(event, env, ctx);
  },
  async fetch(request, env, ctx) {
    currentEnv = env;
    const url = new URL(request.url);
    if (url.hostname !== env.BOARD_HOST || url.protocol !== 'https:') return new Response(null,{status:403});
    const key = request.headers.get('CF-Connecting-IP') || 'unknown';
    const result = await env.AGY_RATE.limit({key});
    if (!result.success) return new Response('Too many requests',{status:429,headers:{'Retry-After':'10','Cache-Control':'no-store'}});
    const response = await app.fetch(request,env,ctx);
    const out = new Response(response.body,response);
    out.headers.set('X-Content-Type-Options','nosniff');
    out.headers.set('Referrer-Policy','no-referrer');
    out.headers.set('X-Frame-Options','DENY');
    out.headers.set('Strict-Transport-Security','max-age=2592000');
    return out;
  }
};
