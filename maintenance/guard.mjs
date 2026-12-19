import app from '../packages/worker/src/index.mjs';
export default {
  ...app,
  async fetch(request, env, ctx) {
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
