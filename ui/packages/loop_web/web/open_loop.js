// Open Loop browser bridge: handles /api/v1/* fetch (with optional Bearer token),
// parallel boot prefetch for /api/v1/loops (+ first loop detail),
// and authenticated /api/v1/events SSE streaming for the Invar wasm32 app.
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const TOKEN_KEY = 'open_loop_token';
  const PREFETCH_TTL_MS = 10000;
  const answers = [];
  const prefetched = new Map();
  const ready = () => { if (H.requestFrame) H.requestFrame(); };
  const push = (msg) => { answers.push(msg); ready(); };

  const readToken = () => {
    try { return (window.sessionStorage && window.sessionStorage.getItem(TOKEN_KEY)) || ''; }
    catch (_) { return ''; }
  };
  const writeToken = (tok) => {
    const clean = String(tok || '').trim();
    prefetched.clear();
    try {
      if (window.sessionStorage) {
        if (clean) window.sessionStorage.setItem(TOKEN_KEY, clean);
        else window.sessionStorage.removeItem(TOKEN_KEY);
      }
    } catch (_) {}
  };
  const authHeaders = (hasBody, tokenOverride) => {
    const headers = {};
    if (hasBody) headers['content-type'] = 'application/json';
    const tok = tokenOverride !== undefined ? tokenOverride : readToken();
    if (tok) headers['authorization'] = `Bearer ${tok}`;
    return headers;
  };

  const fetchResponse = (method, path, body, tokenSnapshot) => {
    const hasBody = body !== undefined && body !== null && body !== '';
    const init = {
      method: method || 'GET',
      credentials: 'same-origin',
      headers: authHeaders(hasBody, tokenSnapshot),
      body: hasBody ? body : undefined,
    };
    return fetch(path, init)
      .then(async (r) => ({ status: r.status, body: await r.text() }))
      .catch((e) => ({ status: 0, body: JSON.stringify({ code: 'offline', message: String(e) }) }));
  };

  // Start fetching initial loop list (+ first loop detail) immediately in parallel
  // with WASM compilation so Frame 1 renders populated data without a second wait.
  const startBootPrefetch = () => {
    if (typeof fetch !== 'function' || location.protocol === 'file:') return;
    const tok = readToken();
    const loopsPath = '/api/v1/loops';
    const loopsPromise = fetchResponse('GET', loopsPath, '', tok);
    prefetched.set(loopsPath, { token: tok, ts: Date.now(), promise: loopsPromise });
    loopsPromise.then((res) => {
      if (res.status !== 200 || tok !== readToken()) return;
      try {
        const parsed = JSON.parse(res.body);
        const first = parsed && Array.isArray(parsed.loops) ? parsed.loops[0] : null;
        if (!first || typeof first.id !== 'string' || !first.id) return;
        const detailPath = `/api/v1/loops/${encodeURIComponent(first.id)}`;
        if (prefetched.has(detailPath)) return;
        const detailPromise = fetchResponse('GET', detailPath, '', tok);
        prefetched.set(detailPath, { token: tok, ts: Date.now(), promise: detailPromise });
      } catch (_) {}
    }).catch(() => {});
  };

  const openExternal = (raw) => {
    const url = String(raw || '').trim();
    if (url.startsWith('https://') || url.startsWith('http://')) {
      window.open(url, '_blank', 'noopener,noreferrer');
    }
  };

  const request = ({ id, method, path, body }) => {
    const verb = (method || 'GET').toUpperCase();
    if (verb !== 'GET') {
      prefetched.clear();
    } else if (prefetched.has(path)) {
      const entry = prefetched.get(path);
      prefetched.delete(path);
      if (entry && entry.token === readToken() && (Date.now() - entry.ts) <= PREFETCH_TTL_MS) {
        entry.promise.then((res) => push({ id, status: res.status, body: res.body }));
        return;
      }
    }
    fetchResponse(verb, path, body).then((res) => push({ id, status: res.status, body: res.body }));
  };

  let sseAbort = null;
  let sseTimer = null;
  let sseGen = 0;
  let hasConnectedOnce = false;

  const stopSse = () => {
    sseGen += 1;
    if (sseTimer) { clearTimeout(sseTimer); sseTimer = null; }
    if (sseAbort) { sseAbort.abort(); sseAbort = null; }
  };

  const subscribe = () => {
    stopSse();
    const myGen = sseGen;
    const ctrl = new AbortController();
    sseAbort = ctrl;
    const scheduleReconnect = () => {
      if (myGen !== sseGen) return;
      sseTimer = setTimeout(() => { if (myGen === sseGen) subscribe(); }, 2500);
    };
    fetch('/api/v1/events', {
      method: 'GET',
      credentials: 'same-origin',
      headers: Object.assign({ accept: 'text/event-stream' }, authHeaders(false)),
      signal: ctrl.signal,
    }).then(async (resp) => {
      if (myGen !== sseGen) return;
      if (!resp.ok || !resp.body) {
        if (resp.status !== 401 && resp.status !== 403) scheduleReconnect();
        return;
      }
      if (hasConnectedOnce) {
        push({ sse: '{}', event: 'reconnected' });
      }
      hasConnectedOnce = true;
      const reader = resp.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      let evName = '';
      let dataLines = [];
      const flush = () => {
        if (evName && evName !== 'ping' && evName !== 'heartbeat') {
          push({ sse: dataLines.join('\n') || '{}', event: evName });
        }
        evName = '';
        dataLines = [];
      };
      while (myGen === sseGen) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let nl = buf.indexOf('\n');
        while (nl !== -1) {
          const line = buf.slice(0, nl).replace(/\r$/, '');
          buf = buf.slice(nl + 1);
          if (line === '') flush();
          else if (line.startsWith('event:')) evName = line.slice(6).trim();
          else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
          nl = buf.indexOf('\n');
        }
      }
      scheduleReconnect();
    }).catch(() => {
      if (myGen === sseGen) scheduleReconnect();
    });
  };

  const prior = H.appCalls || {};
  H.appCalls = {
    said(name) {
      if (name === 'open_loop.answers') return answers.length ? JSON.stringify(answers.splice(0)) : '';
      if (name === 'open_loop.origin') return location.origin;
      if (name === 'open_loop.has_token') return readToken() ? '1' : '';
      return prior.said ? prior.said(name) : '';
    },
    tell(name, arg) {
      if (name === 'open_loop.request') { request(JSON.parse(arg)); return; }
      if (name === 'open_loop.subscribe') { subscribe(); return; }
      if (name === 'open_loop.set_token') { writeToken(arg); subscribe(); return; }
      if (name === 'open_loop.open_url') { openExternal(arg); return; }
      if (prior.tell) prior.tell(name, arg);
    },
  };

  startBootPrefetch();
})();
