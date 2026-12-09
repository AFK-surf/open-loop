// Open Loop browser bridge: handles /api/v1/* fetch (with HttpOnly session cookie + optional Bearer token),
// parallel boot prefetch for /api/v1/auth/status -> /api/v1/loops (+ first loop detail) with synchronous
// Frame-1 handoff when already settled, initial theme sync matching web/index.html,
// OAuth redirect/error handling, and authenticated /api/v1/events SSE streaming.
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const TOKEN_KEY = 'open_loop_token';
  const PREFETCH_TTL_MS = 10000;
  const answers = [];
  const prefetched = new Map();
  let bootPrefetchUsed = false;
  const ready = () => { if (H.requestFrame) H.requestFrame(); };
  const push = (msg) => { answers.push(msg); ready(); };

  const initialDark = () => {
    try {
      const cls = document.documentElement.className;
      if (cls === 'd') return '1';
      if (cls === 'l') return '0';
      return window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches ? '1' : '0';
    } catch (_) {
      return '0';
    }
  };

  const readAuthError = () => {
    try {
      const params = new URLSearchParams(location.search || '');
      const code = params.get('auth_error');
      if (!code) return '';
      params.delete('auth_error');
      const next = location.pathname + (params.toString() ? `?${params.toString()}` : '') + location.hash;
      if (history && history.replaceState) history.replaceState(null, '', next);
      if (code === 'not_allowed') return 'Your GitHub account is not authorized for this instance.';
      if (code === 'invalid_state') return 'Sign-in session expired. Please try again.';
      return 'GitHub sign-in failed. Please try again.';
    } catch (_) {
      return '';
    }
  };
  const initialAuthError = readAuthError();

  const readToken = () => {
    try { return (window.sessionStorage && window.sessionStorage.getItem(TOKEN_KEY)) || ''; }
    catch (_) { return ''; }
  };
  const writeToken = (tok) => {
    const clean = String(tok || '').trim();
    prefetched.clear();
    bootPrefetchUsed = false;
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

  const trackPrefetch = (path, tok) => {
    const entry = { token: tok, ts: Date.now(), resolved: null, promise: null };
    entry.promise = fetchResponse('GET', path, '', tok).then((res) => {
      entry.resolved = res;
      return res;
    });
    prefetched.set(path, entry);
    return entry;
  };

  // Prefetch /api/v1/auth/status immediately in parallel with WASM compilation;
  // only prefetch /api/v1/loops (+ first loop detail) when already authenticated
  // so unauthenticated visitors see the clean Sign-In Gate with zero 401 noise.
  const startBootPrefetch = () => {
    if (typeof fetch !== 'function' || location.protocol === 'file:') return;
    const tok = readToken();
    const authEntry = trackPrefetch('/api/v1/auth/status', tok);
    authEntry.promise.then((authRes) => {
      if (authRes.status !== 200 || tok !== readToken()) return;
      try {
        const st = JSON.parse(authRes.body);
        if (st && st.auth_required && !st.authenticated) return;
      } catch (_) {
        return;
      }
      const loopsEntry = trackPrefetch('/api/v1/loops', tok);
      loopsEntry.promise.then((res) => {
        if (res.status !== 200 || tok !== readToken()) return;
        try {
          const parsed = JSON.parse(res.body);
          const first = parsed && Array.isArray(parsed.loops) ? parsed.loops[0] : null;
          if (!first || typeof first.id !== 'string' || !first.id) return;
          const detailPath = `/api/v1/loops/${encodeURIComponent(first.id)}`;
          if (prefetched.has(detailPath)) return;
          trackPrefetch(detailPath, tok);
        } catch (_) {}
      }).catch(() => {});
    }).catch(() => {});
  };

  const openExternal = (raw) => {
    const url = String(raw || '').trim();
    if (url.startsWith('https://') || url.startsWith('http://')) {
      window.open(url, '_blank', 'noopener,noreferrer');
    }
  };

  const navigateSameOrigin = (raw) => {
    const path = String(raw || '').trim();
    if (path.startsWith('/') && !path.startsWith('//')) {
      location.assign(path);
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
        bootPrefetchUsed = true;
        if (entry.resolved !== null) {
          push({ id, status: entry.resolved.status, body: entry.resolved.body });
        } else {
          entry.promise.then((res) => push({ id, status: res.status, body: res.body }));
        }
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
      } else if (bootPrefetchUsed) {
        prefetched.clear();
        bootPrefetchUsed = false;
        push({ sse: '{}', event: 'connected' });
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
      if (name === 'open_loop.initial_dark') return initialDark();
      if (name === 'open_loop.auth_error') return initialAuthError;
      return prior.said ? prior.said(name) : '';
    },
    tell(name, arg) {
      if (name === 'open_loop.request') { request(JSON.parse(arg)); return; }
      if (name === 'open_loop.subscribe') { subscribe(); return; }
      if (name === 'open_loop.unsubscribe') { stopSse(); hasConnectedOnce = false; return; }
      if (name === 'open_loop.set_token') { writeToken(arg); subscribe(); return; }
      if (name === 'open_loop.open_url') { openExternal(arg); return; }
      if (name === 'open_loop.navigate') { navigateSameOrigin(arg); return; }
      if (prior.tell) prior.tell(name, arg);
    },
  };

  startBootPrefetch();
})();
