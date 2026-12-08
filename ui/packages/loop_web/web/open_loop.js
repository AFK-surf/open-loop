// Open Loop browser bridge: handles /api/v1/* fetch (with optional Bearer token)
// and authenticated /api/v1/events SSE streaming for the Invar wasm32 app.
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const TOKEN_KEY = 'open_loop_token';
  const answers = [];
  const ready = () => { if (H.requestFrame) H.requestFrame(); };
  const push = (msg) => { answers.push(msg); ready(); };

  const readToken = () => {
    try { return (window.sessionStorage && window.sessionStorage.getItem(TOKEN_KEY)) || ''; }
    catch (_) { return ''; }
  };
  const writeToken = (tok) => {
    const clean = String(tok || '').trim();
    try {
      if (window.sessionStorage) {
        if (clean) window.sessionStorage.setItem(TOKEN_KEY, clean);
        else window.sessionStorage.removeItem(TOKEN_KEY);
      }
    } catch (_) {}
  };
  const authHeaders = (hasBody) => {
    const headers = {};
    if (hasBody) headers['content-type'] = 'application/json';
    const tok = readToken();
    if (tok) headers['authorization'] = `Bearer ${tok}`;
    return headers;
  };

  const openExternal = (raw) => {
    const url = String(raw || '').trim();
    if (url.startsWith('https://') || url.startsWith('http://')) {
      window.open(url, '_blank', 'noopener,noreferrer');
    }
  };

  const request = ({ id, method, path, body }) => {
    const hasBody = body !== undefined && body !== null && body !== '';
    const init = {
      method: method || 'GET',
      credentials: 'same-origin',
      headers: authHeaders(hasBody),
      body: hasBody ? body : undefined,
    };
    fetch(path, init)
      .then(async (r) => push({ id, status: r.status, body: await r.text() }))
      .catch((e) => push({ id, status: 0, body: JSON.stringify({ code: 'offline', message: String(e) }) }));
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
})();
