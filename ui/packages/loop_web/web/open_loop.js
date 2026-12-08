// Open Loop browser bridge: handles /api/v1/* fetch and /api/v1/events SSE for the Invar wasm32 app.
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const answers = [];
  const ready = () => { if (H.requestFrame) H.requestFrame(); };
  const push = (msg) => { answers.push(msg); ready(); };

  const request = ({ id, method, path, body }) => {
    const init = {
      method: method || 'GET',
      credentials: 'same-origin',
      headers: body ? { 'content-type': 'application/json' } : {},
      body: body || undefined,
    };
    fetch(path, init)
      .then(async (r) => push({ id, status: r.status, body: await r.text() }))
      .catch((e) => push({ id, status: 0, body: JSON.stringify({ code: 'offline', message: String(e) }) }));
  };

  let es = null;
  const subscribe = () => {
    if (es) es.close();
    if (typeof EventSource !== 'function') return;
    es = new EventSource('/api/v1/events', { withCredentials: true });
    let opened = false;
    es.onopen = () => {
      if (opened) push({ sse: '{}', event: 'resumed' });
      opened = true;
    };
    for (const ev of ['loop.created', 'loop.paused', 'loop.resumed', 'signal.ingested']) {
      es.addEventListener(ev, (m) => push({ sse: String(m.data), event: ev }));
    }
  };

  const prior = H.appCalls || {};
  H.appCalls = {
    said(name) {
      if (name === 'open_loop.answers') return answers.length ? JSON.stringify(answers.splice(0)) : '';
      if (name === 'open_loop.origin') return location.origin;
      return prior.said ? prior.said(name) : '';
    },
    tell(name, arg) {
      if (name === 'open_loop.request') { request(JSON.parse(arg)); return; }
      if (name === 'open_loop.subscribe') { subscribe(); return; }
      if (prior.tell) prior.tell(name, arg);
    },
  };
})();
