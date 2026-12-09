// Open Loop browser bridge: handles /api/v1/* fetch (with HttpOnly session cookie
// and active X-Open-Loop-Workspace scoping), parallel boot prefetch, invite URL
// handoff (`/?invite=ol_inv_...`), clipboard copy, and workspace-scoped SSE.
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const LEGACY_TOKEN_KEY = 'open_loop_token';
  const WS_STORAGE_KEY = 'open_loop_workspace';
  const NEXT_PATH_KEY = 'open_loop_next_path';
  try {
    if (window.sessionStorage) window.sessionStorage.removeItem(LEGACY_TOKEN_KEY);
  } catch (_) {}
  const PREFETCH_TTL_MS = 10000;
  const answers = [];
  const prefetched = new Map();
  let bootPrefetchUsed = false;
  const ready = () => { if (H.requestFrame) H.requestFrame(); };
  const push = (msg) => { answers.push(msg); ready(); };

  const safeAppPath = (raw) => {
    const p = String(raw || '').trim();
    if (!p.startsWith('/') || p.startsWith('//') || p.includes('?') || p.includes('#')) return '';
    return p;
  };

  const parsePathContext = (pathname) => {
    const segs = String(pathname || '')
      .split('/')
      .filter(Boolean)
      .map((s) => {
        try { return decodeURIComponent(s).trim(); } catch (_) { return s.trim(); }
      });
    let wsId = '';
    let off = 0;
    if (segs.length >= 2 && segs[0] === 'w') {
      wsId = segs[1];
      off = 2;
    }
    let loopId = '';
    if (segs.length >= off + 2 && segs[off] === 'loops') {
      loopId = segs[off + 1];
    }
    return { wsId, loopId };
  };

  const loadStoredWorkspace = () => {
    try {
      return (window.localStorage && window.localStorage.getItem(WS_STORAGE_KEY)) || '';
    } catch (_) {
      return '';
    }
  };
  const saveStoredWorkspace = (wsId) => {
    try {
      if (!window.localStorage) return;
      if (wsId) window.localStorage.setItem(WS_STORAGE_KEY, wsId);
      else window.localStorage.removeItem(WS_STORAGE_KEY);
    } catch (_) {}
  };

  let activeWorkspace = loadStoredWorkspace();
  let bootLoopId = '';
  let pendingInvite = '';
  let initialAuthError = '';
  let initialGitHubError = '';
  let initialGitHubNotice = '';

  const readBootState = () => {
    try {
      // Unconditionally consume any saved OAuth post-login path so failures/invites never leave stale state.
      let savedNext = '';
      if (window.sessionStorage) {
        savedNext = safeAppPath(window.sessionStorage.getItem(NEXT_PATH_KEY));
        window.sessionStorage.removeItem(NEXT_PATH_KEY);
      }
      if (location.pathname === '/' && !location.search && savedNext && savedNext !== '/' && history && history.replaceState) {
        history.replaceState(null, '', savedNext);
      }
      const pathCtx = parsePathContext(location.pathname);
      if (pathCtx.wsId) {
        activeWorkspace = pathCtx.wsId;
        saveStoredWorkspace(pathCtx.wsId);
      }
      if (pathCtx.loopId) {
        bootLoopId = pathCtx.loopId;
      }
      const params = new URLSearchParams(location.search || '');
      let dirty = false;
      const wsParam = (params.get('workspace') || '').trim();
      if (wsParam) {
        activeWorkspace = wsParam;
        saveStoredWorkspace(wsParam);
        params.delete('workspace');
        dirty = true;
      }
      const invParam = (params.get('invite') || '').trim();
      if (invParam) {
        pendingInvite = invParam;
        params.delete('invite');
        dirty = true;
      }
      const invErr = (params.get('invite_error') || '').trim();
      if (invErr) {
        initialAuthError = 'This workspace invite link is invalid, expired, or revoked.';
        params.delete('invite_error');
        dirty = true;
      }
      const ghErr = (params.get('github_error') || '').trim();
      if (ghErr) {
        params.delete('github_error');
        dirty = true;
        if (ghErr === 'not_configured') initialGitHubError = 'GitHub App integration is not enabled on this server.';
        else if (ghErr === 'access_denied') initialGitHubError = 'Your GitHub account could not be verified for that installation.';
        else if (ghErr === 'invalid_state') initialGitHubError = 'GitHub connection session expired. Please try again.';
        else if (ghErr === 'forbidden') initialGitHubError = 'You do not have permission to connect GitHub to this workspace.';
        else if (ghErr === 'signin_required') initialGitHubError = 'Please sign in with GitHub before connecting an installation.';
        else initialGitHubError = 'Could not connect the GitHub App installation. Please try again.';
      }
      const ghNotice = (params.get('github_notice') || '').trim();
      if (ghNotice) {
        params.delete('github_notice');
        dirty = true;
        if (ghNotice === 'connected') initialGitHubNotice = 'GitHub account connected to this workspace.';
        else if (ghNotice === 'already_connected') initialGitHubNotice = 'All accessible GitHub accounts are already connected to this workspace.';
        else if (ghNotice === 'install_requested') initialGitHubNotice = 'Installation request sent to your organization admin. Once approved, click Connect Existing.';
        else if (ghNotice === 'pick_account') initialGitHubNotice = 'Select the GitHub account you want to connect to this workspace.';
      }
      const code = (params.get('auth_error') || '').trim();
      if (code) {
        params.delete('auth_error');
        dirty = true;
        if (code === 'not_allowed') initialAuthError = 'Your GitHub account is not authorized for this instance.';
        else if (code === 'invite_invalid') initialAuthError = 'This workspace invite link is invalid, expired, or revoked.';
        else if (code === 'invalid_state') initialAuthError = 'Sign-in session expired. Please try again.';
        else initialAuthError = 'GitHub sign-in failed. Please try again.';
      }
      if (dirty && history && history.replaceState) {
        const nextBase = wsParam && location.pathname === '/' ? `/w/${encodeURIComponent(wsParam)}` : location.pathname;
        const next = nextBase + (params.toString() ? `?${params.toString()}` : '') + location.hash;
        history.replaceState(null, '', next);
      }
    } catch (_) {}
  };
  readBootState();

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

  const authHeaders = (hasBody) => {
    const headers = {};
    if (hasBody) headers['content-type'] = 'application/json';
    if (activeWorkspace) headers['x-open-loop-workspace'] = activeWorkspace;
    return headers;
  };

  const fetchResponse = (method, path, body) => {
    const hasBody = body !== undefined && body !== null && body !== '';
    const init = {
      method: method || 'GET',
      credentials: 'same-origin',
      headers: authHeaders(hasBody),
      body: hasBody ? body : undefined,
    };
    return fetch(path, init)
      .then(async (r) => ({ status: r.status, body: await r.text() }))
      .catch((e) => ({ status: 0, body: JSON.stringify({ code: 'offline', message: String(e) }) }));
  };

  const trackPrefetch = (path) => {
    const entry = { ts: Date.now(), resolved: null, promise: null };
    entry.promise = fetchResponse('GET', path, '').then((res) => {
      entry.resolved = res;
      return res;
    });
    prefetched.set(path, entry);
    return entry;
  };

  const startBootPrefetch = () => {
    if (typeof fetch !== 'function' || location.protocol === 'file:') return;
    const authEntry = trackPrefetch('/api/v1/auth/status');
    authEntry.promise.then((authRes) => {
      if (authRes.status !== 200) return;
      try {
        const st = JSON.parse(authRes.body);
        if (st && st.auth_required && !st.authenticated) return;
        if (st && typeof st.active_workspace === 'string' && st.active_workspace) {
          activeWorkspace = st.active_workspace;
          saveStoredWorkspace(activeWorkspace);
        }
      } catch (_) {
        return;
      }
      if (pendingInvite) return;
      const loopsEntry = trackPrefetch('/api/v1/loops');
      loopsEntry.promise.then((res) => {
        if (res.status !== 200) return;
        try {
          const parsed = JSON.parse(res.body);
          const list = parsed && Array.isArray(parsed.loops) ? parsed.loops : [];
          const target = (bootLoopId && list.find((l) => l && l.id === bootLoopId)) || list[0] || null;
          if (!target || typeof target.id !== 'string' || !target.id) return;
          const detailPath = `/api/v1/loops/${encodeURIComponent(target.id)}`;
          if (prefetched.has(detailPath)) return;
          trackPrefetch(detailPath);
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
      try {
        if ((path === '/api/v1/auth/github' || path.startsWith('/api/v1/auth/github?')) && window.sessionStorage) {
          const cur = safeAppPath(location.pathname);
          if (cur && cur !== '/') window.sessionStorage.setItem(NEXT_PATH_KEY, cur);
          else window.sessionStorage.removeItem(NEXT_PATH_KEY);
        }
      } catch (_) {}
      location.assign(path);
    }
  };

  const syncHistoryPath = (raw, pushEntry) => {
    const next = safeAppPath(raw);
    if (!next || !history) return;
    if (next === location.pathname && !location.search) return;
    try {
      if (pushEntry && history.pushState) history.pushState(null, '', next);
      else if (history.replaceState) history.replaceState(null, '', next);
    } catch (_) {}
  };

  window.addEventListener('popstate', () => {
    push({ popstate: location.pathname || '/' });
  });

  const copyFallback = (text) => {
    try {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      document.execCommand('copy');
      document.body.removeChild(ta);
    } catch (_) {}
  };

  const copyText = (raw) => {
    const text = String(raw || '');
    if (!text) return;
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).catch(() => copyFallback(text));
        return;
      }
    } catch (_) {}
    copyFallback(text);
  };

  const request = ({ id, method, path, body }) => {
    const verb = (method || 'GET').toUpperCase();
    if (verb !== 'GET') {
      prefetched.clear();
    } else if (prefetched.has(path)) {
      const entry = prefetched.get(path);
      prefetched.delete(path);
      if (entry && (Date.now() - entry.ts) <= PREFETCH_TTL_MS) {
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
  let sseRunning = false;

  const stopSse = () => {
    sseRunning = false;
    sseGen += 1;
    if (sseTimer) { clearTimeout(sseTimer); sseTimer = null; }
    if (sseAbort) { sseAbort.abort(); sseAbort = null; }
  };

  const subscribe = () => {
    stopSse();
    sseRunning = true;
    const myGen = sseGen;
    const ctrl = new AbortController();
    sseAbort = ctrl;
    const scheduleReconnect = () => {
      if (myGen !== sseGen) return;
      sseTimer = setTimeout(() => { if (myGen === sseGen) subscribe(); }, 2500);
    };
    const ssePath = activeWorkspace
      ? `/api/v1/events?workspace=${encodeURIComponent(activeWorkspace)}`
      : '/api/v1/events';
    fetch(ssePath, {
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

  const setActiveWorkspace = (raw) => {
    const next = String(raw || '').trim();
    const changed = next !== activeWorkspace;
    activeWorkspace = next;
    saveStoredWorkspace(next);
    if (changed) {
      prefetched.clear();
      if (sseRunning) {
        hasConnectedOnce = false;
        subscribe();
      }
    }
  };

  const prior = H.appCalls || {};
  H.appCalls = {
    said(name) {
      if (name === 'open_loop.answers') return answers.length ? JSON.stringify(answers.splice(0)) : '';
      if (name === 'open_loop.origin') return location.origin;
      if (name === 'open_loop.initial_dark') return initialDark();
      if (name === 'open_loop.auth_error') return initialAuthError;
      if (name === 'open_loop.github_error') { const v = initialGitHubError; initialGitHubError = ''; return v; }
      if (name === 'open_loop.github_notice') { const v = initialGitHubNotice; initialGitHubNotice = ''; return v; }
      if (name === 'open_loop.pending_invite') return pendingInvite;
      if (name === 'open_loop.pathname') return location.pathname || '/';
      if (name === 'open_loop.tz_offset_min') return String(-new Date().getTimezoneOffset());
      if (name === 'open_loop.ref_year') return String(new Date().getFullYear());
      return prior.said ? prior.said(name) : '';
    },
    tell(name, arg) {
      if (name === 'open_loop.request') { request(JSON.parse(arg)); return; }
      if (name === 'open_loop.subscribe') { subscribe(); return; }
      if (name === 'open_loop.unsubscribe') { stopSse(); hasConnectedOnce = false; return; }
      if (name === 'open_loop.set_workspace') { setActiveWorkspace(arg); return; }
      if (name === 'open_loop.clear_invite') { pendingInvite = ''; return; }
      if (name === 'open_loop.push_path') { syncHistoryPath(arg, true); return; }
      if (name === 'open_loop.replace_path') { syncHistoryPath(arg, false); return; }
      if (name === 'open_loop.copy') { copyText(arg); return; }
      if (name === 'open_loop.open_url') { openExternal(arg); return; }
      if (name === 'open_loop.navigate') { navigateSameOrigin(arg); return; }
      if (prior.tell) prior.tell(name, arg);
    },
  };

  startBootPrefetch();
})();
