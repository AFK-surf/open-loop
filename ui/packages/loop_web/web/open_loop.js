// Open Loop minimal browser DOM/BOM bridge.
// HTTP requests, SSE streaming/parsing/reconnect, clipboard, and external URLs
// run in pure Pion (`hostapi::http_open`, `sse`, `hostapi::clipboard_set_then`,
// `hostapi::open_url`). This file retains only browser-specific glue:
//   - location/history/storage boot state & OAuth redirect handoff
//   - prefers-color-scheme dark detection, timezone offset, current year
//   - optional pre-Wasm parallel boot prefetch (consumed once by Pion)
(() => {
  const H = window.__mbhost;
  if (!H) return;
  const LEGACY_TOKEN_KEY = 'open_loop_token';
  const WS_STORAGE_KEY = 'open_loop_workspace';
  const NEXT_PATH_KEY = 'open_loop_next_path';
  const PREFETCH_TTL_MS = 10000;
  try {
    if (window.sessionStorage) window.sessionStorage.removeItem(LEGACY_TOKEN_KEY);
  } catch (_) {}

  const answers = [];
  const prefetched = new Map();
  let prefetchGen = 0;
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
    const loopId = segs.length >= off + 2 && segs[off] === 'loops' ? segs[off + 1] : '';
    return { wsId, loopId };
  };

  const loadStoredWorkspace = () => {
    try { return (window.localStorage && window.localStorage.getItem(WS_STORAGE_KEY)) || ''; } catch (_) { return ''; }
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

  const GH_ERRORS = {
    not_configured: 'GitHub App integration is not enabled on this server.',
    access_denied: 'Your GitHub account could not be verified for that installation.',
    invalid_state: 'GitHub connection session expired. Please try again.',
    forbidden: 'You do not have permission to connect GitHub to this workspace.',
    signin_required: 'Please sign in with GitHub before connecting an installation.',
  };
  const GH_NOTICES = {
    connected: 'GitHub account connected to this workspace.',
    already_connected: 'All accessible GitHub accounts are already connected to this workspace.',
    install_requested: 'Installation request sent to your organization admin. Once approved, click Connect Existing.',
    pick_account: 'Select the GitHub account you want to connect to this workspace.',
  };
  const AUTH_ERRORS = {
    not_allowed: 'Your GitHub account is not authorized for this instance.',
    invite_invalid: 'This workspace invite link is invalid, expired, or revoked.',
    invalid_state: 'Sign-in session expired. Please try again.',
  };

  const readBootState = () => {
    try {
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
      if (pathCtx.loopId) bootLoopId = pathCtx.loopId;
      const params = new URLSearchParams(location.search || '');
      let dirty = false;
      const take = (k) => {
        const v = (params.get(k) || '').trim();
        if (v) { params.delete(k); dirty = true; }
        return v;
      };
      const wsParam = take('workspace');
      if (wsParam) { activeWorkspace = wsParam; saveStoredWorkspace(wsParam); }
      const invParam = take('invite');
      if (invParam) pendingInvite = invParam;
      if (take('invite_error')) initialAuthError = AUTH_ERRORS.invite_invalid;
      const ghErr = take('github_error');
      if (ghErr) initialGitHubError = GH_ERRORS[ghErr] || 'Could not connect the GitHub App installation. Please try again.';
      const ghNotice = take('github_notice');
      if (ghNotice && GH_NOTICES[ghNotice]) initialGitHubNotice = GH_NOTICES[ghNotice];
      const authErr = take('auth_error');
      if (authErr) initialAuthError = AUTH_ERRORS[authErr] || 'GitHub sign-in failed. Please try again.';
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

  const clearPrefetch = () => {
    prefetchGen += 1;
    prefetched.clear();
  };

  const trackPrefetch = (path, gen, ws) => {
    const headers = ws ? { 'x-open-loop-workspace': ws } : {};
    const entry = { gen, ws, ts: Date.now(), resolved: null, taken: false };
    entry.promise = fetch(path, { method: 'GET', credentials: 'same-origin', headers })
      .then(async (r) => ({ status: r.status, body: await r.text() }))
      .catch(() => null)
      .then((res) => {
        if (gen !== prefetchGen) return null;
        entry.resolved = res;
        return res;
      });
    if (gen === prefetchGen) prefetched.set(path, entry);
    return entry;
  };

  const takePrefetch = (path) => {
    if (!prefetched.has(path)) return '';
    const entry = prefetched.get(path);
    if (!entry || entry.gen !== prefetchGen || entry.taken || (Date.now() - entry.ts) > PREFETCH_TTL_MS) {
      prefetched.delete(path);
      return '';
    }
    if (entry.ws !== activeWorkspace) {
      prefetched.delete(path);
      return '';
    }
    // If still in-flight, mark taken so a later GET does not reuse the stale settled entry,
    // while allowing the original auth chain to finish prefetching follow-ups if gen matches.
    if (entry.resolved === null) {
      entry.taken = true;
      return '';
    }
    prefetched.delete(path);
    return JSON.stringify(entry.resolved);
  };

  const startBootPrefetch = () => {
    if (typeof fetch !== 'function' || location.protocol === 'file:') return;
    const gen = prefetchGen;
    const startWs = activeWorkspace;
    trackPrefetch('/api/v1/auth/status', gen, startWs).promise.then((authRes) => {
      if (gen !== prefetchGen || !authRes || authRes.status !== 200) return;
      let nextWs = startWs;
      try {
        const st = JSON.parse(authRes.body);
        if (st && st.auth_required && !st.authenticated) return;
        if (st && typeof st.active_workspace === 'string' && st.active_workspace) {
          nextWs = st.active_workspace;
          if (gen !== prefetchGen) return;
          activeWorkspace = nextWs;
          saveStoredWorkspace(nextWs);
          const authEntry = prefetched.get('/api/v1/auth/status');
          if (authEntry && authEntry.gen === gen) authEntry.ws = nextWs;
        }
      } catch (_) { return; }
      if (gen !== prefetchGen || pendingInvite) return;
      trackPrefetch('/api/v1/loops', gen, nextWs).promise.then((res) => {
        if (gen !== prefetchGen || !res || res.status !== 200) return;
        try {
          const parsed = JSON.parse(res.body);
          const list = parsed && Array.isArray(parsed.loops) ? parsed.loops : [];
          const target = (bootLoopId && list.find((l) => l && l.id === bootLoopId)) || list[0] || null;
          if (!target || typeof target.id !== 'string' || !target.id) return;
          const detailPath = `/api/v1/loops/${encodeURIComponent(target.id)}`;
          if (gen === prefetchGen && !prefetched.has(detailPath)) trackPrefetch(detailPath, gen, nextWs);
        } catch (_) {}
      }).catch(() => {});
    }).catch(() => {});
  };

  const navigateSameOrigin = (raw) => {
    const path = String(raw || '').trim();
    if (!path.startsWith('/') || path.startsWith('//')) return;
    try {
      if ((path === '/api/v1/auth/github' || path.startsWith('/api/v1/auth/github?')) && window.sessionStorage) {
        const cur = safeAppPath(location.pathname);
        if (cur && cur !== '/') window.sessionStorage.setItem(NEXT_PATH_KEY, cur);
        else window.sessionStorage.removeItem(NEXT_PATH_KEY);
      }
    } catch (_) {}
    location.assign(path);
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

  const prior = H.appCalls || {};
  H.appCalls = {
    said(name) {
      if (name === 'open_loop.answers') return answers.length ? JSON.stringify(answers.splice(0)) : '';
      if (name.startsWith('open_loop.take_prefetch:')) return takePrefetch(name.slice(24));
      if (name === 'open_loop.active_workspace') return activeWorkspace;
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
      if (name === 'open_loop.set_workspace') {
        const next = String(arg || '').trim();
        if (next !== activeWorkspace) clearPrefetch();
        activeWorkspace = next;
        saveStoredWorkspace(next);
        return;
      }
      if (name === 'open_loop.clear_prefetch') { clearPrefetch(); return; }
      if (name === 'open_loop.clear_invite') { pendingInvite = ''; return; }
      if (name === 'open_loop.push_path') { syncHistoryPath(arg, true); return; }
      if (name === 'open_loop.replace_path') { syncHistoryPath(arg, false); return; }
      if (name === 'open_loop.navigate') { navigateSameOrigin(arg); return; }
      if (prior.tell) prior.tell(name, arg);
    },
  };

  startBootPrefetch();
})();
