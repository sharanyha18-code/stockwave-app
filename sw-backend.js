// StockWave ↔ Supabase bridge
// Replaces the old Render server + socket.io. The pages keep calling
// `${API}/api/...` and `io(API)` exactly as before; this file answers those
// calls using Supabase instead.
(function () {
  var cfg = window.STOCKWAVE_CONFIG || {};
  var API_BASE = 'https://api.stockwave.internal';
  window.SW_API = API_BASE;

  if (!window.supabase || !cfg.SUPABASE_URL || !cfg.SUPABASE_KEY) {
    console.error('StockWave: Supabase is not configured. Check config.js');
  }
  var sb = window.supabase.createClient(cfg.SUPABASE_URL, cfg.SUPABASE_KEY, {
    auth: { persistSession: false, autoRefreshToken: false }
  });
  window.swSupabase = sb;

  function jsonResponse(status, body) {
    return new Response(JSON.stringify(body), {
      status: status, headers: { 'Content-Type': 'application/json' }
    });
  }

  function readToken(headers) {
    if (!headers) return null;
    var v = null;
    if (typeof headers.get === 'function') v = headers.get('Authorization');
    else v = headers.Authorization || headers.authorization || null;
    if (!v) return null;
    var parts = String(v).split(' ');
    return parts[1] || null;
  }

  async function callApi(path, method, body, token) {
    var res = await sb.rpc('sw_api', {
      p_path: path, p_method: method, p_body: body || {}, p_token: token || null
    });
    if (res.error) throw new Error(res.error.message || 'Server error');
    return res.data; // { status, body }
  }
  window.swApi = callApi;

  // ── fetch: route `${API}/...` to Supabase ─────────────────────────────────
  var realFetch = window.fetch.bind(window);
  window.fetch = async function (input, init) {
    init = init || {};
    var url = typeof input === 'string' ? input : (input && input.url) || '';
    if (url.indexOf(API_BASE) !== 0) return realFetch(input, init);

    var path = url.slice(API_BASE.length) || '/';
    var method = (init.method || 'GET').toUpperCase();
    var body = {};
    if (init.body) { try { body = JSON.parse(init.body); } catch (e) { body = {}; } }
    var token = readToken(init.headers);

    try {
      var r = await callApi(path, method, body, token);
      return jsonResponse(r.status, r.body);
    } catch (e) {
      // Network problem: behave like the old server being unreachable.
      throw new TypeError('Failed to reach StockWave server: ' + e.message);
    }
  };

  // ── io(): live events from the sw_events table ────────────────────────────
  var handlers = {};
  var lastId = null;
  var started = false;

  function dispatch(evt) {
    if (lastId !== null && evt.id <= lastId) return;
    lastId = evt.id;
    (handlers[evt.event] || []).forEach(function (cb) {
      try { cb(evt.payload || {}); } catch (e) { console.error(e); }
    });
  }

  async function catchUp() {
    try {
      var r = await callApi('/api/events?since=' + (lastId || 0), 'GET', {}, null);
      if (lastId === null) { lastId = r.body.latest || 0; return; }
      (r.body.events || []).forEach(dispatch);
    } catch (e) { /* try again next round */ }
  }

  async function start() {
    if (started) return;
    started = true;
    await catchUp(); // remember where "now" is so old events are not replayed

    sb.channel('stockwave-events')
      .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'sw_events' },
          function (msg) { if (msg && msg.new) dispatch(msg.new); })
      .subscribe();

    // Safety net in case a live message is missed.
    setInterval(catchUp, 15000);

    // Leaderboards refresh on their own every 20 s (instead of after every save).
    setInterval(function () {
      (handlers['leaderboard-update'] || []).forEach(function (cb) { try { cb({}); } catch (e) {} });
    }, 20000);

    // Students who join late still see a running session timer.
    try {
      var s = await callApi('/api/market-state', 'GET', {}, null);
      if (s.body && s.body.sessionActive && s.body.sessionEndTime &&
          new Date(s.body.sessionEndTime) > new Date()) {
        (handlers['session-start'] || []).forEach(function (cb) {
          try { cb({ endTime: s.body.sessionEndTime }); } catch (e) {}
        });
      }
    } catch (e) {}
  }

  var socket = {
    on: function (event, cb) {
      (handlers[event] = handlers[event] || []).push(cb);
      return socket;
    },
    off: function (event) { delete handlers[event]; return socket; },
    emit: function () { return socket; },
    connected: true
  };

  window.io = function () {
    setTimeout(start, 0);
    return socket;
  };
})();
