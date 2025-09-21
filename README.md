[monitor_bolton.py](https://github.com/user-attachments/files/22452589/monitor_bolton.py)
# Monitor-Beta-
This is a bootstrapping System monitor for your AI stack. Modular standalone easy to use single line import into your .py (Beta)


# monitor_bolton.py — universal Semodius monitor (real-time, auto-mount, SSE)
# Drop alongside your other bolt-ons; it auto-mounts into the main Flask app.
# No new installs required beyond Flask + psutil (already in your stack).

import os, psutil, threading, time, json, socket, traceback, queue
from datetime import datetime
from flask import Blueprint, jsonify, Response, request
import autoscale_bolton
import fps_bolton




APP_NAME = "Monitor"
VER = "1.0.0"

_MON = Blueprint("monitor", __name__, url_prefix="/monitor")

# -------- in-memory state (fast, no DB required) --------
_state = {
    "host": socket.gethostname(),
    "cpu": 0.0,               # %
    "ram": 0.0,               # %
    "swap": 0.0,              # %
    "disk": 0.0,              # % of system drive
    "net": {"sent_bps": 0, "recv_bps": 0},   # bytes/sec (approx per tick)
    "proc_count": 0,          # running PIDs count
    "uptime_s": 0,            # seconds since boot
    "last_update": None,      # ISO ts
}

# bookkeeping
_started = False
_thread = None

# -------- monitor loop (always starts on mount) --------
def _monitor_loop():
    try:
        boot_time = getattr(psutil, "boot_time", lambda: time.time())()
    except Exception:
        boot_time = time.time()

    try:
        prev = psutil.net_io_counters()
    except Exception:
        class _Z: bytes_sent=0; bytes_recv=0
        prev = _Z()

    while True:
        try:
            cpu  = psutil.cpu_percent(interval=None)
            vm   = psutil.virtual_memory()
            sw   = psutil.swap_memory()
            du   = psutil.disk_usage(os.path.abspath(os.sep))
            pids = psutil.pids()
            now  = time.time()
            try:
                curr = psutil.net_io_counters()
                sent_bps = max(0, curr.bytes_sent - prev.bytes_sent)
                recv_bps = max(0, curr.bytes_recv - prev.bytes_recv)
                prev = curr
            except Exception:
                sent_bps = recv_bps = 0

            _state.update({
                "cpu": float(cpu),
                "ram": float(vm.percent),
                "swap": float(sw.percent),
                "disk": float(du.percent),
                "proc_count": int(len(pids)),
                "uptime_s": int(now - boot_time),
                "net": {"sent_bps": int(sent_bps), "recv_bps": int(recv_bps)},
                "last_update": datetime.utcnow().isoformat(timespec="seconds"),
            })
        except Exception as e:
            print(f"[{APP_NAME}] monitor error:", e)
            traceback.print_exc()

        # tick ~1s; autoscale later can modulate this if desired
        time.sleep(1.0)

# -------- SSE stream generator (per-connection) --------
def _sse_stream(poll_ms=1000):
    # Simple server-sent events: push a fresh snapshot every poll_ms
    try:
        # First immediate snapshot
        yield f"event: snapshot\ndata: {json.dumps(_state)}\n\n"
        # Subsequent snapshots
        interval = max(0.2, float(poll_ms)/1000.0)
        while True:
            time.sleep(interval)
            yield f"event: snapshot\ndata: {json.dumps(_state)}\n\n"
    except GeneratorExit:
        return
    except Exception as e:
        # client disconnected or error
        return

# ---------------- API: JSON snapshot ----------------
@_MON.get("/status")
def status():
    return jsonify({"ok": True, "ver": VER, **_state})

# ---------------- API: SSE stream (live) ----------------
@_MON.get("/stream")
def stream():
    poll = int(request.args.get("ms") or 1000)
    return Response(_sse_stream(poll_ms=poll), mimetype="text/event-stream")

# ---------------- API: basic health ----------------
@_MON.get("/health")
def health():
    issues = []

    # Optional: quick checks your stack cares about
    try:
        # If your main DB exists, report size; if malformed, upstream will warn.
        semo_dir = os.environ.get("SEMODIUS_DIR", r"D:\Semodius")
        db_path = os.path.join(semo_dir, "noise_log.db")
        db_exists = os.path.exists(db_path)
        db_size = os.path.getsize(db_path) if db_exists else 0
    except Exception:
        db_exists = False
        db_size = 0
        issues.append("db_stat_failed")

    return jsonify({
        "ok": True,
        "ver": VER,
        "db_exists": db_exists,
        "db_size": db_size,
        "issues": issues
    })

# ---------------- HUD Assets: CSS ----------------
_ASSETS_CSS = r"""
:root{
  --mon-bg:#0b0f14; --mon-ink:#e6edf3; --mon-muted:#9aa4ad; --mon-line:#1e2633;
  --mon-good:#3fb950; --mon-warn:#d29922; --mon-bad:#f85149;
}
.mon-btn{
  padding:6px 10px; border-radius:10px; border:1px solid var(--mon-line);
  background:rgba(138,180,255,.12); color:#cfe0ff; font-weight:800; cursor:pointer;
}
#monitor-shell{
  position:fixed; top:80px; right:20px; z-index:2147483600; display:none;
  background:rgba(11,15,20,.97); border:1px solid var(--mon-line); border-radius:12px;
  padding:12px; width:340px; font-size:13px; color:var(--mon-ink);
}
#monitor-shell.on{ display:block }
.mon-row{ display:flex; justify-content:space-between; margin:4px 0 }
.mon-label{ color:var(--mon-muted) }
.mon-value{ font-weight:800 }
.mon-grid{ display:grid; grid-template-columns:1fr 1fr; gap:6px; margin-top:6px }
.mon-chip{ border:1px solid var(--mon-line); border-radius:10px; padding:4px 8px; text-align:center }
"""

# ---------------- HUD Assets: JS ----------------
_ASSETS_JS = r"""
(() => {
  if (window.__monitorInjected) return; window.__monitorInjected = true;
  const BTN_ID = 'monitor-btn';
  let evtSrc = null, timer = null;

  function color(val){
    if (val < 60) return 'var(--mon-good)';
    if (val < 85) return 'var(--mon-warn)';
    return 'var(--mon-bad)';
  }

  function fmtBytes(n){
    if (n < 1024) return n + ' B/s';
    if (n < 1024*1024) return (n/1024).toFixed(1) + ' KB/s';
    if (n < 1024*1024*1024) return (n/(1024*1024)).toFixed(1) + ' MB/s';
    return (n/(1024*1024*1024)).toFixed(1) + ' GB/s';
  }

  function ensureShell(){
    let el = document.getElementById('monitor-shell');
    if (el) return el;
    el = document.createElement('div'); el.id='monitor-shell';
    el.innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:8px">
        <strong>Semodius Monitor</strong>
        <button id="mon-close">×</button>
      </div>
      <div id="mon-body">Loading…</div>
      <div class="mon-grid" style="margin-top:10px">
        <div class="mon-chip" id="chip-cpu">CPU</div>
        <div class="mon-chip" id="chip-ram">RAM</div>
        <div class="mon-chip" id="chip-disk">Disk</div>
        <div class="mon-chip" id="chip-proc">Procs</div>
      </div>
    `;
    document.body.appendChild(el);
    el.querySelector('#mon-close').onclick = ()=> el.classList.remove('on');
    return el;
  }

  function render(j){
    const b = document.getElementById('mon-body');
    if(!b) return;

    const cpu = Math.round(j.cpu);
    const ram = Math.round(j.ram);
    const disk= Math.round(j.disk);
    const swap= Math.round(j.swap);
    const procs = j.proc_count;
    const up = j.uptime_s;

    b.innerHTML = `
      <div class="mon-row"><span class="mon-label">Host</span><span class="mon-value">${j.host||'-'}</span></div>
      <div class="mon-row"><span class="mon-label">CPU</span><span class="mon-value" style="color:${color(cpu)}">${cpu}%</span></div>
      <div class="mon-row"><span class="mon-label">RAM</span><span class="mon-value" style="color:${color(ram)}">${ram}%</span></div>
      <div class="mon-row"><span class="mon-label">Disk</span><span class="mon-value" style="color:${color(disk)}">${disk}%</span></div>
      <div class="mon-row"><span class="mon-label">Swap</span><span class="mon-value">${swap}%</span></div>
      <div class="mon-row"><span class="mon-label">Net</span><span class="mon-value">${fmtBytes(j.net.recv_bps)} ↓ / ${fmtBytes(j.net.sent_bps)} ↑</span></div>
      <div class="mon-row"><span class="mon-label">Processes</span><span class="mon-value">${procs}</span></div>
      <div class="mon-row"><span class="mon-label">Uptime</span><span class="mon-value">${Math.floor(up/3600)}h ${Math.floor((up%3600)/60)}m</span></div>
      <div class="mon-row"><span class="mon-label">Updated</span><span class="mon-value">${j.last_update||'-'}</span></div>
    `;

    const c1 = document.getElementById('chip-cpu'); if (c1){ c1.textContent = `CPU ${cpu}%`; c1.style.color=color(cpu); }
    const c2 = document.getElementById('chip-ram'); if (c2){ c2.textContent = `RAM ${ram}%`; c2.style.color=color(ram); }
    const c3 = document.getElementById('chip-disk'); if (c3){ c3.textContent = `Disk ${disk}%`; c3.style.color=color(disk); }
    const c4 = document.getElementById('chip-proc'); if (c4){ c4.textContent = `${procs} procs`; }
  }

  function connectSSE(){
    try{
      if (evtSrc) { try{ evtSrc.close(); }catch(e){} }
      evtSrc = new EventSource('/monitor/stream?ms=1000');
      evtSrc.addEventListener('snapshot', (ev)=>{
        try{ const j = JSON.parse(ev.data); render(j); }catch(e){}
      });
      evtSrc.onerror = ()=>{
        // fallback to polling
        evtSrc.close(); evtSrc = null; startPolling();
      };
    }catch(e){
      startPolling();
    }
  }

  async function pollOnce(){
    try{
      const r = await fetch('/monitor/status'); const j = await r.json();
      if (j.ok) render(j);
    }catch(e){}
  }

  function startPolling(){
    if (timer) clearInterval(timer);
    timer = setInterval(pollOnce, 1200);
    pollOnce();
  }

function placeButton(){
  if(document.getElementById(BTN_ID)) return;
  const b = document.createElement('button');
  b.className = 'mon-btn';
  b.id = BTN_ID;
  b.textContent = 'Monitor';
  b.onclick = ()=>{ 
    const s = ensureShell(); 
    s.classList.add('on'); 
    connectSSE(); 
  };

  // Position on the right side, second row down
  b.style.position = 'fixed';
  b.style.top = '56px';       // second row (adjust if needed)
  b.style.right = '20px';     // aligned to right edge
  b.style.zIndex = 2147483600;

  document.body.appendChild(b);
}


  placeButton();
})();
"""

@_MON.get("/assets.css")
def assets_css():
    return Response(_ASSETS_CSS, mimetype="text/css")

@_MON.get("/assets.js")
def assets_js():
    return Response(_ASSETS_JS, mimetype="application/javascript")

# -------------- injector + mount hook --------------
def _inject_assets(resp: Response) -> Response:
    try:
        ct = (resp.headers.get("Content-Type") or "").lower()
        if "text/html" not in ct: return resp
        if request.path.startswith("/monitor/"): return resp
        html = resp.get_data(as_text=True)
        if "<!-- MONITOR_ASSETS -->" in html: return resp
        snippet = f"""
<!-- MONITOR_ASSETS -->
<link rel="stylesheet" href="/monitor/assets.css?v={VER}">
<script src="/monitor/assets.js?v={VER}"></script>
"""
        i = html.lower().rfind("</body>")
        html = (html[:i] + snippet + html[i:]) if i != -1 else (html + snippet)
        resp.set_data(html)
        return resp
    except Exception:
        return resp

def _mount_on(app):
    global _started, _thread
    if getattr(app, "_monitor_installed", False):
        return
    app.register_blueprint(_MON)

    # Inject HUD assets on every HTML response
    @app.after_request
    def _after(resp): return _inject_assets(resp)

    # Start the background monitor thread the first time we mount
    if not _started:
        _thread = threading.Thread(target=_monitor_loop, daemon=True)
        _thread.start()
        _started = True
        print(f"[{APP_NAME}] background monitor thread started.")

    app._monitor_installed = True
    print(f"[{APP_NAME}] mounted at /monitor (v{VER})")

# auto-arm when Flask app is created (like your other bolt-ons)
try:
    import flask as _fl
    _orig_init = _fl.Flask.__init__
    def _patched_init(self, *a, **k):
        _orig_init(self, *a, **k)
        try: _mount_on(self)
        except Exception as e: print(f"[{APP_NAME}] mount no-op: {e}")
    if getattr(_fl.Flask, "_monitor_patched", None) != True:
        _fl.Flask.__init__ = _patched_init
        _fl.Flask._monitor_patched = True
        print(f"[{APP_NAME}] init hook armed.")
except Exception as e:
    print(f"[{APP_NAME}] failed to arm init hook: {e}")

def mount(app):  # optional explicit mount
    _mount_on(app)

# Optional standalone dev server (for quick testing only)
if __name__ == "__main__":
    from flask import Flask
    app = Flask("MonitorStandalone")
    _mount_on(app)
    print(f"[{APP_NAME}] standalone at http://127.0.0.1:5588")
    app.run(host="0.0.0.0", port=5588, debug=False)



