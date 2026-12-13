#!/usr/bin/env python3
"""Local KVForge dashboard. Starts an isolated v3 demo server; no dependencies."""
import argparse, json, os, re, secrets, select, socket, subprocess, tempfile, time, threading, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

PAGE = r'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>KVForge | Engine Monitor</title><style>
:root{color-scheme:dark;--bg:#0d1420;--panel:#152132;--line:#2a3b50;--muted:#a5b5c7;--accent:#62e5bd}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:#edf4ff;font:15px system-ui,sans-serif}main{max-width:1150px;margin:auto;padding:32px 24px}header{display:flex;justify-content:space-between;align-items:center;gap:16px;flex-wrap:wrap}h1{font-size:30px;letter-spacing:-1px;margin:0}h2{font-size:17px;margin:0 0 16px}p{color:var(--muted);line-height:1.55}small,.muted{color:var(--muted)}.pill{border:1px solid var(--line);padding:8px 13px;border-radius:20px;color:var(--accent)}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin:22px 0}.panel{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:19px;min-width:0}.number{font-size:28px;font-weight:650;margin:8px 0;overflow-wrap:anywhere}.two{display:grid;grid-template-columns:1.2fr 1fr;gap:14px;margin-bottom:14px}button,input{font:inherit;border-radius:8px;padding:10px;border:1px solid var(--line);color:inherit;background:#0d1827}button{cursor:pointer}button:hover{border-color:var(--accent)}button:disabled{opacity:.5;cursor:wait}.primary{background:var(--accent);color:#08231c;font-weight:700;border:0}.controls{display:flex;gap:8px;flex-wrap:wrap}form{display:flex;gap:8px;margin:12px 0}input{flex:1;min-width:0}pre{background:#0b1420;border-radius:8px;padding:12px;height:220px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;color:#c8f6df;font-size:13px}.metric{display:flex;justify-content:space-between;border-bottom:1px solid var(--line);padding:10px 0}.metric:last-child{border:0}svg{width:100%;height:160px;display:block}.error{color:#ffb4a8}footer{font-size:12px;color:var(--muted);margin-top:20px}@media(max-width:740px){.grid{grid-template-columns:repeat(2,1fr)}.two{grid-template-columns:1fr}}@media(max-width:390px){main{padding:16px}.number{font-size:23px}}
</style></head><body><main><header><div><small>KVFORGE / DATABASE ENGINE</small><h1>Live engine monitor</h1></div><span id="connection" class="pill">Connecting...</span></header><p>Isolated local demo · C++17 · single-shard persistent mode · fsync on writes. Demo data is temporary and separate from your existing WAL.</p><section class="grid"><div class="panel"><small>LIVE KEYS</small><div class="number" id="keys">—</div><small>Capacity: 10,000 keys</small></div><div class="panel"><small>CACHE HIT RATE</small><div class="number" id="hitRate">—</div><small>GET hits / all GETs</small></div><div class="panel"><small>TRACKED OPS / SEC</small><div class="number" id="rate">—</div><small>GET + successful mutations</small></div><div class="panel"><small>WAL SIZE</small><div class="number" id="wal">—</div><small id="health">Waiting for data</small></div></section><section class="two"><div class="panel"><h2>Live activity</h2><svg viewBox="0 0 500 160" role="img" aria-label="Recent tracked operations per second"><path d="M0 20H500 M0 60H500 M0 100H500 M0 140H500" stroke="#2a3b50" fill="none"/><polyline id="line" points="" stroke="#62e5bd" stroke-width="3" fill="none" vector-effect="non-scaling-stroke"/></svg><small id="scale">Collecting samples... (last 60 samples)</small><p>Live counters, not a controlled throughput benchmark.</p></div><div class="panel"><h2>Storage counters</h2><div class="metric">Read hits <b id="hits">—</b></div><div class="metric">Read misses <b id="misses">—</b></div><div class="metric">Successful mutations <b id="writes">—</b></div><div class="metric">LRU evictions <b id="evictions">—</b></div><div class="metric">TTL expirations <b id="expirations">—</b></div></div></section><section class="two"><div class="panel"><h2>Command console</h2><div class="controls"><button data-cmd="PING">PING</button><button data-cmd="SET name Shivraj">SET name</button><button data-cmd="GET name">GET name</button><button data-cmd="SET otp 123456 PX 10000">SET TTL</button><button data-cmd="PTTL otp">Check TTL</button><button data-cmd="DEL name">DEL name</button></div><form id="form"><input id="command" placeholder="SET city Varanasi" aria-label="Database command" autocomplete="off" maxlength="17000"><button class="primary">Execute</button></form><pre id="log" aria-live="polite">Ready. Enter a KVForge command.</pre></div><div class="panel"><h2>WAL compaction demo</h2><p>Write 200 successive versions of a dedicated demo key, then compact the WAL. Observe the actual file size before and after.</p><div class="controls"><button id="seed">Generate repeated writes</button><button id="compact" class="primary">Compact WAL</button></div><p id="result" aria-live="polite">No compaction run yet.</p><p>Compaction is synchronous and can briefly block other operations. It preserves live values and TTL deadlines.</p></div></section><footer>Local-only educational dashboard. Stats are runtime counters. No Redis, external service, or third-party package required.</footer></main><script>
const token='__TOKEN__', $=id=>document.getElementById(id), fmt=n=>n.toLocaleString('en-US');let last=null,series=[],busy=false;
async function api(path,body){const opt=body===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json','X-KVForge-Token':token},body:JSON.stringify(body)};const r=await fetch(path,opt);const data=await r.json();if(!r.ok)throw Error(data.error||'Request failed');return data}
function log(s){$('log').textContent+='\n'+s;$('log').scrollTop=$('log').scrollHeight}
async function poll(){try{const s=await api('/api/stats');$('connection').textContent='● Connected';$('connection').classList.remove('error');for(const k of ['keys','hits','misses','writes','evictions','expirations'])$(k).textContent=fmt(s[k]);const reads=s.hits+s.misses;$('hitRate').textContent=reads?(100*s.hits/reads).toFixed(1)+'%':'—';$('wal').textContent=fmt(s.wal_bytes)+' B';$('health').textContent=s.wal_healthy?'WAL healthy':'WAL unhealthy';const total=reads+s.writes;if(last&&s.sample_time>last.t&&total>=last.n){const rate=(total-last.n)/(s.sample_time-last.t);$('rate').textContent=fmt(Math.round(rate));series.push(rate);if(series.length>60)series.shift();const max=Math.max(1,...series);$('line').setAttribute('points',series.map((v,i)=>`${i*500/Math.max(1,series.length-1)},${140-120*v/max}`).join(' '));$('scale').textContent='Peak in displayed samples: '+fmt(Math.round(max))+' ops/s';}last={t:s.sample_time,n:total};}catch(e){$('connection').textContent='Disconnected';$('connection').classList.add('error');last=null;}finally{setTimeout(poll,1000)}}
async function cmd(command){if(busy||!command.trim())return;busy=true;try{log('> '+command);const d=await api('/api/command',{command});log(d.response);if(command.trim().toUpperCase()==='COMPACT'){const m=d.response.match(/before_bytes=(\d+) after_bytes=(\d+)/);if(m){const a=Number(m[1]),b=Number(m[2]);$('result').textContent=fmt(a)+' B → '+fmt(b)+' B'+(a?' | '+(100*(1-b/a)).toFixed(2)+'% reduction':'');}else $('result').textContent=d.response;}}catch(e){log('Error: '+e.message)}finally{busy=false}}
$('form').onsubmit=e=>{e.preventDefault();cmd($('command').value);$('command').value=''};document.querySelectorAll('[data-cmd]').forEach(b=>b.onclick=()=>cmd(b.dataset.cmd));$('compact').onclick=()=>cmd('COMPACT');$('seed').onclick=async()=>{if(busy)return;busy=true;$('seed').disabled=true;try{const d=await api('/api/seed',{});$('result').textContent='Generated '+d.writes+' writes. WAL now '+fmt(d.wal_bytes)+' B.';log('Generated '+d.writes+' repeated writes.');}catch(e){log('Error: '+e.message)}finally{busy=false;$('seed').disabled=false}};poll();
</script></body></html>'''

class Engine:
    def __init__(self, executable, directory):
        self.wal = Path(directory) / 'dashboard.wal'
        self.proc = subprocess.Popen([str(executable), '--port', '0', '--threads', '8', '--max-keys', '10000', '--wal', str(self.wal), '--sync', 'always'], stdout=subprocess.PIPE)
        try:
            if not select.select([self.proc.stdout], [], [], 8)[0]: raise RuntimeError('Engine did not announce readiness')
            line = self.proc.stdout.readline().decode().strip()
            match = re.search(r'READY 127\.0\.0\.1:(\d+)', line)
            if not match: raise RuntimeError('Engine failed to start: '+line)
            self.port = int(match.group(1))
        except BaseException:
            self.close(); raise
    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try: self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired: self.proc.kill(); self.proc.wait()
        self.proc.stdout.close()
    def command(self, command):
        with socket.create_connection(('127.0.0.1', self.port), timeout=5) as sock:
            sock.sendall((command+'\n').encode())
            with sock.makefile('rb') as f:
                raw=f.readline(65536)
                if not raw.endswith(b'\n'): raise RuntimeError('Incomplete engine response')
                return raw.decode(errors='replace').rstrip('\n')
    def stats(self):
        response=self.command('STATS')
        if not response.startswith('+STATS '): raise RuntimeError(response)
        result={k:int(v) for k,v in (s.split('=',1) for s in response.split()[1:])}
        result.update(wal_bytes=self.wal.stat().st_size, sample_time=time.monotonic())
        return result
    def seed(self):
        with socket.create_connection(('127.0.0.1',self.port), timeout=8) as sock, sock.makefile('rb') as f:
            for i in range(200):
                sock.sendall(('SET dashboard:history version'+str(i)+'\n').encode())
                if f.readline(65536)!=b'+OK\n': raise RuntimeError('Seed write failed at '+str(i))
        return {'writes':200,'wal_bytes':self.wal.stat().st_size}

def handler(engine, token):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def send_data(self,status,body,ctype='application/json'):
            data=body.encode() if isinstance(body,str) else json.dumps(body).encode()
            self.send_response(status); self.send_header('Content-Type',ctype+'; charset=utf-8'); self.send_header('Content-Length',str(len(data))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.end_headers(); self.wfile.write(data)
        def valid_host(self): return self.headers.get('Host') in ('127.0.0.1:'+str(self.server.server_port),'localhost:'+str(self.server.server_port))
        def do_GET(self):
            if not self.valid_host(): return self.send_data(403,{'error':'Invalid host'})
            try:
                if self.path=='/': return self.send_data(200,PAGE.replace('__TOKEN__',token),'text/html')
                if self.path=='/api/stats': return self.send_data(200,engine.stats())
                return self.send_data(404,{'error':'Not found'})
            except Exception as e: self.send_data(503,{'error':str(e)})
        def do_POST(self):
            if not self.valid_host() or not secrets.compare_digest(self.headers.get('X-KVForge-Token',''),token): return self.send_data(403,{'error':'Invalid session'})
            try:
                n=int(self.headers.get('Content-Length','0'))
                if not 0<n<=100000: raise ValueError('Invalid body size')
                body=json.loads(self.rfile.read(n))
                if not isinstance(body,dict): raise ValueError('Invalid body')
                if self.path=='/api/command':
                    cmd=body.get('command','')
                    if not isinstance(cmd,str) or not cmd.strip() or '\r' in cmd or '\n' in cmd or len(cmd.encode())>17000: raise ValueError('Enter one command, up to 17000 bytes')
                    if cmd.split()[0].upper() not in {'PING','GET','SET','DEL','PTTL','STATS','COMPACT'}: raise ValueError('Unsupported dashboard command')
                    return self.send_data(200,{'response':engine.command(cmd)})
                if self.path=='/api/seed': return self.send_data(200,engine.seed())
                return self.send_data(404,{'error':'Not found'})
            except ValueError as e: self.send_data(400,{'error':str(e)})
            except Exception as e: self.send_data(503,{'error':str(e)})
    return Handler

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--port',type=int,default=8080);p.add_argument('--no-browser',action='store_true');p.add_argument('--engine',type=Path,default=Path('build/kvforge'));a=p.parse_args()
    exe=a.engine.resolve()
    if not exe.is_file(): p.error('Run from KVForge project root after building it, or supply --engine')
    with tempfile.TemporaryDirectory(prefix='kvforge-dashboard-') as directory:
        engine=Engine(exe,directory)
        try:
            # Fail early on pre-v3 binaries without relying on their version label.
            if not engine.command('COMPACT').startswith('+COMPACT '): raise RuntimeError('KVForge v3 with COMPACT support is required')
            with ThreadingHTTPServer(('127.0.0.1',a.port),handler(engine,secrets.token_hex(24))) as http:
                url='http://127.0.0.1:'+str(http.server_port)
                print('Dashboard ready: '+url,flush=True)
                print('Isolated temporary demo database. Ctrl+C to stop.',flush=True)
                if not a.no_browser: webbrowser.open(url)
                try: http.serve_forever()
                except KeyboardInterrupt: pass
        finally: engine.close()
if __name__=='__main__': main()
