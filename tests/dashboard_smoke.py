#!/usr/bin/env python3
"""End-to-end HTTP API smoke test against a real isolated C++ engine."""
import importlib.util
import json
from pathlib import Path
import re
import sys
import tempfile
import threading
from http.server import ThreadingHTTPServer
from urllib.request import Request, urlopen
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('dashboard', ROOT/'tools/kvforge_dashboard.py')
dashboard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dashboard)
with tempfile.TemporaryDirectory() as tmp:
    engine = dashboard.Engine(Path(sys.argv[1]).resolve(), tmp)
    try:
        token='smoke-test-token'
        with ThreadingHTTPServer(('127.0.0.1',0), dashboard.handler(engine,token)) as server:
            thread=threading.Thread(target=server.serve_forever,daemon=True)
            thread.start()
            base=f'http://127.0.0.1:{server.server_port}'
            def api(path, body=None, auth=True):
                req=Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json','X-KVForge-Token':token if auth else 'wrong'})
                with urlopen(req,timeout=10) as r:
                    return json.load(r)
            def cmd(command): return api('/api/command',{'command':command})['response']
            try:
                with urlopen(base,timeout=5) as r:
                    html=r.read().decode(); assert 'KVForge' in html and token in html
                assert cmd('PING')=='+PONG'
                assert cmd('SET name Shivraj')=='+OK'
                assert cmd('GET name')=='+VALUE Shivraj'
                assert cmd('SET ttl active PX 60000')=='+OK'
                assert 0<int(cmd('PTTL ttl')[1:])<=60000
                assert cmd('DEL ttl')==':1'
                assert cmd('GET ttl')=='$NULL'
                assert api('/api/seed',{})['writes']==200
                before=api('/api/stats')['wal_bytes']
                assert cmd('COMPACT').startswith('+COMPACT ')
                stats=api('/api/stats'); assert stats['wal_bytes']<before and stats['wal_healthy']==1 and stats['keys']==2
                assert cmd('GET dashboard:history')=='+VALUE version199'
                for body,auth,status in [({'command':'PING'},False,403),({'command':'PING\nGET name'},True,400),({'command':'QUIT'},True,400)]:
                    try: api('/api/command',body,auth); raise AssertionError('invalid request accepted')
                    except HTTPError as e: assert e.code==status
                print('Dashboard HTTP smoke test passed: page, stats, SET/GET/DEL/PTTL, seed, COMPACT, rejected invalid requests')
            finally:
                server.shutdown(); thread.join(timeout=5)
    finally: engine.close()
