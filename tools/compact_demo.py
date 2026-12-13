#!/usr/bin/env python3
"""Run compaction against an isolated temporary WAL and ephemeral TCP port."""
import json
import pathlib
import socket
import subprocess
import tempfile

BIN = pathlib.Path(__file__).resolve().parents[1] / 'build' / 'kvforge'

def check(actual, expected):
    if actual != expected:
        raise RuntimeError(f'expected {expected!r}, got {actual!r}')

class Server:
    def __init__(self, wal):
        self.p = subprocess.Popen([str(BIN),'--port','0','--threads','8','--max-keys','10000','--wal',str(wal),'--sync','always'], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            ready=self.p.stdout.readline()
            if not ready.startswith('READY '): raise RuntimeError(ready+self.p.stderr.read())
            self.sock=socket.create_connection(('127.0.0.1',int(ready.split()[1].split(':')[-1])),timeout=10)
            self.f=self.sock.makefile('rb')
        except BaseException:
            self.p.kill();self.p.communicate();raise
    def cmd(self, s):
        self.sock.sendall((s+'\n').encode())
        return self.f.readline().decode().rstrip('\r\n')
    def close(self):
        self.f.close();self.sock.close()
        if self.p.poll() is None:self.p.kill()
        self.p.communicate(timeout=10)

def main():
    with tempfile.TemporaryDirectory(prefix='kvforge-compact-') as temp:
        wal=pathlib.Path(temp)/'demo.wal'
        srv=Server(wal)
        try:
            for i in range(1000):check(srv.cmd(f'SET key{i%10} value{i}'),'+OK')
            check(srv.cmd('SET deleted gone'),'+OK');check(srv.cmd('DEL deleted'),':1')
            check(srv.cmd('SET temp active PX 600000'),'+OK')
            before=wal.stat().st_size
            response=srv.cmd('COMPACT')
            if not response.startswith('+COMPACT '):raise RuntimeError(response)
            after=wal.stat().st_size
            if after>=before:raise RuntimeError('WAL did not shrink')
            check(srv.cmd('SET post retained'),'+OK')
        finally:srv.close()
        srv=Server(wal)
        try:
            for i in range(10):check(srv.cmd(f'GET key{i}'),f'+VALUE value{990+i}')
            check(srv.cmd('GET deleted'),'$NULL');check(srv.cmd('GET temp'),'+VALUE active')
            if not 0<int(srv.cmd('PTTL temp')[1:])<=600000:raise RuntimeError('TTL not preserved')
            check(srv.cmd('GET post'),'+VALUE retained')
        finally:srv.close()
        print(json.dumps(dict(wal_before_bytes=before,wal_after_bytes=after,size_reduction_percent=round(100*(1-after/before),2),live_keys_after_compaction=11,verified_after_forced_restart=True,post_compaction_write_verified=True,deleted_key_stayed_deleted=True,ttl_preserved=True),indent=2))
if __name__=='__main__':main()
