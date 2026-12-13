#!/usr/bin/env python3
"""Local TCP benchmark. One persistent connection per concurrent client."""
import argparse
import concurrent.futures
import json
import math
import socket
import threading
import time
import uuid


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--port', type=int, default=6380)
    p.add_argument('--requests', type=int, default=10000)
    p.add_argument('--clients', type=int, default=8)
    p.add_argument('--read-percent', type=int, default=50)
    p.add_argument('--keys-per-client', type=int, default=1)
    args = p.parse_args()
    if not 1 <= args.keys_per_client <= 10000:
        p.error('keys-per-client must be 1..10000')
    if not 1 <= args.clients <= min(args.requests, 128) or not 0 <= args.read_percent <= 100:
        p.error('require 1 <= clients <= min(requests,128), read-percent 0..100')
    prefix = 'bench:' + uuid.uuid4().hex[:12]
    barrier = threading.Barrier(args.clients, timeout=10)
    def worker(i):
        count = args.requests // args.clients + (i < args.requests % args.clients)
        latencies = []
        ok = reads = misses = errors = 0
        with socket.create_connection(('127.0.0.1', args.port), timeout=10) as s, s.makefile('rb') as f:
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            def cmd(line):
                s.sendall((line+'\n').encode())
                return f.readline().decode().strip()
            keys = [f'{prefix}:{i}:{k}' for k in range(args.keys_per_client)]
            for key in keys:
                if cmd(f'SET {key} warmup') != '+OK': raise RuntimeError('warmup failed')
            barrier.wait()
            start = time.perf_counter()
            for j in range(count):
                key = keys[j % len(keys)]
                read = (j * 37 % 100) < args.read_percent
                begin = time.perf_counter_ns()
                reply = cmd(f'GET {key}' if read else f'SET {key} {j}')
                latencies.append((time.perf_counter_ns()-begin)/1e6)
                if read:
                    reads += 1
                    if reply == '$NULL': misses += 1; ok += 1
                    elif reply.startswith('+VALUE '): ok += 1
                    else: errors += 1
                elif reply == '+OK': ok += 1
                else: errors += 1
            return start,time.perf_counter(),latencies,ok,reads,misses,errors
    try:
        with concurrent.futures.ThreadPoolExecutor(args.clients) as ex:
            rows = list(ex.map(worker, range(args.clients)))
    except Exception as e:
        raise SystemExit(f'Benchmark failed: {e!r}. Ensure server is running and --clients <= server --threads.')
    elapsed = max(r[1] for r in rows)-min(r[0] for r in rows)
    lat = sorted(x for r in rows for x in r[2])
    def pct(q): return round(lat[max(0,math.ceil(q*len(lat))-1)],3)
    ok = sum(r[3] for r in rows)
    result = dict(requested=args.requests, clients=args.clients, keys_per_client=args.keys_per_client, completed=ok, errors=sum(r[6] for r in rows), reads=sum(r[4] for r in rows), read_misses=sum(r[5] for r in rows), seconds=round(elapsed,4), successful_ops_per_second=round(ok/elapsed,2), latency_ms=dict(p50=pct(.5),p95=pct(.95),p99=pct(.99)))
    print(json.dumps(result,indent=2))
    if result['errors'] or result['read_misses']: raise SystemExit(1)

if __name__ == '__main__': main()
