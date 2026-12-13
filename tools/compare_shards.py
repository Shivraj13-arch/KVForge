#!/usr/bin/env python3
"""Compare fresh volatile servers on ephemeral loopback ports; no existing server is stopped."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--requests', type=int, default=200000)
    p.add_argument('--clients', type=int, default=8)
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--keys-per-client', type=int, default=32)
    args = p.parse_args()
    if not 1 <= args.clients <= min(128,args.requests) or not 1 <= args.repeats <= 20 or not 1 <= args.keys_per_client <= 1000:
        p.error('invalid clients, repeats, or key count')
    capacity = max(10000, args.clients*args.keys_per_client*16)
    if capacity > 1000000: p.error('working set too large')
    rows = {1: [], 16: []}
    for repeat in range(args.repeats):
        for shards in ([1,16] if repeat % 2 == 0 else [16,1]):
            server = subprocess.Popen([str(ROOT/'build/kvforge'),'--port','0','--threads',str(args.clients),'--max-keys',str(capacity),'--volatile','--shards',str(shards)],stdout=subprocess.PIPE,text=True)
            try:
                ready = server.stdout.readline().strip()
                if not ready.startswith('READY '): raise RuntimeError('server failed to start: '+ready)
                port = ready.split()[1].split(':')[-1]
                output = subprocess.check_output([sys.executable,str(ROOT/'tools/benchmark.py'),'--port',port,'--requests',str(args.requests),'--clients',str(args.clients),'--read-percent','50','--keys-per-client',str(args.keys_per_client)],text=True)
                row=json.loads(output); rows[shards].append(row)
                print(json.dumps({'run':repeat+1,'shards':shards,**row}),flush=True)
            finally:
                if server.poll() is None: server.terminate()
                try: server.communicate(timeout=5)
                except subprocess.TimeoutExpired: server.kill(); server.communicate()
    summary={str(k):{'median_ops_per_second':round(statistics.median(r['successful_ops_per_second'] for r in v),2),'median_p99_ms':round(statistics.median(r['latency_ms']['p99'] for r in v),3),'total_completed':sum(r['completed'] for r in v),'total_errors':sum(r['errors'] for r in v),'total_read_misses':sum(r['read_misses'] for r in v)} for k,v in rows.items()}
    speedup=summary['16']['median_ops_per_second']/summary['1']['median_ops_per_second']
    print(json.dumps({'summary':summary,'speedup':round(speedup,3),'throughput_change_percent':round((speedup-1)*100,2)},indent=2))

if __name__=='__main__': main()
