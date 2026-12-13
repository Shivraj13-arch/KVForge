# KVForge — Concurrent In-Memory Database Engine

An educational Redis-inspired key-value server implemented in **C++17** using POSIX TCP sockets, a bounded worker pool, a hash table, an LRU list, an ordered expiry index and a checksummed write-ahead log (WAL). No Redis or third-party runtime libraries are used. This is not Redis protocol compatible or production-ready.

## Architecture

```mermaid
flowchart TD
  C[Concurrent TCP clients] --> A[Loopback TCP listener]
  A --> Q[Bounded connection queue]
  Q --> W[Fixed worker pool]
  W --> P[Line protocol parser]
  P --> M[Mutex-protected store]
  M --> H[Hash map and LRU list]
  M --> T[Ordered TTL index]
  M --> L[Write-ahead log]
  L --> D[Disk and restart recovery]
```

## Run on macOS or Linux

Requires CMake 3.16+, a C++17 compiler and Python 3 for the tools/tests. macOS users can install missing CMake with `brew install cmake` and Apple command-line tools with `xcode-select --install`. No Docker needed.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
ctest --test-dir build --output-on-failure
```

Start the server in terminal 1:

```bash
./build/kvforge --port 6380 --threads 8 --max-keys 10000 --wal kvforge.wal --sync always
```

In terminal 2, from the same folder:

```bash
python3 tools/client.py
```

Try these commands at the `kvforge>` prompt:

```
SET name Shivraj
GET name
SET otp 123456 PX 5000
PTTL otp
STATS
DEL name
GET name
QUIT
```

Keys and values are whitespace-free tokens; keys max 256 bytes, values max 16 KiB, TTL max 365 days. Commands are newline-delimited; a connection accepts multiple commands and pipelined input. This deliberately simplified protocol is not RESP. PTTL returns milliseconds remaining, -1 for no TTL, -2 for missing key.

## Implementation

- **TCP:** One accept loop, bounded connection queue, fixed worker threads, 30-second idle timeout and maximum command size. Each worker owns a client connection while it is active. It is not an epoll/kqueue event loop; simultaneous persistent clients should not exceed worker count in the benchmark.
- **Concurrency:** By default one mutex serializes store operations and WAL mutation order. Optional volatile sharding uses independent stores and mutexes. This preserves atomicity of each command but can limit parallel throughput. There is no multi-command transaction feature.
- **LRU:** Hash lookup plus doubly linked list, average O(1) lookup/touch/eviction (excluding TTL maintenance, string copies and disk I/O). Capacity counts keys, not bytes.
- **TTL:** Ordered expiry index, O(log n) index updates, lazy and periodic expiry; absolute wall-clock deadline preserved across restart. Wall-clock adjustments can affect expiry behavior.
- **WAL:** Append checksummed SET/DEL records before memory updates. SET includes the evicted key, preserving eviction effects on recovery. Default `--sync always` calls fsync before acknowledging mutations. `--sync none` buffers writes in the OS and may lose acknowledged changes on machine failure. `--volatile` uses no WAL. Incomplete final records are discarded; checksum failure in a complete record refuses startup. A write/sync failure marks WAL unhealthy and rejects further mutation attempts that require logging. The outcome of an I/O-failed mutation can be ambiguous on recovery.
- **Recovery limits:** WAL grows between explicit COMPACT commands; access-only LRU recency and statistics reset/reconstruct after restart. WAL file locking prevents simultaneous writers. No replication, authentication, TLS, persistent sharding, or cross-host access. Fsync is not a guarantee against every hardware/filesystem failure; newly created file directory metadata is not separately synced.

## Benchmark

Run while server is active, in another terminal. Use a dedicated demo WAL and do not benchmark with important data. The tool writes benchmark-prefixed keys and reads/writes one key per client by default; use `--keys-per-client` to widen the working set. Keep clients <= server threads and capacity above client count; existing keys can be evicted.

```bash
python3 tools/benchmark.py --requests 10000 --clients 8 --read-percent 50
```

For volatile performance, stop the original server with Ctrl+C, then run:

```bash
./build/kvforge --port 6380 --threads 8 --max-keys 10000 --volatile
```

Repeat the identical benchmark. Compare operations/sec and P50/P95/P99 round-trip latency. These are different durability modes, not equivalent guarantees. Repeat each configuration several times and record hardware, OS, compiler, client count, sync mode and median results. Do not compare with Redis numbers without equivalent workload and durability settings. The tool uses persistent connections, excludes warmup, and reports read misses and errors.

## Tests

`ctest` runs a C++ store suite, a Python TCP integration suite, and a dashboard HTTP smoke test. Coverage: LRU, TTL, overwritten expiry, deletion, counters, concurrent store calls, protocol validation, fragmented TCP/pipelined commands, concurrent clients, process-kill recovery, torn final WAL record and corruption rejection.

## Next development milestones

Future work: persistent sharding, background compaction, event-driven network I/O, byte-based capacity, authentication, and replication. None is implemented.

## Volatile sharding (v2)

Start with `--volatile --shards 16` to hash keys into 16 independently locked stores. Total key capacity is divided among shards; LRU is local to each shard, not global, and uneven key distribution may cause early eviction. Aggregate STATS are sampled shard by shard, not a globally atomic snapshot. `--shards 1` is the default and retains the original WAL behavior. Multi-shard WAL is rejected before opening the file.

Compare fresh servers with `--volatile --shards 1` and `--volatile --shards 16` using the same workload and thread count, e.g. `python3 tools/benchmark.py --requests 1000000 --clients 8 --read-percent 50 --keys-per-client 32`. Repeat runs before claiming a speedup.

## WAL compaction (v3)

In single-shard persistent mode, send `COMPACT` to rewrite the WAL as one checksummed SET record per live key, preserving values, absolute TTLs and snapshot-time LRU order. The operation holds the store mutex, syncs a temporary file, atomically renames it in the same directory, hands off the file lock, then syncs the directory. A directory sync failure marks the WAL unhealthy; inspect the log and restart before further writes. Do not externally move, edit or hard-link a live WAL. An abrupt termination before rename may leave an unused `.compact.*` file. Compaction is synchronous and can pause other clients; it is not background compaction, persistent sharding, or a guarantee against all power-loss scenarios. Run `python3 tools/compact_demo.py` after building to test compaction and process-kill recovery using an isolated temporary WAL.


## Monitoring dashboard (v4)

After building, run `python3 tools/kvforge_dashboard.py` from the project root. It opens a local HTTP dashboard at `http://127.0.0.1:8080` (use `--port` to change it). The Python standard-library HTTP server starts an isolated temporary C++ engine with a single-shard synced WAL. No existing database is used, and demo data is removed on normal shutdown. The UI polls actual engine counters, displays hit rate, WAL bytes/health and tracked read/write throughput, and offers a command console plus a repeat-write/compaction demo. The rate is a sampled counter delta, not a full benchmark. Local access only; the session token is a basic request safeguard, not production authentication.

## Measured results

User-reported local MacBook Air experiments (8 clients/threads, release C++ build, 50/50 reads/writes; precise CPU/OS/compiler version not recorded). All reported workloads completed without errors or read misses. Results are workload-specific and are not Redis comparisons.

| Test | Result |
|---|---:|
| Single-shard WAL-sync TCP, 10K operations | 61,949.68 ops/s (short run) |
| Volatile TCP, 1M operations | 48,606.92 ops/s; P99 0.426 ms |
| TCP, 1 vs 16 shards, 3 x 200K each | 48,350.07 vs 48,021.11 ops/s (median; -0.68%) |
| Direct C++ store, 1 vs 16 shards, 3 x 800K each | 2,151,092.03 vs 8,398,608.46 ops/s (median; 3.90x) |
| Synced WAL compaction, repeated writes | 42,637 to 474 bytes (-98.89%); restart/TTL verified |

Total reported benchmark operations across these and the separate 100K TCP run: 7.11 million. The 8.40M figure is strictly **in-process volatile storage throughput**, not TCP or persistent throughput. The TCP test showed no meaningful sharding gain. See [benchmark details](docs/BENCHMARKS.md).

Reproduce the comparisons with `python3 tools/compare_shards.py` and `./build/store_bench`. Run `python3 tools/compact_demo.py` for the recovery demo. The benchmark programs use dedicated databases. See [interview guide](docs/INTERVIEW_GUIDE.md) for concepts, implementation and limitations.
