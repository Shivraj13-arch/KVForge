# KVForge — learn from zero

This is an AI-assisted educational project. Understand and reproduce its mechanisms before claiming independent implementation. Explain the parts you actually tested and the decisions you understand.

## 1. What have we built?
A small Redis-inspired key-value database. A key is a name; the value is the data associated with it. `SET city Delhi` stores the mapping, `GET city` retrieves it. Unlike a C++ map inside one application, KVForge is a separate process that several clients can access over TCP. It is not a SQL database and does not support Redis's RESP protocol.

Interview answer: KVForge is a C++17 key-value server with a bounded worker pool, in-memory storage, LRU and TTL, optional write-ahead logging and volatile sharding. I tested performance in both TCP and direct storage workloads.

## 2. Follow a single request
`tools/client.py` sends `SET name Shivraj\n` to a TCP socket. `src/server.cpp` listens on loopback, accepts the connection, pushes its file descriptor into a bounded queue, and a worker in `Pool::run()` calls `serve()`. `serve()` accumulates incoming bytes until newline, then `execute()` parses the command and calls `ShardedStore::set()`. The store routes the key to the appropriate `Store`; it locks the store, removes expired keys, chooses an eviction victim if needed, appends the WAL record in persistent mode, then updates the map and LRU. The server returns `+OK`. A subsequent GET reads the value and updates recency.

Cross-question: Why TCP? A reliable, ordered byte stream. It does not preserve message boundaries, so the server must buffer partial lines and handle several lines in one recv. HTTP is not needed for the database protocol; the dashboard uses HTTP separately.

## 3. Thread pool and mutex
A thread is a sequence of execution inside a process. Eight worker threads can service eight persistent client connections concurrently. A bounded queue limits waiting connections and rejects overflow. A condition variable lets idle workers sleep until work arrives. Each worker serves its connection until it closes, expires, or the server shuts down. This is not one thread per command or an event-driven server.

A race condition occurs when threads access shared mutable data without appropriate synchronization. `std::lock_guard<std::mutex>` acquires the lock on construction and releases it at scope exit, including exception paths. Even GET takes an exclusive mutex because it modifies LRU recency and counters. The lock also orders WAL writes and memory mutation.

## 4. Internal storage and LRU
Read `include/store.hpp` then `src/store.cpp`. An unordered_map maps keys to Entry objects; each Entry stores its value, expiry and a list iterator. A doubly linked list keeps most recently used keys at the front and least recently used at the back. GET splices the existing node to the front. SET on a new key at capacity removes the back key. DEL removes map, list and expiry entries. Average O(1) hash lookup and list operations, excluding TTL cleanup, strings and disk I/O. Capacity is number of keys, not bytes.

Exercise: With capacity two, SET A, SET B, GET A, SET C. B is evicted, because A became most recent.

## 5. TTL
Time to live is a key's expiry duration. SET otp 123456 PX 5000 creates a five-second deadline. Store::now() uses milliseconds since epoch. An ordered expiry index keeps earliest deadlines first; `purge()` removes expired entries during operations and periodic polling. Overwriting removes the old deadline. Absolute deadlines survive WAL restart. PTTL gives remaining ms, -1 for no expiry and -2 for missing.

Cross-question: Why not a separate thread per key? Too much overhead; an ordered index lets the store find expired keys efficiently. Index maintenance is logarithmic.

## 6. WAL and crash recovery
RAM loses data when the process dies. A write-ahead log records SET/DEL and eviction effects before applying the mutation in memory. Checksums detect accidental corruption; the log encodes key/value bytes as hex. With `--sync always`, fsync is called before the mutation is acknowledged. On restart, `recover()` reads and validates records, replays valid changes and discards only a torn final record. A checksum failure in a complete record rejects startup. Absolute TTLs are checked against the clock. A failed write/sync may have an ambiguous outcome; do not promise absolute durability or transactions.

Modes: `--volatile` has no WAL; `--sync none` writes but does not fsync each mutation; `--sync always` syncs each mutation. The latter still cannot guarantee every hardware failure, and initial directory metadata is not separately synced. Access-only LRU recency and statistics are not logged.

## 7. Sharding
Read `include/sharded_store.hpp`. The routing formula is `std::hash<std::string>{}(key) % shard_count`. Every shard has an independent Store, mutex, map, LRU list and expiry index. Threads handling distinct shards can execute concurrently; keys hitting the same shard still contend. Threads are not permanently assigned one shard each. Capacity is divided among shards, so skew can cause eviction even if another shard has spare slots. LRU is per shard, stats are not a globally atomic snapshot. Multiple shards are RAM-only; persistent mode remains one shard. This is in-process partitioning, not distributed sharding.

## 8. Why two different benchmark results?
TCP median throughput was 48,350 vs 48,021 ops/s (no gain). Direct C++ medians were 2.15M vs 8.40M ops/s (3.90x). Direct benchmarking removes Python client and TCP overhead, exposing storage contention under a small hot-key workload. We did not profile and prove the exact networking bottleneck. Never claim 8.40M TCP ops/s or persistent writes/sec. P99 0.426ms means 99% of measured round trips were at or below that latency in the million-operation TCP test.

## 9. Compaction
If we write the same key a thousand times, the WAL contains obsolete values. `Store::compact()` locks the store, purges expired keys, writes live records to a temporary file in oldest-to-newest LRU order, fsyncs, atomically renames over the WAL, swaps to the new locked descriptor, then fsyncs the directory. This preserves snapshot-time recency and absolute TTLs. It is synchronous, blocks the store, and does not implement background snapshots. Mac repeated-write demo shrank 42,637 to 474 bytes (98.89%) and verified process-kill restart, deleted key, TTL and later writes.

## 10. Dashboard
`tools/kvforge_dashboard.py` is a local Python HTTP bridge with a browser frontend. It starts its own temporary persistent C++ engine and communicates over TCP, not direct file edits. The UI polls STATS and calculates hit rate and counter-delta operations/sec. The live rate is not the benchmark rate. The console sends a single allowed command. COMPACT and seed controls call real engine operations. The temporary data is isolated from the original database.

## 11. Files to study, in order
1. `include/store.hpp` — data structure and public interface.
2. `src/store.cpp` — SET/GET/DEL, TTL, WAL and compaction.
3. `include/sharded_store.hpp` — hash routing and aggregate statistics.
4. `src/server.cpp` — sockets, worker pool, parsing, protocol.
5. `tests/store_tests.cpp` and `tests/integration.py` — behavior and crash tests.
6. `tools/benchmark.py` and `tools/kvforge_store_benchmark.cpp` — throughput experiments.
7. `tools/kvforge_dashboard.py` — HTTP-to-TCP bridge and UI.

## 12. What would you improve?
Use event-driven I/O for many idle clients, measure lock and network contention with profiling, batch WAL sync with explicitly documented durability, implement persistent shard recovery, improve capacity accounting, implement background compaction and add auth/TLS/replication only when needed. None is implemented in this release. Be explicit that the project is a local educational prototype.

## Resume-ready draft (verify your ability to explain first)
- Built and tested a Redis-inspired C++17 key-value server with POSIX TCP sockets, bounded thread pool, LRU eviction, TTL expiration and checksummed write-ahead logging.
- Evaluated 16-way in-process sharding, achieving 3.90x median volatile storage speedup (2.15M to 8.40M ops/s); sustained 48.6K TCP ops/s over 1M operations with 0.426ms P99.
- Implemented synchronous WAL compaction reducing log size by 98.89% in a repeated-write test, verifying forced-restart recovery and TTL preservation; added a local monitoring dashboard.

Use wording reflecting your actual contributions and AI assistance. These are measured prototype results, not production service guarantees.
