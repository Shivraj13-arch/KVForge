# Benchmark record

These are the results supplied from the developer's MacBook Air terminal during project testing, not measurements on production traffic. Compiler version, processor model and exact OS version were not captured. All TCP tests used loopback, eight worker threads and eight persistent client connections; read fraction was approximately 50%. Direct tests used eight C++ threads and 32 distinct warmed keys per thread. No network, WAL or Python was involved in the direct tests. Measurements exclude warmup. No errors or read misses were reported; TCP reads checked the reply type, not the exact latest value. The direct test checked the returned value. These benchmarks use a small hot working set.

## TCP baseline

| Mode | Operations | Seconds | Ops/s | P50 ms | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|
| WAL-sync | 10,000 | 0.1614 | 61,949.68 | 0.120 | 0.235 | 0.321 |
| Volatile | 100,000 | 2.0889 | 47,871.29 | 0.151 | 0.329 | 0.432 |
| Volatile | 1,000,000 | 20.5732 | 48,606.92 | 0.149 | 0.324 | 0.426 |

These different run lengths do not establish a controlled comparison between durability modes.

## Controlled TCP sharding comparison

200,000 operations per run, 32 keys per client, alternating run order, three repeats per configuration. 1.2 million operations total.

| Run | Single shard ops/s | 16-shard ops/s | Single P99 ms | 16-shard P99 ms |
|---|---:|---:|---:|---:|
| 1 | 46,827.27 | 47,513.54 | 0.446 | 0.439 |
| 2 | 49,773.20 | 48,021.11 | 0.422 | 0.435 |
| 3 | 48,350.07 | 48,259.39 | 0.427 | 0.432 |
| Median | 48,350.07 | 48,021.11 | 0.427 | 0.435 |

Speedup 0.993x; throughput change -0.68%. No end-to-end gain demonstrated. Network/client overhead or insufficient lock contention are possible explanations, not profiled facts.

## Direct C++ storage comparison

800,000 operations per run, three repeats per configuration, alternating order; 4.8 million operations total. Each thread has 32 keys and alternates SET/GET. Values are small and fixed. The comparison measures the whole in-process store call, including thread coordination and key hashing.

| Run | Single shard ops/s | 16-shard ops/s |
|---|---:|---:|
| 1 | 1,996,465.01 | 8,377,233.79 |
| 2 | 2,153,778.92 | 8,398,608.46 |
| 3 | 2,151,092.03 | 8,417,146.81 |
| Median | 2,151,092.03 | 8,398,608.46 |

Speedup 3.90x; roughly 290% higher throughput, only in this isolated volatile test.

## WAL compaction

1,000 updates over ten keys, plus deleted and expiring keys. Mac result: 42,637 bytes before, 474 after; 98.89% reduction; 11 live keys at compaction; forced-restart recovery, subsequent writes, deletion and TTL deadline verified. This is not a universal compression ratio.

## Final package verification (Linux)

Fresh CMake Release build and CTest: 3/3 suites passed (store, TCP integration, dashboard HTTP API), 3.36 seconds total in the final assembly run. Separate compaction demo: 42,638 to 475 bytes, 98.89% reduction, restart and TTL verification passed. Browser navigation was blocked by the execution environment's browser policy, so visual rendering and UI click behavior were not verified. MacBook dashboard was not tested. No remote GitHub CI run was performed.
