# Stock Flink on this benchmark (q20)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 56.2 M [56.1-57.9] | 66 K/s [65-75] | 7.1 GB | 4.2 s |

rocksdb throughput per minute (one run): 135K, 104K, 105K, 95K, 92K, 89K, 92K, 88K, 83K, 80K
| forst | 49.5 M [48.6-49.6] | 64 K/s [57-65] | 6.4 GB | 5.3 s |

forst throughput per minute (one run): 121K, 97K, 87K, 90K, 83K, 68K, 69K, 75K, 65K, 70K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
