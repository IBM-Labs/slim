# Stock Flink on this benchmark (q23)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 22.1 M [21.3-22.6] | 8 K/s [5-9] | 6.9 GB | 10.4 s |

rocksdb throughput per minute (one run): 72K, 57K, 47K, 48K, 33K, 23K, 36K, 26K, 16K, 6K
| forst | 19.8 M [19.6-20.0] | 20 K/s [19-26] | 6.2 GB | 7.0 s |

forst throughput per minute (one run): 68K, 50K, 37K, 37K, 23K, 25K, 25K, 15K, 28K, 21K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
