# Stock Flink on this benchmark (q9)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 35.2 M [34.3-35.8] | 38 K/s [34-43] | 7.1 GB | 5.2 s |

rocksdb throughput per minute (one run): 106K, 70K, 60K, 56K, 49K, 54K, 49K, 41K, 47K, 40K
| forst | 31.7 M [29.0-32.3] | 38 K/s [30-39] | 6.4 GB | 6.1 s |

forst throughput per minute (one run): 94K, 71K, 56K, 50K, 53K, 48K, 47K, 35K, 33K, 41K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
