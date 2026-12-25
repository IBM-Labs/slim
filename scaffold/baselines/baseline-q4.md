# Stock Flink on this benchmark (q4)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 98.6 M [91.9-98.9] | 112 K/s [102-115] | 1.4 GB | 2.5 s |

rocksdb throughput per minute (one run): 252K, 204K, 203K, 169K, 161K, 157K, 133K, 123K, 115K, 123K
| forst | 81.7 M [81.1-83.3] | 92 K/s [88-94] | 1.2 GB | 2.3 s |

forst throughput per minute (one run): 217K, 169K, 169K, 141K, 127K, 120K, 113K, 101K, 97K, 95K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
