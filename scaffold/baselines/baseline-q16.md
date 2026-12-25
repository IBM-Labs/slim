# Stock Flink on this benchmark (q16)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 77.9 M [76.9-78.0] | 113 K/s [112-114] | 0.9 GB | 1.8 s |

rocksdb throughput per minute (one run): 139K, 149K, 134K, 136K, 124K, 127K, 120K, 115K, 114K, 122K
| forst | 73.8 M [73.6-74.0] | 107 K/s [107-108] | 0.8 GB | 1.8 s |

forst throughput per minute (one run): 138K, 143K, 129K, 132K, 120K, 123K, 114K, 110K, 109K, 115K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
