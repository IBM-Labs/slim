# Stock Flink on this benchmark (q17)

Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,
parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.

| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |
|---|---|---|---|---|
| rocksdb | 848.7 M [836.9-853.9] | 1326 K/s [1298-1350] | 2.4 GB | 2.9 s |

rocksdb throughput per minute (one run): 1601K, 1700K, 1502K, 1460K, 1314K, 1277K, 1309K, 1275K, 1281K, 1424K
| forst | 822.5 M [819.4-825.2] | 1330 K/s [1304-1333] | 2.3 GB | 2.2 s |

forst throughput per minute (one run): 1556K, 1667K, 1491K, 1388K, 1320K, 1193K, 1238K, 1252K, 1221K, 1428K

The benchmark's state backend is RocksDB; ForSt is shown for reference.
