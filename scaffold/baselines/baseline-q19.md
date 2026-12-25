# Stock Flink on this benchmark (q19)

Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from
empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB
TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.

- Stock Flink did not reach 200 M events: 187 M events in 45 minutes (the benchmark's cap).
