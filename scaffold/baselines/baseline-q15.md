# Stock Flink on this benchmark (q15)

Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from
empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB
TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.

- Cores 4.62, Time 43.9 s, throughput 1138.8 K events/s, **Cores x Time 202.8**
