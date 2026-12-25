# Stock Flink on this benchmark (q5)

Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from
empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB
TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.

- Cores 4.8, Time 106.9 s, throughput 467.7 K events/s, **Cores x Time 513.2**
