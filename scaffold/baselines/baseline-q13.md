# Stock Flink on this benchmark (q13)

Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from
empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB
TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.

- Cores 3.63, Time 225.2 s, throughput 222.1 K events/s, **Cores x Time 816.9**
