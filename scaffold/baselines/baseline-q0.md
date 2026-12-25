# Stock Flink on this benchmark (q0)

Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from
empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB
TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.

- Cores 4.06, Time 10.8 s, throughput 4618.1 K events/s, **Cores x Time 44.0**
