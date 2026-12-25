-- Stock Flink, Nexmark config.yaml tuning, exactly-once checkpoints every ${CP_INTERVAL}.
SET 'parallelism.default' = '4';
SET 'pipeline.name' = '${JOB_NAME}';
SET 'pipeline.object-reuse' = 'true';
SET 'state.backend.type' = '${BACKEND}';
SET 'execution.checkpointing.incremental' = 'true';
SET 'execution.checkpointing.interval' = '${CP_INTERVAL}';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '2s';
SET 'table.exec.mini-batch.size' = '50000';
SET 'table.optimizer.distinct-agg.split.enabled' = 'true';
