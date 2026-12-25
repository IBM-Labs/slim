
## Deployment rule for this run: all state in Flink's state backend

All checkpointed state of the job must be Flink-**managed** keyed state (`ValueState`, `MapState`, `ListState`), on
the configured state backend (ForSt/RocksDB); operator (list, union, broadcast) state is not allowed (the code scan
rejects it: a non-keyed counter goes in keyed state or is recomputed), so that checkpoints stay incremental and the
heap holds no state that grows with the stream. Raw keyed state (`isUsingCustomRawKeyedState`, writing your own
structures in `snapshotState`) and heap structures snapshotted through `OwnedState` are not allowed. A heap structure is allowed only as a cache that is not checkpointed
and whose loss affects speed, never results (for example, a direct-mapped cache of recent keys in front of the managed
state, or a pre-filter before the shuffle that is flushed at every barrier). Everything else of the method applies
unchanged: the Stage-3 summary decides what is stored, the Stage-4 layout decides how it is encoded (primitive values
and compact byte encodings inside managed state are encouraged), and pre-aggregation and pre-filters before the shuffle
are encouraged. The orchestrator's check rejects a job that declares raw keyed state.
