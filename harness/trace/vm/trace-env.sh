X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
export BS_SQL_DIR=$X/harness/trace/sql BS_BENCH_TOPIC=trace-bench BS_GATE_TOPIC=trace-dev-p24
export BS_SCAFFOLD=$X/harness/trace/scaffold BS_BASELINE_DIR=$X/results/trace-baselines
export BS_DATA_PROFILE=$X/results/data-profile-trace-dev-p24.txt BS_PROFILER=$X/harness/trace/profile_trace.py
export BS_TRACE_DIR=/home/ec2-user/trace
export BS_TRACE_DEV=$BS_TRACE_DIR/dev.jsonl BS_TRACE_BENCH=$BS_TRACE_DIR/bench.jsonl
