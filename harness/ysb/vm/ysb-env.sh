X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
export BS_SQL_DIR=$X/harness/ysb/sql BS_BENCH_TOPIC=ysb-bench BS_GATE_TOPIC=ysb-dev-p24
export BS_SCAFFOLD=$X/harness/ysb/scaffold BS_BASELINE_DIR=$X/results/ysb-baselines
export BS_DATA_PROFILE=$X/results/data-profile-ysb-dev-p24.txt BS_PROFILER=$X/harness/ysb/profile_ysb.py
export BS_YSB_DIR=/home/ec2-user/ysb
export BS_CAMPAIGNS_CONF=/etc/ysb/gate.properties BS_YSB_GATE_CSV=$BS_YSB_DIR/campaigns-gate.csv
