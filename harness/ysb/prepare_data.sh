#!/usr/bin/env bash
# usage: prepare_data.sh DIR [JOBS]        BENCH=1: also the benchmark stream's checksum (about 5 min with 16 jobs)
set -euo pipefail
D=$(mkdir -p $1 && readlink -f $1); J=${2:-4}; G=$(dirname $(readlink -f $0))/ysbgen.py; cd $D
N_BENCH=220000000
python3 $G campaigns campaigns-dev.csv --table A
python3 $G campaigns-sql campaigns-dev.sql --table A
python3 $G campaigns campaigns-gate.csv --table B
python3 $G campaigns-sql campaigns-gate.sql --table B
python3 $G stream 0 5000000 24 $J --table B > gate-p24.jsonl
python3 $G stream 0 4000000 4 $J --table B > faultbase-4m.jsonl
python3 $G stream 0 200000 4 $J --table A > dev.jsonl
python3 $G stream 100000000 50000 24 $J --table A > sample-stream.jsonl
python3 $G sample $N_BENCH 8 25000 --table A > bench.jsonl
echo $N_BENCH > bench.count
F="campaigns-dev.csv campaigns-dev.sql campaigns-gate.csv campaigns-gate.sql gate-p24.jsonl dev.jsonl faultbase-4m.jsonl sample-stream.jsonl bench.jsonl"
wc -l $F > lines.txt
sha256sum $F > SHA256SUMS
if [[ ${BENCH:-0} == 1 ]]; then
  python3 $G stream 0 $N_BENCH 4 $J --table B | sha256sum | awk '{print $1 "  ysb-bench (ysbgen.py stream 0 '$N_BENCH' 4 --table B)"}' > BENCH_SHA256
fi
echo PREPARE-DONE
