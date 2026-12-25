#!/usr/bin/env bash
# usage: vm_trace_setup.sh       (env PREP_PARALLEL=2)
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; TR=/home/ec2-user/trace
ME=$HOME/.config/agent-vm/model.env; MODEL=aws/claude-opus-5-5
export PATH=$PATH:/usr/local/bin
mkdir -p $TR ~/stage; cd $TR
avail=$(df -BG --output=avail $TR | tail -1 | tr -dc 0-9); (( avail >= 150 )) || { echo "only ${avail} GB free on $TR; need 150 (bench-vm up --disk 300)"; exit 1; }
[[ -e $ME ]] || { echo "no $ME: run bench-vm relay GROUP first"; exit 1; }
m=$(bash -c ". $ME; echo \$ANTHROPIC_DEFAULT_OPUS_MODEL"); [[ $m == $MODEL ]] || { echo "relay env names model '$m', not $MODEL"; exit 1; }
python3 -c "import pyarrow, numpy" 2>/dev/null || { python3 -m pip --version > /dev/null 2>&1 || sudo dnf install -y -q python3-pip; python3 -m pip install -q --user pyarrow numpy; }
for mo in 01 02 03 04 05 06 07 08 09; do
  f=yellow_tripdata_2015-$mo.parquet
  if [[ ! -s $f ]]; then
    curl -sSf --retry 5 -o $f.part https://d37ci6vzurychx.cloudfront.net/trip-data/$f || { echo "download of $f failed"; exit 1; }
    mv -f $f.part $f
  fi
done
n=$(python3 -c "import pyarrow.parquet as pq; print(sum(pq.ParquetFile(f'yellow_tripdata_2015-{m:02d}.parquet').metadata.num_rows for m in range(1, 10)))")
[[ $n == 110973662 ]] && echo "TLC 2015-01..09: $n trips" || { echo "TLC 2015-01..09: $n trips, expected 110973662"; exit 1; }
[[ -s SHA256SUMS ]] && sha256sum -c --quiet SHA256SUMS 2>/dev/null && echo "event files present" \
  || nice bash $X/harness/trace/prepare_data.sh $TR ${PREP_PARALLEL:-2} > $TR/prepare-event.log 2>&1 || { tail -5 $TR/prepare-event.log; exit 1; }
mkdir -p $TR/refs-py
for q in t1 t2 t3; do python3 $X/harness/trace/structured/tests/py_reference_trace.py $q $TR/gate.jsonl $TR/refs-py/ref-$q-gate.json $TR/refs-py/rows-$q-gate.jsonl; done
python3 - $TR/gate.jsonl <<'PY'
import collections, json, sys
days = collections.Counter()
for line in open(sys.argv[1]):
    e = json.loads(line.split("\t", 1)[1])
    days[(e["pickup"] or e["dropoff"])["dateTime"][:10]] += 1
big = sorted(d for d, c in days.items() if c >= 1000)
print(f"gate days: {len(days)} distinct dates (event time as recorded), {len(big)} with >= 1000 events ({big[0] if big else '-'} .. {big[-1] if big else '-'}); outliers: {sorted(d for d, c in days.items() if c < 1000)[:10]}")
PY
( umask 077; cp $ME ~/stage/model.env )
bash $X/harness/trace/vm_trace_agent_setup.sh
ln -sf $ME ~/.exp2-agent-env
bash $X/harness/invab/vm/invab_vm_modelcheck.sh
echo "disk: $(df -BG --output=avail $W | tail -1 | tr -dc 0-9) GB free"
echo TRACE721-READY
