#!/usr/bin/env bash
# usage: prepare_dropoff_order.sh DIR [PARALLEL]   (env MONTHS="01 ... 09", CHECK_EVENTS=40000000; PARALLEL months at a
set -euo pipefail
D=$(readlink -f $1); P=${2:-2}; C=$(dirname $(readlink -f $0))/../trace/convert.py; C=$(readlink -f $C)
MONTHS=${MONTHS:-"01 02 03 04 05 06 07 08 09"}; CK=${CHECK_EVENTS:-40000000}
O=$D/dropoff; mkdir -p $O; cd $D
pf() { [[ -f $D/yellow_tripdata_2015-$1.parquet ]] && echo $D/yellow_tripdata_2015-$1.parquet || echo $D/y$1.parquet; }
first=1; : > $O/months.txt
for m in $MONTHS; do n=$(python3 -c "import pyarrow.parquet as pq; print(pq.ParquetFile('$(pf $m)').metadata.num_rows)"); echo "$m $first $n" >> $O/months.txt; first=$((first + n)); done
if [[ -s $D/months.txt ]]; then cmp -s $D/months.txt $O/months.txt || { echo "months.txt differs from the event-time replay's"; exit 1; }; fi
cd $O
while read m f n; do [[ -s m$m.count && -f m$m.sorted ]] || echo "python3 $C month-dropoff $(pf $m) m$m.sorted $f > m$m.count"; done < months.txt | xargs -r -P $P -I{} bash -c "{}"
while read m f n; do [[ $(cat m$m.count) == $n ]] || { echo "month $m: count $(cat m$m.count), expected $n"; exit 1; }; done < months.txt
python3 $C merge-trips replay.jsonl 4 $(for m in $MONTHS; do echo m$m.sorted; done); rm -f m*.sorted
N=$(wc -l < replay.jsonl); echo "replay events $N" | tee replay.count
head -$CK replay.jsonl > check.jsonl
head -5000000 replay.jsonl > gate.jsonl; head -200000 gate.jsonl > dev.jsonl; head -4000000 gate.jsonl > faultbase-4m.jsonl
awk -F'\t' -v OFS='\t' '{print int((NR - 1) / 2) % 24, $2}' gate.jsonl > gate-p24.jsonl
python3 $C sample replay.jsonl $(( N < 220000000 ? N : 220000000 )) 8 25000 bench.jsonl
awk -F'\t' -v OFS='\t' 'NR > 100050000 {exit} NR > 100000000 {print int((NR - 100000001) / 2) % 24, $2}' replay.jsonl > sample-stream.jsonl
F="replay.jsonl check.jsonl gate.jsonl gate-p24.jsonl dev.jsonl faultbase-4m.jsonl bench.jsonl sample-stream.jsonl"
wc -l $F > lines.txt; sha256sum $F > SHA256SUMS
echo PREPARE-DROPOFF-DONE
