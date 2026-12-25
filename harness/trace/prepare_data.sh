#!/usr/bin/env bash
# usage: prepare_data.sh DIR [PARALLEL]     (PARALLEL months at a time, default 2; up to 3.5 GB of memory each)
set -euo pipefail
D=$(readlink -f $1); P=${2:-2}; C=$(dirname $(readlink -f $0))/convert.py; cd $D
MONTHS="01 02 03 04 05 06 07 08 09"
pf() { [[ -f yellow_tripdata_2015-$1.parquet ]] && echo yellow_tripdata_2015-$1.parquet || echo y$1.parquet; }
first=1; : > months.txt
for m in $MONTHS; do n=$(python3 -c "import pyarrow.parquet as pq; print(pq.ParquetFile('$(pf $m)').metadata.num_rows)"); echo "$m $first $n" >> months.txt; first=$((first + n)); done
while read m f n; do [[ -s m$m.count && -f m$m.sorted ]] || echo "python3 $C month-lean $(pf $m) m$m.sorted $f > m$m.count"; done < months.txt | xargs -r -P $P -I{} bash -c "{}"
while read m f n; do [[ $(cat m$m.count) == $n ]] || { echo "month $m: count $(cat m$m.count), expected $n"; exit 1; }; done < months.txt
python3 $C merge replay.jsonl 4 $(for m in $MONTHS; do echo m$m.sorted; done); rm -f m*.sorted
N=$(wc -l < replay.jsonl); echo "replay events $N" | tee replay.count
head -5000000 replay.jsonl > gate.jsonl; head -200000 gate.jsonl > dev.jsonl
python3 $C sample replay.jsonl $(( N < 220000000 ? N : 220000000 )) 8 25000 bench.jsonl
awk -F'\t' -v OFS='\t' '{print (NR - 1) % 24, $2}' gate.jsonl > gate-p24.jsonl
head -4000000 gate.jsonl > faultbase-4m.jsonl
awk -F'\t' -v OFS='\t' 'NR > 100050000 {exit} NR > 100000000 {print (NR - 100000001) % 24, $2}' replay.jsonl > sample-stream.jsonl
wc -l replay.jsonl gate.jsonl dev.jsonl bench.jsonl gate-p24.jsonl faultbase-4m.jsonl sample-stream.jsonl > lines.txt
sha256sum replay.jsonl gate.jsonl dev.jsonl bench.jsonl gate-p24.jsonl faultbase-4m.jsonl sample-stream.jsonl > SHA256SUMS
echo PREPARE-DONE
