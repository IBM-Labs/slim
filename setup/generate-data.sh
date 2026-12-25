#!/usr/bin/env bash
# Generates the pipeline's data deterministically, instead of using the runs' files (docs/DATA.md), then sets the agent
# machine up with them (setup/gate-data.sh, SLIM_DATA=generated) and records every query's exact answers.
#   gate stream   5 M events, 24 partitions, each one generator split in event-time order; first event time
#                 2026-11-17 17:00:33.131 UTC, the runs' (their generator took it from the wall clock); the runs'
#                 split-to-partition assignment (assets/gate-partition-map.txt). It equals the runs' gate stream
#                 partition by partition (checked on the runs' file: 24 of 24 partitions identical).
#   day stream    lib/daystream.py's midnight-crossing copy of it, as the setup derives it.
#   fault base    4 M events on 4 splits from 2026-11-02 00:00 UTC (Dump's base time, as the runs' orchestrate.sh), drawn
#                 from the seeded generator: same structure and statistics as the runs' fault base, other random draws
#                 (theirs came from Nexmark's unseeded generator and cannot be regenerated).
# The generator is nexmark-patch/nexmark-exp.patch's (fixed seeds: build/nexmark-gen.jar) through setup/gen/GenDump.java;
# the output depends only on the event counts, base times and the partition map: two runs give the same files.
# Writes OUT/: the compressed files under the runs' names, MANIFEST.sha256 (their sha256), CONTENT.sha256 (the
# uncompressed files'), pins/ (the checksums the setup checks: the day stream's, and the exact answers the runs pinned,
# which apply because the gate stream is the same), faultbase.bytes; after the setup refs.sha256 (the exact answers here)
# usage: setup/generate-data.sh [QUERY ...]   (env: OUT, default ~/slim-data-generated; NO_SETUP=1 only generates)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); source "$HERE/versions.sh"; X=$SLIM_REPO
OUT=${OUT:-$HOME/slim-data-generated}; C=$X/build/gen-classes; mkdir -p $OUT/pins $C
GATE_BASE_MS=1794934833131; FAULT_BASE_MS=1793577600000
CP="$C:$X/build/nexmark-gen.jar:$SLIM_OPT/flink-$FLINK_VERSION/lib/*"
javac -nowarn -d $C -cp "$X/build/nexmark-gen.jar:$SLIM_OPT/flink-$FLINK_VERSION/lib/*" $X/harness/structured/lib/Dump.java "$HERE/gen/GenDump.java"
T=$(mktemp -d -p $X/build); trap 'rm -rf $T' EXIT
echo "== gate stream, fault base"
java -cp "$CP" GenDump 5000000 24 $GATE_BASE_MS $T/nexmark-dev2-p24.jsonl "$HERE/assets/gate-partition-map.txt"
java -cp "$CP" GenDump 4000000 4 $FAULT_BASE_MS $T/faultbase-4m.jsonl
echo "== day stream"
(cd $X/harness/structured && python3 -m lib.daystream $T/nexmark-dev2-p24.jsonl $T/nexmark-dev2-p24-day.jsonl)
(cd $T && sha256sum nexmark-dev2-p24.jsonl nexmark-dev2-p24-day.jsonl faultbase-4m.jsonl) > $OUT/CONTENT.sha256
{ echo "# setup/generate-data.sh: sha256 of the day stream lib/daystream.py writes from the generated gate stream. sha256  file"
  grep ' nexmark-dev2-p24-day.jsonl$' $OUT/CONTENT.sha256; } > $OUT/pins/gate-day-p24.sha256
cp $X/setup/pins/gate-refs-p24.txt $OUT/pins/; cp $X/setup/pins/gate-refs-p24-day.txt $OUT/pins/
stat -c %s $T/faultbase-4m.jsonl > $OUT/faultbase.bytes
zstd -q -f -T1 $T/nexmark-dev2-p24.jsonl -o $OUT/gate-nexmark-dev2-p24.jsonl.zst.part00
zstd -q -f -T1 $T/faultbase-4m.jsonl -o $OUT/faultbase-4m.jsonl.zst.part00
(cd $OUT && sha256sum gate-nexmark-dev2-p24.jsonl.zst.part00 faultbase-4m.jsonl.zst.part00) > $OUT/MANIFEST.sha256
cat $OUT/CONTENT.sha256
[[ -n ${NO_SETUP:-} ]] && exit 0
echo "== setup with the generated data, exact answers"
SLIM_DATA=generated DATA_DIR=$OUT bash "$HERE/gate-data.sh" "$@"
(cd $X/build/refs && for f in ref-*-nexmark-dev2-p24.json ref-*-nexmark-dev2-p24-day.json; do
  [[ -f $f ]] && echo "$(sha256sum $f | cut -c1-64)  $(stat -c %s $f)  $f"; done) > $OUT/refs.sha256
same=$(cat $X/setup/pins/gate-refs-p24.txt $X/setup/pins/gate-refs-p24-day.txt | grep -v '^#' | awk '{print $1}' | grep -cFxf - <(awk '{print $1}' $OUT/refs.sha256) || true)
echo "exact answers: $(wc -l < $OUT/refs.sha256) written (OUT/refs.sha256), $same byte-identical to the runs' (q12 q18 q19 write rows in no fixed order)"
