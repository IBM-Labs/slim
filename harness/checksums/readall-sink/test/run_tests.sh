#!/usr/bin/env bash
# usage: run_tests.sh OUT   (FLINK_LIB: Flink 2.3's lib/; M2: the Maven repository)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); OUT=$(mkdir -p "$1" && cd "$1" && pwd)
FLINK_LIB=${FLINK_LIB:-$HERE/../../../../opt/flink-2.3.0/lib}; M2=${M2:-$HOME/.m2/repository}
B=$OUT/build; rm -rf "$B"; mkdir -p "$B"; cp -r "$HERE/../pom.xml" "$HERE/../src" "$B/"
(cd "$B" && mvn -q -B -o -Dmaven.repo.local="$M2" package)
CP="$B/tc:$B/target/readall-sink.jar:$FLINK_LIB/*"; mkdir -p "$B/tc"
javac -nowarn -d "$B/tc" -cp "$B/target/readall-sink.jar:$FLINK_LIB/*" "$HERE"/exp2/readall/*.java
rc=0
for fm in false true; do
  rm -rf "$OUT/unit-$fm"; java -Xmx1g -Dreadall.checksum.full=$fm -cp "$CP" exp2.readall.ChecksumTest "$OUT/unit-$fm" > "$OUT/unit-$fm.txt" 2>&1 || rc=1
  grep -E "FAIL|CHECKSUM-TEST" "$OUT/unit-$fm.txt"
done
rm -rf "$OUT/it"; timeout 900 java -Xmx2g -cp "$CP" exp2.readall.SinkIT "$OUT/it" > "$OUT/it.txt" 2>&1 || rc=1
grep -E "^  (ok|FAIL)|SINK-IT" "$OUT/it.txt"
if [[ -n ${BENCH:-} ]]; then
  : > "$OUT/bench.jsonl"; mkdir -p "$OUT/bench-tmp"
  for o in 0:lazy 0:binary 1:lazy 1:binary 2:lazy 2:binary; do
    java -Donly=$o -Xmx2g -Xms2g -cp "$CP" exp2.readall.ReadAllBench "$OUT/bench-tmp" ${BENCH_ROWS:-1000000} ${BENCH_ROUNDS:-9} 2>/dev/null >> "$OUT/bench.jsonl"
    rm -f "$OUT/bench-tmp"/*
  done
  rm -rf "$OUT/bench-tmp"
fi
exit $rc
