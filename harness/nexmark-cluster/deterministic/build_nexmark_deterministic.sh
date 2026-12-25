#!/usr/bin/env bash
# usage: build_nexmark_deterministic.sh [OUT.tgz]   (default build/v2/nexmark-flink-deterministic.tgz)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); REPO=$(cd "$HERE/../../.." && pwd); OPT=$(cd "$REPO/../opt" && pwd)
SRC=${NEXMARK_SRC:-$OPT/nexmark-v2ref/nexmark-flink}; TGZ=${NEXMARK_TGZ_IN:-$SRC/nexmark-flink.tgz}
FLINK=${FLINK_HOME:-$OPT/flink-2.3.0}; OUT=${1:-$REPO/build/v2/nexmark-flink-deterministic.tgz}
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
tar -C "$T" -xzf "$TGZ"
JAR=$(ls "$T"/nexmark-flink/lib/nexmark-flink-*.jar)
G=$SRC/src/main/java/com/github/nexmark/flink; mkdir -p "$T/src" "$T/classes"
patch1() {
  python3 - "$@" <<'PY'
import sys
f, old, new = sys.argv[1:4]; t = open(f).read()
if t.count(old) != 1:
    sys.exit(f"{f}: {t.count(old)} occurrences of {old!r}")
open(f, 'w').write(t.replace(old, new))
PY
}
for f in source/BenchNexmarkSource source/NexmarkTableSourceFactory generator/NexmarkGenerator generator/model/BidGenerator generator/model/StringsGenerator; do
  cp "$G/$f.java" "$T/src/"
done
patch1 "$T/src/BenchNexmarkSource.java" 'new GeneratorConfig(conf, System.currentTimeMillis(),' 'new GeneratorConfig(conf, Long.getLong("nexmark.base.time", System.currentTimeMillis()),'
patch1 "$T/src/NexmarkTableSourceFactory.java" $'\t\t\tSystem.currentTimeMillis(),' $'\t\t\tLong.getLong("nexmark.base.time", System.currentTimeMillis()),'
patch1 "$T/src/NexmarkGenerator.java" '  private final SplittableRandom random = new SplittableRandom();' \
  $'  private final SplittableRandom random = new SplittableRandom();\n  /** -Dnexmark.seed=S: every event\'s draws from a generator seeded by S and its id. */\n  private static final Long SEED = Long.getLong("nexmark.seed");'
patch1 "$T/src/NexmarkGenerator.java" '    long newEventId = getNextEventId();' \
  $'    long newEventId = getNextEventId();\n    SplittableRandom random = SEED == null ? this.random : new SplittableRandom(SEED ^ newEventId * 0x9E3779B97F4A7C15L);'
patch1 "$T/src/BidGenerator.java" '  private static final SplittableRandom random = new SplittableRandom();' \
  '  private static final SplittableRandom random = Long.getLong("nexmark.seed") == null ? new SplittableRandom() : new SplittableRandom(Long.getLong("nexmark.seed") ^ 0x2545F4914F6CDD1DL);'
patch1 "$T/src/StringsGenerator.java" 'nextExactString(new SplittableRandom(), 1024 * 1024)' \
  'nextExactString(Long.getLong("nexmark.seed") == null ? new SplittableRandom() : new SplittableRandom(Long.getLong("nexmark.seed") ^ 0x6A09E667F3BCC909L), 1024 * 1024)'
javac -nowarn --release 11 -cp "$JAR:$FLINK/lib/*" -d "$T/classes" "$T"/src/*.java
(cd "$T/classes" && find . -name '*.class' | sort > ../classes.txt)
echo "deterministic Nexmark : -Dnexmark.base.time, -Dnexmark.seed; built $(date -u +%FT%TZ) from $TGZ" > "$T/classes/nexmark-deterministic.txt"
(cd "$T/classes" && jar uf "$JAR" nexmark-deterministic.txt $(cat ../classes.txt))
mkdir -p "$(dirname "$OUT")"
tar -C "$T" -czf "$OUT.tmp" nexmark-flink && mv "$OUT.tmp" "$OUT"
echo "$OUT: $(tr '\n' ' ' < "$T/classes.txt")"
