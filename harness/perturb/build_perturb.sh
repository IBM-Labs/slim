#!/usr/bin/env bash
# usage: build_perturb.sh
set -euo pipefail
W=${W:-/home/ec2-user/agent-vm/workspace}; X=${X:-$W/bespoke-streaming}; O=${O:-$W/opt}; P=${P:-$O/nexmark-v2ref-perturb}
PATCH=$X/harness/perturb/generator.patch; OUT=$X/build/perturb; mkdir -p $OUT
REF_JAR=$(mktemp -d)/ref.jar
tar xzf $O/nexmark-v2ref/nexmark-flink/nexmark-flink.tgz -O nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar > $REF_JAR
EXTRA="com/github/nexmark/flink/JarQueryRunnerV2.class com/github/nexmark/flink/source/BenchNexmarkSource.class"

inject() {
  python3 - "$REF_JAR" "$1" $EXTRA <<'PY'
import sys, zipfile
src, dst, names = sys.argv[1], sys.argv[2], sys.argv[3:]
with zipfile.ZipFile(src) as s, zipfile.ZipFile(dst, "a", zipfile.ZIP_DEFLATED) as d:
    have = set(d.namelist())
    for n in names:
        if n not in have: d.writestr(s.getinfo(n), s.read(n))
PY
}

if [[ ! -d $P ]]; then
  cp -a $O/nexmark-v2ref $P
  (cd $P && git apply -p1 $PATCH)
fi
grep -q "Perturb.apply" $P/nexmark-flink/src/main/java/com/github/nexmark/flink/generator/NexmarkGenerator.java
rm -rf $P/nexmark-flink/target
(cd $P && mvn -o -q -B -pl nexmark-flink -am -DskipTests package)

B=$P/nexmark-flink/target/nexmark-flink-bin
inject $B/nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar
(cd $B && tar czf nexmark-flink.tgz nexmark-flink && cp nexmark-flink.tgz $P/nexmark-flink/nexmark-flink.tgz)

cp $P/nexmark-flink/target/original-nexmark-flink-0.3-SNAPSHOT.jar $OUT/nexmark-flink.jar
inject $OUT/nexmark-flink.jar

T=$(mktemp -d); cp -a $O/nexmark $T/nexmark
(cd $T/nexmark && git apply -p1 $PATCH && rm -rf nexmark-flink/target && mvn -o -q -B -pl nexmark-flink -am -DskipTests package)
python3 - $T/nexmark/nexmark-flink/target/original-nexmark-flink-0.3-SNAPSHOT.jar $OUT/nexmark-gen.jar <<'PY'
import sys, zipfile
src, dst = sys.argv[1:]
def keep(n):
    if n.startswith("META-INF/"): return n in ("META-INF/", "META-INF/services/") or n.startswith("META-INF/services/")
    if not n.startswith("com/"): return False
    base = n[len("com/github/nexmark/flink/"):] if n.startswith("com/github/nexmark/flink/") else ""
    return not (base.startswith("Benchmark") or base.startswith("QueryRunner") or base.startswith("metric/")
                or base.startswith("workload/"))
with zipfile.ZipFile(src) as s, zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as d:
    for i in s.infolist():
        if keep(i.filename): d.writestr(i, s.read(i.filename))
PY
rm -rf $T $(dirname $REF_JAR)
for j in $OUT/nexmark-flink.jar $OUT/nexmark-gen.jar; do
  python3 -c "import sys, zipfile; zipfile.ZipFile(sys.argv[1]).getinfo('com/github/nexmark/flink/generator/Perturb.class')" $j || { echo "$j: no Perturb"; exit 1; }
done
tar xzf $P/nexmark-flink/nexmark-flink.tgz -O nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar | python3 -c "
import sys, io, zipfile; z = zipfile.ZipFile(io.BytesIO(sys.stdin.buffer.read())); n = set(z.namelist())
assert {'com/github/nexmark/flink/generator/Perturb.class', 'com/github/nexmark/flink/JarQueryRunnerV2.class',
        'com/github/nexmark/flink/source/BenchNexmarkSource.class'} <= n; print('tgz jar ok')"
sha256sum $P/nexmark-flink/nexmark-flink.tgz $OUT/nexmark-flink.jar $OUT/nexmark-gen.jar
echo BUILD-PERTURB-DONE
