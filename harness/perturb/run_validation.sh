#!/usr/bin/env bash
# side-by-side table that VALIDATION.md quotes. usage: run_validation.sh [N P]   (default 4000000 4; SKIP_DUMP=1: no Dump md5s)
set -euo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; F="$X/../opt/flink-2.3.0/lib/*"
N=${1:-4000000}; P=${2:-4}; V=$X/build/perturb/validation; mkdir -p $V; C=$(mktemp -d)
javac -d $C -cp "$X/build/v2/nexmark-flink.jar:$F" $X/harness/perturb/Validate.java
declare -A JAR=([std-flink]=$X/build/v2/nexmark-flink.jar [std-gen]=$X/build/nexmark-gen.jar
                [pert-flink]=$X/build/perturb/nexmark-flink.jar [pert-gen]=$X/build/perturb/nexmark-gen.jar)
for k in std-flink pert-flink std-gen pert-gen; do for r in 1 2; do
  java -Xmx12g -cp "$C:${JAR[$k]}:$F" Validate $N $P > $V/$k-$N-$P-run$r.tsv 2> /dev/null
done; done
D=$(mktemp -d)
[[ -n ${SKIP_DUMP:-} ]] || for k in std-flink pert-flink std-gen pert-gen; do for r in 1 2; do
  (cd $X/harness/structured/lib && java -cp ".:${JAR[$k]}:$F" Dump $N $P $D/out.jsonl 2> /dev/null)
  echo "$k run$r $(md5sum < $D/out.jsonl | cut -c1-32)"; rm -f $D/out.jsonl
done; done > $V/dump-md5-$N-$P.txt
[[ -z ${SKIP_DUMP:-} ]] || echo skipped > $V/dump-md5-$N-$P.txt
rm -rf $C $D
python3 - $V $N $P <<'PY'
import sys
V, N, P = sys.argv[1:]
def load(k, r): return dict(l.rstrip("\n").split("\t", 1) for l in open(f"{V}/{k}-{N}-{P}-run{r}.tsv"))
s, p = load("std-flink", 1), load("pert-flink", 1)
print(f"| measure ({int(N):,} events, {P} splits) | standard | perturbed |"); print("|---|---|---|")
for key in s:
    if key.startswith("top10_") or key.startswith("digest"): continue
    print(f"| {key} | {s[key]} | {p[key]} |")
print(); print("| jar | Validate digest_full run1 / run2 | digest_deterministic_part run1 / run2 |"); print("|---|---|---|")
for k in ["std-flink", "pert-flink", "std-gen", "pert-gen"]:
    a, b = load(k, 1), load(k, 2)
    print(f"| {k} | {a['digest_full']} / {b['digest_full']} ({'same' if a['digest_full']==b['digest_full'] else 'DIFFER'}) "
          f"| {a['digest_deterministic_part']} / {b['digest_deterministic_part']} ({'same' if a['digest_deterministic_part']==b['digest_deterministic_part'] else 'DIFFER'}) |")
print(); print("Dump output md5:"); print(open(f"{V}/dump-md5-{N}-{P}.txt").read())
PY
