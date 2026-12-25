#!/usr/bin/env bash
# usage: perturb_setup.sh "QUERY ..."
set -uo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; ST=/home/ec2-user/stage; P=$ST/perturb
O=$X/results/perturbed; mkdir -p $O; C=$O/setup-check.txt; : > $C; rm -f $O/PERTURB-SETUP-DONE $O/PERTURB-SETUP-FAILED
QUERIES=${1:-}
say() { echo "$*" | tee -a $C; }
fail() { say "FAILED: $*"; touch $O/PERTURB-SETUP-FAILED; exit 1; }
cd $X; source harness/runner/vm/env.sh; K=$BS_KAFKA_HOME/bin; DAYT=${BS_GATE_DAY:-}
[[ -n $DAYT ]] || fail "no BS_GATE_DAY in vm/env.sh"
[[ -f results/invab/SETUP-DONE ]] || fail "invab_vm_setup.sh has not finished"
say "== perturbed setup on $(hostname) $(date -u +%FT%TZ); code $(cat $X/.invab-code-commit 2>/dev/null); queries: ${QUERIES:-none}"
for i in $(seq 240); do [[ -s $P/perturb-gate.tgz && -s $P/gate-day-p24.sha256 && -s $P/perturb-gate.tgz.sha256 ]] && break; sleep 60; done
(cd $P && sha256sum -c --quiet perturb-gate.tgz.sha256) && say "[ok] perturb-gate.tgz: sha256 = MANIFEST.sha256" || fail "perturb-gate.tgz missing or sha256 wrong"
for f in nexmark-gen.jar nexmark-flink.jar perturb-faultbase-4m.jsonl.zst.part00 perturb-gate.tgz; do [[ -s $P/$f ]] || fail "missing $P/$f"; done
python3 -c "import sys, zipfile; [zipfile.ZipFile(j).getinfo('com/github/nexmark/flink/generator/Perturb.class') for j in sys.argv[1:]]" $P/nexmark-gen.jar $P/nexmark-flink.jar || fail "jars without Perturb"
cp $P/nexmark-gen.jar build/nexmark-gen.jar; cp $P/nexmark-flink.jar build/v2/nexmark-flink.jar
sudo cp $P/nexmark-gen.jar /opt/exp2/lib/nexmark-gen.jar; sudo chmod 644 /opt/exp2/lib/nexmark-gen.jar
(cd harness/structured/lib && javac -cp "$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump.java) || fail "Dump compile"
(cd harness/structured/lib && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 20000 4 /tmp/perturb-check.jsonl > /dev/null 2>&1)
python3 - /tmp/perturb-check.jsonl <<'PY' || fail "Dump does not produce perturbed ids"
import json, sys
ids = [json.loads(l.split("\t", 1)[1])["auction"]["id"] for l in open(sys.argv[1]) if '"event_type":1' in l]
assert max(ids) > 10**9
PY
rm -f /tmp/perturb-check.jsonl; say "[ok] perturbed generator: build/nexmark-gen.jar, build/v2/nexmark-flink.jar, /opt/exp2/lib (Dump gives perturbed ids)"
FB=$X/build/faultbase-4m.jsonl; zstd -d -q -f $P/perturb-faultbase-4m.jsonl.zst.part00 -o $FB || fail "fault base: zstd"
[[ $(sha256sum $FB | cut -c1-64) == d824f02943cac3b1c55fd37d1db053e5641f7e93681623bca4809bc10ba266c5 ]] && say "[ok] fault base: the recorded perturbed (sha256 d824f029...)" || fail "fault base sha256"
T=$(mktemp -d); tar -C $T -xzf $P/perturb-gate.tgz || fail "perturb-gate.tgz"
G=$T/data/streams/nexmark-dev2-p24.jsonl; [[ -s $G ]] || fail "perturb-gate.tgz has no nexmark-dev2-p24.jsonl"
want=$(tr ' ' '\n' < $T/bespoke-streaming/build/perturb-topic-sums.txt | awk -F: '$1=="nexmark-dev2-p24" {print $2}')
[[ $(sort -S 8G $G | sha256sum | cut -c1-64) == $want ]] || fail "perturbed gate stream: content checksum differs from the recorded one"
cp $G $ST/pert-nexmark-dev2-p24.jsonl
replay_topic() {
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $1 > /dev/null 2>&1 || true; sleep 5
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $1 --partitions 24 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == 24 ]] && break; sleep 1; done; sleep 5
  java -cp "$X/harness/structured/lib:$X/harness/oracle/target/harness.jar" Produce $2 $1 > /dev/null || return 1
  [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == 24 ]]
}
replay_topic nexmark-dev2-p24 $G && say "[ok] gate topic nexmark-dev2-p24: the recorded perturbed stream (content checksum = perturb-topic-sums.txt), replayed" || fail "replay nexmark-dev2-p24"
(cd harness/structured && python3 -m lib.daystream $G $ST/$DAYT.jsonl) > $O/daystream.json 2>&1 || fail "day stream: $(tail -1 $O/daystream.json)"
pin=$(awk -v f=$DAYT.jsonl '$2==f {print $1}' $P/gate-day-p24.sha256 2>/dev/null)
[[ -n $pin && $(sha256sum $ST/$DAYT.jsonl | cut -c1-64) == $pin ]] && say "[ok] day stream $DAYT on the perturbed gate stream: sha256 = results/perturbed/gate-day-p24.sha256 ($(cat $O/daystream.json))" \
  || fail "day stream: sha256 $(sha256sum $ST/$DAYT.jsonl | cut -c1-16) differs from the pin"
replay_topic $DAYT $ST/$DAYT.jsonl && say "[ok] day topic $DAYT replayed (24 partitions)" || fail "replay $DAYT"
SS=$W/data/streams; mkdir -p $SS; cp $G $SS/.tmp && mv $SS/.tmp $SS/nexmark-dev2-p24.jsonl; mv $ST/$DAYT.jsonl $SS/$DAYT.jsonl
say "[ok] data/streams: the pause tests' files are the perturbed gate and day streams"
rm -f build/refs/ref-*-p24.json build/refs/ref-*-$DAYT.json
cd harness/runner
for q in $QUERIES; do
  ORACLE_TOPICS=nexmark-dev2 bash make_refs.sh $q > $O/refs-$q.log 2>&1
  for t in nexmark-dev2-p24 $DAYT; do f=$X/build/refs/ref-$q-$t.json; [[ -s $f ]] || fail "$q: no $f ($(tail -1 $O/refs-$q.log))"; done
  old=$(ls $T/bespoke-streaming/build/refs/ref-$q-nexmark-dev2-p24.json 2>/dev/null)
  if [[ -n $old ]]; then cmp -s $old $X/build/refs/ref-$q-nexmark-dev2-p24.json && say "[ok] $q exact answer on the perturbed gate topic = the recorded one" \
    || say "[--] $q exact answer differs from the recorded file (byte order); judged by stock below"; fi
  flock /var/tmp/exp2-run.lock timeout 3600 ./run.py gate $q stock --quick --label pert721-stock-check > $O/stock-gate-$q.log 2>&1
  g=$(grep -o 'GATE [A-Z]*' $O/stock-gate-$q.log | tail -1); t=$(grep -oE '\] (day-)?replay: (PASS|FAIL)' $O/stock-gate-$q.log | sed 's/^\] //' | paste -sd, -)
  [[ $g == "GATE PASS" ]] && say "[ok] $q: stock Flink on the perturbed gate and day topics: $g ($t)" || fail "$q: stock Flink on the perturbed gate: ${g:-no verdict} ($t)"
done
cd $X
cp $T/bespoke-streaming/scaffold/data-profile-nexmark-dev.txt scaffold/data-profile-nexmark-dev.txt && say "[ok] data profile: the recorded perturbed (perturb-gate.tgz)" || fail "no data profile in perturb-gate.tgz"
cp harness/perturb/CONTEXT.md scaffold/CONTEXT.md
python3 - <<'PY'
for p in ["scaffold/TASK.md", "scaffold/TASK-scratch.md"]:
    try: s = open(p).read()
    except FileNotFoundError: continue
    s = s.replace("It covers how Nexmark generates the data (id density,\n  hot keys, auction lifetimes, ordering), stock Flink's numbers", "It covers what is known about the data (only what can be\n  measured), stock Flink's numbers")
    s = s.replace("It covers how Nexmark generates the data, stock Flink's", "It covers what is known about the data (only what can be measured), stock Flink's")
    open(p, "w").write(s)
PY
grep -q "how Nexmark generates" scaffold/TASK.md && fail "TASK.md still points to the generator description"
sed -i 's/contain the split boundaries, where bids arrive for auctions that opened about 2,000 s earlier in event time)/contain the split boundaries)/' harness/structured/briefs/COMMON.md
grep -q "about 2,000 s earlier" harness/structured/briefs/COMMON.md && fail "COMMON.md still describes the split boundaries"
for f in scaffold/baselines/baseline-*.md; do grep -q "perturbed\|different data generator" $f || printf '\nNote: these stock numbers were measured on standard Nexmark data; this run uses a different data generator with the same schema.\n' >> $f; done
say "[ok] briefs: scaffold/CONTEXT.md = harness/perturb/CONTEXT.md; TASK.md, COMMON.md, BASELINE.md notes as for Nexmark"
rm -rf $T
printf 'PROBE_BASE=%s\nIN_PLACE=1\n' $ST/pert-nexmark-dev2-p24.jsonl > ~/.probe-env
SB=$X/results/safety-round/sandbox
sudo install -o root -g root -m 755 $SB/exp2-probe /usr/local/bin/exp2-probe && sudo install -o root -g root -m 755 $SB/exp2-probe-runner /usr/local/bin/exp2-probe-runner
f=/etc/sudoers.d/92-exp2agent; sudo grep -q exp2-probe-runner $f || echo 'exp1agent ALL=(ec2-user) NOPASSWD: /usr/local/bin/exp2-probe-runner' | sudo tee -a $f > /dev/null
sudo visudo -c -q && say "[ok] probes: ~/.probe-env (PROBE_BASE = the perturbed gate stream, IN_PLACE=1); exp2-probe installed" || fail "sudoers"
ME=$HOME/.config/agent-vm/model.env
if [[ -n $QUERIES ]]; then
  [[ -f $ME ]] || fail "no $ME: run 'bench-vm relay GROUP' in the pod"
  ln -sf $ME ~/.exp2-agent-env
  m=$(bash -c ". ~/.exp2-agent-env; echo \$ANTHROPIC_DEFAULT_OPUS_MODEL"); [[ $m == aws/claude-opus-5-5 ]] || fail "model $m"
  say "$(bash $X/harness/invab/vm/invab_vm_modelcheck.sh)"
fi
touch $O/PERTURB-SETUP-DONE; say "PERTURB-SETUP-DONE"
