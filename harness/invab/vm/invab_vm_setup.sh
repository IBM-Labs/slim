#!/usr/bin/env bash
# usage: invab_vm_setup.sh "QUERY ..."     (no queries: no exact answers and no model, e.g. a group for faults only)
set -uo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; ST=/home/ec2-user/stage
O=$X/results/invab; mkdir -p $O $X/build/refs $X/build/structured-runs; C=$O/setup-check.txt; : > $C; rm -f $O/SETUP-DONE $O/SETUP-FAILED
QUERIES=${1:-}
PINS=${SLIM_PINS:-$X/setup/pins}; FBB=${SLIM_FAULTBASE_BYTES:-1349080613}
MODEL=${SLIM_REF_MODEL:-aws/claude-opus-5-5}
say() { echo "$*" | tee -a $C; }
fail() { say "FAILED: $*"; touch $O/SETUP-FAILED; exit 1; }
say "== invariant ablation setup on $(hostname) $(date -u +%FT%TZ); code $(cat $X/.invab-code-commit 2>/dev/null); queries: ${QUERIES:-none}"
sudo dnf install -y -q zstd > /dev/null 2>&1 || true
(cd $ST && grep -E '  (gate-nexmark-dev2-p24|faultbase-4m)\.jsonl\.zst\.part00$' MANIFEST.sha256 | sha256sum -c --quiet) \
  && say "[ok] release assets: gate-nexmark-dev2-p24 and faultbase-4m sha256 = MANIFEST.sha256" || fail "release assets differ from MANIFEST.sha256"
FB=$X/build/faultbase-4m.jsonl
[[ $(stat -c %s $FB 2>/dev/null) == $FBB ]] || zstd -d -q -f $ST/faultbase-4m.jsonl.zst.part00 -o $FB
[[ $(stat -c %s $FB) == $FBB ]] && say "[ok] fault base: $FB ($FBB bytes, as pinned)" || fail "fault base size wrong"
zstd -d -q -f $ST/gate-nexmark-dev2-p24.jsonl.zst.part00 -o $ST/nexmark-dev2-p24.jsonl || fail "gate stream: zstd"
sums="nexmark-dev2-p24:$(sort -S 8G $ST/nexmark-dev2-p24.jsonl | sha256sum | cut -c1-64)"
DAYT=$(source $X/harness/runner/vm/env.sh; echo ${BS_GATE_DAY:-}); TOPICS=nexmark-dev2-p24
if [[ -n $DAYT ]]; then
  (cd $X/harness/structured && python3 -m lib.daystream $ST/nexmark-dev2-p24.jsonl $ST/$DAYT.jsonl) > $O/daystream.json 2>&1 || fail "day stream: $(tail -1 $O/daystream.json)"
  want=$(awk -v f=$DAYT.jsonl '$2==f {print $1}' $PINS/gate-day-p24.sha256)
  [[ $(sha256sum $ST/$DAYT.jsonl | cut -c1-64) == $want ]] && say "[ok] day stream $DAYT: sha256 = setup/pins/gate-day-p24.sha256 ($(cat $O/daystream.json))" \
    || fail "day stream $DAYT: sha256 differs from setup/pins/gate-day-p24.sha256"
  sums="$sums $DAYT:$(sort -S 8G $ST/$DAYT.jsonl | sha256sum | cut -c1-64)"; TOPICS="$TOPICS $DAYT"
fi
ME=$HOME/.config/agent-vm/model.env
( umask 077; if [[ -n $QUERIES && -f $ME ]]; then cp $ME $ST/model.env; else echo "# no model access (faults only)" > $ST/model.env; fi )
TOPICS="$TOPICS" TOPIC_SUMS="$sums" bash $X/harness/runner/vm/agent_setup.sh > $O/agent-setup.log 2>&1
grep -q AGENT-SETUP-DONE $O/agent-setup.log || { tail -5 $O/agent-setup.log | tee -a $C; fail "agent_setup.sh"; }
for t in $TOPICS; do say "[ok] agent_setup.sh: $(grep "^$t:" $O/agent-setup.log)"; done
source $X/harness/runner/vm/env.sh
for t in $TOPICS; do
  np=$($BS_KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $t 2>/dev/null | grep -c 'Leader: 1')
  [[ $np == 24 ]] && say "[ok] Kafka: $t has 24 partitions with a leader" || fail "$t: $np partitions"
done
cd $X/harness/runner
for q in $QUERIES; do
  ORACLE_TOPICS=nexmark-dev2 bash make_refs.sh $q > $O/refs-$q.log 2>&1
  f=$X/build/refs/ref-$q-nexmark-dev2-p24.json; [[ -s $f ]] || fail "$q: make_refs.sh wrote no $f ($(tail -1 $O/refs-$q.log))"
  s=$(sha256sum $f | cut -c1-64); want=$(awk -v f=ref-$q-nexmark-dev2-p24.json '$3==f {print $1}' $PINS/gate-refs-p24.txt)
  if [[ $s == $want ]]; then say "[ok] $q exact answer: sha256 = the reported runs' (setup/pins/gate-refs-p24.txt)"
  else say "[--] $q exact answer: sha256 differs from the reported runs' (expected for q18: rows written in no fixed order); judged by stock below"; fi
  if [[ -n $DAYT ]]; then
    f=$X/build/refs/ref-$q-$DAYT.json; [[ -s $f ]] || fail "$q: make_refs.sh wrote no $f ($(tail -1 $O/refs-$q.log))"
    s=$(sha256sum $f | cut -c1-64); want=$(awk -v f=ref-$q-$DAYT.json '$3==f {print $1}' $PINS/gate-refs-p24-day.txt 2>/dev/null)
    if [[ $s == $want ]]; then say "[ok] $q exact answer on $DAYT: sha256 = setup/pins/gate-refs-p24-day.txt"
    else say "[--] $q exact answer on $DAYT: sha256 ${s:0:16} not in setup/pins/gate-refs-p24-day.txt ($(wc -c < $f) bytes); judged by stock below"; fi
  fi
  flock /var/tmp/exp2-run.lock timeout 3600 ./run.py gate $q stock --quick --label invab-stock-check > $O/stock-gate-$q.log 2>&1
  g=$(grep -o 'GATE [A-Z]*' $O/stock-gate-$q.log | tail -1)
  t=$(grep -oE '\] (day-)?replay: (PASS|FAIL)' $O/stock-gate-$q.log | sed 's/^\] //' | paste -sd, -)
  [[ $g == "GATE PASS" ]] && say "[ok] $q: stock Flink on the gate: $g ($t)" || say "[!!] $q: stock Flink on the gate: ${g:-no verdict} ($t; see $O/stock-gate-$q.log)"
  [[ -n $DAYT && $t == "replay: PASS"* && $t != *"day-replay: PASS"* ]] && fail "$q: stock Flink fails the day stream ($t; see $O/stock-gate-$q.log)"
  [[ -s $X/scaffold/baselines/baseline-$q.md ]] && say "[ok] $q: BASELINE.md (scaffold/baselines/baseline-$q.md)" || fail "$q: no baseline"
done
cd $X
[[ -s $ST/restjars/sweep-agent-q0.jar ]] && say "[ok] speed check floor jar: ~/stage/restjars/sweep-agent-q0.jar" || fail "no floor jar"
[[ -s /opt/exp2/gate/fixed-classes.sha256 ]] && say "[ok] pinned Plumbing hashes: $(wc -l < /opt/exp2/gate/fixed-classes.sha256) classes" || fail "no fixed-classes.sha256"
if [[ -f $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java ]]; then
  grep -q 'exp2/candidate/OwnedState.class' /opt/exp2/gate/fixed-classes.sha256 && say "[ok] OwnedState helper pinned" \
    || fail "OwnedState helper not in fixed-classes.sha256 (rerun agent_setup.sh)"
fi
bs=$(sudo sha256sum /opt/exp1/bin/claude | cut -c1-16)
[[ $bs == fe503f65c6289d59 ]] && say "[ok] Claude Code binary: /opt/exp1/bin/claude sha256 $bs... (2.1.286, the base's = the reported runs')" \
  || say "[!!] Claude Code binary sha256 $bs..., not the base's fe503f65c6289d59"
if [[ -z $QUERIES ]]; then
  say "[--] model: none for this group (no queries): pipeline runs cannot start here"
elif [[ ! -f $ME ]]; then
  fail "no $ME: run 'bench-vm relay GROUP' in the pod, then this setup again"
else
  ln -sf $ME ~/.exp2-agent-env
  m=$(bash -c ". ~/.exp2-agent-env; echo \$ANTHROPIC_DEFAULT_OPUS_MODEL")
  [[ $m == $MODEL ]] && say "[ok] the agent's model (ANTHROPIC_DEFAULT_OPUS_MODEL in the relay's env): $m = the reported runs'" || fail "relay env names model '$m', not the reported runs' $MODEL"
  if [[ -n ${AGENT_MODEL:-} ]]; then
    rm -f ~/.exp2-agent-env; ( umask 077; printf '. %s\nANTHROPIC_DEFAULT_OPUS_MODEL=%s\n' $ME $AGENT_MODEL > ~/.exp2-agent-env )
    m=$(bash -c ". ~/.exp2-agent-env; echo \$ANTHROPIC_DEFAULT_OPUS_MODEL")
    [[ $m == $AGENT_MODEL ]] && say "[--] the agent's model overridden (AGENT_MODEL): ANTHROPIC_DEFAULT_OPUS_MODEL=$m, the rest the relay's env" || fail "override failed: '$m'"
  fi
  say "$(bash $X/harness/invab/vm/invab_vm_modelcheck.sh)"
fi
say "[ok] disk: $(df -BG --output=avail $W | tail -1 | tr -dc 0-9) GB free on $W"
touch $O/SETUP-DONE; say "SETUP-DONE"
