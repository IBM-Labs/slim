#!/usr/bin/env bash
# usage: safety_round.sh QUERY N ROUNDS IP      -> build/safety-rounds/QUERY-slim-N/{log.txt,round*/,probe-r*/}
set -uo pipefail
q=$1; n=$2; ROUNDS=$3; IP=$4
X=${X:-$PWD}; TAG=${TAG:-slim}; D=$X/results/agent-runs/$q-$TAG-$n
L=$X/build/safety-rounds/$q-$TAG-$n${LTAG:-}; mkdir -p $L; LOG=$L/log.txt
B=$(dirname $(grep -l "^$IP\$" $X/build/agent-vms/*/ips | head -1)); KA=(-o BatchMode=yes -o UserKnownHostsFile=$B/known_hosts -i ${BENCH_KEY:-$HOME/.ssh/bench-key})
V=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$V/harness/probe
ssh -n "${KA[@]}" ec2-user@$IP "mkdir -p ~/safety/$q-$n ~/probe-frozen/$q"
rsync -a --delete -e "ssh ${KA[*]}" $D/frozen-stages1-4/ ec2-user@$IP:probe-frozen/$q/
rsync -a -e "ssh ${KA[*]}" $D/frozen-stages1-4/ ec2-user@$IP:safety/$q-$n/frozen/
probe() {
  rsync -a --delete -e "ssh ${KA[*]}" $1/ ec2-user@$IP:safety/$q-$n/src-$2/
  local res=PASSED
  for rep in $(seq 1 ${PROBE_REPS:-1}); do
    for try in 1 2; do
      ssh -n "${KA[@]}" ec2-user@$IP "bash $P/probe_job.sh $q ~/safety/$q-$n/src-$2 ~/safety/$q-$n/frozen ~/safety/$q-$n/probe-$2-$rep > ~/safety/$q-$n/probe-$2-$rep.log 2>&1"
      rsync -a -e "ssh ${KA[*]}" --exclude setaside.jar ec2-user@$IP:safety/$q-$n/probe-$2-$rep/ $L/probe-$2-$rep/
      r=$(tail -1 $L/probe-$2-$rep/summary.txt 2>/dev/null | sed -n 's/^PROBES-//p'); [[ $r == INCOMPLETE || -z $r ]] || break
    done
    r=${r:-INCOMPLETE}
    if [[ $r == FAILED ]]; then res=FAILED; rm -rf $L/probe-$2; cp -r $L/probe-$2-$rep $L/probe-$2; break; fi
    [[ $r == INCOMPLETE ]] && res=INCOMPLETE
    rm -rf $L/probe-$2; cp -r $L/probe-$2-$rep $L/probe-$2
  done
  echo $res
}
cur=${CUR_SRC:-$D/src}; jar=${CUR_JAR:-$X/build/$TAG-jars/gate/$q-$TAG-$n.jar}
if [[ -n ${SEED_R0:-} ]]; then rm -rf $L/probe-r0; cp -r $SEED_R0 $L/probe-r0; r=FAILED; echo "$(date -u +%H:%M) round 0 (filed job): probes FAILED (seeded from $SEED_R0)" >> $LOG
else r=$(probe $cur r0); echo "$(date -u +%H:%M) round 0 (filed job): probes $r" >> $LOG; fi
k=0
while [[ $r != PASSED && $k -lt $ROUNDS ]]; do
  k=$((k+1))
  { echo "Your job passes every correctness check of the acceptance test. The orchestrator also tested its set-aside build: every"
    echo "guard's stop replaced by the default violation policy (report the violating record, set it aside, continue: \`throw new"
    echo "IllegalStateException(\"guard: ...\")\` becomes \`GuardDrop.report(\"guard: ...\"); return;\`), on probe streams built from"
    echo "the gate stream that break one of your correctness invariants. In set-aside mode the output must be the exact answer on"
    echo "the admitted input: the stream without the records your guards reported (or, if they reported nothing, the whole"
    echo "stream). On these probes it is not:"
    cat $L/probe-$( [[ $k == 1 ]] && echo r0 || echo r$((k-1)) )/feedback.md 2>/dev/null
    pr=$( [[ $k == 1 ]] && echo r0 || echo r$((k-1)) ); nf=$(grep -l PROBES-FAILED $L/probe-$pr-*/summary.txt 2>/dev/null | wc -l); nr=$(ls -d $L/probe-$pr-* 2>/dev/null | wc -l)
    [[ $nr -gt 1 ]] && echo "(These probes failed in $nf of $nr repetitions of the same stream: the outcome depends on timing.)"
    echo
    echo "A record a guard sets aside must not change any state or output before its guard sees it: no state upstream of a"
    echo "guard (a cache, a pre-filter, a pre-aggregate, a local join or a side output chained to the source) may act on a record"
    echo "the guard may still reject, and a guard must run before the record changes the state of its own operator. Fix the job"
    echo "You can run these probes yourself: \`exp2-probe [--kind KIND] [--reps N]\` tests the set-aside build of your current"
    echo "source (~/work/src) on the same probe streams and prints each verdict, and for a failing probe the records and the"
    echo "rows that differ (KIND as in the probe names above; N = 1-3 repetitions). The outcome can depend on timing: one"
    echo "passing repetition is not proof, and the orchestrator runs every probe three times."
    echo "(stage 5 brief); keep the Stage-3 summary and the guards; every version you keep must pass the full gate. Leave the"
    echo "passing version as ~/work/final.jar."; } > $L/feedback-$k.md
  R=/home/ec2-user/resume/$q-$TAG-$n-s$k; ssh -n "${KA[@]}" ec2-user@$IP "rm -rf $R && mkdir -p $R"
  rsync -a -e "ssh ${KA[*]}" $D/stage1 $D/stage2 $D/stage3 $D/stage4 $D/stage5 ec2-user@$IP:$R/
  rsync -a -e "ssh ${KA[*]}" $cur/ ec2-user@$IP:$R/src/; rsync -a -e "ssh ${KA[*]}" $L/feedback-$k.md ec2-user@$IP:$R/feedback.md
  rsync -a -e "ssh ${KA[*]}" $jar ec2-user@$IP:$R/final.jar
  ssh -n "${KA[@]}" ec2-user@$IP "cd ~; RESUME_FROM=$R FEEDBACK=$R/feedback.md FEEDBACK_HEADER='## Safety round: the orchestrator tested your job in set-aside mode' \
    SKIP_FAULTS=1 STAGE5_USD=8 STAGE5_MIN=45 bash agent-vm/workspace/bespoke-streaming/harness/structured/orchestrate.sh $q > /tmp/safety-$q-$n-$k.log 2>&1; \
    ls -td agent-vm/workspace/bespoke-streaming/build/structured-runs/$q-* | head -1" > $L/run-$k.txt
  RR=$(tail -1 $L/run-$k.txt); mkdir -p $L/round$k
  [[ $RR == agent-vm/* ]] || { echo "$(date -u +%H:%M) round $k: no run dir from the VM (ssh lost); the previous version stays the current one" >> $LOG; continue; }
  rsync -a -e "ssh ${KA[*]}" --exclude target --exclude w --exclude data --exclude verify-job ec2-user@$IP:$RR/ $L/round$k/ 2>/dev/null
  if grep -q 'GATE PASS' $L/round$k/gate-full.log 2>/dev/null && [[ -d $L/round$k/work-final/src ]]; then
    cur=$L/round$k/work-final/src; jar=$L/round$k/work-final/final.jar
    r=$(probe $cur r$k); echo "$(date -u +%H:%M) round $k: gate PASS, probes $r" >> $LOG
  else
    echo "$(date -u +%H:%M) round $k: Stage 5 or the gate failed; the previous version stays the current one" >> $LOG
  fi
done
if [[ $r == PASSED ]]; then echo "$(date -u +%H:%M) KEPT $cur" >> $LOG; else echo "$(date -u +%H:%M) NOT-PASSED after $k rounds (current $cur)" >> $LOG; fi
