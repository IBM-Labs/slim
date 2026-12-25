#!/usr/bin/env bash
# usage: cluster_speed.sh QUERY N ROUNDS IP CG      (env: FLOOR=14.0 SPEED_FACTOR=3)
set -uo pipefail
q=$1; n=$2; ROUNDS=$3; IP=$4; CG=$5
X=${X:-$PWD}; NC=$X/harness/nexmark-cluster; TAG=${TAG:-slim}; D=$X/results/agent-runs/$q-$TAG-$n
FLOOR=${FLOOR:-14.0}; F=${SPEED_FACTOR:-3}; V=$TAG$([[ $n == 1 ]] && echo a || echo b)
L=$X/build/cluster-speed/$q-$TAG-$n; mkdir -p $L; LOG=$L/log.txt
O=$X/build/nexmark-cluster/$CG; KC=(-o BatchMode=yes -o UserKnownHostsFile=$O/known_hosts -i ${BENCH_KEY:-$HOME/.ssh/bench-key})
B=$(dirname $(grep -l "^$IP\$" $X/build/agent-vms/*/ips | head -1)); KA=(-o BatchMode=yes -o UserKnownHostsFile=$B/known_hosts -i ${BENCH_KEY:-$HOME/.ssh/bench-key})
measure() {
  local src=$1 tag=$2 T=$(mktemp -d)
  mkdir -p $T/results/agent-runs/$q-$tag && cp -r $src $T/results/agent-runs/$q-$tag/src && ln -s $X/build $T/build && ln -s $X/scaffold $T/scaffold
  (QUERIES=$q SUFFIX=-$tag VARIANT=$tag bash $NC/build_agent_jars.sh $T $L) > $L/build-$tag.log 2>&1
  [[ -f $L/agent-$tag-$q.jar ]] || { echo none; return; }
  rsync -a -e "ssh ${KC[*]}" $L/agent-$tag-$q.jar ec2-user@$(sed -n 1p $O/ips):nx/agent-jars/
  local out; out=$(flock /tmp/cluster-$CG.lock env PROFILE_S=15 bash $NC/.cluster-frozen-$CG.sh run $CG agent-$tag $q 2>&1 | tail -1)
  local d=$(ls -td $O/results/agent-$tag-$q-* | head -1); cp $d/profile.txt $L/profile-$tag.txt 2>/dev/null
  python3 -c "import json,sys; d=json.loads(sys.argv[1]); s=d.get('exact') or {}; v=d.get('vertices') or [{}]
print(s.get('cpu_s') if d.get('flink_job_state')=='FINISHED' and v[0].get('read_records') in (None,50000000) and s.get('cpu_s') else 'none')" "$out" 2>/dev/null || echo none
  rm -rf $T
}
cur=$D/src; best=$(measure $cur ${V}r0); echo "$(date -u +%H:%M) round 0 (filed job): $best" >> $LOG
for k in $(seq 1 $ROUNDS); do
  python3 -c "import sys; c='$best'; sys.exit(0 if c != 'none' and float(c) <= $F * $FLOOR else 1)" && { echo "$(date -u +%H:%M) at or below $F x floor: done" >> $LOG; break; }
  { echo "Your job passes every correctness check. On Nexmark's metric, measured by the orchestrator on the reference cluster"
    echo "(8 TaskManagers of one slot, Nexmark's V2 procedure: 150 M events of warm-up, a checkpoint, a restore from it, then the"
    echo "50 M measured events; the cost includes the restore), it costs Cores x Time = $best CPU seconds. A job that only reads"
    echo "the stream and passes every bid through costs $FLOOR there; the target is at most $F x floor = $(python3 -c "print(round($F*$FLOOR,1))")."
    echo; echo "CPU profile of one TaskManager during the measured job (restore included):"; echo; head -60 $L/profile-$( [[ $k == 1 ]] && echo ${V}r0 || echo ${V}r$((k-1))).txt 2>/dev/null
    echo; echo "Optimize the job (stage 5 brief, 'Then optimize'); keep the Stage-3 summary and the guards; every version"
    echo "you keep must pass the full gate. Leave the fastest passing version as ~/work/final.jar."; } > $L/feedback-$k.md
  R=/home/ec2-user/resume/$q-$TAG-$n-r$k; ssh -n "${KA[@]}" ec2-user@$IP "rm -rf $R && mkdir -p $R"
  rsync -a -e "ssh ${KA[*]}" $D/stage1 $D/stage2 $D/stage3 $D/stage4 $D/stage5 ec2-user@$IP:$R/
  rsync -a -e "ssh ${KA[*]}" $cur/ ec2-user@$IP:$R/src/; rsync -a -e "ssh ${KA[*]}" $L/feedback-$k.md ec2-user@$IP:$R/feedback.md
  jar=$([[ $k == 1 ]] && echo $X/build/$TAG-jars/gate/$q-$TAG-$n.jar || echo $L/final-r$((k-1)).jar); rsync -a -e "ssh ${KA[*]}" $jar ec2-user@$IP:$R/final.jar
  ssh -n "${KA[@]}" ec2-user@$IP "cd ~; RESUME_FROM=$R FEEDBACK=$R/feedback.md FEEDBACK_HEADER='## Speed round: the orchestrator measured your job on the reference cluster' \
    SKIP_FAULTS=1 STAGE5_USD=8 STAGE5_MIN=45 bash agent-vm/workspace/bespoke-streaming/harness/structured/orchestrate.sh $q > /tmp/cspeed-$q-$n-$k.log 2>&1; \
    ls -td agent-vm/workspace/bespoke-streaming/build/structured-runs/$q-* | head -1" > $L/run-$k.txt
  RR=$(tail -1 $L/run-$k.txt); mkdir -p $L/round$k
  rsync -a -e "ssh ${KA[*]}" --exclude target --exclude w --exclude data --exclude verify-job ec2-user@$IP:$RR/ $L/round$k/ 2>/dev/null
  if grep -q 'GATE PASS' $L/round$k/gate-full.log 2>/dev/null && [[ -d $L/round$k/work-final/src ]]; then
    c=$(measure $L/round$k/work-final/src ${V}r$k); echo "$(date -u +%H:%M) round $k: $c (gate PASS)" >> $LOG
    if [[ $c != none ]] && python3 -c "import sys; sys.exit(0 if float('$c') < float('$best') else 1)"; then
      best=$c; cur=$L/round$k/work-final/src; cp $L/round$k/work-final/final.jar $L/final-r$k.jar; echo "$(date -u +%H:%M) kept round $k" >> $LOG
    else [[ $k == 1 ]] && cp $X/build/$TAG-jars/gate/$q-$TAG-$n.jar $L/final-r$k.jar || cp $L/final-r$((k-1)).jar $L/final-r$k.jar; fi
  else
    echo "$(date -u +%H:%M) round $k: Stage 5 or the gate failed; previous version kept" >> $LOG
    [[ $k == 1 ]] && cp $X/build/$TAG-jars/gate/$q-$TAG-$n.jar $L/final-r$k.jar || cp $L/final-r$((k-1)).jar $L/final-r$k.jar
  fi
done
echo "$(date -u +%H:%M) KEPT $best $cur" >> $LOG
