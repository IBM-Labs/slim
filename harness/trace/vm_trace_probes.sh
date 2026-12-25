#!/usr/bin/env bash
# usage: vm_trace_probes.sh            (env: ROUNDS 4, PROBE_REPS 3, MEASURE_NEW 1)
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; H=$X/harness/trace; O=$X/results/trace-runs; P=$O/progress.txt; PL=$O/probes.txt
ROUNDS=${ROUNDS:-4}; REPS=${PROBE_REPS:-3}
source $X/harness/runner/vm/env.sh; source $H/vm/trace-env.sh
sudo install -o root -g root -m 755 $X/harness/probe/sandbox/exp2-probe /usr/local/bin/exp2-probe
sudo install -o root -g root -m 755 $H/sandbox/exp2-probe-runner /usr/local/bin/exp2-probe-runner
f=/etc/sudoers.d/92-exp2agent
sudo grep -q exp2-probe-runner $f || echo 'exp1agent ALL=(ec2-user) NOPASSWD: /usr/local/bin/exp2-probe-runner' | sudo tee -a $f > /dev/null
sudo visudo -c -q || { echo "sudoers check failed" >> $PL; exit 1; }
probe() {
  local q=${1%%:*} res=PASSED r
  for rep in $(seq 1 $REPS); do
    for try in 1 2; do
      flock /var/tmp/exp2-run.lock bash $H/probe_trace.sh $q $2 $3 $L/probe-$4-$rep > $L/probe-$4-$rep.log 2>&1 < /dev/null
      r=$(tail -1 $L/probe-$4-$rep/summary.txt 2>/dev/null | sed -n 's/^PROBES-//p'); [[ $r == INCOMPLETE || -z $r ]] || break
    done
    r=${r:-INCOMPLETE}; rm -f $L/probe-$4-$rep/setaside.jar
    rm -rf $L/probe-$4; cp -r $L/probe-$4-$rep $L/probe-$4
    if [[ $r == FAILED ]]; then res=FAILED; break; fi
    [[ $r == INCOMPLETE ]] && res=INCOMPLETE
  done
  echo $res
}
while read -r qt _ _ R <&3; do
  q=${qt%%:*}; a=${qt##*:}; L=$O/probes/$q-$a; mkdir -p $L; LOG=$L/log.txt
  grep -q "^$qt \(KEPT\|NOT-PASSED\|no finished\)" $PL 2>/dev/null && continue
  [[ -f $R/work-final/final.jar && -d $R/frozen && -f $R/DONE && ! -f $R/STOPPED ]] || { echo "$qt no finished job ($R)" >> $PL; continue; }
  rm -rf ~/probe-frozen/$q; mkdir -p ~/probe-frozen; cp -r $R/frozen ~/probe-frozen/$q
  cur=$R/work-final/src; jar=$R/work-final/final.jar; RR=$R
  r=$(probe $qt $cur $R/frozen r0); echo "$(date -u +%H:%M) round 0 (filed job): probes $r" >> $LOG; echo "$qt round 0: probes $r" >> $PL
  k=0
  while [[ $r == FAILED && $k -lt $ROUNDS ]]; do
    k=$((k+1)); pr=r$((k-1)); [[ $k == 1 ]] && pr=r0
    { echo "Your job passes every correctness check of the acceptance test. The orchestrator also tested its set-aside build: every"
      echo "guard's stop replaced by the default violation policy (report the violating record, set it aside, continue: \`throw new"
      echo "IllegalStateException(\"guard: ...\")\` becomes \`GuardDrop.report(\"guard: ...\"); return;\`), on probe streams built from"
      echo "the gate stream that break one of your correctness invariants. In set-aside mode the output must be the exact answer on"
      echo "the admitted input: the stream without the records your guards reported (or, if they reported nothing, the whole"
      echo "stream). On these probes it is not:"
      cat $L/probe-$pr/feedback.md 2>/dev/null
      nf=$(grep -l PROBES-FAILED $L/probe-$pr-*/summary.txt 2>/dev/null | wc -l); nr=$(ls -d $L/probe-$pr-* 2>/dev/null | grep -v '\.log$' | wc -l)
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
    RS=/home/ec2-user/resume/$q-$a-s$k; rm -rf $RS; mkdir -p $RS
    for st in 1 2 3 4 5; do cp -r $R/work-final/stage$st $RS/; done
    cp -r $cur $RS/src; cp $jar $RS/final.jar; cp $L/feedback-$k.md $RS/feedback.md
    (cd ~ && RESUME_FROM=$RS FEEDBACK=$RS/feedback.md FEEDBACK_HEADER='## Safety round: the orchestrator tested your job in set-aside mode' \
      SKIP_FAULTS=1 STAGE5_USD=8 STAGE5_MIN=45 bash $H/structured/orchestrate.sh $q > $L/orchestrate-$k.log 2>&1 < /dev/null)
    NR=$(ls -td $X/build/structured-runs/$q-* | head -1); echo "$NR" > $L/run-$k.txt
    if [[ $NR != "$RR" ]] && grep -q 'GATE PASS' $NR/gate-full.log 2>/dev/null && [[ -d $NR/work-final/src && -f $NR/work-final/final.jar ]]; then
      cur=$NR/work-final/src; jar=$NR/work-final/final.jar; RR=$NR
      r=$(probe $qt $cur $R/frozen r$k); echo "$(date -u +%H:%M) round $k: gate PASS, probes $r" >> $LOG; echo "$qt round $k: gate PASS, probes $r ($NR)" >> $PL
    else
      echo "$(date -u +%H:%M) round $k: Stage 5 or the gate failed; the previous version stays the current one" >> $LOG; echo "$qt round $k: Stage 5 or gate failed" >> $PL
    fi
  done
  if [[ $r == PASSED ]]; then
    echo "$(date -u +%H:%M) KEPT $RR" >> $LOG; echo "$qt KEPT $RR (round $k)" >> $PL
    if [[ $k -gt 0 && ${MEASURE_NEW:-1} == 1 && ! -f ~/stage/STOP ]]; then
      echo "MEASURE $qt start $(date -u +%H:%M) $RR (safety round $k)" >> $P; bash $H/vm_trace_measure.sh $qt $RR < /dev/null; echo "MEASURE $qt done $(date -u +%H:%M)" >> $P
    fi
  else
    echo "$(date -u +%H:%M) NOT-PASSED after $k rounds (current $RR)" >> $LOG; echo "$qt NOT-PASSED after $k rounds ($r; current $RR)" >> $PL
  fi
done 3< <(grep -E '^t[123]:[0-9]+ done ' $P)
echo "PROBES721-ALLDONE $(date -u +%H:%M)" >> $PL
