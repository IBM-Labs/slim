#!/usr/bin/env bash
# usage: vm_lateness_sweep.sh t4|t5:ATTEMPT RUN_DIR SITES.json [PATCH]     (env LS="0 60 600 3600 86400 0p": L in seconds,
set -uo pipefail
qt=$1; R=$2; SITES=$3; PATCH=${4:-}; q=${qt%%:*}; A=${qt##*:}
LS=${LS:-"0 60 600 3600 86400 0p"}
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; H=$X/harness/lateness; O=$X/results/lateness/$q-$A${OUT_TAG:+-$OUT_TAG}
P=$X/results/lateness/progress.txt; TR=/home/ec2-user/trace/dropoff
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh
mkdir -p $O/jars $O/checks $O/logs; cp $SITES $O/sites.json; [[ -n $PATCH ]] && cp $PATCH $O/patch.diff
cp ~/fingerprint.json $O/ 2>/dev/null; cp $X/results/trace/fingerprint.txt $O/ 2>/dev/null
J=$R/work-final; [[ -d $J/src ]] || { echo "$qt: no finished job in $R" | tee -a $P; exit 1; }
echo "$qt sweep start $(date -u +%H:%M) $R" >> $P
AL=(); if [[ -n ${ALIGN:-} ]]; then
  export BS_WM_ALIGN="lateness,${ALIGN%%,*} ms,${ALIGN##*,} ms" BS_WM_INTERVAL=${WM_INTERVAL:-10 ms}
  AL=(--align-drift-ms ${ALIGN%%,*} --align-update-ms ${ALIGN##*,})
  echo "align ${ALIGN}; watermark interval $BS_WM_INTERVAL" > $O/ALIGN.txt
fi
for L in $LS; do
  step=$([[ $L == *p ]] && echo 0 || echo ${STEP_MS:-10000})
  python3 $H/apply_lateness.py $J $O/jars/L$L --lateness-ms $((${L%p} * 1000)) --watermark-step-ms $step --query $q --sites $SITES \
    ${PATCH:+--patch $PATCH} --verify-jar $J/final.jar "${AL[@]}" > $O/jars/L$L.log 2>&1 || { echo "$qt: L=$L: apply_lateness failed (jars/L$L.log)" | tee -a $P; exit 1; }
done
FL=${FLOOR:-$([[ -n ${ALIGN:-} ]] && echo 1 || echo 0)}
if [[ $FL == 1 ]]; then
  F0=$O/jars/floor-src/src/main/java/exp2/candidate; rm -rf $O/jars/floor-src; mkdir -p $F0
  S0=$X/harness/trace/scaffold
  cp $S0/agent-env/Plumbing.java $S0/common/src/main/java/exp2/candidate/Rows.java $S0/t0/src/main/java/exp2/candidate/*.java $F0/
  echo '[]' > $O/jars/floor-sites.json
  python3 $H/apply_lateness.py $O/jars/floor-src $O/jars/floor --lateness-ms 0 --watermark-step-ms 0 --query t0 \
    --sites $O/jars/floor-sites.json "${AL[@]}" > $O/jars/floor.log 2>&1 || { echo "$qt: floor jar failed" | tee -a $P; exit 1; }
fi
cd $X/harness/runner
sed 's/^\(\s*\)delete_topic(out)$/\1pass  # keep the output topic/' run.py > run_keep.py
KT="$BS_KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server localhost:9092"
FULL=$TR/refs/ref-$q-check-full.json
jarof() { [[ $1 == stock ]] && echo stock || { [[ $1 == floor ]] && echo $O/jars/floor/t0.jar; } || echo $O/jars/L$1/$q.jar; }
if [[ ${CHECK:-1} == 1 ]]; then
  : > $O/check.txt
  for L in stock $LS; do
    n=$([[ $L == stock ]] && echo stock || echo L$L); lg=$O/checks/$n.log
    for try in 1 2 3; do
      BS_REPLAY_TIMEOUT_S=${REPLAY_TIMEOUT_S:-3600} flock /var/tmp/exp2-run.lock timeout 5400 python3 run_keep.py gate $q $(jarof $L) --quick --topic trace-check-do \
        --ref $FULL --label lat-check-$n > $lg 2>&1
      grep -q "job restarted during replay" $lg || break
      cp $lg $O/checks/$n-restarted-$try.log; o=g-$(basename "$(grep -o '"run_dir": "[^"]*"' $lg | tail -1 | cut -d'"' -f4)")-replay
      $KT --delete --topic $o > /dev/null 2>&1
    done
    rd=$(grep -o '"run_dir": "[^"]*"' $lg | tail -1 | cut -d'"' -f4); o=g-$(basename "$rd")-replay
    g=$(grep -o 'GATE [A-Z]*' $lg | tail -1)
    c=$(python3 $H/lateness_check.py admitted "$rd" $FULL $O/checks/$n-ref-admitted.json 2> $O/checks/$n-admitted.err)
    echo "$c" > $O/checks/$n-set-aside.json
    nd=$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print('n/a' if d.get('errors') else d['set_aside'])" "$c" 2>/dev/null || echo n/a)
    if grep -q "job restarted during replay" $lg; then v="INVALID (the job restarted: rerun; GuardDrop counts a restart's replayed records twice)"
    elif [[ $nd == n/a ]]; then v="WRONG (set-aside counts inconsistent with the input: checks/$n-set-aside.json)"
    elif [[ $g == "GATE PASS" && $nd == 0 ]]; then v=exact
    elif [[ $g == "GATE PASS" ]]; then v="WRONG (matches the whole input, yet reports $nd set aside)"
    elif python3 sql_check.py $q $o $O/checks/$n-ref-admitted.json > $O/checks/$n-admitted-check.txt 2>&1 && [[ $nd != n/a && $nd -gt 0 ]]; then v=exact-admitted
    else v=WRONG; fi
    echo "$n: set aside $nd; $g; verdict: $v; run $(basename "$rd") $(date -u +%H:%M)" >> $O/check.txt
    $KT --delete --topic $o > /dev/null 2>&1
  done
  echo "$qt checks done $(date -u +%H:%M): $(grep -c 'verdict: exact' $O/check.txt) exact, $(grep -c WRONG $O/check.txt) WRONG" >> $P
fi
if [[ ${MEASURE:-1} == 1 ]]; then
  N=$(awk '{print $3}' $TR/replay.count)
  REV=$(echo $LS | tr ' ' '\n' | tac | tr '\n' ' ')
  FA=$([[ $FL == 1 ]] && echo floor)
  ORDER="stock $FA"; for r in $(seq ${ROUNDS:-1}); do ORDER="$ORDER $LS $REV"; done; ORDER="$ORDER $FA stock"
  for L in $ORDER; do
    n=$([[ $L == stock || $L == floor ]] && echo $L || echo L$L)
    for try in 1 2 3; do
      lg=$O/logs/$n-$(date +%H%M%S).log
      BS_BENCH_TOPIC=trace-bench-do BS_STATE_PROBE=1 flock /var/tmp/exp2-run.lock timeout 6000 ./run.py bench \
        $([[ $L == floor ]] && echo q0 || echo $q) $(jarof $L) --events $N --minutes ${MINUTES:-90} --label lat-$n > $lg 2>&1
      rd=$(grep -o '"run_dir": "[^"]*"' $lg | tail -1 | cut -d'"' -f4)
      [[ -n $rd ]] && python3 $H/lateness_metrics.py $rd $([[ $L == stock || $L == floor ]] && echo "$L -" || echo "job $L") >> $O/measure.txt
      [[ -n $rd ]] && grep -q '"status": "FINISHED"' $rd/result.json && break
    done
  done
  echo "$qt measure done $(date -u +%H:%M)" >> $P
fi
python3 $H/lateness_report.py $O > $O/REPORT.md 2>&1
echo "$qt sweep done $(date -u +%H:%M)" >> $P
