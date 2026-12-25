#!/usr/bin/env bash
# usage: orchestrate.sh QUERY   (env: STAGE_MIN minutes per stage (default 15, stage 5: 45), STAGE_USD per stage (2.50))
set -uo pipefail
source ~/.exp2-agent-env
q=$1; Q=$(echo $q | sed 's/q/Q/')
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/structured; H=/home/exp1agent
R=$X/build/structured-runs/$q-$(date +%m%d-%H%M); mkdir -p $R
if [[ -n "${STAGE2_ALLOW:-}" ]]; then
  CT="unique bounded_disorder referential_bound clustered_arrival punctuation"
  [[ $STAGE2_ALLOW == none || " $CT " == *" $STAGE2_ALLOW "* ]] || { echo "STAGE2_ALLOW=$STAGE2_ALLOW: not none or one of $CT"; exit 1; }
  if [[ $STAGE2_ALLOW == none ]]; then AVAIL="only \`dense_increasing\` (performance only)"
  else AVAIL="\`$STAGE2_ALLOW\` and \`dense_increasing\` (performance only)"; fi
  EX=($(for x in $CT; do [[ $x != $STAGE2_ALLOW ]] && echo "\`$x\`"; done))
  EXCL="$(IFS=,; echo "${EX[*]:0:${#EX[@]}-1}" | sed 's/,/, /g') and ${EX[-1]} are"
  echo $STAGE2_ALLOW > $R/STAGE2_ALLOW
fi
$X/harness/runner/vm/stage_agent.sh $q > $R/stage.log 2>&1 || { echo "staging failed"; exit 1; }
D=$R/data; mkdir -p $D
if [[ -n "${BS_TRACE_DEV:-}" ]]; then
  cp $BS_TRACE_DEV $D/dev.jsonl; cp $BS_TRACE_BENCH $D/bench.jsonl
else
(cd $S/lib && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 200000 4 $D/dev.jsonl 2>/dev/null \
  && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 200000000 8 $D/bench.jsonl 25000 2>/dev/null \
  && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 50000 24 $D/sample-stream.jsonl 2>/dev/null)
fi
FB=$X/build/faultbase-4m.jsonl
[[ -s $FB ]] || (cd $S/lib && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 4000000 4 $FB.tmp 2>/dev/null && mv $FB.tmp $FB)
echo $q > $D/QUERY
[[ -f $S/user-constants/$q.json ]] && cp $S/user-constants/$q.json $D/USER.json
T=struct-dev-$q-$$; $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 4 --replication-factor 1 >/dev/null
java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $D/dev.jsonl $T > /dev/null
(cd $X/harness/runner && source vm/env.sh && case $q in
   q4|q9|q20) java -Xmx16g -cp ../oracle/target/harness.jar exp2.harness.Oracle reference $q $T $D/ref.json ;;
   q11|q18|q19) python3 py_reference.py $q $T $D/ref.json ;;
   *) BS_REF_ROWS=$D/ref-rows.jsonl python3 sql_reference.py $q $T $D/ref.json ;;
 esac) > $R/ref.log 2>&1
$X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $T > /dev/null 2>&1
: > $D/stock-sample.jsonl
if [[ $q != q12 ]]; then
  T=struct-sample-$q-$$; $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 24 --replication-factor 1 >/dev/null
  java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $D/sample-stream.jsonl $T > /dev/null
  (cd $X/harness/runner && source vm/env.sh && case $q in
     q11|q18|q19) python3 py_reference.py $q $T $D/sample-ref.json ;;
     *) BS_REF_SAMPLE=$D/stock-sample.jsonl python3 sql_reference.py $q $T $D/sample-ref.json ;;
   esac) > $R/sample.log 2>&1
  $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $T > /dev/null 2>&1
fi
sudo mkdir -p $H/work/data $H/work/lib $H/work/checks
sudo cp $D/dev.jsonl $D/bench.jsonl $D/QUERY $D/stock-sample.jsonl $H/work/data/
[[ -f $D/USER.json ]] && sudo cp $D/USER.json $H/work/data/
sudo cp $S/lib/*.py $H/work/lib/; sudo cp $S/checks/stage_check.py $S/checks/refcompare.py $S/checks/__init__.py $X/harness/runner/codescan.py $H/work/checks/
sudo cp $X/harness/runner/fixedclasses.py $H/work/checks/
python3 $X/harness/runner/fixedclasses.py sources $X/scaffold | sudo tee $H/work/checks/fixed-sources.sha256 > /dev/null
sudo cp $S/briefs/THEORY.md $H/work/THEORY.md
[[ -n "${STAGE2_ALLOW:-}" ]] && sudo cp $S/checks/stage2_allow.py $H/work/checks/
sudo chown -R exp1agent: $H/work
echo "{\"query\": \"$q\", \"stages\": []}" > $R/stages.json
SC=${BS_SCAFFOLD:-$X/scaffold}
fixed_src() {
  local C=$H/work/src/main/java/exp2/candidate; sudo mkdir -p $C
  sudo cp $SC/agent-env/Plumbing.java $C/Plumbing.java; sudo cp $SC/common/src/main/java/exp2/candidate/OwnedState.java $C/OwnedState.java
  sudo chown -R exp1agent: $H/work/src
}
run_stage() {
  local n=$1 m=$2 usd=$3 a=$4 extra=${5:-}
  { sed "s/__QUERY__/$q/g; s/__JOB__/${Q}Job/g" $S/briefs/COMMON.md; echo; sed "s/__QUERY__/$q/g; s/__JOB__/${Q}Job/g" $S/briefs/$([[ $n == 5 && -n "${E7_BRIEF:-}" ]] && echo $E7_BRIEF || echo stage$n.md)
    [[ -n "${MODE_BRIEF:-}" && ( $n == 4 || $n == 5 ) ]] && cat $S/briefs/$MODE_BRIEF
    [[ $n == 2 && -n "${STAGE2_ALLOW:-}" ]] && { echo; sed "s/__AVAILABLE__/$AVAIL/; s/__EXCLUDED__/$EXCL/; s/__ALLOW__/$STAGE2_ALLOW/" $S/briefs/stage2-allow.md; }
    if [[ -n "$extra" ]]; then echo; if [[ -n "${E7_BRIEF:-}" ]]; then echo "## Notes from the orchestrator"; elif [[ -n "${FEEDBACK_HEADER:-}" ]]; then echo "$FEEDBACK_HEADER"; elif [[ -n "${RESUME_FROM:-}" ]]; then echo "## The orchestrator ran your job on the reference cluster: it did not complete"; elif [[ $a -ge 3 ]]; then echo "## Speed round: the orchestrator measured your job"; else echo "## The check failed on your previous attempt; fix this"; fi; echo; cat "$extra"; fi; } > /tmp/brief-$n.md
  sudo cp /tmp/brief-$n.md $H/work/STAGE.md; echo "$m minutes" | sudo tee $H/work/LIMIT > /dev/null; sudo chown exp1agent: $H/work/STAGE.md $H/work/LIMIT
  sudo mkdir -p $H/work/stage$n && sudo chown exp1agent: $H/work/stage$n
  [[ $n == 5 ]] && fixed_src
  sudo rm -rf /var/log/exp1/* && sudo chown exp1agent: /var/log/exp1
  echo "Read ~/work/STAGE.md and carry out the stage it describes. Everything you need is in ~/work/. Stop when your stage's check passes or your time is up." | sudo tee /var/log/exp1/prompt.txt > /dev/null
  sudo chmod 644 /var/log/exp1/prompt.txt
  sudo -u exp1agent env -i HOME=$H PATH=/usr/local/bin:/usr/bin:/bin \
    ANTHROPIC_BASE_URL="$ANTHROPIC_BASE_URL" ANTHROPIC_AUTH_TOKEN="$ANTHROPIC_AUTH_TOKEN" \
    ANTHROPIC_DEFAULT_OPUS_MODEL="$ANTHROPIC_DEFAULT_OPUS_MODEL" CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    bash -c "cd ~/work && timeout $((m + 2))m /opt/exp1/bin/claude -p \"\$(cat /var/log/exp1/prompt.txt)\" \
      --model opus --max-budget-usd $usd --dangerously-skip-permissions --output-format stream-json --verbose \
      > /var/log/exp1/transcript.jsonl 2> /var/log/exp1/stderr.log < /dev/null"
  mkdir -p $R/stage$n-a$a; sudo cp /var/log/exp1/* $R/stage$n-a$a/ 2>/dev/null
  sudo cp -r $H/work/stage$n $R/stage$n-a$a/artifacts 2>/dev/null; sudo chown -R ec2-user: $R
  grep '"type":"result"' $R/stage$n-a$a/transcript.jsonl | python3 -c "import json,sys
for l in sys.stdin: d=json.loads(l); print(d.get('total_cost_usd'), d.get('num_turns'))" > $R/stage$n-a$a/cost.txt
  rm -rf $R/w && sudo cp -r $H/work $R/w && sudo chown -R ec2-user: $R/w; cp $D/ref.json $R/w/data/ 2>/dev/null; cp $D/ref-rows.jsonl $R/w/data/ 2>/dev/null
  local chk="stage_check.py $n"; [[ $n == 2 && -n "${STAGE2_ALLOW:-}" ]] && chk="stage2_allow.py $STAGE2_ALLOW"
  (cd $S && FROZEN=$([[ $n == 5 ]] && echo $R/frozen) timeout 1800 python3 checks/$chk $R/w $R/w/data) > $R/stage$n-a$a/check.json 2> $R/stage$n-a$a/check.err
  local rc=$?
  if [[ $n == 5 ]]; then for st in 1 2 3 4; do sudo rm -rf $H/work/stage$st; sudo cp -r $R/frozen/stage$st $H/work/stage$st; done; sudo chown -R exp1agent: $H/work; fi
  if [[ $n == 5 && "${MODE_BRIEF:-}" == forst.md ]] && grep -rlE 'isUsingCustomRawKeyedState|getRawKeyedOperatorStateOutput|getRawKeyedStateInputs|OwnedState\.create' $R/w/src --exclude=OwnedState.java >/dev/null 2>&1; then
    python3 - $R/stage$n-a$a/check.json <<'PY'
import json, sys
p = sys.argv[1]
try: c = json.load(open(p))
except Exception: c = {"stage": 5, "errors": []}
c["pass"] = False; c.setdefault("errors", []).insert(0, "deployment rule: raw keyed state is not allowed in this run; keep all state in Flink-managed state (no raw keyed state, no OwnedState)")
json.dump(c, open(p, "w"))
PY
    rc=1
  fi
  [[ $n == 2 ]] && sudo cp $R/w/stage2/profile.json $H/work/stage2/ && sudo chown exp1agent: $H/work/stage2/profile.json
  python3 - $R $n $a $rc <<'PY'
import json, sys
R, n, a, rc = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
p = json.load(open(f"{R}/stages.json")); c = open(f"{R}/stage{n}-a{a}/cost.txt").read().split() or [None, None]
try: chk = json.load(open(f"{R}/stage{n}-a{a}/check.json"))
except Exception: chk = {"pass": False, "errors": [open(f"{R}/stage{n}-a{a}/check.err").read()[-1500:]]}
p["stages"].append({"stage": n, "attempt": a, "pass": rc == 0, "cost_usd": c[0], "turns": c[1], "errors": chk.get("errors", [])[:10], "report": chk.get("report")})
json.dump(p, open(f"{R}/stages.json", "w"), indent=1, default=str)
PY
  return $rc
}
LEDGER=${LEDGER:-$X/build/structured-runs/ledger.txt}; CAP=${CAP_USD:-150}
spent() { python3 -c "
import json,glob
s=float(open('$LEDGER').read().split()[0]) if __import__('os').path.exists('$LEDGER') else 0.0
for f in glob.glob('$X/build/structured-runs/*/stages.json'):
    s+=sum(float(x['cost_usd'] or 0) for x in json.load(open(f))['stages'])
print(round(s,2))"; }
if [[ -n "${RESUME_FROM:-}" ]]; then
  for st in 1 2 3 4 5; do sudo rm -rf $H/work/stage$st; sudo cp -r $RESUME_FROM/stage$st $H/work/stage$st; done
  sudo rm -rf $H/work/src; sudo cp -r $RESUME_FROM/src $H/work/src; sudo cp $RESUME_FROM/final.jar $H/work/final.jar
  sudo chown -R exp1agent: $H/work
  fixed_src
  if ! python3 $X/harness/runner/fixedclasses.py check $RESUME_FROM/final.jar > $R/resume-plumbing.txt 2>&1; then
    sudo -u exp1agent bash -c 'cd ~/work && mvn -q -B -o package > /tmp/resume-build.log 2>&1 && cp target/candidate.jar final.jar' \
      && echo "rebuilt final.jar with the fixed sources" >> $R/resume-plumbing.txt || echo "rebuild failed; old final.jar kept" >> $R/resume-plumbing.txt
  fi
fi
freeze() { rm -rf $R/frozen; mkdir -p $R/frozen; for st in 1 2 3 4; do sudo cp -r $H/work/stage$st $R/frozen/stage$st; done; sudo chown -R ec2-user: $R/frozen; }
[[ -n "${RESUME_FROM:-}" ]] && freeze
if [[ -n "${RESUME_STAGE1:-}" ]]; then
  sudo rm -rf $H/work/stage1; sudo cp -r $RESUME_STAGE1/w/stage1 $H/work/stage1; sudo chown -R exp1agent: $H/work
  rm -rf $R/w && sudo cp -r $H/work $R/w && sudo chown -R ec2-user: $R/w; cp $D/ref.json $R/w/data/ 2>/dev/null; cp $D/ref-rows.jsonl $R/w/data/ 2>/dev/null
  (cd $S && timeout 1800 python3 checks/stage_check.py 1 $R/w $R/w/data) > $R/stage1-recheck.json 2> $R/stage1-recheck.err; rc=$?
  python3 - $R $RESUME_STAGE1 $rc <<'PY'
import json, sys
R, old, rc = sys.argv[1], sys.argv[2], int(sys.argv[3])
p = json.load(open(f"{R}/stages.json")); prev = [x for x in json.load(open(f"{old}/stages.json"))["stages"] if x["stage"] == 1]
try: chk = json.load(open(f"{R}/stage1-recheck.json"))
except Exception: chk = {"errors": [open(f"{R}/stage1-recheck.err").read()[-1500:]]}
p["stages"] = prev + [{"stage": 1, "attempt": prev[-1]["attempt"], "pass": rc == 0, "cost_usd": "0", "turns": "0", "recheck": f"the last plan of {old}, checked again by value (DECISIONS 39)", "errors": chk.get("errors", [])[:10], "report": chk.get("report")}]
json.dump(p, open(f"{R}/stages.json", "w"), indent=1, default=str)
PY
  [[ $rc == 0 ]] || { echo "stage 1 (re-checked) failed; stopping" | tee $R/STOPPED; }
fi
for n in 1 2 3 4 5; do
  if [[ -n "${RESUME_STAGE1:-}" && $n == 1 ]]; then [[ -f $R/STOPPED ]] && break; continue; fi
  if [[ -n "${RESUME_FROM:-}" && $n -lt 5 ]]; then continue; fi
  if python3 -c "import sys; sys.exit(0 if $(spent) + ${STAGE_USD:-2.5} > $CAP else 1)"; then echo "spend cap reached before stage $n ($(spent) of $CAP USD)" | tee $R/STOPPED; break; fi
  m=${STAGE_MIN:-15}; [[ $n == 5 ]] && m=${STAGE5_MIN:-45}
  usd=${STAGE_USD:-2.5}; [[ $n == 5 ]] && usd=${STAGE5_USD:-8}
  if [[ -n "${RESUME_FROM:-}" && $n == 5 ]]; then run_stage 5 $m $usd 3 "$FEEDBACK" && continue; echo "stage 5 (resumed) failed; stopping" | tee $R/STOPPED; break; fi
  run_stage $n $m $usd 1 && { [[ $n == 4 ]] && freeze; continue; }
  python3 -c "import json; print('\n'.join(json.load(open('$R/stage$n-a1/check.json'))['errors']))" > $R/stage$n-errors.txt 2>/dev/null || cp $R/stage$n-a1/check.err $R/stage$n-errors.txt
  run_stage $n $m $usd 2 $R/stage$n-errors.txt && { [[ $n == 4 ]] && freeze; continue; }
  echo "stage $n failed twice; stopping" | tee $R/STOPPED; break
done
bench_ct() {
  (cd $X/harness/runner && source vm/env.sh && flock /var/tmp/exp2-run.lock timeout 3600 ./run.py bench $2 $1 --events 220000000 --minutes 45 \
     --profile ${3:-0} --label $4 > $R/$4.log 2>&1)
  local d=$(grep -o '"run_dir": "[^"]*"' $R/$4.log | tail -1 | cut -d'"' -f4)
  [[ -n "$d" ]] && (cd $X/harness/runner && ./nexmark_metric.py "$d") > $R/$4.metric 2>/dev/null
  python3 -c "import json; d=json.load(open('$R/$4.metric')); print(d.get('cores_x_time') or 'none')" 2>/dev/null || echo none
  [[ -n "$d" && -f "$d/profile.txt" ]] && cp "$d/profile.txt" $R/$4.profile.txt
}
if [[ ! -f $R/STOPPED && -n "${FLOOR_JAR:-}" ]]; then
  FC=$X/build/structured-runs/floor.txt
  if [[ -s $FC ]]; then FLOOR=$(cat $FC); echo "floor from $FC (measured once on this VM)" >> $R/speed.txt
  else
  FLOOR=$(bench_ct $FLOOR_JAR q0 0 struct-floor)
  [[ $FLOOR == none ]] && FLOOR=$(bench_ct $FLOOR_JAR q0 0 struct-floor-retry)
  [[ $FLOOR == none ]] && { FLOOR=${FLOOR_DEFAULT:-14.0}; echo "floor bench failed twice; using FLOOR_DEFAULT" >> $R/speed.txt; }
  [[ $FLOOR != ${FLOOR_DEFAULT:-14.0} ]] && echo $FLOOR > $FC
  fi
  echo "floor $FLOOR" >> $R/speed.txt
  [[ -n "${REF_JAR:-}" ]] && echo "reference (unstructured agent's job) $(bench_ct $REF_JAR $q 0 struct-ref)" >> $R/speed.txt
  for k in $(seq 1 ${SPEED_ROUNDS:-2}); do
    sudo cp $H/work/final.jar $R/final-round$((k-1)).jar 2>/dev/null; sudo chown ec2-user: $R/final-round$((k-1)).jar
    CT=$(bench_ct $R/final-round$((k-1)).jar $q 60 struct-speed-$k); echo "round $((k-1)): $CT" >> $R/speed.txt
    python3 -c "import sys; ct='$CT'; f=float('$FLOOR'); sys.exit(0 if ct!='none' and float(ct) <= ${SPEED_FACTOR:-3} * f else 1)" && break
    { echo "Your job passes every correctness check. On Nexmark's metric, measured by the orchestrator on this machine,"
      echo "it costs Cores x Time = $CT. The generator floor (a job that only reads and projects the source) is $FLOOR."
      echo "The target is at most ${SPEED_FACTOR:-3} x floor = $(python3 -c "print(round(${SPEED_FACTOR:-3}*float('$FLOOR'),1))")."
      echo; echo "CPU profile of your job (last 60 s of the run, top stacks):"; echo; head -60 $R/struct-speed-$k.profile.txt 2>/dev/null
      echo; echo "Optimize the job (stage 5 brief, 'Then optimize'); keep the Stage-3 summary and the guards; every version"
      echo "you keep must pass the full gate. Leave the fastest passing version as ~/work/final.jar."; } > $R/speed-feedback-$k.md
    if python3 -c "import sys; sys.exit(0 if $(spent) + ${STAGE5_USD:-8} > $CAP else 1)"; then echo "spend cap reached before speed round $k" >> $R/speed.txt; break; fi
    run_stage 5 ${STAGE5_MIN:-45} ${STAGE5_USD:-8} $((k+2)) $R/speed-feedback-$k.md || { echo "speed round $k: stage-5 check failed; keeping the previous version" >> $R/speed.txt; sudo cp $R/final-round$((k-1)).jar $H/work/final.jar; continue; }
    sudo cp $H/work/final.jar $R/cand-round$k.jar; sudo chown ec2-user: $R/cand-round$k.jar
    if ! (cd $X/harness/runner && source vm/env.sh && export BS_TM_SLOTS=8 && flock /var/tmp/exp2-run.lock timeout 3600 ./run.py gate $q $R/cand-round$k.jar \
          --tests replay,rescale,rescale-8-3 --drain-end --label struct-round$k) > $R/gate-round$k.log 2>&1; then
      echo "speed round $k: the new version fails the gate; keeping the previous version" >> $R/speed.txt
      sudo cp $R/final-round$((k-1)).jar $H/work/final.jar; sudo chown exp1agent: $H/work/final.jar
    fi
  done
fi
[[ -f $R/speed.txt ]] && { sudo cp $H/work/final.jar $R/final-kept.jar; sudo chown ec2-user: $R/final-kept.jar; echo "kept: $(bench_ct $R/final-kept.jar $q 0 struct-kept)" >> $R/speed.txt; }
STATELESS=" q0 q1 q2 q10 q14 q21 q22 "
FULL_TESTS=replay,rescale,rescale-4-8,rescale-8-3; [[ $STATELESS != *" $q "* ]] && FULL_TESTS=$FULL_TESTS,pause,restore-pause
if [[ ! -f $R/STOPPED ]]; then
  sudo cp -r $H/work $R/work-final; sudo chown -R ec2-user: $R/work-final
  mkdir -p $R/verify-job/work; cp -r $R/work-final/src $R/verify-job/work/; cp $R/work-final/final.jar $R/verify-job/work/ 2>/dev/null
  BS_TM_SLOTS=8 $X/harness/runner/vm/verify.sh $q $R/verify-job --gate-only > /dev/null 2>&1
  if ! grep -q '^PLUMBING OK' $R/verify-job/verify/plumbing.txt 2>/dev/null; then
    { cat $R/verify-job/verify/plumbing.txt 2>/dev/null || echo "PLUMBING MODIFIED: no plumbing check result"
      echo "GATE FAIL: PLUMBING MODIFIED (the job's fixed scaffold classes or sources differ from the pinned ones; gate not run)"; } > $R/gate-full.log
    cp $R/gate-full.log $R/PLUMBING_MODIFIED
  else
    (cd $X/harness/runner && source vm/env.sh && export BS_TM_SLOTS=8 && \
     timeout 7200 ./run.py gate $q $R/work-final/final.jar --tests $FULL_TESTS --drain-end --label struct-$q) > $R/gate-full.log 2>&1
    [[ -z "${SKIP_FAULTS:-}" ]] && DEV=$FB bash $S/checks/violation_gate.sh $q $R/work-final/final.jar $R/frozen $R/violations > /dev/null 2>&1
  fi
  mkdir -p $R/violations
  grep -E '\] (day-)?(pause|restore-pause): ' $R/gate-full.log | sed -E 's/^\[run [0-9:]+\] //' >> $R/violations/violations.txt
  cp $R/violations/violations.txt $R/mutations.txt 2>/dev/null
fi
echo DONE > $R/DONE
