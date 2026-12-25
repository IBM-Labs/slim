#!/usr/bin/env bash
# Driver: exactly-once latency at commit and the shortest sustainable checkpoint interval (PLAN-commit-latency.md;
# README.md) for one query on one 4-VM reference cluster: stock Flink SQL and SLIM's attempts 1 and 2 with
# diff checkpointing (agent-v7adiff, agent-v7bdiff), interleaved, at the plan's fixed rate (0.5 x stock's MST).
#
# usage: bash harness/diffckpt/measure_commit.sh GROUP Q [MODE ...] [--key FILE] [--arms A,B,C] [--src-build DIR] [--fg]
#   MODE   setup   build (offline), cluster.sh up (skipped if this group's cluster is already set up and healthy),
#                  Kafka broker on VM 0, localhost:9092 forwarders on VMs 1-3, Kafka connector into Flink's lib/,
#                  harness files and the arms' jars onto the VMs
#          smoke   setup, then a 150-s run of stock and of agent-v7bdiff at a 5-s interval and their checks
#                  (PASS/FAIL in the log and in build/nexmark-cluster/GROUP/smoke-Q.txt): ~10 min
#          lat     setup, then 1. latency at commit at 30 s (one run per arm)
#          probe   setup, then 2. the interval bisection (probes of every arm, interleaved)
#          final   setup, then the latency at commit at each arm's shortest sustainable interval
#          report  the report: build/nexmark-cluster/GROUP/commit-report-Q.{txt,json}, results/diffckpt/Q-commit-report.txt
#          status  whether a driver of GROUP runs, and the end of its log
#          all     (default) setup lat probe final report
#   --key FILE      ssh key of the bench VMs (default ${BENCH_KEY:-$HOME/.ssh/bench-key}, else ~/.ssh/bench-aws)
#   --arms A,B,C    a subset of stock,agent-v7adiff,agent-v7bdiff (default all three)
#   --src-build DIR a build/ with build/v2 and build/jars (default: this checkout's)
#   --fg            stay in the foreground (default: detach, log to build/nexmark-cluster/GROUP/measure-commit.log)
# Resumable: run the same command again; finished lines of the queue are skipped (decided from the runs copied back,
# commit_lib.py next), a cluster that is set up is not set up again. One driver per GROUP at a time (a lock).
# build/nexmark-cluster/GROUP/ips: the 4 VMs' public IPs, master first; if missing, taken from `bench-vm list`.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); X=$(cd "$HERE/../.." && pwd); NC=$X/harness/nexmark-cluster; CM=$HERE/commit
OPT=$(cd "$X/../opt" && pwd)
POS=(); MODES=(); KEY=; ARMS=; SRCB=$X/build; FG=; ARGV=("$@")
while [[ $# -gt 0 ]]; do
  case $1 in
    --key) KEY=$2; shift 2;;
    --arms) ARMS=$2; shift 2;;
    --src-build) SRCB=$2; shift 2;;
    --fg) FG=1; shift;;
    --*) echo "unknown flag $1"; exit 2;;
    *) POS+=("$1"); shift;;
  esac
done
[[ ${#POS[@]} -ge 2 ]] || { sed -n '2,25p' "$0"; exit 2; }
G=${POS[0]}; Q=${POS[1]}; MODES=("${POS[@]:2}"); [[ ${#MODES[@]} -eq 0 ]] && MODES=(all)
case $Q in q9|q16|q20) ;; *) echo "Q must be q9, q16 or q20 (the plan's queries)"; exit 2;; esac
for m in "${MODES[@]}"; do case $m in setup|smoke|lat|probe|final|report|status|all) ;; *) echo "unknown mode $m"; exit 2;; esac; done
if [[ -z $KEY ]]; then KEY=${BENCH_KEY:-$HOME/.ssh/bench-key}; [[ -f $KEY ]] || KEY=$HOME/.ssh/bench-aws; fi
O=$X/build/nexmark-cluster/$G; L=$O/measure-commit.log; mkdir -p "$O"
has() { local m; for m in "${MODES[@]}"; do [[ $m == "$1" || ( $m == all && $1 != smoke && $1 != status ) ]] && return 0; done; return 1; }

if has status; then
  if pgrep -f "[m]easure_commit.sh $G .*--fg" | grep -vqx "$$"; then echo "a driver of $G is running"; else echo "no driver of $G is running"; fi
  tail -n 15 "$L" 2>/dev/null; exit 0
fi
if [[ -z $FG ]]; then
  setsid nohup bash "$0" "${ARGV[@]}" --fg >> "$L" 2>&1 < /dev/null &
  echo "measure_commit.sh $G $Q ${MODES[*]}: running in the background (pid $!), log $L"; exit 0
fi
exec 9> "$O/measure-commit.lock"
flock -n 9 || { echo "$(date -u +%H:%M) another driver of $G holds $O/measure-commit.lock; exiting" | tee -a "$L"; exit 1; }
log() { echo "$(date -u +%H:%M) $*" >> "$L"; }
export BS_VM_KEY=$KEY
KO=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$O/known_hosts -o ConnectTimeout=15 -i "$KEY")
log "measure_commit.sh $G $Q ${MODES[*]} (arms ${ARMS:-all}, key $KEY)"
F=$NC/.cluster-frozen-commit-$G.sh

setup() {
  mkdir -p "$X/build"
  for d in v2 jars; do [[ -e $X/build/$d ]] || ln -s "$SRCB/$d" "$X/build/$d"; done
  if [[ ! -s $O/ips ]]; then bench-vm list | awk -v g="$G" '$1==g && $3=="running" {print $4}' > "$O/ips"; fi
  [[ $(wc -l < "$O/ips") -ge 4 ]] || { log "need 4 IPs in $O/ips"; return 1; }
  log "build"
  bash "$CM/build.sh" >> "$L" 2>&1 || { log "build failed"; return 1; }
  python3 "$CM/test_commit_lib.py" --java "$X/build/latency/readall-sink.jar" "$X/build/diffckpt/commit/commit-consumer.jar" \
    "$OPT/flink-2.3.0/lib" > "$O/test_commit_lib.out" 2>&1 || { log "test_commit_lib.py failed ($O/test_commit_lib.out)"; return 1; }
  cp "$NC/cluster.sh" "$F"
  M=$(sed -n 1p "$O/ips")
  local healthy=
  if [[ -f $O/commit-setup-done && -s $O/hosts ]]; then
    MP=$(sed -n 1p "$O/hosts")
    ssh "${KO[@]}" ec2-user@$M "curl -s -m 5 http://$MP:8081/overview" 2>/dev/null | grep -q '"taskmanagers":8' && healthy=1
  fi
  if [[ -z $healthy ]]; then
    log "up"
    rm -f "$O/commit-setup-done"
    local ok=
    for i in 1 2 3 4 5; do
      NX_TGZ=$X/build/latency/nexmark-flink.tgz READALL_JAR=$X/build/latency/readall-sink.jar bash "$F" up "$G" >> "$L" 2>&1 && { ok=1; break; }
      log "up failed, retry"; sleep 30
    done
    [[ -n $ok ]] || { log "up failed 5 times"; return 1; }
  else
    log "cluster of $G is up (8 TaskManagers); not set up again"
  fi
  MP=$(sed -n 1p "$O/hosts")
  W=$(mktemp -d)
  for a in $(tr ',' ' ' <<< "${ARMS:-agent-v7adiff,agent-v7bdiff}"); do [[ $a == stock ]] && continue
    cp "$X/build/diffckpt/cluster/$a-$Q.jar" "$W/" || { log "no jar build/diffckpt/cluster/$a-$Q.jar"; return 1; }; done
  rsync -a -e "ssh ${KO[*]}" "$W/" "ec2-user@$M:nx/agent-jars/" || { log "jars not shipped"; return 1; }
  C=$(mktemp -d); mkdir -p "$C/sql"
  cp "$CM/commit_run.py" "$CM/commit_lib.py" "$CM/commit_vm.sh" "$X/build/diffckpt/commit/commit-consumer.jar" \
     "$OPT/flink-2.3.0/lib/flink-sql-connector-kafka-5.0.0-2.2.jar" "$C/"
  cp "$X"/harness/sql/q{9,16,20}-kafka.sql "$C/sql/"
  (cd "$W" && md5sum *.jar; cd "$C" && md5sum *.jar; md5sum "$X/build/latency/"*.jar) > "$O/commit-jars-$Q.md5"
  local i ip
  i=0
  for ip in $(cat "$O/ips"); do
    rsync -a -e "ssh ${KO[*]}" "$NC/vm_run.sh" "$NC/vm_setup.sh" "$NC/tm_cpu.sh" "$X/harness/latency/timed_run.py" \
      "$X/harness/latency/latency_lib.py" ec2-user@$ip:nx/ || { log "harness files not shipped to $ip"; return 1; }
    rsync -a -e "ssh ${KO[*]}" "$C/" ec2-user@$ip:nx/commit/ || return 1
    [[ $i == 0 ]] && { rsync -a -e "ssh ${KO[*]}" "$OPT/kafka_2.13-4.4.0.tgz" ec2-user@$ip:nx/commit/kafka.tgz || return 1; }
    i=$((i + 1))
  done
  log "jars and harness files shipped: $(ls $W | tr '\n' ' ')"
  rm -rf "$W" "$C"
  i=0
  for ip in $(cat "$O/ips"); do
    ssh "${KO[@]}" ec2-user@$ip "bash nx/commit/commit_vm.sh lib" >> "$L" 2>&1 || { log "lib on $ip failed"; return 1; }
    if [[ $i == 0 ]]; then
      ssh "${KO[@]}" ec2-user@$ip "bash nx/commit/commit_vm.sh kafka-install $MP && bash nx/commit/commit_vm.sh kafka-start" >> "$L" 2>&1 \
        || { log "Kafka on VM 0 failed"; return 1; }
    else
      ssh "${KO[@]}" ec2-user@$ip "bash nx/commit/commit_vm.sh forward $MP" >> "$L" 2>&1 || { log "forwarder on $ip failed"; return 1; }
    fi
    i=$((i + 1))
  done
  for ip in $(cat "$O/ips"); do
    ssh "${KO[@]}" ec2-user@$ip "bash nx/commit/commit_vm.sh forward-check" >> "$L" 2>&1 || { log "localhost:9092 closed on $ip"; return 1; }
  done
  ssh "${KO[@]}" ec2-user@$M "bash nx/vm_setup.sh tmconf ref" 2>&1 | tail -1 >> "$L"
  touch "$O/commit-setup-done"
  log "setup done"
}

run_queue() {
  local name=$1; shift
  local qf=$O/commit-queue-$Q-$name.txt
  python3 "$CM/commit_lib.py" queue "$Q" ${ARMS:+--arms $ARMS} $( [[ $name == smoke ]] && echo --smoke ) > "$qf.all"
  python3 - "$qf.all" "$@" > "$qf" <<'PY'
import sys
lines, kinds = open(sys.argv[1]).read().splitlines(), set(sys.argv[2:])
for l in lines:
    w = l.split()
    if not w or w[0] != 'commit' or w[1] in kinds:
        print(l)
PY
  rm -f "$qf.all"
  log "queue $qf ($(grep -c '^commit ' "$qf") lines)"
  bash "$F" queue "$G" "$qf" >> "$L" 2>&1 < /dev/null
}

report() {
  python3 "$CM/commit_lib.py" report "$O/results" --json "$O/commit-report-$Q.json" > "$O/commit-report-$Q.txt" 2>> "$L"
  cp "$O/commit-report-$Q.txt" "$X/results/diffckpt/$Q-commit-report.txt"
  log "report: $O/commit-report-$Q.txt (copied to results/diffckpt/$Q-commit-report.txt)"
}

if has setup || has smoke || has lat || has probe || has final; then
  setup || { log "MEASURE-COMMIT-FAILED (setup)"; exit 1; }
fi
if has smoke; then
  run_queue smoke smoke
  python3 "$CM/commit_lib.py" smoke-check "$O/results" "$Q" > "$O/smoke-$Q.txt" 2>&1; rc=$?
  cat "$O/smoke-$Q.txt" >> "$L"
  log "smoke $( [[ $rc == 0 ]] && echo PASS || echo FAIL ): $O/smoke-$Q.txt"
fi
K=()
for k in lat probe final; do has $k && K+=("$k"); done
[[ ${#K[@]} -gt 0 ]] && run_queue "$(IFS=-; echo "${K[*]}")" "${K[@]}"
has report && report
log "MEASURE-COMMIT-DONE ($G $Q ${MODES[*]})"
