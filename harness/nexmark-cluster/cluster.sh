#!/usr/bin/env bash
set -euo pipefail
cmd=$1; G=$2
HERE=$(cd "$(dirname "$0")" && pwd); REPO=$(cd "$HERE/../.." && pwd); OPT=$(cd "$REPO/../opt" && pwd)
REM=/home/ec2-user/nx
OUT=$REPO/build/nexmark-cluster/$G
KEY=${BS_VM_KEY:-$HOME/.ssh/bench-aws}; KH=$OUT/known_hosts
ip_of() { sed -n "$(( $1 + 1 ))p" "$OUT/ips"; }
SSHO=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 -o ServerAliveInterval=30
      -o UserKnownHostsFile="$KH" -o IdentitiesOnly=yes -i "$KEY")
SSH() { local i=$1; shift; ssh "${SSHO[@]}" "ec2-user@$(ip_of "$i")" "$@"; }
on() { local i=$1; shift; SSH "$i" "$*"; }
on_all() { local pids=() i rc=0; for i in 0 1 2 3; do SSH "$i" "$(printf '%q ' "$@")" < /dev/null & pids+=($!); done
  for i in "${pids[@]}"; do wait "$i" || rc=1; done; return $rc; }
copy_all() { local i; for i in 0 1 2 3; do rsync -a -e "ssh ${SSHO[*]}" "$1" "ec2-user@$(ip_of $i):$2" & done; wait; }

case $cmd in
up)
  [[ $(wc -l < "$OUT/ips") -ge 4 ]] || { echo "need 4 private IPs in $OUT/ips"; exit 1; }
  on_all bash -c 'sudo dnf install -y -q java-17-amazon-corretto-devel rsync tmux python3 > /dev/null && mkdir -p '"$REM"' &&
    T=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60") &&
    I=$(curl -s -H "X-aws-ec2-metadata-token: $T" http://169.254.169.254/latest/meta-data/instance-id) &&
    Y=$(curl -s -H "X-aws-ec2-metadata-token: $T" http://169.254.169.254/latest/meta-data/instance-type) &&
    python3 -c "import json,subprocess,sys; print(json.dumps({\"instance_id\": sys.argv[1], \"instance_type\": sys.argv[2],
      \"uname\": subprocess.run([\"uname\",\"-a\"],capture_output=True,text=True).stdout.strip(),
      \"lscpu\": subprocess.run([\"lscpu\"],capture_output=True,text=True).stdout}))" "$I" "$Y" > ~/fingerprint.json'
  mkdir -p "$OUT"; S=$OUT/stage; rm -rf "$S"; mkdir -p "$S"
  cp "$OPT/flink-2.3.0-bin-scala_2.12.tgz" "$S/flink.tgz"
  NXT=$OPT/nexmark-v2ref/nexmark-flink/nexmark-flink.tgz
  if [[ -n ${DETERMINISTIC:-} ]]; then
    NXT=${NEXMARK_TGZ:-$REPO/build/v2/nexmark-flink-deterministic.tgz}
    [[ -f $NXT ]] || { echo "$NXT missing: run harness/nexmark-cluster/deterministic/build_nexmark_deterministic.sh"; exit 1; }
    echo "${NEXMARK_SEED:-1} ${NEXMARK_BASE_TIME_MS:-1793577600000}" > "$S/determinism"
  fi
  cp "$NXT" "$S/nexmark.tgz"
  cp "$REPO/build/v2/readall-sink.jar" "$S/"
  cp -r "$REPO/build/v2/jars" "$S/agent-jars"
  cp "$HERE/vm_setup.sh" "$HERE/vm_run.sh" "$HERE/tm_cpu.sh" "$S/"
  [[ -d $REPO/harness/tuned ]] && cp -r "$REPO/harness/tuned" "$S/tuned"
  [[ -f /tmp/flink-2.2.1-bin-scala_2.12.tgz ]] && cp /tmp/flink-2.2.1-bin-scala_2.12.tgz "$S/flink-221.tgz"
  [[ -f /tmp/nexmark-flink-221.tgz ]] && cp /tmp/nexmark-flink-221.tgz "$S/nexmark-221.tgz"
  [[ -d /tmp/sfjars ]] && cp -r /tmp/sfjars "$S/sf"
  copy_all "$S/" "$REM/"
  : > "$OUT/hosts"
  for i in 0 1 2 3; do echo "$(on $i hostname -I | awk '{print $1}')" >> "$OUT/hosts"; done
  copy_all "$OUT/hosts" "$REM/"
  on_all bash "$REM/vm_setup.sh" install
  on 0 bash "$REM/vm_setup.sh" keygen
  on 0 cat /home/ec2-user/.ssh/id_rsa.pub > "$OUT/master.pub"
  copy_all "$OUT/master.pub" "$REM/"
  on_all bash "$REM/vm_setup.sh" authorize
  on 0 bash "$REM/vm_setup.sh" start
  for i in 0 1 2 3; do SSH "$i" cat /home/ec2-user/fingerprint.json > "$OUT/fingerprint-$i.json"; done
  ;;
run)
  ARM=$3; Q=$4; W=${5:-}
  on 0 ${PROFILE_S:+PROFILE_S=$PROFILE_S} bash "$REM/vm_run.sh" "$ARM" "$Q" $W
  mkdir -p "$OUT/results"
  SSH 0 "cd $REM/results && d=\$(ls -td $ARM-$Q-* | head -1) && tar -czf - \$d" | tar -C "$OUT/results" -xzf -
  ;;
queue)
  while read -r ARM Q W <&3; do
    [[ -z "$ARM" || "$ARM" == \#* ]] && continue
    if [[ $ARM == tmconf ]]; then echo "$(date -u +%H:%M) tmconf $Q"; on 0 bash "$REM/vm_setup.sh" tmconf "$Q" < /dev/null 2>&1 | tail -1; continue; fi
    if [[ $ARM == swap ]]; then echo "$(date -u +%H:%M) swap $Q"; on 0 bash "$REM/vm_setup.sh" swap "$Q" < /dev/null 2>&1 | tail -1; continue; fi
    [[ -f "$OUT/stop-before-$Q" ]] && { echo "$(date -u +%H:%M) stopping before $Q (handed to another cluster)"; break; }
    if [[ $ARM == stock-heap ]] && grep -L '"exact"' "$OUT"/results/stock-heap-$Q-*/summary.json 2>/dev/null | grep -q .; then
      echo "$(date -u +%H:%M) skip $ARM $Q (an earlier $ARM run of $Q failed)"; continue
    fi
    echo "$(date -u +%H:%M) $ARM $Q $W"
    "$0" run "$G" "$ARM" "$Q" $W < /dev/null 2>&1 | tail -1
  done 3< "$3"
  ;;
fetch)
  mkdir -p "$OUT/results"
  SSH 0 "tar -C $REM -czf - results" | tar -C "$OUT" -xzf -
  ;;
down)
  on 0 bash -c "source $REM/env.sh && \$FLINK_HOME/bin/stop-cluster.sh; \$HADOOP_HOME/sbin/stop-dfs.sh" || true
  echo "Flink and HDFS stopped; the VMs of group $G can be terminated"
  ;;
esac
