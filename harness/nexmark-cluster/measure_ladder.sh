#!/usr/bin/env bash
# usage: BS_VM_KEY=KEY measure_ladder.sh GROUP Q ...     (log: build/nexmark-cluster/GROUP/measure-ladder721.log)
set -uo pipefail
G=$1; shift; HERE=$(cd "$(dirname "$0")" && pwd); X=$(cd "$HERE/../.." && pwd); O=$X/build/nexmark-cluster/$G; L=$O/measure-ladder721.log
KO=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$O/known_hosts -i ${BS_VM_KEY:-$HOME/.ssh/bench-aws})
echo "$(date -u +%H:%M) up" >> $L
for i in 1 2 3 4 5; do bash $HERE/cluster.sh up $G >> $L 2>&1 && break; echo "$(date -u +%H:%M) up failed, retry" >> $L; sleep 30; done
M=$(sed -n 1p $O/ips); W=$(mktemp -d); cp $X/build/ladder/cluster/*.jar $W/
python3 $HERE/queues/make_ladder.py "$@" > $O/ladder.txt
for q in "$@"; do cp $W/agent-rung3-$q.jar $W/agent-w-$q.jar; done
rsync -a -e "ssh ${KO[*]}" $W/ ec2-user@$M:nx/agent-jars/ && echo "$(date -u +%H:%M) jars shipped" >> $L
bash $HERE/cluster.sh queue $G $O/ladder.txt >> $L 2>&1 < /dev/null
echo "$(date -u +%H:%M) MEASURE-LADDER721-DONE" >> $L
