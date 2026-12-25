#!/usr/bin/env bash
cd "${CK_REPO:-.}" || exit 1
G=ck3; O=build/nexmark-cluster/$G; L=$O/sfcheck.log; export BS_VM_KEY=${BENCH_KEY:-$HOME/.ssh/bench-key}
R=${RELEASE_SF:-release-sf}; V=${V:-$PWD}
KO="-i $BS_VM_KEY -o BatchMode=yes -o UserKnownHostsFile=$O/known_hosts"
while ! grep -q CK3-DONE $O/chain.log; do sleep 30; done
echo "$(date -u +%H:%M) staging" >> $L
T=$(mktemp -d); mkdir -p $T/sf; cp $R/sf-amend1/00-streamfusion-loader-sf1.jar $T/sf/00-streamfusion-loader.jar; cp $R/sfjars/streamfusion-core.jar $T/sf/
for ip in $(cat $O/ips); do
  rsync -a -e "ssh $KO" $R/flink-2.2.1-bin-scala_2.12.tgz ec2-user@$ip:nx/flink-221.tgz
  rsync -a -e "ssh $KO" $R/sf-amend2/nexmark-flink-221-det.tgz ec2-user@$ip:nx/nexmark-221.tgz
  rsync -a -e "ssh $KO" $T/sf/ ec2-user@$ip:nx/sf/
  rsync -a -e "ssh $KO" $V/harness/nexmark-cluster/vm_setup.sh $R/sf-amend2/nexmark-flink-sf-det.jar ec2-user@$ip:nx/
done >> $L 2>&1
printf 'swap 2.2\n' > $T/swap22.txt; bash harness/nexmark-cluster/cluster.sh queue $G $T/swap22.txt >> $L 2>&1
for ip in $(cat $O/ips); do ssh -n $KO ec2-user@$ip 'cd nx && J=nexmark-flink-0.3-SNAPSHOT.jar; cp nexmark-flink-sf-det.jar flink-sf/lib/$J; rm -rf nexmark-sf; cp -r nexmark-2.2 nexmark-sf; cp nexmark-flink-sf-det.jar nexmark-sf/lib/$J; grep -c "Dnexmark.seed" flink-2.2/conf/config.yaml flink-sf/conf/config.yaml | tr "\n" " "; md5sum flink-sf/lib/$J flink-2.2/lib/$J | cut -c1-10 | tr "\n" " "; echo'; done >> $L 2>&1
Q1="q0 q1 q2 q9 q10 q19 q20 q22"; Q2="q3 q4 q7 q8 q11 q12 q17 q18 q21"
for qs in "$Q1" "$Q2"; do
  { echo "swap 2.2"; echo "tmconf ref"; for q in $qs; do echo "check-stock $q"; done; echo "swap sf"; echo "tmconf ref"; for q in $qs; do echo "check-stock $q"; done; } > $T/q.txt
  bash harness/nexmark-cluster/cluster.sh queue $G $T/q.txt >> $O/sfcheck-queue.log 2>&1
  python3 $V/results/streamfusion/sfcheck_compare.py $O/results > $O/sfcheck-compare.txt 2>&1
  echo "$(date -u +%H:%M) group done: $qs" >> $L
done
echo "$(date -u +%H:%M) SFCHECK-DONE" >> $L
