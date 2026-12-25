#!/usr/bin/env bash
set -euo pipefail
NX=/home/ec2-user/nx; cd $NX
mapfile -t HOSTS < $NX/hosts
MASTER=${HOSTS[0]}
export JAVA_HOME=${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java))))}
export FLINK_HOME=$NX/flink HADOOP_HOME=$NX/hadoop
DATA=/home/ec2-user/nxdata
HADOOP_VER=3.5.0

case $1 in
install)
  mkdir -p $DATA/tmp $DATA/hdfs/name $DATA/hdfs/data
  [[ -d flink ]] || { tar xzf flink.tgz; mv flink-2.3.0 flink; }
  [[ -d nexmark ]] || { tar xzf nexmark.tgz; mv nexmark-flink nexmark; }
  [[ -d hadoop ]] || { curl -fsSL -o hadoop.tgz https://dlcdn.apache.org/hadoop/common/hadoop-$HADOOP_VER/hadoop-$HADOOP_VER.tar.gz \
                         && tar xzf hadoop.tgz && mv hadoop-$HADOOP_VER hadoop && rm hadoop.tgz; }
  cp nexmark/lib/*.jar flink/lib/
  cp readall-sink.jar flink/lib/
  echo "export JAVA_HOME=$JAVA_HOME FLINK_HOME=$FLINK_HOME HADOOP_HOME=$HADOOP_HOME" > $NX/env.sh
  echo "export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop" >> $NX/env.sh
  echo "export HADOOP_CLASSPATH=\$($HADOOP_HOME/bin/hadoop classpath)" >> $NX/env.sh
  grep -q "nx/env.sh" ~/.bashrc || echo "source $NX/env.sh" >> ~/.bashrc
  grep -q "nx/env.sh" ~/.bash_profile 2>/dev/null || echo "source $NX/env.sh" >> ~/.bash_profile
  python3 - "$MASTER" "$DATA" <<'PY'
import sys
master, data = sys.argv[1], sys.argv[2]
src = open('/home/ec2-user/nx/nexmark/conf/config_v2.yaml').read()
out = []
for line in src.split('\n'):
    k = line.split(':', 1)[0].strip()
    if k == 'jobmanager.rpc.address':
        line = f'jobmanager.rpc.address: {master}'
    elif k == 'execution.checkpointing.dir':
        line = f'execution.checkpointing.dir: hdfs://{master}:9000/checkpoints'
    elif k == 'io.tmp.dirs':
        line = f'io.tmp.dirs: {data}/tmp'
    out.append(line)
# Not in config_v2.yaml but required to run: bind addresses (default localhost) and Java 17 module
# opens (Flink 2.x's own default config.yaml sets these; config_v2.yaml was written for Java 11).
out += ['', '# --- added for this cluster (not performance settings) ---',
        'jobmanager.bind-host: 0.0.0.0', 'taskmanager.bind-host: 0.0.0.0', 'rest.bind-address: 0.0.0.0',
        f'rest.address: {master}',
        # V2 cancels the warm-up job and restores from its last checkpoint; without retention Flink
        # deletes that checkpoint on cancel and the restore fails (config_v2.yaml does not set it)
        'execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION']
open('/home/ec2-user/nx/flink/conf/config.yaml', 'w').write('\n'.join(out) + '\n')
PY
  grep -A1 "^env:" flink/conf/config.yaml >/dev/null || true
  python3 - <<'PY'
import re
p='/home/ec2-user/nx/flink/conf/config.yaml'; s=open(p).read()
opens=('--add-exports=java.rmi/sun.rmi.registry=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED '
 '--add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED '
 '--add-exports=jdk.compiler/com.sun.tools.javac.tree=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED '
 '--add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED '
 '--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED '
 '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED '
 '--add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED '
 '--add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED '
 '--add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED')
s = s + f'env.java.opts.all: {opens}\n'
open(p,'w').write(s)
PY
  if [[ -f $NX/determinism ]]; then
    read -r SEED BT < $NX/determinism
    sed -i "s|^env.java.opts.all: |env.java.opts.all: -Dnexmark.seed=$SEED -Dnexmark.base.time=$BT |" flink/conf/config.yaml
    grep -q -- "-Dnexmark.seed=$SEED -Dnexmark.base.time=$BT" flink/conf/config.yaml || { echo "determinism not set"; exit 1; }
  fi
  : > flink/conf/workers; for h in "${HOSTS[@]}"; do echo $h >> flink/conf/workers; echo $h >> flink/conf/workers; done
  echo $MASTER > flink/conf/masters
  sed "s/^nexmark.metric.reporter.host: .*/nexmark.metric.reporter.host: $MASTER/; s/^flink.rest.address: .*/flink.rest.address: $MASTER/" \
    nexmark/conf/nexmark_v2.yaml > nexmark/conf/nexmark.yaml
  printf '\nnexmark.metric.monitor.delay: 0 s\nnexmark.metric.monitor.interval: 1 s\n' >> nexmark/conf/nexmark.yaml
  sed -i 's/A\.dateTime AS auction_dateTime/A.`dateTime` AS auction_dateTime/' nexmark/queries/q23.sql
  sed -i 's/^nexmark.workload.suite.tp-200m.queries: .*/nexmark.workload.suite.tp-200m.queries: "q0,q1,q2,q3,q4,q5,q7,q8,q9,q10,q11,q12,q13,q14,q15,q16,q17,q18,q19,q20,q21,q22,q23"/' nexmark/conf/nexmark.yaml
  H=hadoop/etc/hadoop
  cat > $H/core-site.xml <<XML
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://$MASTER:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>$DATA/hadoop-tmp</value></property>
</configuration>
XML
  cat > $H/hdfs-site.xml <<XML
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>$DATA/hdfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>$DATA/hdfs/data</value></property>
  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
XML
  printf "%s\n" "${HOSTS[@]}" > $H/workers
  echo "export JAVA_HOME=$JAVA_HOME" >> $H/hadoop-env.sh
  rm -rf flink-cli && mkdir flink-cli && cp -r flink/bin flink/conf flink/opt flink/plugins flink-cli/ && mkdir flink-cli/lib flink-cli/log
  for f in flink/lib/*.jar; do case $(basename $f) in nexmark-flink*) ;; *) ln -s $PWD/$f flink-cli/lib/;; esac; done
  echo installed
  ;;
keygen)
  [[ -f ~/.ssh/id_rsa ]] || ssh-keygen -q -t rsa -N "" -f ~/.ssh/id_rsa
  ;;
authorize)
  grep -qF "$(cat $NX/master.pub)" ~/.ssh/authorized_keys || cat $NX/master.pub >> ~/.ssh/authorized_keys
  printf 'Host *\n  StrictHostKeyChecking accept-new\n' > ~/.ssh/config; chmod 600 ~/.ssh/config
  ;;
swap)
  source $NX/env.sh
  [[ -L flink ]] || { $FLINK_HOME/bin/stop-cluster.sh > /dev/null 2>&1 || true; }
  for h in "${HOSTS[@]}"; do ssh $h "cd $NX && bash vm_setup.sh swap-local $2"; done
  $NX/flink/bin/start-cluster.sh > $NX/flink-start.log 2>&1; sleep 15
  $NX/nexmark/bin/setup_cluster.sh > $NX/nexmark-setup.log 2>&1
  curl -s http://$MASTER:8081/overview; echo
  ;;
tmconf)
  source $NX/env.sh
  $FLINK_HOME/bin/stop-cluster.sh > /dev/null 2>&1 || true
  for h in "${HOSTS[@]}"; do ssh $h "for p in \$(jps -l | awk '\$2==\"org.apache.flink.runtime.taskexecutor.TaskManagerRunner\" {print \$1}'); do kill \$p; done; \
    sed -i '/^taskmanager.memory.managed.fraction:/d' $FLINK_HOME/conf/config.yaml; \
    if [[ $2 == heap ]]; then echo 'taskmanager.memory.managed.fraction: 0' >> $FLINK_HOME/conf/config.yaml; fi; \
    sed -i 's/^taskmanager.memory.process.size:.*/taskmanager.memory.process.size: 8G/' $FLINK_HOME/conf/config.yaml; \
    if [[ $2 == small ]]; then sed -i 's/^taskmanager.memory.process.size:.*/taskmanager.memory.process.size: 2G/' $FLINK_HOME/conf/config.yaml; fi; \
    if [[ $2 == mid ]]; then sed -i 's/^taskmanager.memory.process.size:.*/taskmanager.memory.process.size: 4G/' $FLINK_HOME/conf/config.yaml; fi; true"; done
  $NX/nexmark/bin/shutdown_cluster.sh > /dev/null 2>&1 || true
  for h in "${HOSTS[@]}"; do ssh $h 'for p in $(jps -l | awk '"'"'$2=="com.github.nexmark.flink.metric.cpu.CpuMetricSender" {print $1}'"'"'); do kill $p; done; true'; done
  sleep 3
  $FLINK_HOME/bin/start-cluster.sh > $NX/flink-start.log 2>&1
  for i in $(seq 120); do
    n=$(curl -s http://$MASTER:8081/overview | python3 -c "import json,sys;o=json.load(sys.stdin);print(o['taskmanagers'], o['slots-available'])" 2>/dev/null)
    [[ $n == "8 8" ]] && break; sleep 1
  done
  [[ $n == "8 8" ]] || { echo "tmconf $2: TaskManagers/slots after restart: ${n:-none} (want 8 8)"; exit 1; }
  $NX/nexmark/bin/setup_cluster.sh > $NX/nexmark-setup.log 2>&1
  echo "$2" > $NX/tmconf
  curl -s http://$MASTER:8081/overview; echo
  ;;
swap-local)
  source $NX/env.sh
  [[ -L flink ]] && { flink/bin/stop-cluster.sh > /dev/null 2>&1 || true; }
  pkill -f 'org.apache.flink.runtime.taskexecutor.TaskManagerRunner' 2>/dev/null || true; sleep 2
  if [[ ! -L flink ]]; then mv flink flink-2.3; mv nexmark nexmark-2.3; fi
  if [[ ! -d flink-2.2 ]]; then
    tar xzf flink-221.tgz && mv flink-2.2.1 flink-2.2; tar xzf nexmark-221.tgz && mv nexmark-flink nexmark-2.2
    cp nexmark-2.2/lib/*.jar flink-2.2/lib/; cp readall-sink.jar flink-2.2/lib/
    cp flink-2.3/conf/config.yaml flink-2.3/conf/workers flink-2.3/conf/masters flink-2.2/conf/
    cp nexmark-2.3/conf/nexmark.yaml nexmark-2.2/conf/; cp nexmark-2.3/queries/q23.sql nexmark-2.2/queries/
    python3 - <<'PYC'
p='/home/ec2-user/nx/flink-2.2/conf/config.yaml'; s=open(p).read()
s=s.replace('state.backend.type: forst', 'state.backend.type: rocksdb')
s+='\ntaskmanager.memory.task.off-heap.size: 1g\n'
open(p,'w').write(s)
PYC
    rm -rf flink-sf; cp -r flink-2.2 flink-sf; cp sf/00-streamfusion-loader.jar sf/streamfusion-core.jar flink-sf/lib/
    sed -i 's/^state.backend.type: rocksdb/state.backend.type: tech.streamfusion.state.RocksDBNativeStateBackendFactory/' flink-sf/conf/config.yaml
    sed -i 's/^env.java.opts.all: /env.java.opts.all: -Dstreamfusion.logFallbackReasons=true /' flink-sf/conf/config.yaml
  fi
  case $2 in 2.3) F=flink-2.3; N=nexmark-2.3;; 2.2) F=flink-2.2; N=nexmark-2.2;; sf) F=flink-sf; N=nexmark-sf;; esac
  ln -sfn $F flink; ln -sfn $N nexmark; echo "$2" > engine
  ;;
start)
  source $NX/env.sh
  for h in "${HOSTS[@]}"; do ssh -o StrictHostKeyChecking=accept-new $h true; done
  [[ -f $DATA/hdfs/name/current/VERSION ]] || $HADOOP_HOME/bin/hdfs namenode -format -nonInteractive -force > $NX/hdfs-format.log 2>&1
  $HADOOP_HOME/sbin/start-dfs.sh > $NX/hdfs-start.log 2>&1
  sleep 10; $HADOOP_HOME/bin/hdfs dfs -mkdir -p /checkpoints
  $HADOOP_HOME/bin/hdfs dfsadmin -report | grep -E "Live datanodes|Configured Capacity" | head -2
  $FLINK_HOME/bin/start-cluster.sh > $NX/flink-start.log 2>&1
  sleep 15
  $NX/nexmark/bin/setup_cluster.sh > $NX/nexmark-setup.log 2>&1
  curl -s http://$MASTER:8081/overview
  echo
  ;;
esac
