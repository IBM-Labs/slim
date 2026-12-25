#!/usr/bin/env bash
set -euo pipefail
NX=${NX:-/home/ec2-user/nx}; KDATA=${KDATA:-/home/ec2-user/nxdata/kafka}; K=$NX/kafka
port_open() { timeout 2 bash -c "</dev/tcp/$1/$2" 2>/dev/null; }
case $1 in
lib)
  J=$(ls $NX/commit/flink-sql-connector-kafka-*.jar | head -1)
  cp "$J" $NX/flink/lib/
  [[ -d $NX/flink-cli/lib ]] && ln -sf $NX/flink/lib/$(basename "$J") $NX/flink-cli/lib/
  echo "lib: $(basename "$J")"
  ;;
kafka-install)
  HOST=$2
  if [[ ! -d $K ]]; then
    T=$(mktemp -d); tar xzf $NX/commit/kafka.tgz -C "$T"; mv "$T"/kafka_* "$K"; rmdir "$T"
  fi
  mkdir -p "$KDATA"
  cat > $K/config/commit.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://localhost:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://$HOST:9092,CONTROLLER://localhost:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.network.threads=8
num.io.threads=8
log.dirs=$KDATA
num.partitions=8
offsets.topic.replication.factor=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.max.timeout.ms=900000
log.retention.hours=-1
log.retention.bytes=-1
log.segment.bytes=1073741824
delete.topic.enable=true
auto.create.topics.enable=false
EOF
  if [[ ! -f $KDATA/meta.properties ]]; then
    $K/bin/kafka-storage.sh format --standalone -t "$($K/bin/kafka-storage.sh random-uuid)" -c $K/config/commit.properties > $K/format.log 2>&1
  fi
  echo "kafka installed: $K, data $KDATA, advertised $HOST:9092"
  ;;
kafka-start)
  if [[ -f $K/kafka.pid ]] && kill -0 "$(cat $K/kafka.pid)" 2>/dev/null; then echo "kafka running (pid $(cat $K/kafka.pid))"; exit 0; fi
  (cd $K || exit 1; KAFKA_HEAP_OPTS="-Xmx4g -Xms4g" LOG_DIR=$K/logs setsid nohup bin/kafka-server-start.sh config/commit.properties \
     > $K/server.out 2>&1 < /dev/null &)
  for i in $(seq 90); do port_open 127.0.0.1 9092 && break; sleep 1; done
  pgrep -f 'kafka[.]Kafka .*config/commit[.]properties' | head -1 > $K/kafka.pid
  $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null && echo "kafka started (pid $(cat $K/kafka.pid))"
  ;;
kafka-stop)
  [[ -f $K/kafka.pid ]] && kill "$(cat $K/kafka.pid)" 2>/dev/null || true
  for i in $(seq 60); do port_open 127.0.0.1 9092 || break; sleep 1; done
  rm -f $K/kafka.pid; echo "kafka stopped"
  ;;
kafka-check)
  $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null && echo "kafka ok (pid $(cat $K/kafka.pid 2>/dev/null))"
  ;;
forward)
  HOST=$2
  if port_open 127.0.0.1 9092; then echo "forward: localhost:9092 already open"; exit 0; fi
  command -v socat > /dev/null || sudo dnf install -y -q socat > /dev/null
  setsid nohup socat TCP-LISTEN:9092,bind=127.0.0.1,reuseaddr,fork TCP:$HOST:9092 > $NX/socat.log 2>&1 < /dev/null &
  for i in $(seq 20); do port_open 127.0.0.1 9092 && break; sleep 0.5; done
  port_open 127.0.0.1 9092 && echo "forward: localhost:9092 -> $HOST:9092"
  ;;
forward-check)
  port_open 127.0.0.1 9092 && echo "localhost:9092 open on $(hostname -I | awk '{print $1}')"
  ;;
*) echo "commit_vm.sh: $1?"; exit 1;;
esac
