#!/usr/bin/env bash
# Turns a fresh Amazon Linux 2023 machine into a SLIM agent machine, as the runs' VMs were set up: the pipeline's layout,
# Flink 2.3.0, Kafka 4.4.0 (single KRaft broker), async-profiler, the patched Nexmark builds, the harness builds, Claude
# Code, and the agent sandbox (user exp1agent, root-owned gate/benchmark wrappers, pinned fixed classes).
# Run it as ec2-user from a clone of this repository (anywhere: it is moved to ~/agent-vm/workspace/bespoke-streaming,
# the layout the pipeline expects, and the old path links to it). Takes ~10 min.
# Afterwards: setup/model-env.sh (the agent's model), then setup/generate-data.sh QUERY... (docs/DATA.md).
# usage: setup/agent-machine.sh     (env: SKIP_PACKAGES=1 skips dnf/pip; CLAUDE_BIN=PATH uses an existing Claude Code)
# Recommended machine: m7i.4xlarge (16 vCPU, 64 GB), >= 200 GB gp3 disk.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); REPO=$(cd "$HERE/.." && pwd); source "$HERE/versions.sh"
W=$SLIM_WORKSPACE; X=$SLIM_REPO; O=$SLIM_OPT
log() { echo "== $(date -u +%H:%M:%S) $*"; }
[[ $(id -un) == ec2-user ]] || { echo "run as ec2-user (the pipeline's scripts hard-code /home/ec2-user)"; exit 1; }

log "1. packages"
if [[ -z ${SKIP_PACKAGES:-} ]]; then
  sudo dnf install -y -q git java-17-amazon-corretto-devel maven tmux rsync zstd unzip zip python3-pip jq > /dev/null
  # no pip packages: the pipeline needs Python's stdlib only (figures are drawn on the workstation, docs/VERIFY.md §0;
  # a --user matplotlib also upgrades python-dateutil past what Amazon Linux's awscli accepts)
fi

log "2. layout: $X (this clone), $O, $W/data"
mkdir -p $W $O $W/data/{kafka,checkpoints,savepoints,flink-tmp,bs-scratch,streams} ~/stage/restjars
if [[ $REPO != "$X" ]]; then
  # the clone moves to the layout's path and the old path links to it, not the other way round: the pipeline reaches
  # Flink and Kafka as $X/../opt, which the kernel resolves after the link (a link at $X would point ../ at the clone's
  # parent, where there is no opt/; the samples' generator then fails and Stage 1 finds no data)
  [[ -e $X && ! -L $X ]] && { echo "$X exists and is not this clone"; exit 1; }
  rm -f "$X"; mv "$REPO" "$X"; ln -sfn "$X" "$REPO"; echo "the clone is now $X ($REPO links to it)"
  REPO=$X; HERE=$X/setup
fi
mkdir -p $X/build/v2/jars $X/build/refs $X/build/structured-runs
cp "$HERE/assets/sweep-agent-q0.jar" ~/stage/restjars/   # the pass-through job the speed check measures the floor with

log "3. downloads (checked against the runs' SHA-512)"
cd $O
fetch $FLINK_URL $FLINK_TGZ $FLINK_SHA512
[[ -d flink-$FLINK_VERSION ]] || tar xzf $FLINK_TGZ
fetch $KAFKA_CONNECTOR_URL flink-$FLINK_VERSION/lib/$KAFKA_CONNECTOR_JAR $KAFKA_CONNECTOR_SHA512
cp "$HERE/assets/flink-config-agent.yaml" flink-$FLINK_VERSION/conf/config.yaml   # the agent machines' config (4 slots, 32 GB TM)
fetch $KAFKA_URL $KAFKA_TGZ $KAFKA_SHA512
[[ -d $KAFKA_DIR ]] || tar xzf $KAFKA_TGZ
fetch $ASPROF_URL $ASPROF_TGZ $ASPROF_SHA512
[[ -d $ASPROF_DIR ]] || tar xzf $ASPROF_TGZ

log "4. Nexmark at $NEXMARK_COMMIT: the generator build (nexmark-exp.patch) and the reference build (nexmark-v2ref.patch)"
build_nexmark() {  # DIR PATCH
  [[ -d $1 ]] || { git clone -q $NEXMARK_GIT $1 && git -C $1 checkout -q $NEXMARK_COMMIT && git -C $1 apply $2; }
  (cd $1 && mvn -q -B -pl nexmark-flink -am -DskipTests package)
}
build_nexmark $O/nexmark $REPO/nexmark-patch/nexmark-exp.patch
build_nexmark $O/nexmark-v2ref $REPO/nexmark-patch/nexmark-v2ref.patch
# build/nexmark-gen.jar: the generator classes the agent's jobs compile and run against (no benchmark runner, metrics)
T=$(mktemp -d); (cd $T && unzip -q $O/nexmark/nexmark-flink/target/original-nexmark-flink-0.3-SNAPSHOT.jar 'com/*' 'META-INF/services/*' \
  && find com -name 'Benchmark*.class' -o -name 'QueryRunner*.class' | xargs -r rm \
  && find com -type d \( -name metric -o -name workload \) -prune -exec rm -rf {} + \
  && rm -f $X/build/nexmark-gen.jar && zip -qr $X/build/nexmark-gen.jar com META-INF); rm -rf $T
cp $O/nexmark-v2ref/nexmark-flink/target/nexmark-flink-0.3-SNAPSHOT.jar $X/build/v2/nexmark-flink.jar
# the reference cluster's distribution (cluster.sh stages $O/nexmark-v2ref/nexmark-flink/nexmark-flink.tgz)
tar czf $O/nexmark-v2ref/nexmark-flink/nexmark-flink.tgz -C $O/nexmark-v2ref/nexmark-flink/target/nexmark-flink-bin nexmark-flink

log "5. harness builds: oracle, readall sink, stream tools; the scaffold once online (fills ~/.m2 for the offline builds)"
(cd $X/harness/oracle && mvn -q -B -DskipTests package)
# the timed blocks' sink is the runs' jar (it predates the checksum sink in harness/readall-sink, which check-stock runs use)
cp "$HERE/assets/readall-sink.jar" $X/build/v2/readall-sink.jar
(cd $X/harness/structured/lib && javac -cp "$X/build/v2/nexmark-flink.jar:$O/flink-$FLINK_VERSION/lib/*" Dump.java \
  && javac -cp ../../oracle/target/harness.jar Produce.java)
T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate
sed "s|\${project.basedir}/../../build/nexmark-gen.jar|$X/build/nexmark-gen.jar|" $X/scaffold/common/pom.xml > $T/pom.xml
cp $X/scaffold/agent-env/Plumbing.java $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/
(cd $T && mvn -q -B package -DskipTests && { mvn -q -B dependency:go-offline > /dev/null 2>&1 || true; }); rm -rf $T

log "6. Kafka: one KRaft broker on localhost:9092 (the runs' settings)"
K=$O/$KAFKA_DIR; P=$W/data/kafka-server.properties
sed "s|__LOGDIR__|$W/data/kafka|" "$HERE/assets/kafka-server.properties" > $P
if ! $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
  [[ -f $W/data/kafka/meta.properties ]] || $K/bin/kafka-storage.sh format --standalone -t "$($K/bin/kafka-storage.sh random-uuid)" -c $P > /dev/null
  TS=(); [[ $(nproc) -ge 16 ]] && TS=(taskset -c 4-7,12-15)   # the runs pinned the broker to these cores
  KAFKA_HEAP_OPTS="-Xms4g -Xmx4g" "${TS[@]}" $K/bin/kafka-server-start.sh -daemon $P; sleep 15
fi
$K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null && echo "Kafka up"

log "7. Claude Code $CLAUDE_CODE_VERSION"
if [[ -z ${CLAUDE_BIN:-} ]]; then
  command -v claude > /dev/null && [[ $(claude --version 2>/dev/null) == $CLAUDE_CODE_VERSION* ]] \
    || curl -fsSL https://claude.ai/install.sh | bash -s $CLAUDE_CODE_VERSION > /dev/null
  CLAUDE_BIN=$(command -v claude || echo ~/.local/bin/claude)
fi
echo "Claude Code: $($CLAUDE_BIN --version 2>/dev/null) (sha256 $(sha256sum "$(readlink -f $CLAUDE_BIN)" | cut -c1-16), the runs': $CLAUDE_CODE_SHA256_PREFIX)"

log "8. the agent sandbox (harness/runner/vm/sandbox_setup.sh, as run)"
sudo sysctl -q -w kernel.perf_event_paranoid=1 kernel.kptr_restrict=0   # async-profiler
CLAUDE_BIN=$CLAUDE_BIN ANTHROPIC_BASE_URL= ANTHROPIC_AUTH_TOKEN= bash $X/harness/runner/vm/sandbox_setup.sh
# the agent builds its job offline: its own copy of the Maven repository (as the runs' base image)
sudo mkdir -p /home/exp1agent/.m2 && sudo rm -rf /home/exp1agent/.m2/repository \
  && sudo cp -r ~/.m2/repository /home/exp1agent/.m2/ && sudo chown -R exp1agent: /home/exp1agent/.m2
chmod 700 /home/ec2-user   # the exact answers and the harness stay unreadable for the agent
log "AGENT-MACHINE-READY (next: setup/model-env.sh, then setup/generate-data.sh QUERY...)"
