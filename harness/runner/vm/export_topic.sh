#!/usr/bin/env bash
# replay into a fresh topic (STREAMS/TOPIC.jsonl). usage: export_topic.sh TOPIC [OUT]
set -euo pipefail
T=$1; X=/home/ec2-user/agent-vm/workspace; O=${2:-$X/data/streams/$T.jsonl}; mkdir -p "$(dirname "$O")"
source $X/bespoke-streaming/harness/runner/vm/env.sh
$BS_KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $T --from-beginning \
  --formatter-property print.partition=true --timeout-ms 30000 2>/dev/null | grep -E "^Partition:[0-9]+	" | sed -E 's/^Partition:([0-9]+)\t/\1\t/' > "$O"
echo "$T: $(wc -l < "$O") records -> $O"
