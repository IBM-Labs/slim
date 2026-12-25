#!/usr/bin/env bash
# usage: build.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); X=$(cd "$HERE/../../.." && pwd)
M2=${M2:-$HOME/.m2/repository}
bash "$X/harness/latency/build.sh"
O=$X/build/diffckpt/commit; mkdir -p "$O"
(cd "$HERE/consumer" && mvn -q -B -o -Dmaven.repo.local="$M2" -Dreadall.jar="$X/build/latency/readall-sink.jar" package)
cp "$HERE/consumer/target/commit-consumer.jar" "$O/commit-consumer.jar"
ls -l "$O"
