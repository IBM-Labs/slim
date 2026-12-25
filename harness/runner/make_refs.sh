#!/usr/bin/env bash
# Flink batch SQL (all others), both on nexmark-dev2. usage: make_refs.sh [QUERY...]
set -euo pipefail
cd "$(dirname "$0")"; mkdir -p ../../build/refs
[[ -f vm/env.sh ]] && source vm/env.sh
ref() {
  case $1 in
    q4|q9|q16|q17|q20|q23) java -Xmx16g -cp ../oracle/target/harness.jar exp2.harness.Oracle reference $1 $2 ../../build/refs/ref-$1-$2.json ;;
    q11|q18|q19) python3 py_reference.py $1 $2 ../../build/refs/ref-$1-$2.json ;;
    *) python3 sql_reference.py $1 $2 ../../build/refs/ref-$1-$2.json ;;
  esac 2>&1 | tail -1
}
for q in ${@:-q0 q1 q2 q3 q4 q5 q7 q8 q9 q10 q11 q12 q14 q15 q16 q17 q18 q19 q20 q21 q22 q23}; do
  if [[ -z ${DAY_ONLY:-} ]]; then
    case $q in
      q4|q9|q16|q17|q20|q23) for t in ${ORACLE_TOPICS:-nexmark-dev ${BS_GATE_INORDER:+nexmark-dev2}}; do ref $q $t${BS_GATE_SUFFIX:-}; done ;;
      *) ref $q nexmark-dev2${BS_GATE_SUFFIX:-} ;;
    esac
  fi
  if [[ -n ${BS_GATE_DAY:-} ]]; then
    if $BS_KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $BS_GATE_DAY > /dev/null 2>&1; then
      ref $q $BS_GATE_DAY
    else echo "$q: no topic $BS_GATE_DAY: no exact answer on it"; fi
  fi
done
