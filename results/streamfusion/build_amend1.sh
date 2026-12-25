#!/usr/bin/env bash
set -euo pipefail
R=${RELEASE_SF:-release-sf}; T=$(mktemp -d); cd $T
tar xzf $R/nexmark-flink-221.tgz nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar; tar xzf $R/flink-2.2.1-bin-scala_2.12.tgz flink-2.2.1/lib
mkdir -p src/com/github/nexmark/flink/source cls; cp $R/sf-amend1/NexmarkTableSource.java src/com/github/nexmark/flink/source/
javac --release 11 -nowarn -cp "nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar:$R/sfjars/streamfusion-core.jar:$(ls flink-2.2.1/lib/*.jar | tr '\n' ':')" -d cls src/com/github/nexmark/flink/source/NexmarkTableSource.java
cp nexmark-flink/lib/nexmark-flink-0.3-SNAPSHOT.jar nexmark-flink-sf.jar; (cd cls && jar uf ../nexmark-flink-sf.jar com/github/nexmark/flink/source/*.class)
mkdir L && cd L && jar xf $R/sfjars/00-streamfusion-loader.jar && mkdir P && cd P && jar xf ../streamfusion-planner.jar && rm tech/streamfusion/planner/Utf8StringSource.class
jar cfm ../streamfusion-planner.jar META-INF/MANIFEST.MF $(ls | grep -v META-INF) $(ls -d META-INF/* | grep -v MANIFEST.MF); cd .. && rm -rf P
jar cfm ../00-streamfusion-loader-sf1.jar META-INF/MANIFEST.MF $(ls | grep -v META-INF) $(ls -d META-INF/* | grep -v MANIFEST.MF)
echo "built in $T"
