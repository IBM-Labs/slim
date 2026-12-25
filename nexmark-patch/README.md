# nexmark-patch/: the Nexmark builds

Patches on Nexmark (github.com/nexmark/nexmark) at commit 6b3646c (`BASE`), built with `mvn -pl nexmark-flink -am
-DskipTests package` (`setup/agent-machine.sh` applies and builds them):

- `nexmark-exp.patch`: the generator build the pipeline uses (event dump, a fixed-partition source; Flink 2.3.0, Java 11
  target). Its classes, without the benchmark runner, are `build/nexmark-gen.jar`.
- `nexmark-v2ref.patch`: the reference cluster's build: `JarQueryRunnerV2` (Nexmark's V2 procedure for a job JAR
  instead of SQL), `BenchNexmarkSource`, and a REST-client fix. Its distribution is what `cluster.sh` ships; its jar is
  `build/v2/nexmark-flink.jar` (the jobs compile against it).
