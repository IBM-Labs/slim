# Versions, download URLs and SHA-512 checksums of everything the runs used (sourced by the setup scripts).
FLINK_VERSION=2.3.0
FLINK_TGZ=flink-2.3.0-bin-scala_2.12.tgz
FLINK_URL=https://archive.apache.org/dist/flink/flink-2.3.0/$FLINK_TGZ
FLINK_SHA512=e5863767caeaa7c72e45fc62d45f7df9f435a1c83aed813ea550db39e9221194d148ea4a6c3bfb5604335974729c579d48c6c4c3eb43502e37310a0bf982462a
KAFKA_DIR=kafka_2.13-4.4.0
KAFKA_TGZ=$KAFKA_DIR.tgz
KAFKA_URL=https://archive.apache.org/dist/kafka/4.4.0/$KAFKA_TGZ
KAFKA_SHA512=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
KAFKA_CONNECTOR_JAR=flink-sql-connector-kafka-5.0.0-2.2.jar
KAFKA_CONNECTOR_URL=https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/$KAFKA_CONNECTOR_JAR
KAFKA_CONNECTOR_SHA512=8340ab056b30d6d55b43fff9e13a61294e26d94d184b749db3dc648ec484e75c06076e35888eeb26473040a0c6f953e12727ac9f5935d2f2b831db20d803da54
ASPROF_DIR=async-profiler-4.6-linux-x64
ASPROF_TGZ=$ASPROF_DIR.tar.gz
ASPROF_URL=https://github.com/async-profiler/async-profiler/releases/download/v4.6/$ASPROF_TGZ
ASPROF_SHA512=138db347ff0ebb8b3982d84545856bb113f71f2df8314774ec60817c43e396c7d795dd3e057c1135aff0173bfc5febbe2c669389d005a5182197841c6851fcda
NEXMARK_GIT=https://github.com/nexmark/nexmark.git
NEXMARK_COMMIT=6b3646c
CLAUDE_CODE_VERSION=2.1.286          # every reported run's transcripts (claude_code_version)
CLAUDE_CODE_SHA256_PREFIX=fe503f65c6289d59   # sha256 of the binary the runs used (checked, not enforced)
AGENT_MODEL_DEFAULT=claude-opus-5-5  # the runs' model (through their gateway: aws/claude-opus-5-5); Sonnet 5.5 for the second model

# The fixed layout the pipeline's scripts use (they hard-code it): the repository as $SLIM_REPO, opt/ and data/ next to it,
# user ec2-user (Amazon Linux 2023's default user).
SLIM_WORKSPACE=/home/ec2-user/agent-vm/workspace
SLIM_REPO=$SLIM_WORKSPACE/bespoke-streaming
SLIM_OPT=$SLIM_WORKSPACE/opt

pfetch() {  # URL OUT: download in 8 parallel byte ranges (archive.apache.org serves each connection at ~0.5 MB/s)
  local n=8 len k a b pids=()
  len=$(curl -sSfLI "$1" | tr -d '\r' | awk 'tolower($1)=="content-length:" {v=$2} END {print v+0}')
  if (( len < 50000000 )); then curl -sSfL --retry 3 -o "$2" "$1"; return; fi
  for ((k = 0; k < n; k++)); do
    a=$(( k * len / n )); b=$(( (k + 1) * len / n - 1 ))
    curl -sSfL --retry 3 -r $a-$b -o "$2.$k" "$1" & pids+=($!)
  done
  for k in "${pids[@]}"; do wait $k || return 1; done
  for ((k = 0; k < n; k++)); do cat "$2.$k"; done > "$2" && rm -f "$2".[0-7]
}
fetch() {   # URL FILE SHA512: download (unless present) and verify; an archive.apache.org URL is tried on Apache's CDN
  # first (the CDN keeps only current releases, so it may 404), then on the archive in parallel ranges
  local cdn=${1/archive.apache.org\/dist/dlcdn.apache.org}
  [[ -f $2 ]] || { [[ $cdn != "$1" ]] && curl -sSfL --retry 2 -o "$2.part" "$cdn" 2>/dev/null; } \
    || pfetch "$1" "$2.part" && { [[ -f $2 ]] || mv "$2.part" "$2"; }
  echo "$3  $2" | sha512sum -c --quiet || { echo "checksum mismatch: $2"; rm -f "$2"; return 1; }
}
