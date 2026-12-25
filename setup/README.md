# setup/: machines, model and data

| Script | What |
|---|---|
| `aws-launch.sh GROUP COUNT` | starts m7i.4xlarge instances (Amazon Linux 2023) in your AWS account; `down GROUP` terminates them |
| `agent-machine.sh` | provisions an agent machine as the runs' VMs were (packages, layout, Flink, Kafka, Nexmark builds, harness builds, Claude Code, the agent sandbox) |
| `model-env.sh` | the agent's model: a local relay (`model_relay.py`, 127.0.0.1:18766) to any Anthropic-compatible endpoint, and `~/.exp2-agent-env` |
| `generate-data.sh [QUERY...]` | generates the gate stream, its day copy and the fault base deterministically (`gen/GenDump.java`), then runs `gate-data.sh` on them and records the exact answers (`docs/DATA.md`) |
| `gate-data.sh [QUERY...]` | the data into Kafka and `~/stage`, exact answers, stock Flink through the acceptance test, every input checked: `SLIM_DATA=generated` against the generated manifest, default against the runs' files' (`DATA_DIR`) |

`versions.sh` pins every download (SHA-512 of the files the runs used). `assets/`: the agent machines' Flink and Kafka
configuration, the gate stream's split-to-partition map, and two small jars from the runs (the speed check's pass-through job and the timed blocks' sink).
`data-MANIFEST.sha256`: the data files' checksums. The order and expected output: `docs/VERIFY.md`.
