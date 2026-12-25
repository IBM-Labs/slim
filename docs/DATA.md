# Data the pipeline needs

Every pipeline run reads two inputs that are too large for git: the **gate stream** (5 M Nexmark events on 24 Kafka
partitions, each partition in event-time order; the acceptance test replays it, and `lib/daystream.py` derives the
midnight-crossing copy from it) and the **fault base** (4 M events, the held-out base of the fault-injected streams).
`setup/generate-data.sh` generates both.


```bash
setup/generate-data.sh q20      # ~10 min for q20; all 22 queries ~1 h. Writes ~/slim-data-generated/ (OUT=...)
```

It generates both inputs with Nexmark's generator as patched for the runs (`nexmark-patch/nexmark-exp.patch`, whose
random draws come from fixed seeds) through `setup/gen/GenDump.java`, with fixed event times, so that two runs, on any
machine, write the same files (`CONTENT.sha256`). It then sets the machine up with them (`setup/gate-data.sh` with
`SLIM_DATA=generated`: the setup's checksum checks use the generated `MANIFEST.sha256` and `pins/` instead of the runs')
and records every query's exact answers (`refs.sha256`).

Compared with the paper's runs:

- **The gate stream is the runs' stream.** The runs' generator was the same code with the same seeds; only its first
  event time came from the wall clock (2026-11-17 17:00:33.131 UTC) and Flink assigned the 24 generator splits to
  partitions at run time. With that time and that assignment (`setup/assets/gate-partition-map.txt`, recorded from the
  runs' file), the generated stream equals the runs' partition by partition, records and order (checked: 24 of 24
  partitions identical). Only the interleaving of partitions in the file differs, which Kafka does not keep. The day
  stream follows, and the exact answers should match the runs' pinned ones; `generate-data.sh` prints how many do.
- **The fault base has the same structure, not the same records.** The runs built it with Nexmark's stock generator,
  which draws from an unseeded random source, so it cannot be regenerated. The generated one has the same event
  counts, proportions, ids and event times (from 2026-11-02 00:00 UTC, as the runs'), other random strings and values.
  The fault-injected streams built on it are therefore other draws of the same kinds of faults: the fault results
  reproduce within noise, not bit for bit.

Measurements on the reference cluster do not use these files: the cluster generates its events with Nexmark's own
source, as in the runs. CPU times reproduce within the few percent that separate any two clusters; compare gains within
one interleaved block, as the paper does.
