# Verifying the artifacts on fresh machines

The steps a colleague follows, with what each should print. Times are for m7i.4xlarge in us-east-2.

## 0. On your workstation (~1 min)

```bash
git clone https://github.com/IBM-Labs/slim slim && cd slim
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
scripts/figures.sh
```

Expect `drawn (paper/figures/): aggregate teaser profile growth bounds safety lifetimes beyond runstrip gainmap ladder lateness`
(all 12 data figures) and:

```
288 of 288 per-run values in main.json traced to a run summary in results/runs
stateful: geometric mean gain 25.3x over 30 jobs (3.2-282x)
stateless: geometric mean gain 7.8x over 14 jobs (4.9-12x)
```

## 1. An agent machine (~20 min, then the run), with generated data

Verified on a fresh m7i.4xlarge (Amazon Linux 2023, 300 GB) on 2026-12-08: `agent-machine.sh` 6 min 49 s (Flink's
605 MB archive from archive.apache.org in 8 parallel ranges, ~5 min), `model-env.sh` 3 s, `generate-data.sh q20 q3`
11 min 12 s.

```bash
aws configure                                     # your account; any region with m7i
KEY_NAME=my-ec2-key setup/aws-launch.sh agent 1   # prints the public IP; build/machines/agent/ips
ssh ec2-user@IP
git clone https://github.com/IBM-Labs/slim slim && cd slim
setup/agent-machine.sh                            # ~7 min; ends with AGENT-MACHINE-READY
```

Check: the clone has moved to `/home/ec2-user/agent-vm/workspace/bespoke-streaming` (the layout the pipeline expects; `~/slim` links to it, so `cd ~/slim` still works); `cat /opt/exp2/gate/fixed-classes.sha256`
lists `exp2/candidate/Plumbing.class` and `exp2/candidate/OwnedState.class` with their inner classes; Claude Code reports
2.1.286 (its sha256 prefix is printed next to the runs' `fe503f65c6289d59`).

```bash
ANTHROPIC_API_KEY=sk-ant-... setup/model-env.sh   # [ok] claude-opus-5-5 answers through the relay (127.0.0.1:18766)
# a bearer-token gateway instead: ANTHROPIC_BASE_URL=https://GATEWAY ANTHROPIC_AUTH_TOKEN=... AGENT_MODEL=ITS-NAME setup/model-env.sh
# port 18766 taken (e.g. by another relay): SLIM_RELAY_PORT=18767 setup/model-env.sh
setup/generate-data.sh q20                        # ~10 min; ends with GATE-DATA-READY and the exact-answer count
cat ~/slim-data-generated/CONTENT.sha256          # the generated files' sha256 (the same on every machine)
cat results/invab/setup-check.txt
```

`generate-data.sh` should end with `exact answers: 2 written (OUT/refs.sha256), 2 byte-identical to the runs'` (q20 on
the gate and the day stream: the generated gate stream is the runs' partition by partition). `setup-check.txt` should
show `[ok]` for: the data files against the generated `MANIFEST.sha256`, the fault base (its generated size), the day
stream's sha256 (generated `pins/`), Kafka's 24 partitions on both topics, q20's exact answer (sha256 = the reported runs') on both streams, stock
Flink through the gate (`GATE PASS (replay: PASS,day-replay: PASS)`), BASELINE.md, the floor jar, the pinned classes,
the model. A model whose endpoint names it differently: `AGENT_MODEL=NAME setup/model-env.sh`. Observed (q20 q3): 22 `[ok]` lines, then `SETUP-DONE`,
`GATE-DATA-READY` and `exact answers: 4 written (OUT/refs.sha256), 4 byte-identical to the runs'`.


Then one run:

```bash
scripts/run-query.sh q20 1      # 1-3 h; prints the run directory, the acceptance test, the probes (3 repetitions)
```

Observed on the fresh machine (q3, attempt 1, 2026-12-08): the pipeline in 37 min, every stage passing its check at the
first attempt, `GATE PASS`, the single-machine speed check `floor 15.1 / round 0: 15.6 / kept: 17.6` CPU s, $2.33 of
model use; then the probes, ~2 h 40 min for 3 repetitions (`fixstreams.py` builds each probe stream from the 5 M-event
gate stream): repetitions 1 and 2 `PROBES-PASSED`, repetition 3 `far-use person: ... verdict: WRONG` and exit 2, the
intermittent set-aside defect the paper's safety rounds exist for (its `feedback.md` is what a safety round hands the agent).

The run directory `build/structured-runs/q20-*/` holds every stage's transcript and check, `gate-full.log` (`GATE PASS`),
`speed.txt`, `work-final/src` (the job). A probe failure (`exit 2`) is a finding, not a setup error: in the paper about
a quarter of the jobs went back to Stage 5 this way (`harness/probe/safety_round.sh` runs those rounds;
it drives the agent machine over ssh from a second machine, or from the same one with its own key in
`~/.ssh/authorized_keys`).

## 2. The reference cluster (~1 h for one query)

From the agent machine (it has the Flink archive and the Nexmark build that `cluster.sh` ships):

```bash
# on your workstation: KEY_NAME=my-ec2-key setup/aws-launch.sh ref 4; then copy build/machines/ref/ and the key's .pem
cp -r ~/ref build/machines/ref; chmod 600 ~/my-ec2-key.pem
export BS_VM_KEY=~/my-ec2-key.pem
scripts/measure.sh up ref          # ~10 min: Java, Flink 2.3.0, HDFS, Nexmark on 4 VMs; fingerprints in build/nexmark-cluster/ref/
scripts/measure.sh calibrate ref   # stock q0 and q20; compare with the paper's 79.4 and 2,053.85 CPU s (5% limit)
scripts/measure.sh block ref q20   # ~40 min: prints stock and both attempts' median CPU and gains (paper: 32.7x and 28.1x for q20)
scripts/measure.sh down ref
setup/aws-launch.sh down ref; setup/aws-launch.sh down agent     # from the workstation
```

Absolute CPU seconds differ between clusters by a few percent; compare gains within one block, as the paper does.
