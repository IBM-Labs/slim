# SLIM: synthesizing bespoke streaming jobs under guarded invariants

The code and data of the paper *SLIM: Synthesizing Bespoke Streaming Jobs under Guarded Invariants* (Yotam Perlitz,
Corey Lammie, Andrea Giovannini; IBM; under submission to the VLDB research track; extended version: arXiv:2612.09179).

Stream processors plan a continuous query once, before any data arrive, so the plan keeps state for any possible input
behind generic operators. SLIM is a synthesis pipeline in which an LLM coding agent writes a job specialized to one
query and the invariants of its data (unique keys, bounded out-of-order arrival). The agent works in five stages, each
producing one object of an analysis of the state an exact job must keep; an orchestrator outside the agent's control
checks every one. The job checks each invariant on every record and sets aside and reports any record that breaks it,
so its answer is exact on the input it admits. Each job is an ordinary Flink DataStream program on unmodified Flink.

On the 15 stateful Nexmark queries the jobs use 25x less CPU than stock Apache Flink 2.3.0 (geometric mean), and 7.8x
less on the 7 stateless ones (Nexmark omits q6, and q13 cannot run distributed on Flink 2.3). On a real NYC taxi trace
they use 49-56x less on the two join queries and 1.2-1.4x less on the windowed top-N.

## Layout

| Path | What |
|---|---|
| `harness/structured/` | the pipeline: the orchestrator (`orchestrate.sh` for one run, `run_queue.sh` for a queue), the stage briefs (`briefs/`), the orchestrator's checks (`checks/`), its library (`lib/`: algebra, invariants, summaries, fault streams); `faults.sh` runs a job on the fault-injected streams |
| `harness/runner/` | the acceptance test and benchmark (`run.py`), exact answers (`make_refs.sh`), the code scan, and the agent's sandbox on a machine (`vm/`) |
| `harness/oracle/` | an independent batch computation of the exact answers (Java) |
| `harness/probe/` | the set-aside probes of a job (`probe_job.sh`) and the safety round (`safety_round.sh`): a job that fails a probe goes back to Stage 5 |
| `harness/invab/` | the set-aside build of a job (`dropmode/`) and the agent machine's data setup (`vm/invab_vm_setup.sh`) |
| `harness/sql/` | Nexmark's queries as Flink SQL |
| `harness/nexmark-cluster/`, `harness/readall-sink/` | the 4-machine reference cluster that measures a job against stock Flink, and its discarding sink |
| `scaffold/` | what the agent starts from: the task text, the data profile, the per-query baselines, the fixed source and sink (`Plumbing.java`), the state helper (`OwnedState.java`) and per-query SQL |
| `nexmark-patch/` | the patches to Nexmark (seeded generator; the cluster's job-JAR runner) |
| `setup/`, `scripts/`, `docs/` | provisioning, the entry points below, a fresh-machine walkthrough (`docs/VERIFY.md`) and the data (`docs/DATA.md`) |
| `jobs/` | the source of every job the paper reports (per query, SLIM's two attempts) |
| `results/runs/GROUP/` | every measured run behind the paper's numbers, one `summary.json` per run |
| `paper/` | the data behind every table and figure (`data/`), the scripts that draw the figures (`figures/src/`), and the LaTeX tables (`generated/`) |

## Use

**1. The paper's figures and main table, from the measured data (any machine with Python 3, about a minute):**

```bash
git clone https://github.com/IBM-Labs/slim slim && cd slim
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
scripts/figures.sh            # draws paper/figures/*.pdf, then checks the main table against the runs:
# 288 of 288 per-run values in main.json traced to a run summary in results/runs
# stateful: geometric mean gain 25.3x over 30 jobs (3.2-282x)
# stateless: geometric mean gain 7.8x over 14 jobs (4.9-12x)
```

**2. Synthesize a job for one query (an AWS machine, about 4 h including the set-aside probes, about $3 of machine
time plus $1-16 of model use):**

```bash
KEY_NAME=my-ec2-key setup/aws-launch.sh agent 1         # or any Amazon Linux 2023 machine with 16 vCPU, 64 GB, 200 GB disk
ssh -i my-ec2-key.pem ec2-user@$(cat build/machines/agent/ips)
sudo dnf install -y git && git clone https://github.com/IBM-Labs/slim slim && cd slim
setup/agent-machine.sh                                   # Flink, Kafka, Nexmark, Claude Code, the agent sandbox (~20 min)
ANTHROPIC_API_KEY=sk-... setup/model-env.sh              # or ANTHROPIC_BASE_URL + ANTHROPIC_AUTH_TOKEN for a gateway
setup/generate-data.sh q20                               # the acceptance test's streams, the fault base, the exact answers
scripts/run-query.sh q20 1                               # stages 1-5, acceptance test, speed check, set-aside probes
```

**3. Measure a job against stock Flink, as the paper does (4 more machines, 1-3 h per query):**

```bash
KEY_NAME=my-ec2-key setup/aws-launch.sh ref 4            # from your workstation; copy build/machines/ref/ and the .pem to the agent machine
export BS_VM_KEY=~/.ssh/my-ec2-key.pem                   # on the agent machine
scripts/measure.sh up ref
scripts/measure.sh calibrate ref                         # stock q0 and q20 within 5% of the paper's
scripts/measure.sh block ref q20                         # stock, attempt 1, attempt 2, interleaved; prints the gains
scripts/measure.sh down ref; setup/aws-launch.sh down ref
```

`docs/VERIFY.md` walks through all three on fresh machines, with the expected output of each step.

## Requirements

| What | As in the paper |
|---|---|
| Agent machine | AWS m7i.4xlarge (16 vCPU, 64 GB), 200-300 GB gp3, Amazon Linux 2023, user `ec2-user` |
| Reference cluster | 4 x m7i.4xlarge; Flink 2.3.0 standalone, 8 TaskManagers (2 per machine, 1 slot, 8 GB each), parallelism 8, ForSt backend, 30 s incremental checkpoints on HDFS |
| Software (installed by `setup/agent-machine.sh`, checked by SHA-512) | Java 17 (Corretto), Maven, Python 3; Apache Flink 2.3.0 and the Kafka SQL connector 5.0.0-2.2; Apache Kafka 4.4.0 (KRaft, one broker); async-profiler 4.6; Nexmark at 6b3646c with `nexmark-patch/`; Claude Code 2.1.286 |
| Model | Claude Opus 5.5 (and Claude Sonnet 5.5 for `jobs/nexmark-sonnet/`), through any Anthropic-compatible endpoint |
| Data | generated by `setup/generate-data.sh` (`docs/DATA.md`) |

The scripts expect the repository at `/home/ec2-user/agent-vm/workspace/bespoke-streaming` (`setup/agent-machine.sh`
links your clone there), with `opt/` and `data/` next to it. The data setup checks the model name its endpoint reports
against `$SLIM_REF_MODEL` (default `aws/claude-opus-5-5`); set it to your endpoint's name for Claude Opus 5.5.

## Results

`paper/data/` holds one file per figure or table, `results/runs/` the runs they come from, and `jobs/` the jobs
that were measured.

| In the paper | Data in `paper/` | Drawn or checked by |
|---|---|---|
| Table 4 (stateful queries), Table 5 (stock Flink's tunings, StreamFusion; stateless queries) | `data/main.json`, `data/streamfusion.json`, `data/stateless-reuse.json`; `generated/tab-main.tex`, `tab-tuned.tex`, `tab-tuned-stateless.tex` | `scripts/check_table.py` traces every per-run value of `main.json` to a run |
| Figures 1 and 4-14 | `data/fig-*.json`, `data/perturbed.json`, `data/trace.json` | `scripts/figures.sh [NAME]` (`figures/src/figs_paper.py`, `fig_aggregate.py`) |
| Table 6 (invariants), Table 7 (latency) | `generated/tab-invariants.tex`, `generated/tab-latency.tex` | - |
| Figures 2-3 (diagrams) | `figures/src/*.drawio` | draw.io |

The other experiments, each with its scripts and data:

| In the paper | Scripts | Data and jobs |
|---|---|---|
| Stock Flink's tunings (Table 5) | `harness/tuned/` (query variants) | `results/tuned-gate-p24/` (their acceptance tests), groups `m1`-`m3`, `ref2` |
| StreamFusion (Table 5) | `results/streamfusion/` | group `rc5`, `sf3` |
| Invariant ablation (Table 6) | `harness/invab/` (Stage 2 with a restricted grammar) | `results/invariant-ablation/`, group `rc3` |
| Commit latency, multi-hour runs (Table 7) | `harness/diffckpt/` (exactly-once Kafka sink) | `results/latency/`, groups `cl2`, `cl4` |
| Perturbed Nexmark (Figure 7) | `harness/perturb/` | `results/perturbed/`, groups `pc1`, `pc2`, `jobs/perturbed/` |
| Taxi trace (Figure 7) | `harness/trace/` | `results/trace/`, groups `tx1`-`tx3`, `jobs/taxi/` |
| Allowed lateness (Figure 13) | `harness/lateness/` | `results/lateness/`, `jobs/lateness/` |
| Ablation ladders (Figure 14) | `results/ladders/` (`build_rung.sh`), `harness/nexmark-cluster/measure_ladder.sh` | `results/ladders/`, group `ld1` |
| Second model, Claude Sonnet 5.5 | `harness/sonnet/` | `results/extra/sonnet-vs-opus.txt`, group `sm1`, `jobs/nexmark-sonnet/` |
| YSB | `harness/ysb/` | `results/ysb/`, `jobs/ysb/` |
| Peak memory, stateless profiles | `results/extra/mem_sampler.sh` | `results/extra/`, group `pm1` |
| Output checksums against stock Flink | `harness/checksums/` | `results/checksums/` |
| Set-aside probes and fault streams of the reported jobs | `harness/probe/`, `harness/structured/faults.sh`, `results/safety-round/fault_eval.sh` | `results/probes/` |

Each run in `results/runs/GROUP/results/` is named `ARM-QUERY-TIME`. The arms: `stock` (and `stock-V`, a tuning
of it), `agent-slim1` and `agent-slim2` (SLIM's two attempts), `agent-slim1s` and `agent-slim2s` (the same after a
safety round), `agent-filed` and `agent-kept`, `agent` (the one-prompt agent), `agent-a0` (the plain translation),
`agent-w` (a warm-up run), `agent-rungK` and `agent-slimNrK` (ablation rungs), `agent-pert1`, `agent-pert2` and
`agent-std` (perturbed Nexmark), `agent-snt1` and `agent-snt2` (the second model), `agent-inv-*` (the invariant
ablation).

The main table's groups: `rc2`, `rc4`, `rc5` (SLIM's jobs), `m1`-`m3` (stock Flink, the plain translation, the
one-prompt agent), `fv1` (the reported versions of q15-1, q16-2, q17-1).

The jobs in `jobs/`: `nexmark/` (both attempts for the 22 Nexmark queries), `nexmark-sonnet/` (the second model),
`taxi/`, `lateness/` (the taxi trace with allowed lateness), `perturbed/` (a perturbed Nexmark generator) and `ysb/`
(the Yahoo Streaming Benchmark). A `SOURCES.txt` in each says which job is the reported one.

## Agent transcripts

One example: the five sessions (one per stage) of the pipeline run that wrote `jobs/nexmark/q3-1/`, in
`jobs/nexmark/q3-1/transcripts/`. `README.md` there renders them for reading; `stageN.jsonl` is each session as Claude
Code wrote it, with the machine's environment details removed. The other sessions' transcripts are a by-product of
running the pipeline, not part of the method or of this artifact, and we are not allowed to distribute them widely. If
you need them for a specific purpose, write to us (y.perlitz@ibm.com). The pipeline reruns end to end on any query
(Use, step 2), and a rerun writes its own transcripts.

## AI-generated code

The jobs in `jobs/` were written by an LLM coding agent, the subject of the paper: Claude Code 2.1.286 with Claude
Opus 5.5 (`jobs/nexmark-sonnet/`: Claude Sonnet 5.5). Each agent-written file starts with a comment naming the tool
and model. The `Plumbing.java` and `OwnedState.java` in each job are copies of the fixed files in `scaffold/` and are
not agent-written. The ablation rungs in `results/ladders/` were built by Claude Code from those jobs and carry the
same comment. Parts of the pipeline and scripts were written with the assistance of Claude Code; the rest were
written by hand.

## License

Apache License 2.0 (`LICENSE`). The patches in `nexmark-patch/` modify Apache Nexmark, also under Apache 2.0.

## Citation

```bibtex
@misc{perlitz2026slim,
  author = {Yotam Perlitz and Corey Lammie and Andrea Giovannini},
  title  = {{SLIM}: Synthesizing Bespoke Streaming Jobs under Guarded Invariants},
  year   = {2026},
  note   = {Extended version. arXiv:2612.09179},
}
```
