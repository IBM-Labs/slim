# Perturbed Nexmark

Nexmark's generator with perturbed data (`generator.patch`, applied to the Nexmark checkout), and the setup that makes an
agent machine synthesize jobs on it. The paper's Figure 7 (left) compares the jobs synthesized on the perturbed data
(`agent-pert1`, `agent-pert2`) with stock Flink and with the job synthesized on standard data (`agent-std`).

- `build_perturb.sh`: builds the perturbed Nexmark (`opt/nexmark-v2ref-perturb`) from `opt/nexmark-v2ref` and
  `generator.patch`; `run_validation.sh` checks it (`Validate.java`, `CheckPerturb.java`).
- `perturb_setup.sh`: on an agent machine after `setup/agent-machine.sh`, replaces the generator, the gate topics, the
  exact answers, the data profile and the agent's context (`CONTEXT.md`).
- `pipeline-changes.patch`: the pipeline changes for this experiment (`git apply` on the repository).
- `build_agent_jars_perturb.sh REPO OUTDIR`: builds the jobs for the cluster; `final_versions.py` lists each job's
  reported version.
- Measurement: `harness/nexmark-cluster/queues/make_perturbed.py` writes the queue; the cluster stages the perturbed
  distribution (`harness/nexmark-cluster/.cluster-frozen-pc1.sh`, `-pc2.sh`).

Results: `results/perturbed/`, groups `pc1`, `pc2` in `results/runs/`, jobs in `jobs/perturbed/`.
