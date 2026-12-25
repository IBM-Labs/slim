# Allowed lateness on the taxi trace

Queries t4-t6 (pickups per zone per day, hour, minute; `QUERY.md`, `QUERY-t5.md`, `QUERY-t6.md`) on the taxi trace
replayed in drop-off order, with the job's guards relaxed by an allowed lateness L. The paper's Figure 13.

- `pipeline-changes.patch`: adds t4-t6 to the runner and the trace pipeline (`git apply` on the repository).
- `vm_lateness_setup.sh`: on an agent machine after `setup/agent-machine.sh`: the taxi data in both orders, the Kafka
  topics, the exact answers and the stock baseline; ends with LATENESS-READY.
- `vm_lateness_run.sh` / `vm_lateness_run_attempt.sh`: the pipeline for one attempt, then its fault batch
  (`QS=t4:1 bash harness/lateness/vm_lateness_run.sh`).
- `apply_lateness.py`: applies L to the job's guards at the sites listed in a `sites-QUERY-A.json`
  (`results/lateness/sites/`).
- `vm_lateness_sweep.sh QUERY:A RUN_DIR SITES.json [PATCH]`: the checks, then stock and every L, interleaved
  (`LS="0 60 600 3600 86400 0p"`); writes `REPORT.md`. `lateness_metrics.py` and `lateness_report.py` compute it;
  `disorder_profile.py` models how many records each L sets aside.
- `test/local_e2e.sh`: a local end-to-end run on a small stream.

Results: `results/lateness/QUERY-A/REPORT.md`, jobs in `jobs/lateness/`.
