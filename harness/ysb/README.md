# Yahoo Streaming Benchmark

YSB's query y1 (`QUERY.md`) as a third workload: a seeded generator (`ysbgen.py`, `prepare_data.sh`), the SQL (`sql/`), a
copy of the pipeline for the ad-event schema (`structured/`), its scaffold (`scaffold/`) and the machine scripts.

On two machines set up with `setup/agent-machine.sh` (one attempt each), with `pipeline-changes.patch` applied, in
order: `vm_ysb_setup.sh` (data, PostgreSQL table, exact answers, baselines; ends with YSB-READY),
`vm_ysb_run.sh y1:A` (the pipeline), `vm_ysb_measure.sh` (stock, job, job, stock), `vm_ysb_faults.sh`.

Results: `results/ysb/`, jobs in `jobs/ysb/`.
