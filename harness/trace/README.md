# harness/trace/: the taxi-trace experiment

The pipeline on a real trace: New York City's yellow-taxi trips of January-September 2015, replayed in event-time order
as a pickup and a dropoff event per trip (221,947,324 events), three queries `t1`-`t3` (`sql/`). Results:
`results/trace/`. The pipeline's copy for this schema is `structured/` and `scaffold/`.

On an agent machine (after `setup/agent-machine.sh` and `setup/model-env.sh`), one VM per query:

```bash
T=harness/trace
bash $T/vm_trace_setup.sh                 # TLC parquet files, event files and exact answers (~1-3 h)
QS="t1:1 t1:2" bash $T/vm_trace_run.sh    # pipeline, fault batch, measurement (stock, job, job, stock on this VM)
bash $T/vm_trace_probes.sh                # set-aside probes and safety rounds of the finished attempts
```

Progress: `results/trace/progress.txt` and `probes.txt` on the machine. These steps ran on the runs' VM base; on a
machine set up by `setup/agent-machine.sh` they are not yet tested.
