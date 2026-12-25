# scripts/: entry points

| Script | What |
|---|---|
| `figures.sh [NAME...]` | draws the paper's figures from `paper/data/` and runs `check_table.py` |
| `check_table.py` | traces every per-run value of the main table to a run summary in `results/runs/`, and prints the geometric-mean gains |
| `run-query.sh QUERY ATTEMPT` | one pipeline run on an agent machine, then the set-aside probes |
| `measure.sh up\|calibrate\|block\|down GROUP` | the reference cluster: install, calibrate, measure an interleaved block, stop |

Each prints its usage with `--help`.
