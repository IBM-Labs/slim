#!/usr/bin/env python3
"""usage: query_files.py QUERY [QUERY ...]"""
import json, re, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import run

def plan(q):
    body = (run.SQL / f"{q}.sql").read_text().replace("${SIDE_INPUT}", str(run.SIDE_INPUT))
    ins = body[body.index("INSERT INTO"):].rstrip().rstrip(";")
    pre = body[:body.index("INSERT INTO")]
    sql = (run.source_ddl(("nexmark", 1000)) + (run.SQL / "views.sql").read_text() + pre + "\nEXPLAIN " + ins + ";\n")
    rd = run.RUNS / f"{time.strftime('%m%d-%H%M%S')}-plan-{q}"
    rd.mkdir(parents=True)
    c = run.Cluster(rd, "rocksdb")
    try:
        c.start()
        f = c.dir / "plan.sql"
        f.write_text("SET 'table.exec.mini-batch.enabled' = 'true';\nSET 'table.exec.mini-batch.allow-latency' = '2s';\n"
                     "SET 'table.exec.mini-batch.size' = '50000';\nSET 'table.optimizer.distinct-agg.split.enabled' = 'true';\n"
                     "SET 'sql-client.display.max-column-width' = '100000';\n" + sql)
        p = subprocess.run([str(run.FLINK / "bin/sql-client.sh"), "--jar", str(run.GEN_JAR), "-f", str(f)],
                           env=c.env(), capture_output=True, text=True, timeout=300)
    finally:
        c.stop()
    out = re.sub(r"\x1b\[[0-9;]*m", "", p.stdout)
    i = out.find("== Abstract Syntax Tree ==")
    return out[i:] if i >= 0 else out[-6000:]

def baseline(q):
    rs = [json.loads(l) for l in (run.REPO / "build/sweep/results.jsonl").read_text().split("\n") if l.strip()]
    rs = [r for r in rs if r["query"] == q and r.get("variant") == "stock"]
    lines = [f"# Stock Flink on this benchmark ({q})", "",
             "Nexmark's own metric, measured with exactly what `exp2-bench JAR --nexmark` runs: 200 M events from",
             "empty state, generator at full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB",
             "TaskManager, RocksDB. Cores, Time and Cores x Time are over events 150-200 M.", ""]
    for r in rs:
        if "cores_x_time" in r:
            lines.append(f"- Cores {r['cores']}, Time {r['measured_s']} s, throughput {r['throughput_k_per_s']} K events/s, "
                         f"**Cores x Time {r['cores_x_time']}**")
        else:
            lines.append(f"- Stock Flink did not reach 200 M events: {r['events'] / 1e6:.0f} M events in "
                         f"{r['seconds'] / 60:.0f} minutes (the benchmark's cap).")
    return "\n".join(lines) + "\n"

if __name__ == "__main__":
    for q in sys.argv[1:]:
        (run.REPO / f"scaffold/{q}/{q}-plan.txt").write_text(plan(q))
        (run.REPO / f"scaffold/baselines/baseline-{q}.md").write_text(baseline(q))
        print(q, "ok")
