#!/usr/bin/env python3
"""usage: sql_reference.py QUERY TOPIC OUT.json"""
import hashlib, json, os, re, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import run

Q12_REF = """CREATE TABLE nexmark_q12 (bidder BIGINT, bid_count BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO nexmark_q12 SELECT bidder, count(*) FROM bid GROUP BY bidder;
"""

def batch_sql(q, topic, out_dir):
    body = (Q12_REF if q == "q12" else (run.SQL / f"{q}.sql").read_text()).replace("${SIDE_INPUT}", str(run.SIDE_INPUT))
    body = re.sub(r"\) WITH \(\s*'connector'\s*=\s*'blackhole'\s*\);",
                  f") WITH ('connector' = 'filesystem', 'path' = 'file://{out_dir}', 'format' = 'json');", body)
    sets = [("execution.runtime-mode", "batch"), ("parallelism.default", "4"), ("pipeline.name", f"ref-{q}"),
            ("table.exec.resource.default-parallelism", "4")]
    return ("".join(f"SET '{k}' = '{v}';\n" for k, v in sets) + run.source_ddl(("kafka", topic))
            + (run.SQL / "views.sql").read_text() + "\n" + body)

def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))

def main():
    q, topic, out = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    rd = run.RUNS / f"{time.strftime('%m%d-%H%M%S')}-ref-{q}-{topic}"
    rd.mkdir(parents=True)
    c = run.Cluster(rd, "rocksdb")
    res_dir = c.dir / "result"
    try:
        c.start()
        f = c.dir / "ref.sql"
        f.write_text(batch_sql(q, topic, res_dir))
        p = subprocess.run([str(run.FLINK / "bin/sql-client.sh"), "--jar", str(run.GEN_JAR), "-f", str(f)],
                           env=c.env(), capture_output=True, text=True, timeout=600)
        (rd / "ref.sql-client.log").write_text(p.stdout + p.stderr)
        jid = run.find_job(c, f"ref-{q}")
        if jid is None:
            raise SystemExit(f"{q}: job not submitted, see {rd}/ref.sql-client.log")
        end = time.time() + 3600
        while time.time() < end and run.job_state(c, jid) not in ("FINISHED", "FAILED", "CANCELED"):
            time.sleep(2)
        if run.job_state(c, jid) != "FINISHED":
            raise SystemExit(f"{q}: batch job ended in {run.job_state(c, jid)}")
        lines = [l for p in sorted(res_dir.rglob("*")) if p.is_file() and not p.name.startswith(".")
                 for l in p.read_text().split("\n") if l.strip()]
    finally:
        c.stop()
    if os.environ.get("BS_REF_ROWS"):
        Path(os.environ["BS_REF_ROWS"]).write_text("".join(l + "\n" for l in lines))
    if os.environ.get("BS_REF_SAMPLE"):
        Path(os.environ["BS_REF_SAMPLE"]).write_text("".join(l + "\n" for l in lines[:30]))
    keys = ["bidder"] if q == "q12" else run.UPSERT_KEYS.get(q)
    ref = {"query": q, "topic": topic, "source": "flink-batch"}
    if q == "q12":
        ref["check"] = "sum bid_count per bidder"
    if keys:
        rows = {}
        for l in lines:
            v = json.loads(l)
            rows[canon([v[k] for k in keys])] = canon(v)
        ref["keys"] = keys
        ref["rows"] = rows
    else:
        h = [0, 0]
        for l in lines:
            d = hashlib.sha256(canon(json.loads(l)).encode()).digest()
            h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64
            h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
        ref["rows"] = len(lines)
        ref["hash"] = f"{h[0]:016x}{h[1]:016x}"
    out.write_text(json.dumps(ref, indent=1))
    print(f"{q}: {len(lines)} rows -> {out}")

if __name__ == "__main__":
    main()
