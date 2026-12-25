#!/usr/bin/env python3
import json, os, re, subprocess, sys, time
from pathlib import Path
H = Path(__file__).resolve().parents[2]
REPO = H.parent
os.environ.setdefault("BS_SQL_DIR", str(H / "ysb/sql"))
os.environ.setdefault("BS_FLINK_HOME", str(REPO / "build/flink-ysb"))
os.environ.setdefault("BS_TM_LAUNCH", "plain"); os.environ.setdefault("BS_TM_CPUS", ""); os.environ.setdefault("BS_OTHER_CPUS", "")
os.environ.setdefault("BS_TM_PROCESS", "6g"); os.environ.setdefault("BS_SCRATCH", "/tmp/ysbx/scratch")
os.environ.setdefault("BS_RUNS", str(REPO / "build/ysb-local-runs"))
os.environ.setdefault("BS_NEXMARK_GEN_JAR", str(Path(os.environ["BS_FLINK_HOME"]) / "lib/flink-csv-2.3.0.jar"))
sys.path.insert(0, str(H / "runner"))
import run, sql_reference

def views():
    return run.views_sql()

def file_source(stream, d):
    d.mkdir(parents=True, exist_ok=True)
    fs = {}
    for l in open(stream):
        p, j = l.split("\t", 1)
        if p not in fs:
            fs[p] = open(d / f"part-{int(p):03d}.json", "w")
        fs[p].write(j)
    for f in fs.values():
        f.close()
    return len(fs)

def fs_ddl(d):
    ddl = run.source_ddl(("kafka", "unused"))
    return ddl[:ddl.index(") WITH (")] + f") WITH (\n    'connector' = 'filesystem',\n    'path' = 'file://{d}',\n    'format' = 'json'\n);\n"

def client(c, sql, name, timeout=900, wait=True):
    f = c.dir / f"{name}.sql"; f.write_text(sql)
    p = subprocess.run([str(run.FLINK / "bin/sql-client.sh"), "-f", str(f)], env=c.env(), capture_output=True, text=True, timeout=300)
    (c.run_dir / f"{name}.sql-client.log").write_text(p.stdout + p.stderr)
    if not wait:
        return p
    jid = run.find_job(c, name)
    if jid is None:
        raise SystemExit(f"{name}: not submitted; {c.run_dir}/{name}.sql-client.log:\n" + re.sub(r"\x1b\[[0-9;]*m", "", p.stdout + p.stderr)[-3000:])
    end = time.time() + timeout
    while time.time() < end and run.job_state(c, jid) not in ("FINISHED", "FAILED", "CANCELED"):
        time.sleep(2)
    st = run.job_state(c, jid)
    if st != "FINISHED":
        raise SystemExit(f"{name}: {st}; logs in {c.run_dir}")
    return p

def rows(d):
    return [l for p in sorted(Path(d).rglob("*")) if p.is_file() and not p.name.startswith(".") for l in p.read_text().split("\n") if l.strip()]

def main():
    mode = sys.argv[1]
    rd = run.RUNS / f"{time.strftime('%m%d-%H%M%S')}-local-{mode}"; rd.mkdir(parents=True)
    c = run.Cluster(rd, "rocksdb")
    try:
        c.start()
        if mode == "explain":
            body = (run.SQL / "y1.sql").read_text()
            pre, ins = body[:body.index("INSERT INTO")], body[body.index("INSERT INTO"):].rstrip().rstrip(";")
            sql = ("SET 'table.exec.mini-batch.enabled' = 'true';\nSET 'table.exec.mini-batch.allow-latency' = '2s';\n"
                   "SET 'table.exec.mini-batch.size' = '50000';\nSET 'table.optimizer.distinct-agg.split.enabled' = 'true';\n"
                   "SET 'sql-client.display.max-column-width' = '100000';\n" + run.source_ddl(("kafka", "ysb-dev-p24"))
                   + views() + pre + "\nEXPLAIN " + ins + ";\n")
            p = client(c, sql, "explain", wait=False)
            out = re.sub(r"\x1b\[[0-9;]*m", "", p.stdout)
            i = out.find("== Abstract Syntax Tree ==")
            if i < 0:
                raise SystemExit("EXPLAIN failed:\n" + out[-4000:] + p.stderr[-2000:])
            out = out[i:]; j = out.find("\n |\n")
            Path(sys.argv[2]).write_text((out[:j] if j > 0 else out).rstrip() + "\n")
            print(f"plan -> {sys.argv[2]}")
            return
        q, stream, out = sys.argv[2], sys.argv[3], Path(sys.argv[4])
        src = c.dir / "src"; n = file_source(stream, src); res = c.dir / "result"
        if mode == "stream":
            sets = [("parallelism.default", str(n)), ("pipeline.name", f"loc-{q}"), ("pipeline.object-reuse", "true"),
                    ("execution.checkpointing.interval", "2s"), ("execution.checkpointing.mode", "EXACTLY_ONCE"),
                    ("table.exec.mini-batch.enabled", "true"), ("table.exec.mini-batch.allow-latency", "2s"),
                    ("table.exec.mini-batch.size", "50000"), ("table.optimizer.distinct-agg.split.enabled", "true")]
            body = (run.SQL / f"{q}.sql").read_text()
            body = re.sub(r"\) WITH \(\s*'connector'\s*=\s*'blackhole'\s*\);",
                          f") WITH ('connector' = 'filesystem', 'path' = 'file://{res}', 'format' = 'json');", body)
            sql = "".join(f"SET '{k}' = '{v}';\n" for k, v in sets) + fs_ddl(src) + views() + "\n" + body
            client(c, sql, f"loc-{q}")
        elif mode == "batch":
            sql = sql_reference.batch_sql(q, "unused", res)
            sql = sql.replace(run.source_ddl(("kafka", "unused")), "")
            ddl = run.source_ddl(("kafka", "unused"))
            head = ddl[:ddl.index(") WITH (")]
            i = sql.index(head); j = sql.index(");", sql.index("'format' = 'json'", i)) + 2
            sql = sql[:i] + fs_ddl(src) + sql[j:]
            client(c, sql, f"ref-{q}")
        out.write_text("".join(l + "\n" for l in rows(res)))
        print(f"{q} {mode}: {len(rows(res))} rows -> {out}")
    finally:
        c.stop()

if __name__ == "__main__":
    main()
