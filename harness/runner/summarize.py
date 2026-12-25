#!/usr/bin/env python3
import json, os, statistics, sys
from collections import defaultdict
from pathlib import Path

RUNS = Path(os.environ.get("BS_RUNS", Path(__file__).resolve().parents[2] / "build/runs"))

def load():
    out = []
    for d in sorted(RUNS.iterdir()):
        r, a = d / "result.json", d / "args.json"
        if not (r.exists() and a.exists()) or (d / "CONTAMINATED").exists():
            continue
        res, args = json.loads(r.read_text()), json.loads(a.read_text())
        res["_dir"] = d.name
        res["_args"] = args
        out.append(res)
    return out

def bench_groups(results):
    g = defaultdict(list)
    for r in results:
        a = r["_args"]
        if a["mode"] != "bench" or a.get("minutes", 0) < 10 or "smoke" in r["_dir"]:
            continue
        label = a.get("label") or ""
        variant = "stock" if a["candidate"] == "stock" else label.rsplit("-r", 1)[0]
        g[(a["query"], variant, a["backend"])].append(r)
    return g

def stat(rs, key):
    v = [r.get(key) for r in rs if r.get(key) is not None and r.get("status") in ("BUDGET", "FINISHED")]
    return (statistics.median(v), min(v), max(v), len(v)) if v else (None, None, None, 0)

def table():
    g = bench_groups(load())
    print(f"{'query':5} {'variant':22} {'backend':8} {'n':>2} {'events (M)':>16} {'last 60 s (K/s)':>18} {'state GB':>9} {'ckpt avg s':>10} statuses")
    for (q, v, b), rs in sorted(g.items()):
        e = stat(rs, "events"); l = stat(rs, "events_per_s_last_60s"); s = stat(rs, "state_bytes_last"); c = stat(rs, "checkpoint_ms_avg")
        f = lambda x, d: "-" if x is None else f"{x / d:.1f}"
        print(f"{q:5} {v:22} {b:8} {e[3]:>2} {f(e[0], 1e6):>6} [{f(e[1], 1e6)}-{f(e[2], 1e6)}] {f(l[0], 1e3):>7} [{f(l[1], 1e3)}-{f(l[2], 1e3)}] "
              f"{f(s[0], 1e9):>9} {f(c[0], 1e3):>10} {','.join(sorted(set(r['status'] for r in rs)))}")

def baseline(q):
    g = bench_groups(load())
    lines = [f"# Stock Flink on this benchmark ({q})", "",
             "Measured with exactly the benchmark `exp2-bench` uses: Nexmark generator, 10-minute runs,",
             "parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager. Median [min-max] of 3 runs.", "",
             "| Backend | Events in 10 min | Rate in the last 60 s | State at the end | Checkpoint avg |",
             "|---|---|---|---|---|"]
    for b in ("rocksdb", "forst"):
        rs = g.get((q, "stock", b), [])
        if not rs:
            continue
        e = stat(rs, "events"); l = stat(rs, "events_per_s_last_60s"); s = stat(rs, "state_bytes_last"); c = stat(rs, "checkpoint_ms_avg")
        lines.append(f"| {b} | {e[0] / 1e6:.1f} M [{e[1] / 1e6:.1f}-{e[2] / 1e6:.1f}] | {l[0] / 1e3:.0f} K/s [{l[1] / 1e3:.0f}-{l[2] / 1e3:.0f}] "
                     f"| {s[0] / 1e9:.1f} GB | {c[0] / 1e3:.1f} s |")
        curve = rs[0].get("curve_t_events_rate") or []
        if curve:
            lines.append("")
            lines.append(f"{b} throughput per minute (one run): " + ", ".join(f"{r / 1e3:.0f}K" for _, _, r in curve))
    lines += ["", "The benchmark's state backend is RocksDB; ForSt is shown for reference."]
    print("\n".join(lines))

def as_json():
    g = bench_groups(load())
    out = {}
    for (q, v, b), rs in g.items():
        out.setdefault(q, {}).setdefault(v, {})[b] = {
            k: stat(rs, k)[0] for k in ("events", "events_per_s_last_60s", "state_bytes_last", "checkpoint_ms_avg")}
        out[q][v][b]["runs"] = len(rs)
        out[q][v][b]["statuses"] = sorted(set(r["status"] for r in rs))
    print(json.dumps(out, indent=2))

if __name__ == "__main__":
    {"table": table, "json": as_json}.get(sys.argv[1], lambda: baseline(sys.argv[2]))() if sys.argv[1] != "baseline" else baseline(sys.argv[2])
