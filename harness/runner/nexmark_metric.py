#!/usr/bin/env python3
"""usage: nexmark_metric.py RUN_DIR [RUN_DIR ...]      (prints one JSON line per run)"""
import json, sys
from pathlib import Path

WARMUP, MEASURED = 150_000_000, 50_000_000

def cross(samples, n):
    prev = None
    for s in samples:
        if s["events"] is None or s["tm_cpu_us"] is None:
            continue
        if s["events"] >= n:
            if prev is None or s["events"] == prev["events"]:
                return s["t"], s["tm_cpu_us"]
            f = (n - prev["events"]) / (s["events"] - prev["events"])
            return (prev["t"] + f * (s["t"] - prev["t"]),
                    prev["tm_cpu_us"] + f * (s["tm_cpu_us"] - prev["tm_cpu_us"]))
        prev = s
    return None

def metric(rd):
    rd = Path(rd)
    samples = json.loads((rd / "samples.json").read_text())
    args = json.loads((rd / "args.json").read_text())
    res = json.loads((rd / "result.json").read_text())
    out = {"run": rd.name, "query": args["query"], "label": args.get("label"), "status": res.get("status"),
           "events": res.get("events"), "seconds": res.get("seconds")}
    if res.get("status") == "FINISHED" and args.get("events"):
        ends = [s for s in samples if s["state"] != "RUNNING"]
        last = [s for s in samples if s["events"] is not None][-1:]
        if ends and last and last[0]["events"] < args["events"] and last[0]["tm_cpu_us"] is not None:
            e = ends[0]
            samples = samples + [{"t": e["t"], "events": args["events"],
                                  "tm_cpu_us": e["tm_cpu_us"] if e.get("tm_cpu_us") is not None else last[0]["tm_cpu_us"]}]
    a, b = cross(samples, WARMUP), cross(samples, WARMUP + MEASURED)
    if a:
        out["warmup_s"] = round(a[0], 1)
    if a and b:
        t = b[0] - a[0]
        cores = (b[1] - a[1]) / 1e6 / t
        out.update({"measured_s": round(t, 1), "cores": round(cores, 2), "cores_x_time": round(cores * t, 1),
                    "throughput_k_per_s": round(MEASURED / t / 1e3, 1)})
    else:
        out["note"] = "did not reach 200 M events"
    return out

if __name__ == "__main__":
    for d in sys.argv[1:]:
        print(json.dumps(metric(d)))
