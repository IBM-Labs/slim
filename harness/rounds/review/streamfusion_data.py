#!/usr/bin/env python3
"""usage:"""
import glob, json, math, re, statistics as st, sys
from pathlib import Path
X = Path(__file__).resolve().parents[3]; P = Path(sys.argv[1])
STATELESS = {"q0", "q1", "q2", "q10", "q14", "q21", "q22"}
main = {r["q"]: r for r in json.load(open(P / "data/main.json"))}
runs = {}
for g, since in (("rc5", "1204-1250"), ("sf3", "0000-0000")):
    for d in sorted(glob.glob(f"{X}/results/runs/{g}/results/stock-q*-1*")):
        m = re.search(r"stock-(q\d+)-(\d{4}-\d{4})", d); q, ts = m[1], m[2]
        if ts < since or not Path(d, "flink-config.yaml").exists(): continue
        if g == "rc5" and q == "q23": continue
        b = re.search(r"state\.backend\.type:\s*(\S+)", open(f"{d}/flink-config.yaml").read())[1]
        eng = "sf" if "Native" in b else "2.2" if b == "rocksdb" else None
        if not eng: continue
        try: s = json.load(open(f"{d}/summary.json"))
        except Exception: s = {}
        cpu = (s.get("exact") or {}).get("cpu_s") if not s.get("aborted") else None
        sub = ""
        for f in glob.glob(f"{d}/flink-logs/*"):
            mm = re.search(r"substituted (\d+) of (\d+)", open(f, errors="ignore").read())
            if mm: sub = f"{mm[1]}/{mm[2]}"; break
        r = runs.setdefault(q, {"2.2": [], "sf": [], "sf_failed": 0, "sub": "", "sf_state": []})
        if eng == "2.2" and cpu: r["2.2"].append(cpu)
        if eng == "sf":
            if cpu: r["sf"].append(cpu); r["sf_state"].append((s.get("state_at_warmup_end") or {}).get("state_size"))
            else: r["sf_failed"] += 1
            r["sub"] = sub or r["sub"]
out = {}
for q, r in runs.items():
    stock23 = main[q]["stock"]["cpu"]
    failed = not r["sf"] and r["sf_failed"] > 0
    sf = st.median(r["sf"]) if r["sf"] else None; s22 = st.median(r["2.2"]) if r["2.2"] else None
    out[q] = {"stateless": q in STATELESS, "stock23": stock23, "stock22": s22, "sf": sf, "n_sf": len(r["sf"]), "n_22": len(r["2.2"]),
              "failed": failed, "substituted": r["sub"], "gain": 1.0 if failed else (stock23 / sf if sf else None),
              "gain_vs_22": (s22 / sf) if (sf and s22) else None,
              "sf_state": st.median([x for x in r["sf_state"] if x]) if any(r["sf_state"]) else None}
gm = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs)) if xs else None
for k, sel in (("stateful", False), ("stateless", True)):
    Q = [v for k2, v in out.items() if not k2.startswith("_")]
    gs = [v["gain"] for v in Q if v["stateless"] == sel and v["gain"]]
    g22 = [v["gain_vs_22"] if not v["failed"] else 1.0 for v in Q if v["stateless"] == sel and (v["gain_vs_22"] or v["failed"])]
    out[f"_{k}"] = {"n": len(gs), "gain_gm": gm(gs), "gain_min": min(gs) if gs else None, "gain_max": max(gs) if gs else None,
                    "gain_vs_22_gm": gm(g22)}
if not runs:
    sys.exit("no StreamFusion runs found (needs each run's flink-config.yaml and flink-logs/); data/streamfusion.json left unchanged")
json.dump(out, open(P / "data/streamfusion.json", "w"), indent=1)
for q in sorted([q for q in out if not q.startswith("_")], key=lambda q: int(q[1:])):
    v = out[q]; print(f"{q:4} stock23 {v['stock23']:7.1f} 2.2 {v['stock22'] or 0:7.1f} sf {v['sf'] or 0:7.1f} gain {v['gain'] or 0:5.2f} vs22 {v['gain_vs_22'] or 0:5.2f} {v['substituted']} {'FAILED' if v['failed'] else ''} n={v['n_22']}/{v['n_sf']}")
print({k: v for k, v in out.items() if k.startswith("_")})
