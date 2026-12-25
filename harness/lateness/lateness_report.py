#!/usr/bin/env python3
"""usage: lateness_report.py OUT_DIR"""
import json, re, statistics, sys
from pathlib import Path

O = Path(sys.argv[1])
runs = [json.loads(l) for l in open(O / "measure.txt") if l.startswith("{")] if (O / "measure.txt").exists() else []
checks = {}
for l in (open(O / "check.txt") if (O / "check.txt").exists() else []):
    m = re.match(r"(\S+): set aside (\S+); (.*?); verdict: (.*?); run", l)
    if m: checks[m.group(1)] = (m.group(2), m.group(4))
tok = lambda x: (int(str(x).rstrip("p")), str(x).endswith("p"))
arms = ["stock"] + (["floor"] if any(r["arm"] == "floor" for r in runs) else []) + sorted({str(r["lateness_s"]) for r in runs if r["arm"] == "job"} |
                          {k[1:] for k in checks if k != "stock"}, key=tok)
med = lambda xs: statistics.median(xs) if xs else None
mb = lambda b: f"{b / 2**20:.3f}" if b is not None else "n/a"
sel = lambda a: [r for r in runs if (r["arm"] == a if a in ("stock", "floor") else r["arm"] == "job" and str(r["lateness_s"]) == a)]
stock_ct = med([r["cores_x_time"] for r in sel("stock") if r.get("cores_x_time")])
floor_ct = med([r["cores_x_time"] for r in sel("floor") if r.get("cores_x_time")])
if (O / "ALIGN.txt").exists():
    print(f"Source watermark alignment: {(O / 'ALIGN.txt').read_text().strip()} (every arm, stock and floor included).\n")
print(f"# Allowed-lateness sweep, {O.name} (one VM; harness/lateness/README.md)\n")
print("| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | "
      "state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
for a in arms:
    rs_all = sel(a); rs = [r for r in rs_all if r.get("status") == "FINISHED"] or rs_all
    n = a if a in ("stock", "floor") else f"L{a}"
    cts = [r.get("cores_x_time") for r in rs]; m = med([c for c in cts if c])
    gain = f"{stock_ct / m:.2f}x" if stock_ct and m and a not in ("stock", "floor") else ""
    xf = f"{m / floor_ct:.2f}" if floor_ct and m else ""
    s150 = med([r["state"].get("state_bytes_at_150M") for r in rs if r["state"].get("state_bytes_at_150M") is not None])
    smax = med([r["state"].get("state_bytes_max") for r in rs if r["state"].get("state_bytes_max") is not None])
    sa = [r.get("set_aside") for r in rs if isinstance(r.get("set_aside"), int)]
    days = largest = ""
    pd_files = sorted(O.glob(f"checks/{n}-set-aside.json"))
    if pd_files:
        try:
            pdd = json.loads(pd_files[0].read_text()).get("per_day", {})
            days = str(sum(1 for v in pdd.values() if v)); largest = max(pdd.items(), key=lambda kv: kv[1], default=("", ""))
            largest = f"{largest[0]} ({largest[1]})" if largest[0] else ""
        except Exception:
            pass
    lab = a if a in ("stock", "floor") else f"L = {tok(a)[0]} s" + (" (periodic watermark)" if tok(a)[1] else "")
    if len(rs) < len(rs_all):
        lab += f" ({len(rs_all) - len(rs)} restarted run(s) excluded)"
    ck = checks.get(n, ("n/a", "n/a"))
    print(f"| {lab} | {ck[1]}, {ck[0]} | {', '.join(str(c) for c in cts) or 'n/a'} | {round(m, 1) if m else 'n/a'} | {gain} | {xf} | "
          f"{mb(s150)} | {mb(smax)} | {', '.join(map(str, sa)) if a not in ('stock', 'floor') else ''} | {days} | {largest} |")
print("\nDays with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); "
      "the bench runs' per-day counts are in each run directory's set-aside-per-day.json.")
bad = [r for r in runs if r.get("status") != "FINISHED" or not r.get("cores_x_time")]
if bad:
    print("\nRuns without a metric or not FINISHED: " + "; ".join(f"{r['arm']} L={r['lateness_s']}: {r.get('status')} "
                                                                  f"{r.get('note', '')}" for r in bad))
