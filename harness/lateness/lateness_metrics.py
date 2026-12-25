#!/usr/bin/env python3
"""usage: lateness_metrics.py RUN_DIR ARM [L]      (ARM: stock or job; L the arm's lateness token: seconds, "Np" = periodic)"""
import json, subprocess, sys
from pathlib import Path

H = Path(__file__).resolve().parent
rd, arm = Path(sys.argv[1]), sys.argv[2]; L = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] != "-" else None
m = json.loads(subprocess.run([sys.executable, str(H.parent / "runner/nexmark_metric.py"), str(rd)], capture_output=True,
                              text=True, check=True).stdout.strip().splitlines()[-1])
samples = json.loads((rd / "samples.json").read_text())
pr = [(s["events"], s["probe"]) for s in samples if s.get("probe") and s["probe"].get("state_size") is not None]
st = {"probes": len(pr)}
if pr:
    at = next(((e, p) for e, p in pr if e is not None and e >= 150_000_000), None)
    st.update({"state_bytes_at_150M": at[1]["state_size"] if at else None, "events_at_that_probe": at[0] if at else None,
               "state_bytes_max": max(p["state_size"] for _, p in pr), "state_bytes_last": pr[-1][1]["state_size"],
               "checkpoint_id_last": pr[-1][1].get("ckpt")})
res = json.loads((rd / "result.json").read_text())
out = {"arm": arm, "lateness_s": L, **m, "state": st, "tm_mem_max_gb": res.get("tm_mem_max_gb"),
       "checkpoints_failed": res.get("checkpoints_failed")}
if arm == "job":
    r = subprocess.run([sys.executable, str(H / "lateness_check.py"), "counts", str(rd)], capture_output=True, text=True)
    c = json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else {"error": (r.stdout + r.stderr)[-300:]}
    out["set_aside"] = c.get("set_aside", c.get("error")); (rd / "set-aside-per-day.json").write_text(json.dumps(c))
print(json.dumps(out))
