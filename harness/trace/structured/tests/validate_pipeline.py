#!/usr/bin/env python3
"""usage: validate_pipeline.py DATA_DIR SCRATCH OUT.json [--base N] [--queries t1,t2,t3] [--parts stage1,stage2,faults]"""
import argparse, copy, json, os, shutil, subprocess, sys, time
from pathlib import Path
F = Path(__file__).resolve().parents[1]; sys.path.insert(0, str(F))
from lib import invariants, violations, lateness, algebra
from checks.stage_check import load_mod

ap = argparse.ArgumentParser()
ap.add_argument("data"); ap.add_argument("scratch"); ap.add_argument("out")
ap.add_argument("--base", type=int, default=4_000_000); ap.add_argument("--queries", default="t1,t2,t3")
ap.add_argument("--parts", default="stage1,stage2,faults")
a = ap.parse_args()
D, S = Path(a.data).resolve(), Path(a.scratch).resolve(); S.mkdir(parents=True, exist_ok=True)
REP = json.loads(Path(a.out).read_text()) if Path(a.out).exists() else {}

def save():
    Path(a.out).write_text(json.dumps(REP, indent=1, default=str))

def sh(*cmd, **kw):
    r = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, cwd=kw.get("cwd", F))
    return r.returncode, r.stdout, r.stderr

INV = {"unique_pickup": {"name": "unique_pickup", "type": "unique", "entity": "pickup", "use": "correctness"},
       "unique_dropoff": {"name": "unique_dropoff", "type": "unique", "entity": "dropoff", "use": "correctness"},
       "disorder": {"name": "disorder", "type": "bounded_disorder", "delta_ms": 4000, "use": "correctness"},
       "dense_pickup": {"name": "dense_pickup", "type": "dense_increasing", "entity": "pickup", "min_fill": 0.9, "use": "performance"}}

def work(q, invs=None, data=None):
    W = S / f"work-{q}"; (W / "stage1").mkdir(parents=True, exist_ok=True); (W / "stage2").mkdir(exist_ok=True)
    shutil.copy(F / f"examples/{q}/algebra.py", W / "stage1/algebra.py")
    if invs is not None:
        (W / "stage2/invariants.json").write_text(json.dumps(invs))
    Dd = data or S / f"data-{q}"; Dd.mkdir(exist_ok=True)
    for f in ("dev.jsonl", "bench.jsonl"):
        if not (Dd / f).exists(): os.symlink(D / f, Dd / f)
    (Dd / "QUERY").write_text(q + "\n")
    return W, Dd

def stage(n, W, Dd):
    rc, out, err = sh(sys.executable, F / "checks/stage_check.py", n, W, Dd)
    try: v = json.loads(out.strip().splitlines()[-1])
    except Exception: v = {"pass": None, "errors": [err[-800:]]}
    return rc, v

for q in a.queries.split(","):
    R = REP.setdefault(q, {})
    if "stage1" in a.parts:
        W, Dd = work(q)
        t0 = time.time()
        rc, out, err = sh(sys.executable, F / "tests/py_reference_trace.py", q, D / "dev.jsonl", Dd / "ref.json", Dd / "ref-rows.jsonl")
        rc, v = stage(1, W, Dd)
        R["stage1"] = {"reference": out.strip(), "check_pass": v.get("pass"), "errors": v.get("errors"), "report": v.get("report"),
                       "seconds": round(time.time() - t0)}
        save(); print(q, "stage1", v.get("pass"), flush=True)
    if "stage2" in a.parts:
        cases = {
            "accept: unique pickup+dropoff, disorder (correctness), dense hint": [INV["unique_pickup"], INV["unique_dropoff"], INV["disorder"], INV["dense_pickup"]],
            "accept: disorder as performance": [INV["unique_pickup"], dict(INV["disorder"], use="performance")],
            "reject (grammar): entity auction": [dict(INV["unique_pickup"], entity="auction")],
            "reject (grammar): lifetime template": [{"name": "life", "type": "lifetime", "entity": "pickup", "delta_ms": 86_400_000, "use": "correctness"}],
            "reject (grammar): delta_ms 5000": [dict(INV["disorder"], delta_ms=5000)],
            "reject (grammar): dense_increasing for correctness": [dict(INV["dense_pickup"], use="correctness")],
        }
        R["stage2"] = {}
        for name, invs in cases.items():
            W, Dd = work(q, invs)
            rc, v = stage(2, W, Dd)
            prof = {r["invariant"]["name"]: {s: (c["records"], c["violations"]) for s, c in r["streams"].items()}
                    for r in (v.get("report") or {}).get("profile", [])}
            R["stage2"][name] = {"pass": v.get("pass"), "errors": v.get("errors"), "profile (records, violations)": prof}
            print(q, "stage2", name, v.get("pass"), flush=True); save()
        s = violations._read(D / "dev.jsonl")
        violations.SC.clear(); violations.SC.update(invariants.schema_of(s)); violations.TRACE = True
        dup, _ = violations.unique(INV["unique_pickup"], s, "next")
        lt, _, _ = violations.late(s, 5000)
        for tag, t in (("pickup repeated", dup), ("record 5 s late", lt)):
            Dd = S / f"data-{q}-{tag.split()[0]}"; Dd.mkdir(exist_ok=True)
            with open(Dd / "dev.jsonl", "w") as o:
                for p, e in t: o.write(f"{p}\t{json.dumps(e, separators=(',', ':'))}\n")
            W, Dd = work(q, [INV["unique_pickup"], INV["disorder"] if q != "t2" else dict(INV["disorder"], use="performance")], Dd)
            rc, v = stage(2, W, Dd)
            prof = {r["invariant"]["name"]: {s_: (c["records"], c["violations"]) for s_, c in r["streams"].items()}
                    for r in (v.get("report") or {}).get("profile", [])}
            R["stage2"][f"reject (violated): dev with {tag}"] = {"pass": v.get("pass"), "errors": v.get("errors"), "profile (records, violations)": prof}
            print(q, "stage2 violated", tag, v.get("pass"), flush=True); save()
    if "faults" in a.parts:
        t0 = time.time()
        base = S / f"faultbase-{a.base}.jsonl"
        if not base.exists():
            with open(D / "faultbase-4m.jsonl") as f, open(base, "w") as o:
                for i, l in enumerate(f):
                    if i >= a.base: break
                    o.write(l)
        invs = [INV["unique_pickup"], INV["unique_dropoff"], INV["dense_pickup"]] + ([] if q == "t2" else [INV["disorder"]])
        W, Dd = work(q, invs)
        out = S / f"streams-{q}"; shutil.rmtree(out, ignore_errors=True)
        made = violations.build(invs, base, out, W, q)
        R["faults"] = {"base_events": a.base, "build_seconds": round(time.time() - t0), "uses": dict(violations.USES), "streams": []}
        s = violations._read(base)
        clean = violations._summary(W, s); clean_state = violations._state_summary(W, s)
        for m in made:
            e = {k: m.get(k) for k in ("invariant", "type", "tag", "status", "admitted_by", "discarded")}
            if m.get("status") == "ok":
                t = violations._read(m["file"])
                inv = {"window_late": {"name": "window_late", "type": "bounded_disorder", "delta_ms": 4000}}.get(m["invariant"]) \
                    or next(i for i in invs if i["name"] == m["invariant"])
                e["violations_of_invariant"] = invariants.check(inv, t, 4)["violations"] if inv["type"] != "dense_increasing" else "n/a"
                e["answer_changes"] = violations._summary(W, t) != clean
                e["state_changes"] = [x[0] for x, y in zip(clean_state, violations._state_summary(W, t)) if x != y]
                if m["type"] in ("bounded_disorder", "window_late"):
                    moved = [next((i for i, (x, y) in enumerate(zip(s, t)) if x != y), None)]
                    j = moved[0]
                    if j is not None:
                        w = s[:j] + s[j + 1:]
                        e["state_depends_on_record"] = [x[0] for x, y in zip(clean_state, violations._state_summary(W, w)) if x != y]
                        e["late_record"] = s[j][1]
                    late, amb = lateness.split_late(t, 4000, 3_600_000 if q == "t2" else 10_000)
                    e["split_late"], e["ambiguous"] = len(late), len(amb)
                if m["type"] == "unique":
                    e["record"] = [x for x in [violations._ev(r[1]) for r in t[-1:]] if x] if m["tag"] == "end" else "next to its original"
                rc, o, err = sh(sys.executable, F / "checks/make_ref.py", W, q, m["file"], out / (Path(m["file"]).stem + "-ref.json"))
                e["make_ref"] = o.strip() or err[-300:]
                e["reaches"] = bool(e["answer_changes"] or e["state_changes"] or e.get("state_depends_on_record"))
                os.remove(m["file"])
            R["faults"]["streams"].append(e); save()
            print(q, "fault", e["invariant"], e["tag"], e["status"], e.get("admitted_by"), e.get("reaches"), flush=True)
        R["faults"]["seconds"] = round(time.time() - t0); save()
print("DONE")
