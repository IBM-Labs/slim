#!/usr/bin/env python3
"""usage: validate_pipeline.py DATA_DIR SCRATCH OUT.json [--base N] [--parts stage1,stage2,stage3,stage4,stage5,faults]"""
import argparse, json, os, shutil, subprocess, sys, time
from pathlib import Path
F = Path(__file__).resolve().parents[1]; sys.path.insert(0, str(F))
from lib import invariants, violations, lateness, algebra

ap = argparse.ArgumentParser()
ap.add_argument("data"); ap.add_argument("scratch"); ap.add_argument("out")
ap.add_argument("--base", type=int, default=4_000_000)
ap.add_argument("--parts", default="stage1,stage2,stage3,stage4,stage5,faults")
a = ap.parse_args()
D, S = Path(a.data).resolve(), Path(a.scratch).resolve(); S.mkdir(parents=True, exist_ok=True)
REP = {}
q = "y1"

def save():
    Path(a.out).write_text(json.dumps(REP, indent=1, default=str))

def sh(*cmd, env=None):
    r = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, cwd=F, env=env)
    return r.returncode, r.stdout, r.stderr

INV = {"disorder": {"name": "disorder", "type": "bounded_disorder", "delta_ms": 4000, "use": "performance"}}

def work(invs=None, data=None, summary=True, model=True):
    W = S / "work-y1"; shutil.rmtree(W, ignore_errors=True)
    for st in (1, 2, 3, 4):
        (W / f"stage{st}").mkdir(parents=True, exist_ok=True)
    shutil.copy(F / "examples/y1/algebra.py", W / "stage1/algebra.py")
    if summary:
        shutil.copy(F / "examples/y1/summary_count.py", W / "stage3/summary_count.py")
    if model:
        shutil.copy(F / "examples/y1/model.json", W / "stage4/model.json")
    if invs is not None:
        (W / "stage2/invariants.json").write_text(json.dumps(invs))
    Dd = data or S / "data-y1"; Dd.mkdir(exist_ok=True)
    for f in ("dev.jsonl", "bench.jsonl"):
        if not (Dd / f).exists():
            os.symlink(D / f, Dd / f)
    (Dd / "QUERY").write_text(q + "\n")
    return W, Dd

def stage(n, W, Dd, env=None):
    rc, out, err = sh(sys.executable, F / "checks/stage_check.py", n, W, Dd, env=env)
    try:
        v = json.loads(out.strip().splitlines()[-1])
    except Exception:
        v = {"pass": None, "errors": [err[-800:]]}
    return rc, v

def prof(v):
    return {r["invariant"]["name"]: {s: (c["records"], c["violations"]) for s, c in r["streams"].items()}
            for r in (v.get("report") or {}).get("profile", [])}

Dd0 = S / "data-y1"; Dd0.mkdir(exist_ok=True)
if "stage1" in a.parts:
    W, Dd = work()
    rc, out, err = sh(sys.executable, F.parents[0] / "tests/py_reference_ysb.py", q, D / "dev.jsonl", D / "campaigns-dev.csv", Dd / "ref.json", Dd / "ref-rows.jsonl")
    rc, v = stage(1, W, Dd)
    REP["stage1"] = {"reference": out.strip(), "check_pass": v.get("pass"), "errors": v.get("errors"), "report": v.get("report")}
    W2 = S / "work-y1-wrong"; shutil.rmtree(W2, ignore_errors=True); (W2 / "stage1").mkdir(parents=True)
    (W2 / "stage1/algebra.py").write_text((F / "examples/y1/algebra.py").read_text().replace('!= "view"', '== "purchase"'))
    rc, v2 = stage(1, W2, Dd)
    REP["stage1"]["wrong_fixture_rejected"] = v2.get("pass") is False
    save(); print("stage1", v.get("pass"), "wrong rejected:", REP["stage1"]["wrong_fixture_rejected"], flush=True)
if "stage2" in a.parts:
    cases = {
        "accept: no invariant": [],
        "accept: bounded_disorder as performance": [INV["disorder"]],
        "reject (purely windowed): bounded_disorder for correctness": [dict(INV["disorder"], use="correctness")],
        "reject (grammar, no id): unique ad_event": [{"name": "u", "type": "unique", "entity": "ad_event", "use": "correctness"}],
        "reject (grammar, no id): unique auction": [{"name": "u", "type": "unique", "entity": "auction", "use": "correctness"}],
        "reject (grammar, no id): dense_increasing": [{"name": "d", "type": "dense_increasing", "entity": "ad_event", "min_fill": 0.9, "use": "performance"}],
        "reject (grammar): lifetime template": [{"name": "life", "type": "lifetime", "entity": "ad_event", "delta_ms": 10000, "use": "correctness"}],
        "reject (grammar): delta_ms 5000": [dict(INV["disorder"], delta_ms=5000)],
    }
    REP["stage2"] = {}
    for name, invs in cases.items():
        W, Dd = work(invs)
        rc, v = stage(2, W, Dd)
        REP["stage2"][name] = {"pass": v.get("pass"), "errors": v.get("errors"), "profile (records, violations)": prof(v)}
        print("stage2", name, v.get("pass"), flush=True); save()
    sys.path.insert(0, str(F.parents[0])); import ysbgen
    s = [(int(l.split("\t", 1)[0]), json.loads(l.split("\t", 1)[1])) for l in ysbgen.chunk(0, 1_000_000, 4, 0).splitlines()]
    W, _ = work([INV["disorder"]])
    violations.SC.clear(); violations.SC.update(invariants.schema_of(s)); violations.YSB = True; violations._CAND.clear()
    violations._summary(W, s[:1])
    lt, rec, _ = violations.late(s, 5000)
    REP["stage2_late_record"] = rec
    Dd = S / "data-y1-late"; Dd.mkdir(exist_ok=True)
    with open(Dd / "dev.jsonl", "w") as o:
        for p, e in lt:
            o.write(f"{p}\t{json.dumps(e, separators=(',', ':'))}\n")
    W, Dd = work([INV["disorder"]], Dd)
    rc, v = stage(2, W, Dd)
    REP["stage2"]["report (violated, performance): dev with one record 5 s late"] = {"pass": v.get("pass"), "errors": v.get("errors"),
                                                                                       "profile (records, violations)": prof(v)}
    print("stage2 late", v.get("pass"), prof(v), flush=True); save()
if "stage3" in a.parts or "stage4" in a.parts:
    W, Dd = work([INV["disorder"]])
    stage(2, W, Dd)
    if "stage3" in a.parts:
        rc, v = stage(3, W, Dd)
        REP["stage3"] = {"pass": v.get("pass"), "errors": v.get("errors"), "report": v.get("report")}
        (W / "stage3/summary_count.py").write_text((F / "examples/y1/summary_count.py").read_text().replace("a[2] + b[2]", "max(a[2], b[2])"))
        rc, v2 = stage(3, W, Dd)
        REP["stage3"]["wrong_summary_rejected"] = {"pass": v2.get("pass"), "errors": v2.get("errors")}
        shutil.copy(F / "examples/y1/summary_count.py", W / "stage3/summary_count.py")
        print("stage3", v.get("pass"), "wrong:", v2.get("pass"), flush=True); save()
    if "stage4" in a.parts:
        rc, v = stage(4, W, Dd)
        REP["stage4"] = {"pass": v.get("pass"), "errors": v.get("errors"), "report": v.get("report")}
        print("stage4", v.get("pass"), flush=True); save()
if "stage5" in a.parts:
    from lib import ysb
    W, Dd = work([INV["disorder"]]); stage(2, W, Dd)
    fz = S / "frozen-y1"; shutil.rmtree(fz, ignore_errors=True); shutil.copytree(W, fz)
    src = W / "src/main/java/exp2/candidate"; src.mkdir(parents=True)
    (src / "Y1Job.java").write_text("package exp2.candidate;\npublic final class Y1Job { public static void main(String[] a) {} }\n")
    env = dict(os.environ, FROZEN=str(fz))
    rc, v = stage(5, W, Dd, env)
    REP["stage5"] = {"source": {"pass": v.get("pass"), "errors": v.get("errors")}}
    print("stage5", v.get("pass"), flush=True); save()
if "faults" in a.parts:
    t0 = time.time()
    base = S / f"faultbase-{a.base}.jsonl"
    if not base.exists():
        with open(D / "faultbase-4m.jsonl") as f, open(base, "w") as o:
            for i, l in enumerate(f):
                if i >= a.base:
                    break
                o.write(l)
    invs = [INV["disorder"]]
    os.environ["YSB_CAMPAIGNS"] = str(D / "campaigns-gate.csv")
    from lib import ysb; ysb._MAP = None
    W, Dd = work(invs)
    out = S / "streams-y1"; shutil.rmtree(out, ignore_errors=True)
    os.environ["PYTHONHASHSEED"] = os.environ.get("PYTHONHASHSEED", "0")
    made = violations.build(invs, base, out, W, q)
    REP["faults"] = {"base_events": a.base, "build_seconds": round(time.time() - t0), "streams": []}
    s = violations._read(base)
    clean = violations._summary(W, s); clean_state = violations._state_summary(W, s)
    for m in made:
        e = {k: m.get(k) for k in ("invariant", "type", "tag", "status", "admitted_by", "discarded")}
        if m.get("status") == "ok":
            t = violations._read(m["file"])
            e["violations_of_bounded_disorder"] = invariants.check(INV["disorder"], t, 4)["violations"]
            j = next((i for i, (x, y) in enumerate(zip(s, t)) if x != y), None)
            e["late_record"] = s[j][1]
            moved_to = next(i for i in range(j + 1, len(t)) if t[i] == s[j])
            e["moved_by_records"] = moved_to - j
            e["behind_ms"] = max(invariants.event_ms(x) for p, x in t[:moved_to] if p == s[j][0]) - invariants.event_ms(s[j][1])
            w = s[:j] + s[j + 1:]
            e["state_depends_on_record"] = [x[0] for x, y in zip(clean_state, violations._state_summary(W, w)) if x != y]
            late, amb = lateness.split_late(t, 4000, 10_000)
            e["split_late"], e["ambiguous"] = len(late), len(amb)
            rc, o1, err1 = sh(sys.executable, F / "checks/make_ref.py", W, q, m["file"], out / (Path(m["file"]).stem + "-ref.json"))
            dropped = out / (Path(m["file"]).stem + "-dropped.jsonl")
            rc, o0, _ = sh(sys.executable, "-m", "lib.lateness", m["file"], dropped, 4000, 10000)
            rc, o2, err2 = sh(sys.executable, F / "checks/make_ref.py", W, q, dropped, out / (Path(m["file"]).stem + "-ref-dropped.json"))
            r1 = json.loads((out / (Path(m["file"]).stem + "-ref.json")).read_text())
            r2 = json.loads((out / (Path(m["file"]).stem + "-ref-dropped.json")).read_text())
            e["make_ref"] = {"counted": o1.strip() or err1[-300:], "lateness": o0.strip(), "dropped": o2.strip() or err2[-300:],
                             "answers_differ": r1.get("hash") != r2.get("hash"),
                             "counted_equals_clean_answer": r1.get("hash") == json.loads(sh(sys.executable, F / "checks/make_ref.py", W, q, base, out / "clean-ref.json")[1] and (out / "clean-ref.json").read_text()).get("hash")}
            os.remove(m["file"]); dropped.unlink(missing_ok=True)
        REP["faults"]["streams"].append(e); save()
        print("fault", e["invariant"], e["tag"], e["status"], e.get("admitted_by"), flush=True)
    REP["faults"]["seconds"] = round(time.time() - t0); save()
print("DONE")
