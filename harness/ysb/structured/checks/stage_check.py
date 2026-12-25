#!/usr/bin/env python3
"""usage: stage_check.py STAGE WORK DATA"""
import importlib.util, json, sys, os
from pathlib import Path
H = Path(__file__).resolve().parents[1]; sys.path.insert(0, str(H))
from lib import algebra, invariants, summary, state_model, events

PURE_WINDOWED = {"q5", "q8", "q11", "t2", "y1"}

def load_mod(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m)
    return m

def _tree(d):
    d = Path(d)
    return {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file() and "__pycache__" not in p.parts} if d.exists() else {}

def stream(path, limit=None):
    out = []
    with open(path) as f:
        for i, l in enumerate(f):
            if limit and i >= limit:
                break
            p, j = l.split("\t", 1); e = json.loads(j); e["_p"] = int(p); out.append(e)
    return out

def main():
    st, W, D = int(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    sys.path.insert(0, str(W))
    errs, rep = [], {}
    dev = stream(D / "dev.jsonl")
    if st >= 1:
        A = load_mod(W / "stage1/algebra.py", "algebra_q")
    if st == 1:
        if not (D / "ref.json").exists():
            print(json.dumps({"stage": 1, "pass": None, "errors": ["the exact answer is only available to the orchestrator; "
                              "your algebra.py ran and produced rows"], "report": {"rows": len(algebra.run(A.OPS, dev))}}))
            sys.exit(2)
        from checks import refcompare
        got = algebra.run(A.OPS, dev)
        q = (D / "QUERY").read_text().strip()
        rr = D / "ref-rows.jsonl"
        errs += refcompare.compare(q, got, json.loads((D / "ref.json").read_text()), rr.read_text().splitlines() if rr.exists() else None)
        rep["rows"] = len(got); rep["stateful"] = [o.name for o in A.OPS if o.stateful]
    elif st == 2:
        invs = json.loads((W / "stage2/invariants.json").read_text())
        names = [i.get("name") for i in invs]
        if len(set(names)) != len(names) or None in names:
            errs.append("every invariant needs a unique 'name'")
        ents = invariants.entities_of([(e["_p"], e) for e in dev[:1000]])
        user = json.loads((D / "USER.json").read_text()) if (D / "USER.json").exists() else {}
        for i in invs:
            errs += invariants.validate(i, ents, user)
        q = (D / "QUERY").read_text().strip() if (D / "QUERY").exists() else ""
        if q in PURE_WINDOWED:
            for i in invs:
                if i.get("type") in ("bounded_disorder", "disorder") and i.get("use") == "correctness":
                    errs.append(f"{i.get('name')}: {q}'s state is all in event-time windows, which drop late records as Flink's "
                                "do; a late record must not stop the job, so bounded_disorder can only be a performance "
                                "invariant here")
        if errs:
            print(json.dumps({"stage": st, "pass": False, "errors": errs[:40], "report": {}})); sys.exit(1)
        bench = stream(D / "bench.jsonl")
        prof = invariants.profile(invs, {"dev": ([(e["_p"], e) for e in dev], 4), "bench": ([(e["_p"], e) for e in bench], 8)}, user=user)
        for r in prof:
            if not r["holds"] and r["invariant"].get("use") == "correctness":
                errs.append(f"rejected ({r['why']}): {r['invariant']}" if r.get("why") else f"rejected (violated): {r['invariant']}")
        rep["profile"] = prof
        (W / "stage2/profile.json").write_text(json.dumps(prof, indent=1))
    elif st == 3:
        acc = json.loads((W / "stage2/profile.json").read_text())
        ok_names = {r["invariant"].get("name") for r in acc if r["holds"]}
        for op in [o for o in A.OPS if o.stateful]:
            f = W / f"stage3/summary_{op.name}.py"
            if not f.exists():
                errs.append(f"no summary for stateful operator {op.name}"); continue
            S = load_mod(f, f"summary_{op.name}")
            for n in getattr(S, "INVARIANTS", []):
                if n not in ok_names:
                    errs.append(f"{op.name}: relies on invariant '{n}', which did not pass Stage 2")
            o, hist = algebra.histories(A.OPS, dev, op.name)
            e, s = summary.check(S, o.result, hist, lambda r: r.get("_p", 0) if isinstance(r, dict) else 0, eq=getattr(S, "EQ", None))
            errs += [f"{op.name}: {x}" for x in e]; rep[op.name] = s
    elif st == 4:
        m = json.loads((W / "stage4/model.json").read_text())
        rep["predicted_bytes_150M"] = state_model.predict(m["classes"], 150_000_000)
        prof = json.loads((W / "stage2/profile.json").read_text())
        corr_ok = {r["invariant"].get("name") for r in prof if r["holds"] and r["invariant"].get("use") == "correctness"}
        perf_life = [r["invariant"].get("name") for r in prof if r["holds"] and r["invariant"]["type"] == "lifetime"]
        for c in m["classes"]:
            if c.get("lifetime") is not None and c.get("lifetime_from") is None and c["lifetime"] < 1e9:
                if c.get("retired_by") not in corr_ok:
                    errs.append(f"class '{c['name']}' has a finite lifetime but no accepted correctness invariant in "
                                f"'retired_by' (accepted: {sorted(corr_ok)}); if the job never retires it, its lifetime is null")
        lin = [c["name"] for c in m["classes"] if c.get("lifetime") is None and c["rate"] > 1e-4]
        if lin and perf_life:
            rep["note"] = (f"classes kept forever ({lin}) although lifetime invariants hold ({perf_life}); "
                           "Stage 5 is expected to retire them behind a guard, or NOTES.md must say why not")
        for op, table in m.get("witnesses", {}).items():
            o = [x for x in A.OPS if x.name == op][0]
            e, bits = state_model.check_witnesses(table, o.result)
            errs += [f"{op}: {x}" for x in e]; rep[f"{op}_bits_per_key"] = bits
    elif st == 5:
        fz = os.environ.get("FROZEN")
        if fz:
            changed = [f"stage{n}" for n in (1, 2, 3, 4) if _tree(W / f"stage{n}") != _tree(Path(fz) / f"stage{n}")]
            if changed:
                errs.append(f"Stage 5 changed the frozen artifacts of {changed}; they were restored, and the job must work with them")
        q = (D / "QUERY").read_text().strip()
        import subprocess
        cs = Path(__file__).parent / "codescan.py"
        cs = cs if cs.exists() else H.parents[1] / "runner/codescan.py"
        sc = H.parents[0] / "scaffold"
        scan = [sys.executable, str(cs), str(W / "src"), "--allow-file", "Plumbing.java", "OwnedState.java"] + (["--allow-processing-time"] if q == "q12" else []) \
            + (["--fixed-sources", str(sc)] if sc.is_dir() else [])
        r = subprocess.run(scan, capture_output=True, text=True)
        if r.returncode != 0:
            errs += ["code scan: " + l.strip() for l in r.stdout.splitlines() if l.strip() and "CODESCAN" not in l][:20]
        fc = cs.parent / "fixedclasses.py"
        if (W / "final.jar").exists() and fc.exists() and Path(os.environ.get("BS_FIXED_CLASSES", "/opt/exp2/gate/fixed-classes.sha256")).exists():
            r = subprocess.run([sys.executable, str(fc), "check", str(W / "final.jar")], capture_output=True, text=True)
            if r.returncode != 0:
                errs.append("final.jar: " + (r.stdout.strip() or r.stderr.strip()[-300:]) + " (fixed scaffold classes: keep "
                            "Plumbing.java and OwnedState.java as shipped in src/main/java/exp2/candidate/ and rebuild)")
        B = Path(fz) if fz else W
        acc = json.loads((B / "stage2/profile.json").read_text())
        corr = [r["invariant"] for r in acc if r["holds"] and r["invariant"].get("use") == "correctness"]
        for inv in corr:
            rep[f"relied_on_by_{inv.get('name')}"] = [o.name for o in A.OPS if o.stateful and inv.get("name") in getattr(
                load_mod(B / f"stage3/summary_{o.name}.py", f"summary_{o.name}"), "INVARIANTS", [])]
    print(json.dumps({"stage": st, "pass": not errs, "errors": errs[:40], "report": rep}, default=str))
    sys.exit(0 if not errs else 1)

if __name__ == "__main__":
    main()
