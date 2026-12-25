#!/usr/bin/env python3
"""usage: stage2_allow.py ALLOW WORK DATA"""
import json, os, sys
from pathlib import Path
H = Path(__file__).resolve().parents[1]; sys.path.insert(0, str(H))
from lib import invariants

TEMPLATES = ("unique", "bounded_disorder") + invariants.CLOSING_TEMPLATES

def excluded(invs, allow):
    if allow not in ("none",) + TEMPLATES:
        return [f"restriction '{allow}' is not none, {', '.join(TEMPLATES[:-1])} or {TEMPLATES[-1]}"]
    avail = ([] if allow == "none" else [allow]) + ["dense_increasing"]
    out = []
    for i in invs:
        t = "bounded_disorder" if i.get("type") == "disorder" else i.get("type")
        if t in TEMPLATES and t != allow:
            out.append(f"{i.get('name')}: template '{t}' is not available in this run (available: {', '.join(avail)})")
    return out

def main():
    allow, W, D = sys.argv[1], sys.argv[2], sys.argv[3]
    try:
        invs = json.loads((Path(W) / "stage2/invariants.json").read_text())
        ok = isinstance(invs, list) and all(isinstance(i, dict) for i in invs)
    except Exception:
        ok = False
    if ok:
        errs = excluded(invs, allow)
        if errs:
            u = Path(D) / "USER.json"
            user = json.loads(u.read_text()) if u.exists() else {}
            errs += [e for i in invs for e in invariants.validate(i, user)]
            print(json.dumps({"stage": 2, "pass": False, "errors": errs[:40], "report": {}}))
            sys.exit(1)
    os.execv(sys.executable, [sys.executable, str(Path(__file__).with_name("stage_check.py")), "2", W, D])

if __name__ == "__main__":
    main()
