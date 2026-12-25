#!/usr/bin/env python3
"""usage: lateness_check.py admitted|counts ..."""
import glob, json, sys
from collections import Counter
from pathlib import Path

canon = lambda v: json.dumps(v, sort_keys=True, separators=(",", ":"))

def counts(rd):
    c, total, files = Counter(), 0, sorted(glob.glob(f"{rd}/flink-logs/guard-drop-counts-*.json"))
    for f in files:
        d = json.load(open(f)); total += d["total"]
        for k, n in d["by_day_zone"].items():
            day, z = k.split("|", 1); c[(day, None if z == "null" else int(z))] += n
    if sum(c.values()) != total:
        raise SystemExit(f"{rd}: per-group counts sum to {sum(c.values())}, total {total}")
    return c, total, files

def main():
    cmd, rd = sys.argv[1], sys.argv[2]
    c, total, files = counts(rd)
    per_day = Counter()
    for (day, _), n in c.items():
        per_day[day[:10]] += n
    if cmd == "counts":
        print(json.dumps({"set_aside": total, "count_files": len(files), "per_day": dict(sorted(per_day.items()))}))
        return
    full = json.loads(Path(sys.argv[3]).read_text()); assert full["keys"] in (["day", "pu_zone"], ["hour", "pu_zone"], ["minute", "pu_zone"]), full["keys"]
    rows = {k: json.loads(v) for k, v in full["rows"].items()}
    errs, changed, emptied = [], 0, 0
    for (day, z), n in c.items():
        k = canon([day, z]); r = rows.get(k)
        if r is None:
            errs.append(f"set aside {n} of group {k}, which the input does not have"); continue
        if n > r["pickups"]:
            errs.append(f"set aside {n} of group {k}, which has {r['pickups']}"); continue
        changed += 1
        if n == r["pickups"]:
            del rows[k]; emptied += 1
        else:
            rows[k] = dict(r, pickups=r["pickups"] - n)
    out = dict(full, source=f"{full.get('source')} minus set-aside ({rd})", rows={k: canon(v) for k, v in rows.items()})
    Path(sys.argv[4]).write_text(json.dumps(out, indent=1))
    print(json.dumps({"set_aside": total, "groups_changed": changed, "groups_emptied": emptied, "groups_admitted": len(rows),
                      "errors": errs[:10], "per_day": dict(sorted(per_day.items()))}))
    sys.exit(1 if errs else 0)

if __name__ == "__main__":
    main()
