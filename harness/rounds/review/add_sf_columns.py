#!/usr/bin/env python3
"""usage: add_sf_columns.py PAPER_DIR"""
import json, re, sys
from pathlib import Path
P = Path(sys.argv[1]); sf = json.load(open(P / "data/streamfusion.json"))
def fmt(x):
    return f"{x:,.0f}".replace(",", "{,}") if x >= 1000 else f"{x:.0f}" if x >= 100 else f"{x:.1f}"
for name in ("generated/tab-tuned.tex", "generated/tab-tuned-stateless.tex"):
    lines = (P / name).read_text().splitlines(); out = []
    for l in lines:
        m = re.match(r"(q\d+) &", l)
        if m:
            v = sf.get(m[1]) or {}
            cell = "fails" if v.get("failed") else fmt(v["sf"]) if v.get("sf") else "--"
            done = "% sf" in l
            cells = l.split("% sf")[0].rstrip().removesuffix("\\\\").split("&")
            if done:
                cells[len(cells) - 3] = f" {cell} "
            else:
                cells.insert(len(cells) - 2, f" {cell} ")
            l = "&".join(cells) + "\\\\ % sf"
        out.append(l)
    (P / name).write_text("\n".join(out) + "\n")
print("ok")
