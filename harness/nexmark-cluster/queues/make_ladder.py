#!/usr/bin/env python3
"""usage: make_ladder.py Q ... > queue.txt"""
import sys
from pathlib import Path
R = Path(__file__).resolve().parents[3] / "build/ladder/cluster"
print("# ladders on SLIM's jobs (attempt 1): calibration, then one block per query")
print("tmconf ref\nstock q0\ntmconf ref\nstock q20")
for q in sys.argv[1:]:
    rungs = [r for r in ("r0", "r1", "r2a", "r2", "r3") if (R / f"agent-rung{r[1:]}-{q}.jar").exists()]
    fwd = ["stock"] + [f"agent-rung{r[1:]}" for r in rungs]
    print(f"# {q}: rungs {' '.join(rungs)}\ntmconf ref\nagent-w {q}")
    for a in fwd + fwd[::-1]:
        print(f"{a} {q}")
