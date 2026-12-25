import math
from .events import canon

def predict(classes, n):
    return sum(c["rate"] * (n if c.get("lifetime") is None else min(c["lifetime"], n)) * c["bytes"] for c in classes)

def continued(reference, prefix, cont):
    full = sorted(map(canon, reference(prefix + cont)))
    pre = sorted(map(canon, reference(prefix)))
    from collections import Counter
    return Counter(full), Counter(pre)

def check_witnesses(table, reference):
    errs = []
    cls = {c["name"]: c["prefix"] for c in table["classes"]}
    names = list(cls)
    covered = set()
    for p in table["pairs"]:
        a, b, w = cls[p["a"]], cls[p["b"]], p["continuation"]
        fa, _ = continued(reference, a, w)
        fb, _ = continued(reference, b, w)
        if fa == fb:
            errs.append(f"pair {p['a']} / {p['b']}: the continuation does not distinguish them")
        else:
            covered.add(frozenset((p["a"], p["b"])))
    missing = [(x, y) for i, x in enumerate(names) for y in names[i + 1:] if frozenset((x, y)) not in covered]
    if missing:
        errs.append(f"pairs without a witness: {missing}")
    bits = math.log2(len(names)) if not errs else None
    return errs, bits
