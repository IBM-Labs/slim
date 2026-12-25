import functools, random
from .events import canon

def fold(sm, recs):
    return functools.reduce(sm.merge, (sm.lift(r) for r in recs), sm.identity())

def rows_eq(a, b, eq=None):
    if eq:
        return eq(a, b)
    return sorted(map(canon, a)) == sorted(map(canon, b))

def check(sm, ref_result, hist, partition_of, seed=1, samples=400, eq=None):
    rnd = random.Random(seed)
    keys = list(hist)
    errs, stats = [], {"keys": len(keys), "records": sum(len(h) for h in hist.values())}
    eqs = lambda s, t: rows_eq(sm.output(s), sm.output(t), eq)
    recs = [r for h in hist.values() for r in h]
    for _ in range(samples):
        a, b, c = (fold(sm, rnd.sample(recs, min(len(recs), rnd.randint(0, 3)))) for _ in range(3))
        if not eqs(sm.merge(sm.merge(a, b), c), sm.merge(a, sm.merge(b, c))):
            errs.append("associativity fails"); break
    for _ in range(samples // 4):
        a = fold(sm, rnd.sample(recs, min(len(recs), 3)))
        if not (eqs(sm.merge(sm.identity(), a), a) and eqs(sm.merge(a, sm.identity()), a)):
            errs.append("identity fails"); break
    comm = 0
    for k in rnd.sample(keys, min(len(keys), samples)):
        h = hist[k]
        parts = {}
        for r in h:
            parts.setdefault(partition_of(r), []).append(r)
        if len(parts) < 2:
            continue
        ps = list(parts.values()); rnd.shuffle(ps)
        a = functools.reduce(sm.merge, (fold(sm, p) for p in ps), sm.identity())
        if not rows_eq(sm.output(a), ref_result(h), eq):
            inter = [r for p in ps for r in p]
            if not rows_eq(sm.output(a), ref_result(inter), eq):
                errs.append(f"commutativity across partitions fails for key {k}"); break
        comm += 1
    stats["commutativity_keys"] = comm
    bad = 0
    for k in keys:
        if not rows_eq(sm.output(fold(sm, hist[k])), ref_result(hist[k]), eq):
            bad += 1
            if bad <= 3:
                errs.append(f"sufficiency fails for key {k}")
    for k in rnd.sample(keys, min(len(keys), samples // 4)):
        h = hist[k]
        for i in sorted({rnd.randint(1, len(h)) for _ in range(4)}) if h else []:
            if not rows_eq(sm.output(fold(sm, h[:i])), ref_result(h[:i]), eq):
                errs.append(f"sufficiency fails on a prefix of key {k}"); break
    stats["sufficiency_failures"] = bad
    for k in rnd.sample(keys, min(len(keys), samples)):
        h = hist[k]
        i = rnd.randint(0, len(h))
        if not rows_eq(sm.output(sm.merge(fold(sm, h[:i]), fold(sm, h[i:]))), ref_result(h), eq):
            errs.append(f"split/merge fails for key {k} at {i}"); break
    nm = 0
    if hasattr(sm, "dominated_mutations"):
        for k in rnd.sample(keys, min(len(keys), samples // 4)):
            for desc, h2 in sm.dominated_mutations(hist[k]):
                nm += 1
                if not rows_eq(ref_result(h2), ref_result(hist[k]), eq):
                    errs.append(f"claimed-irrelevant edit changes the output (key {k}): {desc}"); break
    stats["mutations"] = nm
    return errs, stats
