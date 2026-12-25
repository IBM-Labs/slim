#!/usr/bin/env python3
"""usage: profile_report.py PROFILE.collapsed"""
import collections, re, sys

stacks = []
for line in open(sys.argv[1]):
    s, n = line.rsplit(" ", 1)
    stacks.append((s.split(";"), int(n)))
total = sum(n for _, n in stacks) or 1

def pct(n):
    return f"{100 * n / total:5.1f}%"

def short(f):
    f = re.sub(r"_\[[jik]\]$", "", f)
    parts = f.split("/")
    return "/".join(parts[-2:]) if len(parts) > 2 else f

def group(frames):
    t = frames[0]
    j = " ".join(frames[:6])
    if "GC" in t or "G1" in j or "VMThread" in j or "CompileBroker" in j or "C2Compiler" in j:
        return "JVM (GC, JIT)"
    if "rocksdb" in j.lower() and "Thread.run" not in t:
        return "RocksDB background (compaction, flush)"
    if "Thread.run" in t:
        if any("AsyncCheckpointRunnable" in f or "snapshot" in f.lower() for f in frames):
            return "Flink: checkpoint"
        if any("StreamTask" in f or "MailboxProcessor" in f for f in frames):
            return "Flink task threads (your operators, state access, serialization)"
        return "other Java threads"
    return "native / other"

print(f"samples: {total} (1 ms each, across all TaskManager threads)\n")
g = collections.Counter()
for fr, n in stacks:
    g[group(fr)] += n
print("== By thread group")
for k, v in g.most_common():
    print(f"  {pct(v)}  {k}")

leaf = collections.Counter()
for fr, n in stacks:
    leaf[short(fr[-1])] += n
print("\n== Top self frames (where the CPU actually is)")
for k, v in leaf.most_common(25):
    print(f"  {pct(v)}  {k}")

def inclusive(pred):
    c = collections.Counter()
    for fr, n in stacks:
        for f in set(fr):
            if pred(f):
                c[short(f)] += n
    return c

print("\n== Inclusive time in your code (exp2/candidate)")
for k, v in inclusive(lambda f: "exp2/candidate" in f).most_common(20):
    print(f"  {pct(v)}  {k}")
print("\n== Inclusive time in state access / serialization")
pat = re.compile(r"RocksDB|rocksdb|HeapMapState|HeapValueState|HeapListState|StateTable|Serializer|serialize|deserialize|"
                 r"KeyGroupRangeAssignment|setCurrentKey|RecordWriter|BinaryRowData|GenericRowData")
for k, v in inclusive(lambda f: bool(pat.search(f))).most_common(20):
    print(f"  {pct(v)}  {k}")
print("\n== Top 25 stacks (leaf last, at most 12 frames)")
for fr, n in sorted(stacks, key=lambda x: -x[1])[:25]:
    print(f"  {pct(n)}  " + " > ".join(short(f) for f in fr[-12:]))
