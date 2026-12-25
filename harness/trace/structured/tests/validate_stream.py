#!/usr/bin/env python3
"""usage: validate_stream.py DATA_DIR     -> prints a JSON report; exit 1 on any failed check"""
import json, sys
from pathlib import Path
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

D = Path(sys.argv[1]); rep, bad = {}, []
months = [l.split() for l in open(D / "months.txt")]
trips = sum(int(n) for _, _, n in months)
rep["trips"] = trips
t = pq.read_table(D / "yellow_tripdata_2015-01.parquet", columns=["tpep_pickup_datetime", "tpep_dropoff_datetime"])
dur = pc.subtract(t["tpep_dropoff_datetime"].cast(pa.int64()), t["tpep_pickup_datetime"].cast(pa.int64()))
rep["jan_parquet"] = {"negative": pc.sum(pc.less(dur, 0)).as_py(), "over_a_day": pc.sum(pc.greater(dur, 86_400_000_000)).as_py()}
neg_all = 0
for m, _, _ in months:
    t = pq.read_table(D / f"yellow_tripdata_2015-{m}.parquet", columns=["tpep_pickup_datetime", "tpep_dropoff_datetime"])
    neg_all += pc.sum(pc.less(t["tpep_dropoff_datetime"].cast(pa.int64()), t["tpep_pickup_datetime"].cast(pa.int64()))).as_py()
rep["negative_trips_all_months_parquet"] = neg_all
del t, dur
seen_p = np.zeros(trips + 1, np.uint8); seen_d = np.zeros(trips + 1, np.uint8)
t_pick = np.zeros(12_741_035 + 1, np.int64); t_drop = np.zeros(12_741_035 + 1, np.int64)
drop_first = 0; n = 0; last = ("", 0, 0); order_bad = label_bad = 0; first_bad = []
EP = np.datetime64("1970-01-01T00:00:00", "ms")

def msec(s):
    w, _, f = s.partition(".")
    return int((np.datetime64(w.replace(" ", "T"), "ms") - EP).astype(np.int64)) + int((f + "000")[:3])

with open(D / "replay.jsonl") as f:
    for line in f:
        p, j = line.split("\t", 1)
        kind = 0 if j[14] == "0" else 1
        a = j.index('"trip":') + 7; trip = int(j[a:j.index(",", a)])
        b = j.rindex('"dateTime":"') + 12; dt = j[b:j.index('"', b)]
        if int(p) != n % 4:
            label_bad += 1
        key = (dt, trip, kind)
        if key < last:
            order_bad += 1
            if len(first_bad) < 3: first_bad.append([n, last, key])
        last = key
        if kind == 0:
            seen_p[trip] += 1
            if trip <= 12_741_035: t_pick[trip] = msec(dt)
        else:
            seen_d[trip] += 1
            if seen_p[trip] == 0: drop_first += 1
            if trip <= 12_741_035: t_drop[trip] = msec(dt)
        n += 1
rep["events"] = n
rep["order_violations"] = order_bad; rep["first_order_violations"] = first_bad; rep["partition_label_errors"] = label_bad
rep["trips_with_one_pickup_and_one_dropoff"] = int(np.sum((seen_p[1:] == 1) & (seen_d[1:] == 1)))
rep["dropoffs_before_their_pickup_in_stream"] = drop_first
d = t_drop[1:] - t_pick[1:]
rep["jan_stream"] = {"negative": int(np.sum(d < 0)), "over_a_day": int(np.sum(d > 86_400_000)),
                     "duration_ms_p50": int(np.median(d)), "duration_ms_p99": int(np.percentile(d, 99))}
if n != 2 * trips: bad.append(f"events {n} != 2 x {trips} trips")
if order_bad: bad.append(f"{order_bad} order violations")
if label_bad: bad.append(f"{label_bad} partition labels not round-robin over 4")
if drop_first != neg_all: bad.append(f"{drop_first} dropoffs before their pickup in the stream, {neg_all} negative trips")
if rep["trips_with_one_pickup_and_one_dropoff"] != trips: bad.append("not every trip has one pickup and one dropoff")
if rep["jan_stream"]["negative"] != rep["jan_parquet"]["negative"] or rep["jan_stream"]["over_a_day"] != rep["jan_parquet"]["over_a_day"]:
    bad.append("January's exceptions differ between parquet and stream")
def lines(name, k=None):
    with open(D / name) as f:
        for i, l in enumerate(f):
            if k is not None and i >= k: break
            yield l
def same_prefix(name, k):
    m = 0
    for a, b in zip(lines(name), lines("replay.jsonl", k)):
        if a != b: return False
        m += 1
    return m == k and next(iter(lines(name, k + 1)), None) is not None and sum(1 for _ in lines(name)) == k
for name, k in (("gate.jsonl", 5_000_000), ("dev.jsonl", 200_000), ("faultbase-4m.jsonl", 4_000_000)):
    ok = same_prefix(name, k); rep[f"{name}_is_replay_prefix"] = ok
    if not ok: bad.append(f"{name} is not the first {k} events of the replay")
def relabelled(name, src, skip, k):
    m = 0
    for i, (a, b) in enumerate(zip(lines(name), (l for x, l in enumerate(lines(src, skip + k)) if x >= skip))):
        pa_, ja = a.split("\t", 1); pb, jb = b.split("\t", 1)
        if ja != jb or int(pa_) != i % 24: return False
        m += 1
    return m == k and sum(1 for _ in lines(name)) == k
ok = relabelled("gate-p24.jsonl", "gate.jsonl", 0, 5_000_000)
rep["gate-p24_relabels_gate"] = ok; bad += [] if ok else ["gate-p24.jsonl is not gate.jsonl relabelled over 24"]
ok = relabelled("sample-stream.jsonl", "replay.jsonl", 100_000_000, 50_000)
rep["sample-stream_is_events_100M"] = ok; bad += [] if ok else ["sample-stream.jsonl is not events 100 M.. of the replay"]
rep["bench_lines"] = sum(1 for _ in lines("bench.jsonl"))
if rep["bench_lines"] != 8 * 2 * 25_000: bad.append("bench.jsonl does not have 8 x 2 x 25 K lines")
rep["failed"] = bad
print(json.dumps(rep, indent=1))
sys.exit(1 if bad else 0)
