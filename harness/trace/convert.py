#!/usr/bin/env python3
import heapq, json, sys
import datetime

E = datetime.datetime(1970, 1, 1)

def ts(m):
    d = E + datetime.timedelta(milliseconds=m); s = d.strftime("%Y-%m-%d %H:%M:%S"); f = f"{m % 1000:03d}".rstrip("0")
    return s + ("." + f if f else "")

def month(src, out, first):
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(src, columns=["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
                                    "passenger_count", "trip_distance", "fare_amount", "total_amount"])
    pu = t["tpep_pickup_datetime"].cast(pa.timestamp("ms")).cast(pa.int64()).to_pylist()
    do = t["tpep_dropoff_datetime"].cast(pa.timestamp("ms")).cast(pa.int64()).to_pylist()
    c = {k: t[k].to_pylist() for k in ["PULocationID", "DOLocationID", "passenger_count", "trip_distance", "fare_amount", "total_amount"]}
    keys = []
    for i in range(len(pu)):
        keys.append((pu[i], first + i, 0, i)); keys.append((do[i], first + i, 1, i))
    keys.sort()
    with open(out, "w") as o:
        for tm, trip, kind, i in keys:
            if kind == 0:
                e = {"event_type": 0, "pickup": {"trip": trip, "pu_zone": c["PULocationID"][i], "passengers": c["passenger_count"][i] or 0,
                                                  "dateTime": ts(tm)}, "dropoff": None}
            else:
                e = {"event_type": 1, "pickup": None, "dropoff": {"trip": trip, "do_zone": c["DOLocationID"][i],
                     "distance": round((c["trip_distance"][i] or 0) * 100), "fare": round((c["fare_amount"][i] or 0) * 100),
                     "total": round((c["total_amount"][i] or 0) * 100), "dateTime": ts(tm)}}
            o.write(f"{tm + 10**13:015d}\t{trip:012d}\t{kind}\t{json.dumps(e, separators=(',', ':'))}\n")
    print(len(pu))

def month_lean(src, out, first, chunk=1 << 20):
    import numpy as np, pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(src, columns=["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
                                    "passenger_count", "trip_distance", "fare_amount", "total_amount"])
    col = lambda k, fill: t[k].fill_null(fill).to_numpy() if t[k].null_count else t[k].to_numpy()
    pu = t["tpep_pickup_datetime"].cast(pa.timestamp("ms")).cast(pa.int64()).to_numpy()
    do = t["tpep_dropoff_datetime"].cast(pa.timestamp("ms")).cast(pa.int64()).to_numpy()
    zones = {k: (t[k].to_numpy(zero_copy_only=False), t[k].is_null().to_numpy(zero_copy_only=False)) for k in ("PULocationID", "DOLocationID")}
    pas = col("passenger_count", 0)
    cents = {k: np.rint(col(k, 0.0) * 100).astype(np.int64) for k in ("trip_distance", "fare_amount", "total_amount")}
    n = len(pu); del t
    times = np.concatenate([pu, do]); trips = np.concatenate([np.arange(n, dtype=np.int64)] * 2) + first
    kinds = np.concatenate([np.zeros(n, np.int8), np.ones(n, np.int8)])
    order = np.lexsort((kinds, trips, times)); del trips
    lo, hi = -30610224000000, 253402300800000
    zone = lambda k, rows: [None if z else int(v) for v, z in zip(zones[k][0][rows].tolist(), zones[k][1][rows].tolist())] \
        if zones[k][1].any() else zones[k][0][rows].tolist()
    with open(out, "w", buffering=1 << 22) as o:
        for a in range(0, 2 * n, chunk):
            idx = order[a:a + chunk]; tm = times[idx]; kd = kinds[idx]; rows = np.where(kd == 0, idx, idx - n)
            txt = np.char.replace(np.datetime_as_string(tm.astype("datetime64[ms]").astype("datetime64[s]"), unit="s"), "T", " ").tolist()
            odd = np.nonzero((tm % 1000 != 0) | (tm < lo) | (tm >= hi))[0].tolist()
            for j in odd:
                txt[j] = ts(int(tm[j]))
            tml, kdl, rl = tm.tolist(), kd.tolist(), rows.tolist()
            puz, doz, pa_, di, fa, to = (zone("PULocationID", rows), zone("DOLocationID", rows), pas[rows].tolist(),
                                         cents["trip_distance"][rows].tolist(), cents["fare_amount"][rows].tolist(),
                                         cents["total_amount"][rows].tolist())
            buf = []
            for j in range(len(tml)):
                trip = first + rl[j]
                if kdl[j] == 0:
                    z = "null" if puz[j] is None else puz[j]
                    e = f'{{"event_type":0,"pickup":{{"trip":{trip},"pu_zone":{z},"passengers":{pa_[j] or 0},"dateTime":"{txt[j]}"}},"dropoff":null}}'
                else:
                    z = "null" if doz[j] is None else doz[j]
                    e = (f'{{"event_type":1,"pickup":null,"dropoff":{{"trip":{trip},"do_zone":{z},"distance":{di[j]},'
                         f'"fare":{fa[j]},"total":{to[j]},"dateTime":"{txt[j]}"}}}}')
                buf.append(f"{tml[j] + 10**13:015d}\t{trip:012d}\t{kdl[j]}\t{e}\n")
            o.write("".join(buf))
    print(n)

def merge(out, parts, ins):
    fs = [open(f) for f in ins]
    with open(out, "w") as o:
        for k, line in enumerate(heapq.merge(*fs)):
            o.write(f"{k % parts}\t{line.split(chr(9), 3)[3]}")

def sample(src, n, chunks, k, out):
    size = n // chunks; want = set()
    for c in range(chunks):
        a = c * size; want.update(range(a, a + k)); want.update(range(a + size - k, a + size))
    with open(src) as f, open(out, "w") as o:
        heads, tails = [[] for _ in range(chunks)], [[] for _ in range(chunks)]
        for i, line in enumerate(f):
            if i >= n: break
            if i in want:
                c = i // size; (heads if i - c * size < k else tails)[c].append(f"{c}\t{line.split(chr(9), 1)[1]}")
        for c in range(chunks): o.writelines(heads[c])
        for c in range(chunks): o.writelines(tails[c])

if __name__ == "__main__":
    a = sys.argv[1:]
    if a[0] == "month": month(a[1], a[2], int(a[3]))
    elif a[0] == "month-lean": month_lean(a[1], a[2], int(a[3]))
    elif a[0] == "merge": merge(a[1], int(a[2]), a[3:])
    elif a[0] == "sample": sample(a[1], int(a[2]), int(a[3]), int(a[4]), a[5])
