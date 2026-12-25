#!/usr/bin/env python3
"""usage: test_convert.py DATA_DIR [N]"""
import filecmp, subprocess, sys, tempfile, time
from pathlib import Path
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

D = Path(sys.argv[1]); N = int(sys.argv[2]) if len(sys.argv) > 2 else 300_000
C = Path(__file__).resolve().parents[2] / "convert.py"
COLS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "passenger_count",
        "trip_distance", "fare_amount", "total_amount"]
parts = [pq.read_table(D / "yellow_tripdata_2015-01.parquet", columns=COLS).slice(0, N)]
for m in range(1, 10):
    t = pq.read_table(D / f"yellow_tripdata_2015-0{m:d}.parquet", columns=COLS)
    pu, do = t["tpep_pickup_datetime"].cast(pa.int64()), t["tpep_dropoff_datetime"].cast(pa.int64())
    dur = pc.subtract(do, pu)
    tod = pc.or_(pc.or_(pc.less(dur, 0), pc.greater(dur, 86_400_000_000)),
                 pc.or_(pc.less(do, 946_684_800_000_000), pc.greater(do, 4_102_444_800_000_000)))
    money = pc.and_(pc.invert(tod), pc.or_(pc.less(t["fare_amount"], 0), pc.equal(t["trip_distance"], 0)))
    a, b = t.filter(tod), t.filter(money)
    parts += [a, b.slice(0, 10_000)]
    print(f"month {m}: {a.num_rows} trips with odd times (all kept), {b.num_rows} with odd money or distance", flush=True)
    del t
test = pa.concat_tables(parts)
with tempfile.TemporaryDirectory(dir=D) as tmp:
    p = Path(tmp) / "test.parquet"; pq.write_table(test, p)
    out = {}
    for mode in ("month", "month-lean"):
        t0 = time.time()
        r = subprocess.run([sys.executable, str(C), mode, str(p), f"{tmp}/{mode}.sorted", "1000001"], capture_output=True, text=True, check=True)
        out[mode] = (r.stdout.strip(), round(time.time() - t0, 1))
    same = filecmp.cmp(f"{tmp}/month.sorted", f"{tmp}/month-lean.sorted", shallow=False)
    lines = sum(1 for _ in open(f"{tmp}/month.sorted"))
    print(f"trips {test.num_rows}, events {lines}; month: {out['month']}, month-lean: {out['month-lean']}; identical: {same}")
    sys.exit(0 if same else 1)
