#!/usr/bin/env python3
from pathlib import Path
H = Path(__file__).resolve().parent
NX = H.parents[2] / "opt/nexmark-v2ref/nexmark-flink/src/main/resources/queries"
NX = NX if NX.exists() else H.parents[2] / "opt/nexmark/nexmark-flink/src/main/resources/queries"
GATE = H.parent / "sql"
REUSE = "SET 'pipeline.object-reuse' = 'true';"
HASHMAP = "SET 'state.backend.type' = 'hashmap';"
TTL = "SET 'table.exec.state.ttl' = '60 s';"
INTERVAL = ("WHERE A.id = B.auction AND B.`dateTime` BETWEEN A.`dateTime` AND A.expires",
            "WHERE A.id = B.auction AND B.`dateTime` BETWEEN A.`dateTime` AND A.`dateTime` + INTERVAL '60' SECOND"
            " AND B.`dateTime` <= A.expires")
Q7_OLD = """from bid B
JOIN (
  SELECT MAX(price) AS maxprice, window_end as `dateTime`
  FROM TABLE(
          TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end
) B1
ON B.price = B1.maxprice
WHERE B.`dateTime` BETWEEN B1.`dateTime`  - INTERVAL '10' SECOND AND B1.`dateTime`;"""
Q7_NEW = """FROM (
  SELECT * FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
) B
JOIN (
  SELECT MAX(price) AS maxprice, window_start, window_end
  FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end
) B1
ON B.price = B1.maxprice AND B.window_start = B1.window_start AND B.window_end = B1.window_end;"""
STATEFUL = ["q3", "q4", "q5", "q7", "q8", "q9", "q11", "q12", "q15", "q16", "q17", "q18", "q19", "q20", "q23"]
V = {
  "tuned":   {q: ([REUSE], []) for q in STATEFUL + ["q0", "q1", "q2", "q10", "q14", "q21", "q22"]},
  "heap":    {q: ([REUSE, HASHMAP], []) for q in ["q3", "q5", "q8", "q11", "q12", "q15", "q17"]
              + ["q16", "q4", "q18", "q19", "q7", "q20"]},
  "ttl":     {q: ([TTL], []) for q in ["q3", "q4", "q9", "q15", "q16", "q17", "q18", "q19", "q20", "q23"]},
  "rewrite": {"q4": ([], [INTERVAL]), "q9": ([], [INTERVAL, ("B.`dateTime` AS bid_dateTime", "CAST(B.`dateTime` AS TIMESTAMP(3)) AS bid_dateTime")]),
              "q7": ([], [(Q7_OLD, Q7_NEW)])},
}
for v, qs in V.items():
    (H / v).mkdir(exist_ok=True)
    for q, (sets, reps) in qs.items():
        for src, dst, sink in [(NX / f"{q}.sql", H / v / f"{q}.sql", True), (GATE / f"{q}-kafka.sql", H / v / f"{q}-kafka.sql", False)]:
            s = src.read_text()
            s = s.replace("A.dateTime AS auction_dateTime", "A.`dateTime` AS auction_dateTime")
            if sink:
                s = s.replace("'connector' = 'blackhole'", "'connector' = 'readall'")
            for a, b in reps:
                n = s.count(a) if a in s else s.replace("\r", "").count(a)
                assert n == 1, (v, q, src.name, a[:40], n)
                s = s.replace(a, b)
            dst.write_text("\n".join(sets) + ("\n" if sets else "") + s)
        print(v, q)
