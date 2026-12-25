Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t5-1 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock | exact, 0 | 125.5, 130.3 | 127.9 |  | 1.06 | 7.512 | 11.193 |  | 0 |  |
| floor (1 restarted run(s) excluded) | n/a, n/a | 120.8, 111.6 | 116.2 |  | 0.96 | 0.001 | 0.001 |  |  |  |
| L = 0 s (1 restarted run(s) excluded) | exact-admitted, 1 | 95.5, 99.9 | 97.7 | 1.31x | 0.81 | 3.502 | 5.377 | 241, 240 | 1 | 2015-01-08 (1) |
| L = 0 s (periodic watermark) | exact-admitted, 1 | 89.4, 87.6 | 88.5 | 1.45x | 0.73 | 3.447 | 5.220 | 240, 240 | 1 | 2015-01-08 (1) |
| L = 60 s | exact-admitted, 1 | 91.3, 87.3 | 89.3 | 1.43x | 0.74 | 3.821 | 5.056 | 240, 240 | 1 | 2015-01-08 (1) |
| L = 600 s | exact-admitted, 1 | 102.0, 90.5 | 96.2 | 1.33x | 0.80 | 3.832 | 5.101 | 241, 241 | 1 | 2015-01-08 (1) |
| L = 3600 s | exact-admitted, 1 | 87.9, 107.9 | 97.9 | 1.31x | 0.81 | 3.922 | 5.195 | 240, 241 | 1 | 2015-01-08 (1) |
| L = 86400 s (1 restarted run(s) excluded) | exact-admitted, 1 | 97.1, 87.3 | 92.2 | 1.39x | 0.76 | 3.694 | 5.209 | 203, 204 | 1 | 2015-01-08 (1) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: floor L=None: FAILED ; job L=0: FAILED ; job L=86400: FAILED 
