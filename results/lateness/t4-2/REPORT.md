Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t4-2 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock | exact, 0 | 124.8, 129.1 | 126.9 |  | 1.06 | 0.719 | 1.000 |  | 0 |  |
| floor | n/a, n/a | 120.0, 120.0 | 120.0 |  | 1.00 | 0.001 | 0.001 |  |  |  |
| L = 0 s (1 restarted run(s) excluded) | exact-admitted, 69992 | 97.8, 95.4 | 96.6 | 1.31x | 0.80 | 0.166 | 0.254 | 438688, 431034 | 47 | 2015-02-07 (3071) |
| L = 0 s (periodic watermark) | exact-admitted, 27067 | 82.8, 85.4 | 84.1 | 1.51x | 0.70 | 0.160 | 0.233 | 152548, 147352 | 47 | 2015-01-31 (1752) |
| L = 60 s (1 restarted run(s) excluded) | exact-admitted, 63058 | 96.6, 96.7 | 96.7 | 1.31x | 0.81 | 0.171 | 0.272 | 386854, 377421 | 47 | 2015-01-30 (3195) |
| L = 600 s | exact-admitted, 28998 | 111.0, 100.6 | 105.8 | 1.20x | 0.88 | 0.173 | 0.256 | 208337, 203742 | 47 | 2015-02-13 (1568) |
| L = 3600 s | exact-admitted, 10382 | 98.3, 93.9 | 96.1 | 1.32x | 0.80 | 0.173 | 0.273 | 65725, 65559 | 47 | 2015-01-17 (362) |
| L = 86400 s | exact-admitted, 49 | 92.0, 91.5 | 91.8 | 1.38x | 0.76 | 0.198 | 0.316 | 417, 417 | 12 | 2015-01-17 (26) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: job L=60: FAILED ; job L=0: FAILED 
