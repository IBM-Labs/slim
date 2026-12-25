Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t6-1 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock (1 restarted run(s) excluded) | exact, 0 | 232.2, 215.6 | 223.9 |  | 2.25 | 154.236 | 223.907 |  | 0 |  |
| floor | n/a, n/a | 99.4, 99.8 | 99.6 |  | 1.00 | 0.001 | 0.001 |  |  |  |
| L = 0 s | exact-admitted, 7163923 | 206.9, 197.6 | 202.2 | 1.07x | 2.03 | 0.582 | 0.816 |  | 48 | 2015-01-10 (202116) |
| L = 0 s (periodic watermark) | exact-admitted, 2564613 | 132.8, 150.6 | 141.7 | 1.52x | 1.42 | 0.550 | 0.811 | 14075462, 15550562 | 48 | 2015-01-01 (95665) |
| L = 60 s | exact-admitted, 7973329 | 211.0, 205.4 | 208.2 | 1.04x | 2.09 | 0.353 | 0.620 |  | 48 | 2015-02-06 (216806) |
| L = 600 s | exact-admitted, 3124374 | 178.4, 173.6 | 176.0 | 1.22x | 1.77 | 0.831 | 1.194 |  | 48 | 2015-02-13 (94378) |
| L = 3600 s | exact-admitted, 39659 | 101.7, 96.2 | 99.0 | 2.18x | 0.99 | 0.831 | 1.122 | 331305, 325801 | 48 | 2015-02-13 (2979) |
| L = 86400 s | exact-admitted, 53 | 87.9, 99.1 | 93.5 | 2.31x | 0.94 | 5.244 | 8.162 | 448, 450 | 13 | 2015-01-17 (26) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: stock L=None: FAILED 
