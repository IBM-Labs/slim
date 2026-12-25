Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t6-2 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock (1 restarted run(s) excluded) | exact, 0 | 210.7, 221.4 | 216.1 |  | 2.14 | 161.517 | 233.046 |  | 0 |  |
| floor | n/a, n/a | 111.3, 90.6 | 100.9 |  | 1.00 | 0.001 | 0.001 |  |  |  |
| L = 0 s | exact-admitted, 7095687 | 166.4, 166.0 | 166.2 | 1.33x | 1.65 | 1.786 | 2.254 |  | 48 | 2015-01-31 (186715) |
| L = 0 s (periodic watermark) (1 restarted run(s) excluded) | exact-admitted, 2218088 | 126.3, 128.7 | 127.5 | 1.73x | 1.26 | 1.320 | 2.272 | 12345974, 12315255 | 48 | 2015-01-01 (79296) |
| L = 60 s (1 restarted run(s) excluded) | exact-admitted, 6275644 | 170.5, 170.6 | 170.6 | 1.29x | 1.69 | 1.365 | 2.121 |  | 48 | 2015-01-10 (173597) |
| L = 600 s | exact-admitted, 3222996 | 146.8, 145.6 | 146.2 | 1.51x | 1.45 | 1.804 | 2.286 |  | 48 | 2015-02-12 (99471) |
| L = 3600 s | exact-admitted, 40002 | 94.0, 97.0 | 95.5 | 2.31x | 0.95 | 1.522 | 2.415 | 310578, 323495 | 48 | 2015-02-13 (3038) |
| L = 86400 s | exact-admitted, 53 | 115.4, 111.7 | 113.6 | 1.94x | 1.12 | 2.434 | 4.205 | 448, 447 | 13 | 2015-01-17 (26) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: stock L=None: FAILED ; job L=60: FAILED ; job L=0p: FAILED 
