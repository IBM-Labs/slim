# Allowed-lateness sweep, out (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|
| stock | exact, 0 | n/a | n/a |  | n/a | n/a |  | 0 |  |
| L = 0 s | exact-admitted, 10396 | None | n/a |  | n/a | 0.13 | 9179 | 6 | 2015-01-02 (2889) |
| L = 0 s (periodic watermark) | exact-admitted, 1187 | n/a | n/a |  | n/a | n/a |  | 6 | 2015-01-03 (287) |
| L = 60 s | exact-admitted, 9540 | n/a | n/a |  | n/a | n/a |  | 6 | 2015-01-03 (2503) |
| L = 600 s | exact-admitted, 3777 | n/a | n/a |  | n/a | n/a |  | 6 | 2015-01-03 (849) |
| L = 3600 s | exact-admitted, 1362 | n/a | n/a |  | n/a | n/a |  | 6 | 2015-01-01 (350) |
| L = 86400 s | exact, 0 | n/a | n/a |  | n/a | n/a |  | 0 |  |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: job L=0: FINISHED did not reach 200 M events
