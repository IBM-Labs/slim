Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t4-1 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock (1 restarted run(s) excluded) | exact, 0 | 116.7, 133.3 | 125.0 |  | 1.05 | 0.730 | 1.008 |  | 0 |  |
| floor | n/a, n/a | 119.3, 117.8 | 118.5 |  | 1.00 | 0.001 | 0.001 |  |  |  |
| L = 0 s | exact-admitted, 64326 | 98.7, 87.0 | 92.8 | 1.30x | 0.78 | 0.176 | 0.245 | 454724, 418270 | 47 | 2015-02-07 (3162) |
| L = 0 s (periodic watermark) | exact-admitted, 22689 | 91.8, 73.1 | 82.4 | 1.47x | 0.70 | 0.180 | 0.244 | 158876, 144091 | 47 | 2015-01-31 (1970) |
| L = 60 s | exact-admitted, 61062 | 86.3, 86.8 | 86.5 | 1.40x | 0.73 | 0.174 | 0.272 | 378867, 401901 | 47 | 2015-02-07 (3800) |
| L = 600 s (1 restarted run(s) excluded) | exact-admitted, 29461 | 85.7, 104.9 | 95.3 | 1.27x | 0.80 | 0.175 | 0.271 | 190476, 210216 | 47 | 2015-02-13 (1590) |
| L = 3600 s | exact-admitted, 10442 | 87.8, 96.7 | 92.2 | 1.31x | 0.78 | 0.176 | 0.268 | 65440, 66311 | 47 | 2015-01-17 (361) |
| L = 86400 s | exact-admitted, 49 | 92.9, 98.2 | 95.6 | 1.27x | 0.81 | 0.196 | 0.315 | 417, 418 | 12 | 2015-01-17 (26) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: stock L=None: FAILED ; job L=600: FAILED 
