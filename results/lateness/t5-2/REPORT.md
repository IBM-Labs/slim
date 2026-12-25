Source watermark alignment: align 600000,10; watermark interval 10 ms (every arm, stock and floor included).

# Allowed-lateness sweep, t5-2 (one VM; harness/lateness/README.md)

| arm | check stream: verdict, set aside | bench: Cores x Time per run (CPU s) | median | gain over stock | x floor | state at 150 M (MB) | state max (MB) | set aside (bench) | days with any | largest day |
|---|---|---|---|---|---|---|---|---|---|---|
| stock | exact, 0 | 134.6, 141.4 | 138.0 |  | 1.30 | 7.490 | 10.943 |  | 0 |  |
| floor (4 restarted run(s) excluded) | n/a, n/a | 103.3 | 103.3 |  | 0.98 | 0.001 | 0.001 |  |  |  |
| L = 0 s | exact-admitted, 1514505 | 123.1, 122.7 | 122.9 | 1.12x | 1.16 | 3.476 | 5.099 | 9431969, 9287866 | 48 | 2015-02-13 (49456) |
| L = 0 s (periodic watermark) (1 restarted run(s) excluded) | exact-admitted, 436583 | 89.6, 88.8 | 89.2 | 1.55x | 0.84 | 3.320 | 4.971 | 2446301, 2230942 | 48 | 2015-01-09 (15851) |
| L = 60 s (1 restarted run(s) excluded) | exact-admitted, 1290011 | 103.6, 120.6 | 112.1 | 1.23x | 1.06 | 3.320 | 5.249 | 7570739, 8302723 | 48 | 2015-02-13 (47301) |
| L = 600 s | exact-admitted, 491618 | 103.3, 114.8 | 109.0 | 1.27x | 1.03 | 3.349 | 5.124 | 3298644, 3587274 | 48 | 2015-02-13 (19878) |
| L = 3600 s (2 restarted run(s) excluded) | exact-admitted, 21822 | 98.9, 96.0 | 97.5 | 1.42x | 0.92 | 3.380 | 5.069 | 147932, 150084 | 48 | 2015-02-13 (1202) |
| L = 86400 s | exact-admitted, 54 | 97.2, 97.3 | 97.2 | 1.42x | 0.92 | 3.654 | 5.546 | 447, 446 | 13 | 2015-01-17 (26) |

Days with any and largest day: from the check stream's run (checks/ARM-set-aside.json, per day of the record); the bench runs' per-day counts are in each run directory's set-aside-per-day.json.

Runs without a metric or not FINISHED: floor L=None: FAILED ; floor L=None: FAILED ; floor L=None: FAILED ; job L=60: FAILED ; job L=3600: FAILED ; job L=0p: FAILED ; job L=3600: FAILED ; floor L=None: FAILED 
