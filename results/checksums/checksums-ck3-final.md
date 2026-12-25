| Query | SLIM run | rows | hash | stock (check-stock) rows | hash | verdict | note |
|---|---|---|---|---|---|---|---|
| q4 | agent-slim1s-q4-1205-075257 | 5 | 8c7155172d37d6ba | 5 | cce38464aaa3e5a7 | DIFFERS |  |
| q4 | agent-slim2s-q4-1205-075352 | 5 | 8c7155172d37d6ba | 5 | cce38464aaa3e5a7 | DIFFERS |  |
| q9 | agent-slim1s-q9-1205-081304 | 11197756 | ced7bff96e762006 | 11197756 | ced7bff96e762006 | equal |  |
| q9 | agent-slim2s-q9-1205-081418 | 11197756 | ced7bff96e762006 | 11197756 | ced7bff96e762006 | equal |  |
| q15 | agent-slim1s-q15-1205-081932 | 1 | 00aad1c90ea05602 | 1 | 00aad1c90ea05602 | equal |  |
| q15 | agent-slim2s-q15-1205-082028 | 1 | 00aad1c90ea05602 | 1 | 00aad1c90ea05602 | equal |  |
| q16 | agent-slim1s-q16-1205-083455 | 10004 | 4434caf56dfb5883 | 10004 | 4434caf56dfb5883 | equal |  |
| q16 | agent-slim2s-q16-1205-083557 | 10004 | 4434caf56dfb5883 | 10004 | 4434caf56dfb5883 | equal |  |
| q17 | agent-slim1s-q17-1205-083949 | 11994542 | 4cbe4a15644d5861 | 11994542 | 4cbe4a15644d5861 | equal |  |
| q17 | agent-slim2s-q17-1205-084048 | 11994542 | 4cbe4a15644d5861 | 11994542 | 4cbe4a15644d5861 | equal |  |
| q20 | agent-slim1s-q20-1205-085544 | 36663176 | cb66ce5c1c31b4f3 | 36663176 | cb66ce5c1c31b4f3 | equal |  |
| q20 | agent-slim2s-q20-1205-085656 | 36663176 | cb66ce5c1c31b4f3 | 36663176 | cb66ce5c1c31b4f3 | equal |  |

- q4: same hash as the main runs' q4 jobs on ck2 (8c7155172d37d6ba), which equal stock value for value (investigations/q4-names): the DIFFERS is the name-seeded row hash.
- Every changed job (q4 q9 q20 both attempts, q15-1 kept, q16-2, q17-1; with the unchanged attempts) gives stock's output on the measured run.
