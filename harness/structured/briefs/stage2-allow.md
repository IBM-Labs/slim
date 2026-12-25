## This run: a restricted grammar

In this run, the templates available are __AVAILABLE__.
__EXCLUDED__ not available, for either use: the check rejects such an invariant as it rejects an ungrammatical one.
Stages 3-5 may rely only on the correctness invariants this stage accepts. This stage's check is
`python3 ~/work/checks/stage2_allow.py __ALLOW__ ~/work ~/work/data`: the restriction, then `stage_check.py 2` (the
profiler) as usual.
