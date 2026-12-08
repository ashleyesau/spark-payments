# EXP-019: Full 1M pass-1 validation

Date: 2026-12-08
Source checkpoint: 0e73a75
Environment: 2017 MacBook Air, 8 GiB RAM
Spark: 3.5.10, local[2], 1600m driver
Python: pinned V1, two workers

## Internal elapsed seconds

| Run | Python | Scala/Spark |
| --- | ---: | ---: |
| 1 | 135.838 | 53.852 |
| 2 | 139.658 | 63.723 |
| 3 | 136.825 | 55.159 |
| Median | 136.825 | 55.159 |

## Findings

- Median elapsed reduction: 59.69%.
- Speedup: 2.48x.
- Median external elapsed: 141.35s vs 63.95s.
- Median process CPU: 142.58s vs 140.86s.
- Spark median peak RSS: 4.27x Python.
- All six runs achieved exact summary and digest parity.
- All three Spark applications had 32 successful tasks.
- Zero shuffle and execution spill.
- Final available disk: 13 GiB.
- Final system swap used: 188.75 MiB.

## Limitations

Local synthetic CDC validation workload only.
No production-scale or full-pipeline performance claim.
The cause of repeat 2 slowdown remains unisolated.

## Next

Repeat the 200K incremental validation comparison.
Assess transformation repeat feasibility separately.
EXP-019 and Phase 07 remain open.
