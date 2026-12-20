# REFORGE benchmark report (full)

| Item | Value |
|---|---|
| Commit | v0.7.0 (`02c7a4b90f31`), working tree DIRTY |
| Started (UTC) | 2026-12-18T20:53:40+00:00 |
| Compiler / build | c++ (Ubuntu 15.2.0-16ubuntu1) 15.2.0 / Release |
| Kernel | 6.18.58.1-microsoft-standard-WSL2 |
| CPU | AMD Ryzen 9 7900X 12-Core Processor, 24 logical |
| Process affinity | 24 CPUs permitted |
| Two-CPU subset | CPUs [0, 2], share a physical core: no (per sysfs) |
| Load average at start | 0.09 0.19 0.21 |
| Measured repetitions | 3/5/7 (per case) (1 unreported warmup each) |

Wall times are median ms with (min-max) over the repetitions of one invocation.

All cases ran to completion; every case and equivalent-workload checksum agrees.

Checksum agreement: A-light: yes, A-compute: yes, B-64: yes, B-1024: yes, B-4096: yes, C: yes, D: yes, E: yes, F: yes, T-light: yes, T-compute: yes, T-data: yes, T-mem: yes

## A. Process recycling, light tasks

| Model | Wall ms | Processes created | Checksum |
|---|---|---|---|
| light, sequential | 0.06 (0.06-0.06) | 0 | 1d1227c1c1963112 |
| light, fork | 99.25 (97.30-109.50) | 1,000 | 1d1227c1c1963112 |
| light, exec | 135.63 (133.92-143.23) | 1,000 | 1d1227c1c1963112 |
| light, pool | 15.94 (15.80-16.31) | 8 | 1d1227c1c1963112 |
| light, threads | 28.09 (14.32-33.25) | 0 | 1d1227c1c1963112 |

Processes created: fork/exec one per task, pool one per worker, threads none.

## A. Process recycling, compute tasks

| Model | Wall ms | Processes created | Checksum |
|---|---|---|---|
| compute, sequential | 986.04 (981.07-994.46) | 0 | 1fa611dffc22b1ed |
| compute, fork | 135.38 (134.46-137.19) | 200 | 1fa611dffc22b1ed |
| compute, exec | 153.18 (151.61-156.16) | 200 | 1fa611dffc22b1ed |
| compute, pool | 128.28 (126.87-129.44) | 8 | 1fa611dffc22b1ed |
| compute, threads | 126.37 (124.08-126.89) | 0 | 1fa611dffc22b1ed |

Compute tasks do real work, so process startup is a smaller share of the time.

## B. Shared-memory IPC (data tasks, pool vs shm)

| Case | Wall ms | Socket payload MiB | Shm payload MiB | Checksum |
|---|---|---|---|---|
| 64 KiB, pool | 5.55 (5.40-6.32) | 12.5 | 0.0 | d32e58c7637db85f |
| 64 KiB, shm | 3.88 (3.81-4.03) | 0.0 | 12.5 | d32e58c7637db85f |
| 1024 KiB, pool | 38.42 (36.25-39.30) | 200.0 | 0.0 | 8977df40543792a8 |
| 1024 KiB, shm | 12.97 (12.76-13.30) | 0.0 | 200.0 | 8977df40543792a8 |
| 4096 KiB, pool | 135.26 (125.61-173.72) | 800.0 | 0.0 | 4350bbbc5cddd426 |
| 4096 KiB, shm | 49.83 (45.01-59.00) | 0.0 | 800.0 | 4350bbbc5cddd426 |

## C. Worker adaptation (identical staged arrivals)

| Case | Wall ms (includes waiting) | Mean workers | Peak workers | Processes created |
|---|---|---|---|---|
| fixed | 2312.29 (2311.14-2315.78) | 8.00 | 8 | 8 |
| adaptive | 2334.08 (2330.45-2336.03) | 3.75 | 8 | 18 |

## C. Latency (separate instrumented runs, from each task's arrival)

| Case | Mean ms | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|
| fixed, latency run | 157.8 | 159.6 | 297.5 | 310.0 |
| adaptive, latency run | 178.1 | 176.4 | 319.1 | 331.3 |

## D. Arena reuse (equal workers)

| Case | Wall ms | Worker minor faults | Worker CPU ms | Checksum |
|---|---|---|---|---|
| shm (malloc per task) | 158.69 (156.11-161.36) | 409,680 | 608.8 | e43765d0bd518cdc |
| adaptive, retain (arena) | 59.04 (58.14-61.18) | 4,188 | 218.1 | e43765d0bd518cdc |

## E. Reclamation (variable-size tasks)

| Policy | Wall ms | Worker minor faults | madvise calls | KiB advised | Est. arena KiB resident at end | Checksum |
|---|---|---|---|---|---|---|
| retain | 21.16 (20.53-21.35) | 4,188 | 0 | 0 | 16,384 | fe67b3f7ee2e1038 |
| immediate | 49.03 (47.00-49.72) | 112,096 | 400 | 448,000 | 0 | fe67b3f7ee2e1038 |
| adaptive | 22.58 (20.85-25.09) | 4,204 | 4 | 15,872 | 512 | fe67b3f7ee2e1038 |

## E. Sampled peak memory (separate runs; sampled, 1 ms)

| Policy | Peak RSS MiB | Peak PSS MiB |
|---|---|---|
| retain, memory-sampled run | 25.1 | 17.0 |
| immediate, memory-sampled run | 24.1 | 16.1 |
| adaptive, memory-sampled run | 25.6 | 17.1 |

Reclamation does not lower the sampled peak: a running task's working set is resident.

## E. Reclamation demo: worker RSS (MiB) at four checkpoints, median over runs

| Policy | After burst | After small tasks | After idle | After 2nd burst | madvise | Advised MiB | Minor faults |
|---|---|---|---|---|---|---|---|
| retain | 17.2 | 17.2 | 17.2 | 17.2 | 0 | 0.0 | 4,127 |
| immediate | 1.2 | 1.2 | 1.2 | 1.2 | 23 | 194.8 | 49,887 |
| adaptive | 17.3 | 1.8 | 1.6 | 17.6 | 2 | 16.0 | 8,230 |

3 run(s). RSS is observed from /proc by the worker itself; advised MiB is what madvise was asked to drop, not freed memory.

## F. Recovery (not a speed experiment)

| Case | Wall ms | Failures | Retried | Replacements | Checksum |
|---|---|---|---|---|---|
| recover, no fault | 57.01 (56.17-58.36) | 0 | 0 | 0 | 53e462635a9af7e3 |
| recover, crash in one task | 56.77 (56.32-57.95) | 1 | 1 | 1 | 53e462635a9af7e3 |

## F. Recovery demo (first run)

| Scenario | Checksum | Processes | Retries | Replacements | Checks ok / failed |
|---|---|---|---|---|---|
| 1. reference: 48 tasks, 4 adaptive workers, no fault | 9fd63aac3f629aea | 4 | 0 | 0 | 0 / 0 |
| 2. worker crashes (SIGSEGV) during task 17, once | 9fd63aac3f629aea | 5 | 1 | 1 | 5 / 0 |
| 3. worker hangs in task 17 past the 1 s timeout, once | 9fd63aac3f629aea | 5 | 1 | 1 | 5 / 0 |
| 4. task 17 crashes on every attempt, retry limit 2 | task 17 failed 3 times (retry limit 2): worker killed by signal 11 | n/a | 0 | 0 | 3 / 0 |

3 run(s); checksums above are equal for the reference and recovered runs; the exhausted case ends with a bounded error.

## T. Two permitted CPUs

| Case | Wall ms | Processes created | Worker minor faults | Checksum |
|---|---|---|---|---|
| light, fork | 102.18 (96.16-115.32) | 1,000 | 17,014 | 1d1227c1c1963112 |
| light, exec | 437.21 (427.11-447.33) | 1,000 | 154,170 | 1d1227c1c1963112 |
| light, pool | 14.46 (14.07-17.17) | 2 | 38 | 1d1227c1c1963112 |
| light, threads | 0.34 (0.32-0.38) | 0 | 0 | 1d1227c1c1963112 |
| compute, fork | 574.57 (567.82-580.46) | 200 | 3,000 | 1fa611dffc22b1ed |
| compute, pool | 501.89 (494.03-522.67) | 2 | 36 | 1fa611dffc22b1ed |
| compute, threads | 504.45 (490.45-513.33) | 0 | 0 | 1fa611dffc22b1ed |
| 1 MiB data, pool | 38.82 (38.34-40.65) | 2 | 558 | 8977df40543792a8 |
| 1 MiB data, shm | 22.19 (20.84-25.48) | 2 | 66 | 8977df40543792a8 |
| memory, shm | 151.31 (148.56-153.18) | 2 | 204,836 | 4350bbbc5cddd426 |
| memory, adaptive retain | 56.30 (55.44-70.69) | 2 | 2,100 | 4350bbbc5cddd426 |
| memory, adaptive, 64 MiB advisory budget | 57.65 (56.79-58.51) | 2 | 2,104 | 4350bbbc5cddd426 |

CPU affinity limits CPU availability only; it does not reproduce the speed of an old processor. The 64 MiB memory budget is advisory, not kernel-enforced.

## Charts

- [A_light.svg](charts/A_light.svg)
- [A_compute.svg](charts/A_compute.svg)
- [B_ipc.svg](charts/B_ipc.svg)
- [C_workers.svg](charts/C_workers.svg)
- [C_latency.svg](charts/C_latency.svg)
- [D_arena.svg](charts/D_arena.svg)
- [E_reclaim_time.svg](charts/E_reclaim_time.svg)
- [E_reclaim_rss.svg](charts/E_reclaim_rss.svg)
