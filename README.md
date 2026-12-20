# REACTOR: A Resource-Aware Adaptive Process Recycling and Execution Engine for Linux

A small Linux user-space engine, written in C++23, that runs many short tasks in reusable,
process-isolated workers instead of creating a process per task, and adapts the number of workers
and their memory to demand.

Version 1.0.0. An undergraduate operating systems course project.

## Overview

REACTOR shows, with real Linux system calls and measurements, how process recycling, shared
memory, adaptive sizing, state reset, memory reclamation and fault recovery fit together. It is for
students and instructors studying OS mechanisms, and for anyone who wants a small, readable engine
for **cooperating** workloads that should be isolated in processes (a crash stays in one worker) on
a constrained machine.

It is not a kernel replacement, a general-purpose executable recycler or a security sandbox, and it
does not speed up arbitrary Linux programs.

## Problem and motivation

Running each task in its own process gives isolation: a crash stays in that process, and process
exit reliably returns its memory. The price is paid on every task: creating the process,
initializing it, faulting its memory in again and copying data to and from it. For short tasks this
overhead can be much larger than the work itself.

Keeping processes alive removes much of that cost but raises new questions. How many workers should
exist? What happens to memory a worker no longer needs? How is one task kept from leaking state into
the next? What happens when a long-lived worker crashes or hangs?

## Proposed solution

REACTOR answers these with two major optimizations and four supporting features.

1. **Adaptive process recycling**: persistent workers run many tasks each, so process creation is
   paid once per worker instead of once per task.
2. **Adaptive memory reclamation**: a worker keeps its warm arena while demand lasts and returns
   unused pages with `madvise(MADV_DONTNEED)` after demand falls, without ending the worker.
3. **Resource-aware scaling**: workers are added and retired from demand, CPU affinity and an
   advisory memory budget.
4. **Shared-memory payload transfer**: a task's input is written into a per-worker `memfd` slot
   that the worker maps, so it is not copied through a socket.
5. **Deterministic state reset**: after each task the worker rewinds its arena, closes tracked
   descriptors and restores its signal mask, umask and working directory.
6. **Opt-in fault recovery**: with `--recover`, a crashed or hung worker is killed, reaped and
   replaced, and its task is retried a bounded number of times.

All six apply to the **adaptive** execution model.

## Architecture and execution flow

```mermaid
flowchart LR
    B[Task batch] --> C[Coordinator<br/>single-threaded poll loop]
    P[Scaling policy<br/>demand, CPUs, memory] --> C
    C -- "slot in shared memory + eventfd" --> W1[Worker 1<br/>arena + task context]
    C -- "slot in shared memory + eventfd" --> W2[Worker N<br/>arena + task context]
    W1 -- "result + eventfd" --> C
    W2 -- "result + eventfd" --> C
    C -. "socket lifeline, waitpid" .- W1
    C -. "socket lifeline, waitpid" .- W2
```

1. A caller submits a batch of task descriptors to `reactor::execute()`.
2. In the adaptive model the coordinator selects a worker count and `fork()`s the workers. Each
   worker has a slot in one shared `memfd` mapping, two `eventfd`s and a `socketpair` lifeline.
3. The coordinator keeps one task in flight per worker: it writes the slot, publishes its state
   with release ordering and signals the eventfd. The worker reads it with acquire ordering.
4. The worker runs the task, resets its state, applies its reclamation policy and then publishes
   the result, so a completed task is never reported from a dirty worker.
5. About every 20 ms the policy adds workers when demand lasts, and retires idle ones after 200 ms.
6. If a worker dies or hangs, the socket closes. The coordinator reaps it and, with `--recover`,
   requeues its task and starts a replacement. Otherwise the run fails.

### Execution models

Every model computes the same pure function of the task, so result checksums must match.

| Model | Execution | Result path | Process isolation |
|---|---|---|---|
| `sequential` | coordinator, one task at a time | memory | no |
| `fork` | `fork()` per task | pipe | yes |
| `exec` | `fork()` + `execv()` per task | pipe | yes |
| `pool` | fixed set of reused workers | socket | yes |
| `shm` | the same fixed pool | shared memory | yes |
| `adaptive` | `shm` with a varying number of workers, reset, reclamation, recovery | shared memory | yes |
| `threads` | fixed thread pool | memory | no |

`sequential`, `fork`, `exec` and `threads` are conventional baselines. `pool` and `shm` are the
simpler fixed-size baselines for `adaptive`.

### Policies

**Scaling.** The worker count is the smallest of: available CPUs (from the affinity mask),
`--max-workers`, what the memory budget allows, and the number of pending or running tasks (at
least one). The budget is `MemAvailable` minus a 128 MiB reserve, or the smaller `--memory-budget`.
Each worker's memory is estimated, not measured.

**Reclamation** (`--reclaim`, default `adaptive`). `retain` never returns pages and `immediate`
returns unused pages after every task. `adaptive` returns them when the worker is over its advisory
budget, when recent tasks use at most half of the resident arena, when system memory is short, or
when the worker has been idle (`--reclaim-idle`, default 100 ms). A cooldown that grows after a
premature reclaim prevents repeated returning and faulting back.

### Project layout

| Path | Contents |
|---|---|
| `include/reactor/`, `src/` | Engine library and the `fork`+`exec` worker |
| `benchmarks/` | Benchmark program, metrics and the `/proc` memory sampler |
| `scripts/` | Benchmark suite, demonstration script and live dashboard |
| `tools/` | Capability probe and the three standalone demonstrations |
| `tests/` | Engine tests and dashboard tests |
| `results/20261219-025340-full/` | Reference benchmark run with its raw data |

## System requirements

- Linux x86_64. Developed and tested on WSL2 (kernel 6.18).
- A C++23 compiler (GCC 15.2 used), CMake 3.25 or later and Ninja.
- Python 3 (standard library only, 3.14 used) for the benchmark suite, the live dashboard and the
  dashboard tests. No `pip install` is needed.
- `taskset` for the two-CPU benchmark subset (optional).

No root access and no system setting changes are needed. `./build/reactor_probe` checks that the
required kernel features work on your machine.

## Build

    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build build

In-source builds are rejected. Run the commands below from the repository root.

## Testing

    ./build/reactor_probe                        # 14 capability checks
    ./build/reactor_probe --self-test            # checks the probe's own harness
    ctest --test-dir build --output-on-failure   # 20 tests (19 if Python 3 is not found)

The CTest suite covers the two probe runs, 17 engine test groups and the live dashboard tests.

## Running the engine

    ./build/reactor_bench --model fork     --workload light --tasks 500 --workers 4
    ./build/reactor_bench --model pool     --workload light --tasks 500 --workers 4
    ./build/reactor_bench --model adaptive --workload memory --sizes 40@4096,120@128 \
        --max-workers 4 --recover --fault crash:20 --trace

`--model` is one of the seven models above or `all` (default). `--workload` is `light`, `compute`,
`memory` or `data`, and `--size` counts 64-byte records, iterations, KiB of working memory or KiB
of input respectively. `--help` lists every option and limit. Invalid arguments exit 2; a failed
run exits 1.

### More examples

    ./build/reactor_bench --workload compute --tasks 200 --size 2000000 --workers 8
    taskset -c 0,1 ./build/reactor_bench --workload memory --size 4096 --workers 2
    ./build/reactor_bench --model pool --workload data --size 1024 --tasks 200 --workers 8
    ./build/reactor_bench --model shm  --workload data --size 1024 --tasks 200 --workers 8
    ./build/reactor_bench --model fork --csv > fork.csv

### Adaptive options

| Option | Meaning |
|---|---|
| `--max-workers N` | Most workers it may select (never more than the available CPUs). `--workers` is for the other models |
| `--memory-budget MIB` | Cap on the **estimated** memory of all workers. Obeyed by the policy, not enforced by the kernel |
| `--stages COUNT@MS,...` | Task batches arriving at those times, replacing `--tasks`. Also for `pool` and `shm` |
| `--sizes COUNT@KIB,...` | Memory tasks of different sizes |
| `--reclaim P` | `retain`, `immediate` or `adaptive` |
| `--recover`, `--retries N`, `--timeout S` | Survive failed workers |
| `--fault crash\|hang:TASK[:TIMES]` | Inject a real failure for demonstration; `TIMES` may be `always` |
| `--trace` | Print scaling, reclamation and failure events |

    ./build/reactor_bench --model adaptive --workload compute --size 5000000 \
        --stages 4@0,200@300,4@1500,200@2000 --trace --reps 1
    ./build/reactor_bench --model adaptive --workload memory --size 16384 --tasks 200 \
        --memory-budget 72
    ./build/reactor_bench --model adaptive --reclaim adaptive --workload memory \
        --sizes 100@4096,300@128 --max-workers 4 --trace
    ./build/reactor_bench --model adaptive --workload compute --size 200000 --tasks 400 \
        --max-workers 4 --recover --fault crash:100 --trace
    ./build/reactor_bench --model adaptive --tasks 400 --recover --fault hang:100 --timeout 1

The next command **fails on purpose** (exit 1): the task crashes on every attempt, so the run stops
at the retry limit.

    ./build/reactor_bench --model adaptive --tasks 400 --recover --fault crash:100:always

### Latency and memory measurement

    ./build/reactor_bench --latency --workload compute --tasks 200 --size 2000000 --workers 8
    ./build/reactor_bench --memory --sample-ms 1 --workload memory --size 4096 --workers 8

Time these separately from plain throughput runs. Latency is measured from batch submission until
the coordinator holds the result, so it includes queueing. Memory figures are **sampled peaks** of
RSS and PSS read from `/proc`: short allocations and short-lived children can be missed, aggregate
RSS counts shared pages once per process, and kernel memory is not included.

## Benchmarks

`scripts/run_benchmarks.py` runs the comparison cases, checks exit codes, timeouts and checksum
agreement, and writes a new `results/<time>-<mode>/` directory with the environment, raw output,
`summary.csv`, `report.md` and SVG charts. Existing results are never overwritten.

    python3 scripts/run_benchmarks.py --mode smoke   # seconds, tiny sizes, checks the plumbing
    python3 scripts/run_benchmarks.py --mode full    # about 2 minutes
    python3 scripts/run_benchmarks.py --list         # show every command

`--only A,B,T` runs selected groups, and `--analyze DIR` rebuilds the summary, report and charts
from a run's raw files.

### Reference results

Every number below comes from one saved run,
[results/20261219-025340-full/](results/20261219-025340-full/report.md): Ryzen 9 7900X (24 logical
CPUs), 15 GiB, WSL2 kernel 6.18.58.1, GCC 15.2.0, Release build. They are true only for these
workloads on this machine.

About the saved files: the run was made before this public release, from a development tree with
uncommitted changes, as its metadata records; the commit identifiers there are not part of this
repository. The project was then named REFORGE, so the files use `reforge_*` program names, and the
engine has since gained opt-in telemetry for the dashboard. The only edit to the files is that the
local directory prefix was removed from recorded commands. Run the suite to measure the current
code. `--analyze` on this saved run reproduces `summary.csv` exactly, but because of the old
program names it omits the two demonstration tables and one chart from a rebuilt `report.md`;
analyze a copy to keep the originals.

Times are median wall time in milliseconds over repeated runs.

**Process recycling (8 workers)**

| Model | 1000 light tasks | Processes | 200 compute tasks | Processes |
|---|---|---|---|---|
| sequential | 0.06 | 0 | 986.0 | 0 |
| fork per task | 99.3 | 1000 | 135.4 | 200 |
| fork+exec per task | 135.6 | 1000 | 153.2 | 200 |
| fixed process pool | 15.9 | 8 | 128.3 | 8 |
| threads | 28.1 | 0 | 126.4 | 0 |

On light tasks the pool was 6.2x faster than fork and 8.5x faster than exec. On compute tasks the
work dominates and the pool was only 5% faster than fork. The light-task thread time varied widely
between repetitions (14-33 ms), so no claim is made about it.

**Socket against shared-memory input (200 data tasks, 4 workers)**

| Input per task | `pool` (socket) | `shm` | Ratio |
|---|---|---|---|
| 64 KiB | 5.55 | 3.88 | 1.4x |
| 1 MiB | 38.4 | 13.0 | 3.0x |
| 4 MiB | 135.3 | 49.8 | 2.7x |

**Scaling under bursty arrivals (same arrivals, same limit of 8 workers)**

| | Fixed `shm` | `adaptive` |
|---|---|---|
| Mean workers (time-weighted) | 8.00 | 3.75 |
| Processes created | 8 | 18 |
| Wall time, including scheduled waiting | 2312.3 | 2334.1 |
| Latency p50 / p95 (separate runs) | 159.6 / 297.5 | 176.4 / 319.1 |

Adaptive held 53% fewer workers on average, at the price of about 11% higher median and 7% higher
p95 latency and more process creations. It saves idle workers; it did not make anything faster.

**Arena reuse (400 memory tasks of 4 MiB, 4 workers)**

| | Wall time | Worker minor faults |
|---|---|---|
| `shm`, memory allocated per task | 158.7 | 409,680 |
| `adaptive --reclaim retain`, reused arena | 59.0 | 4,188 |

**Memory reclamation (one worker: large tasks, small tasks, idle, large tasks; RSS in MiB)**

| Policy | After burst | After small tasks | After idle | After 2nd burst | Minor faults |
|---|---|---|---|---|---|
| retain | 17.2 | 17.2 | 17.2 | 17.2 | 4,127 |
| immediate | 1.2 | 1.2 | 1.2 | 1.2 | 49,887 |
| adaptive | 17.3 | 1.8 | 1.6 | 17.6 | 8,230 |

After demand fell, adaptive's resident memory was about 91% below retain's while the worker stayed
alive. This saves idle memory, not peak memory: sampled peaks were about the same for all three.
On 400 variable-size tasks with 4 workers, wall time was 21.2 (retain), 22.6 (adaptive) and 49.0
(immediate).

**Recovery.** A worker crashed by SIGSEGV or hung past its timeout was reaped and replaced, its task
was retried once, and the checksum matched the failure-free run. A task failing on every attempt
ended the run after 3 attempts. Recovery adds resilience, not speed.

## Demonstrations

### Standalone programs

    ./build/reactor_demo            # state reset: one worker, five tasks, without and with reset
    ./build/reactor_reclaim_demo    # memory reclamation: all three policies
    ./build/reactor_recovery_demo   # failure recovery: crash, hang and retry exhaustion

### Guided script

    scripts/demo.sh                 # six short steps, press Enter between them
    scripts/demo.sh --no-pause

It compares recycling with fork-per-task and socket with shared-memory transfer, shows scaling under
changing demand, runs the three programs above and ends with a command that fails on purpose. Use
`--build DIR` for another build directory.

### Live terminal dashboard

The dashboard starts the same executables with an opt-in telemetry socket (`--telemetry-fd`) and
shows real worker PIDs, task progress, scaling, resets, memory returns, failures and recoveries as
they happen, beside a baseline and the measured difference. Nothing is simulated or replayed.

    python3 scripts/live_demo.py                  # all six scenarios, Enter between them
    python3 scripts/live_demo.py --list
    python3 scripts/live_demo.py -s scaling       # or -s 3, or -s recycle,reclaim
    python3 scripts/live_demo.py --plain --no-pause
    python3 scripts/live_demo.py -s scaling --repeat 3

| # | Scenario | Compares |
|---|---|---|
| 1 | `recycle` | fork per task and a persistent pool |
| 2 | `transfer` | socket pool and shared memory |
| 3 | `scaling` | fixed 8 workers and adaptive |
| 4 | `reset` | fresh process, reused worker without reset, and with reset |
| 5 | `reclaim` | retain, immediate and adaptive |
| 6 | `recovery` | failure-free run, crash, hang and retry exhaustion |

Run it from the repository root, or pass `--build DIR`. Each run saves its raw events and results in
`results/live-<time>/`. Times shown on screen include telemetry overhead, so use `--repeat N`
(scenarios 1-3) or the benchmark suite for performance evidence. Ctrl+C stops the engine, restores
the terminal and exits 130.

## Known limitations

- A task is a small descriptor that one of the built-in workloads turns into a 64-bit result.
  REACTOR does not recycle arbitrary executables. A new workload means adding a kind to
  `src/workload.cpp`.
- Tasks must be deterministic and safe to repeat, take scratch memory from the worker's arena,
  register descriptors they want closed and change no other process state. The contract is trusted,
  not enforced. State reset does not cover heap memory, static variables, environment, signal
  handlers, threads or child processes.
- Threads can be faster, especially for tiny tasks. Processes buy isolation, not speed.
- Adaptive scaling trades burst latency and process creation for fewer live workers. Its default
  parameters were not tuned.
- Memory budgets are advisory: the policy obeys them, the kernel does not enforce them.
- Retry execution is at-least-once; each accepted result is counted once. Recovery is opt-in, and
  worker timeouts depend on `SIGALRM`.
- Process isolation contains a crash to one worker; it is not security sandboxing. Workers share the
  coordinator's user, files and shared-memory region.
- Detected CPUs and memory ignore cgroup limits.
- Testing and benchmarks were done on one WSL2 machine only.
- The `exec.limit` test fails when only one CPU is permitted, because it expects two workers to
  overlap.
