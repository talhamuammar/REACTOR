<div align="center">

# REACTOR

### Resource-Aware Adaptive Process Recycling and Execution Engine for Linux

![C++23](https://img.shields.io/badge/C%2B%2B-23-00599C?logo=cplusplus&logoColor=white)
![Linux x86_64](https://img.shields.io/badge/Linux-x86__64-222222?logo=linux&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-%2B%20Ninja-064F8C?logo=cmake&logoColor=white)
![Python](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)

[Video](#project-video-demonstration) ·
[Features](#features) ·
[Architecture](#how-it-works) ·
[Run it](#run-it-yourself) ·
[Results](#results)

</div>

Running every task in its own process keeps a crash contained, but creating that process again and
again is expensive. **REACTOR** keeps a small set of worker processes alive and reuses them. It adds
workers when work piles up, retires them when things go quiet, cleans each worker between tasks,
gives unused memory back to the kernel and replaces workers that crash or hang.

The result is process isolation with much less per-task overhead for short, repeatable tasks, built
directly on Linux system calls and small enough to read and understand.

## Project Video Demonstration

<!-- VIDEO: replace YOUR_VIDEO_URL with your YouTube or Google Drive link. -->
<!-- THUMBNAIL: optionally replace assets/video-thumbnail.svg with your own image path. -->
<div align="center">
  <a href="YOUR_VIDEO_URL">
    <img src="assets/video-thumbnail.svg" alt="Watch the REACTOR video demonstration" width="720">
  </a>
  <p><em>Click the preview to watch the demonstration.</em></p>
</div>

## Features

| Feature | What it does |
|---|---|
| **Process recycling** | Persistent workers run many tasks, so creation is paid per worker, not per task |
| **Adaptive scaling** | Worker count follows demand, available CPUs and a memory budget |
| **Shared-memory IPC** | Task input goes into a `memfd` slot the worker maps, not through a socket |
| **State reset** | Arena, tracked descriptors, signal mask, umask and working directory are restored after each task |
| **Memory reclamation** | Unused arena pages are returned with `madvise` while the worker stays alive |
| **Crash and timeout recovery** | Failed workers are reaped and replaced, and their task is retried a limited number of times |
| **Live dashboard** | Shows real worker PIDs, scaling, memory and recovery in the terminal |
| **Reproducible benchmarks** | One script runs the comparisons and saves raw data, a report and charts |

## How it works

```mermaid
flowchart LR
    T([Tasks]) --> C[Coordinator]
    S[Scaling policy<br/>demand · CPUs · memory] --> C
    C -->|task in shared memory + eventfd| W

    subgraph W[Worker processes]
        direction TB
        R[Run task] --> X[Reset state] --> M[Reclaim memory if useful]
    end

    W -->|result + eventfd| C
    W -.->|crash or hang detected| F[Reap, replace, retry]
    F -.-> C
```

The coordinator is a single-threaded `poll()` loop with one task in flight per worker. Data is
handed over through shared memory with acquire/release ordering, and `eventfd` wakes the other
side. A socket per worker acts as a lifeline: if it closes, the worker is gone. Recovery is opt-in
with `--recover`.

The same workloads can also run sequentially, with `fork`, with `fork`+`exec`, on a fixed process
pool (socket or shared memory) or on threads, so every optimization has a baseline to compare with.

## Technical skills demonstrated

| Skill | How it is applied in REACTOR |
|---|---|
| **Modern C++ (C++23)** | RAII ownership of descriptors and mappings, `std::expected` for errors, `std::jthread` |
| **Linux system programming** | `fork`, `execv`, `waitpid`, `poll`, `eventfd`, `socketpair`, `memfd_create`, `mmap`, `madvise` |
| **Operating systems concepts** | Process isolation, virtual memory, page faults, CPU affinity, signals |
| **Process lifecycle management** | Spawning, supervising, retiring and replacing workers, with every child reaped |
| **IPC and shared memory** | Per-worker slots in a shared mapping, published with atomic acquire/release |
| **Concurrency and parallelism** | Multi-process workers and a thread-pool baseline |
| **Adaptive resource management** | Scaling with hysteresis and demand-based memory reclamation policies |
| **Fault tolerance** | Crash, timeout and broken-channel detection with bounded retries |
| **Performance benchmarking** | Controlled comparisons, result checksums, latency and `/proc` memory sampling |
| **Python scripting** | Terminal dashboard and benchmark runner using only the standard library |
| **Build and test automation** | CMake, Ninja and CTest, with C++ and Python tests against real processes |

## Run it yourself

### Requirements

- **Linux x86_64**, either native or Windows through WSL2. macOS and native Windows are not supported.
- **GCC 14 or newer**, **CMake 3.25 or newer** and **Ninja**.
- **Python 3** for the dashboard, benchmark suite and dashboard tests. No `pip` packages.

### 1. Windows only: set up WSL2

In PowerShell, run as Administrator:

```powershell
wsl --install -d Ubuntu-24.04
```

Restart if asked, open **Ubuntu** and continue below inside it. Keep the project in your Linux home
folder rather than under `/mnt/c`, where builds are slow. WSL1 is not supported, and benchmark
numbers inside WSL2 reflect a virtual machine with its own CPU and memory limits.

### 2. Install dependencies (Ubuntu 24.04 or newer, Debian 13 or newer)

```bash
sudo apt update
sudo apt install -y g++-14 cmake ninja-build python3 git unzip
```

Older releases such as Ubuntu 22.04 and Debian 12 do not provide a new enough toolchain by default.

### 3. Download the project

**With Git:**

```bash
git clone https://github.com/talhamuammar/REACTOR.git
cd REACTOR
```

**Or as a ZIP:** on GitHub choose **Code → Download ZIP**, or:

```bash
sudo apt install -y wget
wget https://github.com/talhamuammar/REACTOR/archive/refs/heads/main.zip
unzip main.zip
cd REACTOR-main
```

With WSL2, a ZIP downloaded in Windows can be copied in first:
`cp /mnt/c/Users/<your-windows-name>/Downloads/REACTOR-main.zip ~`, then `unzip` it.

### 4. Build

Run this and all later commands from the project folder.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++-14
cmake --build build
```

### 5. Check and test

```bash
./build/reactor_probe                        # system capability checks
./build/reactor_probe --self-test            # self-test of the capability checker itself
ctest --test-dir build --output-on-failure   # automated test suite
```

No root access or system setting changes are needed to build, test or run.

### 6. Watch the live dashboard

```bash
python3 scripts/live_demo.py                 # all six scenarios, press Enter between them
python3 scripts/live_demo.py --list
```

Run one scenario at a time:

```bash
python3 scripts/live_demo.py -s recycle      # fork per task vs reused workers
python3 scripts/live_demo.py -s transfer     # socket vs shared memory
python3 scripts/live_demo.py -s scaling      # fixed vs adaptive worker count
python3 scripts/live_demo.py -s reset        # state leaking vs state reset
python3 scripts/live_demo.py -s reclaim      # memory retention vs reclamation
python3 scripts/live_demo.py -s recovery     # crash, hang and retry limit
```

A larger terminal shows more panels. Press Ctrl+C to stop.

### 7. Standalone demos

```bash
./build/reactor_demo                         # state reset
./build/reactor_reclaim_demo                 # memory reclamation
./build/reactor_recovery_demo                # failure recovery
bash scripts/demo.sh --no-pause              # guided tour of the main features
```

### 8. Benchmarks

```bash
python3 scripts/run_benchmarks.py --mode smoke   # quick check of every case
python3 scripts/run_benchmarks.py --mode full    # full suite, a few minutes
```

Each run saves its environment, raw output, `summary.csv`, `report.md` and SVG charts in a new
folder under `results/`. To try the engine directly:

```bash
./build/reactor_bench --model adaptive --workload compute --size 200000 --tasks 400 \
    --max-workers 4 --recover --fault crash:100 --trace
./build/reactor_bench --help
```

## Results

### Validation

| Check | Result |
|---|---|
| Automated tests | **20/20 passed** |
| System capability checks | **14/14 passed** |
| Execution models | **7 models, matching result checksums** |
| Benchmark smoke cases | **42/42 passed** |
| Live demonstration scenarios | **6 of 6 working** |

### Benchmarks: gains and costs

From the saved reference run on a Ryzen 9 7900X (24 logical CPUs), WSL2, GCC 15.2, Release build.
Median times over repeated runs.

| Comparison | Baseline | REACTOR | Gain | Cost or caveat |
|---|---|---|---|---|
| 1000 tiny tasks, 8 workers: fork per task vs pool | 99.3 ms | 15.9 ms | 6.2x faster | Workers stay in memory for the whole run |
| 200 compute tasks: fork per task vs pool | 135.4 ms | 128.3 ms | 5% faster | Little gain when work dominates; threads took 126.4 ms |
| 200 tasks with 1 MiB input: socket vs shared memory | 38.4 ms | 13.0 ms | 3.0x faster | The input still has to be written and read |
| 400 memory tasks: allocate per task vs reused arena | 158.7 ms | 59.0 ms | 2.7x faster | The worker keeps its arena resident |
| Bursty load: fixed 8 workers vs adaptive | 8.00 workers | 3.75 workers | 53% fewer on average | 11% higher median latency, 18 processes created instead of 8 |
| Idle worker memory: retain vs adaptive reclaim | 17.2 MiB | 1.6 MiB | about 91% less after idle | Pages fault in again later; peak memory is unchanged |

REACTOR is not always the fastest option. Threads can be much faster for tiny tasks: processes buy
isolation, not speed. These numbers describe these workloads on one machine.

Full data: [report](results/20261219-025340-full/report.md) ·
[summary CSV](results/20261219-025340-full/summary.csv) ·
[charts](results/20261219-025340-full/charts) ·
[raw output](results/20261219-025340-full/raw)
(recorded with an earlier build, whose files use the former name REFORGE).

## Scope

- REACTOR runs its own built-in, repeatable workloads. It does not recycle arbitrary programs.
- State reset covers only what it tracks, and process isolation is not a security sandbox.
- Memory budgets guide the engine; the kernel does not enforce them.
- Developed and measured on WSL2. One test (`exec.limit`) needs at least two CPUs.

## Author

**Talha Muammar**<br>
Computer Science and Engineering Student<br>
GitHub: [@talhamuammar](https://github.com/talhamuammar)
