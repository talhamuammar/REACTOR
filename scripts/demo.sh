#!/usr/bin/env bash
# REACTOR guided demonstration: six short steps that reuse the benchmark and demo programs.
# Usage: scripts/demo.sh [--no-pause] [--build DIR]     (default build directory: <repo>/build)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build=${BUILD_DIR:-$root/build}
pause=1
while [ $# -gt 0 ]; do
    case $1 in
        --no-pause) pause=0 ;;
        --build) build=${2:?--build needs a directory}; shift ;;
        -h|--help) sed -n 2,3p "$0" | sed 's/^# \?//'; exit 0 ;;
        *) echo "usage: scripts/demo.sh [--no-pause] [--build DIR]" >&2; exit 2 ;;
    esac
    shift
done
[ -t 0 ] || pause=0   # nobody to press Enter

# Every program is checked first, so a missing build fails here and not halfway through.
for exe in reactor_bench reactor_worker reactor_demo reactor_reclaim_demo reactor_recovery_demo; do
    if [ ! -x "$build/$exe" ]; then
        echo "error: $build/$exe not found. Build first:" >&2
        echo "  cmake -S $root -B $build -G Ninja -DCMAKE_BUILD_TYPE=Release" >&2
        echo "  cmake --build $build" >&2
        exit 1
    fi
done
cd "$build"

step() {   # title, then what to look for
    echo; echo "=== $1"; echo "    Look for: $2"
    # Bounded wait, so an abandoned demo ends by itself.
    if [ "$pause" = 1 ]; then read -r -t 600 -p "    [Enter to run] " _ || true; fi
}
bench() {   # run reactor_bench; show the lines that matter; stop if it fails unexpectedly
    echo "\$ reactor_bench $*"
    local out status=0
    out=$(./reactor_bench "$@" 2>&1) || status=$?
    echo "$out" | grep -E '^(fork|pool|shm|adaptive) |median|processes created|checksum|payload|scaling|^ +[0-9.]+ ms' || true
    if [ "$status" -ne 0 ]; then echo "error: reactor_bench failed ($status):" >&2; echo "$out" >&2; exit 1; fi
}

echo "REACTOR demonstration (build: $build)"
echo "Numbers below come from this run on this machine; the ratios will vary."

step "1. Process recycling: fork per task against a reused pool" \
     "same checksum; 'processes created' is one per task for fork, one per worker for the pool"
for m in fork pool; do bench --model $m --workload light --tasks 500 --workers 4 --reps 3; done

step "2. Payload transfer: socket pool against shared memory (1 MiB inputs)" \
     "same checksum; the payload line says sockets or shared memory carried the input"
for m in pool shm; do
    bench --model $m --workload data --size 1024 --tasks 100 --workers 4 --reps 3
done

step "3. Worker scaling: 4 tasks, a burst of 48, a quiet gap, 4 tasks, another burst" \
     "the trace shows workers added on demand and retired when idle (stderr, in time order)"
bench --model adaptive --workload compute --size 1000000 --max-workers 8 \
      --stages 4@0,48@300,4@900,48@1200 --reps 1 --warmup 0 --trace

step "4. State reset: one worker runs five tasks that dirty their process state" \
     "without reset later tasks see leftovers; with reset they do not, in the same worker"
./reactor_demo

step "5. Memory reclamation: one worker, large tasks, small tasks, idle, large tasks" \
     "retain keeps its memory, immediate always returns it, adaptive returns it once demand falls"
./reactor_reclaim_demo 2>&1

step "6. Crash recovery: a worker crashes, then hangs, in the middle of a task" \
     "checksum equals the failure-free reference; the last run FAILS ON PURPOSE (retry limit)"
./reactor_recovery_demo

echo; echo "--- deliberately failing command: the task crashes on every attempt, so exit status 1 is the"
echo "    expected, correct outcome; any other status would be a bug."
echo "\$ reactor_bench --model adaptive --recover --fault crash:100:always ..."
status=0
out=$(./reactor_bench --model adaptive --workload compute --size 20000 --tasks 200 --max-workers 4 \
    --recover --fault crash:100:always --reps 1 --warmup 0 2>&1) || status=$?
echo "$out" | grep '^error'
if [ "$status" -ne 1 ]; then
    echo "error: expected exit status 1 from the exhausted-retry run, got $status" >&2
    exit 1
fi
echo "(exit status 1 as expected)"

echo; echo "Demonstration finished. More: README.md"
