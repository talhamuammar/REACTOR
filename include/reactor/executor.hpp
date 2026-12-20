#pragma once

#include "reactor/reclaim.hpp"
#include "reactor/task_context.hpp"
#include "reactor/workload.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace reactor {

enum class Model : std::uint8_t { Sequential, Fork, Exec, Pool, Shm, Adaptive, Threads };

// Test instrumentation. Runs just before a task wherever that task runs (for Exec, in the child
// before execv), so it must be safe there.
using Hook = void (*)(std::uint64_t id);

// Deterministic fault injection for demonstrations and tests: a real failure of the worker that
// runs task `task` (its Task::id) on each of its first `times` attempts. A retried task is a new
// attempt, so times = 1 fails once and lets the retry succeed, and a large number never does.
// Shm and Adaptive only; a plan with mode None changes nothing.
// Crash raises SIGSEGV; Hang never finishes, so the task's alarm ends the worker.
enum class Fault : std::uint8_t { None, Crash, Hang };
struct FaultPlan {
    Fault mode = Fault::None;
    std::uint64_t task = 0;
    unsigned times = 1;
};

struct Config {
    Model model = Model::Sequential;
    unsigned workers = 1;               // threads, pool processes, live child or adaptive limit
    std::chrono::seconds timeout{60};   // per child or pool task; for Threads, the stall interval
    std::string workerPath;             // Exec only
    Hook hook = nullptr;
    bool latency = false;               // fill Run::latency; costs one clock read per task
    // Pool, Shm and Adaptive only. When each task becomes available, counted from the start of
    // the run: one non-decreasing entry per task. Empty means all at once.
    std::vector<std::chrono::milliseconds> arrivals;
    // Adaptive only. Cap in bytes on the estimated memory of all workers; 0 means none beyond
    // what the system has available. A figure for the policy, not an operating system limit.
    std::uint64_t memoryBudget = 0;
    std::chrono::milliseconds idleRetire{200};   // how long a surplus lasts before retirement
    // Adaptive only: what a worker does with arena pages its tasks no longer use (see reclaim.hpp).
    Reclaim reclaim = Reclaim::Adaptive;
    std::chrono::milliseconds reclaimIdle{100};  // idle time after which Adaptive reclaims
    bool reclaimTrace = false;                   // workers print each reclaim decision to stderr
    // Adaptive only. Survive failed workers: put the worker's unfinished task back and run it again
    // on a healthy or new worker, at most `retries` times, then fail the run. Only for tasks that
    // are safe to repeat (repeatable()). Off by default, so any failure still ends the run.
    bool recover = false;
    unsigned retries = 2;
    FaultPlan fault;
};

// One change of the number of adaptive workers.
struct Adjustment {
    double ms;              // since the start of the run
    unsigned from, to;
    std::size_t demand;     // pending plus running tasks at that moment
    const char* reason;     // "demand", "idle", "cpu limit" or "memory limit"
};

// What the adaptive pool detected and did. Retirements do not include the final shutdown.
struct Scaling {
    unsigned cpus = 0;                    // in the affinity mask at the start
    std::uint64_t availableBytes = 0;     // MemAvailable at the start
    std::uint64_t budgetBytes = 0;        // effective: configured, capped by available - reserve
    std::uint64_t workerBytes = 0;        // estimate per worker
    unsigned initial = 0, peak = 0, retired = 0, final = 0;
    double meanWorkers = 0;               // time-weighted over the run
    std::vector<Adjustment> adjustments;
};

// What the adaptive pool detected and did about failed workers. Intentional retirement is counted
// in Scaling, not here. A task that exhausts its retries ends the run with an error instead.
struct Recovery {
    unsigned crashes = 0;       // died of a signal other than the alarm, or exited unexpectedly
    unsigned timeouts = 0;      // killed by its alarm: a task exceeded Config::timeout
    unsigned ipc = 0;           // alive, but its notification or slot was invalid: killed by us
    unsigned resets = 0;        // finished its task but could not reset (the result is kept)
    std::size_t completed = 0;  // results accepted, each task once
    unsigned retried = 0;       // times an unfinished task was put back
    unsigned recovered = 0;     // tasks that completed after at least one retry
    unsigned replacements = 0;  // workers started at once to take over from a failed one
    double meanMs = 0, maxMs = 0;   // failure detected until the retried task completed
    std::vector<std::string> trace; // one line per event, in order

    unsigned failures() const { return crashes + timeouts + ipc + resets; }
};

struct Run {
    std::vector<std::uint64_t> results;   // in task order
    std::size_t children = 0;             // processes created
    // Data-task input bytes handed to pool workers, by route. These count what the program
    // passed to send() or wrote into a slot, not hardware memory traffic.
    std::uint64_t socketBytes = 0;        // Pool: copied into the kernel and out again
    std::uint64_t sharedBytes = 0;        // Shm: read by the worker where it was written
    // Per task, in task order, if requested. Measured from the task's arrival (by default the
    // entry to execute()), so this includes queueing and, for early tasks, startup. A task completes when its result is in the
    // coordinator's memory: stored by the thread, read from a reaped child or received from a
    // pool worker.
    std::vector<std::chrono::nanoseconds> latency;
    std::optional<Scaling> scaling;   // Adaptive only
    // Adaptive only: state reset figures summed over every worker the run used. Arena capacity is
    // virtual memory mapped, not resident memory; arena.peak is the largest of any worker;
    // arena.touched is an estimate of resident bytes at the end, arena.advised what madvise()
    // was asked to drop (not necessarily what was resident).
    std::optional<ResetStats> reset;
    std::string resetError;           // the last reset failure, if any
    std::optional<Recovery> recovery; // Adaptive only
};

// Runs every task or returns the first failure; no child or thread outlives the call. Adaptive
// workers also run the task contract of task_context.hpp: they reset their state after each task.
// A worker whose reset fails is removed and the run continues with the others. With
// Config::recover a worker that crashes, hangs or breaks its channel is replaced the same way.
// Fork, Exec, Pool, Shm and Adaptive must be called while the caller is single-threaded.
std::expected<Run, std::string> execute(std::span<const Task> tasks, const Config& config);

// Implementation of the Fork and Exec models.
std::expected<Run, std::string> executeProcesses(std::span<const Task> tasks,
                                                 const Config& config);

// Implementation of the Pool, Shm and Adaptive models: processes that each run many tasks.
// Pool and Shm keep config.workers of them; Adaptive varies the number up to that.
std::expected<Run, std::string> executePool(std::span<const Task> tasks, const Config& config);

}
