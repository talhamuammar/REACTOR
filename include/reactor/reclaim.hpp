#pragma once

// When a worker gives unused arena pages back to the kernel. The policy only decides; the worker
// that owns the mapping applies the decision with Arena::reclaim(), at a task boundary (after the
// reset) or while it is idle.
#include "reactor/arena.hpp"

#include <array>
#include <cstdint>
#include <optional>

namespace reactor {

// Retain: never reclaim. Immediate: reclaim everything unused after every
// task. Adaptive: reclaim only when the demand has dropped, the worker has been idle, the
// advisory budget is exceeded or the system is short of memory.
enum class Reclaim : std::uint8_t { Retain, Immediate, Adaptive };

struct Decision {
    bool reclaim = false;
    std::uint64_t keep = 0;           // bytes of warm pages to leave resident
    const char* reason = "retain";    // for the trace
    bool idle = false;                // made while waiting for a task, not after one
};

// Thresholds of the adaptive policy.
struct ReclaimTuning {
    unsigned window = 4;                       // tasks that make up "recent demand", at most 16
    unsigned cooldown = 4;                     // tasks to wait after a reclaim
    unsigned maxCooldown = 32;                 // backoff limit when reclaimed pages are reused
    std::uint64_t minExcess = 256 << 10;       // below this a reclaim costs more than it saves
    std::uint64_t pressureBelow = 128 << 20;   // MemAvailable that counts as memory pressure
};

class Reclaimer {
public:
    // budget: advisory cap in bytes on this worker's resident arena memory; 0 means none.
    Reclaimer(Reclaim policy, std::uint64_t budget, ReclaimTuning tuning = {})
        : mode(policy), limit(budget), tune(tuning), sinceReclaim(tuning.cooldown),
          cooldown(tuning.cooldown) {}

    // After a task and its reset: s.last is the task's usage and s.touched what stays resident.
    // `available` reads MemAvailable; it is called only when the other tests leave room to
    // reclaim, because reading /proc/meminfo costs more than most small tasks.
    Decision afterTask(const ArenaStats& s,
                       std::optional<std::uint64_t> (*available)() = nullptr);

    // After the worker has been idle for the configured time.
    Decision onIdle(const ArenaStats& s);

    // Whether the idle timer should run: only when there is something worth reclaiming.
    bool wantsIdle(const ArenaStats& s) const {
        return mode == Reclaim::Adaptive && !broken && s.touched >= tune.minExcess;
    }

    // Records what the arena did with a decision; a failed madvise() stops further attempts,
    // so a mapping that cannot be advised is not retried after every task.
    void applied(const Decision& d, std::uint64_t advised, bool failed);

    Reclaim policy() const { return mode; }

private:
    Reclaim mode;
    std::uint64_t limit;
    ReclaimTuning tune;
    std::array<std::uint64_t, 16> recent{};   // usage of the last `window` tasks, as a ring
    unsigned next = 0;
    unsigned sinceReclaim, cooldown;          // in tasks
    std::uint64_t lastAdvised = 0;            // set by a task-boundary reclaim, until the next task
    bool broken = false;
};

}
