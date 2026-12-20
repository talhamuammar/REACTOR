#pragma once

// The contract between a persistent worker and the tasks it runs. A cooperating task:
//  - takes its temporary memory from context.arena and initializes it before reading it;
//  - passes every descriptor it opens and wants closed to context.track();
//  - changes no process state other than the signal mask, umask and working directory, and
//    leaves no threads, child processes or static state that affects later tasks;
//  - returns to the worker when it is done.
// reset() then restores the supported state. This is a cleanup for cooperating tasks, not a
// sandbox and not a restoration of the whole process: it cannot undo what a task does not report
// and it does not stop a task from misbehaving.
#include "reactor/arena.hpp"
#include "reactor/util.hpp"

#include <csignal>
#include <cstdint>
#include <expected>
#include <string>
#include <sys/types.h>
#include <vector>

namespace reactor {

struct ResetStats {
    std::uint64_t resets = 0;     // successful state resets
    std::uint64_t failures = 0;   // resets that failed; the worker takes no further task
    ArenaStats arena;

    // Adds another worker's figures: counts and capacity are summed, the peak is the largest.
    void add(const ResetStats& other) {
        resets += other.resets;
        failures += other.failures;
        arena.capacity += other.arena.capacity;
        arena.used += other.arena.used;
        arena.touched += other.arena.touched;
        arena.reclaims += other.arena.reclaims;
        arena.advised += other.arena.advised;
        arena.failures += other.arena.failures;
        arena.peak = arena.peak > other.arena.peak ? arena.peak : other.arena.peak;
        arena.allocs += other.arena.allocs;
        arena.mappings += other.arena.mappings;
    }
};

class TaskContext {
public:
    Arena arena;

    // Takes over fd: reset() closes it. Returns fd, so it can wrap the call that opened it.
    int track(int fd) {
        fds.push_back(fd);
        return fd;
    }

    // Records the state to return to; call once in the worker, before its first task. This
    // opens one permanent descriptor, for the working directory.
    std::expected<void, std::string> capture();

    // Runs after a task and before the worker is available again: resets the arena, closes the
    // tracked descriptors and restores the signal mask, umask and working directory. Every step
    // is attempted; the first error is returned. Permanent worker descriptors are untouched.
    std::expected<void, std::string> reset();

    ResetStats stats() const {
        ResetStats out = counts;
        out.arena = arena.stats();
        return out;
    }

private:
    std::vector<int> fds;
    sigset_t mask{};
    mode_t mode = 0;
    Fd cwd;
    ResetStats counts;
};

}
