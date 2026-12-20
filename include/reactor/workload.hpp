#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace reactor {

class TaskContext;

enum class Kind : std::uint8_t { Light, Compute, Memory, Data, State };

// Largest input of a Data task.
constexpr std::uint64_t maxPayloadKib = 64 * 1024;

// The workload contract shared by all execution models: the result depends only on these fields.
// size is the number of 64-byte records (Light), iterations (Compute) or KiB (Memory, Data).
struct Task {
    Kind kind;
    std::uint64_t id;
    std::uint64_t seed;
    std::uint64_t size;
};

// The State workload demonstrates worker state reset. It allocates `size` KiB (at least 1),
// opens a descriptor, and changes the umask, working directory and signal mask. Its result has
// the hash of its own memory in the high 48 bits, and in the low 16 bits (stateMask) what an
// earlier task left behind: a clean process reports 0 there. It needs a process of its own, so
// Sequential and Threads reject it. Without a context it leaves its descriptor open, as an
// uncooperative task would; a task with seed resetFaultSeed closes its tracked descriptor itself,
// which makes the worker's reset fail.
constexpr std::uint64_t stateMask = 0xffff;
constexpr std::uint64_t leftUmask = 1, leftCwd = 2, leftSigmask = 4, leftArena = 8;
constexpr unsigned leftFdsShift = 8;   // leaked descriptors, at most 255
constexpr std::uint64_t resetFaultSeed = ~std::uint64_t{0};

// Whether running a task twice is harmless, which recovery needs: a retry runs a task again from
// its original fields. Every built-in workload is a pure function of its Task (it touches only
// the worker's private memory and its input), so it is. A kind with external side effects, such
// as writing a file or sending a message, must return false and is never retried.
constexpr bool repeatable(Kind) { return true; }

// ctx is the worker's task context; without one a task uses its own private memory. Throws
// std::system_error if the memory workload cannot map its region, std::runtime_error if the
// arena cannot supply memory, and std::length_error for an oversized Data task.
std::uint64_t runTask(const Task& task, TaskContext* ctx = nullptr);

// A Data task works on an input buffer. The pool models generate it in the coordinator and
// transfer it to a worker; in the other models runTask() generates it where it runs.
// payloadBytes() is 0 for other kinds and throws std::length_error above maxPayloadKib.
std::size_t payloadBytes(const Task& task);
void fillInput(const Task& task, std::span<std::uint64_t> input);
std::uint64_t processInput(std::span<const std::uint64_t> input);

// Order-dependent digest of per-task results, used to compare runs.
std::uint64_t checksum(std::span<const std::uint64_t> results);

}
